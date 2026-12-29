/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.iceberg;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class AppendFilesToTables
    extends PTransform<PCollection<FileWriteResult>, PCollection<KV<String, SnapshotInfo>>> {
  private static final Logger LOG = LoggerFactory.getLogger(AppendFilesToTables.class);
  private final IcebergCatalogConfig catalogConfig;
  private final String manifestFilePrefix;
  private final @Nullable String branch;

  AppendFilesToTables(IcebergCatalogConfig catalogConfig, String manifestFilePrefix) {
    this(catalogConfig, manifestFilePrefix, null);
  }

  AppendFilesToTables(
      IcebergCatalogConfig catalogConfig, String manifestFilePrefix, @Nullable String branch) {
    this.catalogConfig = catalogConfig;
    this.manifestFilePrefix = manifestFilePrefix;
    this.branch = branch;
  }

  @Override
  public PCollection<KV<String, SnapshotInfo>> expand(PCollection<FileWriteResult> writtenFiles) {

    // Apply any sharded writes and flatten everything for catalog updates
    return writtenFiles
        .apply(
            "Key metadata updates by table",
            WithKeys.of(
                new SerializableFunction<FileWriteResult, String>() {
                  @Override
                  public String apply(FileWriteResult input) {
                    return IcebergUtils.tableIdentifierToString(input.getTableIdentifier());
                  }
                }))
        .apply("Group metadata updates by table", GroupByKey.create())
        .apply(
            "Append metadata updates to tables",
            ParDo.of(new AppendFilesToTablesDoFn(catalogConfig, manifestFilePrefix, branch)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), SnapshotInfo.getCoder()));
  }

  private static class AppendFilesToTablesDoFn
      extends DoFn<KV<String, Iterable<FileWriteResult>>, KV<String, SnapshotInfo>> {
    private final Counter snapshotsCreated =
        Metrics.counter(AppendFilesToTables.class, "snapshotsCreated");
    private final Distribution committedDataFileByteSize =
        Metrics.distribution(RecordWriter.class, "committedDataFileByteSize");
    private final Distribution committedDataFileRecordCount =
        Metrics.distribution(RecordWriter.class, "committedDataFileRecordCount");

    private final IcebergCatalogConfig catalogConfig;
    private final String manifestFilePrefix;
    private final @Nullable String branch;

    private transient @MonotonicNonNull Catalog catalog;

    private AppendFilesToTablesDoFn(
        IcebergCatalogConfig catalogConfig, String manifestFilePrefix, @Nullable String branch) {
      this.catalogConfig = catalogConfig;
      this.manifestFilePrefix = manifestFilePrefix;
      this.branch = branch;
    }

    private Catalog getCatalog() {
      if (catalog == null) {
        catalog = catalogConfig.catalog();
      }
      return catalog;
    }

    private boolean containsMultiplePartitionSpecs(Iterable<FileWriteResult> fileWriteResults) {
      int id = fileWriteResults.iterator().next().getSerializableDataFile().getPartitionSpecId();
      for (FileWriteResult result : fileWriteResults) {
        if (id != result.getSerializableDataFile().getPartitionSpecId()) {
          return true;
        }
      }
      return false;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<FileWriteResult>> element,
        OutputReceiver<KV<String, SnapshotInfo>> out,
        BoundedWindow window)
        throws IOException {
      String tableStringIdentifier = element.getKey();
      Table table = getCatalog().loadTable(IcebergUtils.parseTableIdentifier(element.getKey()));
      Iterable<FileWriteResult> fileWriteResults = element.getValue();
      if (shouldSkip(table, fileWriteResults)) {
        return;
      }

      // vast majority of the time, we will simply append data files.
      // in the rare case we get a batch that contains multiple partition specs, we
      // will group
      // data into manifest files and append.
      // note: either way, we must use a single commit operation for atomicity.
      if (containsMultiplePartitionSpecs(fileWriteResults)) {
        appendManifestFiles(table, fileWriteResults);
      } else {
        appendDataFiles(table, fileWriteResults);
      }

      Snapshot snapshot = Preconditions.checkStateNotNull(IcebergUtils.branchHead(table, branch));
      LOG.info("Created new snapshot for table '{}': {}", tableStringIdentifier, snapshot);
      snapshotsCreated.inc();
      out.outputWithTimestamp(
          KV.of(element.getKey(), SnapshotInfo.fromSnapshot(snapshot)), window.maxTimestamp());
    }

    // This works only when all files are using the same partition spec.
    private void appendDataFiles(Table table, Iterable<FileWriteResult> fileWriteResults) {
      AppendFiles update = table.newAppend();
      for (FileWriteResult result : fileWriteResults) {
        DataFile dataFile = result.getDataFile(table.specs());
        update.appendFile(dataFile);
        committedDataFileByteSize.update(dataFile.fileSizeInBytes());
        committedDataFileRecordCount.update(dataFile.recordCount());
      }
      IcebergUtils.commitToBranch(table, update, branch);
    }

    // When a user updates their table partition spec during runtime, we can end up
    // with
    // a batch of files where some are written with the old spec and some are
    // written with the new
    // spec.
    // A table commit is limited to a single partition spec.
    // To handle this, we create a manifest file for each partition spec, and group
    // data files
    // accordingly.
    // Afterward, we append all manifests using a single commit operation.
    private void appendManifestFiles(Table table, Iterable<FileWriteResult> fileWriteResults)
        throws IOException {
      String uuid = UUID.randomUUID().toString();
      Map<Integer, PartitionSpec> specs = table.specs();

      Map<Integer, List<DataFile>> dataFilesBySpec = new HashMap<>();
      for (FileWriteResult result : fileWriteResults) {
        DataFile dataFile = result.getDataFile(specs);
        dataFilesBySpec.computeIfAbsent(dataFile.specId(), i -> new ArrayList<>()).add(dataFile);
      }

      AppendFiles update = table.newAppend();
      for (Map.Entry<Integer, List<DataFile>> entry : dataFilesBySpec.entrySet()) {
        int specId = entry.getKey();
        List<DataFile> files = entry.getValue();
        PartitionSpec spec = Preconditions.checkStateNotNull(specs.get(specId));
        ManifestWriter<DataFile> writer = createManifestWriter(table, uuid, spec);
        for (DataFile file : files) {
          writer.add(file);
          committedDataFileByteSize.update(file.fileSizeInBytes());
          committedDataFileRecordCount.update(file.recordCount());
        }
        writer.close();
        update.appendManifest(writer.toManifestFile());
      }
      IcebergUtils.commitToBranch(table, update, branch);
    }

    @SuppressWarnings("argument")
    private ManifestWriter<DataFile> createManifestWriter(
        Table table, String uuid, PartitionSpec spec) {
      String location =
          FileFormat.AVRO.addExtension(
              String.format(
                  "%s/metadata/%s-%s-%s.manifest",
                  table.location(), manifestFilePrefix, uuid, spec.specId()));
      // Encrypts the manifest when the table is encrypted
      EncryptedOutputFile outputFile =
          EncryptingFileIO.combine(table.io(), table.encryption())
              .newEncryptingOutputFile(location);
      return ManifestFiles.write(1, spec, outputFile, null);
    }

    // If the process call fails immediately after a successful commit, it gets
    // retried with
    // the same data, possibly leading to data duplication.
    // To mitigate, we skip the current batch of files if it matches the most
    // recently committed
    // batch.
    //
    // TODO(ahmedabu98): This does not cover concurrent writes from other pipelines,
    // where the
    // "last successful snapshot" might reflect commits from other sources. Ideally,
    // we would make
    // this stateful, but that is update incompatible.
    // TODO(ahmedabu98): add load test pipelines with intentional periodic crashing
    private boolean shouldSkip(Table table, Iterable<FileWriteResult> fileWriteResults) {
      @Nullable Snapshot head = IcebergUtils.branchHead(table, branch);
      if (head == null) {
        return false;
      }
      if (!fileWriteResults.iterator().hasNext()) {
        return true;
      }

      // Check if the current batch is identical to the most recently committed batch.
      // Upstream GBK means we always get the same batch of files on retry,
      // so a single overlapping file means the whole batch is identical.
      Iterable<DataFile> addedDataFiles = head.addedDataFiles(table.io());
      if (!addedDataFiles.iterator().hasNext()) {
        return false;
      }
      String sampleCommittedDataFilePath = addedDataFiles.iterator().next().location().toString();
      for (FileWriteResult result : fileWriteResults) {
        if (result.getSerializableDataFile().getPath().equals(sampleCommittedDataFilePath)) {
          return true;
        }
      }
      return false;
    }
  }
}
