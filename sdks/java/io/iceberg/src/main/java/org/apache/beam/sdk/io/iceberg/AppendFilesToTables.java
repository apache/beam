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

import com.google.common.annotations.VisibleForTesting;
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
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class AppendFilesToTables
    extends PTransform<PCollection<FileWriteResult>, PCollection<KV<String, SnapshotInfo>>> {
  private static final Logger LOG = LoggerFactory.getLogger(AppendFilesToTables.class);
  @VisibleForTesting static final String COMMIT_ID_KEY = "beam.append-files-commit-id";
  private final IcebergCatalogConfig catalogConfig;
  private final String manifestFilePrefix;

  AppendFilesToTables(IcebergCatalogConfig catalogConfig, String manifestFilePrefix) {
    this.catalogConfig = catalogConfig;
    this.manifestFilePrefix = manifestFilePrefix;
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
            ParDo.of(new AppendFilesToTablesDoFn(catalogConfig, manifestFilePrefix)))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), SnapshotInfo.getCoder()));
  }

  @VisibleForTesting
  static class AppendFilesToTablesDoFn
      extends DoFn<KV<String, Iterable<FileWriteResult>>, KV<String, SnapshotInfo>> {
    private final Counter snapshotsCreated =
        Metrics.counter(AppendFilesToTables.class, "snapshotsCreated");
    private final Distribution committedDataFileByteSize =
        Metrics.distribution(RecordWriter.class, "committedDataFileByteSize");
    private final Distribution committedDataFileRecordCount =
        Metrics.distribution(RecordWriter.class, "committedDataFileRecordCount");

    private final IcebergCatalogConfig catalogConfig;
    private final String manifestFilePrefix;

    private transient @MonotonicNonNull Catalog catalog;

    @VisibleForTesting
    AppendFilesToTablesDoFn(IcebergCatalogConfig catalogConfig, String manifestFilePrefix) {
      this.catalogConfig = catalogConfig;
      this.manifestFilePrefix = manifestFilePrefix;
    }

    private Catalog getCatalog() {
      if (catalog == null) {
        catalog = catalogConfig.catalog();
      }
      return catalog;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<FileWriteResult>> element,
        OutputReceiver<KV<String, SnapshotInfo>> out,
        BoundedWindow window)
        throws IOException {
      String tableStringIdentifier = element.getKey();

      // Read the GBK iterable once; MergeAppend and appendManifestFiles already buffer all
      // DataFiles in memory for the commit.
      List<FileWriteResult> results = new ArrayList<>();
      List<String> paths = new ArrayList<>();
      @Nullable Integer firstSpecId = null;
      boolean multiplePartitionSpecs = false;
      for (FileWriteResult result : element.getValue()) {
        results.add(result);
        SerializableDataFile sdf = result.getSerializableDataFile();
        paths.add(sdf.getPath());
        int specId = sdf.getPartitionSpecId();
        if (firstSpecId == null) {
          firstSpecId = specId;
        } else if (firstSpecId != specId) {
          multiplePartitionSpecs = true;
        }
      }
      if (results.isEmpty()) {
        return;
      }

      String commitId = IdempotentCommits.commitIdForPaths(paths);
      Table table =
          getCatalog().loadTable(IcebergUtils.parseTableIdentifier(tableStringIdentifier));

      // Most batches share one partition spec and can append files directly.
      // Mixed-spec batches write one manifest per spec and commit them together atomically.
      boolean committed =
          multiplePartitionSpecs
              ? appendManifestFiles(table, results, commitId)
              : appendDataFiles(table, results, commitId);
      if (!committed) {
        LOG.info(
            "Skipping duplicate commit for table '{}' (commit ID: {})",
            tableStringIdentifier,
            commitId);
        return;
      }

      for (FileWriteResult result : results) {
        SerializableDataFile sdf = result.getSerializableDataFile();
        committedDataFileByteSize.update(sdf.getFileSizeInBytes());
        committedDataFileRecordCount.update(sdf.getRecordCount());
      }

      Snapshot snapshot = IdempotentCommits.findCommittedSnapshot(table, COMMIT_ID_KEY, commitId);
      LOG.info("Created new snapshot for table '{}': {}", tableStringIdentifier, snapshot);
      snapshotsCreated.inc();
      out.outputWithTimestamp(
          KV.of(tableStringIdentifier, SnapshotInfo.fromSnapshot(snapshot)), window.maxTimestamp());
    }

    // This works only when all files are using the same partition spec.
    @VisibleForTesting
    boolean appendDataFiles(
        Table table, Iterable<FileWriteResult> fileWriteResults, String commitId) {
      AppendFiles update = table.newAppend();
      for (FileWriteResult result : fileWriteResults) {
        update.appendFile(result.getDataFile(table.specs()));
      }
      return IdempotentCommits.commitIfAbsent(update, COMMIT_ID_KEY, commitId);
    }

    // When a table's partition spec evolves mid-pipeline, a single batch can mix files from
    // multiple specs. Write one manifest per spec and append them in a single commit.
    @VisibleForTesting
    boolean appendManifestFiles(
        Table table, Iterable<FileWriteResult> fileWriteResults, String commitId)
        throws IOException {
      // Skip writing temp manifests on a retry if the loaded table already has this commit ID.
      if (IdempotentCommits.findSnapshotWithProperty(table, COMMIT_ID_KEY, commitId) != null) {
        return false;
      }

      String uuid = UUID.randomUUID().toString();
      Map<Integer, PartitionSpec> specs = table.specs();

      Map<Integer, List<DataFile>> dataFilesBySpec = new HashMap<>();
      for (FileWriteResult result : fileWriteResults) {
        DataFile dataFile = result.getDataFile(specs);
        dataFilesBySpec.computeIfAbsent(dataFile.specId(), i -> new ArrayList<>()).add(dataFile);
      }

      AppendFiles update = table.newAppend();
      List<String> writtenManifestPaths = new ArrayList<>();
      try {
        for (Map.Entry<Integer, List<DataFile>> entry : dataFilesBySpec.entrySet()) {
          int specId = entry.getKey();
          List<DataFile> files = entry.getValue();
          PartitionSpec spec = Preconditions.checkStateNotNull(specs.get(specId));
          ManifestFile manifestFile;
          try (ManifestWriter<DataFile> writer = createManifestWriter(table, uuid, spec)) {
            for (DataFile file : files) {
              writer.add(file);
            }
            writer.close();
            manifestFile = writer.toManifestFile();
          }
          writtenManifestPaths.add(manifestFile.path());
          update.appendManifest(manifestFile);
        }
      } catch (IOException | RuntimeException e) {
        deleteManifestFiles(table, writtenManifestPaths);
        throw e;
      }

      boolean committed;
      try {
        committed = IdempotentCommits.commitIfAbsent(update, COMMIT_ID_KEY, commitId);
      } catch (RuntimeException e) {
        if (e instanceof CleanableFailure) {
          deleteManifestFiles(table, writtenManifestPaths);
        }
        throw e;
      }
      if (!committed) {
        // Iceberg keeps caller-written appendManifests on an aborted commit, so clean them up.
        deleteManifestFiles(table, writtenManifestPaths);
      }
      return committed;
    }

    private static void deleteManifestFiles(Table table, List<String> paths) {
      for (String path : paths) {
        try {
          table.io().deleteFile(path);
        } catch (RuntimeException e) {
          LOG.warn("Failed to delete uncommitted manifest file '{}'", path, e);
        }
      }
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
  }
}
