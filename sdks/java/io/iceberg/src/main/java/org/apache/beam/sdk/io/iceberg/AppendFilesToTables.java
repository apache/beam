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

import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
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
  private static final AppendCommitTracker COMMIT_TRACKER = AppendCommitTracker.create();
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

    private static boolean containsMultiplePartitionSpecs(
        Collection<FileWriteResult> fileWriteResults) {
      @Nullable Integer firstSpecId = null;
      for (FileWriteResult result : fileWriteResults) {
        int specId = result.getSerializableDataFile().getPartitionSpecId();
        if (firstSpecId == null) {
          firstSpecId = specId;
        } else if (firstSpecId != specId) {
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

      // Materialize once and deduplicate by file path; MergeAppend and appendManifestFiles already
      // buffer all DataFiles in memory for the commit.
      Map<String, FileWriteResult> uniqueByPath = new LinkedHashMap<>();
      for (FileWriteResult result : element.getValue()) {
        uniqueByPath.putIfAbsent(result.getSerializableDataFile().getPath(), result);
      }
      if (uniqueByPath.isEmpty()) {
        return;
      }

      Table table =
          getCatalog().loadTable(IcebergUtils.parseTableIdentifier(tableStringIdentifier));

      CommitOutcome outcome = commitRemaining(table, uniqueByPath);
      if (outcome.committedPaths == null) {
        LOG.info(
            "Skipping duplicate commit for table '{}': all {} file(s) were already committed.",
            tableStringIdentifier,
            uniqueByPath.size());
        return;
      }

      for (FileWriteResult result : outcome.committedFiles) {
        SerializableDataFile sdf = result.getSerializableDataFile();
        committedDataFileByteSize.update(sdf.getFileSizeInBytes());
        committedDataFileRecordCount.update(sdf.getRecordCount());
      }

      Snapshot snapshot =
          IdempotentCommits.loadSnapshotWithProperty(
              table, COMMIT_TRACKER.commitDigestKey(), outcome.committedPaths.digest());
      COMMIT_TRACKER.cacheCommittedSnapshot(table, snapshot, outcome.committedPaths);
      LOG.info("Created new snapshot for table '{}': {}", tableStringIdentifier, snapshot);
      snapshotsCreated.inc();
      out.outputWithTimestamp(
          KV.of(tableStringIdentifier, SnapshotInfo.fromSnapshot(snapshot)), window.maxTimestamp());
    }

    /**
     * Commits whichever files in {@code filesByPath} have not already been committed to {@code
     * table}.
     *
     * <p>Retries in streaming runners can deliver non-deterministic bundles (identical, smaller, or
     * larger than the original attempt). This method filters out already-committed files before
     * staging, validates refreshed snapshot ancestry inside Iceberg's commit loop, and if a
     * concurrent commit lands an overlapping subset, shrinks the pending file set and retries until
     * either the uncommitted remainder lands or nothing remains.
     */
    @VisibleForTesting
    CommitOutcome commitRemaining(Table table, Map<String, FileWriteResult> filesByPath)
        throws IOException {
      Map<String, FileWriteResult> remaining = new LinkedHashMap<>(filesByPath);
      if (remaining.isEmpty()) {
        return CommitOutcome.skipped();
      }

      AppendCommitTracker.PendingCommitPaths pending =
          AppendCommitTracker.PendingCommitPaths.of(remaining.keySet());
      AppendCommitTracker.SearchResult preCheck =
          COMMIT_TRACKER.findAlreadyCommitted(table, pending);
      if (!preCheck.committedPaths().isEmpty()) {
        remaining.keySet().removeAll(preCheck.committedPaths());
        if (remaining.isEmpty()) {
          return CommitOutcome.skipped();
        }
        pending = AppendCommitTracker.PendingCommitPaths.of(remaining.keySet());
      }

      AppendCommitTracker.SnapshotCursor cursor = preCheck.searchedThrough();

      while (!remaining.isEmpty()) {
        AppendCommitTracker.PendingCommitPaths attemptPending = pending;
        AppendCommitTracker.SnapshotCursor attemptCursor = cursor;
        AtomicReference<AppendCommitTracker.@Nullable SearchResult> conflict =
            new AtomicReference<>();

        Predicate<Iterable<Snapshot>> shouldCommit =
            ancestors -> {
              conflict.set(null);
              AppendCommitTracker.SearchResult result =
                  COMMIT_TRACKER.findAlreadyCommittedAfter(
                      table, ancestors, attemptPending, attemptCursor);
              if (!result.committedPaths().isEmpty()) {
                conflict.set(result);
                return false;
              }
              return true;
            };

        boolean committed =
            containsMultiplePartitionSpecs(remaining.values())
                ? appendManifestFiles(table, remaining.values(), attemptPending, shouldCommit)
                : appendDataFiles(table, remaining.values(), attemptPending, shouldCommit);
        if (committed) {
          return CommitOutcome.committed(new ArrayList<>(remaining.values()), attemptPending);
        }

        AppendCommitTracker.SearchResult result = checkStateNotNull(conflict.get());
        int sizeBefore = remaining.size();
        remaining.keySet().removeAll(result.committedPaths());
        checkState(
            remaining.size() < sizeBefore,
            "Commit validation rejected without identifying any already-committed files.");
        if (remaining.isEmpty()) {
          return CommitOutcome.skipped();
        }
        cursor = result.searchedThrough();
        pending = AppendCommitTracker.PendingCommitPaths.of(remaining.keySet());
      }

      return CommitOutcome.skipped();
    }

    // This works only when all files are using the same partition spec.
    private boolean appendDataFiles(
        Table table,
        Collection<FileWriteResult> fileWriteResults,
        AppendCommitTracker.PendingCommitPaths pending,
        Predicate<Iterable<Snapshot>> shouldCommit) {
      AppendFiles update = table.newAppend();
      for (FileWriteResult result : fileWriteResults) {
        update.appendFile(result.getDataFile(table.specs()));
      }
      COMMIT_TRACKER.summaryPropertiesFor(pending).forEach(update::set);
      return IdempotentCommits.commitIf(update, shouldCommit);
    }

    // When a table's partition spec evolves mid-pipeline, a single batch can mix files from
    // multiple specs. Write one manifest per spec and append them in a single commit.
    private boolean appendManifestFiles(
        Table table,
        Collection<FileWriteResult> fileWriteResults,
        AppendCommitTracker.PendingCommitPaths pending,
        Predicate<Iterable<Snapshot>> shouldCommit)
        throws IOException {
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
          PartitionSpec spec = checkStateNotNull(specs.get(specId));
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

      COMMIT_TRACKER.summaryPropertiesFor(pending).forEach(update::set);
      boolean committed;
      try {
        committed = IdempotentCommits.commitIf(update, shouldCommit);
      } catch (RuntimeException e) {
        // Only delete on CleanableFailure: on unknown-state errors (e.g.
        // CommitStateUnknownException), the commit may have succeeded and referenced these files.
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

    @VisibleForTesting
    static final class CommitOutcome {
      final List<FileWriteResult> committedFiles;
      final AppendCommitTracker.@Nullable PendingCommitPaths committedPaths;

      private CommitOutcome(
          List<FileWriteResult> committedFiles,
          AppendCommitTracker.@Nullable PendingCommitPaths committedPaths) {
        this.committedFiles = committedFiles;
        this.committedPaths = committedPaths;
      }

      static CommitOutcome committed(
          List<FileWriteResult> committedFiles,
          AppendCommitTracker.PendingCommitPaths committedPaths) {
        return new CommitOutcome(committedFiles, committedPaths);
      }

      static CommitOutcome skipped() {
        return new CommitOutcome(Collections.emptyList(), null);
      }
    }
  }
}
