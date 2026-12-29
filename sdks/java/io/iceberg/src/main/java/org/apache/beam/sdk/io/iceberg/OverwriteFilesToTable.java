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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;
import java.util.LongSummaryStatistics;
import java.util.Map;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Expression;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Commits one bounded, globally windowed collection of replacement files to one Iceberg table. */
class OverwriteFilesToTable
    extends PTransform<PCollection<FileWriteResult>, PCollection<KV<String, SnapshotInfo>>> {
  private static final Logger LOG = LoggerFactory.getLogger(OverwriteFilesToTable.class);
  static final String OPERATION_ID = "beam.overwrite.operation-id";
  private static final Counter SNAPSHOTS_CREATED =
      Metrics.counter(OverwriteFilesToTable.class, "snapshotsCreated");
  private static final Distribution COMMITTED_DATA_FILE_BYTE_SIZE =
      Metrics.distribution(RecordWriter.class, "committedDataFileByteSize");
  private static final Distribution COMMITTED_DATA_FILE_RECORD_COUNT =
      Metrics.distribution(RecordWriter.class, "committedDataFileRecordCount");

  private final IcebergCatalogConfig catalogConfig;
  private final transient PCollection<String> validatedTarget;
  private final String filter;
  private final @Nullable Long fromSnapshotId;
  private final String operationId;

  OverwriteFilesToTable(
      IcebergCatalogConfig catalogConfig,
      PCollection<String> validatedTarget,
      String filter,
      @Nullable Long fromSnapshotId,
      String operationId) {
    this.catalogConfig = catalogConfig;
    this.validatedTarget = validatedTarget;
    this.filter = filter;
    this.fromSnapshotId = fromSnapshotId;
    this.operationId = operationId;
  }

  @Override
  public PCollection<KV<String, SnapshotInfo>> expand(PCollection<FileWriteResult> input) {
    PCollectionView<Iterable<FileWriteResult>> files =
        input.apply("Wait for all replacement files", View.asIterable());
    // Validation seeds the commit even for empty replacements, which still require a delete.
    return validatedTarget
        .apply(
            "Commit overwrite",
            ParDo.of(
                    new DoFn<String, KV<String, SnapshotInfo>>() {
                      @ProcessElement
                      public void processElement(ProcessContext context, BoundedWindow window) {
                        TableIdentifier identifier =
                            IcebergUtils.parseTableIdentifier(context.element());
                        Table table = catalogConfig.catalog().loadTable(identifier);
                        Iterable<FileWriteResult> replacements =
                            Iterables.transform(
                                context.sideInput(files),
                                file -> {
                                  checkArgument(
                                      file.getTableIdentifier().equals(identifier),
                                      "Replacement file targets a different table: %s",
                                      file.getTableIdentifier());
                                  return file;
                                });
                        Snapshot snapshot =
                            commit(table, filter, fromSnapshotId, operationId, replacements);
                        context.outputWithTimestamp(
                            KV.of(context.element(), SnapshotInfo.fromSnapshot(snapshot)),
                            window.maxTimestamp());
                      }
                    })
                .withSideInputs(files))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), SnapshotInfo.getCoder()));
  }

  static class ValidateFilter extends DoFn<String, String> {
    private final IcebergCatalogConfig catalogConfig;
    private final String filter;
    private final @Nullable Long fromSnapshotId;
    private final String operationId;

    ValidateFilter(
        IcebergCatalogConfig catalogConfig,
        String filter,
        @Nullable Long fromSnapshotId,
        String operationId) {
      this.catalogConfig = catalogConfig;
      this.filter = filter;
      this.fromSnapshotId = fromSnapshotId;
      this.operationId = operationId;
    }

    @ProcessElement
    public void processElement(@Element String identifier, OutputReceiver<String> output) {
      Table table =
          catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(identifier));
      // Recovery must still work if the filter's columns changed after a successful commit.
      if (findCommitted(table, fromSnapshotId, operationId) == null) {
        Expression expression = FilterUtils.convert(filter, table.schema());
        Binder.bind(table.schema().asStruct(), expression, true);
      }
      output.output(identifier);
    }
  }

  /**
   * Atomically replaces files matching the filter with the supplied replacement files.
   *
   * <p>The caller must retain the operation ID and any supplied baseline across retries. Snapshot
   * history must remain available for marker recovery and baseline validation. The caller must load
   * or refresh the table before calling. An empty overwrite still creates a marker snapshot, even
   * when it removes nothing.
   */
  @VisibleForTesting
  static Snapshot commit(
      Table table,
      String filter,
      @Nullable Long baseSnapshotId,
      String operationId,
      Iterable<FileWriteResult> files) {
    Snapshot committed = findCommitted(table, baseSnapshotId, operationId);
    if (committed != null) {
      LOG.info(
          "Recovered overwrite snapshot {} for table {}", committed.snapshotId(), table.name());
      return committed;
    }
    Expression expression = FilterUtils.convert(filter, table.schema());
    Binder.bind(table.schema().asStruct(), expression, true);

    OverwriteFiles overwrite =
        table.newOverwrite().overwriteByRowFilter(expression).set(OPERATION_ID, operationId);
    if (baseSnapshotId != null) {
      overwrite
          .validateFromSnapshot(baseSnapshotId)
          .conflictDetectionFilter(expression)
          .validateNoConflictingData()
          .validateNoConflictingDeletes();
    } else {
      LOG.warn(
          "Overwriting Iceberg table {} without a validation snapshot. Concurrent changes within"
              + " the overwrite filter may be replaced without conflict detection.",
          table.name());
    }
    LongSummaryStatistics byteSizes = new LongSummaryStatistics();
    LongSummaryStatistics recordCounts = new LongSummaryStatistics();
    Integer firstSpecId = null;
    for (FileWriteResult file : files) {
      DataFile addition = file.getDataFile(table.specs());
      checkArgument(
          firstSpecId == null || firstSpecId == addition.specId(),
          "Iceberg does not support mixed addition spec IDs for overwrite operations");
      if (firstSpecId == null) {
        firstSpecId = addition.specId();
        // Iceberg 1.12's containment validator needs an addition to select its spec.
        overwrite.validateAddedFilesMatchOverwriteFilter();
      }
      overwrite.addFile(addition);
      byteSizes.accept(addition.fileSizeInBytes());
      recordCounts.accept(addition.recordCount());
    }
    try {
      overwrite.commit();
    } catch (ValidationException | CommitFailedException | CommitStateUnknownException failure) {
      try {
        table.refresh();
        committed = findCommitted(table, baseSnapshotId, operationId);
      } catch (RuntimeException reconciliationFailure) {
        failure.addSuppressed(reconciliationFailure);
        throw failure;
      }
      if (committed != null) {
        LOG.info(
            "Recovered overwrite snapshot {} for table {} after a commit failure",
            committed.snapshotId(),
            table.name());
        return committed;
      }
      throw failure;
    }
    committed = table.currentSnapshot();
    if (committed == null || !hasOperationId(committed, operationId)) {
      table.refresh();
      committed = findCommitted(table, baseSnapshotId, operationId);
    }
    Snapshot snapshot =
        checkStateNotNull(
            committed, "Overwrite committed without an operation marker: %s", operationId);
    SNAPSHOTS_CREATED.inc();
    if (byteSizes.getCount() > 0) {
      COMMITTED_DATA_FILE_BYTE_SIZE.update(
          byteSizes.getSum(), byteSizes.getCount(), byteSizes.getMin(), byteSizes.getMax());
      COMMITTED_DATA_FILE_RECORD_COUNT.update(
          recordCounts.getSum(),
          recordCounts.getCount(),
          recordCounts.getMin(),
          recordCounts.getMax());
    }
    LOG.info("Created overwrite snapshot {} for table {}", snapshot.snapshotId(), table.name());
    return snapshot;
  }

  private static @Nullable Snapshot findCommitted(
      Table table, @Nullable Long baseSnapshotId, String operationId) {
    Snapshot snapshot = table.currentSnapshot();
    while (snapshot != null) {
      if (hasOperationId(snapshot, operationId)) {
        return snapshot;
      }
      if (baseSnapshotId != null && snapshot.snapshotId() == baseSnapshotId) {
        return null;
      }
      Long parentId = snapshot.parentId();
      snapshot = parentId == null ? null : table.snapshot(parentId);
      if (parentId != null && snapshot == null) {
        for (Snapshot retained : table.snapshots()) {
          if (hasOperationId(retained, operationId)) {
            throw new ValidationException(
                "Cannot safely recover overwrite %s: snapshot history is not contiguous and"
                    + " retained marker snapshot %s cannot be linked to current main",
                operationId, retained.snapshotId());
          }
        }
      }
    }
    if (baseSnapshotId != null) {
      throw new ValidationException(
          "Overwrite baseline %s is not an available ancestor of current main", baseSnapshotId);
    }
    return null;
  }

  private static boolean hasOperationId(Snapshot snapshot, String operationId) {
    @Nullable Map<String, String> summary = snapshot.summary();
    return summary != null && operationId.equals(summary.get(OPERATION_ID));
  }
}
