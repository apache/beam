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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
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

  private final IcebergCatalogConfig catalogConfig;
  private final String tableIdentifier;
  private final String filter;
  private final @Nullable Long fromSnapshotId;
  private final String operationId;

  OverwriteFilesToTable(
      IcebergCatalogConfig catalogConfig,
      String tableIdentifier,
      String filter,
      @Nullable Long fromSnapshotId,
      String operationId) {
    checkArgument(!filter.trim().isEmpty(), "Overwrite filter must not be blank");
    checkArgument(!operationId.trim().isEmpty(), "Overwrite operation ID must not be blank");
    this.catalogConfig = catalogConfig;
    this.tableIdentifier = tableIdentifier;
    this.filter = filter;
    this.fromSnapshotId = fromSnapshotId;
    this.operationId = operationId;
  }

  @Override
  public PCollection<KV<String, SnapshotInfo>> expand(PCollection<FileWriteResult> input) {
    PCollectionView<Iterable<FileWriteResult>> files =
        input.apply("Wait for all replacement files", View.asIterable());
    // The seed runs even when there are no replacement files, which still requires a delete.
    return input
        .getPipeline()
        .apply("Seed overwrite target", Create.of(tableIdentifier))
        .apply(
            "Commit overwrite",
            ParDo.of(
                    new DoFn<String, KV<String, SnapshotInfo>>() {
                      @ProcessElement
                      public void processElement(ProcessContext context) {
                        Table table =
                            catalogConfig
                                .catalog()
                                .loadTable(IcebergUtils.parseTableIdentifier(context.element()));
                        Iterable<FileWriteResult> replacements = context.sideInput(files);
                        for (FileWriteResult file : replacements) {
                          checkArgument(
                              file.getTableIdentifier()
                                  .equals(IcebergUtils.parseTableIdentifier(context.element())),
                              "Replacement file targets a different table: %s",
                              file.getTableIdentifier());
                        }
                        Snapshot snapshot =
                            commit(table, filter, fromSnapshotId, operationId, replacements);
                        context.output(
                            KV.of(
                                context.element(),
                                SnapshotInfo.fromSnapshot(snapshot, context.element())));
                      }
                    })
                .withSideInputs(files))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), SnapshotInfo.getCoder()));
  }

  /**
   * Atomically replaces files matching the filter with the supplied replacement files.
   *
   * <p>The caller must retain the operation ID and any supplied baseline across retries. Snapshot
   * history must remain available for marker recovery and baseline validation. An empty overwrite
   * still creates a marker snapshot, even when it removes nothing.
   */
  @VisibleForTesting
  static Snapshot commit(
      Table table,
      String filter,
      @Nullable Long baseSnapshotId,
      String operationId,
      Iterable<FileWriteResult> files) {
    checkArgument(!filter.trim().isEmpty(), "Overwrite filter must not be blank");
    checkArgument(!operationId.trim().isEmpty(), "Overwrite operation ID must not be blank");
    table.refresh();
    Snapshot committed = findCommitted(table, baseSnapshotId, operationId);
    if (committed != null) {
      return committed;
    }
    Expression expression = FilterUtils.convert(filter, table.schema());
    Binder.bind(table.schema().asStruct(), expression, true);

    List<DataFile> additions = new ArrayList<>();
    for (FileWriteResult file : files) {
      DataFile addition = file.getDataFile(table.specs());
      checkArgument(
          additions.isEmpty() || additions.get(0).specId() == addition.specId(),
          "Iceberg does not support mixed addition spec IDs for overwrite operations");
      additions.add(addition);
    }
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
    // Iceberg 1.12's containment validator requires at least one addition to select its spec.
    if (!additions.isEmpty()) {
      overwrite.validateAddedFilesMatchOverwriteFilter();
    }
    additions.forEach(overwrite::addFile);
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
        return committed;
      }
      throw failure;
    }
    table.refresh();
    return checkStateNotNull(
        findCommitted(table, baseSnapshotId, operationId),
        "Overwrite committed without an operation marker: %s",
        operationId);
  }

  private static @Nullable Snapshot findCommitted(
      Table table, @Nullable Long baseSnapshotId, String operationId) {
    Snapshot snapshot = table.currentSnapshot();
    Snapshot committed = null;
    while (snapshot != null) {
      @Nullable Map<String, String> summary = snapshot.summary();
      if (summary != null && operationId.equals(summary.get(OPERATION_ID))) {
        committed = snapshot;
      }
      if (baseSnapshotId != null && snapshot.snapshotId() == baseSnapshotId) {
        return committed;
      }
      Long parentId = snapshot.parentId();
      snapshot = parentId == null ? null : table.snapshot(parentId);
    }
    if (committed != null) {
      return committed;
    }
    if (baseSnapshotId != null) {
      throw new ValidationException(
          "Overwrite baseline %s is not an available ancestor of current main", baseSnapshotId);
    }
    return null;
  }
}
