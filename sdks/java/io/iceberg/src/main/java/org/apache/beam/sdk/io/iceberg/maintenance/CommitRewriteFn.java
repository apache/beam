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
package org.apache.beam.sdk.io.iceberg.maintenance;

import static java.util.stream.Collectors.joining;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.ImmutableRewriteDataFiles;
import org.apache.iceberg.actions.RemoveDanglingDeleteFilesAction;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.RewriteDataFilesCommitManager;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Commits one run of a rewrite. First it checks that every chunk's result arrived once, and that
 * the chunks read each planned file once. Then it replaces the planned files with the chunks'
 * outputs in a single commit. That commit's snapshot summary carries the run id. The step outputs
 * one row with the run's counts.
 */
class CommitRewriteFn extends DoFn<KV<KV<String, String>, Iterable<RewriteResult>>, Row> {
  private static final Logger LOG = LoggerFactory.getLogger(CommitRewriteFn.class);

  static final Schema OUTPUT_SCHEMA =
      Schema.builder()
          .addStringField("table")
          .addNullableInt64Field("snapshot_id")
          .addInt64Field("rewritten_data_files_count")
          .addInt64Field("added_data_files_count")
          .addInt64Field("rewritten_bytes_count")
          .addInt64Field("removed_delete_files_count")
          .build();

  static final TupleTag<Row> OUTPUT = new TupleTag<>();

  private static final String ANOTHER_ATTEMPT =
      " Another planning attempt of this job may have landed the rewrite, which a snapshot"
          + " summary holding "
          + RewriteOptions.RUN_ID_PROPERTY
          + " would show.";
  private static final String FILES_MAY_STAY =
      " Files the run wrote may stay until orphan file removal.";

  private final Counter rewrittenDataFilesCount =
      Metrics.counter(PlanRewriteFn.METRICS_NAMESPACE, "rewrittenDataFilesCount");
  private final Counter addedDataFilesCount =
      Metrics.counter(PlanRewriteFn.METRICS_NAMESPACE, "addedDataFilesCount");
  private final Counter rewrittenBytesCount =
      Metrics.counter(PlanRewriteFn.METRICS_NAMESPACE, "rewrittenBytesCount");
  private final Counter removedDeleteFilesCount =
      Metrics.counter(PlanRewriteFn.METRICS_NAMESPACE, "removedDeleteFilesCount");
  private final Counter snapshotsCreated =
      Metrics.counter(PlanRewriteFn.METRICS_NAMESPACE, "snapshotsCreated");
  private final Distribution commitMillis =
      Metrics.distribution(PlanRewriteFn.METRICS_NAMESPACE, "commitMillis");

  private final IcebergCatalogConfig catalogConfig;
  private final boolean useStartingSequenceNumber;
  private final boolean removeDanglingDeletes;
  private final Map<String, String> snapshotProperties;

  CommitRewriteFn(
      IcebergCatalogConfig catalogConfig,
      Map<String, String> options,
      Map<String, String> snapshotProperties) {
    this.catalogConfig = catalogConfig;
    this.useStartingSequenceNumber =
        PropertyUtil.propertyAsBoolean(
            options,
            RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER,
            RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER_DEFAULT);
    this.removeDanglingDeletes =
        PropertyUtil.propertyAsBoolean(
            options,
            RewriteDataFiles.REMOVE_DANGLING_DELETES,
            RewriteDataFiles.REMOVE_DANGLING_DELETES_DEFAULT);
    this.snapshotProperties = ImmutableMap.copyOf(snapshotProperties);
  }

  @ProcessElement
  public void processElement(
      @Element KV<KV<String, String>, Iterable<RewriteResult>> element, OutputReceiver<Row> out) {
    KV<String, String> key = element.getKey();
    Row output = commit(key.getKey(), key.getValue(), ImmutableList.copyOf(element.getValue()));
    out.output(output);
  }

  /** Commits the run from all of its results, and returns the run's row. */
  Row commit(String table, String runId, List<RewriteResult> results) {
    CachingDeleteLoader.invalidate(runId);
    String prefix = PlanRewriteFn.prefix(table, runId);
    // Planning sends one result, with group index -1, that holds the run's chunk and file counts.
    // Every other result comes from a chunk. The planning row must arrive exactly once.
    List<RewriteResult> counts = new ArrayList<>();
    List<RewriteResult> chunks = new ArrayList<>();
    for (RewriteResult result : results) {
      (result.getGroupIndex() == -1 ? counts : chunks).add(result);
    }
    if (counts.size() != 1) {
      throw new IllegalStateException(
          prefix
              + "planning's result arrived "
              + counts.size()
              + " times instead of once."
              + ANOTHER_ATTEMPT
              + FILES_MAY_STAY);
    }
    RewriteResult count = counts.get(0);
    Map<String, List<Range>> ranges = check(prefix, count, chunks);
    @Nullable Long startingSnapshotId = count.getStartingSnapshotId();
    if (count.getChunkCount() == 0) {
      long removed =
          removeDanglingDeletes && startingSnapshotId != null
              ? removeDanglingDeletes(prefix, loadTable(table), null)
              : 0;
      return row(table, null, 0, 0, 0, removed);
    }

    return commit(
        table, runId, loadTable(table), checkStateNotNull(startingSnapshotId), ranges, chunks);
  }

  /** A range of a planned data file, and the chunk that read it. */
  private static class Range {
    final RewriteResult.Input input;
    final int groupIndex;
    final @Nullable Integer chunkIndex;

    Range(RewriteResult.Input input, int groupIndex, @Nullable Integer chunkIndex) {
      this.input = input;
      this.groupIndex = groupIndex;
      this.chunkIndex = chunkIndex;
    }

    long end() {
      return input.getStart() + input.getLength();
    }

    @Override
    public String toString() {
      return String.format(
          "[%d, %d) from chunk %s of group %d", input.getStart(), end(), chunkIndex, groupIndex);
    }
  }

  /**
   * Checks that every chunk's result arrived once, and that the ranges cover each planned file
   * once. A file's ranges must all come from one group's chunks. Returns each file's ranges in
   * order.
   */
  private static Map<String, List<Range>> check(
      String prefix, RewriteResult count, List<RewriteResult> chunks) {
    if (chunks.size() != count.getChunkCount()) {
      throw new IllegalStateException(
          String.format(
              "%s%d chunk results arrived, but planning cut %d chunks.%s%s",
              prefix, chunks.size(), count.getChunkCount(), ANOTHER_ATTEMPT, FILES_MAY_STAY));
    }
    Map<String, List<Range>> ranges = new LinkedHashMap<>();
    for (RewriteResult chunk : chunks) {
      for (RewriteResult.Input input : chunk.getInputs()) {
        ranges
            .computeIfAbsent(input.getFile().location(), location -> new ArrayList<>())
            .add(new Range(input, chunk.getGroupIndex(), chunk.getChunkIndex()));
      }
    }
    for (Map.Entry<String, List<Range>> file : ranges.entrySet()) {
      List<Range> fileRanges = file.getValue();
      fileRanges.sort(Comparator.comparingLong(range -> range.input.getStart()));
      DataFile dataFile = fileRanges.get(0).input.getFile();
      @Nullable List<Long> splitOffsets = dataFile.splitOffsets();
      long end = fileRanges.get(0).input.getStart();
      boolean covered =
          end == 0
              || (splitOffsets != null && !splitOffsets.isEmpty() && end == splitOffsets.get(0));
      for (Range range : fileRanges) {
        covered &=
            range.input.getStart() == end && range.groupIndex == fileRanges.get(0).groupIndex;
        end = range.end();
      }
      if (!covered || end != dataFile.fileSizeInBytes()) {
        throw new IllegalStateException(
            String.format(
                "%sthe ranges read from %s don't cover it once, in one group: %s, of %d bytes.%s%s",
                prefix,
                file.getKey(),
                fileRanges.stream().map(Range::toString).collect(joining(", ")),
                dataFile.fileSizeInBytes(),
                ANOTHER_ATTEMPT,
                FILES_MAY_STAY));
      }
    }
    if (ranges.size() != count.getPlannedFileCount()) {
      throw new IllegalStateException(
          String.format(
              "%s%d input files arrived, but planning planned %d.%s%s",
              prefix, ranges.size(), count.getPlannedFileCount(), ANOTHER_ATTEMPT, FILES_MAY_STAY));
    }
    return ranges;
  }

  /**
   * Rebuilds the run's file groups and commits them, unless an earlier attempt already did. With
   * {@code remove-dangling-deletes} on, it then removes dangling deletes. Returns the run's row.
   */
  private Row commit(
      String name,
      String runId,
      Table table,
      long startingSnapshotId,
      Map<String, List<Range>> ranges,
      List<RewriteResult> chunks) {
    String prefix = PlanRewriteFn.prefix(name, runId);
    String schemaJson = SchemaParser.toJson(table.schema());
    String specJson = PartitionSpecParser.toJson(table.spec());
    ResidualEvaluator residual = ResidualEvaluator.unpartitioned(Expressions.alwaysTrue());
    Map<Integer, List<FileScanTask>> tasks = new TreeMap<>();
    for (List<Range> fileRanges : ranges.values()) {
      Range first = fileRanges.get(0);
      tasks
          .computeIfAbsent(first.groupIndex, index -> new ArrayList<>())
          .add(
              new BaseFileScanTask(
                  first.input.getFile(),
                  first.input.getDvs().toArray(new DeleteFile[0]),
                  schemaJson,
                  specJson,
                  residual));
    }
    Map<Integer, Set<DataFile>> outputs = new HashMap<>();
    for (RewriteResult chunk : chunks) {
      outputs
          .computeIfAbsent(chunk.getGroupIndex(), index -> new HashSet<>())
          .addAll(chunk.getOutputs());
    }
    Set<RewriteFileGroup> groups = new HashSet<>();
    long dataFiles = 0;
    long addedFiles = 0;
    long bytes = 0;
    for (Map.Entry<Integer, List<FileScanTask>> groupTasks : tasks.entrySet()) {
      // commitFileGroups reads only each task's file and deletes, and the group's output files.
      // The info, the output spec id and the sizes below, and each task's schema, spec and
      // residual, matter only to asResult() and toString().
      RewriteFileGroup group =
          new RewriteFileGroup(
              ImmutableRewriteDataFiles.FileGroupInfo.builder()
                  .globalIndex(groupTasks.getKey())
                  .partitionIndex(0)
                  .partition(groupTasks.getValue().get(0).file().partition())
                  .build(),
              groupTasks.getValue(),
              table.spec().specId(),
              0,
              0,
              0);
      group.setOutputFiles(outputs.getOrDefault(groupTasks.getKey(), ImmutableSet.of()));
      groups.add(group);
      Set<DataFile> rewrittenFiles = group.rewrittenFiles();
      dataFiles += rewrittenFiles.size();
      bytes += rewrittenFiles.stream().mapToLong(ContentFile::fileSizeInBytes).sum();
      addedFiles += group.addedFiles().size();
    }

    Map<String, String> summary = new HashMap<>(snapshotProperties);
    summary.put(RewriteOptions.RUN_ID_PROPERTY, runId);
    long startMillis = System.currentTimeMillis();
    // A rerun of a landed commit finds its stamp here, and skips the commit core would refuse
    @Nullable Snapshot stamped = findStamp(prefix, table, runId, false);
    boolean committed = false;
    try {
      if (stamped == null) {
        LOG.info(
            "{}committing {} file groups, which replace {} data files with {}",
            prefix,
            groups.size(),
            dataFiles,
            addedFiles);
        if (useStartingSequenceNumber && table.snapshot(startingSnapshotId) == null) {
          throw new ValidationException(
              "%sthe run's starting snapshot %s has expired. Keep snapshots longer than a run"
                  + " takes.",
              prefix, startingSnapshotId);
        }
        new RewriteDataFilesCommitManager(
                table, startingSnapshotId, useStartingSequenceNumber, summary)
            .commitFileGroups(groups);
        committed = true;
      }
    } catch (ValidationException e) {
      try {
        stamped = findStamp(prefix, table, runId, true);
      } catch (RuntimeException lookup) {
        lookup.addSuppressed(e);
        throw lookup;
      }
      if (stamped == null) {
        throw new RuntimeException(
            prefix
                + "the commit was refused, and no snapshot on main carries this run's id, so this"
                + " attempt committed nothing. Run the job again, which plans from the current"
                + " table. When another writer's commit caused the refusal, a narrower filter"
                + " conflicts less."
                + FILES_MAY_STAY,
            e);
      }
    } catch (Throwable e) {
      // A CleanableFailure is a commit Iceberg knows failed, so anything else may have landed
      throw new RuntimeException(
          prefix
              + (e instanceof CleanableFailure
                  ? "the commit failed."
                  : "the commit's outcome is unknown."
                      + mayHaveLanded(runId)
                      + " Rerunning is safe: a rerun of this step finds that snapshot, and running"
                      + " the job again plans from the current table.")
              + FILES_MAY_STAY,
          e);
    }
    if (stamped == null) {
      stamped = findStamp(prefix, table, runId, true);
      if (stamped == null) {
        throw new IllegalStateException(
            prefix
                + "the commit returned, but found no snapshot carrying this run's id."
                + mayHaveLanded(runId));
      }
    }

    // Core can also drop delete files older than all live data files, which only the summary counts
    long removed =
        PropertyUtil.propertyAsLong(
            stamped.summary(), SnapshotSummary.REMOVED_DELETE_FILES_PROP, 0);
    if (committed) {
      commitMillis.update(System.currentTimeMillis() - startMillis);
    }
    snapshotsCreated.inc();
    rewrittenDataFilesCount.inc(dataFiles);
    addedDataFilesCount.inc(addedFiles);
    rewrittenBytesCount.inc(bytes);
    removedDeleteFilesCount.inc(removed);
    LOG.info(
        "{}{} snapshot {}, which replaced {} data files of {} bytes with {} and removed {} delete"
            + " files",
        prefix,
        committed ? "committed" : "another attempt committed",
        stamped.snapshotId(),
        dataFiles,
        bytes,
        addedFiles,
        removed);
    if (removeDanglingDeletes) {
      removed += removeDanglingDeletes(prefix, table, stamped.snapshotId());
    }
    return row(name, stamped.snapshotId(), dataFiles, addedFiles, bytes, removed);
  }

  /** Says how to tell whether the run's rewrite landed. */
  private static String mayHaveLanded(String runId) {
    return " The rewrite may have landed: a snapshot whose summary maps "
        + RewriteOptions.RUN_ID_PROPERTY
        + " to "
        + runId
        + " shows it.";
  }

  /**
   * Returns the snapshot on main whose summary carries the run id, or null when none does. With
   * {@code refresh}, it first refreshes the table.
   */
  private static @Nullable Snapshot findStamp(
      String prefix, Table table, String runId, boolean refresh) {
    try {
      if (refresh) {
        table.refresh();
      }
      for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
        Map<String, String> summary = snapshot.summary();
        if (summary != null && runId.equals(summary.get(RewriteOptions.RUN_ID_PROPERTY))) {
          return snapshot;
        }
      }
      return null;
    } catch (Throwable e) {
      throw new RuntimeException(
          prefix + "the lookup for this run's id failed." + mayHaveLanded(runId), e);
    }
  }

  /** Removes the delete files that apply to no live data file, and returns how many it removed. */
  private long removeDanglingDeletes(String prefix, Table table, @Nullable Long snapshotId) {
    try {
      long removed =
          Iterables.size(new RemoveDanglingDeleteFilesAction(table).execute().removedDeleteFiles());
      LOG.info("{}removed {} dangling delete files", prefix, removed);
      if (removed > 0) {
        snapshotsCreated.inc();
      }
      removedDeleteFilesCount.inc(removed);
      return removed;
    } catch (Throwable e) {
      throw new RuntimeException(
          prefix
              + (snapshotId == null
                  ? "removing dangling delete files failed."
                  : "the rewrite landed in snapshot "
                      + snapshotId
                      + ", but removing dangling delete files failed.")
              + " Running the job again retries the removal. On a busy table, pause its writers"
              + " first.",
          e);
    }
  }

  private Table loadTable(String table) {
    return catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(table));
  }

  private static Row row(
      String table,
      @Nullable Long snapshotId,
      long dataFiles,
      long addedFiles,
      long bytes,
      long removed) {
    return Row.withSchema(OUTPUT_SCHEMA)
        .addValue(table)
        .addValue(snapshotId)
        .addValues(dataFiles, addedFiles, bytes, removed)
        .build();
  }
}
