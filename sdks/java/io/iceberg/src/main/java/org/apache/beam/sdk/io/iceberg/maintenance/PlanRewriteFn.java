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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.math.LongMath;
import java.lang.ref.Reference;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.iceberg.FilterUtils;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.io.iceberg.ReadUtils;
import org.apache.beam.sdk.io.iceberg.SerializableTableSpec;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.StructLikeSet;
import org.apache.iceberg.util.TableScanUtil;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plans a rewrite of one table's data files with Iceberg's {@link BinPackRewriteFilePlanner}. It
 * then cuts each file group into chunks of about one output file.
 *
 * <p>For each table it gets, it emits the chunks, the table's {@link SerializableTableSpec} for the
 * step that rewrites each chunk, and a count for the commit. A table or a plan that this version
 * can't rewrite fails here, before anything is written.
 */
class PlanRewriteFn extends DoFn<String, PlannedChunk> {
  private static final Logger LOG = LoggerFactory.getLogger(PlanRewriteFn.class);

  static final String METRICS_NAMESPACE = "RewriteDataFilesAction";

  static final TupleTag<PlannedChunk> CHUNKS = new TupleTag<>();
  static final TupleTag<SerializableTableSpec> SPEC = new TupleTag<>();
  static final TupleTag<KV<KV<String, String>, RewriteResult>> COUNT = new TupleTag<>();

  private static final String FILTER_HINT =
      "Leave this file's partition out with a filter to rewrite the rest.";

  private static final long OUTPUT_FILE_BYTES = 1300;
  private static final long METRIC_COLUMN_BYTES = 500;
  private static final long PLANNED_FILE_BYTES = 1600;
  // What maxMemory() returns at -Xmx32g, where the JVM loses compressed pointers. Beam's Java
  // container runs ParallelGC, which leaves a ninth of the heap out.
  private static final long COMPRESSED_POINTERS_MAX_HEAP = (32L << 30) / 9 * 8;

  private final Counter plannedGroups = Metrics.counter(METRICS_NAMESPACE, "plannedGroups");
  private final Counter plannedFiles = Metrics.counter(METRICS_NAMESPACE, "plannedFiles");
  private final Counter plannedBytes = Metrics.counter(METRICS_NAMESPACE, "plannedBytes");
  private final Distribution planMillis = Metrics.distribution(METRICS_NAMESPACE, "planMillis");

  private final IcebergCatalogConfig catalogConfig;
  private final List<String> stringFilters;
  private final List<Expression> expressionFilters;
  private final Map<String, String> options;

  PlanRewriteFn(
      IcebergCatalogConfig catalogConfig,
      List<String> stringFilters,
      List<Expression> expressionFilters,
      Map<String, String> options) {
    this.catalogConfig = catalogConfig;
    this.stringFilters = ImmutableList.copyOf(stringFilters);
    this.expressionFilters = ImmutableList.copyOf(expressionFilters);
    this.options = ImmutableMap.copyOf(options);
  }

  /** What one planning call emits. The spec is null when the table has no snapshot. */
  static class Planned {
    final @Nullable SerializableTableSpec spec;
    final List<PlannedChunk> chunks;
    final RewriteResult count;

    Planned(@Nullable SerializableTableSpec spec, List<PlannedChunk> chunks, RewriteResult count) {
      this.spec = spec;
      this.chunks = chunks;
      this.count = count;
    }
  }

  @ProcessElement
  public void processElement(@Element String table, MultiOutputReceiver out) {
    Planned planned = plan(table, options);
    @Nullable SerializableTableSpec spec = planned.spec;
    if (spec != null) {
      out.get(SPEC).output(spec);
    }
    for (PlannedChunk chunk : planned.chunks) {
      out.get(CHUNKS).output(chunk);
    }
    RewriteResult count = planned.count;
    out.get(COUNT).output(KV.of(KV.of(count.getTable(), count.getRunId()), count));
  }

  Planned plan(String table, Map<String, String> options) {
    String runId = UUID.randomUUID().toString();
    Table loaded = catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(table));
    try {
      return plan(table, runId, SerializableTable.copyOf(loaded), options);
    } finally {
      // The copy shares the loaded table's FileIO, which a REST catalog closes once the loaded
      // table's operations are garbage collected
      Reference.reachabilityFence(loaded);
    }
  }

  private Planned plan(String table, String runId, Table copy, Map<String, String> options) {
    String prefix = prefix(table, runId);
    @Nullable Snapshot start = copy.currentSnapshot();
    if (start == null) {
      return new Planned(null, ImmutableList.of(), count(table, runId, 0, 0, null));
    }
    long startingSnapshotId = start.snapshotId();

    validate(prefix, copy);
    Map<String, String> summary = start.summary();
    LOG.info(
        "{}planning from snapshot {}, which has {} data files and {} delete files",
        prefix,
        startingSnapshotId,
        summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP),
        summary.get(SnapshotSummary.TOTAL_DELETE_FILES_PROP));

    int formatVersion = TableUtil.formatVersion(copy);
    Schema planSchema = copy.schema();
    Expression filter = Expressions.alwaysTrue();
    for (String stringFilter : stringFilters) {
      Expression parsed;
      try {
        parsed = FilterUtils.convert(stringFilter, planSchema);
      } catch (RuntimeException e) {
        throw new IllegalArgumentException(
            prefix + "can't parse the filter '" + stringFilter + "'.", e);
      }
      filter = Expressions.and(filter, parsed);
    }
    for (Expression expression : expressionFilters) {
      filter = Expressions.and(filter, expression);
    }
    BinPackRewriteFilePlanner planner =
        new BinPackRewriteFilePlanner(copy, filter, startingSnapshotId, false);
    planner.init(options);
    long planStart = System.currentTimeMillis();
    List<RewriteFileGroup> groups = new ArrayList<>();
    Iterables.addAll(groups, planner.plan().groups());
    long millis = System.currentTimeMillis() - planStart;

    long minFileSizeBytes = minFileSizeBytes(options, copy.properties());
    boolean equalityDeletes = validatePlan(prefix, copy, planSchema, formatVersion, groups);

    List<PlannedChunk> chunks = new ArrayList<>();
    int plannedFileCount = 0;
    int plannedDVs = 0;
    long dataBytes = 0;
    long expectedOutputFiles = 0;
    @Nullable FileScanTask largestChunkBiggestTask = null;
    long largestChunkBytes = 0;
    for (RewriteFileGroup group : groups) {
      plannedFileCount += group.fileScanTasks().size();
      for (FileScanTask task : group.fileScanTasks()) {
        plannedDVs += Iterables.size(Iterables.filter(task.deletes(), ContentFileUtil::isDV));
      }
      dataBytes += dataBytes(group.fileScanTasks());
      expectedOutputFiles += group.expectedOutputFiles();
      List<List<FileScanTask>> groupChunks = cut(group, minFileSizeBytes);
      for (int i = 0; i < groupChunks.size(); i++) {
        List<FileScanTask> tasks = groupChunks.get(i);
        chunks.add(
            PlannedChunk.builder()
                .setTable(table)
                .setRunId(runId)
                .setTasks(tasks)
                .setPlanSchemaId(planSchema.schemaId())
                .setOutputSpecId(group.outputSpecId())
                .setFormatVersion(formatVersion)
                .setGroupIndex(group.info().globalIndex())
                .setChunkIndex(i)
                .setMaxOutputFileSize(group.maxOutputFileSize())
                .setInputSplitSize(group.inputSplitSize())
                .build());
        long chunkBytes = dataBytes(tasks);
        if (chunkBytes > largestChunkBytes || largestChunkBiggestTask == null) {
          largestChunkBytes = chunkBytes;
          largestChunkBiggestTask =
              tasks.stream().max(Comparator.comparingLong(ContentScanTask::length)).orElse(null);
        }
      }
    }

    plannedGroups.inc(groups.size());
    plannedFiles.inc(plannedFileCount);
    plannedBytes.inc(dataBytes);
    planMillis.update(millis);
    long heap = Runtime.getRuntime().maxMemory();
    long compressedEstimate =
        commitHeapEstimate(copy, expectedOutputFiles, plannedFileCount + plannedDVs);
    long estimate = forHeap(compressedEstimate, heap);
    LOG.info(
        "{}planned {} file groups of {} files and {} bytes from snapshot {} in {} ms, cut into {}"
            + " chunks for {} expected output files. {} The commit may need about {} of heap, and"
            + " this worker has {}.",
        prefix,
        groups.size(),
        plannedFileCount,
        dataBytes,
        startingSnapshotId,
        millis,
        chunks.size(),
        expectedOutputFiles,
        largestChunkBiggestTask == null
            ? "There's nothing to rewrite."
            : "The largest chunk holds "
                + largestChunkBytes
                + " bytes, and its biggest file is "
                + largestChunkBiggestTask.file().location()
                + ".",
        size(estimate),
        size(heap));
    if (equalityDeletes
        && !PropertyUtil.propertyAsBoolean(
            options,
            RewriteOptions.CACHE_DELETE_FILES,
            RewriteOptions.CACHE_DELETE_FILES_DEFAULT)) {
      LOG.warn(
          "{}{} is off, so each data file will read every equality delete file that applies to it.",
          prefix,
          RewriteOptions.CACHE_DELETE_FILES);
    }
    if (estimate > heap) {
      LOG.warn(
          "{}the commit may need about {} of heap, and this worker has {}. This rewrite may run"
              + " into memory issues at commit time. Split the run into at least {} with a"
              + " partition filter or max-files-to-rewrite, or give planning and the commit more"
              + " memory, such as withPlanAndCommitMinRam(\"{}\") on Dataflow.",
          prefix,
          size(estimate),
          size(heap),
          LongMath.divide(estimate, heap, RoundingMode.CEILING),
          minRam(compressedEstimate));
    }
    return new Planned(
        SerializableTableSpec.fromTable(table, copy, catalogConfig),
        chunks,
        count(table, runId, chunks.size(), plannedFileCount, startingSnapshotId));
  }

  /**
   * Refuses a table this version can't rewrite: format version 1, a format version newer than
   * maintenance supports, encryption, or an ORC or Avro write format. None of these needs a plan.
   */
  private static void validate(String prefix, Table table) {
    if (TableUtil.formatVersion(table) == 1) {
      throw new UnsupportedOperationException(
          prefix
              + "this version of RewriteDataFilesAction doesn't support format version 1 tables.");
    }
    MaintenanceChecks.checkFormatVersionSupported(table, "rewrite data files");
    if (table.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)) {
      throw new UnsupportedOperationException(
          prefix + "this version of RewriteDataFilesAction doesn't support encrypted tables.");
    }
    FileFormat writeFormat =
        FileFormat.fromString(
            PropertyUtil.propertyAsString(
                table.properties(),
                TableProperties.DEFAULT_FILE_FORMAT,
                TableProperties.DEFAULT_FILE_FORMAT_DEFAULT));
    if (writeFormat == FileFormat.ORC || writeFormat == FileFormat.AVRO) {
      throw new UnsupportedOperationException(
          prefix
              + "this version of RewriteDataFilesAction doesn't support "
              + formatName(writeFormat)
              + " tables.");
    }
  }

  /**
   * Refuses a plan this version can't rewrite: a file group that may move rows to another
   * partition, an encrypted, ORC or Avro data or delete file, a data file the plan holds twice, or
   * an equality delete on a field that no schema of the table holds as a top-level column. Returns
   * whether any planned task has an equality delete.
   */
  private static boolean validatePlan(
      String prefix,
      Table table,
      Schema planSchema,
      int formatVersion,
      List<RewriteFileGroup> groups) {
    for (RewriteFileGroup group : groups) {
      List<String> movingFiles = moves(table, group);
      if (!movingFiles.isEmpty()) {
        throw new UnsupportedOperationException(
            prefix
                + "spec-changing rewrites aren't supported yet, and file group "
                + group.info().globalIndex()
                + " may move rows of these files to another partition: "
                + movingFiles
                + ".");
      }
    }
    Schema writeSchema =
        formatVersion >= 3 ? MetadataColumns.schemaWithRowLineage(planSchema) : planSchema;
    Function<Integer, Types.NestedField> fieldLookup = ReadUtils.fieldLookup(table);
    Set<String> dataFiles = new HashSet<>();
    Set<String> equalityDeletes = new HashSet<>();
    for (RewriteFileGroup group : groups) {
      for (FileScanTask task : group.fileScanTasks()) {
        checkFile(prefix, "data file", task.file());
        if (!dataFiles.add(task.file().location())) {
          throw new IllegalStateException(
              prefix
                  + "the plan holds data file "
                  + task.file().location()
                  + " twice, so the table holds it twice. "
                  + FILTER_HINT);
        }
        for (DeleteFile delete : task.deletes()) {
          checkFile(prefix, "delete file", delete);
          if (delete.content() != FileContent.EQUALITY_DELETES
              || !equalityDeletes.add(delete.location())) {
            continue;
          }
          for (int id : delete.equalityFieldIds()) {
            if (writeSchema.asStruct().field(id) != null) {
              continue;
            }
            try {
              Types.NestedField unused = fieldLookup.apply(id);
            } catch (IllegalArgumentException e) {
              throw new IllegalStateException(
                  prefix
                      + "equality delete file "
                      + delete.location()
                      + " deletes on field id "
                      + id
                      + ", which no schema of the table holds as a top-level column. Iceberg"
                      + " can apply equality deletes on a nested field to the wrong rows, and a"
                      + " rewrite would make that permanent. "
                      + FILTER_HINT,
                  e);
            }
          }
        }
      }
    }
    return !equalityDeletes.isEmpty();
  }

  private static void checkFile(String prefix, String kind, ContentFile<?> file) {
    if (file.keyMetadata() != null) {
      throw new UnsupportedOperationException(
          prefix
              + kind
              + " "
              + file.location()
              + " is encrypted, which this version of RewriteDataFilesAction doesn't support. "
              + FILTER_HINT);
    }
    if (file.format() == FileFormat.ORC || file.format() == FileFormat.AVRO) {
      throw new UnsupportedOperationException(
          prefix
              + kind
              + " "
              + file.location()
              + " is "
              + formatName(file.format())
              + ", which this version of RewriteDataFilesAction doesn't support. "
              + FILTER_HINT);
    }
  }

  private static String formatName(FileFormat format) {
    return format == FileFormat.AVRO ? "Avro" : format.name();
  }

  /**
   * Returns the files whose rows a group may move to another partition. That's none when the output
   * spec is unpartitioned. Otherwise it's each file outside the output spec, or every file when all
   * of them are in it but span more than one partition.
   */
  private static List<String> moves(Table table, RewriteFileGroup group) {
    PartitionSpec outputSpec = checkStateNotNull(table.specs().get(group.outputSpecId()));
    if (outputSpec.isUnpartitioned()) {
      return ImmutableList.of();
    }
    List<String> outsideSpec = new ArrayList<>();
    StructLikeSet partitions = StructLikeSet.create(outputSpec.partitionType());
    for (FileScanTask task : group.fileScanTasks()) {
      if (task.file().specId() == outputSpec.specId()) {
        partitions.add(task.file().partition());
      } else {
        outsideSpec.add(task.file().location());
      }
    }
    if (outsideSpec.isEmpty() && partitions.size() > 1) {
      return group.fileScanTasks().stream()
          .map(task -> task.file().location())
          .collect(Collectors.toList());
    }
    return outsideSpec;
  }

  /**
   * Cuts a group into chunks of about one expected output file each, in planner order. It first
   * splits each file bigger than the group's {@code maxOutputFileSize} into ranges. Each cut aims
   * at an equal share of the group's data bytes and moves to the nearest range boundary. A cut
   * stays only if the chunk before it and everything after it each hold at least {@code
   * minFileSizeBytes} bytes and aren't empty.
   */
  private static List<List<FileScanTask>> cut(RewriteFileGroup group, long minFileSizeBytes) {
    List<FileScanTask> ranges = new ArrayList<>();
    for (FileScanTask task : group.fileScanTasks()) {
      if (task.length() > group.maxOutputFileSize()) {
        Iterables.addAll(ranges, task.split(group.inputSplitSize()));
      } else {
        ranges.add(task);
      }
    }
    // ends[i] counts the data bytes of ranges 0 to i. A cut between ranges i and i + 1 sits there.
    long[] ends = new long[ranges.size()];
    long total = 0;
    for (int i = 0; i < ranges.size(); i++) {
      total += ranges.get(i).length();
      ends[i] = total;
    }
    long count = Math.min(group.expectedOutputFiles(), ranges.size());
    if (minFileSizeBytes > 0) {
      count = Math.min(count, total / minFileSizeBytes);
    }
    count = Math.max(count, 1);
    long minBytes = Math.max(minFileSizeBytes, 1);
    long bytesPerChunk = total / count;
    long leftoverBytes = total % count;

    List<List<FileScanTask>> chunks = new ArrayList<>();
    int chunkStart = 0;
    long bytesBeforeChunk = 0;
    for (long k = 1; k < count; k++) {
      // total * k / count, rounded down, without computing total * k, which can overflow
      long aim = bytesPerChunk * k + (leftoverBytes * k) / count;
      int cut = nearestCut(ends, aim);
      long bytesBeforeCut = ends[cut - 1];
      long chunkBytes = bytesBeforeCut - bytesBeforeChunk;
      long bytesAfterCut = total - bytesBeforeCut;
      if (chunkBytes >= minBytes && bytesAfterCut >= minBytes) {
        chunks.add(merge(ranges.subList(chunkStart, cut)));
        chunkStart = cut;
        bytesBeforeChunk = bytesBeforeCut;
      }
    }
    chunks.add(merge(ranges.subList(chunkStart, ranges.size())));
    return chunks;
  }

  /**
   * Returns the range boundary nearest {@code aim} bytes, as the index of the range that starts
   * there. On a tie it takes the lower boundary. It needs at least two ranges.
   */
  private static int nearestCut(long[] ends, long aim) {
    int low = 0;
    int high = ends.length - 2;
    while (low < high) {
      int mid = (low + high) >>> 1;
      if (ends[mid] < aim) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    if (low > 0 && aim - ends[low - 1] <= ends[low] - aim) {
      low--;
    }
    return low + 1;
  }

  /** Joins adjacent ranges of the same file into one range. */
  private static List<FileScanTask> merge(List<FileScanTask> ranges) {
    return new ArrayList<>(TableScanUtil.mergeTasks(ranges));
  }

  private static long dataBytes(List<FileScanTask> tasks) {
    long bytes = 0;
    for (FileScanTask task : tasks) {
      bytes += task.length();
    }
    return bytes;
  }

  /**
   * Returns the run's {@code min-file-size-bytes} the way core resolves it, since core keeps its
   * value private. Unless the option sets it, it's 75% of the target. The target is the {@code
   * target-file-size-bytes} option, else the table's {@code write.target-file-size-bytes}, else 512
   * MiB.
   */
  static long minFileSizeBytes(Map<String, String> options, Map<String, String> tableProperties) {
    long target =
        PropertyUtil.propertyAsLong(
            options,
            SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES,
            PropertyUtil.propertyAsLong(
                tableProperties,
                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT));
    return PropertyUtil.propertyAsLong(
        options,
        SizeBasedFileRewritePlanner.MIN_FILE_SIZE_BYTES,
        (long) (target * SizeBasedFileRewritePlanner.MIN_FILE_SIZE_DEFAULT_RATIO));
  }

  /**
   * Estimates the heap the commit needs to hold every output file and every planned file, with
   * compressed pointers. It counts about 1.3 KB an output file, plus 0.5 KB for each column the
   * table keeps stats on, and 1.6 KB a planned file. A planned file's deletion vector costs as much
   * again: the commit holds it, and core keeps a copy when it removes it.
   */
  static long commitHeapEstimate(Table table, long expectedOutputFiles, long plannedFilesAndDVs) {
    Schema schema = table.schema();
    MetricsConfig metricsConfig = MetricsConfig.forTable(table);
    long metricColumns = 0;
    for (Types.NestedField field : TypeUtil.indexById(schema.asStruct()).values()) {
      if (!field.type().isNestedType()
          && !MetricsModes.None.get()
              .equals(metricsConfig.columnMode(schema.findColumnName(field.fieldId())))) {
        metricColumns++;
      }
    }
    return expectedOutputFiles * (OUTPUT_FILE_BYTES + metricColumns * METRIC_COLUMN_BYTES)
        + plannedFilesAndDVs * PLANNED_FILE_BYTES;
  }

  /** The estimate for a heap of this size. Without compressed pointers, it's a quarter larger. */
  static long forHeap(long estimate, long heap) {
    return heap > COMPRESSED_POINTERS_MAX_HEAP ? estimate + estimate / 4 : estimate;
  }

  private static RewriteResult count(
      String table,
      String runId,
      int chunkCount,
      int plannedFileCount,
      @Nullable Long startingSnapshotId) {
    return RewriteResult.builder()
        .setTable(table)
        .setRunId(runId)
        .setGroupIndex(-1)
        .setChunkCount(chunkCount)
        .setPlannedFileCount(plannedFileCount)
        .setStartingSnapshotId(startingSnapshotId)
        .build();
  }

  static String prefix(String table, String runId) {
    return table + " run " + runId + ": ";
  }

  /**
   * The smallest min_ram, in whole GiB, whose heap holds the estimate, so planning doesn't warn
   * again. Beam's Java container gives the JVM 70% of the memory, or all but 32 GiB when that's
   * more, and the JVM reports 8/9 of that.
   */
  static String minRam(long estimate) {
    for (long gib = 1; ; gib++) {
      long ram = gib << 30;
      long heap = Math.max(ram * 7 / 10, ram - (32L << 30)) / 9 * 8;
      if (forHeap(estimate, heap) <= heap) {
        return gib + " GiB";
      }
    }
  }

  /** A size in MiB, or in GiB from 1 GiB. */
  private static String size(long bytes) {
    double mib = bytes / (double) (1L << 20);
    return mib < 1024 ? String.format("%.1f MiB", mib) : String.format("%.1f GiB", mib / 1024);
  }
}
