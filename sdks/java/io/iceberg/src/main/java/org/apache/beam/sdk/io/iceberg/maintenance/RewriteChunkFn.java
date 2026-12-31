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

import static java.util.stream.Collectors.toSet;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.SerializableTableSpec;
import org.apache.beam.sdk.io.iceberg.SideInputTable;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FanoutDataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rewrites one {@link PlannedChunk}. It reads each task's range with its deletes applied and writes
 * the rows in the output spec. Then it sends one {@link RewriteResult} for the chunk.
 */
class RewriteChunkFn extends DoFn<PlannedChunk, KV<KV<String, String>, RewriteResult>> {
  static final String SPEC_SIDE_INPUT = "spec";

  private static final Logger LOG = LoggerFactory.getLogger(RewriteChunkFn.class);

  private final Distribution chunkRewriteMillis =
      Metrics.distribution(PlanRewriteFn.METRICS_NAMESPACE, "chunkRewriteMillis");
  private final Distribution chunkInputBytes =
      Metrics.distribution(PlanRewriteFn.METRICS_NAMESPACE, "chunkInputBytes");
  private final IcebergCatalogConfig catalogConfig;
  private final boolean cacheDeleteFiles;

  RewriteChunkFn(IcebergCatalogConfig catalogConfig, Map<String, String> options) {
    this.catalogConfig = catalogConfig;
    this.cacheDeleteFiles =
        PropertyUtil.propertyAsBoolean(
            options, RewriteOptions.CACHE_DELETE_FILES, RewriteOptions.CACHE_DELETE_FILES_DEFAULT);
  }

  @ProcessElement
  public void processElement(
      @Element PlannedChunk chunk,
      @SideInput(SPEC_SIDE_INPUT) SerializableTableSpec spec,
      OutputReceiver<KV<KV<String, String>, RewriteResult>> out) {
    RewriteResult result = rewrite(chunk, spec);
    KV<String, String> tableAndRunId = KV.of(chunk.getTable(), chunk.getRunId());

    out.output(KV.of(tableAndRunId, result));
  }

  /** Rewrites {@code chunk}. If it fails, it tries to delete the files it wrote. */
  RewriteResult rewrite(PlannedChunk chunk, SerializableTableSpec spec) {
    long startMillis = System.currentTimeMillis();
    String prefix = PlanRewriteFn.prefix(chunk.getTable(), chunk.getRunId());
    Table table = new SideInputTable(spec, catalogConfig);
    Schema planSchema =
        checkStateNotNull(
            table.schemas().get(chunk.getPlanSchemaId()),
            "%s%s",
            prefix,
            fromAnotherAttempt("schema " + chunk.getPlanSchemaId()));
    PartitionSpec outputSpec =
        checkStateNotNull(
            table.specs().get(chunk.getOutputSpecId()),
            "%s%s",
            prefix,
            fromAnotherAttempt("partition spec " + chunk.getOutputSpecId()));
    Schema writeSchema =
        chunk.getFormatVersion() >= 3
            ? MetadataColumns.schemaWithRowLineage(planSchema)
            : planSchema;

    @Nullable FanoutDataWriter<Record> writer = null;
    @Nullable String lastFile = null;
    RewriteResult result;
    try {
      writer =
          new FanoutDataWriter<>(
              new GenericFileWriterFactory.Builder(table).dataSchema(writeSchema).build(),
              OutputFileFactory.builderFor(table, chunk.getGroupIndex(), chunk.getChunkIndex())
                  .defaultSpec(outputSpec)
                  .operationId(chunk.getRunId() + "-" + UUID.randomUUID())
                  .build(),
              table.io(),
              chunk.getMaxOutputFileSize());
      PartitionKey partitionKey = new PartitionKey(outputSpec, writeSchema);
      InternalRecordWrapper wrapper = new InternalRecordWrapper(writeSchema.asStruct());
      RewriteRecordReader reader =
          new RewriteRecordReader(table, writeSchema, cacheDeleteFiles, chunk.getRunId());
      ImmutableList.Builder<RewriteResult.Input> inputs = ImmutableList.builder();
      for (FileScanTask task : chunk.getTasks()) {
        lastFile = task.file().location();
        try (CloseableIterable<Record> rows = reader.read(task)) {
          for (Record row : rows) {
            partitionKey.partition(wrapper.wrap(row));
            writer.write(row, outputSpec, partitionKey);
          }
        }
        inputs.add(
            RewriteResult.Input.of(
                task.file(),
                ImmutableList.copyOf(Iterables.filter(task.deletes(), ContentFileUtil::isDV)),
                task.start(),
                task.length()));
      }
      writer.close();
      result =
          RewriteResult.builder()
              .setTable(chunk.getTable())
              .setRunId(chunk.getRunId())
              .setGroupIndex(chunk.getGroupIndex())
              .setChunkIndex(chunk.getChunkIndex())
              .setInputs(inputs.build())
              .setOutputs(ImmutableList.copyOf(writer.result().dataFiles()))
              .build();
    } catch (Throwable e) {
      deleteOutputs(writer, table, e);
      throw new RuntimeException(
          String.format(
              "%sFailed to rewrite chunk %s of group %s %s. Files the run wrote may stay until"
                  + " orphan file removal.",
              prefix,
              chunk.getChunkIndex(),
              chunk.getGroupIndex(),
              lastFile == null ? "before it opened a data file" : "after it opened " + lastFile),
          e);
    }

    chunkRewriteMillis.update(System.currentTimeMillis() - startMillis);
    chunkInputBytes.update(chunk.getTasks().stream().mapToLong(FileScanTask::length).sum());
    LOG.debug(
        "{}Rewrote chunk {} of group {}.", prefix, chunk.getChunkIndex(), chunk.getGroupIndex());
    return result;
  }

  private static String fromAnotherAttempt(String missing) {
    return "The spec side input has no "
        + missing
        + ", so it came from another planning attempt. Run the job again, which plans from the"
        + " current table.";
  }

  /** Closes a failed chunk's writer and deletes its files. Its own failures join {@code cause}. */
  private static void deleteOutputs(
      @Nullable FanoutDataWriter<Record> writer, Table table, Throwable cause) {
    if (writer == null) {
      return;
    }
    try {
      writer.close();
      CatalogUtil.deleteFiles(
          table.io(),
          writer.result().dataFiles().stream().map(ContentFile::location).collect(toSet()),
          "data");
    } catch (Throwable e) {
      cause.addSuppressed(e);
    }
  }
}
