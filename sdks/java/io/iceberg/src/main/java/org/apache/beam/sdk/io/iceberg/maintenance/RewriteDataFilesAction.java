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

import static com.google.common.base.Preconditions.checkArgument;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.SerializableTableSpec;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.resourcehints.ResourceHints;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.iceberg.expressions.Expression;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Rewrites a table's data files into files of the target size, in one commit.
 *
 * <p>The output is a single {@link Row}, emitted at the end of the run. Its fields, in order:
 *
 * <ul>
 *   <li>{@code table} (STRING): the table, as passed to {@link #of}.
 *   <li>{@code snapshot_id} (INT64, nullable): the id of the snapshot that the rewrite committed.
 *   <li>{@code rewritten_data_files_count} (INT64): how many data files were replaced.
 *   <li>{@code added_data_files_count} (INT64): how many new data files replaced them.
 *   <li>{@code rewritten_bytes_count} (INT64): the total size of the replaced files, in bytes.
 *   <li>{@code removed_delete_files_count} (INT64): how many delete files were removed, by the
 *       rewrite and by {@code remove-dangling-deletes}.
 * </ul>
 *
 * <p>A run with nothing to rewrite still outputs a row. Its {@code snapshot_id} is null and its
 * counts are 0, except for any delete files that {@code remove-dangling-deletes} removed.
 */
@AutoValue
abstract class RewriteDataFilesAction extends PTransform<PBegin, PCollection<Row>> {
  abstract IcebergCatalogConfig getCatalogConfig();

  abstract String getTable();

  abstract List<String> getStringFilters();

  abstract List<Expression> getExpressionFilters();

  abstract Map<String, String> getOptions();

  abstract Map<String, String> getSnapshotProperties();

  abstract @Nullable String getPlanAndCommitMinRam();

  abstract Builder toBuilder();

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setCatalogConfig(IcebergCatalogConfig catalogConfig);

    abstract Builder setTable(String table);

    abstract Builder setStringFilters(List<String> stringFilters);

    abstract Builder setExpressionFilters(List<Expression> expressionFilters);

    abstract Builder setOptions(Map<String, String> options);

    abstract Builder setSnapshotProperties(Map<String, String> snapshotProperties);

    abstract Builder setPlanAndCommitMinRam(String planAndCommitMinRam);

    abstract RewriteDataFilesAction build();
  }

  static RewriteDataFilesAction of(IcebergCatalogConfig catalogConfig, String table) {
    return new AutoValue_RewriteDataFilesAction.Builder()
        .setCatalogConfig(catalogConfig)
        .setTable(table)
        .setStringFilters(ImmutableList.of())
        .setExpressionFilters(ImmutableList.of())
        .setOptions(ImmutableMap.of())
        .setSnapshotProperties(ImmutableMap.of())
        .build();
  }

  /** Adds a filter in IcebergIO's filter syntax, which ANDs with the filters set before it. */
  RewriteDataFilesAction withFilter(String filter) {
    return toBuilder()
        .setStringFilters(
            ImmutableList.<String>builder().addAll(getStringFilters()).add(filter).build())
        .build();
  }

  /** Adds a filter, which ANDs with the filters set before it. */
  RewriteDataFilesAction withFilter(Expression filter) {
    return toBuilder()
        .setExpressionFilters(
            ImmutableList.<Expression>builder().addAll(getExpressionFilters()).add(filter).build())
        .build();
  }

  /** Sets the rewrite's options, under Iceberg's option keys. A second call replaces the first. */
  RewriteDataFilesAction withOptions(Map<String, String> options) {
    Set<String> unsupported = Sets.difference(options.keySet(), RewriteOptions.KEYS);
    checkArgument(
        unsupported.isEmpty(),
        "Unsupported options %s. The supported ones are %s.",
        unsupported,
        RewriteOptions.KEYS);
    for (String key : RewriteOptions.BOOLEAN_KEYS) {
      String value = options.getOrDefault(key, "false");
      checkArgument(
          value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false"),
          "Option %s must be true or false, but is '%s'.",
          key,
          value);
    }
    return toBuilder().setOptions(ImmutableMap.copyOf(options)).build();
  }

  /**
   * Sets properties to add to the rewrite snapshot's summary. The separate snapshot that {@code
   * remove-dangling-deletes} commits doesn't get them. A second call replaces the first. Keys under
   * {@code beam.rewrite-data-files.} are reserved.
   */
  RewriteDataFilesAction withSnapshotProperties(Map<String, String> snapshotProperties) {
    for (String key : snapshotProperties.keySet()) {
      checkArgument(
          !key.startsWith(RewriteOptions.RESERVED_PREFIX),
          "Snapshot property key '%s' uses the reserved '%s' prefix. Choose a different key.",
          key,
          RewriteOptions.RESERVED_PREFIX);
    }
    return toBuilder().setSnapshotProperties(ImmutableMap.copyOf(snapshotProperties)).build();
  }

  /** Sets a {@code min_ram} resource hint on planning and the commit, and on no other step. */
  RewriteDataFilesAction withPlanAndCommitMinRam(String minRam) {
    checkArgument(
        !ResourceHints.create().withMinRam(minRam).hints().isEmpty(),
        "The min_ram must be more than zero, but is '%s'.",
        minRam);
    return toBuilder().setPlanAndCommitMinRam(minRam).build();
  }

  @Override
  public PCollection<Row> expand(PBegin input) {
    @Nullable String minRam = getPlanAndCommitMinRam();
    ResourceHints planAndCommitHints =
        minRam == null ? ResourceHints.create() : ResourceHints.create().withMinRam(minRam);
    Coder<KV<KV<String, String>, RewriteResult>> resultCoder =
        KvCoder.of(
            KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()),
            SerializableCoder.of(RewriteResult.class));
    PlanRewriteFn plan =
        new PlanRewriteFn(
            getCatalogConfig(), getStringFilters(), getExpressionFilters(), getOptions());
    PCollectionTuple planned =
        input
            .apply(Create.of(getTable()))
            .apply(
                "Plan",
                ParDo.of(plan)
                    .withOutputTags(
                        PlanRewriteFn.CHUNKS,
                        TupleTagList.of(PlanRewriteFn.SPEC).and(PlanRewriteFn.COUNT))
                    .setResourceHints(planAndCommitHints));
    PCollectionView<SerializableTableSpec> spec =
        planned
            .get(PlanRewriteFn.SPEC)
            .setCoder(SerializableTableSpec.getCoder())
            .apply(View.asSingleton());
    PCollection<KV<KV<String, String>, RewriteResult>> results =
        planned
            .get(PlanRewriteFn.CHUNKS)
            .setCoder(SerializableCoder.of(PlannedChunk.class))
            .apply(Reshuffle.viaRandomKey())
            .apply(
                "RewriteChunks",
                ParDo.of(new RewriteChunkFn(getCatalogConfig(), getOptions()))
                    .withSideInput(RewriteChunkFn.SPEC_SIDE_INPUT, spec))
            .setCoder(resultCoder);
    CommitRewriteFn commit =
        new CommitRewriteFn(getCatalogConfig(), getOptions(), getSnapshotProperties());
    return PCollectionList.of(planned.get(PlanRewriteFn.COUNT).setCoder(resultCoder))
        .and(results)
        .apply(Flatten.pCollections())
        .apply(GroupByKey.create())
        .apply(
            "Commit",
            // Dataflow's Runner v1 drops a hint set on a single-output ParDo
            ParDo.of(commit)
                .withOutputTags(CommitRewriteFn.OUTPUT, TupleTagList.empty())
                .setResourceHints(planAndCommitHints))
        .get(CommitRewriteFn.OUTPUT)
        .setRowSchema(CommitRewriteFn.OUTPUT_SCHEMA);
  }
}
