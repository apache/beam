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
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler.DefaultErrorHandler;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollection.IsBounded;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * Expires old snapshots from Iceberg tables and deletes the files that only the expired snapshots
 * referenced.
 *
 * <p>The input is a bounded collection of table identifiers, in the dotted form ({@code db.table})
 * or the JSON form accepted by {@link org.apache.beam.sdk.io.iceberg.IcebergUtils}. The output has
 * an {@link ExpireSnapshotsResult} for each table that was processed, keyed by its canonical
 * identifier:
 *
 * <pre>{@code
 * PCollection<KV<String, ExpireSnapshotsResult>> results =
 *     pipeline
 *         .apply(Create.of("db.events", "db.clicks"))
 *         .apply(
 *             IcebergIO.expireSnapshots(catalogConfig)
 *                 .expireOlderThan(Instant.parse("2026-12-01T00:00:00Z"))
 *                 .retainLast(10));
 * }</pre>
 *
 * <h3>Options</h3>
 *
 * <p>The options mirror Iceberg's {@link org.apache.iceberg.ExpireSnapshots} API. An option that is
 * not set is not passed to Iceberg, so the table's own retention applies: {@code
 * history.expire.max-snapshot-age-ms} (5 days by default) and {@code
 * history.expire.min-snapshots-to-keep} (1 by default). The age and count options are defaults for
 * branches that do not set their own retention, and snapshots referenced by retained branches and
 * tags are never expired. Without {@link #expireOlderThan}, the age cutoff is computed by Iceberg
 * from the clock of the worker that commits the expiration.
 *
 * <p>{@link #expireSnapshotIds} applies the same snapshot IDs to every input table. IDs that are
 * not in a table are ignored, as in Iceberg; an ID that a retained branch or tag still references
 * fails the table. Iceberg may expire more snapshots than were requested, because it also applies
 * the table's retention, and the result counts every snapshot that was expired. Expiring snapshots
 * by ID may not remove the partition specs and schemas of snapshots that branch retention would
 * keep, even with {@link #cleanExpiredMetadata}.
 *
 * <h3>Steps and failure semantics</h3>
 *
 * <p>Each table is processed in these steps:
 *
 * <ol>
 *   <li>The table is loaded and validated: garbage collection must be enabled ({@code gc.enabled}),
 *       the format version must be at most 3, and Iceberg must accept the requested expiration. A
 *       shuffle that waits for every table to be validated separates this step from the next one,
 *       so that, in the default mode, an invalid table fails the pipeline before any table is
 *       changed.
 *   <li>The expiration is committed to the table's metadata, without deleting files.
 *   <li>The manifest lists and manifests of the expired snapshots and of the snapshots retained
 *       after the commit are read, and the files reachable only from expired snapshots are deleted
 *       in batches ({@link #withDeleteBatchSize}). Files are matched by exact location, separately
 *       for each table.
 * </ol>
 *
 * <p>Snapshots are expired in a metadata commit <em>before</em> any file is deleted. If the commit
 * succeeds and the work that follows it fails or is retried, the expired snapshots are no longer in
 * the table, so the retry finds nothing to expire, and the files that only they referenced remain
 * in storage. An orphan file cleanup removes them. The same applies when the outcome of the commit
 * is unknown. Only a metadata read and in-memory work follow the commit before the deletions are
 * planned, which keeps this window small. A table whose commit succeeded in an earlier attempt
 * reports no expired snapshots in its result.
 *
 * <p>By default, a table that fails any step fails the pipeline. Tables in the same pipeline that
 * were already committed are not rolled back, and their unreferenced files remain until an orphan
 * file cleanup removes them.
 *
 * <p>With {@link #withErrorHandler}, a table that fails validation, the commit, or the metadata
 * read that follows the commit is instead sent to the error handler as a {@link BadRecord} whose
 * record is the table identifier (in canonical form, if it could be parsed), and the other tables
 * continue. The record's description says whether the table may have been changed. A table sent to
 * the error handler has no result. Failures to read manifest lists or manifests while finding the
 * files to delete still fail the pipeline, because skipping a retained snapshot's metadata could
 * delete files that are still in use. Such a failure can come after this and other tables were
 * committed, whose unreferenced files then remain until an orphan file cleanup removes them.
 *
 * <p>The input is processed in the global window, whatever its windowing, so that each table is
 * committed at most once and every table is validated before any table is committed. The results
 * are in the global window.
 *
 * <p>Failed deletions do not fail the pipeline: they are logged, counted in the {@code
 * failedFileDeletions} metric, and not counted in the result. Some {@code FileIO} implementations
 * do not report every failed deletion.
 *
 * <p>Tables that share files with other tables must disable garbage collection ({@code
 * gc.enabled=false}), because a file that only expired snapshots of one table reference may still
 * be used by another table.
 *
 * <h3>Concurrent commits</h3>
 *
 * <p>The table's metadata is captured just before the expiration is committed, and a concurrent
 * commit may land in between. A snapshot that another writer adds is never treated as expired. A
 * snapshot that another writer expires first is treated as expired, and its files are deleted only
 * if no snapshot retained after the commit references them.
 *
 * <h3>Comparison with Spark</h3>
 *
 * <p>This transform matches Iceberg's Spark {@code ExpireSnapshots} action, which expires snapshots
 * from one table, with these differences: many tables are processed in one pipeline, each with its
 * own result; every table is validated before any table is committed; failed tables can be sent to
 * an error handler instead of failing the pipeline; the result also counts the expired snapshots;
 * file deletion can be turned off with {@link #cleanExpiredFiles}; and files are deleted in batches
 * of {@link #withDeleteBatchSize} rather than with a custom delete function.
 */
@AutoValue
public abstract class ExpireSnapshots
    extends PTransform<PCollection<String>, PCollection<KV<String, ExpireSnapshotsResult>>> {

  abstract IcebergCatalogConfig getCatalogConfig();

  abstract PlanExpireSnapshotsFn.Options getOptions();

  abstract boolean getCleanExpiredFiles();

  abstract int getDeleteBatchSize();

  abstract BadRecordRouter getBadRecordRouter();

  abstract ErrorHandler<BadRecord, ?> getBadRecordErrorHandler();

  abstract Builder toBuilder();

  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setCatalogConfig(IcebergCatalogConfig catalogConfig);

    abstract Builder setOptions(PlanExpireSnapshotsFn.Options options);

    abstract Builder setCleanExpiredFiles(boolean cleanExpiredFiles);

    abstract Builder setDeleteBatchSize(int deleteBatchSize);

    abstract Builder setBadRecordRouter(BadRecordRouter badRecordRouter);

    abstract Builder setBadRecordErrorHandler(ErrorHandler<BadRecord, ?> badRecordErrorHandler);

    abstract ExpireSnapshots build();
  }

  /**
   * Returns a transform that expires snapshots from tables in the catalog of {@code catalogConfig},
   * with every option unset. Prefer {@code IcebergIO.expireSnapshots(catalogConfig)}.
   */
  public static ExpireSnapshots of(IcebergCatalogConfig catalogConfig) {
    checkArgumentNotNull(catalogConfig, "catalogConfig must not be null");
    return new AutoValue_ExpireSnapshots.Builder()
        .setCatalogConfig(catalogConfig)
        .setOptions(PlanExpireSnapshotsFn.Options.defaults())
        .setCleanExpiredFiles(true)
        .setDeleteBatchSize(BatchDeleteFiles.DEFAULT_BATCH_SIZE)
        .setBadRecordRouter(BadRecordRouter.THROWING_ROUTER)
        .setBadRecordErrorHandler(new DefaultErrorHandler<>())
        .build();
  }

  /**
   * Expires snapshots older than {@code timestamp}, subject to retention. A default for branches
   * that do not set their own maximum snapshot age. Defaults to the table's {@code
   * history.expire.max-snapshot-age-ms} before the time of the commit.
   */
  public ExpireSnapshots expireOlderThan(Instant timestamp) {
    checkArgumentNotNull(timestamp, "timestamp must not be null");
    return withOptions(
        getOptions().toBuilder().setExpireOlderThanMillis(timestamp.getMillis()).build());
  }

  /**
   * Keeps at least {@code numSnapshots} ancestors of each branch's current snapshot. A default for
   * branches that do not set their own minimum. Defaults to the table's {@code
   * history.expire.min-snapshots-to-keep}.
   *
   * @throws IllegalArgumentException if {@code numSnapshots} is less than 1
   */
  public ExpireSnapshots retainLast(int numSnapshots) {
    return withOptions(getOptions().toBuilder().setRetainLast(numSnapshots).build());
  }

  /**
   * Expires the snapshots with the given IDs from every input table, in addition to the snapshots
   * that retention expires. IDs that are not in a table are ignored. Replaces any IDs set before.
   */
  public ExpireSnapshots expireSnapshotIds(List<Long> snapshotIds) {
    checkArgumentNotNull(snapshotIds, "snapshotIds must not be null");
    return withOptions(
        getOptions().toBuilder().setSnapshotIds(ImmutableList.copyOf(snapshotIds)).build());
  }

  /**
   * Whether to remove the partition specs and schemas that no retained snapshot uses from table
   * metadata. Defaults to false, as in Iceberg.
   */
  public ExpireSnapshots cleanExpiredMetadata(boolean clean) {
    return withOptions(getOptions().toBuilder().setCleanExpiredMetadata(clean).build());
  }

  /**
   * Whether to delete the files that only the expired snapshots referenced. Defaults to true.
   *
   * <p>When false, snapshots are still expired, but no files are deleted, and the result's file
   * counts are the files that would have been deleted. This is not a dry run.
   */
  public ExpireSnapshots cleanExpiredFiles(boolean clean) {
    return toBuilder().setCleanExpiredFiles(clean).build();
  }

  /**
   * Deletes at most {@code batchSize} files of a table in each delete request. Defaults to 10,000.
   *
   * @throws IllegalArgumentException if {@code batchSize} is not positive
   */
  public ExpireSnapshots withDeleteBatchSize(int batchSize) {
    checkArgument(batchSize > 0, "Batch size must be positive, but was %s", batchSize);
    return toBuilder().setDeleteBatchSize(batchSize).build();
  }

  /**
   * Sends tables that fail validation, the commit, or the metadata read after the commit to {@code
   * errorHandler} instead of failing the pipeline. See the class documentation for which failures
   * are sent and what their descriptions mean.
   */
  public ExpireSnapshots withErrorHandler(ErrorHandler<BadRecord, ?> errorHandler) {
    checkArgumentNotNull(errorHandler, "errorHandler must not be null");
    return toBuilder()
        .setBadRecordErrorHandler(errorHandler)
        .setBadRecordRouter(BadRecordRouter.RECORDING_ROUTER)
        .build();
  }

  private ExpireSnapshots withOptions(PlanExpireSnapshotsFn.Options options) {
    return toBuilder().setOptions(options).build();
  }

  @Override
  public PCollection<KV<String, ExpireSnapshotsResult>> expand(PCollection<String> tables) {
    checkArgument(
        tables.isBounded() == IsBounded.BOUNDED,
        "ExpireSnapshots requires a bounded input collection of table identifiers");
    Pipeline pipeline = tables.getPipeline();
    Coder<SnapshotDescriptor> descriptorCoder;
    Coder<ExpireSnapshotsResult> resultCoder;
    try {
      descriptorCoder = pipeline.getSchemaRegistry().getSchemaCoder(SnapshotDescriptor.class);
      resultCoder = pipeline.getSchemaRegistry().getSchemaCoder(ExpireSnapshotsResult.class);
    } catch (NoSuchSchemaException e) {
      throw new IllegalStateException("Maintenance types must have schemas", e);
    }
    KvCoder<String, ExpireSnapshotsResult> keyedResultCoder =
        KvCoder.of(StringUtf8Coder.of(), resultCoder);

    PCollectionTuple validated =
        tables
            .apply(
                "GlobalWindow",
                Window.<String>into(new GlobalWindows())
                    .triggering(DefaultTrigger.of())
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply(
                "Validate",
                ParDo.of(
                        new ValidateExpirationFn(
                            getCatalogConfig(), getOptions(), getBadRecordRouter()))
                    .withOutputTags(
                        ValidateExpirationFn.VALID_TABLES,
                        TupleTagList.of(BadRecordRouter.BAD_RECORD_TAG)));
    addErrors(validated);

    // Removing duplicates shuffles the tables, and a shuffle in a bounded pipeline completes only
    // after every table is validated, so no table is committed before all of them are validated.
    PCollectionTuple planned =
        validated
            .get(ValidateExpirationFn.VALID_TABLES)
            .setCoder(StringUtf8Coder.of())
            .apply("Distinct", Distinct.create())
            .apply(
                "Expire",
                ParDo.of(
                        new PlanExpireSnapshotsFn(
                            getCatalogConfig(), getOptions(), getBadRecordRouter()))
                    .withOutputTags(
                        PlanExpireSnapshotsFn.SNAPSHOTS,
                        TupleTagList.of(PlanExpireSnapshotsFn.EXPIRED_COUNTS)
                            .and(BadRecordRouter.BAD_RECORD_TAG)));
    addErrors(planned);

    PCollection<KV<String, ExpireSnapshotsResult>> expired =
        planned
            .get(PlanExpireSnapshotsFn.EXPIRED_COUNTS)
            .setCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of()))
            .apply("ExpiredSnapshotsResults", MapElements.via(new ExpiredToResult()))
            .setCoder(keyedResultCoder);

    PCollection<KV<String, ExpireSnapshotsResult>> deleted =
        planned
            .get(PlanExpireSnapshotsFn.SNAPSHOTS)
            .setCoder(descriptorCoder)
            .apply("WalkSnapshots", WalkSnapshots.of(getCatalogConfig()))
            .apply("FindUnreachableFiles", SetDifference.exactLocations())
            .apply(
                "DeleteFiles",
                BatchDeleteFiles.of(getCatalogConfig())
                    .withBatchSize(getDeleteBatchSize())
                    .withDeleteEnabled(getCleanExpiredFiles()))
            .apply("DeletedFilesResults", MapElements.via(new CountsToResult()))
            .setCoder(keyedResultCoder);

    return PCollectionList.of(expired)
        .and(deleted)
        .apply("Flatten", Flatten.pCollections())
        .apply("SumPerTable", Combine.perKey(ExpireSnapshotsResult.sum()))
        .setCoder(keyedResultCoder);
  }

  private void addErrors(PCollectionTuple outputs) {
    getBadRecordErrorHandler()
        .addErrorCollection(
            outputs
                .get(BadRecordRouter.BAD_RECORD_TAG)
                .setCoder(BadRecord.getCoder(outputs.getPipeline())));
  }

  @Override
  public void populateDisplayData(DisplayData.Builder builder) {
    super.populateDisplayData(builder);
    PlanExpireSnapshotsFn.Options options = getOptions();
    Long expireOlderThanMillis = options.getExpireOlderThanMillis();
    builder
        .addIfNotNull(
            DisplayData.item(
                    "expireOlderThan",
                    expireOlderThanMillis == null ? null : new Instant(expireOlderThanMillis))
                .withLabel("Expire Snapshots Older Than"))
        .addIfNotNull(
            DisplayData.item("retainLast", options.getRetainLast())
                .withLabel("Snapshots to Retain"))
        .addIfNotNull(
            DisplayData.item("cleanExpiredMetadata", options.getCleanExpiredMetadata())
                .withLabel("Clean Expired Metadata"))
        .add(
            DisplayData.item("cleanExpiredFiles", getCleanExpiredFiles())
                .withLabel("Clean Expired Files"))
        .add(
            DisplayData.item("deleteBatchSize", getDeleteBatchSize())
                .withLabel("Delete Batch Size"));
    if (!options.getSnapshotIds().isEmpty()) {
      builder.add(
          DisplayData.item("snapshotIds", options.getSnapshotIds().toString())
              .withLabel("Snapshot IDs to Expire"));
    }
  }

  private static class ExpiredToResult
      extends SimpleFunction<KV<String, Long>, KV<String, ExpireSnapshotsResult>> {
    @Override
    public KV<String, ExpireSnapshotsResult> apply(KV<String, Long> expired) {
      return KV.of(expired.getKey(), ExpireSnapshotsResult.ofExpiredSnapshots(expired.getValue()));
    }
  }

  private static class CountsToResult
      extends SimpleFunction<KV<String, FileCategoryCounts>, KV<String, ExpireSnapshotsResult>> {
    @Override
    public KV<String, ExpireSnapshotsResult> apply(KV<String, FileCategoryCounts> counts) {
      return KV.of(counts.getKey(), ExpireSnapshotsResult.fromCounts(counts.getValue()));
    }
  }
}
