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
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Expires snapshots from each input table with a metadata-only commit, and describes the snapshots
 * whose files must be compared to find the files that can be deleted.
 *
 * <p>For each table identifier, this loads current table metadata, checks that the table can be
 * maintained ({@link MaintenanceChecks}), captures the metadata before the commit, and commits the
 * expiration with Iceberg's {@link org.apache.iceberg.ExpireSnapshots} without deleting any files.
 * Options that are not set are not passed to Iceberg, so the table's properties ({@code
 * history.expire.max-snapshot-age-ms}, {@code history.expire.min-snapshots-to-keep}) apply, as in
 * Iceberg's Spark {@code ExpireSnapshots} action. As in Iceberg, the age and count options are
 * defaults for branches that do not set their own retention, and without {@code expireOlderThan}
 * the age cutoff is computed by Iceberg from the worker's clock.
 *
 * <p>The expired snapshots are the snapshots in the metadata before the commit that are not in the
 * metadata after it. This may include more snapshots than were requested by ID, because Iceberg
 * also expires snapshots past the table's retention. Outputs:
 *
 * <ul>
 *   <li>{@link #SNAPSHOTS}: a {@link SnapshotDescriptor} for each expired snapshot, as a deletion
 *       candidate carrying the metadata's statistics files and every partition spec from before the
 *       commit, and for each retained snapshot, as reachable with the metadata after the commit.
 *       Nothing is emitted for a table with no expired snapshots.
 *   <li>{@link #EXPIRED_COUNTS}: the number of expired snapshots of every table, including zero.
 * </ul>
 *
 * <p>A table that fails is passed to the {@link BadRecordRouter}, with the table identifier as the
 * record and a description of whether the table may have been changed ({@link
 * #FAILED_BEFORE_COMMIT}, {@link #COMMIT_FAILED}, {@link #COMMIT_OUTCOME_UNKNOWN}, {@link
 * #FAILED_AFTER_COMMIT}). The default {@link BadRecordRouter#THROWING_ROUTER} rethrows the failure;
 * {@link BadRecordRouter#RECORDING_ROUTER} emits a {@link BadRecord} to {@link
 * BadRecordRouter#BAD_RECORD_TAG} instead, and nothing else is emitted for the table.
 *
 * <p>The commit is not idempotent. If the bundle is retried after the commit succeeds, the retry
 * finds nothing to expire, and the files that only the expired snapshots referenced remain in
 * storage until an orphan-file cleanup removes them. The same happens if the commit's outcome is
 * unknown ({@code CommitStateUnknownException}) or if reading the metadata after the commit fails.
 * Only that read and in-memory work follow the commit, which keeps the window small.
 *
 * <p>As in Iceberg's Spark action, the metadata is captured before the commit, and a concurrent
 * commit can land in between. A snapshot that another writer adds is not in the captured metadata,
 * so it is never treated as expired; a snapshot that another writer expires first is treated as
 * expired, and its files are still compared against the snapshots retained after the commit.
 */
class PlanExpireSnapshotsFn extends DoFn<String, SnapshotDescriptor> {

  static final TupleTag<SnapshotDescriptor> SNAPSHOTS = new TupleTag<SnapshotDescriptor>() {};
  static final TupleTag<KV<String, Long>> EXPIRED_COUNTS = new TupleTag<KV<String, Long>>() {};

  static final String TABLES_PROCESSED = "tablesProcessed";
  static final String SNAPSHOTS_EXPIRED = "snapshotsExpired";

  /** Describes a table that failed before the expiration was committed. */
  static final String FAILED_BEFORE_COMMIT =
      "Failed to expire snapshots before committing. The table was not changed.";

  /** Describes a table whose expiration commit failed. */
  static final String COMMIT_FAILED =
      "Failed to commit the snapshot expiration. The table was not changed.";

  /** Describes a table whose expiration commit may or may not have succeeded. */
  static final String COMMIT_OUTCOME_UNKNOWN =
      "The outcome of the snapshot expiration commit is unknown. If snapshots were expired, no"
          + " files were deleted: run an orphan file cleanup to remove the files that only the"
          + " expired snapshots referenced.";

  /** Describes a table whose expiration was committed, but whose deletions were not planned. */
  static final String FAILED_AFTER_COMMIT =
      "The snapshot expiration was committed, but planning the file deletions failed and no files"
          + " were deleted. If snapshots were expired, run an orphan file cleanup to remove the"
          + " files that only the expired snapshots referenced.";

  private static final Logger LOG = LoggerFactory.getLogger(PlanExpireSnapshotsFn.class);

  private final IcebergCatalogConfig catalogConfig;
  private final Options options;
  private final BadRecordRouter badRecordRouter;
  private final Counter tablesProcessed =
      Metrics.counter(PlanExpireSnapshotsFn.class, TABLES_PROCESSED);
  private final Counter snapshotsExpired =
      Metrics.counter(PlanExpireSnapshotsFn.class, SNAPSHOTS_EXPIRED);

  /** Creates a planner that rethrows failures. */
  PlanExpireSnapshotsFn(IcebergCatalogConfig catalogConfig, Options options) {
    this(catalogConfig, options, BadRecordRouter.THROWING_ROUTER);
  }

  /**
   * Creates a planner that passes failed tables to {@code badRecordRouter}. With {@link
   * BadRecordRouter#RECORDING_ROUTER}, the {@code ParDo} must declare {@link
   * BadRecordRouter#BAD_RECORD_TAG} as an output.
   */
  PlanExpireSnapshotsFn(
      IcebergCatalogConfig catalogConfig, Options options, BadRecordRouter badRecordRouter) {
    this.catalogConfig = catalogConfig;
    this.options = options;
    this.badRecordRouter = badRecordRouter;
  }

  /** The expiration options. Unset options use Iceberg's defaults and the table's properties. */
  @AutoValue
  abstract static class Options implements Serializable {

    /**
     * The age cutoff, in milliseconds since the epoch: snapshots older than this are expired,
     * subject to retention. A default for branches that do not set their own maximum age.
     */
    abstract @Nullable Long getExpireOlderThanMillis();

    /**
     * The minimum number of ancestor snapshots to keep. A default for branches that do not set
     * their own minimum.
     */
    abstract @Nullable Integer getRetainLast();

    /** Snapshot IDs to expire. */
    abstract ImmutableList<Long> getSnapshotIds();

    /** Whether to remove partition specs and schemas that no retained snapshot uses. */
    abstract @Nullable Boolean getCleanExpiredMetadata();

    /** Returns options in which nothing is set. */
    static Options defaults() {
      return builder().build();
    }

    static Builder builder() {
      return new AutoValue_PlanExpireSnapshotsFn_Options.Builder()
          .setSnapshotIds(ImmutableList.of());
    }

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setExpireOlderThanMillis(@Nullable Long millis);

      abstract Builder setRetainLast(@Nullable Integer retainLast);

      abstract Builder setSnapshotIds(ImmutableList<Long> snapshotIds);

      abstract Builder setCleanExpiredMetadata(@Nullable Boolean clean);

      abstract Options autoBuild();

      /**
       * Builds the options, validating {@code retainLast} as Iceberg does.
       *
       * @throws IllegalArgumentException if {@code retainLast} is set and less than 1
       */
      Options build() {
        Options options = autoBuild();
        Integer retainLast = options.getRetainLast();
        checkArgument(
            retainLast == null || retainLast >= 1,
            "Number of snapshots to retain must be at least 1, cannot be: %s",
            retainLast);
        return options;
      }
    }
  }

  @ProcessElement
  public void processElement(@Element String tableIdentifier, MultiOutputReceiver output)
      throws Exception {
    TableOperations operations;
    TableMetadata before;
    List<Snapshot> beforeSnapshots;
    org.apache.iceberg.ExpireSnapshots expiration;
    try {
      // Plan from current metadata, on a table instance of our own: the instances in TableCache
      // are shared by other threads, which may refresh their metadata concurrently, so metadata
      // read through them after the commit could be older than the metadata read before it.
      Table table =
          catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(tableIdentifier));
      MaintenanceChecks.checkGcEnabled(table, "expire snapshots");
      operations = operations(table, tableIdentifier);
      MaintenanceChecks.checkFormatVersionSupported(table, "expire snapshots");
      // The metadata objects are immutable, so each captures the table at one point in time.
      before = operations.current();
      beforeSnapshots = before.snapshots();
      expiration = configure(table, options);
    } catch (RuntimeException e) {
      route(badRecordRouter, output, tableIdentifier, e, FAILED_BEFORE_COMMIT);
      return;
    }

    try {
      commit(expiration, tableIdentifier);
    } catch (RuntimeException e) {
      String description = notCommitted(e) ? COMMIT_FAILED : COMMIT_OUTCOME_UNKNOWN;
      route(badRecordRouter, output, tableIdentifier, e, description);
      return;
    }

    // Everything is computed before anything is emitted, so that a failure here emits nothing for
    // the table: emitting deletion candidates without all of the reachable snapshots would delete
    // files that are still in use.
    List<Snapshot> expired = new ArrayList<>();
    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    try {
      TableMetadata after = operations.refresh();
      Set<Long> retainedIds = new HashSet<>();
      for (Snapshot snapshot : after.snapshots()) {
        retainedIds.add(snapshot.snapshotId());
      }
      for (Snapshot snapshot : beforeSnapshots) {
        if (!retainedIds.contains(snapshot.snapshotId())) {
          expired.add(snapshot);
        }
      }
      if (!expired.isEmpty()) {
        // Expired snapshots are read with the metadata from before the commit, which still has
        // their statistics files and partition specs; retained snapshots with the metadata after.
        descriptors.addAll(
            SnapshotDescriptor.describe(
                tableIdentifier,
                expired,
                false,
                before.statisticsFiles(),
                before.partitionStatisticsFiles(),
                before.specsById()));
        descriptors.addAll(
            SnapshotDescriptor.describe(
                tableIdentifier,
                after.snapshots(),
                true,
                after.statisticsFiles(),
                after.partitionStatisticsFiles(),
                ImmutableMap.of()));
      }
    } catch (RuntimeException e) {
      route(badRecordRouter, output, tableIdentifier, e, FAILED_AFTER_COMMIT);
      return;
    }

    tablesProcessed.inc();
    snapshotsExpired.inc(expired.size());
    output.get(EXPIRED_COUNTS).output(KV.of(tableIdentifier, (long) expired.size()));
    for (SnapshotDescriptor descriptor : descriptors) {
      output.get(SNAPSHOTS).output(descriptor);
    }
  }

  /**
   * Returns Iceberg's expiration of {@code table} with the {@code options} that are set, configured
   * not to delete files.
   */
  static org.apache.iceberg.ExpireSnapshots configure(Table table, Options options) {
    org.apache.iceberg.ExpireSnapshots expire = table.expireSnapshots().cleanExpiredFiles(false);
    Long expireOlderThanMillis = options.getExpireOlderThanMillis();
    if (expireOlderThanMillis != null) {
      expire = expire.expireOlderThan(expireOlderThanMillis);
    }
    Integer retainLast = options.getRetainLast();
    if (retainLast != null) {
      expire = expire.retainLast(retainLast);
    }
    for (long snapshotId : options.getSnapshotIds()) {
      expire = expire.expireSnapshotId(snapshotId);
    }
    Boolean cleanExpiredMetadata = options.getCleanExpiredMetadata();
    if (cleanExpiredMetadata != null) {
      expire = expire.cleanExpiredMetadata(cleanExpiredMetadata);
    }
    return expire;
  }

  /** Commits {@code expiration}, adding the table to the message of an invalid request. */
  private static void commit(
      org.apache.iceberg.ExpireSnapshots expiration, String tableIdentifier) {
    try {
      expiration.commit();
    } catch (IllegalArgumentException e) {
      throw withTable(e, tableIdentifier);
    }
  }

  /**
   * Returns {@code e} with {@code tableIdentifier} in its message. Iceberg rejects an expiration
   * with an {@link IllegalArgumentException}, for example "Cannot expire N. Still referenced by
   * refs: [tag]", before committing.
   */
  static IllegalArgumentException withTable(IllegalArgumentException e, String tableIdentifier) {
    return new IllegalArgumentException(
        String.format("Cannot expire snapshots of table %s: %s", tableIdentifier, e.getMessage()),
        e);
  }

  /**
   * Returns whether a failed commit is known not to have changed the table. As in Iceberg's strict
   * cleanup, only failures marked {@link CleanableFailure} (such as {@code CommitFailedException}
   * and {@code ValidationException}) are known not to have committed, along with requests that
   * Iceberg rejected before committing ({@link IllegalArgumentException}). Any other failure,
   * including {@code CommitStateUnknownException}, may have committed.
   */
  static boolean notCommitted(RuntimeException e) {
    return e instanceof CleanableFailure || e instanceof IllegalArgumentException;
  }

  /**
   * Logs the failure of table {@code tableIdentifier} with {@code description}, which the default
   * router does not report, and passes it to {@code router}. An interruption is not a table
   * failure: if the thread was interrupted, or {@code e} was caused by an {@link
   * InterruptedException} or {@link java.io.InterruptedIOException}, the exception is rethrown with
   * the thread's interrupt status restored, and the bundle fails.
   */
  static void route(
      BadRecordRouter router,
      MultiOutputReceiver output,
      String tableIdentifier,
      RuntimeException e,
      String description)
      throws Exception {
    BatchDeleteFiles.rethrowIfInterrupted(e);
    LOG.warn("Failed to expire snapshots of table {}. {}", tableIdentifier, description, e);
    router.route(output, tableIdentifier, StringUtf8Coder.of(), e, description);
  }

  static TableOperations operations(Table table, String tableIdentifier) {
    if (!(table instanceof HasTableOperations)) {
      throw new UnsupportedOperationException(
          String.format(
              "Cannot expire snapshots of table %s: %s does not expose table metadata",
              tableIdentifier, table.getClass().getName()));
    }
    return ((HasTableOperations) table).operations();
  }
}
