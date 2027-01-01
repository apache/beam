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
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plans the orphan file cleanup of each input table: describes what table metadata references, and
 * where to look for files that it does not reference.
 *
 * <p>For each table identifier, this loads current table metadata, on a table instance of its own,
 * checks that the table can be maintained ({@link MaintenanceChecks}), and emits, as in Iceberg's
 * Spark {@code DeleteOrphanFiles} action:
 *
 * <ul>
 *   <li>{@link #SNAPSHOTS}: a reachable {@link SnapshotDescriptor} for every snapshot in the
 *       metadata, whether a branch or tag references it or nothing does, for {@link WalkSnapshots}
 *       to read its manifest list and manifests.
 *   <li>{@link #REACHABLE_FILES}: the other files the metadata references, all reachable: the
 *       current metadata file and the metadata files in its metadata log, and the version hint file
 *       ({@link FileCategory#OTHER_METADATA}), and every statistics and partition statistics file
 *       ({@link FileCategory#STATISTICS}), including any whose snapshot is no longer in the
 *       metadata. As in Spark, only the metadata log of the current metadata file is followed, so
 *       older metadata files are orphans.
 *   <li>{@link #LISTINGS}: a {@link ListingDescriptor} for the table's location, with the cutoff
 *       and listing mode given to this function, for {@link ListStorage}.
 *   <li>{@link #PLANNED_TABLES}: the identifier of every planned table, so that tables without
 *       orphans still get a result.
 * </ul>
 *
 * <p>Everything a table emits is computed before any of it is emitted, so a table that fails emits
 * nothing but its failure: emitting candidates without all of the reachable files would delete
 * files that are still in use. A table that fails is passed to the {@link BadRecordRouter}, with
 * the table identifier as the record and {@link #PLANNING_FAILED} as the description. The default
 * {@link BadRecordRouter#THROWING_ROUTER} rethrows the failure; {@link
 * BadRecordRouter#RECORDING_ROUTER} emits a {@link BadRecord} to {@link
 * BadRecordRouter#BAD_RECORD_TAG} instead.
 *
 * <p>The metadata is read once, when the table is planned. Files written before the cutoff but
 * committed after planning are not reachable from this metadata, and are treated as orphans if they
 * are listed; as in Spark, orphan file cleanup must not run concurrently with commits that add such
 * files.
 */
class PlanOrphanCleanupFn extends DoFn<String, SnapshotDescriptor> {

  static final TupleTag<SnapshotDescriptor> SNAPSHOTS = new TupleTag<SnapshotDescriptor>() {};
  static final TupleTag<FileInfo> REACHABLE_FILES = new TupleTag<FileInfo>() {};
  static final TupleTag<ListingDescriptor> LISTINGS = new TupleTag<ListingDescriptor>() {};
  static final TupleTag<String> PLANNED_TABLES = new TupleTag<String>() {};

  static final String TABLES_PLANNED = "tablesPlanned";
  static final String SNAPSHOTS_DESCRIBED = "snapshotsDescribed";

  /** Describes a table that failed to be planned. */
  static final String PLANNING_FAILED =
      "Failed to plan the orphan file cleanup. Nothing was deleted from the table.";

  private static final String OPERATION = "delete orphan files";
  private static final Logger LOG = LoggerFactory.getLogger(PlanOrphanCleanupFn.class);

  private final IcebergCatalogConfig catalogConfig;
  private final long olderThanMillis;
  private final boolean usePrefixListing;
  private final BadRecordRouter badRecordRouter;
  private final Counter tablesPlanned = Metrics.counter(PlanOrphanCleanupFn.class, TABLES_PLANNED);
  private final Counter snapshotsDescribed =
      Metrics.counter(PlanOrphanCleanupFn.class, SNAPSHOTS_DESCRIBED);

  /**
   * Creates a planner.
   *
   * @param olderThanMillis the cutoff for listed files, resolved once by the caller
   * @param usePrefixListing whether to list with the table's {@code FileIO} prefix operations
   * @param badRecordRouter where failed tables go; with {@link BadRecordRouter#RECORDING_ROUTER},
   *     the {@code ParDo} must declare {@link BadRecordRouter#BAD_RECORD_TAG} as an output
   */
  PlanOrphanCleanupFn(
      IcebergCatalogConfig catalogConfig,
      long olderThanMillis,
      boolean usePrefixListing,
      BadRecordRouter badRecordRouter) {
    this.catalogConfig = catalogConfig;
    this.olderThanMillis = olderThanMillis;
    this.usePrefixListing = usePrefixListing;
    this.badRecordRouter = badRecordRouter;
  }

  /** What one table emits. */
  private static final class Plan {
    final List<SnapshotDescriptor> snapshots;
    final List<FileInfo> reachableFiles;
    final ListingDescriptor listing;

    Plan(
        List<SnapshotDescriptor> snapshots,
        List<FileInfo> reachableFiles,
        ListingDescriptor listing) {
      this.snapshots = snapshots;
      this.reachableFiles = reachableFiles;
      this.listing = listing;
    }
  }

  @ProcessElement
  public void processElement(@Element String tableIdentifier, MultiOutputReceiver output)
      throws Exception {
    Plan plan;
    try {
      plan = plan(tableIdentifier);
    } catch (RuntimeException e) {
      route(badRecordRouter, output, tableIdentifier, e);
      return;
    }

    tablesPlanned.inc();
    snapshotsDescribed.inc(plan.snapshots.size());
    for (SnapshotDescriptor snapshot : plan.snapshots) {
      output.get(SNAPSHOTS).output(snapshot);
    }
    for (FileInfo file : plan.reachableFiles) {
      output.get(REACHABLE_FILES).output(file);
    }
    output.get(LISTINGS).output(plan.listing);
    output.get(PLANNED_TABLES).output(tableIdentifier);
  }

  private Plan plan(String tableIdentifier) {
    // Plan from current metadata, on a table instance of our own: the instances in TableCache are
    // shared, and may hold metadata that is older than the table's.
    Table table =
        catalogConfig.catalog().loadTable(IcebergUtils.parseTableIdentifier(tableIdentifier));
    if (!(table instanceof HasTableOperations)) {
      throw new UnsupportedOperationException(
          String.format(
              "Cannot %s for table %s: %s does not expose table metadata",
              OPERATION, tableIdentifier, table.getClass().getName()));
    }
    MaintenanceChecks.checkGcEnabled(table, OPERATION);
    MaintenanceChecks.checkFormatVersionSupported(table, OPERATION);
    // Everything below comes from this one metadata object, so it describes one table state.
    TableMetadata metadata = ((HasTableOperations) table).operations().current();

    // Statistics files are emitted below, all of them, rather than attached to the descriptors,
    // which would leave out any whose snapshot is no longer in the metadata.
    List<SnapshotDescriptor> snapshots =
        SnapshotDescriptor.describe(
            tableIdentifier,
            metadata.snapshots(),
            true,
            ImmutableList.of(),
            ImmutableList.of(),
            ImmutableMap.of());

    // As ReachableFileUtil.metadataFileLocations(table, false), which Spark uses: the current
    // metadata file and its metadata log, without following older logs.
    List<FileInfo> reachableFiles = new ArrayList<>();
    String metadataFile =
        checkStateNotNull(
            metadata.metadataFileLocation(),
            "Cannot %s for table %s: its metadata has no file location",
            OPERATION,
            tableIdentifier);
    reachableFiles.add(otherMetadata(metadataFile, tableIdentifier));
    for (TableMetadata.MetadataLogEntry entry : metadata.previousFiles()) {
      reachableFiles.add(otherMetadata(entry.file(), tableIdentifier));
    }
    reachableFiles.add(
        otherMetadata(ReachableFileUtil.versionHintLocation(table), tableIdentifier));
    // As ReachableFileUtil.statisticsFilesLocations(table).
    for (StatisticsFile statistics : metadata.statisticsFiles()) {
      reachableFiles.add(
          FileInfo.of(statistics.path(), FileCategory.STATISTICS, true, tableIdentifier));
    }
    for (PartitionStatisticsFile statistics : metadata.partitionStatisticsFiles()) {
      reachableFiles.add(
          FileInfo.of(statistics.path(), FileCategory.STATISTICS, true, tableIdentifier));
    }

    ListingDescriptor listing =
        ListingDescriptor.of(
            tableIdentifier, metadata.location(), olderThanMillis, usePrefixListing);
    return new Plan(snapshots, reachableFiles, listing);
  }

  private static FileInfo otherMetadata(String location, String tableIdentifier) {
    return FileInfo.of(location, FileCategory.OTHER_METADATA, true, tableIdentifier);
  }

  /**
   * Logs the failure of table {@code tableIdentifier}, which the default router does not describe,
   * and passes it to {@code router}. An interruption is not a table failure: it is rethrown with
   * the thread's interrupt status restored, and the bundle fails.
   */
  static void route(
      BadRecordRouter router,
      MultiOutputReceiver output,
      String tableIdentifier,
      RuntimeException e)
      throws Exception {
    BatchDeleteFiles.rethrowIfInterrupted(e);
    LOG.warn("Failed to plan the orphan file cleanup of table {}", tableIdentifier, e);
    router.route(output, tableIdentifier, StringUtf8Coder.of(), e, PLANNING_FAILED);
  }
}
