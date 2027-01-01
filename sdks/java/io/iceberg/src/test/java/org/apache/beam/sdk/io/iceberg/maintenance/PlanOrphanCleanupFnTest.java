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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TableCache;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PlanOrphanCleanupFnTest {

  private static final long CUTOFF = 1_234_567L;

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  private IcebergCatalogConfig catalogConfig() {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(
            ImmutableMap.of(
                "type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP, "warehouse", warehouse.location))
        .build();
  }

  private Table createTable(String name, Map<String, String> properties) {
    return warehouse.createTable(
        TableIdentifier.of("default", name), TestFixtures.SCHEMA, null, properties);
  }

  private Table createTable(String name) {
    return createTable(name, ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
  }

  private Table reload(String name) {
    return warehouse.loadTable(TableIdentifier.of("default", name));
  }

  private DataFile dataFile(Table table, String name) {
    return DataFiles.builder(table.spec())
        .withPath(warehouse.location + "/data/" + table.name() + "/" + name)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10L)
        .withRecordCount(1L)
        .build();
  }

  private Snapshot append(Table table, String name) {
    table.newAppend().appendFile(dataFile(table, name)).commit();
    return table.currentSnapshot();
  }

  private PCollectionTuple plan(
      boolean usePrefixListing, BadRecordRouter router, String... tableIds) throws Exception {
    TupleTagList additionalTags =
        TupleTagList.of(PlanOrphanCleanupFn.REACHABLE_FILES)
            .and(PlanOrphanCleanupFn.LISTINGS)
            .and(PlanOrphanCleanupFn.PLANNED_TABLES);
    if (router == BadRecordRouter.RECORDING_ROUTER) {
      additionalTags = additionalTags.and(BadRecordRouter.BAD_RECORD_TAG);
    }
    PCollectionTuple planned =
        pipeline
            .apply(Create.of(ImmutableList.copyOf(tableIds)))
            .apply(
                ParDo.of(new PlanOrphanCleanupFn(catalogConfig(), CUTOFF, usePrefixListing, router))
                    .withOutputTags(PlanOrphanCleanupFn.SNAPSHOTS, additionalTags));
    SchemaRegistry schemas = SchemaRegistry.createDefault();
    planned
        .get(PlanOrphanCleanupFn.SNAPSHOTS)
        .setCoder(schemas.getSchemaCoder(SnapshotDescriptor.class));
    planned
        .get(PlanOrphanCleanupFn.REACHABLE_FILES)
        .setCoder(schemas.getSchemaCoder(FileInfo.class));
    planned
        .get(PlanOrphanCleanupFn.LISTINGS)
        .setCoder(schemas.getSchemaCoder(ListingDescriptor.class));
    planned.get(PlanOrphanCleanupFn.PLANNED_TABLES).setCoder(StringUtf8Coder.of());
    if (router == BadRecordRouter.RECORDING_ROUTER) {
      planned.get(BadRecordRouter.BAD_RECORD_TAG).setCoder(BadRecord.getCoder(pipeline));
    }
    return planned;
  }

  private PCollectionTuple plan(String... tableIds) throws Exception {
    return plan(false, BadRecordRouter.THROWING_ROUTER, tableIds);
  }

  /** Summarizes each descriptor as "table:snapshotId:reachable". */
  private static PCollection<String> summaries(PCollectionTuple planned) {
    return planned
        .get(PlanOrphanCleanupFn.SNAPSHOTS)
        .apply(
            "Summarize",
            MapElements.into(TypeDescriptors.strings())
                .via(
                    d ->
                        d.getTableIdentifier() + ":" + d.getSnapshotId() + ":" + d.getReachable()));
  }

  private static List<String> summaries(String tableId, Iterable<Snapshot> snapshots) {
    List<String> summaries = new ArrayList<>();
    for (Snapshot snapshot : snapshots) {
      summaries.add(tableId + ":" + snapshot.snapshotId() + ":true");
    }
    return summaries;
  }

  private static TableMetadata metadata(Table table) {
    return ((HasTableOperations) table).operations().current();
  }

  /** The current metadata file, the files in its metadata log, and the version hint. */
  private static List<FileInfo> otherMetadata(String tableId, Table table) {
    TableMetadata metadata = metadata(table);
    List<FileInfo> files = new ArrayList<>();
    files.add(
        FileInfo.of(
            checkStateNotNull(metadata.metadataFileLocation()),
            FileCategory.OTHER_METADATA,
            true,
            tableId));
    for (TableMetadata.MetadataLogEntry entry : metadata.previousFiles()) {
      files.add(FileInfo.of(entry.file(), FileCategory.OTHER_METADATA, true, tableId));
    }
    files.add(
        FileInfo.of(
            table.location() + "/metadata/version-hint.text",
            FileCategory.OTHER_METADATA,
            true,
            tableId));
    return files;
  }

  private static long counter(PipelineResult result, String name) {
    long total = 0;
    for (MetricResult<Long> counter :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(PlanOrphanCleanupFn.class, name))
                    .build())
            .getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  @Test
  public void testPlansEverySnapshotAndEveryReferencedFile() throws Exception {
    String tableId = "default.everything";
    Table table = createTable("everything");
    Snapshot tagged = append(table, "a.parquet");
    table.manageSnapshots().createTag("audit", tagged.snapshotId()).commit();
    Snapshot main = append(table, "b.parquet");
    table.manageSnapshots().createBranch("dev", main.snapshotId()).commit();
    table.newAppend().appendFile(dataFile(table, "dev.parquet")).toBranch("dev").commit();
    append(table, "rolled-back.parquet");
    // Rolling back leaves the last snapshot in the metadata, referenced by nothing.
    table.manageSnapshots().rollbackTo(main.snapshotId()).commit();
    String statistics = warehouse.location + "/metadata/everything.stats";
    String partitionStatistics = warehouse.location + "/metadata/everything-partition.stats";
    table
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(main.snapshotId(), statistics, 10L, 5L, ImmutableList.of()))
        .commit();
    table
        .updatePartitionStatistics()
        .setPartitionStatistics(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(tagged.snapshotId())
                .path(partitionStatistics)
                .fileSizeInBytes(10L)
                .build())
        .commit();
    table = reload("everything");
    assertEquals(4, ImmutableList.copyOf(table.snapshots()).size());

    List<FileInfo> reachableFiles = otherMetadata(tableId, table);
    reachableFiles.add(FileInfo.of(statistics, FileCategory.STATISTICS, true, tableId));
    reachableFiles.add(FileInfo.of(partitionStatistics, FileCategory.STATISTICS, true, tableId));

    PCollectionTuple planned = plan(tableId);
    PAssert.that(summaries(planned)).containsInAnyOrder(summaries(tableId, table.snapshots()));
    PAssert.that(planned.get(PlanOrphanCleanupFn.REACHABLE_FILES))
        .containsInAnyOrder(reachableFiles);
    PAssert.that(planned.get(PlanOrphanCleanupFn.LISTINGS))
        .containsInAnyOrder(ListingDescriptor.of(tableId, table.location(), CUTOFF, false));
    PAssert.that(planned.get(PlanOrphanCleanupFn.PLANNED_TABLES)).containsInAnyOrder(tableId);
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, PlanOrphanCleanupFn.TABLES_PLANNED));
    assertEquals(4, counter(result, PlanOrphanCleanupFn.SNAPSHOTS_DESCRIBED));
  }

  @Test
  public void testDescriptorsCarryNoStatisticsOrSpecs() throws Exception {
    String tableId = "default.descriptors";
    Table table = createTable("descriptors");
    Snapshot snapshot = append(table, "a.parquet");
    table
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(
                snapshot.snapshotId(),
                warehouse.location + "/metadata/descriptors.stats",
                10L,
                5L,
                ImmutableList.of()))
        .commit();

    // Statistics are emitted as reachable files instead, so that none are left out.
    PAssert.that(plan(tableId).get(PlanOrphanCleanupFn.SNAPSHOTS))
        .satisfies(
            descriptors -> {
              List<SnapshotDescriptor> all = ImmutableList.copyOf(descriptors);
              assertEquals(1, all.size());
              for (SnapshotDescriptor descriptor : all) {
                assertTrue(descriptor.getReachable());
                assertTrue(descriptor.getStatisticsPaths().isEmpty());
                assertTrue(descriptor.getCarriedSpecJson().isEmpty());
                assertTrue(descriptor.getCarriedSchemaJson().isEmpty());
              }
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testPlansFromCurrentMetadataWhenCacheIsStale() throws Exception {
    String tableId = "default.stale_cache";
    Table table = createTable("stale_cache");
    append(table, "a.parquet");
    // Cache the table, then commit more snapshots through another instance. A planner that read
    // the cached metadata would miss the new snapshots, and their files would be orphans.
    assertEquals(
        1, ImmutableList.copyOf(TableCache.get(catalogConfig(), tableId).snapshots()).size());
    append(table, "b.parquet");
    append(table, "c.parquet");
    table = reload("stale_cache");

    PCollectionTuple planned = plan(tableId);
    PAssert.that(summaries(planned)).containsInAnyOrder(summaries(tableId, table.snapshots()));
    PAssert.that(planned.get(PlanOrphanCleanupFn.REACHABLE_FILES))
        .containsInAnyOrder(otherMetadata(tableId, table));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testStatisticsOfUnknownSnapshotAreReachable() throws Exception {
    String tableId = "default.unknown_snapshot";
    Table table = createTable("unknown_snapshot");
    append(table, "a.parquet");
    String statistics = warehouse.location + "/metadata/unknown.stats";
    table
        .updateStatistics()
        .setStatistics(new GenericStatisticsFile(42L, statistics, 10L, 5L, ImmutableList.of()))
        .commit();
    assertTrue(
        ReachableFileUtil.statisticsFilesLocations(reload("unknown_snapshot"))
            .contains(statistics));

    PAssert.that(plan(tableId).get(PlanOrphanCleanupFn.REACHABLE_FILES))
        .satisfies(
            files -> {
              assertTrue(
                  ImmutableList.copyOf(files)
                      .contains(FileInfo.of(statistics, FileCategory.STATISTICS, true, tableId)));
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testOnlyTheCurrentMetadataLogIsFollowed() throws Exception {
    String tableId = "default.metadata_log";
    Table table =
        createTable(
            "metadata_log",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION,
                "2",
                TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
                "1"));
    for (int i = 0; i < 4; i++) {
      append(table, i + ".parquet");
    }
    table = reload("metadata_log");
    // Older metadata files are still on disk, but only one is in the current file's log.
    assertEquals(1, metadata(table).previousFiles().size());

    PAssert.that(plan(tableId).get(PlanOrphanCleanupFn.REACHABLE_FILES))
        .containsInAnyOrder(otherMetadata(tableId, table));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testTableWithoutSnapshots() throws Exception {
    String tableId = "default.empty";
    Table table = createTable("empty");

    PCollectionTuple planned = plan(true, BadRecordRouter.THROWING_ROUTER, tableId);
    PAssert.that(planned.get(PlanOrphanCleanupFn.SNAPSHOTS)).empty();
    PAssert.that(planned.get(PlanOrphanCleanupFn.REACHABLE_FILES))
        .containsInAnyOrder(otherMetadata(tableId, table));
    PAssert.that(planned.get(PlanOrphanCleanupFn.LISTINGS))
        .containsInAnyOrder(ListingDescriptor.of(tableId, table.location(), CUTOFF, true));
    PAssert.that(planned.get(PlanOrphanCleanupFn.PLANNED_TABLES)).containsInAnyOrder(tableId);
    pipeline.run().waitUntilFinish();
  }

  /** Summarizes each bad record as "table | description | exception". */
  private static String badRecordSummary(BadRecord badRecord) {
    byte[] encoded = checkStateNotNull(badRecord.getRecord().getEncodedRecord());
    try {
      return CoderUtils.decodeFromByteArray(StringUtf8Coder.of(), encoded)
          + " | "
          + badRecord.getFailure().getDescription()
          + " | "
          + badRecord.getFailure().getException();
    } catch (CoderException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testRoutesFailedTablesAndPlansHealthyTables() throws Exception {
    append(createTable("healthy"), "a.parquet");
    append(
        createTable(
            "gc_disabled",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false")),
        "a.parquet");
    createTable("format_v4", ImmutableMap.of(TableProperties.FORMAT_VERSION, "4"));

    PCollectionTuple planned =
        plan(
            false,
            BadRecordRouter.RECORDING_ROUTER,
            "default.healthy",
            "default.gc_disabled",
            "default.format_v4",
            "default.missing",
            // A metadata table, which does not expose table operations.
            "default.healthy.snapshots");

    PAssert.that(
            planned
                .get(BadRecordRouter.BAD_RECORD_TAG)
                .apply(
                    "SummarizeBadRecords",
                    MapElements.into(TypeDescriptors.strings())
                        .via(PlanOrphanCleanupFnTest::badRecordSummary)))
        .satisfies(
            summaries -> {
              List<String> all = ImmutableList.copyOf(summaries);
              assertEquals(all.toString(), 4, all.size());
              for (String summary : all) {
                assertTrue(summary, summary.contains(" | " + PlanOrphanCleanupFn.PLANNING_FAILED));
              }
              assertTrue(
                  all.toString(),
                  all.stream()
                      .anyMatch(s -> s.startsWith("default.gc_disabled |") && s.contains("GC")));
              assertTrue(
                  all.toString(),
                  all.stream()
                      .anyMatch(
                          s -> s.startsWith("default.format_v4 |") && s.contains("version 4")));
              assertTrue(
                  all.toString(),
                  all.stream()
                      .anyMatch(
                          s ->
                              s.startsWith("default.missing |")
                                  && s.contains("NoSuchTableException")));
              assertTrue(
                  all.toString(),
                  all.stream()
                      .anyMatch(
                          s ->
                              s.startsWith("default.healthy.snapshots |")
                                  && s.contains("does not expose table metadata")));
              return null;
            });
    // Failed tables emit nothing else.
    PAssert.that(
            planned
                .get(PlanOrphanCleanupFn.SNAPSHOTS)
                .apply(
                    "SnapshotTables",
                    MapElements.into(TypeDescriptors.strings())
                        .via(SnapshotDescriptor::getTableIdentifier)))
        .containsInAnyOrder("default.healthy");
    PAssert.that(planned.get(PlanOrphanCleanupFn.PLANNED_TABLES))
        .containsInAnyOrder("default.healthy");
    PAssert.that(
            planned
                .get(PlanOrphanCleanupFn.LISTINGS)
                .apply(
                    "ListingTables",
                    MapElements.into(TypeDescriptors.strings())
                        .via(ListingDescriptor::getTableIdentifier)))
        .containsInAnyOrder("default.healthy");
    PAssert.that(
            planned
                .get(PlanOrphanCleanupFn.REACHABLE_FILES)
                .apply(
                    "ReachableTables",
                    MapElements.into(TypeDescriptors.strings()).via(FileInfo::getTableIdentifier)))
        .satisfies(
            tables -> {
              for (String table : tables) {
                assertEquals("default.healthy", table);
              }
              return null;
            });
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, PlanOrphanCleanupFn.TABLES_PLANNED));
  }

  @Test
  public void testFailsWithoutRouter() throws Exception {
    append(
        createTable(
            "gc_disabled",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false")),
        "a.parquet");

    plan("default.gc_disabled");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof ValidationException);
    assertTrue(e.getCause().getMessage().contains("delete orphan files"));
  }

  /** Records the bad records routed to it, and fails on any other output. */
  private static class RecordingReceiver implements DoFn.MultiOutputReceiver {
    final List<BadRecord> badRecords = new ArrayList<>();

    @Override
    @SuppressWarnings("unchecked")
    public <T> DoFn.OutputReceiver<T> get(TupleTag<T> tag) {
      assertEquals(BadRecordRouter.BAD_RECORD_TAG, tag);
      return (DoFn.OutputReceiver<T>)
          new DoFn.OutputReceiver<BadRecord>() {
            @Override
            public org.apache.beam.sdk.values.OutputBuilder<BadRecord> builder(BadRecord record) {
              throw new AssertionError("Unexpected output builder");
            }

            @Override
            public void output(BadRecord record) {
              badRecords.add(record);
            }

            @Override
            public void outputWithTimestamp(BadRecord record, Instant timestamp) {
              badRecords.add(record);
            }
          };
    }

    @Override
    public <T> DoFn.OutputReceiver<Row> getRowReceiver(TupleTag<T> tag) {
      throw new AssertionError("Unexpected row output to " + tag);
    }
  }

  @Test
  public void testRouteRethrowsInterruptions() {
    RecordingReceiver receiver = new RecordingReceiver();
    RuntimeException interruption = new UncheckedIOException(new InterruptedIOException());
    try {
      RuntimeException e =
          assertThrows(
              RuntimeException.class,
              () ->
                  PlanOrphanCleanupFn.route(
                      BadRecordRouter.RECORDING_ROUTER, receiver, "default.table", interruption));
      assertSame(interruption, e);
      assertTrue(Thread.interrupted());
    } finally {
      Thread.interrupted();
    }
    assertTrue(receiver.badRecords.isEmpty());
  }

  @Test
  public void testRouteRecordsTableFailures() throws Exception {
    RecordingReceiver receiver = new RecordingReceiver();
    PlanOrphanCleanupFn.route(
        BadRecordRouter.RECORDING_ROUTER,
        receiver,
        "default.table",
        new IllegalStateException("failed"));
    assertEquals(1, receiver.badRecords.size());
    assertEquals(
        PlanOrphanCleanupFn.PLANNING_FAILED,
        receiver.badRecords.get(0).getFailure().getDescription());
  }
}
