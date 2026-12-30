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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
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
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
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
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PlanExpireSnapshotsFnTest {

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

  /** Appends {@code count} files in separate commits, returning the snapshot of each. */
  private List<Snapshot> appendSnapshots(Table table, int count) {
    List<Snapshot> snapshots = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      DataFile file =
          DataFiles.builder(table.spec())
              .withPath(warehouse.location + "/data/" + table.name() + "-" + i + ".parquet")
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(10L)
              .withRecordCount(1L)
              .build();
      table.newAppend().appendFile(file).commit();
      snapshots.add(table.currentSnapshot());
    }
    return snapshots;
  }

  private PCollectionTuple plan(PlanExpireSnapshotsFn.Options options, String... tableIds)
      throws Exception {
    PCollectionTuple planned =
        pipeline
            .apply(Create.of(ImmutableList.copyOf(tableIds)))
            .apply(
                ParDo.of(new PlanExpireSnapshotsFn(catalogConfig(), options))
                    .withOutputTags(
                        PlanExpireSnapshotsFn.SNAPSHOTS,
                        TupleTagList.of(PlanExpireSnapshotsFn.EXPIRED_COUNTS)));
    planned
        .get(PlanExpireSnapshotsFn.SNAPSHOTS)
        .setCoder(SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class));
    planned
        .get(PlanExpireSnapshotsFn.EXPIRED_COUNTS)
        .setCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of()));
    return planned;
  }

  /** Summarizes each descriptor as "table:snapshotId:reachable". */
  private static PCollection<String> summaries(PCollectionTuple planned) {
    return planned
        .get(PlanExpireSnapshotsFn.SNAPSHOTS)
        .apply(
            "Summarize",
            MapElements.into(TypeDescriptors.strings())
                .via(d -> summary(d.getTableIdentifier(), d.getSnapshotId(), d.getReachable())));
  }

  private static String summary(String table, long snapshotId, boolean reachable) {
    return table + ":" + snapshotId + ":" + reachable;
  }

  private static PlanExpireSnapshotsFn.Options.Builder options() {
    return PlanExpireSnapshotsFn.Options.defaults().toBuilder();
  }

  private static List<Long> ids(Iterable<Snapshot> snapshots) {
    List<Long> ids = new ArrayList<>();
    for (Snapshot snapshot : snapshots) {
      ids.add(snapshot.snapshotId());
    }
    return ids;
  }

  @Test
  public void testExpiresByAgeAndDescribesBothSides() throws Exception {
    Table table = createTable("by_age");
    List<Snapshot> snapshots = appendSnapshots(table, 3);

    PCollectionTuple planned =
        plan(options().setExpireOlderThanMillis(Long.MAX_VALUE).build(), "default.by_age");
    PAssert.that(summaries(planned))
        .containsInAnyOrder(
            summary("default.by_age", snapshots.get(0).snapshotId(), false),
            summary("default.by_age", snapshots.get(1).snapshotId(), false),
            summary("default.by_age", snapshots.get(2).snapshotId(), true));
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(KV.of("default.by_age", 2L));
    int specId = table.spec().specId();
    PAssert.that(planned.get(PlanExpireSnapshotsFn.SNAPSHOTS))
        .satisfies(
            descriptors -> {
              for (SnapshotDescriptor descriptor : descriptors) {
                // Candidates carry the specs from before the commit; reachable snapshots none.
                assertEquals(!descriptor.getReachable(), descriptor.carriedSpec(specId) != null);
              }
              return null;
            });
    pipeline.run().waitUntilFinish();

    // The commit happened: only the head remains (the default minimum of one snapshot to keep).
    assertEquals(
        ImmutableList.of(snapshots.get(2).snapshotId()), ids(reload("by_age").snapshots()));
  }

  @Test
  public void testPlansFromCurrentMetadataWhenCacheIsStale() throws Exception {
    Table table = createTable("stale_cache");
    appendSnapshots(table, 1);
    // Cache the table, then commit more snapshots through another instance.
    assertEquals(
        1,
        ImmutableList.copyOf(TableCache.get(catalogConfig(), "default.stale_cache").snapshots())
            .size());
    List<Snapshot> later = appendSnapshots(table, 2);
    List<Snapshot> all = ImmutableList.copyOf(reload("stale_cache").snapshots());

    PCollectionTuple planned =
        plan(options().setExpireOlderThanMillis(Long.MAX_VALUE).build(), "default.stale_cache");
    PAssert.that(summaries(planned))
        .containsInAnyOrder(
            summary("default.stale_cache", all.get(0).snapshotId(), false),
            summary("default.stale_cache", all.get(1).snapshotId(), false),
            summary("default.stale_cache", later.get(1).snapshotId(), true));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testUnsetRetainLastHonorsTableProperty() throws Exception {
    Table table =
        createTable(
            "keep_two",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.MIN_SNAPSHOTS_TO_KEEP, "2"));
    List<Snapshot> snapshots = appendSnapshots(table, 3);

    PCollectionTuple planned =
        plan(options().setExpireOlderThanMillis(Long.MAX_VALUE).build(), "default.keep_two");
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(KV.of("default.keep_two", 1L));
    pipeline.run().waitUntilFinish();

    assertEquals(
        ImmutableList.of(snapshots.get(1).snapshotId(), snapshots.get(2).snapshotId()),
        ids(reload("keep_two").snapshots()));
  }

  @Test
  public void testRetainLastOption() throws Exception {
    Table table = createTable("retain_two");
    List<Snapshot> snapshots = appendSnapshots(table, 3);

    PCollectionTuple planned =
        plan(
            options().setExpireOlderThanMillis(Long.MAX_VALUE).setRetainLast(2).build(),
            "default.retain_two");
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(KV.of("default.retain_two", 1L));
    pipeline.run().waitUntilFinish();

    assertEquals(
        ImmutableList.of(snapshots.get(1).snapshotId(), snapshots.get(2).snapshotId()),
        ids(reload("retain_two").snapshots()));
  }

  @Test
  public void testExpiredSetComesFromMetadataNotTheRequest() throws Exception {
    // With a tiny maximum snapshot age, expiring one snapshot by ID also expires the others past
    // retention, except the head.
    Table table =
        createTable(
            "beyond_request",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.MAX_SNAPSHOT_AGE_MS, "1"));
    List<Snapshot> snapshots = appendSnapshots(table, 3);
    long expireAfter = snapshots.get(1).timestampMillis() + 1;
    while (System.currentTimeMillis() <= expireAfter) {
      Thread.sleep(1);
    }

    PCollectionTuple planned =
        plan(
            options().setSnapshotIds(ImmutableList.of(snapshots.get(0).snapshotId())).build(),
            "default.beyond_request");
    PAssert.that(summaries(planned))
        .containsInAnyOrder(
            summary("default.beyond_request", snapshots.get(0).snapshotId(), false),
            summary("default.beyond_request", snapshots.get(1).snapshotId(), false),
            summary("default.beyond_request", snapshots.get(2).snapshotId(), true));
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(KV.of("default.beyond_request", 2L));
    pipeline.run().waitUntilFinish();

    assertEquals(
        ImmutableList.of(snapshots.get(2).snapshotId()), ids(reload("beyond_request").snapshots()));
  }

  @Test
  public void testExplicitIdWithinRetention() throws Exception {
    Table table = createTable("by_id");
    List<Snapshot> snapshots = appendSnapshots(table, 3);

    PCollectionTuple planned =
        plan(
            options().setSnapshotIds(ImmutableList.of(snapshots.get(0).snapshotId())).build(),
            "default.by_id");
    PAssert.that(summaries(planned))
        .containsInAnyOrder(
            summary("default.by_id", snapshots.get(0).snapshotId(), false),
            summary("default.by_id", snapshots.get(1).snapshotId(), true),
            summary("default.by_id", snapshots.get(2).snapshotId(), true));
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(KV.of("default.by_id", 1L));
    pipeline.run().waitUntilFinish();

    assertEquals(
        ImmutableList.of(snapshots.get(1).snapshotId(), snapshots.get(2).snapshotId()),
        ids(reload("by_id").snapshots()));
  }

  @Test
  public void testStatisticsOfExpiredSnapshotsComeFromMetadataBeforeTheCommit() throws Exception {
    Table table = createTable("statistics");
    List<Snapshot> snapshots = appendSnapshots(table, 2);
    long expiredId = snapshots.get(0).snapshotId();
    long retainedId = snapshots.get(1).snapshotId();
    String expiredStats = warehouse.location + "/metadata/expired.stats";
    String expiredPartitionStats = warehouse.location + "/metadata/expired-partition.stats";
    String retainedStats = warehouse.location + "/metadata/retained.stats";
    table
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(expiredId, expiredStats, 10L, 5L, ImmutableList.of()))
        .setStatistics(
            new GenericStatisticsFile(retainedId, retainedStats, 10L, 5L, ImmutableList.of()))
        .commit();
    table
        .updatePartitionStatistics()
        .setPartitionStatistics(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(expiredId)
                .path(expiredPartitionStats)
                .fileSizeInBytes(10L)
                .build())
        .commit();

    PCollectionTuple planned =
        plan(options().setExpireOlderThanMillis(Long.MAX_VALUE).build(), "default.statistics");
    PAssert.that(planned.get(PlanExpireSnapshotsFn.SNAPSHOTS))
        .satisfies(
            descriptors -> {
              boolean sawExpired = false;
              boolean sawRetained = false;
              for (SnapshotDescriptor descriptor : descriptors) {
                if (descriptor.getSnapshotId() == expiredId) {
                  sawExpired = true;
                  assertEquals(
                      ImmutableList.of(expiredStats, expiredPartitionStats),
                      descriptor.getStatisticsPaths());
                } else if (descriptor.getSnapshotId() == retainedId) {
                  sawRetained = true;
                  assertEquals(ImmutableList.of(retainedStats), descriptor.getStatisticsPaths());
                }
              }
              assertTrue(sawExpired);
              assertTrue(sawRetained);
              return null;
            });
    pipeline.run().waitUntilFinish();

    // The commit removed the expired snapshot's statistics from metadata.
    Table reloaded = reload("statistics");
    assertEquals(1, reloaded.statisticsFiles().size());
    assertEquals(retainedStats, reloaded.statisticsFiles().get(0).path());
    assertTrue(reloaded.partitionStatisticsFiles().isEmpty());
  }

  @Test
  public void testCleanExpiredMetadataRemovesUnusedSpecs() throws Exception {
    Table table =
        warehouse.createTable(
            TableIdentifier.of("default", "clean_metadata"),
            TestFixtures.SCHEMA,
            PartitionSpec.builderFor(TestFixtures.SCHEMA).identity("data").build(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
    int originalSpecId = table.spec().specId();
    DataFile partitioned =
        DataFiles.builder(table.spec())
            .withPath(warehouse.location + "/data/partitioned.parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L)
            .withPartitionPath("data=a")
            .build();
    table.newAppend().appendFile(partitioned).commit();
    table.updateSpec().removeField("data").commit();
    table.newDelete().deleteFile(partitioned).commit();
    appendSnapshots(table, 1);

    PCollectionTuple planned =
        plan(
            options()
                .setExpireOlderThanMillis(Long.MAX_VALUE)
                .setCleanExpiredMetadata(true)
                .build(),
            "default.clean_metadata");
    PAssert.that(planned.get(PlanExpireSnapshotsFn.SNAPSHOTS))
        .satisfies(
            descriptors -> {
              boolean sawExpired = false;
              for (SnapshotDescriptor descriptor : descriptors) {
                if (!descriptor.getReachable()) {
                  sawExpired = true;
                  // The removed spec is still carried for the expired snapshots.
                  assertTrue(descriptor.carriedSpec(originalSpecId) != null);
                }
              }
              assertTrue(sawExpired);
              return null;
            });
    pipeline.run().waitUntilFinish();

    assertFalse(reload("clean_metadata").specs().containsKey(originalSpecId));
  }

  @Test
  public void testReferencedSnapshotFailsWithoutCommitting() throws Exception {
    Table table = createTable("referenced");
    List<Snapshot> snapshots = appendSnapshots(table, 2);
    table.manageSnapshots().createTag("audit", snapshots.get(0).snapshotId()).commit();

    plan(
        options().setSnapshotIds(ImmutableList.of(snapshots.get(0).snapshotId())).build(),
        "default.referenced");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalArgumentException);
    assertTrue(e.getCause().getMessage().contains("default.referenced"));
    assertTrue(e.getCause().getMessage().contains("Still referenced by refs"));
    assertEquals(ids(snapshots), ids(reload("referenced").snapshots()));
  }

  @Test
  public void testGcDisabledFailsWithoutCommitting() throws Exception {
    Table table =
        createTable(
            "gc_disabled",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false"));
    List<Snapshot> snapshots = appendSnapshots(table, 2);

    plan(options().setExpireOlderThanMillis(Long.MAX_VALUE).build(), "default.gc_disabled");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof ValidationException);
    // Rejected by the maintenance check, which names the table, before anything was committed.
    assertTrue(e.getCause().getMessage().contains("for table"));
    assertEquals(ids(snapshots), ids(reload("gc_disabled").snapshots()));
  }

  @Test
  public void testRejectsFormatV4() throws Exception {
    createTable("format_v4", ImmutableMap.of(TableProperties.FORMAT_VERSION, "4"));

    plan(options().setExpireOlderThanMillis(Long.MAX_VALUE).build(), "default.format_v4");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof UnsupportedOperationException);
    assertTrue(e.getCause().getMessage().contains("format version 4"));
  }

  @Test
  public void testNothingToExpireAndNoSnapshots() throws Exception {
    Table table = createTable("nothing_to_expire");
    List<Snapshot> snapshots = appendSnapshots(table, 2);
    String metadataLocation = metadataLocation(reload("nothing_to_expire"));
    createTable("no_snapshots");

    // Without options, the default retention keeps recent snapshots.
    PCollectionTuple planned =
        plan(options().build(), "default.nothing_to_expire", "default.no_snapshots");
    PAssert.that(planned.get(PlanExpireSnapshotsFn.SNAPSHOTS)).empty();
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(
            KV.of("default.nothing_to_expire", 0L), KV.of("default.no_snapshots", 0L));
    pipeline.run().waitUntilFinish();

    assertEquals(ids(snapshots), ids(reload("nothing_to_expire").snapshots()));
    // Nothing was committed.
    assertEquals(metadataLocation, metadataLocation(reload("nothing_to_expire")));
  }

  private static String metadataLocation(Table table) {
    return ((HasTableOperations) table).operations().current().metadataFileLocation();
  }

  @Test
  public void testRejectsRetainLastBelowOne() {
    assertThrows(IllegalArgumentException.class, () -> options().setRetainLast(0).build());
  }

  /** Summarizes each bad record as "table | description". */
  private static String badRecordSummary(BadRecord badRecord) {
    byte[] encoded = checkStateNotNull(badRecord.getRecord().getEncodedRecord());
    try {
      return CoderUtils.decodeFromByteArray(StringUtf8Coder.of(), encoded)
          + " | "
          + badRecord.getFailure().getDescription();
    } catch (CoderException e) {
      throw new RuntimeException(e);
    }
  }

  private static long counter(PipelineResult result, String name) {
    long total = 0;
    for (MetricResult<Long> counter :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(PlanExpireSnapshotsFn.class, name))
                    .build())
            .getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  @Test
  public void testRoutesFailedTablesAndPlansHealthyTables() throws Exception {
    appendSnapshots(createTable("healthy"), 3);
    appendSnapshots(createTable("also_healthy"), 2);
    appendSnapshots(createTable("single_snapshot"), 1);
    List<Snapshot> gcDisabled =
        appendSnapshots(
            createTable(
                "gc_disabled",
                ImmutableMap.of(
                    TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false")),
            2);
    List<Snapshot> commitFails =
        appendSnapshots(
            createTable(
                FailingCatalog.COMMIT_FAILS,
                ImmutableMap.of(
                    TableProperties.FORMAT_VERSION, "2", TableProperties.COMMIT_NUM_RETRIES, "0")),
            2);
    List<Snapshot> commitUnknown = appendSnapshots(createTable(FailingCatalog.COMMIT_UNKNOWN), 2);
    List<Snapshot> refreshFails = appendSnapshots(createTable(FailingCatalog.REFRESH_FAILS), 2);

    PCollectionTuple planned =
        pipeline
            .apply(
                Create.of(
                    "default.healthy",
                    "default.also_healthy",
                    "default.single_snapshot",
                    "default.gc_disabled",
                    "default." + FailingCatalog.COMMIT_FAILS,
                    "default." + FailingCatalog.COMMIT_UNKNOWN,
                    "default." + FailingCatalog.REFRESH_FAILS))
            .apply(
                ParDo.of(
                        new PlanExpireSnapshotsFn(
                            FailingCatalog.config(warehouse.location),
                            options()
                                .setExpireOlderThanMillis(Long.MAX_VALUE)
                                .setRetainLast(1)
                                .build(),
                            BadRecordRouter.RECORDING_ROUTER))
                    .withOutputTags(
                        PlanExpireSnapshotsFn.SNAPSHOTS,
                        TupleTagList.of(PlanExpireSnapshotsFn.EXPIRED_COUNTS)
                            .and(BadRecordRouter.BAD_RECORD_TAG)));
    planned
        .get(PlanExpireSnapshotsFn.SNAPSHOTS)
        .setCoder(SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class));
    planned
        .get(PlanExpireSnapshotsFn.EXPIRED_COUNTS)
        .setCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of()));
    planned.get(BadRecordRouter.BAD_RECORD_TAG).setCoder(BadRecord.getCoder(pipeline));

    // Each failed table is routed with the description of the stage that failed, and emits
    // nothing else; the healthy tables are planned.
    PAssert.that(
            planned
                .get(BadRecordRouter.BAD_RECORD_TAG)
                .apply(
                    "SummarizeBadRecords",
                    MapElements.into(TypeDescriptors.strings())
                        .via(PlanExpireSnapshotsFnTest::badRecordSummary)))
        .containsInAnyOrder(
            "default.gc_disabled | " + PlanExpireSnapshotsFn.FAILED_BEFORE_COMMIT,
            "default.commit_fails | " + PlanExpireSnapshotsFn.COMMIT_FAILED,
            "default.commit_unknown | " + PlanExpireSnapshotsFn.COMMIT_OUTCOME_UNKNOWN,
            "default.refresh_fails | " + PlanExpireSnapshotsFn.FAILED_AFTER_COMMIT);
    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(
            KV.of("default.healthy", 2L),
            KV.of("default.also_healthy", 1L),
            KV.of("default.single_snapshot", 0L));
    PAssert.that(
            planned
                .get(PlanExpireSnapshotsFn.SNAPSHOTS)
                .apply(
                    "Tables",
                    MapElements.into(TypeDescriptors.strings())
                        .via(SnapshotDescriptor::getTableIdentifier)))
        .satisfies(
            tables -> {
              assertEquals(
                  ImmutableSet.of("default.healthy", "default.also_healthy"),
                  ImmutableSet.copyOf(tables));
              return null;
            });
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    // Only tables that were planned are counted.
    assertEquals(3, counter(result, PlanExpireSnapshotsFn.TABLES_PROCESSED));
    assertEquals(3, counter(result, PlanExpireSnapshotsFn.SNAPSHOTS_EXPIRED));
    // The tables that failed before or during the commit are unchanged; the others committed.
    assertEquals(ids(gcDisabled), ids(reload("gc_disabled").snapshots()));
    assertEquals(ids(commitFails), ids(reload(FailingCatalog.COMMIT_FAILS).snapshots()));
    assertEquals(
        ImmutableList.of(commitUnknown.get(1).snapshotId()),
        ids(reload(FailingCatalog.COMMIT_UNKNOWN).snapshots()));
    assertEquals(
        ImmutableList.of(refreshFails.get(1).snapshotId()),
        ids(reload(FailingCatalog.REFRESH_FAILS).snapshots()));
  }

  @Test
  public void testExpiresWithLazilyLoadedSnapshots() throws Exception {
    // As with a REST catalog that loads only referenced snapshots, the snapshot list is loaded
    // from the table's state when it is first read, so it must be read before the commit.
    String tableId = "default." + FailingCatalog.LAZY_SNAPSHOTS;
    List<Snapshot> snapshots = appendSnapshots(createTable(FailingCatalog.LAZY_SNAPSHOTS), 3);

    PCollectionTuple planned =
        pipeline
            .apply(Create.of(tableId))
            .apply(
                ParDo.of(
                        new PlanExpireSnapshotsFn(
                            FailingCatalog.config(warehouse.location),
                            options()
                                .setExpireOlderThanMillis(Long.MAX_VALUE)
                                .setRetainLast(1)
                                .build()))
                    .withOutputTags(
                        PlanExpireSnapshotsFn.SNAPSHOTS,
                        TupleTagList.of(PlanExpireSnapshotsFn.EXPIRED_COUNTS)));
    planned
        .get(PlanExpireSnapshotsFn.SNAPSHOTS)
        .setCoder(SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class));
    planned
        .get(PlanExpireSnapshotsFn.EXPIRED_COUNTS)
        .setCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of()));

    PAssert.that(planned.get(PlanExpireSnapshotsFn.EXPIRED_COUNTS))
        .containsInAnyOrder(KV.of(tableId, 2L));
    PAssert.that(summaries(planned))
        .containsInAnyOrder(
            summary(tableId, snapshots.get(0).snapshotId(), false),
            summary(tableId, snapshots.get(1).snapshotId(), false),
            summary(tableId, snapshots.get(2).snapshotId(), true));
    pipeline.run().waitUntilFinish();

    assertEquals(
        ImmutableList.of(snapshots.get(2).snapshotId()),
        ids(reload(FailingCatalog.LAZY_SNAPSHOTS).snapshots()));
  }

  @Test
  public void testCommitFailureFailsWithoutRouter() throws Exception {
    List<Snapshot> snapshots =
        appendSnapshots(
            createTable(
                FailingCatalog.COMMIT_FAILS,
                ImmutableMap.of(
                    TableProperties.FORMAT_VERSION, "2", TableProperties.COMMIT_NUM_RETRIES, "0")),
            2);

    pipeline
        .apply(Create.of("default." + FailingCatalog.COMMIT_FAILS))
        .apply(
            ParDo.of(
                    new PlanExpireSnapshotsFn(
                        FailingCatalog.config(warehouse.location),
                        options().setExpireOlderThanMillis(Long.MAX_VALUE).build()))
                .withOutputTags(
                    PlanExpireSnapshotsFn.SNAPSHOTS,
                    TupleTagList.of(PlanExpireSnapshotsFn.EXPIRED_COUNTS)))
        .get(PlanExpireSnapshotsFn.SNAPSHOTS)
        .setCoder(SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(e.getCause() instanceof CommitFailedException);
    assertEquals(ids(snapshots), ids(reload(FailingCatalog.COMMIT_FAILS).snapshots()));
  }

  @Test
  public void testNotCommitted() {
    // Known not to have changed the table.
    assertTrue(PlanExpireSnapshotsFn.notCommitted(new CommitFailedException("failed")));
    assertTrue(PlanExpireSnapshotsFn.notCommitted(new ValidationException("invalid")));
    assertTrue(PlanExpireSnapshotsFn.notCommitted(new NoSuchTableException("missing")));
    assertTrue(PlanExpireSnapshotsFn.notCommitted(new IllegalArgumentException("referenced")));
    // May have committed.
    assertFalse(
        PlanExpireSnapshotsFn.notCommitted(
            new CommitStateUnknownException(new RuntimeException("unknown"))));
    assertFalse(PlanExpireSnapshotsFn.notCommitted(new RuntimeException("other")));
    assertFalse(PlanExpireSnapshotsFn.notCommitted(new UncheckedIOException(new IOException())));
  }

  @Test
  public void testOperationsRejectsTableWithoutMetadata() {
    Table table = createTable("metadata_table");
    // Metadata tables do not expose table operations.
    Table snapshots =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.SNAPSHOTS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> PlanExpireSnapshotsFn.operations(snapshots, "default.metadata_table"));
    assertTrue(e.getMessage().contains("default.metadata_table"));
    assertTrue(e.getMessage().contains("does not expose table metadata"));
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
            public OutputBuilder<BadRecord> builder(BadRecord record) {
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
  public void testRouteRecordsTableFailures() throws Exception {
    RecordingReceiver receiver = new RecordingReceiver();

    PlanExpireSnapshotsFn.route(
        BadRecordRouter.RECORDING_ROUTER,
        receiver,
        "default.table",
        new IllegalStateException("failed"),
        PlanExpireSnapshotsFn.COMMIT_FAILED);

    assertEquals(1, receiver.badRecords.size());
    assertEquals(
        PlanExpireSnapshotsFn.COMMIT_FAILED,
        receiver.badRecords.get(0).getFailure().getDescription());
  }

  @Test
  public void testRouteRethrowsInterruptions() {
    RecordingReceiver receiver = new RecordingReceiver();
    List<RuntimeException> interruptions =
        ImmutableList.of(
            new RuntimeException(new InterruptedException()),
            new UncheckedIOException(new InterruptedIOException()),
            new RuntimeException("wrapped", new RuntimeException(new InterruptedException())));

    try {
      for (RuntimeException interruption : interruptions) {
        RuntimeException e =
            assertThrows(
                RuntimeException.class,
                () ->
                    PlanExpireSnapshotsFn.route(
                        BadRecordRouter.RECORDING_ROUTER,
                        receiver,
                        "default.table",
                        interruption,
                        PlanExpireSnapshotsFn.COMMIT_FAILED));
        assertSame(interruption, e);
        // The interrupt status is restored, even though the exception cleared it.
        assertTrue(Thread.interrupted());
      }
      // An interrupted thread rethrows any failure.
      Thread.currentThread().interrupt();
      RuntimeException failure = new IllegalStateException("failed");
      assertSame(
          failure,
          assertThrows(
              RuntimeException.class,
              () ->
                  PlanExpireSnapshotsFn.route(
                      BadRecordRouter.RECORDING_ROUTER,
                      receiver,
                      "default.table",
                      failure,
                      PlanExpireSnapshotsFn.COMMIT_FAILED)));
      assertTrue(Thread.interrupted());
    } finally {
      Thread.interrupted();
    }
    assertTrue(receiver.badRecords.isEmpty());
  }
}
