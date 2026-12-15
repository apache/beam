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

import static org.apache.beam.sdk.transforms.display.DisplayDataMatchers.hasDisplayItem;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.GenerateSequence;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergIO;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler.BadRecordErrorHandler;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValue;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** End-to-end tests of {@link ExpireSnapshots}, with real commits and real files on local disk. */
@RunWith(JUnit4.class)
public class ExpireSnapshotsTest {

  /** Later than every snapshot, so that only retention keeps snapshots. */
  private static final Instant FAR_FUTURE = Instant.ofEpochMilli(Long.MAX_VALUE);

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

  /** A catalog over the same warehouse whose tables fail as {@link FailingCatalog} describes. */
  private IcebergCatalogConfig failingCatalogConfig() {
    return IcebergCatalogConfig.builder()
        .setCatalogName("failing")
        .setCatalogProperties(
            ImmutableMap.of(
                CatalogProperties.CATALOG_IMPL,
                FailingCatalog.class.getName(),
                "warehouse",
                warehouse.location))
        .build();
  }

  private Table createTable(String name, PartitionSpec spec, Map<String, String> properties) {
    return warehouse.createTable(
        TableIdentifier.of("default", name), TestFixtures.SCHEMA, spec, properties);
  }

  private Table createTable(String name, int formatVersion) {
    return createTable(
        name,
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  private Table reload(String name) {
    return warehouse.loadTable(TableIdentifier.of("default", name));
  }

  /** Creates an empty file at {@code path}, so that its deletion can be observed. */
  private static void touch(Table table, String path) {
    try {
      table.io().newOutputFile(path).createOrOverwrite().close();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private static boolean exists(Table table, String path) {
    return table.io().newInputFile(path).exists();
  }

  /** Returns a data file of {@code spec} that exists on disk, in {@code partitionPath} if set. */
  private DataFile dataFile(
      Table table, PartitionSpec spec, String name, @Nullable String partitionPath) {
    String path = warehouse.location + "/data/" + table.name() + "/" + name;
    touch(table, path);
    DataFiles.Builder builder =
        DataFiles.builder(spec)
            .withPath(path)
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L);
    if (partitionPath != null) {
      builder.withPartitionPath(partitionPath);
    }
    return builder.build();
  }

  private DataFile append(Table table, String name) {
    DataFile file = dataFile(table, table.spec(), name, null);
    table.newAppend().appendFile(file).commit();
    return file;
  }

  /** Returns the locations of manifests listed by any of {@code snapshots}. */
  private static Set<String> manifests(Table table, List<Snapshot> snapshots) {
    Set<String> paths = new HashSet<>();
    for (Snapshot snapshot : snapshots) {
      for (ManifestFile manifest : snapshot.allManifests(table.io())) {
        paths.add(manifest.path());
      }
    }
    return paths;
  }

  /** Returns the manifests listed only by {@code expired}, not by any of {@code retained}. */
  private static Set<String> manifestsOnlyIn(
      Table table, List<Snapshot> expired, List<Snapshot> retained) {
    Set<String> paths = manifests(table, expired);
    paths.removeAll(manifests(table, retained));
    return paths;
  }

  private static Set<Long> snapshotIds(Iterable<Snapshot> snapshots) {
    Set<Long> ids = new HashSet<>();
    for (Snapshot snapshot : snapshots) {
      ids.add(snapshot.snapshotId());
    }
    return ids;
  }

  private static ExpireSnapshotsResult result(
      long expiredSnapshots, long dataFiles, long positionDeletes, long manifests, long lists) {
    return ExpireSnapshotsResult.zeros().toBuilder()
        .setExpiredSnapshotsCount(expiredSnapshots)
        .setDeletedDataFilesCount(dataFiles)
        .setDeletedPositionDeleteFilesCount(positionDeletes)
        .setDeletedManifestsCount(manifests)
        .setDeletedManifestListsCount(lists)
        .build();
  }

  private PCollection<KV<String, ExpireSnapshotsResult>> expire(
      ExpireSnapshots transform, String... tableIds) {
    return pipeline.apply(Create.of(ImmutableList.copyOf(tableIds))).apply(transform);
  }

  /** Maps each result to its expired-snapshot count. */
  private static PCollection<KV<String, Long>> expiredCounts(
      PCollection<KV<String, ExpireSnapshotsResult>> results) {
    return results.apply(
        "ExpiredCounts",
        MapElements.into(TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.longs()))
            .via(kv -> KV.of(kv.getKey(), kv.getValue().getExpiredSnapshotsCount())));
  }

  private static long counter(PipelineResult result, Class<?> namespace, String name) {
    long total = 0;
    for (MetricResult<Long> counter :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(namespace, name))
                    .build())
            .getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  private static boolean causeMentions(Throwable error, String text) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      String message = cause.getMessage();
      if (message != null && message.contains(text)) {
        return true;
      }
    }
    return false;
  }

  /** The files of a table with three snapshots, the first two of which only retention keeps. */
  private static class ExpirableTable {
    final Snapshot first;
    final Snapshot second;
    final Snapshot head;
    final String removedFile;
    final String keptFile;

    ExpirableTable(
        Snapshot first, Snapshot second, Snapshot head, String removedFile, String keptFile) {
      this.first = first;
      this.second = second;
      this.head = head;
      this.removedFile = removedFile;
      this.keptFile = keptFile;
    }
  }

  /**
   * Creates a table where a file is appended, then deleted, then another file is appended. Only the
   * first two snapshots reference the deleted file.
   */
  private ExpirableTable createExpirableTable(String name, Map<String, String> properties) {
    Table table = createTable(name, PartitionSpec.unpartitioned(), properties);
    DataFile removed = append(table, "removed.parquet");
    Snapshot first = table.currentSnapshot();
    table.newDelete().deleteFile(removed).commit();
    Snapshot second = table.currentSnapshot();
    DataFile kept = append(table, "kept.parquet");
    return new ExpirableTable(
        first, second, table.currentSnapshot(), removed.location(), kept.location());
  }

  private ExpirableTable createExpirableTable(String name) {
    return createExpirableTable(name, ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
  }

  @Test
  public void testExpiresByAgeAndDeletesUnreachableFiles() {
    ExpirableTable expirable = createExpirableTable("by_age");
    Table table = reload("by_age");
    List<Snapshot> expired = ImmutableList.of(expirable.first, expirable.second);
    List<Snapshot> retained = ImmutableList.of(expirable.head);
    Set<String> expiredManifests = manifestsOnlyIn(table, expired, retained);
    Set<String> retainedManifests = manifests(table, retained);
    assertFalse(expiredManifests.isEmpty());

    PAssert.that(
            expire(
                ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
                "default.by_age"))
        .containsInAnyOrder(KV.of("default.by_age", result(2, 1, 0, expiredManifests.size(), 2)));
    pipeline.run().waitUntilFinish();

    table = reload("by_age");
    assertEquals(ImmutableSet.of(expirable.head.snapshotId()), snapshotIds(table.snapshots()));
    assertFalse(exists(table, expirable.removedFile));
    assertFalse(exists(table, expirable.first.manifestListLocation()));
    assertFalse(exists(table, expirable.second.manifestListLocation()));
    for (String manifest : expiredManifests) {
      assertFalse(manifest, exists(table, manifest));
    }
    assertTrue(exists(table, expirable.keptFile));
    assertTrue(exists(table, expirable.head.manifestListLocation()));
    for (String manifest : retainedManifests) {
      assertTrue(manifest, exists(table, manifest));
    }
  }

  @Test
  public void testUnsetOptionsUseTableProperties() {
    createExpirableTable(
        "properties",
        ImmutableMap.of(
            TableProperties.FORMAT_VERSION,
            "2",
            TableProperties.MAX_SNAPSHOT_AGE_MS,
            "1",
            TableProperties.MIN_SNAPSHOTS_TO_KEEP,
            "2"));

    PAssert.that(
            expiredCounts(expire(IcebergIO.expireSnapshots(catalogConfig()), "default.properties")))
        .containsInAnyOrder(KV.of("default.properties", 1L));
    pipeline.run().waitUntilFinish();

    assertEquals(2, ImmutableList.copyOf(reload("properties").snapshots()).size());
  }

  @Test
  public void testRetainLastKeepsAncestors() {
    createExpirableTable("retain_last");

    PAssert.that(
            expiredCounts(
                expire(
                    ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(2),
                    "default.retain_last")))
        .containsInAnyOrder(KV.of("default.retain_last", 1L));
    pipeline.run().waitUntilFinish();

    assertEquals(2, ImmutableList.copyOf(reload("retain_last").snapshots()).size());
  }

  @Test
  public void testExpiresSnapshotsById() {
    ExpirableTable expirable = createExpirableTable("by_id");
    Table table = reload("by_id");
    Set<String> expiredManifests =
        manifestsOnlyIn(
            table,
            ImmutableList.of(expirable.first),
            ImmutableList.of(expirable.second, expirable.head));
    assertFalse(expiredManifests.isEmpty());

    // The table's default retention (5 days) keeps every other snapshot. The delete rewrote the
    // first snapshot's manifest, and later snapshots only record the removed file as deleted, so
    // the first snapshot alone references the file, its manifest, and its manifest list.
    PAssert.that(
            expire(
                ExpireSnapshots.of(catalogConfig())
                    .expireSnapshotIds(ImmutableList.of(expirable.first.snapshotId())),
                "default.by_id"))
        .containsInAnyOrder(KV.of("default.by_id", result(1, 1, 0, expiredManifests.size(), 1)));
    pipeline.run().waitUntilFinish();

    table = reload("by_id");
    assertEquals(
        ImmutableSet.of(expirable.second.snapshotId(), expirable.head.snapshotId()),
        snapshotIds(table.snapshots()));
    assertFalse(exists(table, expirable.first.manifestListLocation()));
    assertFalse(exists(table, expirable.removedFile));
    assertTrue(exists(table, expirable.keptFile));
  }

  @Test
  public void testSnapshotReferencedByTagFailsPipeline() {
    ExpirableTable expirable = createExpirableTable("referenced");
    Table table = reload("referenced");
    table.manageSnapshots().createTag("audit", expirable.first.snapshotId()).commit();

    expire(
        ExpireSnapshots.of(catalogConfig())
            .expireSnapshotIds(ImmutableList.of(expirable.first.snapshotId())),
        "default.referenced");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(causeMentions(e, "Still referenced by refs"));
    assertTrue(causeMentions(e, "default.referenced"));
    table = reload("referenced");
    assertEquals(3, ImmutableList.copyOf(table.snapshots()).size());
    assertTrue(exists(table, expirable.first.manifestListLocation()));
  }

  @Test
  public void testFilesOfTagsAndBranchesAreKept() {
    Table table = createTable("refs", 2);
    DataFile tagged = append(table, "tagged.parquet");
    Snapshot tag = table.currentSnapshot();
    table.manageSnapshots().createTag("audit", tag.snapshotId()).commit();
    table.newDelete().deleteFile(tagged).commit();
    Snapshot expired = table.currentSnapshot();
    table.manageSnapshots().createBranch("dev", expired.snapshotId()).commit();
    DataFile branched = dataFile(table, table.spec(), "branched.parquet", null);
    table.newAppend().appendFile(branched).toBranch("dev").commit();
    Snapshot branch = table.snapshot("dev");
    DataFile main = append(table, "main.parquet");
    Snapshot head = table.currentSnapshot();

    // Only the delete is expired: the tag keeps the first snapshot, and each branch keeps its head.
    PAssert.that(
            expiredCounts(
                expire(
                    ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
                    "default.refs")))
        .containsInAnyOrder(KV.of("default.refs", 1L));
    pipeline.run().waitUntilFinish();

    table = reload("refs");
    assertEquals(
        ImmutableSet.of(tag.snapshotId(), branch.snapshotId(), head.snapshotId()),
        snapshotIds(table.snapshots()));
    assertFalse(exists(table, expired.manifestListLocation()));
    for (String path :
        ImmutableList.of(
            tagged.location(),
            branched.location(),
            main.location(),
            tag.manifestListLocation(),
            branch.manifestListLocation(),
            head.manifestListLocation())) {
      assertTrue(path, exists(table, path));
    }
  }

  @Test
  public void testCleanExpiredMetadataRemovesSpecAndDeletesItsFiles() {
    Table table =
        createTable(
            "removed_spec",
            PartitionSpec.builderFor(TestFixtures.SCHEMA).identity("data").build(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
    int originalSpecId = table.spec().specId();
    DataFile partitioned = dataFile(table, table.spec(), "partitioned.parquet", "data=a");
    table.newAppend().appendFile(partitioned).commit();
    table.updateSpec().removeField("data").commit();
    table.newDelete().deleteFile(partitioned).commit();
    // The next append drops the delete's manifest, so the head does not use the original spec.
    DataFile unpartitioned = append(table, "unpartitioned.parquet");

    PAssert.that(
            expiredCounts(
                expire(
                    ExpireSnapshots.of(catalogConfig())
                        .expireOlderThan(FAR_FUTURE)
                        .retainLast(1)
                        .cleanExpiredMetadata(true),
                    "default.removed_spec")))
        .containsInAnyOrder(KV.of("default.removed_spec", 2L));
    pipeline.run().waitUntilFinish();

    // The expired manifests are read with the spec carried from before the commit.
    table = reload("removed_spec");
    assertFalse(table.specs().containsKey(originalSpecId));
    assertFalse(exists(table, partitioned.location()));
    assertTrue(exists(table, unpartitioned.location()));
  }

  @Test
  public void testManifestsOfReusedSpecIdAreReadWithCurrentSpec() {
    Table table = createTable("reused_spec", 2);
    table.updateSpec().addField("data").commit();
    int identitySpecId = table.spec().specId();
    DataFile first = dataFile(table, table.spec(), "first.parquet", "data=a");
    table.newAppend().appendFile(first).commit();
    table.updateSpec().removeField("data").commit();
    table.newDelete().deleteFile(first).commit();
    append(table, "unpartitioned.parquet");
    // An earlier expiration removed the identity spec, so the next new spec reuses its ID.
    table
        .expireSnapshots()
        .expireOlderThan(Long.MAX_VALUE)
        .retainLast(1)
        .cleanExpiredMetadata(true)
        .commit();
    table.refresh();
    assertFalse(table.specs().containsKey(identitySpecId));
    table.updateSpec().addField(Expressions.bucket("id", 4)).commit();
    assertEquals(identitySpecId, table.spec().specId());
    DataFile bucketed =
        dataFile(
            table, table.spec(), "bucketed.parquet", table.spec().fields().get(0).name() + "=1");
    table.newAppend().appendFile(bucketed).commit();
    table.newDelete().deleteFile(bucketed).commit();
    DataFile kept = append(table, "kept.parquet");

    PAssert.that(
            expiredCounts(
                expire(
                    ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
                    "default.reused_spec")))
        .containsInAnyOrder(KV.of("default.reused_spec", 3L));
    pipeline.run().waitUntilFinish();

    table = reload("reused_spec");
    assertFalse(exists(table, bucketed.location()));
    assertTrue(exists(table, kept.location()));
  }

  private static DeleteFile deletionVector(
      Table table, String puffinPath, DataFile referenced, long offset) {
    return FileMetadata.deleteFileBuilder(table.spec())
        .ofPositionDeletes()
        .withFormat(FileFormat.PUFFIN)
        .withPath(puffinPath)
        .withFileSizeInBytes(100L)
        .withRecordCount(1L)
        .withReferencedDataFile(referenced.location())
        .withContentOffset(offset)
        .withContentSizeInBytes(40L)
        .build();
  }

  @Test
  public void testDeletionVectorsOfExpiredSnapshotIsDeletedOnce() {
    Table table = createTable("deletion_vectors", 3);
    DataFile first = dataFile(table, table.spec(), "first.parquet", null);
    DataFile second = dataFile(table, table.spec(), "second.parquet", null);
    table.newAppend().appendFile(first).appendFile(second).commit();
    Snapshot retained = table.currentSnapshot();
    String puffin = warehouse.location + "/data/deletion_vectors/deletes.puffin";
    touch(table, puffin);
    table
        .newRowDelta()
        .addDeletes(deletionVector(table, puffin, first, 4L))
        .addDeletes(deletionVector(table, puffin, second, 44L))
        .commit();
    Snapshot expired = table.currentSnapshot();
    // Roll back the deletes, so that only the rolled-back snapshot references the Puffin file.
    table.manageSnapshots().rollbackTo(retained.snapshotId()).commit();
    Set<String> expiredManifests =
        manifestsOnlyIn(table, ImmutableList.of(expired), ImmutableList.of(retained));

    PAssert.that(
            expire(
                ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
                "default.deletion_vectors"))
        .containsInAnyOrder(
            KV.of("default.deletion_vectors", result(1, 0, 1, expiredManifests.size(), 1)));
    pipeline.run().waitUntilFinish();

    table = reload("deletion_vectors");
    assertFalse(exists(table, puffin));
    assertTrue(exists(table, first.location()));
    assertTrue(exists(table, second.location()));
  }

  @Test
  public void testCleanExpiredFilesFalseReportsWithoutDeleting() {
    ExpirableTable expirable = createExpirableTable("report_only");
    Table table = reload("report_only");
    Set<String> expiredManifests =
        manifestsOnlyIn(
            table,
            ImmutableList.of(expirable.first, expirable.second),
            ImmutableList.of(expirable.head));

    PAssert.that(
            expire(
                ExpireSnapshots.of(catalogConfig())
                    .expireOlderThan(FAR_FUTURE)
                    .retainLast(1)
                    .cleanExpiredFiles(false),
                "default.report_only"))
        .containsInAnyOrder(
            KV.of("default.report_only", result(2, 1, 0, expiredManifests.size(), 2)));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    // The snapshots are expired, which is not a dry run, but no file is deleted.
    table = reload("report_only");
    assertEquals(ImmutableSet.of(expirable.head.snapshotId()), snapshotIds(table.snapshots()));
    assertTrue(exists(table, expirable.removedFile));
    assertTrue(exists(table, expirable.first.manifestListLocation()));
    for (String manifest : expiredManifests) {
      assertTrue(manifest, exists(table, manifest));
    }
    assertEquals(0, counter(result, BatchDeleteFiles.class, BatchDeleteFiles.DELETED_FILES));
  }

  @Test
  public void testEachTableIsCommittedOnceWithItsOwnResult() {
    createExpirableTable("first_table");
    Table second = createTable("second_table", 2);
    append(second, "a.parquet");
    append(second, "b.parquet");

    PAssert.that(
            expiredCounts(
                expire(
                    ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
                    "default.first_table",
                    "default.first_table",
                    "{\"namespace\": [\"default\"], \"name\": \"first_table\"}",
                    "default.second_table")))
        .containsInAnyOrder(KV.of("default.first_table", 2L), KV.of("default.second_table", 1L));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(
        2, counter(result, PlanExpireSnapshotsFn.class, PlanExpireSnapshotsFn.TABLES_PROCESSED));
  }

  @Test
  public void testGcDisabledFailsPipelineWithoutChanges() {
    createExpirableTable(
        "gc_disabled",
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false"));

    expire(
        ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
        "default.gc_disabled");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(causeMentions(e, "GC is disabled"));
    assertEquals(3, ImmutableList.copyOf(reload("gc_disabled").snapshots()).size());
  }

  @Test
  public void testNothingToExpireReturnsZeros() {
    Table table = createTable("nothing", 2);
    append(table, "only.parquet");

    PAssert.that(expire(ExpireSnapshots.of(catalogConfig()), "default.nothing"))
        .containsInAnyOrder(KV.of("default.nothing", ExpireSnapshotsResult.zeros()));
    pipeline.run().waitUntilFinish();

    assertEquals(1, ImmutableList.copyOf(reload("nothing").snapshots()).size());
  }

  @Test
  public void testRejectsUnboundedInput() {
    pipeline.enableAbandonedNodeEnforcement(false);
    PCollection<String> unbounded =
        pipeline
            .apply(GenerateSequence.from(0))
            .apply(MapElements.into(TypeDescriptors.strings()).via(n -> "default.t" + n));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> unbounded.apply(ExpireSnapshots.of(catalogConfig())));
    assertTrue(e.getMessage().contains("bounded"));
  }

  @Test
  public void testRejectsInvalidOptions() {
    ExpireSnapshots transform = ExpireSnapshots.of(catalogConfig());
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> transform.retainLast(0));
    assertTrue(e.getMessage().contains("must be at least 1"));
    e = assertThrows(IllegalArgumentException.class, () -> transform.withDeleteBatchSize(0));
    assertTrue(e.getMessage().contains("must be positive"));
  }

  @Test
  public void testDisplayDataShowsOptionsThatAreSet() {
    DisplayData data =
        DisplayData.from(
            ExpireSnapshots.of(catalogConfig())
                .expireOlderThan(new Instant(1000L))
                .retainLast(2)
                .withDeleteBatchSize(50));

    assertThat(data, hasDisplayItem("expireOlderThan", new Instant(1000L)));
    assertThat(data, hasDisplayItem("retainLast", 2));
    assertThat(data, hasDisplayItem("cleanExpiredFiles", true));
    assertThat(data, hasDisplayItem("deleteBatchSize", 50));
    assertThat(data, not(hasDisplayItem("cleanExpiredMetadata")));
    assertThat(data, not(hasDisplayItem("snapshotIds")));
  }

  /** Summarizes each bad record as "record | description | exception". */
  private static class SummarizeBadRecords
      extends PTransform<PCollection<BadRecord>, PCollection<String>> {
    @Override
    public PCollection<String> expand(PCollection<BadRecord> badRecords) {
      return badRecords.apply(
          MapElements.into(TypeDescriptors.strings()).via(SummarizeBadRecords::summarize));
    }

    private static String summarize(BadRecord badRecord) {
      byte[] encoded = badRecord.getRecord().getEncodedRecord();
      String record;
      try {
        record =
            encoded == null
                ? "<none>"
                : CoderUtils.decodeFromByteArray(StringUtf8Coder.of(), encoded);
      } catch (CoderException e) {
        throw new RuntimeException(e);
      }
      return record
          + " | "
          + badRecord.getFailure().getDescription()
          + " | "
          + badRecord.getFailure().getException();
    }
  }

  /** Returns a map from each summarized record to its description and exception. */
  private static Map<String, String> byRecord(Iterable<String> summaries) {
    Map<String, String> byRecord = new HashMap<>();
    for (String summary : summaries) {
      int separator = summary.indexOf(" | ");
      byRecord.put(summary.substring(0, separator), summary.substring(separator + 3));
    }
    return byRecord;
  }

  @Test
  public void testInvalidTablesAreSentToErrorHandler() throws Exception {
    ExpirableTable good = createExpirableTable("valid");
    createExpirableTable(
        "dlq_gc_disabled",
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false"));
    ExpirableTable tagged = createExpirableTable("dlq_tagged");
    reload("dlq_tagged").manageSnapshots().createTag("audit", tagged.first.snapshotId()).commit();
    createTable(
        "dlq_v4",
        PartitionSpec.unpartitioned(),
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "4"));

    BadRecordErrorHandler<PCollection<String>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new SummarizeBadRecords());
    // The requested ID is only in the tagged table: the other tables ignore it. The missing table
    // is given in the JSON form, and reported in the canonical form.
    PCollection<KV<String, ExpireSnapshotsResult>> results =
        expire(
            ExpireSnapshots.of(catalogConfig())
                .expireOlderThan(FAR_FUTURE)
                .retainLast(1)
                .expireSnapshotIds(ImmutableList.of(tagged.first.snapshotId()))
                .withErrorHandler(errorHandler),
            "default.valid",
            "default.dlq_gc_disabled",
            "default.dlq_tagged",
            "default.dlq_v4",
            "{\"namespace\": [\"default\"], \"name\": \"dlq_missing\"}",
            "");
    errorHandler.close();

    PAssert.that(expiredCounts(results)).containsInAnyOrder(KV.of("default.valid", 2L));
    PAssert.that(errorHandler.getOutput())
        .satisfies(
            summaries -> {
              Map<String, String> byRecord = byRecord(summaries);
              assertEquals(
                  ImmutableSet.of(
                      "default.dlq_gc_disabled",
                      "default.dlq_tagged",
                      "default.dlq_v4",
                      "default.dlq_missing",
                      ""),
                  byRecord.keySet());
              for (String failure : byRecord.values()) {
                assertTrue(failure, failure.startsWith(ValidateExpirationFn.VALIDATION_FAILED));
              }
              assertTrue(byRecord.get("default.dlq_gc_disabled").contains("GC is disabled"));
              assertTrue(byRecord.get("default.dlq_tagged").contains("Still referenced by refs"));
              assertTrue(byRecord.get("default.dlq_v4").contains("format version 4"));
              assertTrue(byRecord.get("default.dlq_missing").contains("NoSuchTableException"));
              assertTrue(byRecord.get("").contains("Invalid table identifier"));
              return null;
            });
    pipeline.run().waitUntilFinish();

    assertEquals(ImmutableSet.of(good.head.snapshotId()), snapshotIds(reload("valid").snapshots()));
    assertEquals(3, ImmutableList.copyOf(reload("dlq_gc_disabled").snapshots()).size());
    assertEquals(3, ImmutableList.copyOf(reload("dlq_tagged").snapshots()).size());
  }

  @Test
  public void testInvalidTableFailsPipelineBeforeAnyCommit() {
    createExpirableTable("valid_sibling");
    createExpirableTable(
        "invalid_sibling",
        ImmutableMap.of(TableProperties.FORMAT_VERSION, "2", TableProperties.GC_ENABLED, "false"));

    expire(
        ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
        "default.valid_sibling",
        "default.invalid_sibling");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    // Every table is validated before any table is committed, so the valid table is unchanged.
    assertTrue(causeMentions(e, "GC is disabled"));
    assertEquals(3, ImmutableList.copyOf(reload("valid_sibling").snapshots()).size());
  }

  private static boolean isParDoOf(TransformHierarchy.Node node, Class<?> fnClass) {
    return node.getTransform() instanceof ParDo.MultiOutput
        && fnClass.isInstance(((ParDo.MultiOutput<?, ?>) node.getTransform()).getFn());
  }

  @Test
  public void testCommitsAreSeparatedFromValidationByShuffle() {
    pipeline.enableAbandonedNodeEnforcement(false);
    pipeline.apply(Create.of("default.t")).apply(ExpireSnapshots.of(catalogConfig()));
    Map<PValue, TransformHierarchy.Node> producers = new HashMap<>();
    List<TransformHierarchy.Node> commits = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            for (PValue output : node.getOutputs().values()) {
              producers.put(output, node);
            }
            if (isParDoOf(node, PlanExpireSnapshotsFn.class)) {
              commits.add(node);
            }
          }
        });
    assertEquals(1, commits.size());

    // Walking back from the commits to the validation passes through a GroupByKey, which a
    // bounded pipeline completes only after all of its input is processed. A runner can't fuse
    // the validation and the commits into one step.
    TransformHierarchy.Node node = commits.get(0);
    boolean shuffled = false;
    while (!isParDoOf(node, ValidateExpirationFn.class)) {
      assertEquals(node.getFullName(), 1, node.getInputs().size());
      node =
          checkStateNotNull(
              producers.get(node.getInputs().values().iterator().next()), node.getFullName());
      shuffled |= node.getTransform() instanceof GroupByKey;
    }
    assertTrue(shuffled);
  }

  @Test
  public void testWindowedInputIsCommittedOnce() {
    Table table = createTable("windowed", 2);
    append(table, "a.parquet");
    append(table, "b.parquet");

    PCollection<KV<String, ExpireSnapshotsResult>> results =
        pipeline
            .apply(
                Create.timestamped(
                    TimestampedValue.of("default.windowed", new Instant(0L)),
                    TimestampedValue.of("default.windowed", new Instant(600_000L))))
            .apply(Window.into(FixedWindows.of(Duration.standardMinutes(1))))
            .apply(ExpireSnapshots.of(catalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1));

    PAssert.that(expiredCounts(results)).containsInAnyOrder(KV.of("default.windowed", 1L));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(
        1, counter(result, PlanExpireSnapshotsFn.class, PlanExpireSnapshotsFn.TABLES_PROCESSED));
  }

  @Test
  public void testCommitFailureFailsPipelineWithoutErrorHandler() {
    ExpirableTable commitFails =
        createExpirableTable(
            "commit_fails",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.COMMIT_NUM_RETRIES, "0"));

    expire(
        ExpireSnapshots.of(failingCatalogConfig()).expireOlderThan(FAR_FUTURE).retainLast(1),
        "default.commit_fails");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(causeMentions(e, "Injected commit failure"));
    Table table = reload("commit_fails");
    assertEquals(3, ImmutableList.copyOf(table.snapshots()).size());
    assertTrue(exists(table, commitFails.removedFile));
  }

  @Test
  public void testCommitFailuresAreSentToErrorHandler() throws Exception {
    ExpirableTable commitFails =
        createExpirableTable(
            "commit_fails",
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.COMMIT_NUM_RETRIES, "0"));
    ExpirableTable commitUnknown = createExpirableTable("commit_unknown");
    ExpirableTable refreshFails = createExpirableTable("refresh_fails");
    ExpirableTable ok = createExpirableTable("commits");

    BadRecordErrorHandler<PCollection<String>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new SummarizeBadRecords());
    PCollection<KV<String, ExpireSnapshotsResult>> results =
        expire(
            ExpireSnapshots.of(failingCatalogConfig())
                .expireOlderThan(FAR_FUTURE)
                .retainLast(1)
                .withErrorHandler(errorHandler),
            "default.commit_fails",
            "default.commit_unknown",
            "default.refresh_fails",
            "default.commits");
    errorHandler.close();

    PAssert.that(expiredCounts(results)).containsInAnyOrder(KV.of("default.commits", 2L));
    PAssert.that(errorHandler.getOutput())
        .satisfies(
            summaries -> {
              Map<String, String> byRecord = byRecord(summaries);
              assertEquals(
                  ImmutableSet.of(
                      "default.commit_fails", "default.commit_unknown", "default.refresh_fails"),
                  byRecord.keySet());
              assertTrue(
                  byRecord
                      .get("default.commit_fails")
                      .startsWith(PlanExpireSnapshotsFn.COMMIT_FAILED));
              assertTrue(
                  byRecord
                      .get("default.commit_unknown")
                      .startsWith(PlanExpireSnapshotsFn.COMMIT_OUTCOME_UNKNOWN));
              assertTrue(
                  byRecord
                      .get("default.refresh_fails")
                      .startsWith(PlanExpireSnapshotsFn.FAILED_AFTER_COMMIT));
              return null;
            });
    pipeline.run().waitUntilFinish();

    // The failed commit changed nothing.
    Table table = reload("commit_fails");
    assertEquals(3, ImmutableList.copyOf(table.snapshots()).size());
    assertTrue(exists(table, commitFails.removedFile));
    // The other two committed, but deleted nothing; an orphan file cleanup would remove the files.
    for (KV<String, ExpirableTable> committed :
        ImmutableList.of(
            KV.of("commit_unknown", commitUnknown), KV.of("refresh_fails", refreshFails))) {
      table = reload(committed.getKey());
      assertEquals(
          ImmutableSet.of(committed.getValue().head.snapshotId()), snapshotIds(table.snapshots()));
      assertTrue(exists(table, committed.getValue().removedFile));
      assertTrue(exists(table, committed.getValue().first.manifestListLocation()));
    }
    table = reload("commits");
    assertFalse(exists(table, ok.removedFile));
  }

  /**
   * A Hadoop catalog whose tables fail by name: {@code commit_fails} rejects commits with {@link
   * CommitFailedException}; {@code commit_unknown} commits, then throws {@link
   * CommitStateUnknownException}; {@code refresh_fails} fails to refresh its metadata after a
   * commit.
   */
  public static class FailingCatalog extends HadoopCatalog {
    @Override
    protected TableOperations newTableOps(TableIdentifier identifier) {
      TableOperations operations = super.newTableOps(identifier);
      switch (identifier.name()) {
        case "commit_fails":
        case "commit_unknown":
        case "refresh_fails":
          return new FailingOperations(operations, identifier.name());
        default:
          return operations;
      }
    }
  }

  private static class FailingOperations implements TableOperations {
    private final TableOperations delegate;
    private final String failure;
    private boolean committed = false;

    FailingOperations(TableOperations delegate, String failure) {
      this.delegate = delegate;
      this.failure = failure;
    }

    @Override
    public TableMetadata current() {
      return delegate.current();
    }

    @Override
    public TableMetadata refresh() {
      if (committed && failure.equals("refresh_fails")) {
        throw new IllegalStateException("Injected refresh failure");
      }
      return delegate.refresh();
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      if (failure.equals("commit_fails")) {
        throw new CommitFailedException("Injected commit failure");
      }
      delegate.commit(base, metadata);
      committed = true;
      if (failure.equals("commit_unknown")) {
        throw new CommitStateUnknownException(new RuntimeException("Injected unknown state"));
      }
    }

    @Override
    public FileIO io() {
      return delegate.io();
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return delegate.metadataFileLocation(fileName);
    }

    @Override
    public LocationProvider locationProvider() {
      return delegate.locationProvider();
    }
  }
}
