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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * End-to-end reachability semantics: {@link WalkSnapshots} followed by {@link SetDifference}, on
 * real tables.
 *
 * <p>Each test plans a snapshot expiration the way an operation's planning step would: the retained
 * snapshots are described as reachable and the expired snapshots as candidates. Most tests simulate
 * the expiration without committing it; one commits it, to cover partition specs removed by the
 * commit. Each test asserts the exact set of files that would be deleted. Nothing is deleted.
 */
@RunWith(JUnit4.class)
public class ReachabilityTest {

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

  private Table createTable(String name, int formatVersion) {
    return createTable(name, PartitionSpec.unpartitioned(), formatVersion);
  }

  private Table createTable(String name, PartitionSpec spec, int formatVersion) {
    return warehouse.createTable(
        TableIdentifier.of("default", name),
        TestFixtures.SCHEMA,
        spec,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  private DataFile dataFile(PartitionSpec spec, String name) {
    DataFiles.Builder builder =
        DataFiles.builder(spec)
            .withPath(warehouse.location + "/data/" + name)
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L);
    if (spec.isPartitioned()) {
      builder.withPartitionPath("data=a");
    }
    return builder.build();
  }

  private DataFile append(Table table, String name) {
    DataFile file = dataFile(table.spec(), name);
    table.newAppend().appendFile(file).commit();
    return file;
  }

  /**
   * Describes the table's snapshots as a planning step would for an expiration of {@code expired}:
   * every other snapshot is reachable, and expired snapshots carry all of the table's specs.
   */
  private static List<SnapshotDescriptor> plan(String tableId, Table table, Set<Long> expired) {
    List<Snapshot> retainedSnapshots = new ArrayList<>();
    List<Snapshot> expiredSnapshots = new ArrayList<>();
    for (Snapshot snapshot : table.snapshots()) {
      (expired.contains(snapshot.snapshotId()) ? expiredSnapshots : retainedSnapshots)
          .add(snapshot);
    }
    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    descriptors.addAll(retained(tableId, table, retainedSnapshots));
    descriptors.addAll(
        SnapshotDescriptor.describe(
            tableId,
            expiredSnapshots,
            false,
            table.statisticsFiles(),
            table.partitionStatisticsFiles(),
            table.specs()));
    return descriptors;
  }

  private static List<SnapshotDescriptor> retained(
      String tableId, Table table, List<Snapshot> snapshots) {
    return SnapshotDescriptor.describe(
        tableId,
        snapshots,
        true,
        table.statisticsFiles(),
        table.partitionStatisticsFiles(),
        ImmutableMap.of());
  }

  private PCollection<FileInfo> deletions(List<SnapshotDescriptor> descriptors) throws Exception {
    return pipeline
        .apply(
            Create.of(descriptors)
                .withCoder(SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class)))
        .apply(WalkSnapshots.of(catalogConfig()))
        .apply(SetDifference.exactLocations());
  }

  /** Returns the locations of manifests listed by any of {@code snapshots}. */
  private static Set<String> manifests(Table table, Snapshot... snapshots) {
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
    Set<String> paths = manifests(table, expired.toArray(new Snapshot[0]));
    paths.removeAll(manifests(table, retained.toArray(new Snapshot[0])));
    return paths;
  }

  /** A deletion candidate ({@link FileInfo#getReachable()} is false) of {@code tableId}. */
  private static FileInfo candidate(String tableId, String path, FileCategory category) {
    return FileInfo.of(path, category, false, tableId);
  }

  private static void addManifests(List<FileInfo> expected, String tableId, Set<String> paths) {
    for (String path : paths) {
      expected.add(candidate(tableId, path, FileCategory.MANIFEST));
    }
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

  @Test
  public void testFileRemovedBeforeRetainedSnapshotIsDeleted() throws Exception {
    String tableId = "default.removed";
    Table table = createTable("removed", 2);
    DataFile removed = append(table, "removed.parquet");
    Snapshot expired = table.currentSnapshot();
    table.newDelete().deleteFile(removed).commit();
    Snapshot retained = table.currentSnapshot();

    // The retained snapshot only records the file as deleted, so nothing retained references it.
    List<FileInfo> expected = new ArrayList<>();
    expected.add(candidate(tableId, removed.location(), FileCategory.DATA));
    expected.add(candidate(tableId, expired.manifestListLocation(), FileCategory.MANIFEST_LIST));
    addManifests(
        expected,
        tableId,
        manifestsOnlyIn(table, ImmutableList.of(expired), ImmutableList.of(retained)));

    PAssert.that(deletions(plan(tableId, table, ImmutableSet.of(expired.snapshotId()))))
        .containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testFileStillLiveInRetainedSnapshotIsKept() throws Exception {
    String tableId = "default.live";
    Table table = createTable("live", 2);
    append(table, "first.parquet");
    Snapshot expired = table.currentSnapshot();
    append(table, "second.parquet");
    Snapshot retained = table.currentSnapshot();
    // The expired snapshot's manifest is shared with the retained snapshot.
    assertEquals(
        ImmutableSet.of(),
        manifestsOnlyIn(table, ImmutableList.of(expired), ImmutableList.of(retained)));

    PAssert.that(deletions(plan(tableId, table, ImmutableSet.of(expired.snapshotId()))))
        .containsInAnyOrder(
            candidate(tableId, expired.manifestListLocation(), FileCategory.MANIFEST_LIST));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    // Each distinct manifest is read once, including the shared one.
    assertEquals(
        manifests(table, expired, retained).size(),
        counter(result, ReadManifests.class, ReadManifests.MANIFESTS_READ));
  }

  @Test
  public void testFileLiveInDifferentRetainedManifestIsKept() throws Exception {
    String tableId = "default.different_manifest";
    Table table = createTable("different_manifest", 2);
    append(table, "file.parquet");
    Snapshot expired = table.currentSnapshot();
    // Rewriting manifests moves the file into a new manifest, so the expired snapshot's manifest
    // is a candidate and its file is protected only by the retained snapshot's new manifest.
    table.rewriteManifests().rewriteIf(manifest -> true).clusterBy(f -> "all").commit();
    Snapshot retained = table.currentSnapshot();
    Set<String> candidateManifests =
        manifestsOnlyIn(table, ImmutableList.of(expired), ImmutableList.of(retained));
    assertFalse(candidateManifests.isEmpty());

    List<FileInfo> expected = new ArrayList<>();
    expected.add(candidate(tableId, expired.manifestListLocation(), FileCategory.MANIFEST_LIST));
    addManifests(expected, tableId, candidateManifests);

    // The data file is reached from both sides, through different manifests, and is kept.
    PAssert.that(deletions(plan(tableId, table, ImmutableSet.of(expired.snapshotId()))))
        .containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testFilesReachableOnlyFromTagAreKept() throws Exception {
    String tableId = "default.tagged";
    Table table = createTable("tagged", 2);
    DataFile tagged = append(table, "tagged.parquet");
    Snapshot tag = table.currentSnapshot();
    table.manageSnapshots().createTag("audit", tag.snapshotId()).commit();
    // Rewriting manifests puts the tagged file in a manifest that only the next snapshot lists.
    table.rewriteManifests().rewriteIf(manifest -> true).clusterBy(f -> "all").commit();
    Snapshot expired = table.currentSnapshot();
    table.newDelete().deleteFile(tagged).commit();
    Snapshot head = table.currentSnapshot();
    Set<String> candidateManifests =
        manifestsOnlyIn(table, ImmutableList.of(expired), ImmutableList.of(tag, head));
    assertFalse(candidateManifests.isEmpty());

    // Plan before committing a real expiration of the middle snapshot.
    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    for (SnapshotDescriptor descriptor :
        plan(tableId, table, ImmutableSet.of(expired.snapshotId()))) {
      if (!descriptor.getReachable()) {
        descriptors.add(descriptor);
      }
    }
    // Expire by age, keeping only the main branch's head: the tag alone keeps its snapshot.
    table
        .expireSnapshots()
        .expireOlderThan(Long.MAX_VALUE)
        .retainLast(1)
        .cleanExpiredFiles(false)
        .commit();
    table.refresh();
    List<Snapshot> retainedSnapshots = ImmutableList.copyOf(table.snapshots());
    assertEquals(
        ImmutableSet.of(tag.snapshotId(), head.snapshotId()),
        ImmutableSet.copyOf(snapshotIds(retainedSnapshots)));
    descriptors.addAll(retained(tableId, table, retainedSnapshots));

    // The tagged file is a candidate through the expired snapshot's manifest and is no longer on
    // the main branch, but the tag still references it, so it is kept.
    List<FileInfo> expected = new ArrayList<>();
    expected.add(candidate(tableId, expired.manifestListLocation(), FileCategory.MANIFEST_LIST));
    addManifests(expected, tableId, candidateManifests);

    PAssert.that(deletions(descriptors)).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testStatisticsOfExpiredSnapshotsAreDeleted() throws Exception {
    String tableId = "default.statistics";
    Table table = createTable("statistics", 2);
    append(table, "first.parquet");
    Snapshot expired = table.currentSnapshot();
    append(table, "second.parquet");
    Snapshot retained = table.currentSnapshot();
    String expiredStats = warehouse.location + "/metadata/expired.stats";
    String expiredPartitionStats = warehouse.location + "/metadata/expired-partition.stats";
    String retainedStats = warehouse.location + "/metadata/retained.stats";
    table
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(
                expired.snapshotId(), expiredStats, 10L, 5L, ImmutableList.of()))
        .setStatistics(
            new GenericStatisticsFile(
                retained.snapshotId(), retainedStats, 10L, 5L, ImmutableList.of()))
        .commit();
    table
        .updatePartitionStatistics()
        .setPartitionStatistics(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(expired.snapshotId())
                .path(expiredPartitionStats)
                .fileSizeInBytes(10L)
                .build())
        .commit();

    PAssert.that(deletions(plan(tableId, table, ImmutableSet.of(expired.snapshotId()))))
        .containsInAnyOrder(
            candidate(tableId, expired.manifestListLocation(), FileCategory.MANIFEST_LIST),
            candidate(tableId, expiredStats, FileCategory.STATISTICS),
            candidate(tableId, expiredPartitionStats, FileCategory.STATISTICS));
    pipeline.run().waitUntilFinish();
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
  public void testDeletionVectorsSharingPuffinFileAreDeletedOnce() throws Exception {
    String tableId = "default.deletion_vectors";
    Table table = createTable("deletion_vectors", 3);
    DataFile first = dataFile(table.spec(), "first.parquet");
    DataFile second = dataFile(table.spec(), "second.parquet");
    table.newAppend().appendFile(first).appendFile(second).commit();
    Snapshot retained = table.currentSnapshot();
    String puffin = warehouse.location + "/data/deletes.puffin";
    table
        .newRowDelta()
        .addDeletes(deletionVector(table, puffin, first, 4L))
        .addDeletes(deletionVector(table, puffin, second, 44L))
        .commit();
    Snapshot expired = table.currentSnapshot();
    // Roll back the deletes, then expire the rolled-back snapshot.
    table.manageSnapshots().rollbackTo(retained.snapshotId()).commit();

    List<FileInfo> expected = new ArrayList<>();
    expected.add(candidate(tableId, puffin, FileCategory.POSITION_DELETES));
    expected.add(candidate(tableId, expired.manifestListLocation(), FileCategory.MANIFEST_LIST));
    addManifests(
        expected,
        tableId,
        manifestsOnlyIn(table, ImmutableList.of(expired), ImmutableList.of(retained)));

    PAssert.that(deletions(plan(tableId, table, ImmutableSet.of(expired.snapshotId()))))
        .containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testManifestsOfRemovedSpecAreReadWithCarriedSpec() throws Exception {
    String tableId = "default.removed_spec";
    Table table =
        createTable(
            "removed_spec",
            PartitionSpec.builderFor(TestFixtures.SCHEMA).identity("data").build(),
            2);
    int originalSpecId = table.spec().specId();
    DataFile partitioned = append(table, "partitioned.parquet");
    table.updateSpec().removeField("data").commit();
    table.newDelete().deleteFile(partitioned).commit();
    // The next append drops the delete's manifest, which has no live files, so the head does not
    // use the original spec.
    append(table, "unpartitioned.parquet");
    Snapshot head = table.currentSnapshot();

    // Plan from the metadata before the commit, as the expiration planner does: every snapshot
    // but the head expires.
    List<Snapshot> expired = new ArrayList<>();
    Set<Long> expiredIds = new HashSet<>();
    for (Snapshot snapshot : table.snapshots()) {
      if (snapshot.snapshotId() != head.snapshotId()) {
        expired.add(snapshot);
        expiredIds.add(snapshot.snapshotId());
      }
    }
    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    for (SnapshotDescriptor descriptor : plan(tableId, table, expiredIds)) {
      if (!descriptor.getReachable()) {
        descriptors.add(descriptor);
      }
    }

    // Commit the expiration, removing the specs that the retained snapshot does not use. Expiring
    // by age rather than by ID matters: Iceberg keeps every snapshot that its branch retention
    // policy (5 days by default) would keep when deciding which specs are still in use.
    table
        .expireSnapshots()
        .expireOlderThan(Long.MAX_VALUE)
        .retainLast(1)
        .cleanExpiredMetadata(true)
        .cleanExpiredFiles(false)
        .commit();
    table.refresh();
    assertFalse(table.specs().containsKey(originalSpecId));
    List<Snapshot> retained = ImmutableList.copyOf(table.snapshots());
    assertEquals(ImmutableList.of(head.snapshotId()), snapshotIds(retained));
    descriptors.addAll(retained(tableId, table, retained));

    List<FileInfo> expected = new ArrayList<>();
    expected.add(candidate(tableId, partitioned.location(), FileCategory.DATA));
    for (Snapshot snapshot : expired) {
      expected.add(candidate(tableId, snapshot.manifestListLocation(), FileCategory.MANIFEST_LIST));
    }
    addManifests(expected, tableId, manifestsOnlyIn(table, expired, retained));

    PAssert.that(deletions(descriptors)).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  private static List<Long> snapshotIds(List<Snapshot> snapshots) {
    List<Long> ids = new ArrayList<>();
    for (Snapshot snapshot : snapshots) {
      ids.add(snapshot.snapshotId());
    }
    return ids;
  }

  @Test
  public void testUnreadableReachableManifestFailsPipeline() throws Exception {
    String tableId = "default.unreadable";
    Table table = createTable("unreadable", 2);
    append(table, "first.parquet");
    Snapshot expired = table.currentSnapshot();
    append(table, "second.parquet");
    Snapshot retained = table.currentSnapshot();
    // A manifest only the retained snapshot lists. Losing it must not shrink the reachable set.
    Set<String> retainedOnly =
        manifestsOnlyIn(table, ImmutableList.of(retained), ImmutableList.of(expired));
    assertEquals(1, retainedOnly.size());
    String manifest = retainedOnly.iterator().next();
    Files.delete(Paths.get(URI.create(manifest)));

    deletions(plan(tableId, table, ImmutableSet.of(expired.snapshotId())));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(causeMentions(e, Paths.get(URI.create(manifest)).getFileName().toString()));
  }

  private static boolean causeMentions(Throwable error, String text) {
    for (@Nullable Throwable cause = error; cause != null; cause = cause.getCause()) {
      String message = cause.getMessage();
      if (message != null && message.contains(text)) {
        return true;
      }
    }
    return false;
  }

  @Test
  public void testSameLocationInTwoTablesIsMatchedPerTable() throws Exception {
    Table expiring = createTable("expiring", 2);
    Table keeping = createTable("keeping", 2);
    // Both tables reference the same data file location.
    DataFile shared = dataFile(expiring.spec(), "shared.parquet");
    expiring.newAppend().appendFile(shared).commit();
    Snapshot expired = expiring.currentSnapshot();
    expiring.newDelete().deleteFile(shared).commit();
    Snapshot retained = expiring.currentSnapshot();
    keeping.newAppend().appendFile(shared).commit();

    // The other table's reference does not protect the file, as if each table ran alone. Tables
    // that share files are expected to disable garbage collection.
    List<FileInfo> expected = new ArrayList<>();
    expected.add(candidate("default.expiring", shared.location(), FileCategory.DATA));
    expected.add(
        candidate("default.expiring", expired.manifestListLocation(), FileCategory.MANIFEST_LIST));
    addManifests(
        expected,
        "default.expiring",
        manifestsOnlyIn(expiring, ImmutableList.of(expired), ImmutableList.of(retained)));

    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    descriptors.addAll(plan("default.expiring", expiring, ImmutableSet.of(expired.snapshotId())));
    descriptors.addAll(plan("default.keeping", keeping, ImmutableSet.of()));

    PAssert.that(deletions(descriptors)).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testNothingExpiredDeletesNothing() throws Exception {
    Table table = createTable("nothing_expired", 2);
    append(table, "first.parquet");
    append(table, "second.parquet");
    createTable("no_snapshots", 2);

    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    descriptors.addAll(plan("default.nothing_expired", table, ImmutableSet.of()));
    // A table without snapshots contributes no descriptors.
    descriptors.addAll(
        plan(
            "default.no_snapshots",
            warehouse.loadTable(TableIdentifier.of("default", "no_snapshots")),
            ImmutableSet.of()));

    PAssert.that(deletions(descriptors)).empty();
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testOrphanShapedRunDeletesOnlyUnreferencedListedFiles() throws Exception {
    String tableId = "default.orphans";
    Table table = createTable("orphans", 2);
    DataFile live = append(table, "live.parquet");
    append(table, "other.parquet");
    Snapshot head = table.currentSnapshot();
    String manifest = head.allManifests(table.io()).get(0).path();
    String orphanData = warehouse.location + "/data/orphan.parquet";
    String orphanMetadata = warehouse.location + "/metadata/orphan.avro";

    // Every snapshot is reachable; the candidates are files "listed" from storage.
    List<FileInfo> listed =
        ImmutableList.of(
            candidate(tableId, live.location(), FileCategory.UNKNOWN),
            candidate(tableId, manifest, FileCategory.UNKNOWN),
            candidate(tableId, head.manifestListLocation(), FileCategory.UNKNOWN),
            candidate(tableId, orphanData, FileCategory.UNKNOWN),
            candidate(tableId, orphanMetadata, FileCategory.UNKNOWN));
    PCollection<FileInfo> reachable =
        pipeline
            .apply(
                "Snapshots",
                Create.of(plan(tableId, table, ImmutableSet.of()))
                    .withCoder(
                        SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class)))
            .apply(WalkSnapshots.of(catalogConfig()));
    PCollection<FileInfo> candidates =
        pipeline.apply(
            "Listed",
            Create.of(listed)
                .withCoder(SchemaRegistry.createDefault().getSchemaCoder(FileInfo.class)));

    PAssert.that(
            PCollectionList.of(reachable)
                .and(candidates)
                .apply(Flatten.pCollections())
                .apply(SetDifference.exactLocations()))
        .containsInAnyOrder(
            candidate(tableId, orphanData, FileCategory.UNKNOWN),
            candidate(tableId, orphanMetadata, FileCategory.UNKNOWN));
    pipeline.run().waitUntilFinish();
  }
}
