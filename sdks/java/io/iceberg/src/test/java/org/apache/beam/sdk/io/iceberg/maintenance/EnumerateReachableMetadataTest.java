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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class EnumerateReachableMetadataTest {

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
    return warehouse.createTable(
        TableIdentifier.of("default", name),
        TestFixtures.SCHEMA,
        null,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  private DataFile append(Table table, String name) {
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath(warehouse.location + "/data/" + name)
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L)
            .build();
    table.newAppend().appendFile(file).commit();
    return file;
  }

  private static SnapshotDescriptor reachable(String tableId, Snapshot snapshot) {
    return SnapshotDescriptor.of(tableId, snapshot, true, ImmutableList.of(), ImmutableMap.of());
  }

  private static SnapshotDescriptor candidate(
      String tableId, Snapshot snapshot, Map<Integer, PartitionSpec> specs) {
    return SnapshotDescriptor.of(tableId, snapshot, false, ImmutableList.of(), specs);
  }

  private EnumerateReachableMetadata.Result enumerate(SnapshotDescriptor... descriptors) {
    return pipeline
        .apply(Create.of(ImmutableList.copyOf(descriptors)))
        .apply(EnumerateReachableMetadata.of(catalogConfig()));
  }

  private static List<ManifestFile> manifests(Table table, Snapshot snapshot) {
    return snapshot.allManifests(table.io());
  }

  private static long counter(PipelineResult result, String name) {
    long total = 0;
    for (MetricResult<Long> counter :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(EnumerateReachableMetadata.class, name))
                    .build())
            .getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  @Test
  public void testEmitsMetadataFilesOfSnapshot() {
    Table table = createTable("metadata_files", 2);
    append(table, "file1.parquet");
    Snapshot snapshot = table.currentSnapshot();
    ManifestFile manifest = manifests(table, snapshot).get(0);
    SnapshotDescriptor descriptor =
        SnapshotDescriptor.of(
            "default.metadata_files",
            snapshot,
            true,
            ImmutableList.of("/stats/s1.puffin"),
            ImmutableMap.of());

    EnumerateReachableMetadata.Result result = enumerate(descriptor);
    PAssert.that(result.files())
        .containsInAnyOrder(
            FileInfo.of(
                snapshot.manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                true,
                "default.metadata_files"),
            FileInfo.of(
                "/stats/s1.puffin", FileCategory.STATISTICS, true, "default.metadata_files"),
            FileInfo.of(manifest.path(), FileCategory.MANIFEST, true, "default.metadata_files"));
    PAssert.that(result.manifests())
        .containsInAnyOrder(ManifestDescriptor.from("default.metadata_files", manifest, true));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testDeduplicatesManifestsSharedBySnapshots() {
    Table table = createTable("shared_manifests", 2);
    List<SnapshotDescriptor> descriptors = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      append(table, "file" + i + ".parquet");
      descriptors.add(reachable("default.shared_manifests", table.currentSnapshot()));
    }
    // Each fast append adds one manifest and keeps the previous ones: 1 + 2 + 3 references.
    List<ManifestFile> all = manifests(table, table.currentSnapshot());
    assertEquals(3, all.size());
    List<ManifestDescriptor> expected = new ArrayList<>();
    for (ManifestFile manifest : all) {
      expected.add(ManifestDescriptor.from("default.shared_manifests", manifest, true));
    }

    EnumerateReachableMetadata.Result result =
        enumerate(descriptors.toArray(new SnapshotDescriptor[0]));
    PAssert.that(result.manifests()).containsInAnyOrder(expected);
    PipelineResult pipelineResult = pipeline.run();
    pipelineResult.waitUntilFinish();

    assertEquals(3, counter(pipelineResult, EnumerateReachableMetadata.MANIFEST_LISTS_READ));
    assertEquals(6, counter(pipelineResult, EnumerateReachableMetadata.MANIFEST_REFERENCES));
    assertEquals(3, counter(pipelineResult, EnumerateReachableMetadata.DISTINCT_MANIFESTS));
  }

  @Test
  public void testReachableCopyOfSharedManifestWins() {
    Table table = createTable("reachable_wins", 2);
    append(table, "file1.parquet");
    Snapshot first = table.currentSnapshot();
    append(table, "file2.parquet");
    Snapshot second = table.currentSnapshot();
    // The first snapshot's only manifest is shared with the second snapshot.
    String shared = manifests(table, first).get(0).path();
    String secondOnly = null;
    for (ManifestFile manifest : manifests(table, second)) {
      if (!manifest.path().equals(shared)) {
        secondOnly = manifest.path();
      }
    }
    assertNotNull(secondOnly);

    EnumerateReachableMetadata.Result result =
        enumerate(
            candidate("default.reachable_wins", first, table.specs()),
            reachable("default.reachable_wins", second));
    PAssert.that(result.manifests())
        .satisfies(
            manifests -> {
              int count = 0;
              for (ManifestDescriptor manifest : manifests) {
                assertTrue(manifest.getReachable());
                assertNull(manifest.partitionSpec());
                count++;
              }
              assertEquals(2, count);
              return null;
            });
    PAssert.that(result.files())
        .containsInAnyOrder(
            FileInfo.of(
                first.manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                false,
                "default.reachable_wins"),
            FileInfo.of(
                second.manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                true,
                "default.reachable_wins"),
            FileInfo.of(shared, FileCategory.MANIFEST, true, "default.reachable_wins"),
            FileInfo.of(secondOnly, FileCategory.MANIFEST, true, "default.reachable_wins"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testCandidateOnlyManifestsCarryTheirSpec() {
    Table table = createTable("carried_spec", 2);
    DataFile file = append(table, "file1.parquet");
    Snapshot first = table.currentSnapshot();
    String candidateOnly = manifests(table, first).get(0).path();
    // Deleting the file rewrites the manifest, so the first manifest is only in the first snapshot.
    table.newDelete().deleteFile(file).commit();
    Snapshot second = table.currentSnapshot();
    for (ManifestFile manifest : manifests(table, second)) {
      assertFalse(manifest.path().equals(candidateOnly));
    }
    int specId = table.spec().specId();
    Types.StructType partitionType = table.spec().partitionType();

    EnumerateReachableMetadata.Result result =
        enumerate(
            candidate("default.carried_spec", first, table.specs()),
            reachable("default.carried_spec", second));
    PAssert.that(result.manifests())
        .satisfies(
            manifests -> {
              boolean sawCandidate = false;
              for (ManifestDescriptor manifest : manifests) {
                if (manifest.getPath().equals(candidateOnly)) {
                  sawCandidate = true;
                  assertFalse(manifest.getReachable());
                  PartitionSpec carried = manifest.partitionSpec();
                  assertNotNull(carried);
                  assertEquals(specId, carried.specId());
                  assertEquals(partitionType, carried.partitionType());
                } else {
                  assertTrue(manifest.getReachable());
                  assertNull(manifest.partitionSpec());
                }
              }
              assertTrue(sawCandidate);
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testReadsSnapshotAfterItExpires() {
    Table table = createTable("expired", 2);
    append(table, "file1.parquet");
    Snapshot expired = table.currentSnapshot();
    ManifestFile manifest = manifests(table, expired).get(0);
    append(table, "file2.parquet");
    SnapshotDescriptor descriptor = candidate("default.expired", expired, table.specs());
    table
        .expireSnapshots()
        .expireSnapshotId(expired.snapshotId())
        .cleanExpiredFiles(false)
        .commit();
    table.refresh();
    assertNull(table.snapshot(expired.snapshotId()));

    EnumerateReachableMetadata.Result result = enumerate(descriptor);
    PAssert.that(result.files())
        .containsInAnyOrder(
            FileInfo.of(
                expired.manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                false,
                "default.expired"),
            FileInfo.of(manifest.path(), FileCategory.MANIFEST, false, "default.expired"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testLegacySnapshotWithoutManifestList() {
    Table table = createTable("legacy_v1", 1);
    append(table, "file1.parquet");
    ManifestFile manifest = manifests(table, table.currentSnapshot()).get(0);
    // Format v1 snapshots written before manifest lists embed their manifest locations.
    Snapshot legacy =
        SnapshotParser.fromJson(
            "{\"snapshot-id\": 42, \"timestamp-ms\": 1000, \"manifests\": [\""
                + manifest.path()
                + "\"]}");
    assertNull(legacy.manifestListLocation());

    String manifestPath = manifest.path();
    long manifestLength = manifest.length();
    EnumerateReachableMetadata.Result result = enumerate(reachable("default.legacy_v1", legacy));
    PAssert.that(result.files())
        .containsInAnyOrder(
            FileInfo.of(manifestPath, FileCategory.MANIFEST, true, "default.legacy_v1"));
    PAssert.that(result.manifests())
        .satisfies(
            manifests -> {
              List<ManifestDescriptor> all = ImmutableList.copyOf(manifests);
              assertEquals(1, all.size());
              ManifestDescriptor only = all.get(0);
              assertEquals(manifestPath, only.getPath());
              assertEquals(manifestLength, only.getLength());
              assertEquals(0, only.getPartitionSpecId());
              assertEquals(42L, only.getSnapshotId());
              assertEquals(ManifestContent.DATA, only.getContent());
              assertTrue(only.getReachable());
              return null;
            });
    PipelineResult pipelineResult = pipeline.run();
    pipelineResult.waitUntilFinish();
    // A legacy snapshot has no manifest list to read.
    assertEquals(0, counter(pipelineResult, EnumerateReachableMetadata.MANIFEST_LISTS_READ));
  }

  @Test
  public void testRejectsFormatV4Table() {
    Table table = createTable("format_v2", 2);
    append(table, "file1.parquet");
    createTable("format_v4", 4);

    enumerate(reachable("default.format_v4", table.currentSnapshot()));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof UnsupportedOperationException);
    assertTrue(e.getCause().getMessage().contains("format version 4"));
  }

  @Test
  public void testUnreadableManifestListFailsPipeline() throws Exception {
    Table table = createTable("missing_list", 2);
    append(table, "file1.parquet");
    Snapshot snapshot = table.currentSnapshot();
    String manifestList = snapshot.manifestListLocation();
    Files.delete(Paths.get(URI.create(manifestList)));

    enumerate(reachable("default.missing_list", snapshot));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(causeMentions(e, Paths.get(URI.create(manifestList)).getFileName().toString()));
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
  public void testCandidateWithoutItsSpecFailsPipeline() {
    Table table = createTable("missing_spec", 2);
    append(table, "file1.parquet");
    Snapshot snapshot = table.currentSnapshot();
    String manifest = manifests(table, snapshot).get(0).path();
    PartitionSpec otherSpec =
        PartitionSpec.builderFor(TestFixtures.SCHEMA).withSpecId(7).identity("data").build();

    enumerate(candidate("default.missing_spec", snapshot, ImmutableMap.of(7, otherSpec)));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalStateException);
    assertTrue(e.getCause().getMessage().contains(manifest));
  }

  @Test
  public void testDeleteManifestsAndCandidateStatistics() {
    Table table = createTable("deletes", 2);
    append(table, "file1.parquet");
    table
        .newRowDelta()
        .addDeletes(
            FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath(warehouse.location + "/data/pos-deletes.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10L)
                .withRecordCount(1L)
                .build())
        .commit();
    Snapshot snapshot = table.currentSnapshot();
    SnapshotDescriptor descriptor =
        SnapshotDescriptor.of(
            "default.deletes",
            snapshot,
            false,
            ImmutableList.of("/stats/candidate.puffin"),
            table.specs());

    EnumerateReachableMetadata.Result result = enumerate(descriptor);
    PAssert.that(result.manifests())
        .satisfies(
            manifests -> {
              boolean sawData = false;
              boolean sawDeletes = false;
              for (ManifestDescriptor manifest : manifests) {
                assertFalse(manifest.getReachable());
                assertNotNull(manifest.partitionSpec());
                sawData |= manifest.getContent() == ManifestContent.DATA;
                sawDeletes |= manifest.getContent() == ManifestContent.DELETES;
              }
              assertTrue(sawData);
              assertTrue(sawDeletes);
              return null;
            });
    PAssert.that(result.files())
        .satisfies(
            files -> {
              boolean sawStatistics = false;
              for (FileInfo file : files) {
                assertFalse(file.getReachable());
                if (file.getCategory() == FileCategory.STATISTICS) {
                  assertEquals("/stats/candidate.puffin", file.getPath());
                  sawStatistics = true;
                }
              }
              assertTrue(sawStatistics);
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testSameManifestPathIsDistinctPerTable() {
    Table table = createTable("source", 2);
    append(table, "file1.parquet");
    createTable("alias", 2);
    Snapshot snapshot = table.currentSnapshot();
    String manifest = manifests(table, snapshot).get(0).path();

    // The same manifest described under two table identifiers is kept once per table.
    EnumerateReachableMetadata.Result result =
        enumerate(
            reachable("default.source", snapshot),
            candidate("default.alias", snapshot, table.specs()));
    PAssert.that(result.files())
        .containsInAnyOrder(
            FileInfo.of(
                snapshot.manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                true,
                "default.source"),
            FileInfo.of(manifest, FileCategory.MANIFEST, true, "default.source"),
            FileInfo.of(
                snapshot.manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                false,
                "default.alias"),
            FileInfo.of(manifest, FileCategory.MANIFEST, false, "default.alias"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testMultipleTables() {
    Table first = createTable("first", 2);
    append(first, "first.parquet");
    Table second = createTable("second", 2);
    append(second, "second.parquet");
    String firstManifest = manifests(first, first.currentSnapshot()).get(0).path();
    String secondManifest = manifests(second, second.currentSnapshot()).get(0).path();

    EnumerateReachableMetadata.Result result =
        enumerate(
            reachable("default.first", first.currentSnapshot()),
            candidate("default.second", second.currentSnapshot(), second.specs()));
    PAssert.that(result.files())
        .containsInAnyOrder(
            FileInfo.of(
                first.currentSnapshot().manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                true,
                "default.first"),
            FileInfo.of(firstManifest, FileCategory.MANIFEST, true, "default.first"),
            FileInfo.of(
                second.currentSnapshot().manifestListLocation(),
                FileCategory.MANIFEST_LIST,
                false,
                "default.second"),
            FileInfo.of(secondManifest, FileCategory.MANIFEST, false, "default.second"));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testEmptyInput() throws Exception {
    EnumerateReachableMetadata.Result result =
        pipeline
            .apply(
                Create.empty(
                    SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class)))
            .apply(EnumerateReachableMetadata.of(catalogConfig()));
    PAssert.that(result.files()).empty();
    PAssert.that(result.manifests()).empty();
    pipeline.run().waitUntilFinish();
  }

  // ---------------------------------------------------------------------------------------------
  // DistinctManifests, combined the way a runner with combiner lifting might.
  // ---------------------------------------------------------------------------------------------

  private static ManifestDescriptor descriptor(boolean reachable) {
    return ManifestDescriptor.builder()
        .setTableIdentifier("default.table")
        .setPath("/metadata/m1.avro")
        .setLength(100L)
        .setPartitionSpecId(0)
        .setContent(ManifestContent.DATA)
        .setSnapshotId(1L)
        .setSequenceNumber(1L)
        .setReachable(reachable)
        .build();
  }

  private static ManifestDescriptor combineWithLifting(ManifestDescriptor... references)
      throws Exception {
    EnumerateReachableMetadata.DistinctManifests fn =
        new EnumerateReachableMetadata.DistinctManifests();
    Coder<Combine.Holder<ManifestDescriptor>> coder =
        fn.getAccumulatorCoder(
            CoderRegistry.createDefault(),
            SchemaRegistry.createDefault().getSchemaCoder(ManifestDescriptor.class));
    List<Combine.Holder<ManifestDescriptor>> partials = new ArrayList<>();
    for (ManifestDescriptor reference : references) {
      partials.add(CoderUtils.clone(coder, fn.addInput(fn.createAccumulator(), reference)));
    }
    return fn.extractOutput(fn.mergeAccumulators(partials));
  }

  @Test
  public void testDistinctManifestsPrefersReachableInAnyOrder() throws Exception {
    ManifestDescriptor reachable = descriptor(true);
    ManifestDescriptor candidate = descriptor(false);
    assertEquals(reachable, combineWithLifting(candidate, reachable));
    assertEquals(reachable, combineWithLifting(reachable, candidate));
    assertEquals(reachable, combineWithLifting(candidate, reachable, candidate));
    assertEquals(candidate, combineWithLifting(candidate, candidate));
    assertEquals(reachable, combineWithLifting(reachable));

    EnumerateReachableMetadata.DistinctManifests fn =
        new EnumerateReachableMetadata.DistinctManifests();
    assertEquals(
        reachable,
        fn.extractOutput(
            fn.mergeAccumulators(
                ImmutableList.of(
                    fn.mergeAccumulators(
                        ImmutableList.of(fn.addInput(fn.createAccumulator(), candidate))),
                    fn.createAccumulator(),
                    fn.addInput(fn.addInput(fn.createAccumulator(), candidate), reachable)))));
  }

  @Test
  public void testDistinctManifestsRejectsEmptyAccumulator() {
    EnumerateReachableMetadata.DistinctManifests fn =
        new EnumerateReachableMetadata.DistinctManifests();
    assertThrows(IllegalStateException.class, () -> fn.extractOutput(fn.createAccumulator()));
  }
}
