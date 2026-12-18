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
import com.google.common.collect.Iterables;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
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
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler.BadRecordErrorHandler;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.DeleteOrphanFiles.PrefixMismatchMode;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** End-to-end tests of {@link DeleteOrphanFiles}, with real files on local disk. */
@RunWith(JUnit4.class)
public class DeleteOrphanFilesTest {

  /** A cutoff after every file the tests write, so that every listed file is old enough. */
  private static final Instant FUTURE = Instant.now().plus(Duration.standardDays(1));

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  /** Tables that reference files under the {@code hdfs} scheme, which no file system serves. */
  private final List<TableIdentifier> conflictingTables = new ArrayList<>();

  /**
   * Drops the conflicting tables without deleting their data files one by one, which the test
   * warehouse would otherwise try, and retry, for their {@code hdfs} files.
   */
  @After
  public void dropConflictingTables() {
    for (TableIdentifier table : conflictingTables) {
      catalogConfig().catalog().dropTable(table, false);
    }
  }

  private IcebergCatalogConfig catalogConfig() {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(
            ImmutableMap.of(
                "type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP, "warehouse", warehouse.location))
        .build();
  }

  private Table createTable(String name, int formatVersion, Map<String, String> properties) {
    Map<String, String> allProperties = new HashMap<>(properties);
    allProperties.put(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion));
    return warehouse.createTable(
        TableIdentifier.of("default", name),
        TestFixtures.SCHEMA,
        PartitionSpec.unpartitioned(),
        allProperties);
  }

  private Table createTable(String name) {
    return createTable(name, 2, ImmutableMap.of());
  }

  private Table reload(String name) {
    return warehouse.loadTable(TableIdentifier.of("default", name));
  }

  /** Creates an empty file at {@code relativePath} under the table location, returning it. */
  private static String touch(Table table, String relativePath) {
    String location = table.location() + "/" + relativePath;
    try {
      table.io().newOutputFile(location).createOrOverwrite().close();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return location;
  }

  private static void setModified(String location, Instant modified) {
    assertTrue(new File(URI.create(location)).setLastModified(modified.getMillis()));
  }

  private static boolean exists(Table table, String location) {
    return table.io().newInputFile(location).exists();
  }

  private static DataFile dataFile(Table table, String location) {
    return DataFiles.builder(table.spec())
        .withPath(location)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10L)
        .withRecordCount(1L)
        .build();
  }

  /** Appends a data file that exists on disk, returning its location. */
  private static String append(Table table, String relativePath) {
    String location = touch(table, relativePath);
    table.newAppend().appendFile(dataFile(table, location)).commit();
    return location;
  }

  /** Every file that the table's metadata references, as Spark's action collects them. */
  private static Set<String> referencedFiles(Table table) {
    TableMetadata metadata = ((HasTableOperations) table).operations().current();
    Set<String> files = new HashSet<>();
    files.add(checkStateNotNull(metadata.metadataFileLocation()));
    for (TableMetadata.MetadataLogEntry entry : metadata.previousFiles()) {
      files.add(entry.file());
    }
    files.add(table.location() + "/metadata/version-hint.text");
    for (Snapshot snapshot : table.snapshots()) {
      files.add(snapshot.manifestListLocation());
      for (ManifestFile manifest : snapshot.allManifests(table.io())) {
        files.add(manifest.path());
      }
      for (DataFile file : snapshot.addedDataFiles(table.io())) {
        files.add(file.location());
      }
      for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
        files.add(file.location());
      }
    }
    for (org.apache.iceberg.StatisticsFile statistics : metadata.statisticsFiles()) {
      files.add(statistics.path());
    }
    for (org.apache.iceberg.PartitionStatisticsFile statistics :
        metadata.partitionStatisticsFiles()) {
      files.add(statistics.path());
    }
    return files;
  }

  private static void assertAllExist(Table table, Iterable<String> locations) {
    for (String location : locations) {
      assertTrue(location, exists(table, location));
    }
  }

  private Output clean(DeleteOrphanFiles transform, String... tableIds) {
    DeleteOrphanFiles.Output output =
        pipeline.apply(Create.of(ImmutableList.copyOf(tableIds))).apply(transform);
    return new Output(output);
  }

  /** The outputs, with the counts mapped to longs for readable assertions. */
  private static class Output {
    final PCollection<KV<String, Long>> counts;
    final PCollection<KV<String, String>> orphanFiles;

    Output(DeleteOrphanFiles.Output output) {
      this.counts =
          output
              .getResults()
              .apply(
                  "Counts",
                  MapElements.into(
                          TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.longs()))
                      .via(kv -> KV.of(kv.getKey(), kv.getValue().getOrphanFilesCount())));
      this.orphanFiles = output.getOrphanFiles();
    }
  }

  private DeleteOrphanFiles deleteOrphanFiles() {
    return DeleteOrphanFiles.of(catalogConfig()).olderThan(FUTURE);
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

  private static List<KV<String, String>> keyed(String tableId, List<String> locations) {
    List<KV<String, String>> keyed = new ArrayList<>();
    for (String location : locations) {
      keyed.add(KV.of(tableId, location));
    }
    return keyed;
  }

  @Test
  public void testDeletesOrphansAndKeepsEveryReferencedFile() {
    String tableId = "default.everything";
    Table table = createTable("everything");
    String tagged = append(table, "data/tagged.parquet");
    Snapshot tag = table.currentSnapshot();
    table.manageSnapshots().createTag("audit", tag.snapshotId()).commit();
    table.newDelete().deleteFile(tagged).commit();
    String live = append(table, "data/live.parquet");
    DeleteFile positionDeletes =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withPath(touch(table, "data/position-deletes.parquet"))
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L)
            .build();
    DeleteFile equalityDeletes =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofEqualityDeletes(1)
            .withPath(touch(table, "data/equality-deletes.parquet"))
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L)
            .build();
    table.newRowDelta().addDeletes(positionDeletes).addDeletes(equalityDeletes).commit();
    Snapshot main = table.currentSnapshot();
    table.manageSnapshots().createBranch("dev", main.snapshotId()).commit();
    String branched = touch(table, "data/branched.parquet");
    table.newAppend().appendFile(dataFile(table, branched)).toBranch("dev").commit();
    table
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(
                main.snapshotId(),
                touch(table, "metadata/main.stats"),
                10L,
                5L,
                ImmutableList.of()))
        .setStatistics(
            new GenericStatisticsFile(
                42L, touch(table, "metadata/unknown.stats"), 10L, 5L, ImmutableList.of()))
        .commit();
    table
        .updatePartitionStatistics()
        .setPartitionStatistics(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(tag.snapshotId())
                .path(touch(table, "metadata/tag-partition.stats"))
                .fileSizeInBytes(10L)
                .build())
        .commit();
    table = reload("everything");
    Set<String> referenced = referencedFiles(table);
    assertTrue(referenced.contains(tagged));
    assertTrue(referenced.contains(live));
    assertTrue(referenced.contains(branched));

    List<String> orphans =
        ImmutableList.of(
            touch(table, "data/orphan.parquet"),
            touch(table, "metadata/orphan-manifest.avro"),
            touch(table, "data/deeply/nested/orphan.parquet"));
    List<String> hidden =
        ImmutableList.of(
            touch(table, "data/_temporary/attempt.parquet"),
            touch(table, "data/.hidden.parquet"),
            touch(table, "data/_SUCCESS"));

    Output output = clean(deleteOrphanFiles(), tableId);
    PAssert.that(output.counts).containsInAnyOrder(KV.of(tableId, 3L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(keyed(tableId, orphans));
    pipeline.run().waitUntilFinish();

    for (String orphan : orphans) {
      assertFalse(orphan, exists(table, orphan));
    }
    assertAllExist(table, referenced);
    assertAllExist(table, hidden);
  }

  @Test
  public void testKeepsDeletionVectors() {
    String tableId = "default.deletion_vectors";
    Table table = createTable("deletion_vectors", 3, ImmutableMap.of());
    String first = append(table, "data/first.parquet");
    String puffin = touch(table, "data/deletes.puffin");
    table
        .newRowDelta()
        .addDeletes(
            FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withFormat(FileFormat.PUFFIN)
                .withPath(puffin)
                .withFileSizeInBytes(100L)
                .withRecordCount(1L)
                .withReferencedDataFile(first)
                .withContentOffset(4L)
                .withContentSizeInBytes(40L)
                .build())
        .commit();
    String orphan = touch(table, "data/orphan.puffin");

    Output output = clean(deleteOrphanFiles(), tableId);
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of(tableId, orphan));
    pipeline.run().waitUntilFinish();

    assertTrue(exists(table, puffin));
    assertFalse(exists(table, orphan));
  }

  @Test
  public void testCutoffKeepsNewerFiles() {
    String tableId = "default.cutoff";
    Table table = createTable("cutoff");
    append(table, "data/live.parquet");
    Instant now = Instant.now();
    String old = touch(table, "data/old-orphan.parquet");
    setModified(old, now.minus(Duration.standardHours(2)));
    String recent = touch(table, "data/recent-orphan.parquet");

    Output output =
        clean(
            DeleteOrphanFiles.of(catalogConfig()).olderThan(now.minus(Duration.standardHours(1))),
            tableId);
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of(tableId, old));
    pipeline.run().waitUntilFinish();

    assertFalse(exists(table, old));
    assertTrue(exists(table, recent));
  }

  @Test
  public void testDefaultCutoffIsThreeDays() {
    String tableId = "default.default_cutoff";
    Table table = createTable("default_cutoff");
    append(table, "data/live.parquet");
    Instant now = Instant.now();
    String old = touch(table, "data/old-orphan.parquet");
    setModified(old, now.minus(Duration.standardDays(4)));
    String twoDaysOld = touch(table, "data/two-days-old-orphan.parquet");
    setModified(twoDaysOld, now.minus(Duration.standardDays(2)));
    String recent = touch(table, "data/recent-orphan.parquet");

    // Without olderThan, only files older than three days are deleted.
    Output output = clean(IcebergIO.deleteOrphanFiles(catalogConfig()), tableId);
    PAssert.that(output.counts).containsInAnyOrder(KV.of(tableId, 1L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of(tableId, old));
    pipeline.run().waitUntilFinish();

    assertFalse(exists(table, old));
    assertTrue(exists(table, twoDaysOld));
    assertTrue(exists(table, recent));
  }

  @Test
  public void testMetadataFilesOlderThanTheLogAreOrphans() {
    String tableId = "default.metadata_log";
    Table table =
        createTable(
            "metadata_log",
            2,
            ImmutableMap.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"));
    for (int i = 0; i < 4; i++) {
      append(table, "data/" + i + ".parquet");
    }
    table = reload("metadata_log");
    Set<String> referenced = referencedFiles(table);
    List<String> expiredMetadata = new ArrayList<>();
    File metadataDirectory = new File(URI.create(table.location() + "/metadata"));
    for (File file : checkStateNotNull(metadataDirectory.listFiles())) {
      String location = table.location() + "/metadata/" + file.getName();
      if (file.getName().endsWith(".metadata.json") && !referenced.contains(location)) {
        expiredMetadata.add(location);
      }
    }
    assertEquals(3, expiredMetadata.size());

    Output output = clean(deleteOrphanFiles(), tableId);
    PAssert.that(output.orphanFiles).containsInAnyOrder(keyed(tableId, expiredMetadata));
    pipeline.run().waitUntilFinish();

    for (String location : expiredMetadata) {
      assertFalse(location, exists(table, location));
    }
    assertAllExist(table, referenced);
  }

  @Test
  public void testDeletesFilesOfSnapshotsExpiredWithoutCleanup() {
    String tableId = "default.expired";
    Table table = createTable("expired");
    String removed = append(table, "data/removed.parquet");
    table.newDelete().deleteFile(removed).commit();
    append(table, "data/kept.parquet");
    Set<String> before = referencedFiles(reload("expired"));
    // Expire every snapshot but the last without deleting files, as after a failed cleanup.
    table
        .expireSnapshots()
        .expireOlderThan(Long.MAX_VALUE)
        .retainLast(1)
        .cleanExpiredFiles(false)
        .commit();
    table = reload("expired");
    Set<String> after = referencedFiles(table);
    List<String> unreferenced = new ArrayList<>();
    for (String location : before) {
      if (!after.contains(location) && exists(table, location)) {
        unreferenced.add(location);
      }
    }
    assertTrue(unreferenced.contains(removed));

    Output output = clean(deleteOrphanFiles(), tableId);
    PAssert.that(output.orphanFiles).containsInAnyOrder(keyed(tableId, unreferenced));
    pipeline.run().waitUntilFinish();

    for (String location : unreferenced) {
      assertFalse(location, exists(table, location));
    }
    assertAllExist(table, after);
  }

  @Test
  public void testDryRunReportsWithoutDeleting() {
    String tableId = "default.dry_run";
    Table table = createTable("dry_run");
    append(table, "data/live.parquet");
    String orphan = touch(table, "data/orphan.parquet");

    Output output = clean(deleteOrphanFiles().dryRun(true), tableId);
    PAssert.that(output.counts).containsInAnyOrder(KV.of(tableId, 1L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of(tableId, orphan));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertTrue(exists(table, orphan));
    assertEquals(0, counter(result, BatchDeleteFiles.class, BatchDeleteFiles.DELETED_FILES));
  }

  @Test
  public void testPrefixListing() {
    String tableId = "default.prefix";
    Table table = createTable("prefix");
    String live = append(table, "data/live.parquet");
    String orphan = touch(table, "data/nested/orphan.parquet");

    Output output = clean(deleteOrphanFiles().usePrefixListing(true), tableId);
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of(tableId, orphan));
    pipeline.run().waitUntilFinish();

    assertFalse(exists(table, orphan));
    assertTrue(exists(table, live));
  }

  /**
   * Creates a table whose metadata references a file on local disk under the {@code hdfs} scheme,
   * so that listing finds it under {@code file}, and an orphan. Returns {file, orphan}.
   */
  private String[] createConflictingTable(String name) {
    Table table = createTable(name);
    conflictingTables.add(TableIdentifier.of("default", name));
    String file = touch(table, "data/conflicting.parquet");
    assertTrue(file.startsWith("file:/"));
    String referencedAs = "hdfs:" + file.substring("file:".length());
    table.newAppend().appendFile(dataFile(table, referencedAs)).commit();
    return new String[] {file, touch(table, "data/orphan.parquet")};
  }

  @Test
  public void testConflictFailsPipelineAndDeletesNothingFromTheTable() {
    String[] files = createConflictingTable("conflicting");

    clean(deleteOrphanFiles(), "default.conflicting");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(causeMentions(e, "(hdfs, file)"));
    Table table = reload("conflicting");
    assertTrue(exists(table, files[0]));
    assertTrue(exists(table, files[1]));
  }

  @Test
  public void testEqualSchemesResolveConflicts() {
    String[] files = createConflictingTable("equal_schemes");

    Output output =
        clean(
            deleteOrphanFiles().equalSchemes(ImmutableMap.of("hdfs", "file")),
            "default.equal_schemes");
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of("default.equal_schemes", files[1]));
    pipeline.run().waitUntilFinish();

    Table table = reload("equal_schemes");
    assertTrue(exists(table, files[0]));
    assertFalse(exists(table, files[1]));
  }

  @Test
  public void testIgnoreModeKeepsConflictingFiles() {
    String[] files = createConflictingTable("ignore");

    Output output =
        clean(deleteOrphanFiles().prefixMismatchMode(PrefixMismatchMode.IGNORE), "default.ignore");
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of("default.ignore", files[1]));
    pipeline.run().waitUntilFinish();

    Table table = reload("ignore");
    assertTrue(exists(table, files[0]));
    assertFalse(exists(table, files[1]));
  }

  @Test
  public void testDeleteModeDeletesConflictingFiles() {
    String[] files = createConflictingTable("delete_mode");

    Output output =
        clean(
            deleteOrphanFiles().prefixMismatchMode(PrefixMismatchMode.DELETE),
            "default.delete_mode");
    PAssert.that(output.orphanFiles)
        .containsInAnyOrder(
            KV.of("default.delete_mode", files[0]), KV.of("default.delete_mode", files[1]));
    pipeline.run().waitUntilFinish();

    Table table = reload("delete_mode");
    assertFalse(exists(table, files[0]));
    assertFalse(exists(table, files[1]));
  }

  @Test
  public void testConflictDeletesNothingFromOtherTables() {
    createConflictingTable("conflicting_with_other");
    Table clean = createTable("clean_with_other");
    append(clean, "data/live.parquet");
    String orphan = touch(clean, "data/orphan.parquet");

    clean(deleteOrphanFiles(), "default.conflicting_with_other", "default.clean_with_other");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    // Every conflict is reported before any file is deleted from any table.
    assertTrue(causeMentions(e, "(hdfs, file)"));
    assertTrue(exists(clean, orphan));
  }

  @Test
  public void testEqualAuthoritiesApplyToConflicts() {
    Table table = createTable("equal_authorities");
    conflictingTables.add(TableIdentifier.of("default", "equal_authorities"));
    String file = touch(table, "data/conflicting.parquet");
    assertTrue(file.startsWith("file:/") && !file.startsWith("file://"));
    String referencedAs = "hdfs://nn1" + file.substring("file:".length());
    table.newAppend().appendFile(dataFile(table, referencedAs)).commit();

    // The listed file has no authority, which no mapping can give it, so the mapped authority is
    // still a conflict, and is reported as mapped.
    clean(
        deleteOrphanFiles()
            .equalSchemes(ImmutableMap.of("hdfs", "file"))
            .equalAuthorities(ImmutableMap.of("nn1", "nn2")),
        "default.equal_authorities");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(causeMentions(e, "(nn2, null)"));
    assertFalse(causeMentions(e, "nn1"));
    assertFalse(causeMentions(e, "(hdfs, file)"));
    assertTrue(exists(reload("equal_authorities"), file));
  }

  @Test
  public void testEmptyInput() {
    DeleteOrphanFiles.Output output =
        pipeline.apply(Create.empty(StringUtf8Coder.of())).apply(deleteOrphanFiles());
    PAssert.that(output.getResults()).empty();
    PAssert.that(output.getOrphanFiles()).empty();
    pipeline.run().waitUntilFinish();
  }

  /** A {@link HadoopFileIO} that records the number of files in each bulk delete. */
  public static class RecordingFileIO extends HadoopFileIO {
    static final Queue<Integer> BULK_DELETE_SIZES = new ConcurrentLinkedQueue<>();

    @Override
    public void deleteFiles(Iterable<String> paths) {
      BULK_DELETE_SIZES.add(Iterables.size(paths));
      super.deleteFiles(paths);
    }
  }

  @Test
  public void testDeletesInBatchesOfTheConfiguredSize() {
    RecordingFileIO.BULK_DELETE_SIZES.clear();
    String tableId = "default.batches";
    Table table = createTable("batches");
    String live = append(table, "data/live.parquet");
    List<String> orphans =
        ImmutableList.of(
            touch(table, "data/orphan-1.parquet"),
            touch(table, "data/orphan-2.parquet"),
            touch(table, "data/orphan-3.parquet"));
    IcebergCatalogConfig recording =
        IcebergCatalogConfig.builder()
            .setCatalogName("recording")
            .setCatalogProperties(
                ImmutableMap.of(
                    "type",
                    CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                    "warehouse",
                    warehouse.location,
                    CatalogProperties.FILE_IO_IMPL,
                    RecordingFileIO.class.getName()))
            .build();

    Output output =
        clean(DeleteOrphanFiles.of(recording).olderThan(FUTURE).withDeleteBatchSize(1), tableId);
    PAssert.that(output.counts).containsInAnyOrder(KV.of(tableId, 3L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(keyed(tableId, orphans));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    for (String orphan : orphans) {
      assertFalse(orphan, exists(table, orphan));
    }
    assertTrue(exists(table, live));
    assertEquals(3, counter(result, BatchDeleteFiles.class, BatchDeleteFiles.DELETED_FILES));
    assertEquals(
        ImmutableList.of(1, 1, 1), ImmutableList.copyOf(RecordingFileIO.BULK_DELETE_SIZES));
  }

  @Test
  public void testOutputsFollowDeletion() {
    String tableId = "default.after_deletion";
    Table table = createTable("after_deletion");
    append(table, "data/live.parquet");
    String orphan = touch(table, "data/orphan.parquet");

    DeleteOrphanFiles.Output output = pipeline.apply(Create.of(tableId)).apply(deleteOrphanFiles());
    PCollection<Boolean> orphanFileExists =
        output
            .getOrphanFiles()
            .apply(
                "OrphanFileExists",
                MapElements.into(TypeDescriptors.booleans())
                    .via(kv -> new File(URI.create(kv.getValue())).exists()));
    PCollection<Boolean> orphanExistsAtResult =
        output
            .getResults()
            .apply(
                "OrphanExistsAtResult",
                MapElements.into(TypeDescriptors.booleans())
                    .via(kv -> new File(URI.create(orphan)).exists()));
    PAssert.that(orphanFileExists).containsInAnyOrder(false);
    PAssert.that(orphanExistsAtResult).containsInAnyOrder(false);
    pipeline.run().waitUntilFinish();
  }

  /**
   * A {@link HadoopFileIO} that fails to delete files named {@code undeletable*}, without retry.
   */
  public static class FailingDeleteFileIO extends HadoopFileIO {
    @Override
    public void deleteFile(String path) {
      if (path.substring(path.lastIndexOf('/') + 1).startsWith("undeletable")) {
        throw new UncheckedIOException(new IOException("Cannot delete " + path));
      }
      super.deleteFile(path);
    }

    @Override
    public void deleteFiles(Iterable<String> paths) {
      int failures = 0;
      for (String path : paths) {
        try {
          deleteFile(path);
        } catch (RuntimeException e) {
          failures++;
        }
      }
      if (failures > 0) {
        throw new BulkDeletionFailureException(failures);
      }
    }
  }

  @Test
  public void testFailedDeletionsAreCountedAndReported() {
    String tableId = "default.failed_deletion";
    Table table = createTable("failed_deletion");
    append(table, "data/live.parquet");
    String undeletable = touch(table, "data/undeletable.parquet");
    String orphan = touch(table, "data/orphan.parquet");
    IcebergCatalogConfig failingDeletes =
        IcebergCatalogConfig.builder()
            .setCatalogName("failing-deletes")
            .setCatalogProperties(
                ImmutableMap.of(
                    "type",
                    CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                    "warehouse",
                    warehouse.location,
                    CatalogProperties.FILE_IO_IMPL,
                    FailingDeleteFileIO.class.getName()))
            .build();

    Output output = clean(DeleteOrphanFiles.of(failingDeletes).olderThan(FUTURE), tableId);
    // Files whose deletion failed are still orphans in the outputs.
    PAssert.that(output.counts).containsInAnyOrder(KV.of(tableId, 2L));
    PAssert.that(output.orphanFiles)
        .containsInAnyOrder(KV.of(tableId, undeletable), KV.of(tableId, orphan));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertTrue(exists(table, undeletable));
    assertFalse(exists(table, orphan));
    assertEquals(1, counter(result, BatchDeleteFiles.class, BatchDeleteFiles.DELETED_FILES));
    assertEquals(
        1, counter(result, BatchDeleteFiles.class, BatchDeleteFiles.FAILED_FILE_DELETIONS));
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
  }

  /** Returns a map from each summarized record to its description and exception. */
  private static Map<String, String> byRecord(Iterable<String> summaries) {
    Map<String, String> byRecord = new HashMap<>();
    for (String summary : summaries) {
      int separator = summary.indexOf(" | ");
      assertFalse(summary, byRecord.containsKey(summary.substring(0, separator)));
      byRecord.put(summary.substring(0, separator), summary.substring(separator + 3));
    }
    return byRecord;
  }

  @Test
  public void testConflictingTableIsSentToErrorHandler() throws Exception {
    String[] files = createConflictingTable("conflicting");
    Table clean = createTable("clean");
    append(clean, "data/live.parquet");
    String cleanOrphan = touch(clean, "data/orphan.parquet");

    BadRecordErrorHandler<PCollection<String>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new SummarizeBadRecords());
    Output output =
        clean(
            deleteOrphanFiles().withErrorHandler(errorHandler),
            "default.conflicting",
            "default.clean");
    errorHandler.close();

    PAssert.that(output.counts).containsInAnyOrder(KV.of("default.clean", 1L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of("default.clean", cleanOrphan));
    PAssert.that(errorHandler.getOutput())
        .satisfies(
            summaries -> {
              Map<String, String> byRecord = byRecord(summaries);
              assertEquals(
                  ImmutableList.of("default.conflicting"), ImmutableList.copyOf(byRecord.keySet()));
              String failure = byRecord.get("default.conflicting");
              assertTrue(failure, failure.startsWith(DeleteOrphanFiles.CONFLICTS_FOUND));
              assertTrue(failure, failure.contains("ValidationException"));
              assertTrue(failure, failure.contains("(hdfs, file)"));
              return null;
            });
    pipeline.run().waitUntilFinish();

    Table table = reload("conflicting");
    assertTrue(exists(table, files[0]));
    assertTrue(exists(table, files[1]));
    assertFalse(exists(clean, cleanOrphan));
  }

  @Test
  public void testDryRunWithConflictsAndErrorHandler() throws Exception {
    String[] files = createConflictingTable("conflicting");
    Table clean = createTable("clean");
    append(clean, "data/live.parquet");
    String cleanOrphan = touch(clean, "data/orphan.parquet");

    BadRecordErrorHandler<PCollection<String>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new SummarizeBadRecords());
    Output output =
        clean(
            deleteOrphanFiles().dryRun(true).withErrorHandler(errorHandler),
            "default.conflicting",
            "default.clean");
    errorHandler.close();

    // The conflicting table is still reported; the other table's orphan is reported, not deleted.
    PAssert.that(output.counts).containsInAnyOrder(KV.of("default.clean", 1L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of("default.clean", cleanOrphan));
    PAssert.that(errorHandler.getOutput())
        .satisfies(
            summaries -> {
              Map<String, String> byRecord = byRecord(summaries);
              assertEquals(
                  ImmutableList.of("default.conflicting"), ImmutableList.copyOf(byRecord.keySet()));
              return null;
            });
    pipeline.run().waitUntilFinish();

    Table table = reload("conflicting");
    assertTrue(exists(table, files[0]));
    assertTrue(exists(table, files[1]));
    assertTrue(exists(clean, cleanOrphan));
  }

  @Test
  public void testInvalidTablesAreSentToErrorHandler() throws Exception {
    Table valid = createTable("valid");
    append(valid, "data/live.parquet");
    String orphan = touch(valid, "data/orphan.parquet");
    Table gcDisabled =
        createTable("gc_disabled", 2, ImmutableMap.of(TableProperties.GC_ENABLED, "false"));
    append(gcDisabled, "data/live.parquet");
    String gcOrphan = touch(gcDisabled, "data/orphan.parquet");
    createTable("format_v4", 4, ImmutableMap.of());

    BadRecordErrorHandler<PCollection<String>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new SummarizeBadRecords());
    Output output =
        clean(
            deleteOrphanFiles().withErrorHandler(errorHandler),
            "default.valid",
            "default.gc_disabled",
            "default.format_v4",
            "default.missing",
            "");
    errorHandler.close();

    PAssert.that(output.counts).containsInAnyOrder(KV.of("default.valid", 1L));
    PAssert.that(errorHandler.getOutput())
        .satisfies(
            summaries -> {
              Map<String, String> byRecord = byRecord(summaries);
              assertEquals(
                  ImmutableMap.of(
                          "default.gc_disabled", "GC is disabled",
                          "default.format_v4", "format version 4",
                          "default.missing", "NoSuchTableException",
                          "", "Invalid table identifier")
                      .keySet(),
                  byRecord.keySet());
              for (Map.Entry<String, String> expected :
                  ImmutableMap.of(
                          "default.gc_disabled", "GC is disabled",
                          "default.format_v4", "format version 4",
                          "default.missing", "NoSuchTableException",
                          "", "Invalid table identifier")
                      .entrySet()) {
                String failure = byRecord.get(expected.getKey());
                assertTrue(failure, failure.startsWith(PlanOrphanCleanupFn.PLANNING_FAILED));
                assertTrue(failure, failure.contains(expected.getValue()));
              }
              return null;
            });
    pipeline.run().waitUntilFinish();

    assertFalse(exists(valid, orphan));
    assertTrue(exists(gcDisabled, gcOrphan));
  }

  @Test
  public void testInvalidTableFailsPipelineWithoutErrorHandler() {
    Table gcDisabled =
        createTable("gc_disabled", 2, ImmutableMap.of(TableProperties.GC_ENABLED, "false"));
    String orphan = touch(gcDisabled, "data/orphan.parquet");

    clean(deleteOrphanFiles(), "default.gc_disabled");
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(causeMentions(e, "GC is disabled"));
    assertTrue(exists(gcDisabled, orphan));
  }

  @Test
  public void testEachTableIsPlannedOnceWithItsOwnResult() {
    Table first = createTable("first_table");
    append(first, "data/live.parquet");
    String firstOrphan = touch(first, "data/orphan.parquet");
    Table second = createTable("second_table");
    append(second, "data/live.parquet");

    Output output =
        clean(
            deleteOrphanFiles(),
            "default.first_table",
            "default.first_table",
            "{\"namespace\": [\"default\"], \"name\": \"first_table\"}",
            "default.second_table");
    PAssert.that(output.counts)
        .containsInAnyOrder(KV.of("default.first_table", 1L), KV.of("default.second_table", 0L));
    PAssert.that(output.orphanFiles).containsInAnyOrder(KV.of("default.first_table", firstOrphan));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(2, counter(result, PlanOrphanCleanupFn.class, PlanOrphanCleanupFn.TABLES_PLANNED));
  }

  @Test
  public void testWindowedInputIsPlannedOnce() {
    Table table = createTable("windowed");
    append(table, "data/live.parquet");
    String orphan = touch(table, "data/orphan.parquet");

    DeleteOrphanFiles.Output output =
        pipeline
            .apply(
                Create.timestamped(
                    TimestampedValue.of("default.windowed", new Instant(0L)),
                    TimestampedValue.of("default.windowed", new Instant(600_000L))))
            .apply(Window.into(FixedWindows.of(Duration.standardMinutes(1))))
            .apply(deleteOrphanFiles());
    PAssert.that(output.getOrphanFiles()).containsInAnyOrder(KV.of("default.windowed", orphan));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, PlanOrphanCleanupFn.class, PlanOrphanCleanupFn.TABLES_PLANNED));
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
            () -> unbounded.apply(DeleteOrphanFiles.of(catalogConfig())));
    assertTrue(e.getMessage().contains("bounded"));
  }

  @Test
  public void testRejectsInvalidOptions() {
    DeleteOrphanFiles transform = DeleteOrphanFiles.of(catalogConfig());
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> transform.withDeleteBatchSize(0));
    assertTrue(e.getMessage().contains("must be positive"));
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> transform.equalSchemes(ImmutableMap.of("a,b", "x", "b", "y")));
    assertTrue(e.getMessage().contains("b is mapped to both"));
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> transform.equalAuthorities(ImmutableMap.of("a,b", "x", "b", "y")));
    assertTrue(e.getMessage().contains("b is mapped to both"));
    // Mappings that would not make the values equal fail when the option is set.
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> transform.equalSchemes(ImmutableMap.of("s3", "s3a")));
    assertTrue(e.getMessage(), e.getMessage().contains("Equal schemes"));
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> transform.equalAuthorities(ImmutableMap.of("a", "b", "b", "c")));
    assertTrue(e.getMessage(), e.getMessage().contains("Equal authorities"));
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> transform.equalSchemes(ImmutableMap.of(" , ", "s3")));
    assertTrue(e.getMessage(), e.getMessage().contains("must not be blank"));
    // Mapping every equal value directly to one target is allowed.
    transform
        .equalSchemes(ImmutableMap.of("s3,s3a,s3n", "s3a"))
        .equalAuthorities(ImmutableMap.of("a,b,c", "c"));
  }

  @Test
  public void testDisplayData() {
    DisplayData data =
        DisplayData.from(
            DeleteOrphanFiles.of(catalogConfig())
                .olderThan(new Instant(1000L))
                .dryRun(true)
                .equalSchemes(ImmutableMap.of("gs", "gcs")));

    assertThat(data, hasDisplayItem("olderThan", new Instant(1000L)));
    assertThat(data, hasDisplayItem("dryRun", true));
    assertThat(data, hasDisplayItem("prefixMismatchMode", "ERROR"));
    assertThat(data, hasDisplayItem("usePrefixListing", false));
    assertThat(data, hasDisplayItem("deleteBatchSize", 10_000));
    assertThat(data, hasDisplayItem("equalSchemes", "{gs=gcs}"));
    assertThat(data, not(hasDisplayItem("equalAuthorities")));
    assertThat(
        DisplayData.from(DeleteOrphanFiles.of(catalogConfig())), not(hasDisplayItem("olderThan")));
    assertThat(
        DisplayData.from(
            DeleteOrphanFiles.of(catalogConfig()).equalAuthorities(ImmutableMap.of("nn1", "nn2"))),
        hasDisplayItem("equalAuthorities", "{nn1=nn2}"));
  }
}
