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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ListStorageTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  /** Files are dated relative to this cutoff. */
  private static final long CUTOFF = 2_000_000_000L;

  private static final long OLD = CUTOFF - 1_000L;
  private static final long NEW = CUTOFF + 1_000L;

  private IcebergCatalogConfig catalogConfig() {
    return catalogConfig(ImmutableMap.of());
  }

  private IcebergCatalogConfig catalogConfig(ImmutableMap<String, String> extraProperties) {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(
            ImmutableMap.<String, String>builder()
                .put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP)
                .put("warehouse", warehouse.location)
                .putAll(extraProperties)
                .build())
        .build();
  }

  private String createTable(String name) {
    warehouse.createTable(TableIdentifier.of("default", name), TestFixtures.SCHEMA);
    return "default." + name;
  }

  /** Returns the location of a fresh directory to list. */
  private String newRoot(String name) throws IOException {
    String location = warehouse.location + "/listing/" + name;
    Files.createDirectories(localPath(location));
    return location;
  }

  /** Creates a file under {@code root} with the given modification time, returning its location. */
  private static String createFile(String root, String relativePath, long modifiedMillis)
      throws IOException {
    String location = root + "/" + relativePath;
    Path path = localPath(location);
    Files.createDirectories(path.getParent());
    Files.createFile(path);
    Files.setLastModifiedTime(path, FileTime.fromMillis(modifiedMillis));
    return location;
  }

  private static Path localPath(String location) {
    return Paths.get(URI.create(location));
  }

  /** Returns the location as Hadoop renders it, which is how listed files are reported. */
  private static String listed(String location) {
    return new org.apache.hadoop.fs.Path(location).toString();
  }

  private static FileInfo candidate(String location, String table) {
    return FileInfo.of(listed(location), FileCategory.UNKNOWN, false, table);
  }

  private static long counter(PipelineResult result, String name) {
    long total = 0;
    for (MetricResult<Long> counter :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(ListStorage.class, name))
                    .build())
            .getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  private PCollection<FileInfo> list(ListStorage transform, ListingDescriptor... descriptors) {
    return pipeline.apply(Create.of(ImmutableList.copyOf(descriptors))).apply(transform);
  }

  @Test
  public void testListsFilesOlderThanCutoff() throws IOException {
    String table = createTable("cutoff");
    String root = newRoot("cutoff");
    String old = createFile(root, "data/old.parquet", OLD);
    createFile(root, "data/new.parquet", NEW);
    createFile(root, "data/at-cutoff.parquet", CUTOFF);
    String oldMetadata = createFile(root, "metadata/v1.metadata.json", OLD);

    PAssert.that(
            list(ListStorage.of(catalogConfig()), ListingDescriptor.of(table, root, CUTOFF, false)))
        .containsInAnyOrder(candidate(old, table), candidate(oldMetadata, table));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(2, counter(result, ListStorage.FILES_LISTED));
    // The cutoff is exclusive: a file modified exactly at the cutoff is too new.
    assertEquals(2, counter(result, ListStorage.FILES_SKIPPED_TOO_NEW));
  }

  @Test
  public void testSkipsHiddenPathsButNotUnderscorePartitionDirectories() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()), optional(2, "_part", Types.StringType.get()));
    warehouse.createTable(
        TableIdentifier.of("default", "hidden"),
        schema,
        PartitionSpec.builderFor(schema).identity("_part").build());
    String table = "default.hidden";
    String root = newRoot("hidden");
    String partitioned = createFile(root, "data/_part=a/file.parquet", OLD);
    String visible = createFile(root, "data/file.parquet", OLD);
    createFile(root, "data/_temporary/attempt/file.parquet", OLD);
    createFile(root, "data/.staging/file.parquet", OLD);
    createFile(root, "data/_SUCCESS", OLD);
    createFile(root, "data/.file.parquet.crc", OLD);

    PAssert.that(
            list(ListStorage.of(catalogConfig()), ListingDescriptor.of(table, root, CUTOFF, false)))
        .containsInAnyOrder(candidate(partitioned, table), candidate(visible, table));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testDistributesWideDirectories() throws IOException {
    String table = createTable("wide");
    String root = newRoot("wide");
    List<FileInfo> expected = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      expected.add(candidate(createFile(root, "data/part-" + i + "/file.parquet", OLD), table));
    }
    expected.add(candidate(createFile(root, "root.parquet", OLD), table));

    // With at most 2 direct subdirectories at the top level, the 4 partitions are distributed.
    PAssert.that(
            list(
                ListStorage.of(catalogConfig()).withLimits(3, 2, 10),
                ListingDescriptor.of(table, root, CUTOFF, false)))
        .containsInAnyOrder(expected);
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(4, counter(result, ListStorage.DIRECTORIES_DISTRIBUTED));
    assertEquals(5, counter(result, ListStorage.FILES_LISTED));
  }

  @Test
  public void testContinuesDeepTreesOnWorkers() throws IOException {
    String table = createTable("deep");
    String root = newRoot("deep");
    String deep = createFile(root, "a/b/c/d/e/file.parquet", OLD);

    // The top level lists only one level; everything below is listed by the worker tier.
    PAssert.that(
            list(
                ListStorage.of(catalogConfig()).withLimits(1, 10, 10),
                ListingDescriptor.of(table, root, CUTOFF, false)))
        .containsInAnyOrder(candidate(deep, table));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, ListStorage.DIRECTORIES_DISTRIBUTED));
  }

  @Test
  public void testFailsBeyondMaximumDepth() throws IOException {
    String table = createTable("too_deep");
    String root = newRoot("too_deep");
    createFile(root, "a/b/c/file.parquet", OLD);

    list(
        ListStorage.of(catalogConfig()).withLimits(1, 10, 1),
        ListingDescriptor.of(table, root, CUTOFF, false));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalStateException);
    assertTrue(e.getCause().getMessage().contains("deeper than the maximum depth of 1"));
  }

  @Test
  public void testPrefixListing() throws IOException {
    String table = createTable("prefix");
    String root = newRoot("prefix");
    String old = createFile(root, "data/part-0/old.parquet", OLD);
    createFile(root, "data/part-0/new.parquet", NEW);
    createFile(root, "data/_temporary/file.parquet", OLD);

    PAssert.that(
            list(
                // Prefix listing does not distribute, whatever the limits.
                ListStorage.of(catalogConfig()).withLimits(1, 0, 1),
                ListingDescriptor.of(table, root, CUTOFF, true)))
        .containsInAnyOrder(candidate(old, table));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(0, counter(result, ListStorage.DIRECTORIES_DISTRIBUTED));
    assertEquals(1, counter(result, ListStorage.FILES_SKIPPED_TOO_NEW));
  }

  /** A {@link FileIO} without prefix operations, delegating to {@link HadoopFileIO}. */
  public static class NoPrefixFileIO implements FileIO {
    private final HadoopFileIO delegate = new HadoopFileIO(new Configuration());

    @Override
    public InputFile newInputFile(String path) {
      return delegate.newInputFile(path);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      return delegate.newOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {
      delegate.deleteFile(path);
    }
  }

  @Test
  public void testPrefixListingHiddenPathsWithTrailingSlash() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()), optional(2, "_part", Types.StringType.get()));
    warehouse.createTable(
        TableIdentifier.of("default", "prefix_hidden"),
        schema,
        PartitionSpec.builderFor(schema).identity("_part").build());
    String table = "default.prefix_hidden";
    String root = newRoot("prefix_hidden");
    String partitioned = createFile(root, "_part=a/file.parquet", OLD);
    String visible = createFile(root, "file.parquet", OLD);
    createFile(root, "_temporary/file.parquet", OLD);
    createFile(root, "_SUCCESS", OLD);

    // The trailing slash is removed, so top-level hidden paths are recognized.
    PAssert.that(
            list(
                ListStorage.of(catalogConfig()),
                ListingDescriptor.of(table, listed(root) + "/", CUTOFF, true)))
        .containsInAnyOrder(candidate(partitioned, table), candidate(visible, table));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testWorkerTierAppliesCutoffAndHiddenPaths() throws IOException {
    String table = createTable("worker_filters");
    String root = newRoot("worker_filters");
    String old = createFile(root, "a/b/old.parquet", OLD);
    createFile(root, "a/b/new.parquet", NEW);
    createFile(root, "a/b/_temporary/file.parquet", OLD);
    createFile(root, "a/.hidden/file.parquet", OLD);

    // Everything below the root is listed by the worker tier.
    PAssert.that(
            list(
                ListStorage.of(catalogConfig()).withLimits(1, 10, 10),
                ListingDescriptor.of(table, root, CUTOFF, false)))
        .containsInAnyOrder(candidate(old, table));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(1, counter(result, ListStorage.DIRECTORIES_DISTRIBUTED));
    assertEquals(1, counter(result, ListStorage.FILES_SKIPPED_TOO_NEW));
  }

  @Test
  public void testHiddenDirectoriesDoNotCountTowardSubdirectoryLimit() throws IOException {
    String table = createTable("hidden_limit");
    String root = newRoot("hidden_limit");
    String a = createFile(root, "a/file.parquet", OLD);
    String b = createFile(root, "b/file.parquet", OLD);
    createFile(root, "_temporary/file.parquet", OLD);
    createFile(root, ".staging/file.parquet", OLD);

    // Two visible subdirectories fit the limit of 2, so nothing is distributed.
    PAssert.that(
            list(
                ListStorage.of(catalogConfig()).withLimits(3, 2, 10),
                ListingDescriptor.of(table, root, CUTOFF, false)))
        .containsInAnyOrder(candidate(a, table), candidate(b, table));
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    assertEquals(0, counter(result, ListStorage.DIRECTORIES_DISTRIBUTED));
  }

  @Test
  public void testPrefixListingRequiresPrefixOperations() throws IOException {
    String table = createTable("no_prefix");
    String root = newRoot("no_prefix");
    createFile(root, "data/file.parquet", OLD);

    list(
        ListStorage.of(
            catalogConfig(
                ImmutableMap.of(CatalogProperties.FILE_IO_IMPL, NoPrefixFileIO.class.getName()))),
        ListingDescriptor.of(table, root, CUTOFF, true));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof IllegalArgumentException);
    assertTrue(e.getCause().getMessage().contains("does not support prefix operations"));
  }

  @Test
  public void testMissingLocationFailsPipeline() {
    String table = createTable("missing");

    list(
        ListStorage.of(catalogConfig()),
        ListingDescriptor.of(table, warehouse.location + "/listing/missing", CUTOFF, false));
    PipelineExecutionException e =
        assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(e.getCause() instanceof UncheckedIOException);
    assertTrue(e.getCause().getMessage().contains("missing"));
  }

  @Test
  public void testListsMultipleTables() throws IOException {
    String first = createTable("first");
    String second = createTable("second");
    String firstRoot = newRoot("first");
    String secondRoot = newRoot("second");
    String firstFile = createFile(firstRoot, "data/file.parquet", OLD);
    String secondFile = createFile(secondRoot, "data/file.parquet", OLD);

    PAssert.that(
            list(
                ListStorage.of(catalogConfig()),
                ListingDescriptor.of(first, firstRoot, CUTOFF, false),
                ListingDescriptor.of(second, secondRoot, CUTOFF, false)))
        .containsInAnyOrder(candidate(firstFile, first), candidate(secondFile, second));
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testEmptyDirectory() throws IOException {
    String table = createTable("empty");
    String root = newRoot("empty");

    PAssert.that(
            list(ListStorage.of(catalogConfig()), ListingDescriptor.of(table, root, CUTOFF, false)))
        .empty();
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testRejectsInvalidLimits() {
    ListStorage transform = ListStorage.of(catalogConfig());
    assertThrows(IllegalArgumentException.class, () -> transform.withLimits(0, 10, 10));
    assertThrows(IllegalArgumentException.class, () -> transform.withLimits(1, -1, 10));
    assertThrows(IllegalArgumentException.class, () -> transform.withLimits(1, 10, 0));
  }
}
