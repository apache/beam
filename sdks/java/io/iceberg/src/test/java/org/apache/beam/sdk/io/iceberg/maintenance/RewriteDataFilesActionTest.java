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

import static java.util.stream.Collectors.toList;
import static org.apache.beam.sdk.io.iceberg.IcebergEncryptionTest.assertDataFileIsEncrypted;
import static org.apache.beam.sdk.io.iceberg.IcebergEncryptionTest.writeDataFileWithIceberg;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.FILE1SNAPSHOT1;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.FILE1SNAPSHOT2;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.SCHEMA;
import static org.apache.beam.sdk.io.iceberg.maintenance.CommitRewriteFnTest.assertRewrote;
import static org.apache.beam.sdk.io.iceberg.maintenance.CommitRewriteFnTest.locations;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Splitter;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.SetMultimap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.LongStream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.iceberg.EncryptedTestCatalog;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestKms;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.resourcehints.ResourceHints;
import org.apache.beam.sdk.values.Row;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** End to end on Direct, through {@link RewriteDataFilesAction}. */
@RunWith(JUnit4.class)
public class RewriteDataFilesActionTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private static final String REWRITE_ALL = SizeBasedFileRewritePlanner.REWRITE_ALL;
  private static final String TARGET = SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES;
  private static final String REMOVE_DANGLING_DELETES = RewriteDataFiles.REMOVE_DANGLING_DELETES;
  private static final String JOB_ORDER = RewriteDataFiles.REWRITE_JOB_ORDER;

  private static final Schema CATEGORIZED =
      new Schema(
          required(1, "id", Types.LongType.get()),
          optional(2, "data", Types.StringType.get()),
          optional(3, "category", Types.StringType.get()));
  private static final PartitionSpec BY_CATEGORY =
      PartitionSpec.builderFor(CATEGORIZED).identity("category").build();

  // The rows of the latest run, since a pipeline's DoFns are copies
  private static final List<Row> ROWS = Collections.synchronizedList(new ArrayList<>());

  @Before
  public void reset() {
    TestFileIO.reset();
    TestCatalog.reset();
  }

  private Table createTable(String name, int formatVersion, Schema schema, PartitionSpec spec) {
    return createTable(name, formatVersion, schema, spec, ImmutableMap.of());
  }

  private Table createTable(
      String name,
      int formatVersion,
      Schema schema,
      PartitionSpec spec,
      Map<String, String> properties) {
    Map<String, String> all = new HashMap<>(properties);
    all.put(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion));
    return warehouse.createTable(TableIdentifier.of("default", name), schema, spec, all);
  }

  private RewriteDataFilesAction rewrite(String table, Map<String, String> options) {
    return RewriteDataFilesAction.of(TestCatalog.config(warehouse.location), "default." + table)
        .withOptions(options);
  }

  private static Map<String, String> options(String... keysAndValues) {
    Map<String, String> options = new HashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      options.put(keysAndValues[i], keysAndValues[i + 1]);
    }
    return options;
  }

  /** Runs the rewrite in a pipeline of its own, and returns its row. */
  private static Row run(RewriteDataFilesAction rewrite) {
    ROWS.clear();
    Pipeline pipeline = Pipeline.create(TestPipeline.testingPipelineOptions());
    pipeline.apply(rewrite).apply(ParDo.of(new CollectRows()));
    assertEquals(PipelineResult.State.DONE, pipeline.run().waitUntilFinish());
    return Iterables.getOnlyElement(ROWS);
  }

  private static class CollectRows extends DoFn<Row, Void> {
    @ProcessElement
    public void processElement(@Element Row row) {
      ROWS.add(row);
    }
  }

  private static Row row(
      String table, @Nullable Long snapshotId, long files, long added, long bytes, long removed) {
    return Row.withSchema(CommitRewriteFn.OUTPUT_SCHEMA)
        .addValue("default." + table)
        .addValue(snapshotId)
        .addValues(files, added, bytes, removed)
        .build();
  }

  private static Record record(long id, String data, String category) {
    Record record = GenericRecord.create(CATEGORIZED);
    record.setField("id", id);
    record.setField("data", data);
    record.setField("category", category);
    return record;
  }

  private static List<Record> records(long from, long to, String category) {
    List<Record> records = new ArrayList<>();
    for (long id = from; id < to; id++) {
      records.add(record(id, "row " + id, category));
    }
    return records;
  }

  /** Records whose data doesn't compress, so a file's size follows its row count. */
  private static List<Record> randomRecords(long from, long to, String category, Random random) {
    List<Record> records = new ArrayList<>();
    for (long id = from; id < to; id++) {
      records.add(record(id, Long.toHexString(random.nextLong()), category));
    }
    return records;
  }

  /** Appends {@code records} in the partition of the first one. */
  private static DataFile append(
      RowModel model, Table table, String name, List<Record> records, boolean rowGroups)
      throws IOException {
    return model.append(name, records, partition(table, records.get(0)), rowGroups);
  }

  private static @Nullable StructLike partition(Table table, Record record) {
    if (table.spec().isUnpartitioned()) {
      return null;
    }
    PartitionKey key = new PartitionKey(table.spec(), table.schema());
    key.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(record));
    return key;
  }

  private static List<DataFile> dataFiles(Table table) throws IOException {
    table.refresh();
    List<DataFile> files = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(task -> files.add(task.file()));
    }
    return files;
  }

  private static Set<String> deleteFiles(Table table) throws IOException {
    table.refresh();
    Set<String> locations = new HashSet<>();
    for (ManifestFile manifest : table.currentSnapshot().deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> files =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        files.forEach(file -> locations.add(file.location()));
      }
    }
    return locations;
  }

  /** How many chunks wrote each group's outputs, in ascending order, from the outputs' names. */
  private static List<Integer> chunkCounts(Table table, Snapshot snapshot) {
    // An output's name starts with its group index, then its chunk index
    SetMultimap<String, String> chunks = HashMultimap.create();
    for (DataFile output : snapshot.addedDataFiles(table.io())) {
      List<String> name = Splitter.on('-').splitToList(new Path(output.location()).getName());
      chunks.put(name.get(0), name.get(1));
    }
    return chunks.asMap().values().stream().map(Collection::size).sorted().collect(toList());
  }

  /**
   * M1b, M2, M6 and M25 on two hand-picked tables. One had columns and a struct's fields added and
   * dropped. One was upgraded to v3 after its rows were written.
   */
  @Test
  public void testRewritesEveryShape() throws IOException {
    // Swap a struct's only field, so the structs in the first file hold none of the current
    // fields. Drop a column, one that the table's first spec partitioned by. Then add one and drop
    // it again, which leaves the current schema's id lower than the id of the schema that held it
    Schema nested =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "data", Types.StringType.get()),
            optional(3, "s", Types.StructType.of(optional(4, "a", Types.IntegerType.get()))));
    Table evolved =
        createTable(
            "evolved", 3, nested, PartitionSpec.builderFor(nested).identity("data").build());
    evolved.updateSpec().removeField("data").commit();
    RowModel evolvedRows = new RowModel(warehouse, evolved);
    List<Record> records = new ArrayList<>();
    for (long id = 0; id < 1200; id++) {
      Record record = GenericRecord.create(nested);
      record.setField("id", id);
      record.setField("data", "row " + id);
      if (id % 2 == 0) {
        Record struct = GenericRecord.create(nested.findType("s").asStructType());
        struct.setField("a", (int) id);
        record.setField("s", struct);
      }
      records.add(record);
    }
    DataFile written = evolvedRows.append("evolved-1.parquet", records, null, false);
    evolved
        .updateSchema()
        .addColumn("s", "b", Types.IntegerType.get())
        .deleteColumn("s.a")
        .commit();
    evolved.updateSchema().deleteColumn("data").commit();
    evolved.updateSchema().addColumn("extra", Types.StringType.get()).commit();
    int holding = evolved.schema().schemaId();
    records = new ArrayList<>();
    for (long id = 1200; id < 2400; id++) {
      Record record = GenericRecord.create(evolved.schema());
      record.setField("id", id);
      Record struct = GenericRecord.create(evolved.schema().findType("s").asStructType());
      struct.setField("b", (int) id);
      record.setField("s", struct);
      record.setField("extra", "extra " + id);
      records.add(record);
    }
    evolvedRows.append("evolved-2.parquet", records, null, false);
    evolved.updateSchema().deleteColumn("extra").commit();
    assertTrue(evolved.schema().schemaId() < holding);
    evolvedRows.deletePositions("evolved-dv", written, 1, 2);
    List<DataFile> planned = dataFiles(evolved);
    assertRewrote(evolved, run(rewrite("evolved", options(REWRITE_ALL, "true"))), planned, true);
    evolvedRows.check();

    // Rows planned in the v2 to v3 upgrade window get new ids, as in both engines
    Table upgraded = createTable("upgraded", 2, SCHEMA, PartitionSpec.unpartitioned());
    RowModel upgradedRows = new RowModel(warehouse, upgraded);
    written = upgradedRows.append("upgraded-1.parquet", 0, 1200, false);
    upgradedRows.append("upgraded-2.parquet", 1200, 2400, false);
    upgradedRows.deletePositions("upgraded-pos.parquet", written, 7);
    long start = upgraded.currentSnapshot().sequenceNumber();
    upgraded.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
    planned = dataFiles(upgraded);
    assertRewrote(upgraded, run(rewrite("upgraded", options(REWRITE_ALL, "true"))), planned, true);
    upgradedRows.check();
    List<Long> rowIds = new ArrayList<>();
    try (CloseableIterable<Record> read =
        IcebergGenerics.read(upgraded)
            .project(MetadataColumns.schemaWithRowLineage(upgraded.schema()))
            .build()) {
      for (Record record : read) {
        rowIds.add((Long) record.getField(MetadataColumns.ROW_ID.name()));
        assertEquals(start, record.getField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name()));
      }
    }
    Collections.sort(rowIds);
    assertEquals(LongStream.range(0, rowIds.size()).boxed().collect(toList()), rowIds);
  }

  private static ByteBuffer point(long x, long y) {
    ByteBuffer point = ByteBuffer.allocate(21).order(ByteOrder.LITTLE_ENDIAN);
    point.put((byte) 1).putInt(1).putDouble((double) x).putDouble((double) y).flip();
    return point;
  }

  private static List<Record> v3Records(Schema schema, long from, long to, int partition) {
    LocalDateTime timestamp = LocalDateTime.of(2026, 1, 1 + partition, 0, 0).plusNanos(1);
    VariantMetadata metadata = Variants.metadata("a", "b");
    List<Record> records = new ArrayList<>();
    for (long id = from; id < to; id++) {
      Record record = GenericRecord.create(schema);
      record.setField("id", id);
      record.setField("ts", timestamp);
      record.setField("tstz", timestamp.atOffset(ZoneOffset.UTC));
      record.setField("f", new byte[] {1, 2, (byte) partition});
      record.setField("g", point(id, 1));
      record.setField("geog", point(1, id % 80));
      ShreddedObject object = Variants.object(metadata);
      object.put("a", Variants.of(id));
      object.put("b", Variants.of("v" + id));
      record.setField("v", Variant.of(metadata, object));
      record.setField("tags", ImmutableList.of("t" + id, "u"));
      record.setField("attrs", ImmutableMap.of("k", "v" + id));
      records.add(record);
    }
    return records;
  }

  /**
   * M1b on every v3 type. The table has identity partitions on {@code timestamp_ns}, {@code
   * timestamptz_ns} and {@code fixed} columns, in an old spec and in the current one. One file
   * holds more than the 100 rows a writer buffers to pick its variant shredding. There's also a
   * list and a map, and deletion vectors.
   */
  @Test
  public void testV3Types() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "ts", Types.TimestampNanoType.withoutZone()),
            optional(3, "tstz", Types.TimestampNanoType.withZone()),
            optional(4, "f", Types.FixedType.ofLength(3)),
            optional(5, "u", Types.UnknownType.get()),
            optional(6, "g", Types.GeometryType.crs84()),
            optional(7, "geog", Types.GeographyType.crs84()),
            optional(8, "v", Types.VariantType.get()),
            optional(9, "tags", Types.ListType.ofOptional(10, Types.StringType.get())),
            optional(
                11,
                "attrs",
                Types.MapType.ofOptional(12, 13, Types.StringType.get(), Types.StringType.get())));
    PartitionSpec spec =
        PartitionSpec.builderFor(schema).identity("ts").identity("tstz").identity("f").build();
    Table table =
        createTable(
            "types",
            3,
            schema,
            spec,
            ImmutableMap.of(TableProperties.PARQUET_SHRED_VARIANTS, "true"));
    RowModel model = new RowModel(warehouse, table);
    DataFile shredded =
        append(model, table, "types-1.parquet", v3Records(table.schema(), 0, 150, 0), false);
    model.deletePositions("types-dv-1", shredded, 3, 4);
    table.updateSpec().addField(Expressions.truncate("id", 1000)).commit();
    DataFile current =
        append(model, table, "types-2.parquet", v3Records(table.schema(), 1000, 1150, 1), false);
    model.deletePositions("types-dv-2", current, 0);

    // Core groups every file outside the current spec together, and a group whose rows could
    // change partition isn't supported yet. So the old spec's files share one partition, and each
    // spec gets a run of its own
    List<DataFile> planned =
        dataFiles(table).stream().filter(file -> file.specId() == 0).collect(toList());
    Map<String, String> oldSpec =
        options(REWRITE_ALL, "true", RewriteDataFiles.OUTPUT_SPEC_ID, "0");
    Snapshot snapshot =
        assertRewrote(table, run(rewrite("types", oldSpec).withFilter("id < 1000")), planned, true);
    DataFile output =
        Iterables.getOnlyElement(
            Iterables.filter(
                snapshot.addedDataFiles(table.io()), file -> file.recordCount() > 100));
    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(output.location()), new Configuration()))) {
      assertTrue(
          reader.getFooter().getFileMetaData().getSchema().toString().contains("typed_value"));
    }
    planned = dataFiles(table).stream().filter(file -> file.specId() == 1).collect(toList());
    assertRewrote(
        table,
        run(rewrite("types", options(REWRITE_ALL, "true")).withFilter("id >= 1000")),
        planned,
        true);
    model.check();
  }

  /** M33 on a table whose data files, DV and equality delete are all encrypted. */
  @Test
  public void testEncryptedTable() throws IOException {
    IcebergCatalogConfig catalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("name")
            .setCatalogProperties(
                ImmutableMap.of(
                    CatalogProperties.CATALOG_IMPL,
                    EncryptedTestCatalog.class.getName(),
                    CatalogProperties.WAREHOUSE_LOCATION,
                    warehouse.location,
                    CatalogProperties.ENCRYPTION_KMS_IMPL,
                    TestKms.class.getName()))
            .build();
    TableIdentifier id = TableIdentifier.of("default", "encrypted");
    Table table =
        catalogConfig
            .catalog()
            .buildTable(id, SCHEMA)
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .withProperty(TableProperties.ENCRYPTION_TABLE_KEY, TestKms.MASTER_KEY_ID)
            .create();
    RowModel model = new RowModel(warehouse, table);
    DataFile first = model.append(writeDataFileWithIceberg(table, FILE1SNAPSHOT1), FILE1SNAPSHOT1);
    DataFile second = model.append(writeDataFileWithIceberg(table, FILE1SNAPSHOT2), FILE1SNAPSHOT2);
    DeleteFile deletes = model.deleteIds("encrypted-eq.parquet", 4);
    DeleteFile dv = model.deletePositions("encrypted-dv", first, 1);
    for (ContentFile<?> input : ImmutableList.of(first, second, deletes, dv)) {
      assertNotNull(input.location(), input.keyMetadata());
    }

    List<DataFile> planned = dataFiles(table);
    Row row =
        run(
            RewriteDataFilesAction.of(catalogConfig, "default.encrypted")
                .withOptions(options(REWRITE_ALL, "true")));
    Snapshot snapshot = assertRewrote(table, row, planned, true);
    model.check();
    assertDataFileIsEncrypted(table, Iterables.getOnlyElement(snapshot.addedDataFiles(table.io())));
    assertTrue(
        ((HasTableOperations) table)
            .operations().current().encryptionKeys().stream()
                .anyMatch(key -> key.keyId().equals(snapshot.keyId())));
    Table withoutKms = warehouse.loadTable(id);
    assertThrows(
        IllegalArgumentException.class,
        () -> ImmutableList.copyOf(IcebergGenerics.read(withoutKms).build()));
  }

  /**
   * M2, M3, M11, M20, M22, M25 and M26 on a run cut into chunks. The run rewrites three partitions
   * of a sorted table at a small target, in one commit. That commit carries the user's summary
   * property. One partition's file is split across chunks, and every row of another partition was
   * deleted.
   */
  @Test
  public void testChunkedRun() throws IOException {
    Table table = createTable("chunked", 3, CATEGORIZED, BY_CATEGORY);
    table.replaceSortOrder().asc("id").commit();
    RowModel model = new RowModel(warehouse, table);
    DataFile split = append(model, table, "chunked-a.parquet", records(0, 2000, "a"), true);
    model.deletePositions("chunked-dv-a", split, 5, 1500);
    DataFile some = append(model, table, "chunked-b1.parquet", records(2000, 3200, "b"), false);
    append(model, table, "chunked-b2.parquet", records(3200, 4400, "b"), false);
    model.deletePositions("chunked-dv-b", some, 0);
    DataFile gone = append(model, table, "chunked-c.parquet", records(5000, 6200, "c"), false);
    model.deletePositions("chunked-dv-c", gone, LongStream.range(0, 1200).toArray());
    List<DataFile> planned = dataFiles(table);
    Map<String, String> options =
        options(REWRITE_ALL, "true", TARGET, Long.toString(split.fileSizeInBytes() / 4));
    Row row =
        run(
            rewrite("chunked", options)
                .withSnapshotProperties(ImmutableMap.of("owner", "maintenance")));
    Snapshot snapshot = assertRewrote(table, row, planned, true);
    assertTrue(chunkCounts(table, snapshot).stream().anyMatch(count -> count >= 2));
    assertEquals("maintenance", snapshot.summary().get("owner"));
    // Nothing sorts the outputs of a sorted table, so they carry sort order 0
    for (DataFile output : snapshot.addedDataFiles(table.io())) {
      assertEquals(Integer.valueOf(0), output.sortOrderId());
    }
    model.check();
  }

  /**
   * M16 and M21. When a run's outputs all come out at or above {@code min-file-size-bytes}, the
   * next run has nothing to plan, for a group of one chunk and for a chunked one. When deletes
   * shrink the outputs below it, lowering it to half the target, as the user page suggests, does
   * the same. A run with nothing to plan outputs a row of zeros, and so does a run on a v1 table
   * with no snapshot.
   */
  @Test
  public void testNextRunPlansNothing() throws IOException {
    Random random = new Random(21);
    // A Parquet writer's size estimate runs high while a row group is still in memory, so with one
    // big row group an output rolls early. Row groups well under the target, like the default 128
    // MiB against 512 MiB, keep the outputs near the target.
    Map<String, String> smallRowGroups =
        ImmutableMap.of(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "8192");
    Table table = createTable("settled", 2, CATEGORIZED, BY_CATEGORY, smallRowGroups);
    RowModel model = new RowModel(warehouse, table);
    long target = 0;
    for (int i = 0; i < 16; i++) {
      String category = i < 4 ? "one" : "many";
      List<Record> records = randomRecords(i * 1500, (i + 1) * 1500, category, random);
      long size =
          append(model, table, "settled-" + i + ".parquet", records, false).fileSizeInBytes();
      target += i < 4 ? size : 0;
    }
    Map<String, String> options =
        options(TARGET, Long.toString(target), SizeBasedFileRewritePlanner.MIN_INPUT_FILES, "1");
    List<DataFile> planned = dataFiles(table);
    Snapshot snapshot = assertRewrote(table, run(rewrite("settled", options)), planned, true);
    assertEquals(4, Iterables.size(snapshot.addedDataFiles(table.io())));
    assertEquals(ImmutableList.of(1, 3), chunkCounts(table, snapshot));
    assertEquals(row("settled", null, 0, 0, 0, 0), run(rewrite("settled", options)));
    model.check();

    Table shrunk =
        createTable("shrunk", 2, CATEGORIZED, PartitionSpec.unpartitioned(), smallRowGroups);
    RowModel shrunkRows = new RowModel(warehouse, shrunk);
    target = 0;
    for (int i = 0; i < 8; i++) {
      List<Record> records = randomRecords(i * 1500, (i + 1) * 1500, "x", random);
      target +=
          append(shrunkRows, shrunk, "shrunk-" + i + ".parquet", records, false).fileSizeInBytes();
    }
    shrunkRows.deleteIds(
        "shrunk-eq.parquet", LongStream.range(0, 12000).filter(id -> id % 5 < 2).toArray());
    options =
        options(
            TARGET, Long.toString(target / 2), SizeBasedFileRewritePlanner.MIN_INPUT_FILES, "1");
    planned = dataFiles(shrunk);
    assertRewrote(shrunk, run(rewrite("shrunk", options)), planned, true);
    // Each output came out under min-file-size-bytes, so the next run would take it again
    assertFalse(
        new PlanRewriteFn(
                TestCatalog.config(warehouse.location),
                ImmutableList.of(),
                ImmutableList.of(),
                options)
            .plan("default.shrunk", options)
            .chunks
            .isEmpty());
    options.put(SizeBasedFileRewritePlanner.MIN_FILE_SIZE_BYTES, Long.toString(target / 4));
    assertEquals(row("shrunk", null, 0, 0, 0, 0), run(rewrite("shrunk", options)));
    shrunkRows.check();

    createTable("v1", 1, SCHEMA, PartitionSpec.unpartitioned());
    assertEquals(row("v1", null, 0, 0, 0, 0), run(rewrite("v1", options(REWRITE_ALL, "true"))));
  }

  /** The primitive transforms of the rewrite that have resource hints. */
  private static Map<String, ResourceHints> hints(RewriteDataFilesAction rewrite) {
    Pipeline pipeline = Pipeline.create(TestPipeline.testingPipelineOptions());
    pipeline.apply("Rewrite", rewrite);
    Map<String, ResourceHints> hints = new HashMap<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            ResourceHints hint = node.toAppliedPTransform(pipeline).getResourceHints();
            if (!hint.equals(ResourceHints.create())) {
              hints.put(node.getFullName(), hint);
            }
          }
        });
    return hints;
  }

  /**
   * M31. The min_ram hint reaches the planning and commit steps, and no other step. The names show
   * that both are multi-output {@code ParDo}s, since Dataflow's Runner v1 drops a hint set on a
   * single-output one.
   */
  @Test
  public void testMinRamHint() {
    RewriteDataFilesAction rewrite = rewrite("hinted", ImmutableMap.of());
    assertEquals(ImmutableMap.of(), hints(rewrite));
    ResourceHints hint = ResourceHints.create().withMinRam("3 GiB");
    assertEquals(
        ImmutableMap.of("Rewrite/Plan", hint, "Rewrite/Commit", hint),
        hints(rewrite.withPlanAndCommitMinRam("3 GiB")));
  }

  /** M27's checks on the arguments. Each bad one is refused by the method that takes it. */
  @Test
  public void testRefusesBadArguments() {
    RewriteDataFilesAction rewrite = rewrite("refused", ImmutableMap.of());
    String reserved = RewriteOptions.RESERVED_PREFIX + "owner";
    Map<String, ThrowingRunnable> refusals =
        ImmutableMap.<String, ThrowingRunnable>builder()
            .put("Invalid table name", () -> rewrite("", ImmutableMap.of()))
            .put("'target-file-size'", () -> rewrite.withOptions(options("target-file-size", "1")))
            .put("'512MB'", () -> rewrite.withOptions(options(TARGET, "512MB")))
            .put("'sideways'", () -> rewrite.withOptions(options(JOB_ORDER, "sideways")))
            .put("'yes'", () -> rewrite.withOptions(options(REWRITE_ALL, "yes")))
            .put(reserved, () -> rewrite.withSnapshotProperties(ImmutableMap.of(reserved, "me")))
            .put("'lots'", () -> rewrite.withPlanAndCommitMinRam("lots"))
            .put("'0 GiB'", () -> rewrite.withPlanAndCommitMinRam("0 GiB"))
            .build();
    for (Map.Entry<String, ThrowingRunnable> refusal : refusals.entrySet()) {
      IllegalArgumentException e =
          assertThrows(refusal.getKey(), IllegalArgumentException.class, refusal.getValue());
      assertThat(e.getMessage(), containsString(refusal.getKey()));
    }
    rewrite.withOptions(options(TARGET, "3000000000", JOB_ORDER, "bytes-asc", REWRITE_ALL, "TRUE"));
  }

  /**
   * M23 on v2 and v3, and M29. With {@code remove-dangling-deletes} on, a run removes exactly the
   * delete files that no remaining data file needs, and counts them in its row. It keeps global
   * deletes and an equality delete that lands mid-run. It also removes dangling deletes after a run
   * that planned nothing. The run's four filters, two of each kind, AND together to select one
   * partition.
   */
  @Test
  public void testRemovesDanglingDeletes() throws IOException {
    for (int formatVersion = 2; formatVersion <= 3; formatVersion++) {
      String name = "dangling" + formatVersion;
      Table table = createTable(name, formatVersion, CATEGORIZED, PartitionSpec.unpartitioned());
      PartitionSpec unpartitioned = table.spec();
      RowModel model = new RowModel(warehouse, table);
      append(model, table, name + "-u.parquet", records(0, 1200, "u"), false);
      DeleteFile global = model.deleteIds(name + "-global-1.parquet", 1, 2);
      table.updateSpec().addField("category").commit();
      PartitionSpec spec = table.spec();
      DataFile a = append(model, table, name + "-a.parquet", records(2000, 3200, "a"), false);
      DataFile b = append(model, table, name + "-b.parquet", records(4000, 5200, "b"), false);
      // Both of a's own delete files apply to no data file once a is rewritten
      model.deleteIds(name + "-a-eq.parquet", spec, a.partition(), 2000);
      model.deletePositions(name + "-a-pos.parquet", a, 10);
      DeleteFile kept = model.deletePositions(name + "-b-pos.parquet", b, 0);
      DeleteFile spanning =
          model.deleteIds(name + "-global-2.parquet", unpartitioned, null, 2001, 4001);
      List<DeleteFile> midRun = new ArrayList<>();
      TestCatalog.raceBefore(
          1,
          () -> {
            try {
              midRun.add(model.deleteIds(name + "-mid.parquet", spec, a.partition(), 2002));
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
          });
      Map<String, String> options = options(REWRITE_ALL, "true", REMOVE_DANGLING_DELETES, "true");
      Row row =
          run(
              rewrite(name, options)
                  .withFilter("category IN ('a', 'b')")
                  .withFilter(Expressions.notEqual("category", "b"))
                  .withFilter("id >= 0")
                  .withFilter(Expressions.notNull("data")));
      assertRewrote(table, row, ImmutableList.of(a), false);
      assertEquals(2L, (long) checkStateNotNull(row.getInt64("removed_delete_files_count")));
      Set<String> left =
          locations(ImmutableList.of(global, kept, spanning, Iterables.getOnlyElement(midRun)));
      assertEquals(left, deleteFiles(table));
      model.check();

      // A delete in a partition with no data files applies to nothing from the start
      model.deleteIds(name + "-c-eq.parquet", spec, partition(table, record(9999, "", "c")), 9999);
      assertEquals(
          row(name, null, 0, 0, 0, 1),
          run(rewrite(name, options(REMOVE_DANGLING_DELETES, "true"))));
      assertEquals(left, deleteFiles(table));
      model.check();
    }
  }

  /**
   * M1b and M20 on random tables from fixed seeds. Each table gets random appends and random
   * equality, position or DV deletes. Each run rewrites its table in chunks, with the delete cache
   * on.
   */
  @Test
  public void testSeededRandomTables() throws IOException {
    for (long seed = 0; seed < 3; seed++) {
      String name = "random" + seed;
      Random random = new Random(seed);
      int formatVersion = 2 + random.nextInt(2);
      PartitionSpec spec = random.nextBoolean() ? BY_CATEGORY : PartitionSpec.unpartitioned();
      Table table = createTable(name, formatVersion, CATEGORIZED, spec);
      RowModel model = new RowModel(warehouse, table);
      List<DataFile> files = new ArrayList<>();
      Set<String> withDv = new HashSet<>();
      long nextId = 0;
      int fileCount = 3 + random.nextInt(4);
      for (int i = 0; i < fileCount; i++) {
        int rows = 1000 + random.nextInt(1000);
        List<Record> records = records(nextId, nextId + rows, "p" + random.nextInt(2));
        files.add(append(model, table, name + "-" + i + ".parquet", records, random.nextBoolean()));
        nextId += rows;
        DataFile target = files.get(random.nextInt(files.size()));
        if (random.nextBoolean()) {
          long[] ids = random.longs(1 + random.nextInt(20), 0, nextId).distinct().toArray();
          model.deleteIds(name + "-eq-" + i + ".parquet", table.spec(), target.partition(), ids);
        } else if (formatVersion == 2 || withDv.add(target.location())) {
          long[] positions =
              random.longs(1 + random.nextInt(20), 0, target.recordCount()).distinct().toArray();
          model.deletePositions(name + "-pos-" + i + ".parquet", target, positions);
        }
      }
      List<DataFile> planned = dataFiles(table);
      long size = planned.stream().mapToLong(DataFile::fileSizeInBytes).sum();
      Map<String, String> options =
          options(
              REWRITE_ALL,
              "true",
              TARGET,
              Long.toString(size / 4),
              RewriteOptions.CACHE_DELETE_FILES,
              "true");
      assertRewrote(table, run(rewrite(name, options)), planned, true);
      model.check();
    }
  }
}
