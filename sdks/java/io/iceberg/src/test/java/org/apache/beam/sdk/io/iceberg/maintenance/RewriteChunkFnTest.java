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

import static org.apache.beam.sdk.io.iceberg.TestFixtures.SCHEMA;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.avro.SchemaBuilder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergIOReadTest;
import org.apache.beam.sdk.io.iceberg.SerializableTableSpec;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class RewriteChunkFnTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private static final Map<String, String> REWRITE_ALL =
      ImmutableMap.of(SizeBasedFileRewritePlanner.REWRITE_ALL, "true");

  @Before
  public void resetFileIO() {
    TestFileIO.reset();
  }

  private IcebergCatalogConfig catalogConfig() {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(
            ImmutableMap.of(
                "type",
                CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                "warehouse",
                warehouse.location,
                CatalogProperties.FILE_IO_IMPL,
                TestFileIO.class.getName()))
        .build();
  }

  private Table createTable(String name, int formatVersion, @Nullable PartitionSpec spec) {
    return warehouse.createTable(
        TableIdentifier.of("default", name),
        SCHEMA,
        spec,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  private PlanRewriteFn.Planned plan(String table, Map<String, String> options) {
    return new PlanRewriteFn(catalogConfig(), ImmutableList.of(), ImmutableList.of(), options)
        .plan("default." + table, options);
  }

  private RewriteResult rewrite(
      PlannedChunk chunk, @Nullable SerializableTableSpec spec, Map<String, String> options) {
    return new RewriteChunkFn(catalogConfig(), options).rewrite(chunk, checkStateNotNull(spec));
  }

  /** Commits the outputs of {@code results} in place of their inputs. */
  private static void commit(
      Table table, PlanRewriteFn.Planned planned, List<RewriteResult> results) {
    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(checkStateNotNull(planned.count.getStartingSnapshotId()));
    results.forEach(result -> result.getInputs().forEach(in -> rewrite.deleteFile(in.getFile())));
    results.forEach(result -> result.getOutputs().forEach(rewrite::addFile));
    rewrite.commit();
  }

  /**
   * M1a and M5. On v2 and v3, a table has a whole file and a file that planning splits into ranges
   * at its row groups. Both files get equality and position deletes, with DVs on v3. Each chunk and
   * its result go through a Java round trip. After the outputs replace the inputs, the table holds
   * the model's rows. The delete cache is on for the v2 run, since core caches position delete
   * files but never DVs. There the equality delete file opens once in the run, and so does the
   * position delete file that the split file's tasks share. On v3 the equality delete file opens
   * once per task.
   */
  @Test
  public void testRewritesRowsWithDeletes() throws Exception {
    for (int formatVersion : new int[] {2, 3}) {
      String name = "deletes_v" + formatVersion;
      Table table = createTable(name, formatVersion, null);
      RowModel model = new RowModel(warehouse, table);
      DataFile whole = model.append(name + "-whole.parquet", 0, 20, false);
      DataFile split = model.append(name + "-split.parquet", 100, 300, true);
      model.deleteIds(name + "-eq.parquet", 3, 150, 299);
      model.deletePositions(name + "-pos-whole.parquet", whole, 10, 15);
      model.deletePositions(name + "-pos-split.parquet", split, 5, 55, 105, 199);
      boolean cache = formatVersion == 2;
      Map<String, String> options =
          ImmutableMap.of(
              SizeBasedFileRewritePlanner.REWRITE_ALL,
              "true",
              SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES,
              Long.toString(split.fileSizeInBytes() / 4),
              RewriteOptions.CACHE_DELETE_FILES,
              Boolean.toString(cache));

      PlanRewriteFn.Planned planned = plan(name, options);
      TestFileIO.reset();
      List<RewriteResult> results = new ArrayList<>();
      int wholeTasks = 0;
      int splitTasks = 0;
      int tasksWithDv = 0;
      for (PlannedChunk chunk : planned.chunks) {
        PlannedChunk chunkCopy = CoderUtils.clone(SerializableCoder.of(PlannedChunk.class), chunk);
        RewriteResult result =
            CoderUtils.clone(
                SerializableCoder.of(RewriteResult.class),
                rewrite(chunkCopy, planned.spec, options));
        assertEquals(
            Arrays.asList(
                chunk.getTable(), chunk.getRunId(), chunk.getGroupIndex(), chunk.getChunkIndex()),
            Arrays.asList(
                result.getTable(),
                result.getRunId(),
                result.getGroupIndex(),
                result.getChunkIndex()));
        assertEquals(chunk.getTasks().size(), result.getInputs().size());
        for (int i = 0; i < chunk.getTasks().size(); i++) {
          FileScanTask task = chunk.getTasks().get(i);
          FileScanTask taskCopy = chunkCopy.getTasks().get(i);
          assertEquals(
              fields(task.start(), task.length(), task.file(), task.deletes()),
              fields(taskCopy.start(), taskCopy.length(), taskCopy.file(), taskCopy.deletes()));
          // A result's input holds the planned data file and its DVs, and no other delete file
          RewriteResult.Input input = result.getInputs().get(i);
          List<DeleteFile> dvs =
              task.deletes().stream().filter(ContentFileUtil::isDV).collect(Collectors.toList());
          assertEquals(
              fields(task.start(), task.length(), task.file(), dvs),
              fields(input.getStart(), input.getLength(), input.getFile(), input.getDvs()));
          wholeTasks += task.length() == task.file().fileSizeInBytes() ? 1 : 0;
          splitTasks += task.length() < task.file().fileSizeInBytes() ? 1 : 0;
          tasksWithDv += dvs.isEmpty() ? 0 : 1;
        }
        results.add(result);
      }
      assertTrue(name, wholeTasks > 0 && splitTasks > 1);
      assertEquals(name, formatVersion == 3 ? wholeTasks + splitTasks : 0, tasksWithDv);
      assertEquals(name, cache ? 1 : wholeTasks + splitTasks, opened(name + "-eq.parquet"));
      if (cache) {
        assertEquals(name, 1, opened(name + "-pos-split.parquet"));
      }

      commit(table, planned, results);
      model.check();
    }
  }

  private static long opened(String file) {
    return TestFileIO.OPENED.stream().filter(path -> path.endsWith(file)).count();
  }

  /**
   * Lists a task's range, data file and deletes by the fields that must survive Java serialization.
   * It also asserts that the fields planning always sets aren't null, so that two equal lists mean
   * something.
   */
  private static List<Object> fields(
      long start, long length, DataFile file, List<DeleteFile> deletes) {
    assertNotNull(file.manifestLocation());
    assertNotNull(file.dataSequenceNumber());
    assertNotNull(file.fileSequenceNumber());
    List<Object> fields =
        Lists.newArrayList(
            start,
            length,
            file.location(),
            file.manifestLocation(),
            file.dataSequenceNumber(),
            file.fileSequenceNumber(),
            file.firstRowId(),
            file.splitOffsets());
    for (DeleteFile delete : deletes) {
      assertNotNull(delete.manifestLocation());
      if (ContentFileUtil.isDV(delete)) {
        assertNotNull(delete.contentOffset());
        assertNotNull(delete.contentSizeInBytes());
      }
      fields.addAll(
          Arrays.asList(
              delete.location(),
              delete.manifestLocation(),
              delete.dataSequenceNumber(),
              delete.fileSequenceNumber(),
              delete.contentOffset(),
              delete.contentSizeInBytes()));
    }
    return fields;
  }

  /**
   * A Parquet file without field ids has its columns in another order than the table's. It also
   * lacks the table's identity partition column, since a Hive layout keeps that value in the path.
   * The chunk reads the file through the table's name mapping and fills the missing column from the
   * file's partition. The outputs land in that partition. AddFiles registers files like this.
   */
  @Test
  public void testReadsFileWithoutFieldIdsByNameMapping() throws Exception {
    Table table = createTable("mapped", 2, null);
    table.updateSchema().addColumn("region", Types.StringType.get()).commit();
    table.updateSpec().addField("region").commit();
    table
        .updateProperties()
        .set(
            TableProperties.DEFAULT_NAME_MAPPING,
            NameMappingParser.toJson(MappingUtil.create(table.schema())))
        .commit();
    org.apache.avro.Schema fileSchema =
        SchemaBuilder.record("mapped")
            .fields()
            .requiredString("data")
            .requiredLong("id")
            .endRecord();
    List<Map<String, Object>> rows =
        ImmutableList.of(
            ImmutableMap.of("id", 0L, "data", "a", "region", "x"),
            ImmutableMap.of("id", 1L, "data", "b", "region", "x"));
    String path =
        IcebergIOReadTest.createParquetFile(
            fileSchema,
            rows.stream()
                .map(row -> IcebergIOReadTest.avroGenericRecord(fileSchema, row))
                .collect(Collectors.toList()));
    table
        .newFastAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withFormat(FileFormat.PARQUET)
                .withInputFile(Files.localInput(path))
                .withRecordCount(rows.size())
                .withPartitionPath("region=x")
                .build())
        .commit();

    PlanRewriteFn.Planned planned = plan("mapped", REWRITE_ALL);
    PlannedChunk chunk = Iterables.getOnlyElement(planned.chunks);
    RewriteResult result = rewrite(chunk, planned.spec, REWRITE_ALL);
    DataFile output = Iterables.getOnlyElement(result.getOutputs());
    assertEquals(
        Arrays.asList(table.spec().specId(), "x"),
        Arrays.asList(output.specId(), output.partition().get(0, String.class)));
    commit(table, planned, ImmutableList.of(result));
    try (CloseableIterable<Record> read = IcebergGenerics.read(table).build()) {
      assertEquals(
          rows.stream()
              .map(row -> TestFixtures.createRecord(table.schema(), row))
              .collect(Collectors.toSet()),
          ImmutableSet.copyOf(read));
    }
  }

  /**
   * M4's spec-ids check. A chunk from one planning attempt gets the spec side input of an earlier
   * attempt. That side input lacks the chunk's output spec in the first case and its schema in the
   * second. Both times the chunk fails before it opens or creates a file.
   */
  @Test
  public void testRefusesSpecSideInputWithoutThePlansIds() throws Exception {
    PartitionSpec byData = PartitionSpec.builderFor(SCHEMA).identity("data").build();
    Table table = createTable("ids", 2, byData);
    Record record = TestFixtures.createRecord(SCHEMA, ImmutableMap.of("id", 0L, "data", "a"));
    PartitionKey partition = new PartitionKey(byData, SCHEMA);
    partition.partition(record);
    table
        .newFastAppend()
        .appendFile(
            warehouse.writeRecords(
                "ids.parquet", SCHEMA, byData, partition, ImmutableList.of(record)))
        .commit();
    SerializableTableSpec first = checkStateNotNull(plan("ids", REWRITE_ALL).spec);

    // Unpartitioned outputs, in a spec the first attempt's side input lacks
    table.updateSpec().removeField("data").commit();
    PlanRewriteFn.Planned second = plan("ids", REWRITE_ALL);
    PlannedChunk chunk = second.chunks.get(0);
    TestFileIO.reset();
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> rewrite(chunk, first, REWRITE_ALL));
    assertMissingId(e, chunk, "partition spec " + chunk.getOutputSpecId());

    // A new schema, which the second attempt's side input lacks
    table.updateSchema().addColumn("extra", Types.StringType.get()).commit();
    PlannedChunk later = plan("ids", REWRITE_ALL).chunks.get(0);
    TestFileIO.reset();
    e = assertThrows(IllegalStateException.class, () -> rewrite(later, second.spec, REWRITE_ALL));
    assertMissingId(e, later, "schema " + later.getPlanSchemaId());
  }

  private static void assertMissingId(Exception e, PlannedChunk chunk, String missing) {
    String message = String.valueOf(e.getMessage());
    for (String part :
        ImmutableList.of(
            chunk.getTable(),
            chunk.getRunId(),
            missing,
            "another planning attempt",
            "Run the job again")) {
      assertThat(message, containsString(part));
    }
    assertTrue(TestFileIO.OPENED.isEmpty());
    assertTrue(TestFileIO.CREATED.isEmpty());
  }

  /**
   * M4's prefix check. The test calls it directly, since core always puts the requested columns
   * first in a read schema, so no real task fails it. Here {@code _pos} comes before the lineage
   * columns. That order once let a copy by position write {@code _pos} into {@code _row_id}.
   */
  @Test
  public void testRefusesReadSchemaThatDoesNotStartWithTheWriteSchema() {
    Schema writeSchema = MetadataColumns.schemaWithRowLineage(SCHEMA);
    Schema readSchema =
        new Schema(
            ImmutableList.<Types.NestedField>builder()
                .addAll(SCHEMA.columns())
                .add(MetadataColumns.ROW_POSITION)
                .add(MetadataColumns.ROW_ID)
                .add(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER)
                .build());
    assertThrows(
        IllegalStateException.class,
        () -> RewriteRecordReader.checkReadSchema(writeSchema, readSchema));

    // The same ids in the same order, with an int where the write schema has a long
    Schema intIds =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()), SCHEMA.columns().get(1));
    assertThrows(
        IllegalStateException.class, () -> RewriteRecordReader.checkReadSchema(SCHEMA, intIds));
  }

  /**
   * M4's lookup backstop. After the first planning attempt, a column is added, gets an equality
   * delete and is dropped. The second attempt's planning accepts the delete, since an older schema
   * still holds the column. The first attempt's side input has no such schema, so the lookup
   * throws.
   */
  @Test
  public void testLookupFailsOnAFieldTheSpecSideInputLacks() throws Exception {
    Table table = createTable("lookup", 2, null);
    RowModel model = new RowModel(warehouse, table);
    model.append("lookup.parquet", 0, 10, false);
    SerializableTableSpec first = checkStateNotNull(plan("lookup", REWRITE_ALL).spec);

    table.updateSchema().addColumn("extra", Types.StringType.get()).commit();
    Schema extra = table.schema().select("extra");
    int extraId = extra.findField("extra").fieldId();
    table
        .newRowDelta()
        .addDeletes(
            warehouse.writeEqualityDeletes(
                table,
                "lookup-eq.parquet",
                extra,
                null,
                ImmutableList.of(TestFixtures.createRecord(extra, ImmutableMap.of("extra", "x")))))
        .commit();
    table.updateSchema().deleteColumn("extra").commit();
    PlannedChunk chunk = plan("lookup", REWRITE_ALL).chunks.get(0);

    RuntimeException e =
        assertThrows(RuntimeException.class, () -> rewrite(chunk, first, REWRITE_ALL));
    assertThat(
        String.valueOf(e.getMessage()),
        containsString("chunk " + chunk.getChunkIndex() + " of group " + chunk.getGroupIndex()));
    Throwable cause = Throwables.getRootCause(e);
    assertEquals(IllegalArgumentException.class, cause.getClass());
    assertThat(cause.getMessage(), containsString("Cannot find top-level field " + extraId));
  }

  private static class Failure {
    final String name;
    final Runnable inject;
    final String cause;
    final boolean filesStay;

    Failure(String name, Runnable inject, String cause, boolean filesStay) {
      this.name = name;
      this.inject = inject;
      this.cause = cause;
      this.filesStay = filesStay;
    }
  }

  /**
   * M14. A failing chunk deletes the files it wrote, except when a Parquet {@code close()} fails
   * while writing. It throws instead of returning a result, and its error names the last data file
   * it opened.
   */
  @Test
  public void testFailingChunkDeletesItsFiles() throws Exception {
    Table table = createTable("failing", 2, null);
    RowModel model = new RowModel(warehouse, table);
    model.append("failing-a.parquet", 0, 10, false);
    model.append("failing-b.parquet", 10, 20, false);
    PlanRewriteFn.Planned planned = plan("failing", REWRITE_ALL);
    PlannedChunk chunk = Iterables.getOnlyElement(planned.chunks);
    String last = Iterables.getLast(chunk.getTasks()).file().location();

    // A FileIO that fails to build still gets the chunk's error, before any data file opens
    TestFileIO.failInitialize = true;
    RuntimeException unbuilt =
        assertThrows(RuntimeException.class, () -> rewrite(chunk, planned.spec, REWRITE_ALL));
    assertThat(
        String.valueOf(unbuilt.getMessage()),
        containsString(
            "chunk "
                + chunk.getChunkIndex()
                + " of group "
                + chunk.getGroupIndex()
                + " before it opened a data file"));
    assertThat(
        Throwables.getRootCause(unbuilt).getMessage(), containsString("Failed to initialize"));

    for (Failure failure :
        ImmutableList.of(
            new Failure("while writing", () -> TestFileIO.failOpen = last, "Failed to open", false),
            new Failure(
                "while closing", () -> TestFileIO.failWrite = true, "Failed to write", true),
            new Failure(
                "after close", () -> TestFileIO.failClose = true, "Failed to upload", false))) {
      TestFileIO.reset();
      failure.inject.run();
      RuntimeException e =
          assertThrows(
              failure.name,
              RuntimeException.class,
              () -> rewrite(chunk, planned.spec, REWRITE_ALL));
      String message = String.valueOf(e.getMessage());
      for (String part :
          ImmutableList.of(
              chunk.getTable(),
              chunk.getRunId(),
              "chunk " + chunk.getChunkIndex() + " of group " + chunk.getGroupIndex(),
              last,
              "orphan file removal")) {
        assertThat(failure.name, message, containsString(part));
      }
      // Cleanup failures don't replace the cause
      assertThat(
          failure.name, Throwables.getRootCause(e).getMessage(), containsString(failure.cause));

      Set<String> created = ImmutableSet.copyOf(TestFileIO.CREATED);
      assertFalse(failure.name, created.isEmpty());
      assertEquals(
          failure.name,
          failure.filesStay ? ImmutableSet.of() : created,
          ImmutableSet.copyOf(TestFileIO.DELETED));
      for (String file : created) {
        assertEquals(failure.name, failure.filesStay, table.io().newInputFile(file).exists());
      }
    }
  }
}
