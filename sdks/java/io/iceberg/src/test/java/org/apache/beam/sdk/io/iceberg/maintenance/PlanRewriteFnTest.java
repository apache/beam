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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Ints;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.SerializableTableSpec;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.testing.ExpectedLogs;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIOParser;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PlanRewriteFnTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public ExpectedLogs logs = ExpectedLogs.none(PlanRewriteFn.class);

  private static final long MIB = 1024L * 1024;
  private static final Pattern RUN_ID =
      Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
  private static final ByteBuffer KEY_METADATA = ByteBuffer.wrap(new byte[] {1, 2, 3, 4});
  private static final Map<String, String> REWRITE_ALL =
      ImmutableMap.of(SizeBasedFileRewritePlanner.REWRITE_ALL, "true");
  private static final Schema ID_SCHEMA = SCHEMA.select("id");
  private static final String UNSUPPORTED =
      "this version of RewriteDataFilesAction doesn't support ";
  private static final String FILTER_HINT =
      "Leave this file's partition out with a filter to rewrite the rest.";

  private IcebergCatalogConfig catalogConfig() {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(
            ImmutableMap.of(
                "catalog-impl",
                TestCatalog.class.getName(),
                "warehouse",
                warehouse.location,
                TestCatalog.REFUSE_SCANS,
                "true"))
        .build();
  }

  private PlanRewriteFn.Planned plan(String table, Map<String, String> options) {
    return new PlanRewriteFn(catalogConfig(), ImmutableList.of(), ImmutableList.of(), options)
        .plan("default." + table, options);
  }

  private Table createTable(String name, Map<String, String> properties) {
    return warehouse.createTable(TableIdentifier.of("default", name), SCHEMA, null, properties);
  }

  private Table createTable(String name, int formatVersion) {
    return createTable(
        name, ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  private static void append(Table table, DataFile... files) {
    AppendFiles append = table.newFastAppend();
    for (DataFile file : files) {
      append.appendFile(file);
    }
    append.commit();
  }

  /** A data file that exists only in table metadata, which is all that planning reads. */
  private DataFile file(PartitionSpec spec, @Nullable String partition, String name, long size) {
    DataFiles.Builder file =
        DataFiles.builder(spec)
            .withPath(warehouse.location + "/" + name)
            .withFormat(FileFormat.fromFileName(name))
            .withFileSizeInBytes(size)
            .withRecordCount(1000);
    return (partition == null ? file : file.withPartitionPath(partition)).build();
  }

  private DataFile file(String name) {
    return file(PartitionSpec.unpartitioned(), null, name, 1000);
  }

  /** An equality delete on field {@code equalityId} that exists only in table metadata. */
  private DeleteFile deleteFile(
      PartitionSpec spec, @Nullable String partition, String name, long size, int equalityId) {
    FileMetadata.Builder file =
        FileMetadata.deleteFileBuilder(spec)
            .ofEqualityDeletes(equalityId)
            .withPath(warehouse.location + "/" + name)
            .withFormat(FileFormat.fromFileName(name))
            .withFileSizeInBytes(size)
            .withRecordCount(1);
    return (partition == null ? file : file.withPartitionPath(partition)).build();
  }

  /** Creates the table for one refusal and returns what its message names besides the table. */
  private interface Setup {
    List<String> create(String table) throws IOException;
  }

  /** A table that planning must refuse, and how. */
  private static class Refusal {
    final String table;
    final Class<? extends RuntimeException> type;
    final Setup setup;
    List<String> filters = ImmutableList.of();
    boolean namesRunId = true;

    Refusal(String table, Class<? extends RuntimeException> type, Setup setup) {
      this.table = table;
      this.type = type;
      this.setup = setup;
    }

    Refusal withFilter(String filter) {
      this.filters = ImmutableList.of(filter);
      return this;
    }

    Refusal withoutRunId() {
      this.namesRunId = false;
      return this;
    }
  }

  private DataFile encrypted(DataFile file) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .copy(file)
        .withEncryptionKeyMetadata(KEY_METADATA)
        .build();
  }

  /** How refusal messages spell a format: ORC and Avro. */
  private static String spelling(FileFormat format) {
    return format == FileFormat.AVRO ? "Avro" : format.name();
  }

  private Refusal formatFileRefusal(String table, FileFormat format) {
    return new Refusal(
        table,
        UnsupportedOperationException.class,
        name -> {
          DataFile file = file(format.addExtension(name));
          append(createTable(name, 2), file);
          return ImmutableList.of(file.location(), spelling(format), FILTER_HINT);
        });
  }

  private Refusal formatDeleteRefusal(String table, FileFormat format) {
    return new Refusal(
        table,
        UnsupportedOperationException.class,
        name -> {
          Table created = createTable(name, 2);
          append(created, file(name + ".parquet"));
          DeleteFile deletes =
              deleteFile(created.spec(), null, format.addExtension(name + "-deletes"), 10, 1);
          created.newRowDelta().addDeletes(deletes).commit();
          return ImmutableList.of(deletes.location(), spelling(format), FILTER_HINT);
        });
  }

  private Refusal formatTableRefusal(String table, FileFormat format) {
    return new Refusal(
        table,
        UnsupportedOperationException.class,
        name -> {
          append(
              createTable(
                  name, ImmutableMap.of(TableProperties.DEFAULT_FILE_FORMAT, format.name())),
              file(name + ".parquet"));
          return ImmutableList.of(UNSUPPORTED + spelling(format) + " tables");
        });
  }

  @Test
  public void testRefusals() throws IOException {
    List<Refusal> refusals =
        ImmutableList.of(
            new Refusal(
                "format_v1",
                UnsupportedOperationException.class,
                name -> {
                  append(createTable(name, 1), file(name + ".parquet"));
                  return ImmutableList.of(UNSUPPORTED + "format version 1 tables");
                }),
            new Refusal(
                    "format_v4",
                    UnsupportedOperationException.class,
                    name -> {
                      append(createTable(name, 4), file(name + ".parquet"));
                      return ImmutableList.of("format version 4 is not supported");
                    })
                .withoutRunId(),
            new Refusal(
                "encryption_key_id",
                UnsupportedOperationException.class,
                name -> {
                  append(
                      createTable(
                          name,
                          ImmutableMap.of(
                              TableProperties.FORMAT_VERSION,
                              "3",
                              TableProperties.ENCRYPTION_TABLE_KEY,
                              "k")),
                      file(name + ".parquet"));
                  return ImmutableList.of(UNSUPPORTED + "encrypted tables");
                }),
            new Refusal(
                "encrypted_data_file",
                UnsupportedOperationException.class,
                name -> {
                  DataFile file = encrypted(file(name + ".parquet"));
                  append(createTable(name, 2), file);
                  return ImmutableList.of(file.location(), "encrypted", FILTER_HINT);
                }),
            new Refusal(
                "encrypted_delete_file",
                UnsupportedOperationException.class,
                name -> {
                  Table table = createTable(name, 2);
                  append(table, file(name + ".parquet"));
                  DeleteFile deletes =
                      warehouse.writeEqualityDeletes(
                          table,
                          name + "-deletes.parquet",
                          ID_SCHEMA,
                          null,
                          ImmutableList.of(
                              TestFixtures.createRecord(ID_SCHEMA, ImmutableMap.of("id", 1L))));
                  table
                      .newRowDelta()
                      .addDeletes(
                          FileMetadata.deleteFileBuilder(table.spec())
                              .copy(deletes)
                              // copy() leaves out the equality field ids
                              .ofEqualityDeletes(Ints.toArray(deletes.equalityFieldIds()))
                              .withEncryptionKeyMetadata(KEY_METADATA)
                              .build())
                      .commit();
                  return ImmutableList.of(deletes.location(), "encrypted", FILTER_HINT);
                }),
            new Refusal(
                "encrypted_dv",
                UnsupportedOperationException.class,
                name -> {
                  Table table = createTable(name, 3);
                  DataFile file = file(name + ".parquet");
                  append(table, file);
                  DeleteFile dv = warehouse.writeDeletionVector(table, file, 0L);
                  table
                      .newRowDelta()
                      .addDeletes(
                          FileMetadata.deleteFileBuilder(table.spec())
                              .copy(dv)
                              .withEncryptionKeyMetadata(KEY_METADATA)
                              .build())
                      .commit();
                  return ImmutableList.of(dv.location(), "encrypted", FILTER_HINT);
                }),
            formatTableRefusal("orc_table", FileFormat.ORC),
            formatFileRefusal("orc_data_file", FileFormat.ORC),
            formatDeleteRefusal("orc_delete_file", FileFormat.ORC),
            formatTableRefusal("avro_table", FileFormat.AVRO),
            formatFileRefusal("avro_data_file", FileFormat.AVRO),
            formatDeleteRefusal("avro_delete_file", FileFormat.AVRO),
            // V6: the same file appended twice, so the plan holds its path twice
            new Refusal(
                "duplicate_path",
                IllegalStateException.class,
                name -> {
                  DataFile file =
                      warehouse.writeRecords(
                          name + ".parquet", SCHEMA, TestFixtures.FILE1SNAPSHOT1);
                  Table table = createTable(name, 2);
                  append(table, file);
                  append(table, file);
                  return ImmutableList.of(file.location(), FILTER_HINT);
                }),
            // V6b: as V6, after an unrelated delete rewrote one of the two manifests
            new Refusal(
                "duplicate_path_moved",
                IllegalStateException.class,
                name -> {
                  DataFile file =
                      warehouse.writeRecords(
                          name + ".parquet", SCHEMA, TestFixtures.FILE1SNAPSHOT1);
                  DataFile other =
                      warehouse.writeRecords(
                          name + "-other.parquet", SCHEMA, TestFixtures.FILE2SNAPSHOT1);
                  Table table = createTable(name, 2);
                  append(table, file);
                  append(table, file, other);
                  table.newDelete().deleteFile(other).commit();
                  return ImmutableList.of(file.location(), FILTER_HINT);
                }),
            // Row 10: an equality delete on a nested field that was later dropped
            new Refusal(
                "dropped_nested_field",
                IllegalStateException.class,
                name -> {
                  Table table =
                      warehouse.createTable(
                          TableIdentifier.of("default", name), TestFixtures.NESTED_SCHEMA);
                  append(table, file(name + ".parquet"));
                  int source = table.schema().findField("metadata.source").fieldId();
                  DeleteFile deletes =
                      deleteFile(table.spec(), null, name + "-deletes.parquet", 10, source);
                  table.newRowDelta().addDeletes(deletes).commit();
                  table.updateSchema().deleteColumn("metadata").commit();
                  return ImmutableList.of(deletes.location(), "field id " + source, FILTER_HINT);
                }),
            // Core can apply equality deletes on a nested field to the wrong rows
            new Refusal(
                "nested_field",
                IllegalStateException.class,
                name -> {
                  Table table =
                      warehouse.createTable(
                          TableIdentifier.of("default", name), TestFixtures.NESTED_SCHEMA);
                  append(table, file(name + ".parquet"));
                  int source = table.schema().findField("metadata.source").fieldId();
                  DeleteFile deletes =
                      deleteFile(table.spec(), null, name + "-deletes.parquet", 10, source);
                  table.newRowDelta().addDeletes(deletes).commit();
                  return ImmutableList.of(
                      deletes.location(), "field id " + source, "nested field", FILTER_HINT);
                }),
            new Refusal(
                    "bad_filter",
                    IllegalArgumentException.class,
                    name -> {
                      append(createTable(name, 2), file(name + ".parquet"));
                      return ImmutableList.of("'id >'");
                    })
                .withFilter("id >"),
            // Until PR 4 brings the shuffle
            new Refusal(
                "moving_group",
                UnsupportedOperationException.class,
                name -> {
                  Table table = createTable(name, 2);
                  DataFile old = file(name + ".parquet");
                  append(table, old);
                  table.updateSpec().addField("data").commit();
                  return ImmutableList.of(
                      "spec-changing rewrites aren't supported yet", old.location());
                }));

    for (Refusal refusal : refusals) {
      List<String> names = refusal.setup.create(refusal.table);
      PlanRewriteFn fn =
          new PlanRewriteFn(catalogConfig(), refusal.filters, ImmutableList.of(), REWRITE_ALL);
      RuntimeException e =
          assertThrows(
              refusal.table, refusal.type, () -> fn.plan("default." + refusal.table, REWRITE_ALL));
      String message = String.valueOf(e.getMessage());
      assertThat(refusal.table, message, containsString("default." + refusal.table));
      assertEquals(message, refusal.namesRunId, RUN_ID.matcher(message).find());
      for (String name : names) {
        assertThat(refusal.table, message, containsString(name));
      }
    }
  }

  @Test
  public void testSizes() {
    assertEquals(384 * MIB, PlanRewriteFn.minFileSizeBytes(ImmutableMap.of(), ImmutableMap.of()));
    Map<String, String> tableTarget =
        ImmutableMap.of(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(100 * MIB));
    assertEquals(75 * MIB, PlanRewriteFn.minFileSizeBytes(ImmutableMap.of(), tableTarget));
    assertEquals(
        30 * MIB,
        PlanRewriteFn.minFileSizeBytes(
            ImmutableMap.of(
                SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES, Long.toString(40 * MIB)),
            tableTarget));
    assertEquals(
        10 * MIB,
        PlanRewriteFn.minFileSizeBytes(
            ImmutableMap.of(
                SizeBasedFileRewritePlanner.MIN_FILE_SIZE_BYTES, Long.toString(10 * MIB)),
            tableTarget));

    // M30. The three leaf columns get stats by default, and the struct holding one of them doesn't
    // count. A 64 GiB heap adds a quarter.
    Table table =
        warehouse.createTable(
            TableIdentifier.of("default", "estimate"), TestFixtures.NESTED_SCHEMA);
    long gib = 1024 * MIB;
    assertEquals(
        10 * (1300 + 3 * 500) + 20 * 1600, PlanRewriteFn.commitHeapEstimate(table, 10, 20));
    assertEquals(100, PlanRewriteFn.forHeap(100, gib));
    assertEquals(125, PlanRewriteFn.forHeap(100, 64 * gib));
    table.updateProperties().set(TableProperties.DEFAULT_WRITE_METRICS_MODE, "none").commit();
    assertEquals(10 * 1300 + 20 * 1600, PlanRewriteFn.commitHeapEstimate(table, 10, 20));

    // The JVM gets 70% of min_ram, or all but 32 GiB from about 107 GiB, and reports 8/9 of that.
    // Above 45 GiB of min_ram it loses compressed pointers, which adds a quarter to the estimate.
    assertEquals("1 GiB", PlanRewriteFn.minRam(MIB));
    assertEquals("17 GiB", PlanRewriteFn.minRam(10 * gib));
    assertEquals("45 GiB", PlanRewriteFn.minRam(28 * gib));
    assertEquals("59 GiB", PlanRewriteFn.minRam(29 * gib));
    assertEquals("81 GiB", PlanRewriteFn.minRam(40 * gib));
    assertEquals("173 GiB", PlanRewriteFn.minRam(100 * gib));
  }

  @Test
  public void testChunkCuts() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("data").build();
    Table table = warehouse.createTable(TableIdentifier.of("default", "cuts"), SCHEMA, spec);
    // Core's default maxOutputFileSize: 512 MiB plus half the gap to 180% of it
    long threshold = 751619276L;
    AppendFiles append = table.newFastAppend();
    for (int i = 0; i < 13; i++) {
      append.appendFile(file(spec, "data=a", "a" + i + ".parquet", 100 * MIB));
    }
    append.appendFile(file(spec, "data=b", "b0.parquet", 700 * MIB));
    append.appendFile(file(spec, "data=b", "b1.parquet", 100 * MIB));
    for (int i = 0; i < 3; i++) {
      append.appendFile(file(spec, "data=c", "c" + i + ".parquet", 100 * MIB));
    }
    for (int i = 0; i < 3; i++) {
      append.appendFile(file(spec, "data=d", "d" + i + ".parquet", 200 * MIB));
    }
    append.appendFile(file(spec, "data=e", "e0.parquet", 600 * MIB));
    append.appendFile(file(spec, "data=e", "e1.parquet", 600 * MIB));
    append.appendFile(file(spec, "data=e", "e2.parquet", 10 * MIB));
    append.appendFile(file(spec, "data=e", "e3.parquet", 10 * MIB));
    append.appendFile(file(spec, "data=f", "f0.parquet", threshold));
    for (int i = 0; i < 12; i++) {
      append.appendFile(file(spec, "data=g", "g" + i + ".parquet", 95 * MIB));
    }
    append.appendFile(file(spec, "data=h", "h0.parquet", 300 * MIB));
    append.appendFile(file(spec, "data=h", "h1.parquet", 500 * MIB));
    append.appendFile(file(spec, "data=h", "h2.parquet", 500 * MIB));
    append.commit();
    // 2 GiB of equality deletes on half of the d files
    table.newRowDelta().addDeletes(deleteFile(spec, "data=d", "d.parquet", 2048 * MIB, 1)).commit();
    append = table.newFastAppend();
    for (int i = 3; i < 6; i++) {
      append.appendFile(file(spec, "data=d", "d" + i + ".parquet", 200 * MIB));
    }
    append.commit();

    Map<String, List<Long>> chunkSizes = new HashMap<>();
    // The cuts aimed at 433 and 867 MiB move to the nearest file boundaries
    chunkSizes.put("a", ImmutableList.of(400 * MIB, 500 * MIB, 400 * MIB));
    // The walk drops the one cut, after the 700 MiB file, since only 100 MiB follows it
    chunkSizes.put("b", ImmutableList.of(800 * MIB));
    // One expected output file
    chunkSizes.put("c", ImmutableList.of(300 * MIB));
    // Chunks count data, not the deletes attached to half of the files
    chunkSizes.put("d", ImmutableList.of(400 * MIB, 400 * MIB, 400 * MIB));
    // Both cuts move to the boundary after the first file, so the second would leave an empty chunk
    chunkSizes.put("e", ImmutableList.of(600 * MIB, 620 * MIB));
    // A file at maxOutputFileSize stays whole
    chunkSizes.put("f", ImmutableList.of(threshold));
    // Core expects three output files, but 1140 MiB holds only two 384 MiB floors
    chunkSizes.put("g", ImmutableList.of(570 * MIB, 570 * MIB));
    // The first cut moves to the boundary after 300 MiB, and the walk drops it: the chunk before it
    // would hold less than the floor
    chunkSizes.put("h", ImmutableList.of(800 * MIB, 500 * MIB));
    PlanRewriteFn.Planned planned = plan("cuts", REWRITE_ALL);
    assertChunks(table, planned, chunkSizes, 44);
    logs.verifyWarn(RewriteOptions.CACHE_DELETE_FILES);
    for (PlannedChunk chunk : planned.chunks) {
      assertEquals(threshold, chunk.getMaxOutputFileSize());
      for (FileScanTask task : chunk.getTasks()) {
        assertTrue(task instanceof BaseFileScanTask);
      }
    }

    // With no floor, b and h keep their cuts, g gets three chunks, and e still gets no empty chunk
    chunkSizes.put("b", ImmutableList.of(700 * MIB, 100 * MIB));
    chunkSizes.put("g", ImmutableList.of(380 * MIB, 380 * MIB, 380 * MIB));
    chunkSizes.put("h", ImmutableList.of(300 * MIB, 500 * MIB, 500 * MIB));
    assertChunks(
        table,
        plan(
            "cuts",
            ImmutableMap.of(
                SizeBasedFileRewritePlanner.REWRITE_ALL,
                "true",
                SizeBasedFileRewritePlanner.MIN_FILE_SIZE_BYTES,
                "0")),
        chunkSizes,
        44);

    // Dropping the partition field leaves the output spec unpartitioned. No group can move rows to
    // another partition then, so planning doesn't refuse the old files.
    table.updateSpec().removeField("data").commit();
    assertFalse(plan("cuts", REWRITE_ALL).chunks.isEmpty());

    // With the old spec as the output spec, the planner puts all of its files in one group. Every
    // file is in the output spec, but the group spans all eight partitions, so planning refuses it.
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                plan(
                    "cuts",
                    ImmutableMap.of(
                        SizeBasedFileRewritePlanner.REWRITE_ALL,
                        "true",
                        RewriteDataFiles.OUTPUT_SPEC_ID,
                        "0")));
    assertThat(String.valueOf(e.getMessage()), containsString("a0.parquet"));
  }

  /**
   * Checks the data bytes of each group's chunks, keyed by the group's partition. It also checks
   * that each planned file sits whole in exactly one chunk, and planning's count.
   */
  private static void assertChunks(
      Table table, PlanRewriteFn.Planned planned, Map<String, List<Long>> sizes, int files) {
    Map<String, List<Long>> actual = new HashMap<>();
    Map<Integer, Integer> nextChunkIndex = new HashMap<>();
    Set<String> paths = new HashSet<>();
    for (PlannedChunk chunk : planned.chunks) {
      int index = nextChunkIndex.merge(chunk.getGroupIndex(), 1, Integer::sum) - 1;
      assertEquals(index, chunk.getChunkIndex());
      String partition = chunk.getTasks().get(0).file().partition().get(0, String.class);
      long size = 0;
      for (FileScanTask task : chunk.getTasks()) {
        assertTrue(paths.add(task.file().location()));
        size += task.length();
      }
      actual.computeIfAbsent(partition, unused -> new ArrayList<>()).add(size);
    }
    assertEquals(sizes, actual);
    assertEquals(files, paths.size());

    RewriteResult count = planned.count;
    assertEquals(count.getTable(), checkStateNotNull(planned.spec).getTableIdentifierString());
    assertEquals(-1, count.getGroupIndex());
    assertEquals(planned.chunks.size(), count.getChunkCount());
    assertEquals(files, count.getPlannedFileCount());
    assertEquals(table.currentSnapshot().snapshotId(), (long) count.getStartingSnapshotId());
  }

  @Test
  public void testChunksSplitFilesOverMaxOutputFileSize() throws IOException {
    List<org.apache.iceberg.data.Record> records = new ArrayList<>();
    for (long id = 0; id < 200; id++) {
      records.add(
          TestFixtures.createRecord(SCHEMA, ImmutableMap.of("id", id, "data", "row " + id)));
    }
    DataFile withOffsets = warehouse.writeRowGroups("offsets.parquet", SCHEMA, records, true);
    DataFile withoutOffsets =
        warehouse.writeRowGroups("no-offsets.parquet", SCHEMA, records, false);
    Table table = warehouse.createTable(TableIdentifier.of("default", "splits"), SCHEMA);
    append(table, withOffsets, withoutOffsets);
    long target = Math.min(withOffsets.fileSizeInBytes(), withoutOffsets.fileSizeInBytes()) / 4;

    PlanRewriteFn.Planned planned =
        plan(
            "splits",
            ImmutableMap.of(
                SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES, Long.toString(target)));

    Map<String, List<FileScanTask>> ranges = new HashMap<>();
    for (PlannedChunk chunk : planned.chunks) {
      Set<String> paths = new HashSet<>();
      for (FileScanTask task : chunk.getTasks()) {
        // One range per file per chunk
        assertTrue(paths.add(task.file().location()));
        ranges.computeIfAbsent(task.file().location(), unused -> new ArrayList<>()).add(task);
      }
    }
    long inputSplitSize = planned.chunks.get(0).getInputSplitSize();
    for (DataFile file : ImmutableList.of(withOffsets, withoutOffsets)) {
      List<FileScanTask> fileRanges = ranges.get(file.location());
      assertTrue(file.location(), fileRanges.size() > 1);
      // The ranges cover the file once, in order, from its first row group
      long start = file.splitOffsets() == null ? 0 : file.splitOffsets().get(0);
      for (FileScanTask range : fileRanges) {
        assertEquals(start, range.start());
        if (file.splitOffsets() == null) {
          assertEquals(0, range.start() % inputSplitSize);
        } else {
          assertTrue(file.splitOffsets().contains(range.start()));
        }
        start += range.length();
      }
      assertEquals(file.fileSizeInBytes(), start);
    }
    assertEquals(planned.chunks.size(), planned.count.getChunkCount());
    assertEquals(2, planned.count.getPlannedFileCount());

    // At the defaults, a lone 1 GiB file without split offsets splits at inputSplitSize, which is
    // 512 MiB plus core's 5 KiB, into two chunks
    Table huge = warehouse.createTable(TableIdentifier.of("default", "huge"), SCHEMA);
    append(huge, file(PartitionSpec.unpartitioned(), null, "huge.parquet", 1024 * MIB));
    List<PlannedChunk> hugeChunks = plan("huge", ImmutableMap.of()).chunks;
    assertEquals(2, hugeChunks.size());
    assertEquals(512 * MIB + 5 * 1024, hugeChunks.get(0).getTasks().get(0).length());
    assertEquals(512 * MIB - 5 * 1024, hugeChunks.get(1).getTasks().get(0).length());
  }

  @Test
  public void testSpecKeepsSecretPlaceholders() {
    append(createTable("secrets", 2), file("secrets.parquet"));
    String placeholder = "${type:UpperCaseTestSecret;secret:plan-token}";
    IcebergCatalogConfig catalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("name")
            .setCatalogProperties(
                ImmutableMap.of(
                    "type",
                    CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                    "warehouse",
                    warehouse.location,
                    "custom.token",
                    placeholder))
            .build();

    PlanRewriteFn.Planned planned =
        new PlanRewriteFn(catalogConfig, ImmutableList.of(), ImmutableList.of(), REWRITE_ALL)
            .plan("default.secrets", REWRITE_ALL);

    // The spec is output to a PCollection, so its FileIO JSON has the placeholder, not the
    // secret. Its FileIO gets the resolved value.
    SerializableTableSpec spec = checkStateNotNull(planned.spec);
    String fileIoJson = spec.getFileIoJson();
    assertEquals(placeholder, FileIOParser.fromJson(fileIoJson).properties().get("custom.token"));
    assertFalse(fileIoJson, fileIoJson.contains("PLAN-TOKEN"));
    assertEquals("PLAN-TOKEN", spec.getFileIO().properties().get("custom.token"));
  }
}
