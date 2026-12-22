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
package org.apache.beam.sdk.io.iceberg;

import static org.apache.beam.sdk.io.iceberg.TestFixtures.FILE1SNAPSHOT1;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.FILE1SNAPSHOT2;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.SCHEMA;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.asRows;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.iceberg.IcebergWriteSchemaTransformProvider.Configuration;
import org.apache.beam.sdk.io.iceberg.OverwriteFilesToTables.CommitFn;
import org.apache.beam.sdk.io.iceberg.OverwriteFilesToTables.CommitInput;
import org.apache.beam.sdk.io.iceberg.OverwriteFilesToTables.Mode;
import org.apache.beam.sdk.io.iceberg.OverwriteFilesToTables.Plan;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class IcebergIOOverwriteTest {
  private static final Schema ROW_SCHEMA = IcebergUtils.icebergSchemaToBeamSchema(SCHEMA);
  private static final TableIdentifier ID = TableIdentifier.of("default", "target");

  @ClassRule public static final TemporaryFolder TEMP = new TemporaryFolder();
  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMP, "default");
  @Rule public TestPipeline pipeline = TestPipeline.create();

  private IcebergCatalogConfig catalog() {
    return IcebergCatalogConfig.builder()
        .setCatalogProperties(ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location))
        .build();
  }

  private Managed.ManagedTransform managedWrite(
      String table, String mode, Map<String, Object> options) {
    return Managed.write(Managed.ICEBERG)
        .withConfig(
            ImmutableMap.<String, Object>builder()
                .put("table", table)
                .put("catalog_properties", catalog().getCatalogProperties())
                .put("mode", mode)
                .putAll(options)
                .build());
  }

  private Table populatedTable(TableIdentifier id) throws IOException {
    Table table = warehouse.createTable(id, SCHEMA);
    table
        .newAppend()
        .appendFile(warehouse.writeRecords(id.name() + ".parquet", SCHEMA, FILE1SNAPSHOT1))
        .commit();
    return table;
  }

  private static List<Record> read(Table table) throws IOException {
    table.refresh();
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      return ImmutableList.copyOf(rows);
    }
  }

  @Test
  public void replacesAllWindowsInOneSnapshot() throws IOException {
    TableIdentifier id = TableIdentifier.of("default", "table.with.dots");
    Table table = populatedTable(id);
    long parent = table.currentSnapshot().snapshotId();
    List<Row> rows = asRows(FILE1SNAPSHOT2);
    PCollection<KV<String, SnapshotInfo>> snapshots =
        pipeline
            .apply(
                Create.timestamped(
                        TimestampedValue.of(rows.get(0), new Instant(0)),
                        TimestampedValue.of(rows.get(1), new Instant(1)),
                        TimestampedValue.of(rows.get(2), new Instant(1500)))
                    .withCoder(RowCoder.of(ROW_SCHEMA)))
            .apply(
                Window.<Row>into(FixedWindows.of(Duration.standardSeconds(1)))
                    .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply(IcebergIO.writeRows(catalog()).to(id).overwrite())
            .getSnapshots();
    PAssert.thatSingleton(snapshots)
        .satisfies(
            kv -> {
              assertEquals("overwrite", kv.getValue().getOperation());
              assertEquals(Long.valueOf(parent), kv.getValue().getParentId());
              return null;
            });
    pipeline.run().waitUntilFinish();
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT2.toArray()));
    assertEquals(2, Iterables.size(table.snapshots()));
    try (CloseableIterable<Record> original =
        IcebergGenerics.read(table).useSnapshot(parent).build()) {
      assertThat(original, containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
    }
  }

  @Test
  public void writesOneCopyPerWindowInOneCommit() throws IOException {
    Table table = populatedTable(ID);
    Row row = asRows(FILE1SNAPSHOT2).get(0);
    pipeline
        .apply(
            Create.timestamped(TimestampedValue.of(row, new Instant(1500)))
                .withCoder(RowCoder.of(ROW_SCHEMA)))
        .apply(
            Window.into(
                SlidingWindows.of(Duration.standardSeconds(2)).every(Duration.standardSeconds(1))))
        .apply(IcebergIO.writeRows(catalog()).to(ID).overwrite());
    pipeline.run().waitUntilFinish();
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT2.get(0), FILE1SNAPSHOT2.get(0)));
    assertEquals(2, Iterables.size(table.snapshots()));
  }

  @Test
  public void managedHashWriteOnlyReplacesTouchedPartitions() throws IOException {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
    Table table = warehouse.createTable(ID, SCHEMA, spec);
    table
        .newAppend()
        .appendFile(partitionFile(spec, FILE1SNAPSHOT1.get(0)))
        .appendFile(partitionFile(spec, FILE1SNAPSHOT1.get(1)))
        .commit();
    Row replacement = Row.withSchema(ROW_SCHEMA).addValues(0L, "new").build();
    PCollection<Row> snapshots =
        pipeline
            .apply(Create.of(replacement, asRows(FILE1SNAPSHOT2).get(0)).withRowSchema(ROW_SCHEMA))
            .apply(
                managedWrite(
                    ID.toString(),
                    "overwrite-partitions",
                    ImmutableMap.of("distribution_mode", "hash", "autosharding", true)))
            .get("snapshots");
    PAssert.thatSingleton(snapshots)
        .satisfies(
            row -> {
              assertEquals(ID.toString(), row.getString("table"));
              assertEquals("overwrite", row.getString("operation"));
              return null;
            });
    pipeline.run().waitUntilFinish();
    assertThat(
        read(table),
        containsInAnyOrder(
            IcebergUtils.beamRowToIcebergRecord(SCHEMA, replacement),
            FILE1SNAPSHOT1.get(1),
            FILE1SNAPSHOT2.get(0)));
    assertEquals(2, Iterables.size(table.snapshots()));
  }

  private DataFile partitionFile(PartitionSpec spec, Record record) throws IOException {
    PartitionKey key = new PartitionKey(spec, SCHEMA);
    key.partition(record);
    return warehouse.writeRecords(
        key.get(0, Long.class) + ".parquet", SCHEMA, spec, key, ImmutableList.of(record));
  }

  @Test
  public void emptyFullOverwriteClearsOnlyTheNamedTable() throws IOException {
    Table target = populatedTable(ID);
    Table untouched = populatedTable(TableIdentifier.of("default", "other"));
    PCollection<Row> empty = pipeline.apply(Create.empty(ROW_SCHEMA));
    PCollection<Row> snapshots =
        empty
            .apply("Clear table", managedWrite(ID.toString(), "overwrite", ImmutableMap.of()))
            .get("snapshots");
    PAssert.thatSingleton(snapshots)
        .satisfies(
            row -> {
              assertEquals(ID.toString(), row.getString("table"));
              return null;
            });
    PAssert.that(
            empty
                .apply(
                    "Empty template",
                    managedWrite("default.{data}", "overwrite", ImmutableMap.of()))
                .get("snapshots"))
        .empty();
    PAssert.that(
            empty
                .apply(
                    "No partitions",
                    IcebergIO.writeRows(catalog())
                        .to(TableIdentifier.of("default", "other"))
                        .overwritePartitions())
                .getSnapshots())
        .empty();
    pipeline.run().waitUntilFinish();
    assertTrue(read(target).isEmpty());
    assertEquals(2, Iterables.size(target.snapshots()));
    assertThat(read(untouched), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
    assertEquals(1, Iterables.size(untouched.snapshots()));
  }

  @Test
  public void emptyOverwriteCreatesMissingTableWithProjectedSchema() {
    pipeline
        .apply(Create.empty(ROW_SCHEMA))
        .apply(
            managedWrite(
                ID.toString(),
                "overwrite",
                ImmutableMap.of(
                    "drop", ImmutableList.of("data"), "partition_fields", ImmutableList.of("id"))));
    pipeline.run().waitUntilFinish();
    Table table = warehouse.loadTable(ID);
    assertEquals(1, table.schema().columns().size());
    assertEquals("id", table.schema().columns().get(0).name());
    assertTrue(table.spec().isPartitioned());
  }

  @Test
  public void replacesOnlyResolvedDestinations() throws IOException {
    Table first = populatedTable(TableIdentifier.of("default", "t3"));
    Table second = populatedTable(TableIdentifier.of("default", "t4"));
    Table other = populatedTable(TableIdentifier.of("default", "t6"));
    pipeline
        .apply(Create.of(asRows(FILE1SNAPSHOT2)).withRowSchema(ROW_SCHEMA))
        .apply(
            managedWrite(
                "default.t{id}", "overwrite", ImmutableMap.of("distribution_mode", "hash")));
    pipeline.run().waitUntilFinish();
    assertThat(read(first), containsInAnyOrder(FILE1SNAPSHOT2.get(0)));
    assertThat(read(second), containsInAnyOrder(FILE1SNAPSHOT2.get(1)));
    assertThat(
        read(warehouse.loadTable(TableIdentifier.of("default", "t5"))),
        containsInAnyOrder(FILE1SNAPSHOT2.get(2)));
    assertThat(read(other), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void retryReturnsOriginalSnapshotWithoutDeletingANewerAppend() throws IOException {
    Table table = populatedTable(ID);
    Plan plan = Plan.of(ID.toString(), table);
    CommitFn fn = new CommitFn(catalog(), Mode.TABLE, true);
    Snapshot overwrite = fn.commit(table, ImmutableList.of(CommitInput.plan(plan)));
    table
        .newAppend()
        .appendFile(warehouse.writeRecords("later.parquet", SCHEMA, FILE1SNAPSHOT2))
        .commit();
    Snapshot retry = fn.commit(table, ImmutableList.of(CommitInput.plan(plan)));
    assertEquals(overwrite.snapshotId(), retry.snapshotId());
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT2.toArray()));
    assertEquals(3, Iterables.size(table.snapshots()));
  }

  @Test
  public void retryDoesNotUndoRollback() throws IOException {
    Table table = populatedTable(ID);
    long original = table.currentSnapshot().snapshotId();
    CommitFn fn = new CommitFn(catalog(), Mode.TABLE, true);
    List<CommitInput> inputs = ImmutableList.of(CommitInput.plan(Plan.of(ID.toString(), table)));
    fn.commit(table, inputs);
    table.manageSnapshots().rollbackTo(original).commit();
    assertThrows(ValidationException.class, () -> fn.commit(table, inputs));
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
    assertEquals(original, table.currentSnapshot().snapshotId());
  }

  @Test
  public void consumesFileGroupOnceEvenWhenPlanComesLast() throws IOException {
    Table table = populatedTable(ID);
    DataFile data = warehouse.writeRecords("new.parquet", SCHEMA, FILE1SNAPSHOT2);
    List<CommitInput> inputs = commitInputs(table, data);
    CommitFn fn = new CommitFn(catalog(), Mode.TABLE, true);
    Iterator<CommitInput> once = inputs.iterator();
    fn.commit(table, () -> once);
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT2.toArray()));
  }

  @Test
  public void concurrentFirstAppendBlocksOverwriteEvenOnRetry() throws IOException {
    Table table = warehouse.createTable(ID, SCHEMA);
    Plan plan = Plan.of(ID.toString(), table);
    Table otherWriter = warehouse.loadTable(ID);
    otherWriter
        .newAppend()
        .appendFile(warehouse.writeRecords("first.parquet", SCHEMA, FILE1SNAPSHOT1))
        .commit();
    CommitFn fn = new CommitFn(catalog(), Mode.TABLE, true);
    for (int attempt = 0; attempt < 2; attempt++) {
      ValidationException failure =
          assertThrows(
              ValidationException.class,
              () -> fn.commit(table, ImmutableList.of(CommitInput.plan(plan))));
      assertThat(failure.getMessage(), containsString("current snapshot changed"));
    }
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void partitionOverwriteDoesNotCreateAnUnpartitionedTable() {
    pipeline
        .apply(Create.of(asRows(FILE1SNAPSHOT1)).withRowSchema(ROW_SCHEMA))
        .apply(IcebergIO.writeRows(catalog()).to(ID).overwritePartitions());

    Pipeline.PipelineExecutionException failure =
        assertThrows(
            Pipeline.PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertThat(failure.getMessage(), containsString("without partition fields"));
    assertFalse(warehouse.catalog.tableExists(ID));
  }

  @Test
  public void partitionOverwriteChecksExistingSpecBeforeWritingFiles() throws IOException {
    Table table = populatedTable(ID);
    pipeline
        .apply(Create.of(asRows(FILE1SNAPSHOT2)).withRowSchema(ROW_SCHEMA))
        .apply(
            IcebergIO.writeRows(catalog())
                .to(ID)
                .withDistributionMode(DistributionMode.HASH)
                .withSideInputTableCache()
                .withPartitionFields(ImmutableList.of("id"))
                .overwritePartitions());

    Pipeline.PipelineExecutionException failure =
        assertThrows(
            Pipeline.PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertThat(failure.getMessage(), containsString("unpartitioned table"));
    Path dataDir = new Path(table.location(), "data");
    assertFalse(dataDir.getFileSystem(warehouse.hadoopConf).exists(dataDir));
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void partitionOverwriteRefreshesSpecCachedBeforeTheWrite() throws IOException {
    Table table =
        warehouse.createTable(ID, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("id").build());
    Table cached = TableCache.get(catalog(), ID);
    table.updateSpec().removeField("id").commit();
    assertTrue(cached.spec().isPartitioned());

    pipeline
        .apply(Create.of(asRows(FILE1SNAPSHOT1)).withRowSchema(ROW_SCHEMA))
        .apply(IcebergIO.writeRows(catalog()).to(ID).overwritePartitions());
    Pipeline.PipelineExecutionException failure =
        assertThrows(
            Pipeline.PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertThat(failure.getMessage(), containsString("unpartitioned table"));
    Path dataDir = new Path(table.location(), "data");
    assertFalse(dataDir.getFileSystem(warehouse.hadoopConf).exists(dataDir));
  }

  @Test
  public void partitionOverwriteCreatesTableWithPartitionFields() throws IOException {
    pipeline
        .apply(Create.of(asRows(FILE1SNAPSHOT1)).withRowSchema(ROW_SCHEMA))
        .apply(
            IcebergIO.writeRows(catalog())
                .to(ID)
                .withPartitionFields(ImmutableList.of("id"))
                .overwritePartitions());
    pipeline.run().waitUntilFinish();

    Table table = warehouse.loadTable(ID);
    assertTrue(table.spec().isPartitioned());
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void partitionOverwriteRejectsUnpartitionedTable() throws IOException {
    Table table = populatedTable(ID);
    CommitFn fn = new CommitFn(catalog(), Mode.PARTITIONS, false);
    List<CommitInput> inputs =
        commitInputs(table, warehouse.writeRecords("new.parquet", SCHEMA, FILE1SNAPSHOT2));
    ValidationException failure =
        assertThrows(ValidationException.class, () -> fn.commit(table, inputs));
    assertThat(failure.getMessage(), containsString("unpartitioned table"));
    assertThat(read(table), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void checksForLegacyFilesInTheRefreshedSnapshot() throws IOException {
    Table stale = warehouse.createTable(ID, SCHEMA);
    DataFile legacy = warehouse.writeRecords("legacy.parquet", SCHEMA, FILE1SNAPSHOT1);
    stale.updateSpec().addField("id").commit();
    stale.refresh();
    Table current = warehouse.loadTable(ID);
    current.newAppend().appendFile(legacy).commit();
    assertNull(stale.currentSnapshot());
    List<CommitInput> inputs =
        commitInputs(current, partitionFile(current.spec(), FILE1SNAPSHOT2.get(0)));
    CommitFn fn = new CommitFn(catalog(), Mode.PARTITIONS, false);
    ValidationException failure =
        assertThrows(ValidationException.class, () -> fn.commit(stale, inputs));
    assertThat(failure.getMessage(), containsString("older data files"));
    assertThat(read(current), containsInAnyOrder(FILE1SNAPSHOT1.toArray()));
  }

  private static List<CommitInput> commitInputs(Table table, DataFile data) {
    FileWriteResult file =
        FileWriteResult.builder()
            .setTableIdentifier(ID)
            .setSerializableDataFile(SerializableDataFile.from(data, table.spec()))
            .build();
    return ImmutableList.of(
        CommitInput.file(file), CommitInput.plan(Plan.of(ID.toString(), table)));
  }

  @Test
  public void rejectsStaleIncomingPartitionSpec() throws IOException {
    PartitionSpec original = PartitionSpec.builderFor(SCHEMA).identity("id").build();
    Table table = warehouse.createTable(ID, SCHEMA, original);
    DataFile data = partitionFile(original, FILE1SNAPSHOT1.get(0));
    List<CommitInput> inputs = commitInputs(table, data);
    warehouse.loadTable(ID).updateSpec().addField("data").commit();
    CommitFn fn = new CommitFn(catalog(), Mode.PARTITIONS, false);
    ValidationException staleHandle =
        assertThrows(ValidationException.class, () -> fn.commit(table, inputs));
    assertThat(staleHandle.getMessage(), containsString("partition spec changed"));
    table.refresh();
    ValidationException failure =
        assertThrows(ValidationException.class, () -> fn.commit(table, inputs));
    assertThat(failure.getMessage(), containsString("must use the current partition spec"));
    assertTrue(read(table).isEmpty());
  }

  @Test
  public void rejectsStreamingAndIncompatibleOptions() {
    PCollection<Row> unbounded =
        Pipeline.create().apply(TestStream.create(ROW_SCHEMA).advanceWatermarkToInfinity());
    IcebergIO.WriteRows write = IcebergIO.writeRows(catalog()).to(ID);
    assertThrows(IllegalArgumentException.class, () -> write.overwrite().expand(unbounded));
    assertThrows(
        IllegalArgumentException.class, () -> write.overwritePartitions().expand(unbounded));
    for (String mode : ImmutableList.of("overwrite", "overwrite-partitions")) {
      Configuration config =
          Configuration.builder()
              .setTable(ID.toString())
              .setMode(mode)
              .setUpsert(true)
              .setTriggeringFrequencySeconds(30)
              .setDirectWriteByteLimit(1)
              .build();
      IllegalArgumentException error =
          assertThrows(IllegalArgumentException.class, config::validateModeOptions);
      assertThat(
          error.getMessage(),
          containsString("upsert, direct_write_byte_limit, triggering_frequency_seconds"));
    }
  }
}
