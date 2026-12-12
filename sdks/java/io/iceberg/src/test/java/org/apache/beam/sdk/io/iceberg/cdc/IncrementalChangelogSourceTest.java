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
package org.apache.beam.sdk.io.iceberg.cdc;

import static org.apache.beam.sdk.io.iceberg.IcebergIOReadTest.icebergGenericRecord;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.Assert.assertEquals;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.primitives.Ints;
import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.io.iceberg.IcebergCatalogConfig;
import org.apache.beam.sdk.io.iceberg.IcebergIO;
import org.apache.beam.sdk.io.iceberg.IcebergIO.ReadRows.StartingStrategy;
import org.apache.beam.sdk.io.iceberg.IcebergScanConfig;
import org.apache.beam.sdk.io.iceberg.IcebergUtils;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reify;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollection.IsBounded;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.iceberg.BeamBaseIncrementalChangelogScan;
import org.apache.iceberg.ChangelogOperation;
import org.apache.iceberg.ChangelogScanTask;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Integration tests for {@link IncrementalChangelogSource}. */
@RunWith(JUnit4.class)
public class IncrementalChangelogSourceTest {
  private static final org.apache.iceberg.Schema CDC_SCHEMA =
      new org.apache.iceberg.Schema(
          ImmutableList.of(
              required(1, "id", Types.LongType.get()), optional(2, "data", Types.StringType.get())),
          ImmutableSet.of(1));

  private static final org.apache.iceberg.Schema EVENT_SCHEMA =
      new org.apache.iceberg.Schema(
          ImmutableList.of(
              required(1, "id", Types.LongType.get()),
              optional(2, "data", Types.StringType.get()),
              required(3, "event_time", Types.TimestampType.withoutZone())),
          ImmutableSet.of(1));

  /**
   * A key column of each type that Iceberg compares in its internal form, such as a date as days
   * since epoch.
   */
  private static final org.apache.iceberg.Schema INTERNAL_FORM_KEY_SCHEMA =
      new org.apache.iceberg.Schema(
          ImmutableList.of(
              required(1, "day", Types.DateType.get()),
              required(2, "time", Types.TimeType.get()),
              required(3, "ts", Types.TimestampType.withoutZone()),
              required(4, "tstz", Types.TimestampType.withZone()),
              required(5, "bytes", Types.FixedType.ofLength(2)),
              optional(6, "data", Types.StringType.get()),
              required(7, "ts_ns", Types.TimestampNanoType.withoutZone()),
              required(8, "tstz_ns", Types.TimestampNanoType.withZone())),
          ImmutableSet.of(1, 2, 3, 4, 5, 7, 8));

  /** Columns for a key of {@code name} alone or of {@code name} and {@code id}. */
  private static final org.apache.iceberg.Schema STRING_KEY_SCHEMA =
      new org.apache.iceberg.Schema(
          required(1, "name", Types.StringType.get()),
          required(2, "id", Types.LongType.get()),
          optional(3, "data", Types.StringType.get()));

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");
  @Rule public TestName testName = new TestName();
  @Rule public TestPipeline pipeline = TestPipeline.create();

  @Test
  public void boundedSnapshotRangeEmitsOnlyRequestedSnapshotsWithProjectedSchema()
      throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tableProperties());
    commitAppend(table, "s1.parquet", records(1L, "one"));
    commitAppend(table, "s2.parquet", records(2L, "two"));
    commitAppend(table, "s3.parquet", records(3L, "three"));
    commitAppend(table, "s4.parquet", records(4L, "four"));
    List<Snapshot> snapshots = Lists.newArrayList(table.snapshots());

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setKeepFields(ImmutableList.of("id"))
            .setFromSnapshotInclusive(snapshots.get(1).snapshotId())
            .setToSnapshot(snapshots.get(2).snapshotId())
            .build();
    Schema projectedSchema = Schema.builder().addInt64Field("id").build();

    PCollection<Row> rows = pipeline.apply(new IncrementalChangelogSource(scanConfig));

    assertThat(rows.isBounded(), equalTo(IsBounded.BOUNDED));
    assertEquals(projectedSchema, rows.getSchema());
    PAssert.that(rows)
        .containsInAnyOrder(
            Row.withSchema(projectedSchema).addValue(2L).build(),
            Row.withSchema(projectedSchema).addValue(3L).build());

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void readsInitialDefaultFromOldFile() throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tablePropertiesV3());
    commitAppend(table, "before-schema-evolution.parquet", records(1L, "one"));

    table
        .updateSchema()
        .addColumn(
            "category", Types.StringType.get(), "Record category", Literal.of("default_category"))
        .commit();
    table.refresh();

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();
    Schema outputSchema = IcebergUtils.icebergSchemaToBeamSchema(table.schema());

    PCollection<Row> rows = pipeline.apply(new IncrementalChangelogSource(scanConfig));

    assertEquals(outputSchema, rows.getSchema());
    PAssert.that(rows)
        .containsInAnyOrder(
            Row.withSchema(outputSchema).addValues(1L, "one", "default_category").build());

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void overwriteUsesInitialDefaultForOldFileAndExplicitValueForNewFile() throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tablePropertiesV3());
    DataFile oldFile =
        commitAppend(table, "before-schema-evolution.parquet", records(1L, "before"));

    table
        .updateSchema()
        .addColumn(
            "category", Types.StringType.get(), "Record category", Literal.of("default_category"))
        .commit();
    table.refresh();

    Record replacement =
        TestFixtures.createRecord(
            table.schema(),
            ImmutableMap.of(
                "id", 1L,
                "data", "after",
                "category", "explicit_category"));
    commitOverwrite(table, "after-schema-evolution.parquet", oldFile, replacement);

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setFromSnapshotInclusive(table.currentSnapshot().snapshotId())
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();

    PCollection<String> changes =
        pipeline
            .apply(new IncrementalChangelogSource(scanConfig))
            .apply("Format Defaulted Changes", ParDo.of(new FormatDefaultedChange()));

    PAssert.that(changes)
        .containsInAnyOrder(
            "UPDATE_BEFORE:1:before:default_category", "UPDATE_AFTER:1:after:explicit_category");

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void metadataColumnsAreAppendedToProjectedRecord() throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tablePropertiesV3());
    DataFile file1 =
        commitAppend(
            table,
            testName.getMethodName() + "file1.parquet",
            Arrays.asList(
                record(1L, "one"), record(2L, "two"), record(3L, "three"), record(4L, "four")));

    DataFile file2 =
        warehouse.writeRecords(
            testName.getMethodName() + "file2.parquet",
            table.schema(),
            PartitionSpec.unpartitioned(),
            null,
            ImmutableList.of(record(3L, "three_new"), record(4L, "four_new")));
    table.newOverwrite().deleteFile(file1).addFile(file2).commit();
    table.refresh();

    List<Snapshot> snapshots = Lists.newArrayList(table.snapshots());
    long snap1Id = snapshots.get(0).snapshotId();
    long snap1Seq = snapshots.get(0).sequenceNumber();
    long file1Seq = snapshots.get(0).sequenceNumber();
    long snap1FirstRowId = snapshots.get(0).firstRowId();

    long snap2Id = snapshots.get(1).snapshotId();
    long snap2Seq = snapshots.get(1).sequenceNumber();
    long file2Seq = snapshots.get(1).sequenceNumber();
    long snap2FirstRowId = snapshots.get(1).firstRowId();

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setKeepFields(ImmutableList.of("id"))
            .setFromSnapshotInclusive(snapshots.get(0).snapshotId())
            .setToSnapshot(snapshots.get(1).snapshotId())
            .setMetadataColumns(
                ImmutableList.of(
                    IcebergCdcMetadataColumns.CHANGE_TYPE,
                    IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_ID,
                    IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_SEQUENCE_NUMBER,
                    IcebergCdcMetadataColumns.ROW_ID,
                    IcebergCdcMetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER))
            .build();
    Schema outputSchema =
        Schema.builder()
            .addInt64Field("id")
            .addStringField(IcebergCdcMetadataColumns.CHANGE_TYPE)
            .addInt64Field(IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_ID)
            .addInt64Field(IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_SEQUENCE_NUMBER)
            .addNullableField(IcebergCdcMetadataColumns.ROW_ID, Schema.FieldType.INT64)
            .addNullableField(
                IcebergCdcMetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER, Schema.FieldType.INT64)
            .build();

    PCollection<Row> rows = pipeline.apply(new IncrementalChangelogSource(scanConfig));

    assertEquals(outputSchema, rows.getSchema());
    PAssert.that(rows)
        .containsInAnyOrder(
            // snapshot 1: insert data file 1
            row(
                1L,
                ChangelogOperation.INSERT,
                snap1Id,
                snap1Seq,
                snap1FirstRowId,
                file1Seq,
                outputSchema),
            row(
                2L,
                ChangelogOperation.INSERT,
                snap1Id,
                snap1Seq,
                snap1FirstRowId + 1,
                file1Seq,
                outputSchema),
            row(
                3L,
                ChangelogOperation.INSERT,
                snap1Id,
                snap1Seq,
                snap1FirstRowId + 2,
                file1Seq,
                outputSchema),
            row(
                4L,
                ChangelogOperation.INSERT,
                snap1Id,
                snap1Seq,
                snap1FirstRowId + 3,
                file1Seq,
                outputSchema),
            // snapshot 2: delete data file 1
            row(
                1L,
                ChangelogOperation.DELETE,
                snap2Id,
                snap2Seq,
                snap1FirstRowId,
                file1Seq,
                outputSchema),
            row(
                2L,
                ChangelogOperation.DELETE,
                snap2Id,
                snap2Seq,
                snap1FirstRowId + 1,
                file1Seq,
                outputSchema),
            row(
                3L,
                ChangelogOperation.UPDATE_BEFORE,
                snap2Id,
                snap2Seq,
                snap1FirstRowId + 2,
                file1Seq,
                outputSchema),
            row(
                4L,
                ChangelogOperation.UPDATE_BEFORE,
                snap2Id,
                snap2Seq,
                snap1FirstRowId + 3,
                file1Seq,
                outputSchema),
            // snapshot 2: insert data file 2
            row(
                3L,
                ChangelogOperation.UPDATE_AFTER,
                snap2Id,
                snap2Seq,
                snap2FirstRowId,
                file2Seq,
                outputSchema),
            row(
                4L,
                ChangelogOperation.UPDATE_AFTER,
                snap2Id,
                snap2Seq,
                snap2FirstRowId + 1,
                file2Seq,
                outputSchema));

    pipeline.run().waitUntilFinish();
  }

  private Row row(
      long id,
      ChangelogOperation operation,
      long snapshotId,
      long snapshotSequence,
      long rowId,
      long lastUpdatedSequence,
      Schema outputSchema) {
    return Row.withSchema(outputSchema)
        .addValues(id, operation.name(), snapshotId, snapshotSequence, rowId, lastUpdatedSequence)
        .build();
  }

  @Test
  public void streamingSnapshotRangeTerminatesWithoutDuplicates() throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tableProperties());
    commitAppend(table, "s1.parquet", records(1L, "one"));
    commitAppend(table, "s2.parquet", records(2L, "two"));
    commitAppend(table, "s3.parquet", records(3L, "three"));

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setStreaming(true)
            .setStartingStrategy(StartingStrategy.EARLIEST)
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();
    Schema rowSchema = IcebergUtils.icebergSchemaToBeamSchema(CDC_SCHEMA);

    PCollection<Row> rows = pipeline.apply(new IncrementalChangelogSource(scanConfig));

    assertThat(rows.isBounded(), equalTo(IsBounded.UNBOUNDED));
    PAssert.that(rows)
        .containsInAnyOrder(
            Row.withSchema(rowSchema).addValues(1L, "one").build(),
            Row.withSchema(rowSchema).addValues(2L, "two").build(),
            Row.withSchema(rowSchema).addValues(3L, "three").build());

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void overwriteUpdatePairsAreResolvedWithinSnapshotWindow() throws Exception {
    TableIdentifier tableId = tableId();
    Table table =
        warehouse.createTable(
            tableId,
            CDC_SCHEMA,
            null,
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2", TableProperties.SPLIT_SIZE, "1"));
    DataFile oldFile =
        commitAppend(
            table, "old.parquet", ImmutableList.of(record(1L, "before"), record(2L, "same")));
    DataFile newFile =
        warehouse.writeRecords(
            testName.getMethodName() + "-new.parquet",
            table.schema(),
            ImmutableList.of(record(1L, "after"), record(2L, "same")));
    table.newOverwrite().deleteFile(oldFile).addFile(newFile).commit();
    table.refresh();

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setFromSnapshotInclusive(table.currentSnapshot().snapshotId())
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();

    PCollection<String> changes =
        pipeline
            .apply(new IncrementalChangelogSource(scanConfig))
            .apply("Format Changes", ParDo.of(new FormatValueKindAndRow()));

    PAssert.that(changes).containsInAnyOrder("UPDATE_BEFORE:1:before", "UPDATE_AFTER:1:after");

    // The same update on a key Iceberg compares in its internal form. SPLIT_SIZE=1 resolves it
    // through the CoGroupByKey, the default resolves it locally.
    for (String splitSize :
        ImmutableList.of("1", String.valueOf(TableProperties.SPLIT_SIZE_DEFAULT))) {
      TableIdentifier keyedId =
          TableIdentifier.of("default", testName.getMethodName() + "_" + splitSize);
      Table keyed =
          warehouse.createTable(
              keyedId,
              INTERNAL_FORM_KEY_SCHEMA,
              null,
              ImmutableMap.of(
                  TableProperties.FORMAT_VERSION, "3", TableProperties.SPLIT_SIZE, splitSize));
      DataFile oldKeyed =
          commitAppend(
              keyed,
              splitSize + "-old.parquet",
              ImmutableList.of(
                  internalFormKeyRecord(1, "before"), internalFormKeyRecord(2, "same")));
      commitOverwrite(
          keyed,
          splitSize + "-new.parquet",
          oldKeyed,
          internalFormKeyRecord(1, "after"),
          internalFormKeyRecord(2, "same"));
      IcebergScanConfig keyedConfig =
          baseConfigBuilder(keyed, keyedId)
              .setKeepFields(ImmutableList.of("data"))
              .setFromSnapshotInclusive(keyed.currentSnapshot().snapshotId())
              .setToSnapshot(keyed.currentSnapshot().snapshotId())
              .build();
      PAssert.that(
              "split size " + splitSize,
              pipeline
                  .apply("Read " + splitSize, new IncrementalChangelogSource(keyedConfig))
                  .apply("Format " + splitSize, ParDo.of(new FormatValueKindAndValues())))
          .containsInAnyOrder("UPDATE_BEFORE:[before]", "UPDATE_AFTER:[after]");
    }

    pipeline.run().waitUntilFinish();
  }

  /**
   * An upsert, one row delta of an equality delete and the new row, on a string key alone and on a
   * string and a long. Iceberg decodes a string bound as a {@link java.nio.CharBuffer}.
   */
  @Test
  public void upsertOnStringKeyIsResolvedAsUpdate() throws Exception {
    // SPLIT_SIZE=1 resolves the update through the CoGroupByKey, the default resolves it locally.
    for (Set<Integer> key : ImmutableList.of(ImmutableSet.of(1), ImmutableSet.of(1, 2))) {
      for (String splitSize :
          ImmutableList.of("1", String.valueOf(TableProperties.SPLIT_SIZE_DEFAULT))) {
        String name = key.size() + "_key_" + splitSize;
        TableIdentifier tableId =
            TableIdentifier.of("default", testName.getMethodName() + "_" + name);
        Table table =
            warehouse.createTable(
                tableId,
                new org.apache.iceberg.Schema(STRING_KEY_SCHEMA.columns(), key),
                null,
                ImmutableMap.of(
                    TableProperties.FORMAT_VERSION, "2", TableProperties.SPLIT_SIZE, splitSize));
        commitAppend(
            table, name + "-old.parquet", ImmutableList.of(stringKeyRecord("a", 1L, "before")));
        commitUpsert(table, name + "-new.parquet", stringKeyRecord("a", 1L, "after"));
        IcebergScanConfig scanConfig =
            baseConfigBuilder(table, tableId)
                .setFromSnapshotInclusive(table.currentSnapshot().snapshotId())
                .setToSnapshot(table.currentSnapshot().snapshotId())
                .build();
        PAssert.that(
                name,
                pipeline
                    .apply("Read " + name, new IncrementalChangelogSource(scanConfig))
                    .apply("Format " + name, ParDo.of(new FormatValueKindAndValues())))
            .containsInAnyOrder("UPDATE_BEFORE:[a, 1, before]", "UPDATE_AFTER:[a, 1, after]");
      }
    }

    pipeline.run().waitUntilFinish();
  }

  /**
   * A copy-on-write update, one file replacing another, on a string key alone and on a string and a
   * long. The bounds come from the data files here, not from an equality delete.
   */
  @Test
  public void overwriteOnStringKeyIsResolvedAsUpdate() throws Exception {
    // SPLIT_SIZE=1 resolves the update through the CoGroupByKey, the default resolves it locally.
    for (Set<Integer> key : ImmutableList.of(ImmutableSet.of(1), ImmutableSet.of(1, 2))) {
      for (String splitSize :
          ImmutableList.of("1", String.valueOf(TableProperties.SPLIT_SIZE_DEFAULT))) {
        String name = key.size() + "_key_" + splitSize;
        TableIdentifier tableId =
            TableIdentifier.of("default", testName.getMethodName() + "_" + name);
        Table table =
            warehouse.createTable(
                tableId,
                new org.apache.iceberg.Schema(STRING_KEY_SCHEMA.columns(), key),
                null,
                ImmutableMap.of(
                    TableProperties.FORMAT_VERSION, "2", TableProperties.SPLIT_SIZE, splitSize));
        DataFile oldFile =
            commitAppend(
                table,
                name + "-old.parquet",
                ImmutableList.of(
                    stringKeyRecord("a", 1L, "before"), stringKeyRecord("b", 2L, "same")));
        commitOverwrite(
            table,
            name + "-new.parquet",
            oldFile,
            stringKeyRecord("a", 1L, "after"),
            stringKeyRecord("b", 2L, "same"));
        IcebergScanConfig scanConfig =
            baseConfigBuilder(table, tableId)
                .setFromSnapshotInclusive(table.currentSnapshot().snapshotId())
                .setToSnapshot(table.currentSnapshot().snapshotId())
                .build();
        PAssert.that(
                name,
                pipeline
                    .apply("Read " + name, new IncrementalChangelogSource(scanConfig))
                    .apply("Format " + name, ParDo.of(new FormatValueKindAndValues())))
            .containsInAnyOrder("UPDATE_BEFORE:[a, 1, before]", "UPDATE_AFTER:[a, 1, after]");
      }
    }

    pipeline.run().waitUntilFinish();
  }

  /**
   * An upsert on string keys longer than the 16 characters Iceberg keeps in a string bound by
   * default, so the stored upper bound is a bumped prefix, not a key.
   */
  @Test
  public void upsertOnStringKeyWithTruncatedBoundsIsResolvedAsUpdate() throws Exception {
    // SPLIT_SIZE=1 resolves the update through the CoGroupByKey, the default resolves it locally.
    for (String splitSize :
        ImmutableList.of("1", String.valueOf(TableProperties.SPLIT_SIZE_DEFAULT))) {
      TableIdentifier tableId =
          TableIdentifier.of("default", testName.getMethodName() + "_" + splitSize);
      Table table =
          warehouse.createTable(
              tableId,
              new org.apache.iceberg.Schema(STRING_KEY_SCHEMA.columns(), ImmutableSet.of(1)),
              null,
              ImmutableMap.of(
                  TableProperties.FORMAT_VERSION, "2", TableProperties.SPLIT_SIZE, splitSize));
      commitAppend(
          table,
          splitSize + "-old.parquet",
          ImmutableList.of(
              stringKeyRecord("customer-000000000001", 1L, "same"),
              stringKeyRecord("customer-000000000002", 2L, "before")));
      commitUpsert(
          table, splitSize + "-new.parquet", stringKeyRecord("customer-000000000002", 2L, "after"));
      Snapshot upsert = table.currentSnapshot();
      assertEquals(
          "customer-0000000..customer-0000001",
          nameBounds(Iterables.getOnlyElement(upsert.addedDataFiles(table.io()))));
      assertEquals(
          "customer-0000000..customer-0000001",
          nameBounds(Iterables.getOnlyElement(upsert.addedDeleteFiles(table.io()))));
      IcebergScanConfig scanConfig =
          baseConfigBuilder(table, tableId)
              .setFromSnapshotInclusive(upsert.snapshotId())
              .setToSnapshot(upsert.snapshotId())
              .build();
      PAssert.that(
              "split size " + splitSize,
              pipeline
                  .apply("Read " + splitSize, new IncrementalChangelogSource(scanConfig))
                  .apply("Format " + splitSize, ParDo.of(new FormatValueKindAndValues())))
          .containsInAnyOrder(
              "UPDATE_BEFORE:[customer-000000000002, 2, before]",
              "UPDATE_AFTER:[customer-000000000002, 2, after]");
    }

    pipeline.run().waitUntilFinish();
  }

  /** A merge-on-read delete is filtered on a partition column that 'keep' leaves out. */
  @Test
  public void mergeOnReadDeleteIsFilteredOnColumnLeftOutOfOutput() throws Exception {
    TableIdentifier tableId = tableId();
    PartitionSpec spec = PartitionSpec.builderFor(EVENT_SCHEMA).day("event_time").build();
    Table table = warehouse.createTable(tableId, EVENT_SCHEMA, spec, tableProperties());
    LocalDateTime time = LocalDateTime.parse("2026-01-01T10:00:00");
    DataFile file =
        warehouse.writeRecords(
            testName.getMethodName() + "-events.parquet",
            table.schema(),
            spec,
            DataFiles.data(spec, "event_time_day=2026-01-01"),
            ImmutableList.of(eventRecord(1L, "a", time), eventRecord(2L, "b", time.plusHours(4))));
    table.newFastAppend().appendFile(file).commit();
    commitPositionDelete(table, file, 1L);

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setKeepFields(ImmutableList.of("id", "data"))
            .setFilterString("event_time > TIMESTAMP '2026-01-01 12:00:00'")
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();

    PAssert.that(
            pipeline
                .apply(new IncrementalChangelogSource(scanConfig))
                .apply(ParDo.of(new FormatValueKindAndRow())))
        .containsInAnyOrder("INSERT:2:b", "DELETE:2:b");

    pipeline.run().waitUntilFinish();
  }

  /**
   * An equality delete on a nested field that 'keep' leaves out, while keeping a sibling field,
   * matches only its own rows.
   */
  @Test
  public void nestedEqualityDeleteIsFilteredOnColumnLeftOutOfOutput() throws Exception {
    TableIdentifier tableId = tableId();
    Table table =
        warehouse.createTable(tableId, TestFixtures.NESTED_SCHEMA, null, tableProperties());
    table.updateSchema().addColumn("metadata", "region", Types.StringType.get()).commit();
    DataFile file =
        commitAppend(
            table,
            "nested.parquet",
            ImmutableList.of(
                TestFixtures.createRecord(table.schema(), ImmutableMap.of("id", 1L, "data", "a")),
                icebergGenericRecord(
                    table.schema().asStruct(),
                    ImmutableMap.of(
                        "id", 2L, "data", "b", "metadata", ImmutableMap.of("source", "x")))));
    org.apache.iceberg.Schema sourceSchema = table.schema().select("metadata.source");
    EqualityDeleteWriter<Record> writer =
        new GenericFileWriterFactory.Builder(table)
            .equalityFieldIds(new int[] {4})
            .equalityDeleteRowSchema(sourceSchema)
            .build()
            .newEqualityDeleteWriter(
                EncryptedFiles.plainAsEncryptedOutput(
                    table.io().newOutputFile(file.location() + ".deletes.parquet")),
                table.spec(),
                null);
    try (writer) {
      writer.write(
          icebergGenericRecord(
              sourceSchema.asStruct(),
              ImmutableMap.of("metadata", ImmutableMap.of("source", "x"))));
    }
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    table.newDelete().deleteFile(file).commit();

    // only the file deletion, whose rows are filtered by the earlier equality delete
    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setKeepFields(ImmutableList.of("id", "data", "metadata.region"))
            .setFromSnapshotInclusive(table.currentSnapshot().snapshotId())
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();

    PAssert.that(
            pipeline
                .apply(new IncrementalChangelogSource(scanConfig))
                .apply(ParDo.of(new FormatValueKindAndRow())))
        .containsInAnyOrder("DELETE:1:a");

    pipeline.run().waitUntilFinish();
  }

  /**
   * An equality delete on a column that is dropped later still applies, both as an added delete and
   * as an existing one. Position deletes make the existing and added deletes read different extra
   * columns, and a new column takes the dropped column's name.
   */
  @Test
  public void equalityDeletesApplyAfterTheirColumnIsDropped() throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tableProperties());
    table.updateSchema().addColumn("x", Types.LongType.get()).commit();
    DataFile file =
        commitAppend(
            table,
            "data.parquet",
            ImmutableList.of(
                TestFixtures.createRecord(
                    table.schema(), ImmutableMap.of("id", 1L, "data", "a", "x", 10L)),
                TestFixtures.createRecord(
                    table.schema(), ImmutableMap.of("id", 2L, "data", "b", "x", 20L)),
                TestFixtures.createRecord(
                    table.schema(), ImmutableMap.of("id", 3L, "data", "c", "x", 30L))));
    commitPositionDelete(table, file, 0L);
    org.apache.iceberg.Schema xSchema = table.schema().select("x");
    EqualityDeleteWriter<Record> writer =
        new GenericFileWriterFactory.Builder(table)
            .equalityFieldIds(new int[] {3})
            .equalityDeleteRowSchema(xSchema)
            .build()
            .newEqualityDeleteWriter(
                EncryptedFiles.plainAsEncryptedOutput(
                    table.io().newOutputFile(file.location() + ".eq-deletes.parquet")),
                table.spec(),
                null);
    try (writer) {
      writer.write(TestFixtures.createRecord(xSchema, ImmutableMap.of("x", 20L)));
    }
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    long from = table.currentSnapshot().snapshotId();
    commitPositionDelete(table, file, 2L);
    table.updateSchema().deleteColumn("x").commit();
    table.updateSchema().addColumn("x", Types.StringType.get()).commit();

    // row 1 is deleted before the range. In it, row 2 is deleted by the equality delete, then
    // row 3 by position
    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setFromSnapshotInclusive(from)
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();

    PAssert.that(
            pipeline
                .apply(new IncrementalChangelogSource(scanConfig))
                .apply(ParDo.of(new FormatValueKindAndRow())))
        .containsInAnyOrder("DELETE:2:b", "DELETE:3:c");

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void watermarkColumnRestampsProjectedRows() throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, EVENT_SCHEMA, null, tableProperties());
    java.time.Instant firstEventInstant =
        java.time.Instant.ofEpochMilli(System.currentTimeMillis() - 1_000L);
    java.time.Instant secondEventInstant = firstEventInstant.plusMillis(5_000L);
    LocalDateTime firstEvent = LocalDateTime.ofInstant(firstEventInstant, ZoneOffset.UTC);
    LocalDateTime secondEvent = LocalDateTime.ofInstant(secondEventInstant, ZoneOffset.UTC);
    commitAppend(
        table,
        "events.parquet",
        ImmutableList.of(eventRecord(1L, "one", firstEvent), eventRecord(2L, "two", secondEvent)));

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setKeepFields(ImmutableList.of("id", "event_time"))
            .setWatermarkColumn("event_time")
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();
    Schema projectedSchema =
        Schema.builder()
            .addInt64Field("id")
            .addLogicalTypeField(
                "event_time", org.apache.beam.sdk.schemas.logicaltypes.SqlTypes.DATETIME)
            .build();

    PCollection<Row> rows = pipeline.apply(new IncrementalChangelogSource(scanConfig));

    assertEquals(projectedSchema, rows.getSchema());
    PAssert.that(rows.apply(Reify.timestamps()))
        .containsInAnyOrder(
            TimestampedValue.of(
                Row.withSchema(projectedSchema).addValues(1L, firstEvent).build(),
                new Instant(firstEventInstant.toEpochMilli())),
            TimestampedValue.of(
                Row.withSchema(projectedSchema).addValues(2L, secondEvent).build(),
                new Instant(secondEventInstant.toEpochMilli())));

    pipeline.run().waitUntilFinish();
  }

  /**
   * 'keep' and 'drop' may leave out the primary key and watermark column. The source still reads
   * them to pair updates and timestamp rows.
   */
  @Test
  public void keyAndWatermarkCanBeLeftOutOfOutput() throws Exception {
    LocalDateTime t1 =
        LocalDateTime.ofInstant(
            java.time.Instant.ofEpochMilli(System.currentTimeMillis() - 3_000L), ZoneOffset.UTC);
    LocalDateTime t2 = t1.plusSeconds(1);
    LocalDateTime t3 = t1.plusSeconds(2);
    // SPLIT_SIZE=1 resolves updates through the CoGroupByKey, the default resolves them locally
    Map<String, IcebergScanConfig> reads =
        ImmutableMap.of(
            "Keep",
            eventChanges("1", t1, t2, t3).setKeepFields(ImmutableList.of("data")).build(),
            "Drop",
            eventChanges(String.valueOf(TableProperties.SPLIT_SIZE_DEFAULT), t1, t2, t3)
                .setDropFields(ImmutableList.of("id", "event_time"))
                .build());

    for (Map.Entry<String, IcebergScanConfig> read : reads.entrySet()) {
      PCollection<Row> rows =
          pipeline.apply(read.getKey(), new IncrementalChangelogSource(read.getValue()));
      assertEquals(
          Schema.builder().addNullableField("data", Schema.FieldType.STRING).build(),
          rows.getSchema());
      PAssert.that(
              rows.apply(read.getKey() + " Format", ParDo.of(new FormatValueKindAndValues()))
                  .apply(read.getKey() + " Timestamps", Reify.timestamps()))
          .containsInAnyOrder(
              TimestampedValue.of("INSERT:[a]", millis(t1)),
              TimestampedValue.of("INSERT:[b]", millis(t2)),
              // only event_time changed, so pairing compared full rows
              TimestampedValue.of("UPDATE_BEFORE:[a]", millis(t1)),
              TimestampedValue.of("UPDATE_AFTER:[a]", millis(t3)),
              TimestampedValue.of("DELETE:[b]", millis(t2)),
              TimestampedValue.of("INSERT:[c]", millis(t3)));
    }

    pipeline.run().waitUntilFinish();
  }

  /**
   * Commits id 1 and 2, then an overwrite that changes only id 1's event_time, deletes 2, adds 3.
   */
  private IcebergScanConfig.Builder eventChanges(
      String splitSize, LocalDateTime t1, LocalDateTime t2, LocalDateTime t3) throws IOException {
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName() + splitSize);
    Table table =
        warehouse.createTable(
            tableId,
            EVENT_SCHEMA,
            null,
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION, "2", TableProperties.SPLIT_SIZE, splitSize));
    DataFile v1 =
        commitAppend(
            table,
            splitSize + "-v1.parquet",
            ImmutableList.of(eventRecord(1L, "a", t1), eventRecord(2L, "b", t2)));
    commitOverwrite(
        table, splitSize + "-v2.parquet", v1, eventRecord(1L, "a", t3), eventRecord(3L, "c", t3));
    return baseConfigBuilder(table, tableId)
        .setWatermarkColumn("event_time")
        .setStartingStrategy(StartingStrategy.EARLIEST)
        .setToSnapshot(table.currentSnapshot().snapshotId());
  }

  private static Instant millis(LocalDateTime time) {
    return new Instant(time.toInstant(ZoneOffset.UTC).toEpochMilli());
  }

  /**
   * Bi-directional rows are windowed per snapshot with zero allowed lateness, so a record that
   * reaches the CoGroupByKey after the watermark has passed its snapshot's window is dropped
   * silently. Drive several consecutive snapshots through the shuffle path and assert that
   * advancing past one snapshot never discards an earlier one's records.
   */
  @Test
  public void consecutiveSnapshotsThroughShuffleDropNoRecords() throws Exception {
    assertNoRecordsDroppedAcrossSnapshots(false);
  }

  /** Same, but driven by the per-snapshot watermark from {@link WatchForSnapshotsSdf}. */
  @Test
  public void consecutiveSnapshotsThroughShuffleDropNoRecordsWhenStreaming() throws Exception {
    assertNoRecordsDroppedAcrossSnapshots(true);
  }

  private void assertNoRecordsDroppedAcrossSnapshots(boolean streaming) throws Exception {
    TableIdentifier tableId = tableId();
    // SPLIT_SIZE=1 forces every bi-directional group onto the CoGroupByKey path rather than
    // LocalResolveDoFn, so the windowing/lateness behaviour is what's under test.
    Table table =
        warehouse.createTable(
            tableId,
            CDC_SCHEMA,
            null,
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2", TableProperties.SPLIT_SIZE, "1"));

    DataFile v1 = commitAppend(table, "v1.parquet", ImmutableList.of(record(1L, "v1")));
    DataFile v2 = commitOverwrite(table, "v2.parquet", v1, record(1L, "v2"));
    commitOverwrite(table, "v3.parquet", v2, record(1L, "v3"));

    IcebergScanConfig scanConfig =
        baseConfigBuilder(table, tableId)
            .setStreaming(streaming)
            .setStartingStrategy(StartingStrategy.EARLIEST)
            .setToSnapshot(table.currentSnapshot().snapshotId())
            .build();

    PCollection<String> changes =
        pipeline
            .apply(new IncrementalChangelogSource(scanConfig))
            .apply("Format Changes", ParDo.of(new FormatValueKindAndRow()));

    PAssert.that(changes)
        .containsInAnyOrder(
            "INSERT:1:v1",
            "UPDATE_BEFORE:1:v1",
            "UPDATE_AFTER:1:v2",
            "UPDATE_BEFORE:1:v2",
            "UPDATE_AFTER:1:v3");

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void batchReadWithNoSnapshotInRangeIsEmpty() throws Exception {
    TableIdentifier emptyTableId = TableIdentifier.of("default", testName.getMethodName() + "_e");
    warehouse.createTable(emptyTableId, CDC_SCHEMA, null, tableProperties());
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tableProperties());
    commitAppend(table, "s1.parquet", records(1L, "one"));
    long firstCommit = table.currentSnapshot().timestampMillis();

    PCollection<Row> noSnapshots =
        pipeline.apply(
            "Read Table Without Snapshots",
            IcebergIO.readRows(catalogConfig()).from(emptyTableId).withCdc());
    PCollection<Row> noSnapshotsFromNow =
        pipeline.apply(
            "Read Table Without Snapshots From Now",
            IcebergIO.readRows(catalogConfig())
                .from(emptyTableId)
                .withCdc()
                .fromTimestamp(System.currentTimeMillis()));
    PCollection<Row> afterLatest =
        pipeline.apply(
            "Read After Latest Snapshot",
            IcebergIO.readRows(catalogConfig())
                .from(tableId)
                .withCdc()
                .fromTimestamp(firstCommit + 1));
    PCollection<Row> beforeFirst =
        pipeline.apply(
            "Read Before First Snapshot",
            IcebergIO.readRows(catalogConfig())
                .from(tableId)
                .withCdc()
                .toTimestamp(firstCommit - 1));

    PAssert.that(noSnapshots).empty();
    PAssert.that(noSnapshotsFromNow).empty();
    PAssert.that(afterLatest).empty();
    PAssert.that(beforeFirst).empty();
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void timestampWindowWithNoCommitsReadsNothing() throws Exception {
    assertTimestampWindowWithNoCommitsReadsNothing(false);
  }

  @Test
  public void timestampWindowWithNoCommitsReadsNothingWhenStreaming() throws Exception {
    assertTimestampWindowWithNoCommitsReadsNothing(true);
  }

  private void assertTimestampWindowWithNoCommitsReadsNothing(boolean streaming) throws Exception {
    TableIdentifier tableId = tableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA, null, tableProperties());
    commitAppend(table, "s1.parquet", records(1L, "one"));
    long first = table.currentSnapshot().timestampMillis();
    Thread.sleep(25);
    commitAppend(table, "s2.parquet", records(2L, "two"));
    long second = table.currentSnapshot().timestampMillis();

    PCollection<Row> betweenCommits =
        pipeline.apply(
            "Read Between Commits",
            IcebergIO.readRows(catalogConfig())
                .from(tableId)
                .withCdc()
                .streaming(streaming)
                .fromTimestamp(first + 1)
                .toTimestamp(second - 1));
    PCollection<Row> beforeFirstCommit =
        pipeline.apply(
            "Read Before First Commit",
            IcebergIO.readRows(catalogConfig())
                .from(tableId)
                .withCdc()
                .streaming(streaming)
                .fromTimestamp(first - 20)
                .toTimestamp(first - 10));

    PAssert.that(betweenCommits).empty();
    PAssert.that(beforeFirstCommit).empty();
    pipeline.run().waitUntilFinish();
  }

  /**
   * Maintenance can expire the parent of the oldest snapshot kept, which a scan of that snapshot
   * still names as its exclusive start.
   */
  @Test
  public void scanWhoseStartSnapshotExpired() throws Exception {
    Table table = warehouse.createTable(tableId(), CDC_SCHEMA, null, tableProperties());
    DataFile file = commitAppend(table, "a.parquet", records(1L, "a"));
    long append = table.currentSnapshot().snapshotId();
    table.newDelete().deleteFile(file).commit();
    // keep the files, so that the remaining snapshot can still be read
    table.expireSnapshots().expireSnapshotId(append).cleanExpiredFiles(false).commit();

    IncrementalChangelogScan scan =
        new BeamBaseIncrementalChangelogScan(table)
            .fromSnapshotExclusive(append)
            .toSnapshot(table.currentSnapshot().snapshotId());
    List<ChangelogScanTask> tasks;
    try (CloseableIterable<ChangelogScanTask> planned = scan.planFiles()) {
      tasks = ImmutableList.copyOf(planned);
    }
    assertEquals(1, tasks.size());
    assertEquals(ChangelogOperation.DELETE, tasks.get(0).operation());
  }

  private DataFile commitOverwrite(
      Table table, String fileName, DataFile replaced, Record... replacements) throws IOException {
    DataFile file =
        warehouse.writeRecords(
            testName.getMethodName() + "-" + fileName, table.schema(), Arrays.asList(replacements));
    table.newOverwrite().deleteFile(replaced).addFile(file).commit();
    table.refresh();
    return file;
  }

  private TableIdentifier tableId() {
    return TableIdentifier.of("default", testName.getMethodName());
  }

  private IcebergCatalogConfig catalogConfig() {
    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location))
        .build();
  }

  private IcebergScanConfig.Builder baseConfigBuilder(Table table, TableIdentifier tableId) {
    return IcebergScanConfig.builder()
        .setCatalogConfig(catalogConfig())
        .setTableIdentifier(tableId)
        .setSchema(IcebergUtils.icebergSchemaToBeamSchema(table.schema()))
        .setUseCdc(true);
  }

  private static Map<String, String> tableProperties() {
    return ImmutableMap.of(TableProperties.FORMAT_VERSION, "2");
  }

  private static Map<String, String> tablePropertiesV3() {
    return ImmutableMap.of(TableProperties.FORMAT_VERSION, "3");
  }

  private DataFile commitAppend(Table table, String fileName, List<Record> records)
      throws IOException {
    DataFile file =
        warehouse.writeRecords(testName.getMethodName() + "-" + fileName, table.schema(), records);
    table.newFastAppend().appendFile(file).commit();
    table.refresh();
    return file;
  }

  private void commitPositionDelete(Table table, DataFile file, long position) throws IOException {
    PositionDeleteWriter<Record> writer =
        new GenericFileWriterFactory.Builder(table)
            .build()
            .newPositionDeleteWriter(
                EncryptedFiles.plainAsEncryptedOutput(
                    table.io().newOutputFile(file.location() + ".pos-" + position + ".parquet")),
                table.spec(),
                file.partition());
    try (writer) {
      writer.write(PositionDelete.<Record>create().set(file.location(), position));
    }
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    table.refresh();
  }

  /** Commits one row delta that deletes the row's key with an equality delete and adds the row. */
  private void commitUpsert(Table table, String fileName, Record row) throws IOException {
    DataFile file =
        warehouse.writeRecords(
            testName.getMethodName() + "-" + fileName, table.schema(), ImmutableList.of(row));
    org.apache.iceberg.Schema keySchema =
        table.schema().select(table.schema().identifierFieldNames());
    EqualityDeleteWriter<Record> writer =
        new GenericFileWriterFactory.Builder(table)
            .equalityFieldIds(Ints.toArray(table.schema().identifierFieldIds()))
            .equalityDeleteRowSchema(keySchema)
            .build()
            .newEqualityDeleteWriter(
                EncryptedFiles.plainAsEncryptedOutput(
                    table.io().newOutputFile(file.location() + ".deletes.parquet")),
                table.spec(),
                null);
    Record key = GenericRecord.create(keySchema);
    for (Types.NestedField field : keySchema.columns()) {
      key.setField(field.name(), row.getField(field.name()));
    }
    try (writer) {
      writer.write(key);
    }
    table.newRowDelta().addRows(file).addDeletes(writer.toDeleteFile()).commit();
    table.refresh();
  }

  private static List<Record> records(long id, String data) {
    return ImmutableList.of(record(id, data));
  }

  private static Record record(long id, String data) {
    return TestFixtures.createRecord(CDC_SCHEMA, ImmutableMap.of("id", id, "data", data));
  }

  private static Record eventRecord(long id, String data, LocalDateTime eventTime) {
    return TestFixtures.createRecord(
        EVENT_SCHEMA, ImmutableMap.of("id", id, "data", data, "event_time", eventTime));
  }

  /**
   * Every key column grows with {@code n}, so a file's bounds are its first and last keys, and
   * comparing a key with its own bound reaches every column.
   */
  private static Record internalFormKeyRecord(int n, String data) {
    return TestFixtures.createRecord(
        INTERNAL_FORM_KEY_SCHEMA,
        ImmutableMap.of(
            "day", LocalDate.of(2024, 1, n),
            "time", LocalTime.of(n, 0),
            "ts", LocalDateTime.of(2024, 1, n, 0, 0),
            "tstz", OffsetDateTime.of(2024, 1, n, 0, 0, 0, 0, ZoneOffset.UTC),
            "bytes", new byte[] {0, (byte) n},
            "data", data,
            "ts_ns", LocalDateTime.of(2024, 1, 1, 0, 0, 0, n),
            "tstz_ns", OffsetDateTime.of(2024, 1, 1, 0, 0, 0, n, ZoneOffset.UTC)));
  }

  private static Record stringKeyRecord(String name, long id, String data) {
    return TestFixtures.createRecord(
        STRING_KEY_SCHEMA, ImmutableMap.of("name", name, "id", id, "data", data));
  }

  /** The {@code name} column's stored bounds, as {@code lower..upper}. */
  private static String nameBounds(ContentFile<?> file) {
    int nameId = STRING_KEY_SCHEMA.findField("name").fieldId();
    CharSequence lower =
        Conversions.fromByteBuffer(Types.StringType.get(), file.lowerBounds().get(nameId));
    CharSequence upper =
        Conversions.fromByteBuffer(Types.StringType.get(), file.upperBounds().get(nameId));
    return lower + ".." + upper;
  }

  private static final class FormatValueKindAndRow extends DoFn<Row, String> {
    @ProcessElement
    public void process(
        @Element Row row, ValueKind valueKind, OutputReceiver<String> outputReceiver) {
      outputReceiver.output(
          valueKind.name() + ":" + row.getInt64("id") + ":" + row.getString("data"));
    }
  }

  private static final class FormatValueKindAndValues extends DoFn<Row, String> {
    @ProcessElement
    public void process(
        @Element Row row, ValueKind valueKind, OutputReceiver<String> outputReceiver) {
      outputReceiver.output(valueKind.name() + ":" + row.getValues());
    }
  }

  private static final class FormatDefaultedChange extends DoFn<Row, String> {
    @ProcessElement
    public void process(
        @Element Row row, ValueKind valueKind, OutputReceiver<String> outputReceiver) {
      outputReceiver.output(
          valueKind.name()
              + ":"
              + row.getInt64("id")
              + ":"
              + row.getString("data")
              + ":"
              + row.getString("category"));
    }
  }
}
