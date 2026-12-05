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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableSet;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Lists;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Sets;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PartitionSet;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** How {@link BeamBaseIncrementalChangelogScan} finds the data manifests that deletes touch. */
@RunWith(JUnit4.class)
public class BeamBaseIncrementalChangelogScanTest {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()),
          optional(2, "ts", Types.TimestampType.withoutZone()),
          optional(3, "s", Types.StringType.get()));

  private static final LocalDateTime TS = LocalDateTime.of(2024, 3, 5, 10, 15);

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");
  @Rule public TestName testName = new TestName();

  /**
   * Only the manifests of affected partitions are kept: not those of another partition, nor those
   * of another spec, the unpartitioned one included. A global delete keeps them all.
   */
  @Test
  public void keepsOnlyTheManifestsOfAffectedPartitions() throws IOException {
    Table table = createTable(testName.getMethodName(), SCHEMA, PartitionSpec.unpartitioned(), "2");
    DataFile unpartitioned = append(table, row(SCHEMA, 1L, TS, "a"));
    table.updateSpec().addField("s").commit();
    table.refresh();
    DataFile inA = append(table, row(SCHEMA, 2L, TS, "a"));
    DataFile inB = append(table, row(SCHEMA, 3L, TS, "b"));

    PartitionSet affected = partitionsOf(table, inA);
    assertEquals(ImmutableSet.of(inA.location()), filesKept(table, affected));

    affected.add(unpartitioned.specId(), unpartitioned.partition());
    assertEquals(
        ImmutableSet.of(unpartitioned.location(), inA.location(), inB.location()),
        filesKept(table, affected));
  }

  /** In a spec of two fields, a partition with a null value is matched on both fields. */
  @Test
  public void matchesANullValueBesideAnotherField() throws IOException {
    Table table =
        createTable(
            testName.getMethodName(),
            SCHEMA,
            PartitionSpec.builderFor(SCHEMA).bucket("id", 16).day("ts").build(),
            "2");
    DataFile nullDay = append(table, row(SCHEMA, 1L, null, "a"));
    DataFile someDay = append(table, row(SCHEMA, 1L, TS, "a"));

    assertEquals(
        ImmutableSet.of(nullDay.location()), filesKept(table, partitionsOf(table, nullDay)));
    assertEquals(
        ImmutableSet.of(someDay.location()), filesKept(table, partitionsOf(table, someDay)));
  }

  @Test
  public void matchesHourDayAndTruncatePartitions() throws IOException {
    Map<String, PartitionSpec> specs =
        ImmutableMap.of(
            "hour", PartitionSpec.builderFor(SCHEMA).hour("ts").build(),
            "day", PartitionSpec.builderFor(SCHEMA).day("ts").build(),
            "truncate", PartitionSpec.builderFor(SCHEMA).truncate("id", 10).build());
    for (Map.Entry<String, PartitionSpec> spec : specs.entrySet()) {
      Table table =
          createTable(testName.getMethodName() + "_" + spec.getKey(), SCHEMA, spec.getValue(), "2");
      DataFile affected = append(table, row(SCHEMA, 1L, TS, "a"));
      append(table, row(SCHEMA, 25L, TS.plusDays(1), "a"));

      assertEquals(
          spec.getKey(),
          ImmutableSet.of(affected.location()),
          filesKept(table, partitionsOf(table, affected)));
    }
  }

  /**
   * A large upsert across buckets and hours affects many partitions of one spec: matching them must
   * not overflow the stack.
   */
  @Test
  public void manyAffectedPartitionsDoNotOverflowTheStack() throws IOException {
    Table table =
        createTable(
            testName.getMethodName(),
            SCHEMA,
            PartitionSpec.builderFor(SCHEMA).bucket("id", 16).hour("ts").build(),
            "2");
    DataFile affectedFile = append(table, row(SCHEMA, 1L, TS, "a"));
    append(table, row(SCHEMA, 1L, TS.minusYears(4), "a"));

    PartitionSpec spec = table.spec();
    int firstHour = affectedFile.partition().get(1, Integer.class);
    PartitionSet affected = PartitionSet.create(table.specs());
    for (int bucket = 0; bucket < 16; bucket++) {
      for (int hour = firstHour; hour < firstHour + 6_250; hour++) {
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, bucket);
        partition.set(1, hour);
        affected.add(spec.specId(), partition);
      }
    }

    assertEquals(100_000, affected.size());
    assertEquals(ImmutableSet.of(affectedFile.location()), filesKept(table, affected));
  }

  /**
   * A timestamp_ns identity partition is matched in nanoseconds. Read as micros, a value near the
   * epoch missed its own manifest, so the DELETE was not planned, and a later value overflowed, so
   * nothing was pruned.
   */
  @Test
  public void matchesTimestampNanoPartitionsInNanoseconds() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "ts", Types.TimestampNanoType.withoutZone()));
    Table table =
        createTable(
            testName.getMethodName(),
            schema,
            PartitionSpec.builderFor(schema).identity("ts").build(),
            "3");
    DataFile nearEpoch = append(table, row(schema, 1L, LocalDateTime.of(1970, 1, 2, 0, 0, 0, 1)));
    DataFile recent =
        append(table, row(schema, 2L, LocalDateTime.of(2024, 3, 5, 10, 15, 30, 123_456_789)));
    long appended = table.currentSnapshot().snapshotId();
    commitEqualityDelete(table, nearEpoch);

    assertEquals(ImmutableList.of(nearEpoch.location()), filesWithDeletedRows(table, appended));
    assertEquals(ImmutableSet.of(recent.location()), filesKept(table, partitionsOf(table, recent)));
  }

  /** Partition names that differ only in case, in a scan that is not case-sensitive. */
  @Test
  public void matchesPartitionNamesCaseSensitively() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "p", Types.StringType.get()),
            optional(3, "P", Types.StringType.get()));
    Table table =
        createTable(
            testName.getMethodName(),
            schema,
            PartitionSpec.builderFor(schema).identity("p").identity("P").build(),
            "2");
    DataFile inA = append(table, row(schema, 1L, "a", "a"));
    append(table, row(schema, 2L, "b", "b"));

    BeamBaseIncrementalChangelogScan scan =
        (BeamBaseIncrementalChangelogScan)
            new BeamBaseIncrementalChangelogScan(table).caseSensitive(false);
    assertEquals(ImmutableSet.of(inA.location()), filesKept(scan, table, partitionsOf(table, inA)));
  }

  private Table createTable(String name, Schema schema, PartitionSpec spec, String formatVersion) {
    return warehouse.createTable(
        TableIdentifier.of("default", name),
        schema,
        spec,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, formatVersion));
  }

  private static Record row(Schema schema, Object... values) {
    Record row = GenericRecord.create(schema);
    for (int i = 0; i < values.length; i++) {
      row.set(i, values[i]);
    }
    return row;
  }

  /** Commits a data file of the row's partition under the current spec, in its own manifest. */
  private static DataFile append(Table table, Record row) {
    PartitionKey partition = new PartitionKey(table.spec(), table.schema());
    partition.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(row));
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath(table.locationProvider().newDataLocation(UUID.randomUUID() + ".parquet"))
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartition(partition.copy())
            .build();
    table.newFastAppend().appendFile(file).commit();
    table.refresh();
    return file;
  }

  /** Commits an equality delete on {@code id} in the data file's partition. */
  private static void commitEqualityDelete(Table table, DataFile file) {
    DeleteFile delete =
        FileMetadata.deleteFileBuilder(table.specs().get(file.specId()))
            .ofEqualityDeletes(table.schema().findField("id").fieldId())
            .withPath(
                table.locationProvider().newDataLocation(UUID.randomUUID() + "-deletes.parquet"))
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartition(file.partition())
            .build();
    table.newRowDelta().addDeletes(delete).commit();
    table.refresh();
  }

  private static PartitionSet partitionsOf(Table table, DataFile file) {
    PartitionSet partitions = PartitionSet.create(table.specs());
    partitions.add(file.specId(), file.partition());
    return partitions;
  }

  private static Set<String> filesKept(Table table, PartitionSet affected) throws IOException {
    return filesKept(new BeamBaseIncrementalChangelogScan(table), table, affected);
  }

  /** The data files in the current snapshot's data manifests that the scan keeps. */
  private static Set<String> filesKept(
      BeamBaseIncrementalChangelogScan scan, Table table, PartitionSet affected)
      throws IOException {
    List<ManifestFile> kept =
        scan.pruneManifestsByAffectedPartitions(
            table.currentSnapshot().dataManifests(table.io()), affected);
    Set<String> files = Sets.newHashSet();
    for (ManifestFile manifest : kept) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, table.io(), table.specs())) {
        for (DataFile file : reader) {
          files.add(file.location());
        }
      }
    }
    return files;
  }

  /**
   * The data files of the DELETE tasks planned for the current snapshot, as Beam's CDC plans it.
   */
  private static List<String> filesWithDeletedRows(Table table, long parentSnapshotId)
      throws IOException {
    IncrementalChangelogScan scan =
        new BeamBaseIncrementalChangelogScan(table)
            .fromSnapshotExclusive(parentSnapshotId)
            .toSnapshot(table.currentSnapshot().snapshotId());
    List<String> files = Lists.newArrayList();
    try (CloseableIterable<ChangelogScanTask> tasks = scan.planFiles()) {
      for (ChangelogScanTask task : tasks) {
        if (task instanceof DeletedRowsScanTask) {
          files.add(((DeletedRowsScanTask) task).file().location());
        }
      }
    }
    return files;
  }
}
