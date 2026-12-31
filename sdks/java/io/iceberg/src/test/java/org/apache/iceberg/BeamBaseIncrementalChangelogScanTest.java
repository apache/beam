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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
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
  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");
  @Rule public TestName testName = new TestName();

  @Test
  public void manyAffectedPartitionsDoNotOverflowTheStack() throws IOException {
    Schema schema = new Schema(required(1, "id", Types.LongType.get()));
    Table table =
        createTable(
            testName.getMethodName(),
            schema,
            PartitionSpec.builderFor(schema).identity("id").build(),
            "2");
    DataFile affectedFile = append(table, row(schema, 1L));
    append(table, row(schema, -1L));

    PartitionSpec spec = table.spec();
    PartitionSet affected = PartitionSet.create(table.specs());
    for (long id = 0; id < 100_000; id++) {
      PartitionData partition = new PartitionData(spec.partitionType());
      partition.set(0, id);
      affected.add(spec.specId(), partition);
    }

    assertEquals(ImmutableSet.of(affectedFile.location()), filesKept(table, affected));
  }

  /** Read as micros, a timestamp_ns partition value near the epoch missed its own manifest. */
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
    append(table, row(schema, 2L, LocalDateTime.of(2024, 3, 5, 10, 15, 30, 123_456_789)));

    PartitionSet affected = PartitionSet.create(table.specs());
    affected.add(nearEpoch.specId(), nearEpoch.partition());

    assertEquals(ImmutableSet.of(nearEpoch.location()), filesKept(table, affected));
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

  /** The data files in the current snapshot's data manifests that the scan keeps. */
  private static Set<String> filesKept(Table table, PartitionSet affected) throws IOException {
    BeamBaseIncrementalChangelogScan scan = new BeamBaseIncrementalChangelogScan(table);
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
}
