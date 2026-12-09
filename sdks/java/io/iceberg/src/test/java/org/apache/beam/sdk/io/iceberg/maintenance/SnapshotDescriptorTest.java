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
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SnapshotDescriptorTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private static final String TABLE_ID = "default.snapshot_descriptor";

  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(TestFixtures.SCHEMA).withSpecId(3).identity("data").build();

  private Table createTable(String name, int formatVersion) {
    return warehouse.createTable(
        TableIdentifier.of("default", name),
        TestFixtures.SCHEMA,
        null,
        ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  private void append(Table table, String name) {
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath(warehouse.location + "/data/" + name)
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10L)
            .withRecordCount(1L)
            .build();
    table.newAppend().appendFile(file).commit();
  }

  private static SchemaCoder<SnapshotDescriptor> coder() throws Exception {
    return SchemaRegistry.createDefault().getSchemaCoder(SnapshotDescriptor.class);
  }

  @Test
  public void testSnapshotRoundTripsThroughCoder() throws Exception {
    for (int formatVersion = 1; formatVersion <= 3; formatVersion++) {
      Table table = createTable("round_trip_v" + formatVersion, formatVersion);
      append(table, "file1.parquet");
      append(table, "file2.parquet");
      Snapshot snapshot = table.currentSnapshot();

      SnapshotDescriptor descriptor =
          SnapshotDescriptor.of(TABLE_ID, snapshot, true, ImmutableList.of(), ImmutableMap.of());
      SnapshotDescriptor decoded = CoderUtils.clone(coder(), descriptor);
      assertEquals(descriptor, decoded);
      assertEquals(TABLE_ID, decoded.getTableIdentifier());
      assertEquals(snapshot.snapshotId(), decoded.getSnapshotId());
      assertTrue(decoded.getReachable());

      Snapshot parsed = decoded.snapshot();
      assertEquals(snapshot.snapshotId(), parsed.snapshotId());
      assertEquals(snapshot.parentId(), parsed.parentId());
      assertEquals(snapshot.sequenceNumber(), parsed.sequenceNumber());
      assertEquals(snapshot.manifestListLocation(), parsed.manifestListLocation());
      assertEquals(snapshot.firstRowId(), parsed.firstRowId());
      if (formatVersion >= 3) {
        assertNotNull(parsed.firstRowId());
      }
      List<ManifestFile> expected = snapshot.allManifests(table.io());
      List<ManifestFile> actual = parsed.allManifests(table.io());
      assertEquals(expected.size(), actual.size());
      for (int i = 0; i < expected.size(); i++) {
        // ManifestFile equality compares only paths, so compare the read-path fields too.
        assertEquals(expected.get(i).path(), actual.get(i).path());
        assertEquals(expected.get(i).length(), actual.get(i).length());
        assertEquals(expected.get(i).content(), actual.get(i).content());
        assertEquals(expected.get(i).snapshotId(), actual.get(i).snapshotId());
        assertEquals(expected.get(i).sequenceNumber(), actual.get(i).sequenceNumber());
        assertEquals(expected.get(i).firstRowId(), actual.get(i).firstRowId());
      }
    }
  }

  @Test
  public void testDescribeGroupsStatisticsBySnapshot() {
    Table table = createTable("statistics", 2);
    append(table, "file1.parquet");
    Snapshot first = table.currentSnapshot();
    append(table, "file2.parquet");
    Snapshot second = table.currentSnapshot();

    List<StatisticsFile> statistics =
        ImmutableList.of(
            new GenericStatisticsFile(
                first.snapshotId(), "/stats/first.puffin", 10L, 5L, ImmutableList.of()),
            new GenericStatisticsFile(
                12345L, "/stats/unrelated.puffin", 10L, 5L, ImmutableList.of()));
    List<PartitionStatisticsFile> partitionStatistics =
        ImmutableList.of(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(first.snapshotId())
                .path("/stats/first-partitions.parquet")
                .fileSizeInBytes(10L)
                .build(),
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(second.snapshotId())
                .path("/stats/second-partitions.parquet")
                .fileSizeInBytes(10L)
                .build());

    List<SnapshotDescriptor> descriptors =
        SnapshotDescriptor.describe(
            TABLE_ID,
            ImmutableList.of(first, second),
            false,
            statistics,
            partitionStatistics,
            table.specs());

    assertEquals(2, descriptors.size());
    assertEquals(first.snapshotId(), descriptors.get(0).getSnapshotId());
    assertEquals(
        ImmutableList.of("/stats/first.puffin", "/stats/first-partitions.parquet"),
        descriptors.get(0).getStatisticsPaths());
    assertEquals(second.snapshotId(), descriptors.get(1).getSnapshotId());
    assertEquals(
        ImmutableList.of("/stats/second-partitions.parquet"),
        descriptors.get(1).getStatisticsPaths());
    for (SnapshotDescriptor descriptor : descriptors) {
      assertFalse(descriptor.getReachable());
    }
  }

  @Test
  public void testDescribeEncodesCarriedSpecsOnce() {
    Table table = createTable("describe_specs", 2);
    append(table, "file1.parquet");
    Snapshot first = table.currentSnapshot();
    append(table, "file2.parquet");
    Snapshot second = table.currentSnapshot();

    List<SnapshotDescriptor> descriptors =
        SnapshotDescriptor.describe(
            TABLE_ID,
            ImmutableList.of(first, second),
            false,
            ImmutableList.of(),
            ImmutableList.of(),
            ImmutableMap.of(SPEC.specId(), SPEC));

    // The encoded specs are shared by every descriptor of the call.
    assertSame(descriptors.get(0).getCarriedSpecJson(), descriptors.get(1).getCarriedSpecJson());
    assertSame(
        descriptors.get(0).getCarriedSchemaJson(), descriptors.get(1).getCarriedSchemaJson());
    for (SnapshotDescriptor descriptor : descriptors) {
      PartitionSpec carried = descriptor.carriedSpec(SPEC.specId());
      assertNotNull(carried);
      assertEquals(SPEC.fields(), carried.fields());
      assertEquals(SPEC.partitionType(), carried.partitionType());
    }
  }

  @Test
  public void testDescribeValidatesCarriedSpecs() {
    Table table = createTable("describe_validation", 2);
    append(table, "file1.parquet");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SnapshotDescriptor.describe(
                    TABLE_ID,
                    ImmutableList.of(table.currentSnapshot()),
                    false,
                    ImmutableList.of(),
                    ImmutableList.of(),
                    ImmutableMap.of()));
    assertTrue(e.getMessage().contains("table " + TABLE_ID));
  }

  @Test
  public void testCarriedSpecsSurviveEncoding() throws Exception {
    Table table = createTable("carried_specs", 2);
    append(table, "file1.parquet");

    SnapshotDescriptor descriptor =
        SnapshotDescriptor.of(
            TABLE_ID,
            table.currentSnapshot(),
            false,
            ImmutableList.of(),
            ImmutableMap.of(SPEC.specId(), SPEC, table.spec().specId(), table.spec()));
    SnapshotDescriptor decoded = CoderUtils.clone(coder(), descriptor);

    PartitionSpec carried = decoded.carriedSpec(SPEC.specId());
    assertNotNull(carried);
    assertEquals(SPEC.specId(), carried.specId());
    assertEquals(SPEC.fields(), carried.fields());
    assertEquals(SPEC.partitionType(), carried.partitionType());
    assertNotNull(decoded.carriedSpec(table.spec().specId()));
    assertNull(decoded.carriedSpec(99));
  }

  @Test
  public void testReachableSnapshotsCarryNoSpecs() {
    Table table = createTable("reachable_specs", 2);
    append(table, "file1.parquet");

    SnapshotDescriptor reachable =
        SnapshotDescriptor.of(
            TABLE_ID, table.currentSnapshot(), true, ImmutableList.of(), ImmutableMap.of());
    assertNull(reachable.carriedSpec(table.spec().specId()));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SnapshotDescriptor.of(
                    TABLE_ID,
                    table.currentSnapshot(),
                    true,
                    ImmutableList.of(),
                    ImmutableMap.of(SPEC.specId(), SPEC)));
    assertTrue(e.getMessage().contains("reachable"));
  }

  @Test
  public void testEncryptionKeyIdSurvivesEncoding() throws Exception {
    Snapshot encrypted =
        SnapshotParser.fromJson(
            "{\"snapshot-id\": 7, \"timestamp-ms\": 1000, \"sequence-number\": 3, "
                + "\"manifest-list\": \"/metadata/snap-7.avro\", \"key-id\": \"key-1\"}");
    SnapshotDescriptor descriptor =
        CoderUtils.clone(
            coder(),
            SnapshotDescriptor.of(
                TABLE_ID, encrypted, true, ImmutableList.of(), ImmutableMap.of()));
    Snapshot parsed = descriptor.snapshot();
    assertEquals("key-1", parsed.keyId());
    assertEquals("/metadata/snap-7.avro", parsed.manifestListLocation());
    assertEquals(3L, parsed.sequenceNumber());
  }

  @Test
  public void testCandidatesMustCarrySpecs() {
    Table table = createTable("candidate_specs", 2);
    append(table, "file1.parquet");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SnapshotDescriptor.of(
                    TABLE_ID,
                    table.currentSnapshot(),
                    false,
                    ImmutableList.of(),
                    ImmutableMap.of()));
    assertTrue(e.getMessage().contains("must carry the partition specs"));
  }

  @Test
  public void testRejectsSpecKeyedByWrongId() {
    Table table = createTable("wrong_spec_key", 2);
    append(table, "file1.parquet");
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SnapshotDescriptor.of(
                TABLE_ID,
                table.currentSnapshot(),
                false,
                ImmutableList.of(),
                ImmutableMap.of(SPEC.specId() + 1, SPEC)));
  }
}
