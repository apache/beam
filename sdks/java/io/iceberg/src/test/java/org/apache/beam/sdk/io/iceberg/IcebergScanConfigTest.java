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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.iceberg.cdc.IcebergCdcMetadataColumns;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Tests for {@link IcebergScanConfig}. */
public class IcebergScanConfigTest {
  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  private static final org.apache.iceberg.Schema CDC_SCHEMA =
      new org.apache.iceberg.Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "data", Types.StringType.get()),
              Types.NestedField.optional(3, "category", Types.StringType.get()),
              Types.NestedField.required(4, "event_time", Types.TimestampType.withoutZone()),
              Types.NestedField.required(5, "event_micros", Types.LongType.get()),
              Types.NestedField.optional(6, "optional_time", Types.TimestampType.withoutZone()),
              Types.NestedField.required(7, "required_text", Types.StringType.get()),
              Types.NestedField.required(
                  8,
                  "nested",
                  Types.StructType.of(
                      Types.NestedField.required(
                          9, "nested_time", Types.TimestampType.withoutZone())))),
          ImmutableSet.of(1));

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Test
  public void cdcValidationRequiresIdentifierFields() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, TestFixtures.SCHEMA);
    IcebergScanConfig scanConfig =
        scanConfigBuilder(tableId, TestFixtures.SCHEMA).setUseCdc(true).build();

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> scanConfig.validate(table));
    assertThat(thrown.getMessage(), containsString("Cannot read CDC records"));
    assertThat(thrown.getMessage(), containsString("primary key fields"));
  }

  @Test
  public void cdcProjectionReadsKeyAndWatermarkLeftOutOfKeepOrDrop() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);

    IcebergScanConfig keep =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setKeepFields(ImmutableList.of("data"))
            .setWatermarkColumn("event_time")
            .setFilterString("\"category\" = 'x'")
            .build();
    keep.validate(table);
    assertEquals(ImmutableList.of("data"), fieldNames(keep.getRequestedSchema()));
    assertEquals(
        ImmutableList.of("id", "data", "event_time"), fieldNames(keep.getProjectedSchema()));
    assertEquals(
        ImmutableList.of("id", "data", "category", "event_time"),
        fieldNames(keep.getRequiredSchema()));

    IcebergScanConfig drop =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setDropFields(ImmutableList.of("id", "event_time"))
            .setWatermarkColumn("event_time")
            .build();
    drop.validate(table);
    assertEquals(
        ImmutableList.of(
            "data", "category", "event_micros", "optional_time", "required_text", "nested"),
        fieldNames(drop.getRequestedSchema()));
    assertEquals(fieldNames(CDC_SCHEMA), fieldNames(drop.getProjectedSchema()));

    // a projection that already has both is unchanged
    IcebergScanConfig unchanged =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setKeepFields(ImmutableList.of("id", "event_time"))
            .setWatermarkColumn("event_time")
            .build();
    assertSame(unchanged.getRequestedSchema(), unchanged.getProjectedSchema());

    // batch reads only project the requested columns
    IcebergScanConfig batch =
        scanConfigBuilder(tableId, CDC_SCHEMA).setKeepFields(ImmutableList.of("data")).build();
    assertEquals(ImmutableList.of("data"), fieldNames(batch.getProjectedSchema()));
  }

  @Test
  public void cdcProjectionReadsWholeColumnHoldingNestedKey() {
    TableIdentifier tableId = uniqueTableId();
    Table table =
        warehouse.createTable(
            tableId,
            new org.apache.iceberg.Schema(
                ImmutableList.of(
                    Types.NestedField.required(
                        1,
                        "key",
                        Types.StructType.of(
                            Types.NestedField.required(2, "id", Types.LongType.get()),
                            Types.NestedField.optional(3, "region", Types.StringType.get()))),
                    Types.NestedField.optional(4, "data", Types.StringType.get())),
                ImmutableSet.of(2)));
    IcebergScanConfig scanConfig =
        scanConfigBuilder(tableId, table.schema())
            .setUseCdc(true)
            .setKeepFields(ImmutableList.of("data"))
            .build();

    // whole columns, as ResolveChanges emits them
    assertEquals(table.schema().asStruct(), scanConfig.getProjectedSchema().asStruct());
  }

  @Test
  public void requiredSchemaIncludesFilterOnlyFieldsWithoutChangingProjection() {
    TableIdentifier tableId = uniqueTableId();
    warehouse.createTable(tableId, CDC_SCHEMA);
    IcebergScanConfig scanConfig =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setKeepFields(ImmutableList.of("id"))
            .setFilterString("\"data\" = 'keep' AND \"category\" = 'include'")
            .build();

    assertEquals(ImmutableList.of("id"), fieldNames(scanConfig.getProjectedSchema()));
    assertEquals(
        ImmutableSet.of("id", "data", "category"),
        ImmutableSet.copyOf(fieldNames(scanConfig.getRequiredSchema())));
  }

  @Test
  public void metadataColumnsRequireCdcMode() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    IcebergScanConfig scanConfig =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setMetadataColumns(ImmutableList.of(IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_ID))
            .build();

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> scanConfig.validate(table));
    assertThat(thrown.getMessage(), containsString("metadata_columns"));
  }

  @Test
  public void metadataColumnsRejectUnsupportedAndDuplicateNames() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);

    IcebergScanConfig unsupported =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setMetadataColumns(ImmutableList.of("_missing_metadata"))
            .build();
    IllegalArgumentException unsupportedThrown =
        assertThrows(IllegalArgumentException.class, () -> unsupported.validate(table));
    assertThat(unsupportedThrown.getMessage(), containsString("unsupported metadata_columns"));

    IcebergScanConfig duplicate =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setMetadataColumns(
                ImmutableList.of(
                    IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_ID,
                    IcebergCdcMetadataColumns.COMMIT_SNAPSHOT_ID))
            .build();
    IllegalArgumentException duplicateThrown =
        assertThrows(IllegalArgumentException.class, () -> duplicate.validate(table));
    assertThat(duplicateThrown.getMessage(), containsString("duplicate"));
  }

  @Test
  public void rowLineageMetadataRequiresFormatV3Table() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    IcebergScanConfig scanConfig =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(true)
            .setMetadataColumns(ImmutableList.of(IcebergCdcMetadataColumns.ROW_ID))
            .build();

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> scanConfig.validate(table));
    assertThat(thrown.getMessage(), containsString("format v3+"));
  }

  @Test
  public void watermarkColumnAcceptsRequiredTimestampAndLongColumns() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);

    scanConfigBuilder(tableId, CDC_SCHEMA)
        .setUseCdc(true)
        .setKeepFields(ImmutableList.of("id", "event_time"))
        .setWatermarkColumn("event_time")
        .build()
        .validate(table);

    scanConfigBuilder(tableId, CDC_SCHEMA)
        .setUseCdc(true)
        .setKeepFields(ImmutableList.of("id", "event_micros"))
        .setWatermarkColumn("event_micros")
        .build()
        .validate(table);

    // nanos columns, which need format version 3
    org.apache.iceberg.Schema nanosSchema =
        new org.apache.iceberg.Schema(
            ImmutableList.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.required(2, "ts_ns", Types.TimestampNanoType.withoutZone()),
                Types.NestedField.required(3, "tstz_ns", Types.TimestampNanoType.withZone())),
            ImmutableSet.of(1));
    TableIdentifier nanosId = uniqueTableId();
    Table nanosTable =
        warehouse.createTable(
            nanosId, nanosSchema, null, ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));
    for (String column : ImmutableList.of("ts_ns", "tstz_ns")) {
      scanConfigBuilder(nanosId, nanosSchema)
          .setUseCdc(true)
          .setKeepFields(ImmutableList.of("id", column))
          .setWatermarkColumn(column)
          .build()
          .validate(nanosTable);
    }
  }

  @Test
  public void watermarkColumnRejectsInvalidConfigurations() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);

    assertInvalidWatermark(
        tableId, table, "event_time", false, ImmutableList.of("id", "event_time"), "CDC mode");
    assertInvalidWatermark(
        tableId, table, "missing", true, ImmutableList.of("id"), "unknown column");
    assertInvalidWatermark(
        tableId,
        table,
        "optional_time",
        true,
        ImmutableList.of("id", "optional_time"),
        "non-nullable");
    assertInvalidWatermark(
        tableId,
        table,
        "required_text",
        true,
        ImmutableList.of("id", "required_text"),
        "must be a timestamp-typed column");
  }

  @Test
  public void validateAcceptsFromTimestampLaterThanEveryCommit() throws Exception {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    for (boolean streaming : new boolean[] {false, true}) {
      cdcConfigBuilder(tableId)
          .setStreaming(streaming)
          .setFromTimestamp(System.currentTimeMillis())
          .build()
          .validate(table);
    }

    Snapshot latest = commitSnapshot(table);
    for (boolean streaming : new boolean[] {false, true}) {
      cdcConfigBuilder(tableId)
          .setStreaming(streaming)
          .setFromTimestamp(latest.timestampMillis() + 1)
          .build()
          .validate(table);
    }
  }

  @Test
  public void validateAcceptsTimestampWindowWithNoCommits() throws Exception {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    Snapshot first = commitSnapshot(table);
    Snapshot second = commitSnapshot(table);
    long[][] windows = {
      {first.timestampMillis() + 1, second.timestampMillis() - 1},
      {first.timestampMillis() - 20, first.timestampMillis() - 10},
      {second.timestampMillis() + 10, second.timestampMillis() + 20}
    };

    for (boolean streaming : new boolean[] {false, true}) {
      for (long[] window : windows) {
        cdcConfigBuilder(tableId)
            .setStreaming(streaming)
            .setFromTimestamp(window[0])
            .setToTimestamp(window[1])
            .build()
            .validate(table);
      }
      cdcConfigBuilder(tableId)
          .setStreaming(streaming)
          .setToTimestamp(first.timestampMillis() - 1)
          .build()
          .validate(table);
    }
  }

  @Test
  public void validateRejectsFromTimestampLaterThanToTimestamp() throws Exception {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    Snapshot first = commitSnapshot(table);
    Snapshot second = commitSnapshot(table);
    IcebergScanConfig scanConfig =
        cdcConfigBuilder(tableId)
            .setFromTimestamp(second.timestampMillis())
            .setToTimestamp(first.timestampMillis())
            .build();

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> scanConfig.validate(table));
    assertThat(
        thrown.getMessage(),
        containsString("'from_timestamp' must not be later than 'to_timestamp'"));
  }

  @Test
  public void branchRejectsTagsMissingRefsAndUnrelatedSnapshots() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    table.newFastAppend().commit();
    long base = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("audit", base).createTag("release", base).commit();
    table.newFastAppend().commit();
    long main = table.currentSnapshot().snapshotId();

    for (String invalid : ImmutableList.of(" ", "missing", "release")) {
      IcebergScanConfig config = cdcConfigBuilder(tableId).setBranch(invalid).build();
      assertThrows(IllegalArgumentException.class, () -> config.validate(table));
    }
    IcebergScanConfig.Builder read = cdcConfigBuilder(tableId).setBranch("audit");
    assertThrows(
        IllegalArgumentException.class,
        () -> read.setFromSnapshotInclusive(main).build().validate(table));
    assertThrows(
        IllegalArgumentException.class,
        () -> read.setFromSnapshotInclusive(base).setToSnapshot(main).build().validate(table));
  }

  @Test
  public void rejectsSnapshotAndTimestampBoundsInReverseOrder() {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    table.manageSnapshots().createBranch("audit").commit();
    Snapshot head = table.snapshot("audit");
    IcebergScanConfig from =
        cdcConfigBuilder(tableId)
            .setBranch("audit")
            .setFromSnapshotInclusive(head.snapshotId())
            .setToTimestamp(head.timestampMillis() - 1)
            .build();
    IcebergScanConfig to =
        cdcConfigBuilder(tableId)
            .setBranch("audit")
            .setFromTimestamp(head.timestampMillis() + 1)
            .setToSnapshot(head.snapshotId())
            .build();
    assertThat(
        assertThrows(IllegalArgumentException.class, () -> from.validate(table)).getMessage(),
        containsString("'from_snapshot' was committed after 'to_timestamp'"));
    assertThat(
        assertThrows(IllegalArgumentException.class, () -> to.validate(table)).getMessage(),
        containsString("'to_snapshot' was committed before 'from_timestamp'"));
  }

  @Test
  public void cdcTimestampBoundsFollowTheBranch() throws Exception {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    Snapshot base = commitSnapshot(table);
    table.manageSnapshots().createBranch("audit", base.snapshotId()).commit();
    Snapshot main = commitSnapshot(table);
    table.newFastAppend().toBranch("audit").commit();
    Snapshot audit = table.snapshot("audit");
    IcebergScanConfig range =
        cdcConfigBuilder(tableId)
            .setBranch("audit")
            .setFromTimestamp(main.timestampMillis())
            .setToTimestamp(audit.timestampMillis())
            .build();
    range.validate(table);
    assertEquals(
        Long.valueOf(audit.snapshotId()), ReadUtils.getFromSnapshotInclusive(table, range));
    assertEquals(Long.valueOf(audit.snapshotId()), ReadUtils.getToSnapshot(table, range));
    IcebergScanConfig gap = range.toBuilder().setToTimestamp(main.timestampMillis()).build();
    assertTrue(ReadUtils.isEmptyRange(table, gap));
  }

  @Test
  public void explicitMainTimestampExcludesRolledBackSnapshots() throws Exception {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    Snapshot first = commitSnapshot(table);
    Snapshot abandoned = commitSnapshot(table);
    table.manageSnapshots().rollbackTo(first.snapshotId()).commit();
    commitSnapshot(table);
    IcebergScanConfig config =
        cdcConfigBuilder(tableId)
            .setBranch("main")
            .setToTimestamp(abandoned.timestampMillis())
            .build();
    assertEquals(Long.valueOf(first.snapshotId()), ReadUtils.getToSnapshot(table, config));
  }

  @Test
  public void validateRejectsFromSnapshotOutsideCurrentLineage() throws Exception {
    TableIdentifier tableId = uniqueTableId();
    Table table = warehouse.createTable(tableId, CDC_SCHEMA);
    Snapshot first = commitSnapshot(table);
    Snapshot second = commitSnapshot(table);
    table.manageSnapshots().rollbackTo(first.snapshotId()).commit();
    commitSnapshot(table);

    for (boolean streaming : new boolean[] {false, true}) {
      IcebergScanConfig rolledBack =
          cdcConfigBuilder(tableId)
              .setStreaming(streaming)
              .setFromSnapshotInclusive(second.snapshotId())
              .build();
      IllegalArgumentException thrown =
          assertThrows(IllegalArgumentException.class, () -> rolledBack.validate(table));
      assertThat(
          thrown.getMessage(),
          containsString(
              String.format(
                  "fromSnapshot '%s' is not an ancestor of the current snapshot",
                  second.snapshotId())));

      cdcConfigBuilder(tableId)
          .setStreaming(streaming)
          .setFromSnapshotInclusive(first.snapshotId())
          .build()
          .validate(table);
    }
  }

  private IcebergScanConfig.Builder cdcConfigBuilder(TableIdentifier tableId) {
    return scanConfigBuilder(tableId, CDC_SCHEMA).setUseCdc(true);
  }

  /** Commits an empty snapshot, then waits so the next commit gets a later timestamp. */
  private static Snapshot commitSnapshot(Table table) throws InterruptedException {
    table.newFastAppend().commit();
    table.refresh();
    Thread.sleep(25);
    return table.currentSnapshot();
  }

  private void assertInvalidWatermark(
      TableIdentifier tableId,
      Table table,
      String watermarkColumn,
      boolean useCdc,
      List<String> keepFields,
      String expectedMessage) {
    IcebergScanConfig scanConfig =
        scanConfigBuilder(tableId, CDC_SCHEMA)
            .setUseCdc(useCdc)
            .setKeepFields(keepFields)
            .setWatermarkColumn(watermarkColumn)
            .build();

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> scanConfig.validate(table));
    assertThat(thrown.getMessage(), containsString(expectedMessage));
  }

  private IcebergScanConfig.Builder scanConfigBuilder(
      TableIdentifier tableId, org.apache.iceberg.Schema schema) {
    return IcebergScanConfig.builder()
        .setCatalogConfig(
            IcebergCatalogConfig.builder()
                .setCatalogName("name")
                .setCatalogProperties(
                    ImmutableMap.of(
                        "type",
                        CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                        "warehouse",
                        warehouse.location))
                .build())
        .setTableIdentifier(tableId)
        .setSchema(IcebergUtils.icebergSchemaToBeamSchema(schema));
  }

  private static List<String> fieldNames(org.apache.iceberg.Schema schema) {
    return schema.columns().stream().map(Types.NestedField::name).collect(Collectors.toList());
  }

  private static TableIdentifier uniqueTableId() {
    return TableIdentifier.of(
        "default", "table_" + Long.toString(UUID.randomUUID().hashCode(), 16));
  }
}
