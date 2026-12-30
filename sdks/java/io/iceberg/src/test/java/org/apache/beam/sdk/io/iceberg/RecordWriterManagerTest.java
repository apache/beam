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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.ReadableDateTime;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

/** Test class for {@link RecordWriterManager}. */
@RunWith(JUnit4.class)
public class RecordWriterManagerTest {
  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public TestName testName = new TestName();
  private static final Schema BEAM_SCHEMA =
      Schema.builder().addInt32Field("id").addStringField("name").addBooleanField("bool").build();
  private static final org.apache.iceberg.Schema ICEBERG_SCHEMA =
      IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA);
  private static final PartitionSpec PARTITION_SPEC =
      PartitionSpec.builderFor(ICEBERG_SCHEMA).truncate("name", 3).identity("bool").build();
  private IcebergCatalogConfig catalogConfig;

  private WindowedValue<IcebergDestination> windowedDestination;

  @Before
  public void setUp() {
    windowedDestination =
        getWindowedDestination("table_" + testName.getMethodName(), PARTITION_SPEC);
    catalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogProperties(
                ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location))
            .build();
    TableCache.invalidateAll();
  }

  private static IcebergCatalogConfig mockCatalogConfigFor(Catalog mockCatalog) {
    IcebergCatalogConfig catalogConfig = mock(IcebergCatalogConfig.class);
    Mockito.doReturn(mockCatalog).when(catalogConfig).catalog();
    return catalogConfig;
  }

  private WindowedValue<IcebergDestination> getWindowedDestination(
      String tableName, @Nullable PartitionSpec partitionSpec) {
    return getWindowedDestination(tableName, ICEBERG_SCHEMA, partitionSpec);
  }

  private WindowedValue<IcebergDestination> getWindowedDestination(
      String tableName, org.apache.iceberg.Schema schema, @Nullable PartitionSpec partitionSpec) {
    TableIdentifier tableIdentifier = TableIdentifier.of("default", tableName);

    // TODO: remove when we enable dynamic table creation with partition specs
    if (partitionSpec != null) {
      warehouse.createTable(tableIdentifier, schema, partitionSpec);
    }

    IcebergDestination icebergDestination =
        IcebergDestination.builder()
            .setFileFormat(FileFormat.PARQUET)
            .setTableIdentifier(tableIdentifier)
            .build();
    return WindowedValues.valueInGlobalWindow(icebergDestination);
  }

  @Test
  public void testCreateNamespaceAndTable() {
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 1000, 3);
    Namespace newNamespace = Namespace.of("new_namespace");
    TableIdentifier identifier = TableIdentifier.of(newNamespace, testName.getMethodName());
    WindowedValue<IcebergDestination> dest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setFileFormat(FileFormat.PARQUET)
                .setTableIdentifier(identifier)
                .build());

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();

    assertFalse(catalogConfig.namespaceExists(newNamespace.toString()));
    boolean writeSuccess = writerManager.write(dest, row);
    assertTrue(writeSuccess);
    assertTrue(catalogConfig.namespaceExists(newNamespace.toString()));
  }

  @Test
  public void testCreateTableWithSortOrder() throws IOException {
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 1000, 3);
    TableIdentifier identifier = TableIdentifier.of("default", testName.getMethodName());
    WindowedValue<IcebergDestination> dest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setFileFormat(FileFormat.PARQUET)
                .setTableIdentifier(identifier)
                .setTableCreateConfig(
                    IcebergTableCreateConfig.builder()
                        .setSchema(BEAM_SCHEMA)
                        .setPartitionFields(null)
                        .setSortFields(java.util.Arrays.asList("id desc", "name asc nulls last"))
                        .build())
                .build());

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    assertTrue(writerManager.write(dest, row));
    writerManager.close();

    Table created = catalogConfig.catalog().loadTable(identifier);
    SortOrder order = created.sortOrder();
    assertEquals(2, order.fields().size());
    assertEquals(SortDirection.DESC, order.fields().get(0).direction());
    assertEquals(NullOrder.NULLS_LAST, order.fields().get(0).nullOrder());
    assertEquals(SortDirection.ASC, order.fields().get(1).direction());
    assertEquals(NullOrder.NULLS_LAST, order.fields().get(1).nullOrder());
  }

  @Test
  public void testCreateNewWriterForEachDestination() throws IOException {
    // Writer manager with a maximum limit of 3 writers
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 1000, 3);
    assertEquals(0, writerManager.openWriters);

    boolean writeSuccess;

    WindowedValue<IcebergDestination> dest1 = getWindowedDestination("dest1", null);
    WindowedValue<IcebergDestination> dest2 = getWindowedDestination("dest2", null);
    WindowedValue<IcebergDestination> dest3 = getWindowedDestination("dest3", PARTITION_SPEC);
    WindowedValue<IcebergDestination> dest4 = getWindowedDestination("dest4", null);

    // dest1
    // This is a new destination so a new writer will be created.
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writeSuccess = writerManager.write(dest1, row);
    assertTrue(writeSuccess);
    assertEquals(1, writerManager.openWriters);

    // dest2
    // This is a new destination so a new writer will be created.
    row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writeSuccess = writerManager.write(dest2, row);
    assertTrue(writeSuccess);
    assertEquals(2, writerManager.openWriters);

    // dest3, partition: [aaa, true]
    // This is a new destination so a new writer will be created.
    row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writeSuccess = writerManager.write(dest3, row);
    assertTrue(writeSuccess);
    assertEquals(3, writerManager.openWriters);

    // dest4
    // This is a new destination, but the writer manager is saturated with 3
    // writers. reject the
    // record
    row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writeSuccess = writerManager.write(dest4, row);
    assertFalse(writeSuccess);
    assertEquals(3, writerManager.openWriters);

    // dest3, partition: [aaa, false]
    // new partition, but the writer manager is saturated with 3 writers. reject the
    // record
    row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", false).build();
    writeSuccess = writerManager.write(dest3, row);
    assertFalse(writeSuccess);
    assertEquals(3, writerManager.openWriters);

    // Closing PartitionRecordWriter will close all writers.
    writerManager.close();
    assertEquals(0, writerManager.openWriters);

    // We should only have 3 data files (one for each destination we wrote to)
    assertEquals(3, writerManager.getSerializableDataFiles().keySet().size());
    assertThat(
        writerManager.getSerializableDataFiles().keySet(), containsInAnyOrder(dest1, dest2, dest3));
  }

  @Test
  public void testCreateNewWriterForEachPartition() throws IOException {
    // Writer manager with a maximum limit of 3 writers
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 1000, 3);
    assertEquals(0, writerManager.openWriters);

    boolean writeSuccess;

    // partition: [aaa, true].
    // This is a new partition so a new writer will be created.
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    assertEquals(1, writerManager.openWriters);

    // partition: [bbb, false].
    // This is a new partition so a new writer will be created.
    row = Row.withSchema(BEAM_SCHEMA).addValues(2, "bbb", false).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    assertEquals(2, writerManager.openWriters);

    // partition: [bbb, false].
    // A writer already exists for this partition, so no new writers are created.
    row = Row.withSchema(BEAM_SCHEMA).addValues(3, "bbbaaa", false).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    assertEquals(2, writerManager.openWriters);

    // partition: [bbb, true].
    // This is a new partition so a new writer will be created.
    row = Row.withSchema(BEAM_SCHEMA).addValues(4, "bbb123", true).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    assertEquals(3, writerManager.openWriters);

    // partition: [aaa, false].
    // The writerManager is already saturated with three writers. This record is
    // rejected.
    row = Row.withSchema(BEAM_SCHEMA).addValues(5, "aaa123", false).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertFalse(writeSuccess);
    assertEquals(3, writerManager.openWriters);

    // Closing RecordWriterManager will close all writers.
    writerManager.close();
    assertEquals(0, writerManager.openWriters);

    // We should have only one destination
    assertEquals(1, writerManager.getSerializableDataFiles().size());
    assertTrue(writerManager.getSerializableDataFiles().containsKey(windowedDestination));
    // We should have 3 data files (one for each partition we wrote to)
    assertEquals(3, writerManager.getSerializableDataFiles().get(windowedDestination).size());
    long totalRows = 0;
    for (SerializableDataFile dataFile :
        writerManager.getSerializableDataFiles().get(windowedDestination)) {
      totalRows += dataFile.getRecordCount();
    }
    assertEquals(4L, totalRows);
  }

  @Test
  public void testRespectMaxFileSize() throws IOException {
    // Writer manager with a maximum file size of 100 bytes
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 100, 2);
    assertEquals(0, writerManager.openWriters);
    boolean writeSuccess;

    PartitionKey partitionKey = new PartitionKey(PARTITION_SPEC, ICEBERG_SCHEMA);
    // row partition:: [aaa, true].
    // This is a new partition so a new writer will be created.
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    assertEquals(1, writerManager.openWriters);

    partitionKey.partition(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));
    Map<String, Integer> writerCounts =
        writerManager.destinations.get(windowedDestination).writerCounts;
    // this is our first writer
    assertEquals(1, writerCounts.get(partitionKey.toPath()).intValue());

    // row partition:: [aaa, true].
    // existing partition. use existing writer
    row =
        Row.withSchema(BEAM_SCHEMA)
            .addValues(2, "aaa" + RandomStringUtils.randomAlphanumeric(1000), true)
            .build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    assertEquals(1, writerManager.openWriters);
    // check that we still use our first writer
    assertEquals(1, writerCounts.get(partitionKey.toPath()).intValue());

    // row partition:: [aaa, true].
    // writer has reached max file size. create a new writer
    row = Row.withSchema(BEAM_SCHEMA).addValues(2, "aaabb", true).build();
    writeSuccess = writerManager.write(windowedDestination, row);
    assertTrue(writeSuccess);
    // check that we have opened and are using a second writer
    assertEquals(2, writerCounts.get(partitionKey.toPath()).intValue());
    // check that only one writer is open (we have closed the first writer)
    assertEquals(1, writerManager.openWriters);

    writerManager.close();
    assertEquals(0, writerManager.openWriters);
  }

  @Test
  public void testRequireClosingBeforeFetchingDataFiles() {
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 100, 2);
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    writerManager.write(windowedDestination, row);
    assertEquals(1, writerManager.openWriters);

    assertThrows(IllegalStateException.class, writerManager::getSerializableDataFiles);
  }

  /** DataFile doesn't implement a .equals() method. Check equality manually. */
  private static void checkDataFileEquality(DataFile d1, DataFile d2) {
    assertEquals(d1.path().toString(), d2.path().toString());
    assertEquals(d1.format(), d2.format());
    assertEquals(d1.recordCount(), d2.recordCount());
    assertEquals(d1.partition(), d2.partition());
    assertEquals(d1.specId(), d2.specId());
    assertEquals(d1.keyMetadata(), d2.keyMetadata());
    assertEquals(d1.splitOffsets(), d2.splitOffsets());
    assertEquals(d1.columnSizes(), d2.columnSizes());
    assertEquals(d1.valueCounts(), d2.valueCounts());
    assertEquals(d1.nullValueCounts(), d2.nullValueCounts());
    assertEquals(d1.nanValueCounts(), d2.nanValueCounts());
    assertEquals(d1.equalityFieldIds(), d2.equalityFieldIds());
    assertEquals(d1.fileSequenceNumber(), d2.fileSequenceNumber());
    assertEquals(d1.dataSequenceNumber(), d2.dataSequenceNumber());
    assertEquals(d1.pos(), d2.pos());
  }

  @Test
  public void testSerializableDataFileRoundTripEquality() throws IOException {
    PartitionKey partitionKey = new PartitionKey(PARTITION_SPEC, ICEBERG_SCHEMA);

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "abcdef", true).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2, "abcxyz", true).build();
    // same partition for both records (name_trunc=abc, bool=true)
    partitionKey.partition(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));

    RecordWriter writer =
        new RecordWriter(
            catalogConfig.catalog(),
            windowedDestination.getValue(),
            "test_file_name",
            partitionKey);
    writer.write(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));
    writer.write(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row2));

    writer.close();
    DataFile datafile = writer.getDataFile();
    assertEquals(2L, datafile.recordCount());

    DataFile roundTripDataFile =
        SerializableDataFile.from(datafile, PARTITION_SPEC)
            .createDataFile(ImmutableMap.of(PARTITION_SPEC.specId(), PARTITION_SPEC));

    checkDataFileEquality(datafile, roundTripDataFile);
  }

  /**
   * Users may update the table's spec while a write pipeline is running. Sometimes, this can happen
   * after converting {@link DataFile} to {@link SerializableDataFile}s. When converting back to
   * {@link DataFile} to commit in the {@link AppendFilesToTables} step, we need to make sure to use
   * the same {@link PartitionSpec} it was originally created with.
   *
   * <p>This test checks that we're preserving the right {@link PartitionSpec} when such an update
   * happens.
   */
  @Test
  public void testRecreateSerializableDataAfterUpdatingPartitionSpec() throws IOException {
    PartitionKey partitionKey = new PartitionKey(PARTITION_SPEC, ICEBERG_SCHEMA);

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "abcdef", true).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2, "abcxyz", true).build();
    // same partition for both records (name_trunc=abc, bool=true)
    partitionKey.partition(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));

    // write some rows
    RecordWriter writer =
        new RecordWriter(
            catalogConfig.catalog(),
            windowedDestination.getValue(),
            "test_file_name",
            partitionKey);
    writer.write(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));
    writer.write(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row2));
    writer.close();

    // fetch data file and its serializable version
    DataFile datafile = writer.getDataFile();
    SerializableDataFile serializableDataFile = SerializableDataFile.from(datafile, PARTITION_SPEC);

    assertEquals(2L, datafile.recordCount());
    assertEquals(serializableDataFile.getPartitionSpecId(), datafile.specId());

    // update spec
    Table table =
        catalogConfig.catalog().loadTable(windowedDestination.getValue().getTableIdentifier());
    table.updateSpec().addField("id").removeField("bool").commit();

    Map<Integer, PartitionSpec> updatedSpecs = table.specs();
    DataFile roundTripDataFile = serializableDataFile.createDataFile(updatedSpecs);

    checkDataFileEquality(datafile, roundTripDataFile);
  }

  @Test
  public void testWriterKeepsUpWithUpdatingPartitionSpec() throws IOException {
    Table table =
        catalogConfig.catalog().loadTable(windowedDestination.getValue().getTableIdentifier());
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "abcdef", true).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2, "abcxyz", true).build();

    // write some rows
    RecordWriterManager writer =
        new RecordWriterManager(catalogConfig, "test_prefix", Long.MAX_VALUE, Integer.MAX_VALUE);
    writer.write(windowedDestination, row);
    writer.write(windowedDestination, row2);
    writer.close();
    DataFile dataFile =
        writer
            .getSerializableDataFiles()
            .get(windowedDestination)
            .get(0)
            .createDataFile(table.specs());

    // check data file path contains the correct partition components
    assertEquals(2L, dataFile.recordCount());
    assertEquals(dataFile.specId(), PARTITION_SPEC.specId());
    assertThat(dataFile.path().toString(), containsString("name_trunc=abc"));
    assertThat(dataFile.path().toString(), containsString("bool=true"));

    // table is cached
    assertEquals(1, TableCache.size());

    // update spec
    table.updateSpec().addField("id").removeField("bool").commit();
    // Make the cached table stale to force refreshing its metadata.
    TableCache.markStale(catalogConfig, windowedDestination.getValue().getTableIdentifier());

    // write a second data file
    // should refresh the table and use the new partition spec
    RecordWriterManager writer2 =
        new RecordWriterManager(catalogConfig, "test_prefix_2", Long.MAX_VALUE, Integer.MAX_VALUE);
    writer2.write(windowedDestination, row);
    writer2.write(windowedDestination, row2);
    writer2.close();

    List<SerializableDataFile> serializableDataFiles =
        writer2.getSerializableDataFiles().get(windowedDestination);
    assertEquals(2, serializableDataFiles.size());
    for (SerializableDataFile serializableDataFile : serializableDataFiles) {
      assertEquals(table.spec().specId(), serializableDataFile.getPartitionSpecId());
      dataFile = serializableDataFile.createDataFile(table.specs());
      assertEquals(1L, dataFile.recordCount());
      assertThat(dataFile.path().toString(), containsString("name_trunc=abc"));
      assertThat(
          dataFile.path().toString(), either(containsString("id=1")).or(containsString("id=2")));
    }
  }

  @Test
  public void testIdentityPartitioning() throws IOException {
    Schema primitiveTypeSchema =
        Schema.builder()
            .addBooleanField("bool")
            .addInt32Field("int")
            .addInt64Field("long")
            .addFloatField("float")
            .addDoubleField("double")
            .addStringField("str")
            .addLogicalTypeField("date", SqlTypes.DATE)
            .addLogicalTypeField("time", SqlTypes.TIME)
            .addLogicalTypeField("datetime", SqlTypes.DATETIME)
            .addDateTimeField("datetime_tz")
            .build();
    String timestamp = "2025-01-21T13:18:20.053";
    LocalDateTime localDateTime = LocalDateTime.parse(timestamp);
    Row row =
        Row.withSchema(primitiveTypeSchema)
            .addValues(
                true,
                1,
                1L,
                1.23f,
                4.56,
                "str",
                localDateTime.toLocalDate(),
                localDateTime.toLocalTime(),
                localDateTime,
                DateTime.parse(timestamp))
            .build();
    org.apache.iceberg.Schema icebergSchema =
        IcebergUtils.beamSchemaToIcebergSchema(primitiveTypeSchema);
    PartitionSpec spec =
        PartitionSpec.builderFor(icebergSchema)
            .identity("bool")
            .identity("int")
            .identity("long")
            .identity("float")
            .identity("double")
            .identity("str")
            .identity("date")
            .identity("time")
            .identity("datetime")
            .identity("datetime_tz")
            .build();
    WindowedValue<IcebergDestination> dest =
        getWindowedDestination("identity_partitioning", icebergSchema, spec);

    RecordWriterManager writer =
        new RecordWriterManager(catalogConfig, "test_prefix", Long.MAX_VALUE, Integer.MAX_VALUE);
    writer.write(dest, row);
    writer.close();
    List<SerializableDataFile> files = writer.getSerializableDataFiles().get(dest);
    assertEquals(1, files.size());
    SerializableDataFile dataFile = files.get(0);
    assertEquals(1, dataFile.getRecordCount());
    // build this string: bool=true/int=1/long=1/float=1.0/double=1.0/str=str
    List<String> expectedPartitions = new ArrayList<>();

    for (PartitionField field : spec.fields()) {
      String name = field.name();
      Type type = spec.schema().findType(name);
      Transform<Object, Object> transform = (Transform<Object, Object>) field.transform();
      String val;
      switch (name) {
        case "date":
          LocalDate localDate = checkStateNotNull(row.getValue(name));
          Integer day = Integer.parseInt(String.valueOf(localDate.toEpochDay()));
          val = transform.toHumanString(type, day);
          break;
        case "time":
          LocalTime localTime = checkStateNotNull(row.getValue(name));
          val = transform.toHumanString(type, localTime.toNanoOfDay() / 1000);
          break;
        case "datetime":
          LocalDateTime ldt = checkStateNotNull(row.getValue(name));
          val = transform.toHumanString(type, DateTimeUtil.microsFromTimestamp(ldt));
          break;
        case "datetime_tz":
          ReadableDateTime dt = checkStateNotNull(row.getDateTime(name));
          val = transform.toHumanString(type, dt.getMillis() * 1000);
          break;
        default:
          val = transform.toHumanString(type, checkStateNotNull(row.getValue(name)));
          break;
      }
      expectedPartitions.add(name + "=" + URLEncoder.encode(val, UTF_8.toString()));
    }
    String expectedPartitionPath = String.join("/", expectedPartitions);
    assertEquals(expectedPartitionPath, spec.partitionToPath(dataFile.partition(spec)));
    assertThat(dataFile.getPath(), containsString(expectedPartitionPath));
  }

  @Test
  public void testBucketPartitioning() throws IOException {
    Schema bucketSchema =
        Schema.builder()
            .addInt32Field("int")
            .addInt64Field("long")
            .addStringField("str")
            .addLogicalTypeField("date", SqlTypes.DATE)
            .addLogicalTypeField("time", SqlTypes.TIME)
            .addLogicalTypeField("datetime", SqlTypes.DATETIME)
            .addDateTimeField("datetime_tz")
            .build();

    String timestamp = "2024-10-08T13:18:20.053";
    LocalDateTime localDateTime = LocalDateTime.parse(timestamp);

    Row row =
        Row.withSchema(bucketSchema)
            .addValues(
                1,
                1L,
                "str",
                localDateTime.toLocalDate(),
                localDateTime.toLocalTime(),
                localDateTime,
                DateTime.parse(timestamp))
            .build();
    org.apache.iceberg.Schema icebergSchema = IcebergUtils.beamSchemaToIcebergSchema(bucketSchema);
    PartitionSpec spec =
        PartitionSpec.builderFor(icebergSchema)
            .bucket("int", 2)
            .bucket("long", 2)
            .bucket("str", 2)
            .bucket("date", 2)
            .bucket("time", 2)
            .bucket("datetime", 2)
            .bucket("datetime_tz", 2)
            .build();
    WindowedValue<IcebergDestination> dest =
        getWindowedDestination("bucket_partitioning", icebergSchema, spec);

    RecordWriterManager writer =
        new RecordWriterManager(catalogConfig, "test_prefix", Long.MAX_VALUE, Integer.MAX_VALUE);
    writer.write(dest, row);
    writer.close();
    List<SerializableDataFile> files = writer.getSerializableDataFiles().get(dest);
    assertEquals(1, files.size());
    SerializableDataFile dataFile = files.get(0);
    assertEquals(1, dataFile.getRecordCount());
    String partitionPath = spec.partitionToPath(dataFile.partition(spec));
    for (Schema.Field field : bucketSchema.getFields()) {
      String expectedPartition = field.getName() + "_bucket";
      assertThat(partitionPath, containsString(expectedPartition));
      assertThat(dataFile.getPath(), containsString(expectedPartition));
    }
  }

  @Test
  public void testTimePartitioning() throws IOException {
    Schema timePartitioningSchema =
        Schema.builder()
            .addLogicalTypeField("y_date", SqlTypes.DATE)
            .addLogicalTypeField("y_datetime", SqlTypes.DATETIME)
            .addDateTimeField("y_datetime_tz")
            .addLogicalTypeField("m_date", SqlTypes.DATE)
            .addLogicalTypeField("m_datetime", SqlTypes.DATETIME)
            .addDateTimeField("m_datetime_tz")
            .addLogicalTypeField("d_date", SqlTypes.DATE)
            .addLogicalTypeField("d_datetime", SqlTypes.DATETIME)
            .addDateTimeField("d_datetime_tz")
            .addLogicalTypeField("h_datetime", SqlTypes.DATETIME)
            .addDateTimeField("h_datetime_tz")
            .build();
    org.apache.iceberg.Schema icebergSchema =
        IcebergUtils.beamSchemaToIcebergSchema(timePartitioningSchema);
    PartitionSpec spec =
        PartitionSpec.builderFor(icebergSchema)
            .year("y_date")
            .year("y_datetime")
            .year("y_datetime_tz")
            .month("m_date")
            .month("m_datetime")
            .month("m_datetime_tz")
            .day("d_date")
            .day("d_datetime")
            .day("d_datetime_tz")
            .hour("h_datetime")
            .hour("h_datetime_tz")
            .build();

    WindowedValue<IcebergDestination> dest =
        getWindowedDestination("time_partitioning", icebergSchema, spec);

    String timestamp = "2024-10-08T13:18:20.053";
    LocalDateTime localDateTime = LocalDateTime.parse(timestamp);
    LocalDate localDate = localDateTime.toLocalDate();
    String timestamptz = "2024-10-08T13:18:20.053+03:27";
    DateTime dateTime = DateTime.parse(timestamptz);

    Row row =
        Row.withSchema(timePartitioningSchema)
            .addValues(localDate, localDateTime, dateTime) // year
            .addValues(localDate, localDateTime, dateTime) // month
            .addValues(localDate, localDateTime, dateTime) // day
            .addValues(localDateTime, dateTime) // hour
            .build();

    // write some rows
    RecordWriterManager writer =
        new RecordWriterManager(catalogConfig, "test_prefix", Long.MAX_VALUE, Integer.MAX_VALUE);
    writer.write(dest, row);
    writer.close();
    List<SerializableDataFile> files = writer.getSerializableDataFiles().get(dest);
    assertEquals(1, files.size());
    SerializableDataFile serializableDataFile = files.get(0);
    assertEquals(1, serializableDataFile.getRecordCount());

    int year = localDateTime.getYear();
    int month = localDateTime.getMonthValue();
    int day = localDateTime.getDayOfMonth();
    int hour = localDateTime.getHour();
    List<String> expectedPartitions = new ArrayList<>();
    for (Schema.Field field : timePartitioningSchema.getFields()) {
      String name = field.getName();
      String expected = "";
      if (name.startsWith("y_")) {
        expected = String.format("%s_year=%s", name, year);
      } else if (name.startsWith("m_")) {
        expected = String.format("%s_month=%s-%02d", name, year, month);
      } else if (name.startsWith("d_")) {
        expected = String.format("%s_day=%s-%02d-%02d", name, year, month, day);
      } else if (name.startsWith("h_")) {
        if (name.contains("tz")) {
          hour = dateTime.withZone(DateTimeZone.UTC).getHourOfDay();
        }
        expected = String.format("%s_hour=%s-%02d-%02d-%02d", name, year, month, day, hour);
      }
      expectedPartitions.add(expected);
    }
    String expectedPartition = String.join("/", expectedPartitions);
    DataFile dataFile =
        serializableDataFile.createDataFile(
            catalogConfig.catalog().loadTable(dest.getValue().getTableIdentifier()).specs());
    assertThat(dataFile.path().toString(), containsString(expectedPartition));
    assertEquals(expectedPartition, spec.partitionToPath(dataFile.partition()));
  }

  @Rule public ExpectedException thrown = ExpectedException.none();

  @Test
  public void testWriterExceptionGetsCaught() throws IOException {
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 100, 2);
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "abcdef", true).build();
    PartitionKey partitionKey = new PartitionKey(PARTITION_SPEC, ICEBERG_SCHEMA);
    partitionKey.partition(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));

    writerManager.write(windowedDestination, row);

    RecordWriterManager.DestinationState state =
        writerManager.destinations.get(windowedDestination);
    // replace with a failing record writer
    FailingRecordWriter failingWriter =
        new FailingRecordWriter(
            catalogConfig.catalog(),
            windowedDestination.getValue(),
            "test_failing_writer",
            partitionKey);
    state.writers.put(partitionKey, failingWriter);
    writerManager.write(windowedDestination, row);

    // this tests that we indeed enter the catch block
    thrown.expect(IllegalStateException.class);
    thrown.expectMessage("Encountered 1 failed writer(s)");
    try {
      writerManager.close();
    } catch (IllegalStateException e) {
      // fetch underlying exceptions and validate
      Throwable[] underlyingExceptions = e.getSuppressed();
      assertEquals(1, underlyingExceptions.length);
      for (Throwable t : underlyingExceptions) {
        assertThat(
            t.getMessage(),
            containsString("Encountered an error when closing data writer for table"));
        assertThat(
            t.getMessage(),
            containsString(windowedDestination.getValue().getTableIdentifier().toString()));
        assertThat(t.getMessage(), containsString(failingWriter.path()));
        Throwable realCause = t.getCause();
        assertEquals("I am failing!", realCause.getMessage());
      }

      throw e;
    }
  }

  static class FailingRecordWriter extends RecordWriter {
    FailingRecordWriter(
        Catalog catalog, IcebergDestination destination, String filename, PartitionKey partitionKey)
        throws IOException {
      super(catalog, destination, filename, partitionKey);
    }

    @Override
    public void close() throws IOException {
      throw new IOException("I am failing!");
    }
  }

  @Test
  public void testColumnSpecificMetricsCollection() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("default", "test_column_metrics");
    Table table = warehouse.createTable(tableId, ICEBERG_SCHEMA); // Unpartitioned table
    table
        .updateProperties()
        .set("write.metadata.metrics.column.id", "counts")
        .set("write.metadata.metrics.column.name", "counts")
        .commit();

    IcebergDestination destination =
        IcebergDestination.builder()
            .setTableIdentifier(tableId)
            .setFileFormat(FileFormat.PARQUET)
            .build();
    WindowedValue<IcebergDestination> singleDestination =
        WindowedValues.valueInGlobalWindow(destination);

    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 1000, 3);
    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2, "bbb", false).build();
    Row row3 = Row.withSchema(BEAM_SCHEMA).addValues(3, "ccc", true).build();
    assertTrue("Write operation should succeed", writerManager.write(singleDestination, row1));
    assertTrue("Write operation should succeed", writerManager.write(singleDestination, row2));
    assertTrue("Write operation should succeed", writerManager.write(singleDestination, row3));
    writerManager.close();

    Map<WindowedValue<IcebergDestination>, List<SerializableDataFile>> dataFiles =
        writerManager.getSerializableDataFiles();
    assertFalse("Data files should not be empty", dataFiles.isEmpty());
    assertEquals(
        "Should have exactly one data file for an unpartitioned table", 1, dataFiles.size());

    for (Map.Entry<WindowedValue<IcebergDestination>, List<SerializableDataFile>> entry :
        dataFiles.entrySet()) {
      AppendFiles appendFiles = table.newAppend();
      for (SerializableDataFile dataFile : entry.getValue()) {
        appendFiles.appendFile(dataFile.createDataFile(table.specs()));
      }
      appendFiles.commit();
    }
    table.refresh();

    Snapshot snapshot = table.currentSnapshot();
    assertNotNull("Table should have a snapshot after writing data", snapshot);
    DataFile dataFile = snapshot.addedDataFiles(table.io()).iterator().next();

    Map<Integer, Long> valueCounts = dataFile.valueCounts();
    assertNotNull("Value counts should not be null", valueCounts);
    assertTrue("Value counts should exist for id (column 1)", valueCounts.containsKey(1));
    assertEquals("Value count for id should be 3 in this file", 3L, valueCounts.get(1).longValue());
    assertTrue("Value counts should exist for name (column 2)", valueCounts.containsKey(2));
    assertEquals(
        "Value count for name should be 3 in this file", 3L, valueCounts.get(2).longValue());

    assertNotNull(dataFile.nullValueCounts());
    assertNotNull(dataFile.columnSizes());
    Map<Integer, Long> nullValueCounts = dataFile.nullValueCounts();
    Map<Integer, Long> columnSizes = dataFile.columnSizes();
    for (int i = 1; i <= ICEBERG_SCHEMA.columns().size(); i++) {
      assertTrue(
          "Null value counts should be collected for column " + i, nullValueCounts.containsKey(i));
      assertTrue("Column sizes should be collected for column " + i, columnSizes.containsKey(i));
    }
  }

  @Test
  public void testDefaultMetrics() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("default", "test_default_metrics");
    Table table = warehouse.createTable(tableId, ICEBERG_SCHEMA);
    table.updateProperties().set("write.metadata.metrics.default", "full").commit();

    IcebergDestination destination =
        IcebergDestination.builder()
            .setTableIdentifier(tableId)
            .setFileFormat(FileFormat.PARQUET)
            .build();
    WindowedValue<IcebergDestination> singleDestination =
        WindowedValues.valueInGlobalWindow(destination);

    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_file_name", 1000, 3);
    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2, "bbb", false).build();
    Row row3 = Row.withSchema(BEAM_SCHEMA).addValues(3, "ccc", true).build();
    assertTrue("Write operation should succeed", writerManager.write(singleDestination, row1));
    assertTrue("Write operation should succeed", writerManager.write(singleDestination, row2));
    assertTrue("Write operation should succeed", writerManager.write(singleDestination, row3));
    writerManager.close();

    Map<WindowedValue<IcebergDestination>, List<SerializableDataFile>> dataFiles =
        writerManager.getSerializableDataFiles();
    assertFalse("Data files should not be empty", dataFiles.isEmpty());
    assertEquals(
        "Should have exactly one data file for an unpartitioned table", 1, dataFiles.size());

    for (Map.Entry<WindowedValue<IcebergDestination>, List<SerializableDataFile>> entry :
        dataFiles.entrySet()) {
      AppendFiles appendFiles = table.newAppend();
      for (SerializableDataFile dataFile : entry.getValue()) {
        appendFiles.appendFile(dataFile.createDataFile(table.specs()));
      }
      appendFiles.commit();
    }
    table.refresh();

    Snapshot snapshot = table.currentSnapshot();
    assertNotNull("Table should have a snapshot after writing data", snapshot);
    DataFile dataFile = snapshot.addedDataFiles(table.io()).iterator().next();

    assertNotNull(dataFile.valueCounts());
    assertNotNull(dataFile.nullValueCounts());
    assertNotNull(dataFile.columnSizes());
    assertNotNull(dataFile.lowerBounds());
    assertNotNull(dataFile.upperBounds());

    Map<Integer, Long> valueCounts = dataFile.valueCounts();
    Map<Integer, Long> nullValueCounts = dataFile.nullValueCounts();
    Map<Integer, Long> columnSizes = dataFile.columnSizes();
    Map<Integer, ByteBuffer> lowerBounds = dataFile.lowerBounds();
    Map<Integer, ByteBuffer> upperBounds = dataFile.upperBounds();

    for (int i = 1; i <= ICEBERG_SCHEMA.columns().size(); i++) {
      assertTrue("Value counts should be collected for column " + i, valueCounts.containsKey(i));
      long expectedCount = 3L;
      assertEquals(
          "Value count for column " + i + " should match total values in this file",
          expectedCount,
          valueCounts.get(i).longValue());

      assertTrue(
          "Null value counts should be collected for column " + i, nullValueCounts.containsKey(i));
      assertTrue("Column sizes should be collected for column " + i, columnSizes.containsKey(i));
      assertTrue("Lower bounds should be collected for column " + i, lowerBounds.containsKey(i));
      assertTrue("Upper bounds should be collected for column " + i, upperBounds.containsKey(i));

      ByteBuffer lower = lowerBounds.get(i);
      ByteBuffer upper = upperBounds.get(i);
      assertNotNull("Lower bound for column " + i + " should not be null", lower);
      assertNotNull("Upper bound for column " + i + " should not be null", upper);

      switch (i) {
        case 1:
          Integer lowerId = Conversions.fromByteBuffer(Types.IntegerType.get(), lower);
          Integer upperId = Conversions.fromByteBuffer(Types.IntegerType.get(), upper);
          assertEquals("Lower bound for id should be min value", 1, lowerId.intValue());
          assertEquals("Upper bound for id should be max value", 3, upperId.intValue());
          break;
        case 2:
          CharSequence lowerName = Conversions.fromByteBuffer(Types.StringType.get(), lower);
          CharSequence upperName = Conversions.fromByteBuffer(Types.StringType.get(), upper);
          assertEquals("Lower bound for name should be min value", "aaa", lowerName.toString());
          assertEquals("Upper bound for name should be max value", "ccc", upperName.toString());
          break;
        case 3:
          Boolean lowerBool = Conversions.fromByteBuffer(Types.BooleanType.get(), lower);
          Boolean upperBool = Conversions.fromByteBuffer(Types.BooleanType.get(), upper);
          assertEquals("Lower bound for bool should be min value", false, lowerBool);
          assertEquals("Upper bound for bool should be max value", true, upperBool);
          break;
        default:
          throw new IllegalStateException("Unexpected column index: " + i);
      }
    }
  }

  @Test
  public void testRecordWriterDoesNotCloseSharedFileIO() throws IOException {
    TableIdentifier tableId =
        TableIdentifier.of(
            "default",
            "table_"
                + testName.getMethodName()
                + "_"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table table = warehouse.createTable(tableId, ICEBERG_SCHEMA);

    CloseTrackingFileIO trackingFileIO = new CloseTrackingFileIO(table.io());
    Table spyTable = Mockito.spy(table);
    Mockito.doReturn(trackingFileIO).when(spyTable).io();

    PartitionKey partitionKey = new PartitionKey(spyTable.spec(), spyTable.schema());
    RecordWriter writer =
        new RecordWriter(spyTable, FileFormat.PARQUET, "file.parquet", partitionKey);

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();

    writer.write(IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row));
    writer.close();

    // RecordWriter must NOT close FileIO — it may be a shared instance.
    assertFalse("RecordWriter.close() must not close the shared FileIO", trackingFileIO.closed);
  }

  /**
   * Verifies that when multiple writers share the same FileIO, closing any writer does not close
   * the shared FileIO — that is the responsibility of RecordWriterManager.close().
   */
  @Test
  public void testMultipleWritersSharingFileIOSurviveBatchClose() throws IOException {
    // Create two tables that share the same FileIO (simulating dynamic destinations
    // backed by the same catalog)
    TableIdentifier tableId1 =
        TableIdentifier.of(
            "default",
            "table_batch_close_a_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    TableIdentifier tableId2 =
        TableIdentifier.of(
            "default",
            "table_batch_close_b_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table table1 = warehouse.createTable(tableId1, ICEBERG_SCHEMA);
    Table table2 = warehouse.createTable(tableId2, ICEBERG_SCHEMA);

    // Both tables share the same CloseTrackingFileIO — mirrors how some catalogs
    // return a shared FileIO instance across tables
    CloseTrackingFileIO sharedFileIO = new CloseTrackingFileIO(table1.io());
    Table spyTable1 = Mockito.spy(table1);
    Table spyTable2 = Mockito.spy(table2);
    Mockito.doReturn(sharedFileIO).when(spyTable1).io();
    Mockito.doReturn(sharedFileIO).when(spyTable2).io();

    PartitionKey pk1 = new PartitionKey(spyTable1.spec(), spyTable1.schema());
    PartitionKey pk2 = new PartitionKey(spyTable2.spec(), spyTable2.schema());

    RecordWriter writer1 = new RecordWriter(spyTable1, FileFormat.PARQUET, "file1.parquet", pk1);
    RecordWriter writer2 = new RecordWriter(spyTable2, FileFormat.PARQUET, "file2.parquet", pk2);

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    Record record = IcebergUtils.beamRowToIcebergRecord(ICEBERG_SCHEMA, row);

    writer1.write(record);
    writer2.write(record);

    writer1.close();
    assertFalse("FileIO must remain open between batch writer closes", sharedFileIO.closed);

    writer2.close();
    assertFalse("FileIO must remain open after all writers close", sharedFileIO.closed);

    // Both writers produced valid data files
    assertNotNull(writer1.getDataFile());
    assertNotNull(writer2.getDataFile());
  }

  /**
   * Verifies that RecordWriterManager.close() flushes data files from multiple destinations and
   * closes the shared FileIO.
   */
  @Test
  public void testRecordWriterManagerDoesNotCloseSharedFileIO() throws IOException {
    String tableName1 =
        "table_mgr_io_a_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6);
    String tableName2 =
        "table_mgr_io_b_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6);
    TableIdentifier tableId1 = TableIdentifier.of("default", tableName1);
    TableIdentifier tableId2 = TableIdentifier.of("default", tableName2);

    Table realTable1 = warehouse.createTable(tableId1, ICEBERG_SCHEMA);
    Table realTable2 = warehouse.createTable(tableId2, ICEBERG_SCHEMA);

    CloseTrackingFileIO sharedTrackingIO = new CloseTrackingFileIO(realTable1.io());
    Table spyTable1 = Mockito.spy(realTable1);
    Table spyTable2 = Mockito.spy(realTable2);
    Mockito.doReturn(sharedTrackingIO).when(spyTable1).io();
    Mockito.doReturn(sharedTrackingIO).when(spyTable2).io();

    Catalog spyCatalog = Mockito.spy(catalogConfig.catalog());
    Mockito.doReturn(spyTable1).when(spyCatalog).loadTable(tableId1);
    Mockito.doReturn(spyTable2).when(spyCatalog).loadTable(tableId2);

    WindowedValue<IcebergDestination> dest1 = getWindowedDestination(tableName1, null);
    WindowedValue<IcebergDestination> dest2 = getWindowedDestination(tableName2, null);

    IcebergCatalogConfig spyCatalogConfig = mockCatalogConfigFor(spyCatalog);
    RecordWriterManager writerManager =
        new RecordWriterManager(spyCatalogConfig, "test_file_name", 1000, 3);

    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    assertTrue(writerManager.write(dest1, row));
    assertTrue(writerManager.write(dest2, row));
    assertEquals(2, writerManager.openWriters);

    writerManager.close();

    Map<WindowedValue<IcebergDestination>, List<SerializableDataFile>> dataFiles =
        writerManager.getSerializableDataFiles();
    assertTrue("Should have data files for dest1", dataFiles.containsKey(dest1));
    assertTrue("Should have data files for dest2", dataFiles.containsKey(dest2));
    assertFalse(
        "Shared FileIO should NOT be closed by RecordWriterManager", sharedTrackingIO.closed);
  }

  private static final class CloseTrackingFileIO implements FileIO {
    private final FileIO delegate;
    volatile boolean closed = false;

    CloseTrackingFileIO(FileIO delegate) {
      this.delegate = delegate;
    }

    @Override
    public InputFile newInputFile(String path) {
      return delegate.newInputFile(path);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      OutputFile underlying = delegate.newOutputFile(path);
      return new CloseAwareOutputFile(underlying, this);
    }

    @Override
    public void deleteFile(String path) {
      delegate.deleteFile(path);
    }

    @Override
    public Map<String, String> properties() {
      return delegate.properties();
    }

    @Override
    public void close() {
      closed = true;
      delegate.close();
    }
  }

  private static final class CloseAwareOutputFile implements OutputFile {
    private final OutputFile delegate;
    private final CloseTrackingFileIO io;

    CloseAwareOutputFile(OutputFile delegate, CloseTrackingFileIO io) {
      this.delegate = delegate;
      this.io = io;
    }

    @Override
    public PositionOutputStream create() {
      if (io.closed) {
        throw new IllegalStateException("Connection pool shut down");
      }
      return delegate.create();
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      if (io.closed) {
        throw new IllegalStateException("Connection pool shut down");
      }
      return delegate.createOrOverwrite();
    }

    @Override
    public String location() {
      return delegate.location();
    }

    @Override
    public InputFile toInputFile() {
      return delegate.toInputFile();
    }
  }

  @Test
  public void testGetOrCreateTable_refreshLogic() {
    Table mockTable = mock(Table.class);
    TableIdentifier identifier = TableIdentifier.of("db", "table");
    IcebergDestination destination =
        IcebergDestination.builder()
            .setTableIdentifier(identifier)
            .setFileFormat(FileFormat.PARQUET)
            .setTableCreateConfig(
                IcebergTableCreateConfig.builder()
                    .setPartitionFields(null)
                    .setSchema(BEAM_SCHEMA)
                    .build())
            .build();
    // The schema is only used if the table is created, so a null is fine for this
    // test.
    Schema beamSchema = null;

    IcebergCatalogConfig mockCatalogConfig = mock(IcebergCatalogConfig.class);
    RecordWriterManager writer = new RecordWriterManager(mockCatalogConfig, "p", 1L, 1);

    // Clean up cache before test
    TableCache.invalidateAll();

    // --- 1. Test the fast path (entry is not stale) ---
    Instant freshTimestamp = Instant.now().minus(Duration.ofMinutes(1));
    TableCache.put(mockCatalogConfig, identifier, mockTable, freshTimestamp);

    // Access the table
    writer.getOrCreateTable(destination, beamSchema);

    // Verify that refresh() was NOT called because the entry is fresh.
    verify(mockTable, never()).refresh();

    // --- 2. Test the stale path (entry is stale) ---
    Instant staleTimestamp = Instant.now().minus(Duration.ofMinutes(5));
    TableCache.put(mockCatalogConfig, identifier, mockTable, staleTimestamp);

    // Access the table again
    writer.getOrCreateTable(destination, beamSchema);

    // Verify that refresh() WAS called exactly once because the entry was stale.
    verify(mockTable, times(1)).refresh();
  }

  /**
   * Verifies that the shared FileIO survives across multiple bundles. This is the core regression
   * test: if RecordWriterManager.close() closed the FileIO, the second bundle would fail with
   * "Connection pool shut down".
   */
  @Test
  public void testFileIOSurvivesAcrossBundles() throws IOException {
    String tableName =
        "table_survive_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6);
    TableIdentifier tableId = TableIdentifier.of("default", tableName);

    Table realTable = warehouse.createTable(tableId, ICEBERG_SCHEMA);

    CloseTrackingFileIO sharedIO = new CloseTrackingFileIO(realTable.io());
    Table spyTable = Mockito.spy(realTable);
    Mockito.doReturn(sharedIO).when(spyTable).io();

    Catalog spyCatalog = Mockito.spy(catalogConfig.catalog());
    Mockito.doReturn(spyTable).when(spyCatalog).loadTable(tableId);

    WindowedValue<IcebergDestination> dest = getWindowedDestination(tableName, null);
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    IcebergCatalogConfig spyCatalogConfig = mockCatalogConfigFor(spyCatalog);

    // Bundle 1: write and close
    RecordWriterManager bundle1 = new RecordWriterManager(spyCatalogConfig, "file_b1", 1000, 3);
    assertTrue(bundle1.write(dest, row));
    bundle1.close();
    assertFalse("FileIO must survive after bundle 1 close", sharedIO.closed);
    assertTrue(
        "Bundle 1 should produce data files", bundle1.getSerializableDataFiles().containsKey(dest));

    // Bundle 2: write and close using the same catalog (simulates DoFn reuse)
    RecordWriterManager bundle2 = new RecordWriterManager(spyCatalogConfig, "file_b2", 1000, 3);
    assertTrue(bundle2.write(dest, row));
    bundle2.close();
    assertFalse("FileIO must survive after bundle 2 close", sharedIO.closed);
    assertTrue(
        "Bundle 2 should produce data files", bundle2.getSerializableDataFiles().containsKey(dest));
  }

  @Test
  public void testWritePropertiesAppliedToParquetFiles() throws IOException {
    Schema bloomSchema =
        Schema.builder().addInt32Field("colWithBf").addInt32Field("colWithoutBf").build();
    org.apache.iceberg.Schema icebergBloomSchema =
        IcebergUtils.beamSchemaToIcebergSchema(bloomSchema);

    TableIdentifier tableId = TableIdentifier.of("default", "test_write_properties");
    warehouse.createTable(tableId, icebergBloomSchema);

    Map<String, String> writeProperties =
        ImmutableMap.of(
            "write.parquet.bloom-filter-enabled.column.colWithBf", "true",
            "write.parquet.bloom-filter-enabled.column.colWithoutBf", "false");

    IcebergDestination destination =
        IcebergDestination.builder()
            .setTableIdentifier(tableId)
            .setFileFormat(FileFormat.PARQUET)
            .build();
    WindowedValue<IcebergDestination> dest = WindowedValues.valueInGlobalWindow(destination);

    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_bloom", Long.MAX_VALUE, 3, writeProperties);
    for (int i = 0; i < 10; i++) {
      Row row = Row.withSchema(bloomSchema).addValues(i, 100 + i).build();
      assertTrue(writerManager.write(dest, row));
    }
    writerManager.close();

    List<SerializableDataFile> dataFiles = writerManager.getSerializableDataFiles().get(dest);
    assertEquals(1, dataFiles.size());

    String dataFilePath = dataFiles.get(0).getPath();
    assertNotNull(dataFilePath);

    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(dataFilePath), new Configuration()))) {
      List<BlockMetaData> blocks = reader.getFooter().getBlocks();
      assertFalse("Parquet file should have at least one row group", blocks.isEmpty());

      for (int i = 0; i < blocks.size(); i++) {
        BlockMetaData block = blocks.get(i);
        assertEquals("Each row group should have 2 columns", 2, block.getColumns().size());

        for (ColumnChunkMetaData col : block.getColumns()) {
          boolean hasBloomFilter = col.getBloomFilterOffset() > 0;
          String colName = col.getPath().toDotString();
          if (colName.equals("colWithBf")) {
            assertTrue(
                "Column 'colWithBf' in row group " + i + " should have a bloom filter",
                hasBloomFilter);
          } else if (colName.equals("colWithoutBf")) {
            assertFalse(
                "Column 'colWithoutBf' in row group " + i + " should not have a bloom filter",
                hasBloomFilter);
          }
        }
      }
    }
  }

  @Test
  public void testGetOrCreateTableWithSideInputHit() {
    TableIdentifier tableId = TableIdentifier.of("default", "test_side_input_hit");
    Table realTable = warehouse.createTable(tableId, ICEBERG_SCHEMA);
    SerializableTableSpec spec = TestFixtures.tableSpec(tableId, realTable);
    String tableIdString = IcebergUtils.tableIdentifierToString(tableId);

    Catalog mockCatalog = mock(Catalog.class);
    IcebergCatalogConfig mockCatalogConfig = mockCatalogConfigFor(mockCatalog);

    IcebergDestination destination =
        IcebergDestination.builder()
            .setFileFormat(FileFormat.PARQUET)
            .setTableIdentifier(tableId)
            .build();

    Map<String, SerializableTableSpec> sideInputs = ImmutableMap.of(tableIdString, spec);
    RecordWriterManager writerManager =
        new RecordWriterManager(mockCatalogConfig, "test_prefix", 1024L, 1, null, sideInputs);

    Table resolvedTable = writerManager.getOrCreateTable(destination, BEAM_SCHEMA);
    assertTrue(resolvedTable instanceof SideInputTable);
    assertEquals(spec, ((SideInputTable) resolvedTable).getTableSpec());

    // Verify catalog.loadTable was NEVER called
    verify(mockCatalog, never()).loadTable(Mockito.any());
  }

  @Test
  public void testGetOrCreateTableWithSideInputMissFallsBackToTableCache() {
    TableIdentifier tableId = TableIdentifier.of("default", "test_side_input_miss");
    Table realTable = warehouse.createTable(tableId, ICEBERG_SCHEMA);
    TableIdentifier otherId = TableIdentifier.of("default", "test_other_table");
    SerializableTableSpec otherSpec = TestFixtures.tableSpec(otherId, realTable);

    IcebergDestination destination =
        IcebergDestination.builder()
            .setFileFormat(FileFormat.PARQUET)
            .setTableIdentifier(tableId)
            .build();

    Map<String, SerializableTableSpec> sideInputs =
        ImmutableMap.of(IcebergUtils.tableIdentifierToString(otherId), otherSpec);
    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_prefix", 1024L, 1, null, sideInputs);

    Table resolvedTable = writerManager.getOrCreateTable(destination, BEAM_SCHEMA);
    assertNotNull(resolvedTable);
    assertFalse(resolvedTable instanceof SideInputTable);
    assertEquals(realTable.location(), resolvedTable.location());
  }

  @Test
  public void testGetOrCreateTableWithNullSideInputMapFallsBack() {
    TableIdentifier tableId = TableIdentifier.of("default", "test_null_side_input");
    Table realTable = warehouse.createTable(tableId, ICEBERG_SCHEMA);

    IcebergDestination destination =
        IcebergDestination.builder()
            .setFileFormat(FileFormat.PARQUET)
            .setTableIdentifier(tableId)
            .build();

    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "test_prefix", 1024L, 1);

    Table resolvedTable = writerManager.getOrCreateTable(destination, BEAM_SCHEMA, null);
    assertNotNull(resolvedTable);
    assertFalse(resolvedTable instanceof SideInputTable);
    assertEquals(realTable.location(), resolvedTable.location());
  }

  @Test
  public void testWriteWithSideInputTableProducesValidDataFiles() throws Exception {
    TableIdentifier tableId = TableIdentifier.of("default", "test_side_input_write");
    Table realTable = warehouse.createTable(tableId, ICEBERG_SCHEMA);
    SerializableTableSpec spec = TestFixtures.tableSpec(tableId, realTable);
    String tableIdString = IcebergUtils.tableIdentifierToString(tableId);

    IcebergDestination destination =
        IcebergDestination.builder()
            .setFileFormat(FileFormat.PARQUET)
            .setTableIdentifier(tableId)
            .build();
    WindowedValue<IcebergDestination> dest = WindowedValues.valueInGlobalWindow(destination);

    Map<String, SerializableTableSpec> sideInputs = ImmutableMap.of(tableIdString, spec);
    RecordWriterManager writerManager =
        new RecordWriterManager(
            catalogConfig, "test_side_input", Long.MAX_VALUE, 5, null, sideInputs);

    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1, "alice", true).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2, "bob", false).build();

    assertTrue(writerManager.write(dest, row1));
    assertTrue(writerManager.write(dest, row2));
    writerManager.close();

    List<SerializableDataFile> dataFiles = writerManager.getSerializableDataFiles().get(dest);
    assertNotNull(dataFiles);
    assertEquals(1, dataFiles.size());
    assertEquals(2L, dataFiles.get(0).getRecordCount());
  }

  @Test
  public void testParquetAndAvroEquivalenceWithOppositeTableDefault() throws IOException {
    Schema nestedSchema = Schema.builder().addNullableStringField("tag").build();
    Schema richSchema =
        Schema.builder()
            .addInt32Field("id")
            .addNullableStringField("name")
            .addLogicalTypeField("date", SqlTypes.DATE)
            .addField("nested", Schema.FieldType.row(nestedSchema).withNullable(true))
            .addArrayField("tags", Schema.FieldType.STRING)
            .addMapField("attrs", Schema.FieldType.STRING, Schema.FieldType.INT32)
            .build();
    org.apache.iceberg.Schema icebergRichSchema =
        IcebergUtils.beamSchemaToIcebergSchema(richSchema);
    PartitionSpec partitionedSpec =
        PartitionSpec.builderFor(icebergRichSchema).identity("date").build();
    SortOrder sortOrder = SortOrder.builderFor(icebergRichSchema).desc("id").build();

    Row row1 =
        Row.withSchema(richSchema)
            .addValues(
                1,
                "alpha_0123456789_long_string",
                LocalDate.of(2026, 1, 15),
                Row.withSchema(nestedSchema).addValue("t1").build(),
                Arrays.asList("a", "b"),
                ImmutableMap.of("k1", 10))
            .build();
    Row row2 =
        Row.withSchema(richSchema)
            .addValues(
                2,
                null,
                LocalDate.of(2026, 1, 15),
                null,
                Collections.singletonList("c"),
                ImmutableMap.of("k2", 20))
            .build();
    List<Record> expectedRecords =
        ImmutableList.of(
            IcebergUtils.beamRowToIcebergRecord(icebergRichSchema, row1),
            IcebergUtils.beamRowToIcebergRecord(icebergRichSchema, row2));

    for (FileFormat targetFormat : Arrays.asList(FileFormat.PARQUET, FileFormat.AVRO)) {
      String oppositeDefault = targetFormat == FileFormat.PARQUET ? "avro" : "parquet";
      for (boolean partitioned : Arrays.asList(false, true)) {
        TableIdentifier tableId =
            TableIdentifier.of(
                "default",
                String.format(
                    "equiv_%s_%s_%s",
                    targetFormat.name().toLowerCase(Locale.ROOT),
                    partitioned ? "part" : "unpart",
                    UUID.randomUUID().toString().replace("-", "").substring(0, 6)));
        PartitionSpec spec = partitioned ? partitionedSpec : PartitionSpec.unpartitioned();
        Table table =
            catalogConfig
                .catalog()
                .buildTable(tableId, icebergRichSchema)
                .withPartitionSpec(spec)
                .withSortOrder(sortOrder)
                .withProperty(TableProperties.DEFAULT_FILE_FORMAT, oppositeDefault)
                .withProperty(TableProperties.DEFAULT_WRITE_METRICS_MODE, "full")
                .create();

        PartitionKey partitionKey = new PartitionKey(spec, icebergRichSchema);
        if (partitioned) {
          partitionKey.partition(
              new InternalRecordWrapper(icebergRichSchema.asStruct()).wrap(expectedRecords.get(0)));
        }

        RecordWriter writer =
            new RecordWriter(table, targetFormat, "equiv_file", partitionKey, null);
        for (Record record : expectedRecords) {
          writer.write(record);
        }
        writer.close();

        DataFile dataFile = writer.getDataFile();
        assertEquals(targetFormat, dataFile.format());
        assertTrue(
            "Expected file extension for " + targetFormat + " in " + dataFile.location(),
            dataFile.location().endsWith("." + targetFormat.name().toLowerCase(Locale.ROOT)));
        assertEquals(
            "Appended DataFile must report unsorted before serialization",
            SortOrder.unsorted().orderId(),
            checkStateNotNull(dataFile.sortOrderId()).intValue());
        assertEquals(2L, dataFile.recordCount());
        assertEquals(spec.specId(), dataFile.specId());
        assertTrue(dataFile.fileSizeInBytes() > 0L);

        SerializableDataFile serializable = SerializableDataFile.from(dataFile, spec);
        DataFile roundTripped = serializable.createDataFile(table.specs());
        checkDataFileEquality(dataFile, roundTripped);
        assertEquals(dataFile.fileSizeInBytes(), roundTripped.fileSizeInBytes());
        assertEquals(dataFile.lowerBounds(), roundTripped.lowerBounds());
        assertEquals(dataFile.upperBounds(), roundTripped.upperBounds());
        if (targetFormat == FileFormat.PARQUET) {
          assertEquals(
              "alpha_0123456789_long_string",
              Conversions.fromByteBuffer(
                      Types.StringType.get(), checkStateNotNull(dataFile.upperBounds()).get(2))
                  .toString());
        }

        table.newAppend().appendFile(roundTripped).commit();
        table.refresh();
        List<Record> actualRecords = ImmutableList.copyOf(IcebergGenerics.read(table).build());
        assertThat(actualRecords, containsInAnyOrder(expectedRecords.toArray()));
      }
    }
  }

  @Test
  public void testAvroRespectsMaxFileSize() throws IOException {
    TableIdentifier tableId =
        TableIdentifier.of(
            "default",
            "avro_roll_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    warehouse.createTable(tableId, ICEBERG_SCHEMA, PARTITION_SPEC);

    WindowedValue<IcebergDestination> avroDest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setTableIdentifier(tableId)
                .setFileFormat(FileFormat.AVRO)
                .build());

    RecordWriterManager writerManager =
        new RecordWriterManager(catalogConfig, "avro_file", 1000, 2);
    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build();
    Row row2 =
        Row.withSchema(BEAM_SCHEMA)
            .addValues(2, "aaa" + RandomStringUtils.randomAlphanumeric(70_000), true)
            .build();
    Row row3 = Row.withSchema(BEAM_SCHEMA).addValues(3, "aaabb", true).build();

    assertTrue(writerManager.write(avroDest, row1));
    assertTrue(writerManager.write(avroDest, row2));
    assertTrue(writerManager.write(avroDest, row3));
    writerManager.close();

    List<SerializableDataFile> files = writerManager.getSerializableDataFiles().get(avroDest);
    assertNotNull(files);
    assertEquals(2, files.size());
    assertEquals(FileFormat.AVRO.name(), files.get(0).getFileFormat());
    assertEquals(FileFormat.AVRO.name(), files.get(1).getFileFormat());
  }

  @Test
  public void testWritePropertiesOverrideTablePropertiesForParquetAndAreIgnoredForAvro()
      throws IOException {
    Schema bloomSchema =
        Schema.builder().addInt32Field("colWithBf").addInt32Field("colWithoutBf").build();
    org.apache.iceberg.Schema icebergBloomSchema =
        IcebergUtils.beamSchemaToIcebergSchema(bloomSchema);

    TableIdentifier parquetTableId =
        TableIdentifier.of(
            "default",
            "parquet_override_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table parquetTable = warehouse.createTable(parquetTableId, icebergBloomSchema);
    parquetTable
        .updateProperties()
        .set("write.parquet.bloom-filter-enabled.column.colWithBf", "false")
        .set("write.parquet.bloom-filter-enabled.column.colWithoutBf", "true")
        .commit();

    Map<String, String> parquetWriteProperties =
        ImmutableMap.of(
            "write.parquet.bloom-filter-enabled.column.colWithBf", "true",
            "write.parquet.bloom-filter-enabled.column.colWithoutBf", "false");
    WindowedValue<IcebergDestination> parquetDest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setTableIdentifier(parquetTableId)
                .setFileFormat(FileFormat.PARQUET)
                .build());

    RecordWriterManager parquetManager =
        new RecordWriterManager(
            catalogConfig, "parquet_override", Long.MAX_VALUE, 2, parquetWriteProperties);
    for (int i = 0; i < 10; i++) {
      assertTrue(
          parquetManager.write(
              parquetDest, Row.withSchema(bloomSchema).addValues(i, 100 + i).build()));
    }
    parquetManager.close();

    String parquetPath =
        checkStateNotNull(
            parquetManager.getSerializableDataFiles().get(parquetDest).get(0).getPath());
    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(parquetPath), new Configuration()))) {
      List<BlockMetaData> blocks = reader.getFooter().getBlocks();
      assertFalse("Parquet file should have at least one row group", blocks.isEmpty());
      for (BlockMetaData block : blocks) {
        assertEquals("Each row group should have 2 columns", 2, block.getColumns().size());
        for (ColumnChunkMetaData col : block.getColumns()) {
          String colName = col.getPath().toDotString();
          if (colName.equals("colWithBf")) {
            assertTrue(col.getBloomFilterOffset() > 0);
          } else if (colName.equals("colWithoutBf")) {
            assertFalse(col.getBloomFilterOffset() > 0);
          }
        }
      }
    }

    TableIdentifier avroTableId =
        TableIdentifier.of(
            "default",
            "avro_props_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table avroTable = warehouse.createTable(avroTableId, ICEBERG_SCHEMA);
    avroTable.updateProperties().set(TableProperties.AVRO_COMPRESSION, "zstd").commit();

    WindowedValue<IcebergDestination> avroDest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setTableIdentifier(avroTableId)
                .setFileFormat(FileFormat.AVRO)
                .build());

    RecordWriterManager avroManager =
        new RecordWriterManager(
            catalogConfig,
            "avro_props",
            Long.MAX_VALUE,
            2,
            ImmutableMap.of(TableProperties.AVRO_COMPRESSION, "not_a_real_codec"));
    assertTrue(
        avroManager.write(avroDest, Row.withSchema(BEAM_SCHEMA).addValues(1, "aaa", true).build()));
    avroManager.close();

    String avroPath =
        checkStateNotNull(avroManager.getSerializableDataFiles().get(avroDest).get(0).getPath());
    try (DataFileReader<Object> avroReader =
        new DataFileReader<>(new File(URI.create(avroPath)), new GenericDatumReader<>())) {
      assertEquals("zstandard", avroReader.getMetaString("avro.codec"));
    }
  }

  @Test
  public void testParquetSkipsVariantPropertiesAndWritesEagerly() throws IOException {
    Schema bloomSchema =
        Schema.builder().addInt32Field("colWithBf").addInt32Field("colWithoutBf").build();
    org.apache.iceberg.Schema icebergBloomSchema =
        IcebergUtils.beamSchemaToIcebergSchema(bloomSchema);
    TableIdentifier badBufferTableId =
        TableIdentifier.of(
            "default",
            "variant_buf_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table badBufferTable = warehouse.createTable(badBufferTableId, icebergBloomSchema);
    badBufferTable
        .updateProperties()
        .set(TableProperties.PARQUET_VARIANT_BUFFER_SIZE, "not-an-int")
        .commit();

    Map<String, String> writeProps =
        ImmutableMap.of(
            TableProperties.PARQUET_VARIANT_BUFFER_SIZE,
            "also-not-an-int",
            "write.parquet.bloom-filter-enabled.column.colWithBf",
            "true");
    WindowedValue<IcebergDestination> bloomDest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setTableIdentifier(badBufferTableId)
                .setFileFormat(FileFormat.PARQUET)
                .build());
    RecordWriterManager manager =
        new RecordWriterManager(catalogConfig, "variant_buf", Long.MAX_VALUE, 2, writeProps);
    for (int i = 0; i < 5; i++) {
      assertTrue(
          manager.write(bloomDest, Row.withSchema(bloomSchema).addValues(i, 10 + i).build()));
    }
    manager.close();

    String parquetPath =
        checkStateNotNull(manager.getSerializableDataFiles().get(bloomDest).get(0).getPath());
    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(parquetPath), new Configuration()))) {
      ColumnChunkMetaData colWithBf =
          reader.getFooter().getBlocks().get(0).getColumns().stream()
              .filter(c -> c.getPath().toDotString().equals("colWithBf"))
              .findFirst()
              .orElseThrow(AssertionError::new);
      assertTrue(colWithBf.getBloomFilterOffset() > 0);
    }

    org.apache.iceberg.Schema variantSchema =
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "doc", Types.VariantType.get()));
    TableIdentifier variantTableId =
        TableIdentifier.of(
            "default",
            "variant_nullable_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table variantTable =
        catalogConfig
            .catalog()
            .buildTable(variantTableId, variantSchema)
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .withProperty(TableProperties.PARQUET_SHRED_VARIANTS, "true")
            .withProperty(TableProperties.PARQUET_VARIANT_BUFFER_SIZE, "100")
            .create();

    PartitionKey pk = new PartitionKey(variantTable.spec(), variantTable.schema());
    RecordWriter writer =
        new RecordWriter(
            variantTable,
            FileFormat.PARQUET,
            "variant_eager",
            pk,
            ImmutableMap.of(TableProperties.PARQUET_SHRED_VARIANTS, "true"));
    GenericRecord record = GenericRecord.create(variantSchema);
    record.setField("id", 7);
    record.setField("doc", null);
    writer.write(record);
    assertTrue(
        "Parquet writer must not buffer rows behind BufferedFileAppender",
        writer.bytesWritten() > 0L);
    writer.close();

    DataFile dataFile = writer.getDataFile();
    variantTable.newAppend().appendFile(dataFile).commit();
    variantTable.refresh();
    List<Record> readBack = ImmutableList.copyOf(IcebergGenerics.read(variantTable).build());
    assertEquals(1, readBack.size());
    assertEquals(7, readBack.get(0).getField("id"));
    assertNull(readBack.get(0).getField("doc"));
  }

  @Test
  public void testRejectsUnsupportedAndUnknownFileFormats() throws IOException {
    TableIdentifier tableId =
        TableIdentifier.of(
            "default",
            "bad_format_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table table = warehouse.createTable(tableId, ICEBERG_SCHEMA);
    PartitionKey partitionKey = new PartitionKey(table.spec(), table.schema());

    UnsupportedOperationException orcError =
        assertThrows(
            UnsupportedOperationException.class,
            () -> new RecordWriter(table, FileFormat.ORC, "bad_orc", partitionKey));
    assertEquals("ORC file format not currently supported.", orcError.getMessage());

    for (FileFormat unknown : Arrays.asList(FileFormat.PUFFIN, FileFormat.METADATA)) {
      RuntimeException error =
          assertThrows(
              RuntimeException.class,
              () -> new RecordWriter(table, unknown, "bad_" + unknown.name(), partitionKey));
      assertEquals("Unknown File Format: " + unknown, error.getMessage());
    }
  }

  @Test
  public void testInvalidDeleteFormatDefaultDoesNotBreakAppend() throws IOException {
    for (FileFormat format : Arrays.asList(FileFormat.PARQUET, FileFormat.AVRO)) {
      TableIdentifier tableId =
          TableIdentifier.of(
              "default",
              "bad_del_"
                  + format.name().toLowerCase(Locale.ROOT)
                  + "_"
                  + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
      Table table =
          catalogConfig
              .catalog()
              .buildTable(tableId, ICEBERG_SCHEMA)
              .withProperty(TableProperties.DELETE_DEFAULT_FILE_FORMAT, "bogus_delete_format")
              .create();
      PartitionKey pk = new PartitionKey(table.spec(), table.schema());
      RecordWriter writer = new RecordWriter(table, format, "append_file", pk);
      writer.write(
          IcebergUtils.beamRowToIcebergRecord(
              ICEBERG_SCHEMA, Row.withSchema(BEAM_SCHEMA).addValues(1, "ok", true).build()));
      writer.close();
      assertEquals(1L, writer.getDataFile().recordCount());
      assertEquals(format, writer.getDataFile().format());
    }
  }

  @Test
  public void testRecordWriterOpenFailurePreservesContextAndPublishesNothing() {
    TableIdentifier tableId =
        TableIdentifier.of(
            "default",
            "open_fail_" + UUID.randomUUID().toString().replace("-", "").substring(0, 6));
    Table realTable = warehouse.createTable(tableId, ICEBERG_SCHEMA, PARTITION_SPEC);

    FileIO failingOpenIo =
        new FileIO() {
          @Override
          public InputFile newInputFile(String path) {
            return realTable.io().newInputFile(path);
          }

          @Override
          public OutputFile newOutputFile(String path) {
            OutputFile delegate = realTable.io().newOutputFile(path);
            return new OutputFile() {
              @Override
              public PositionOutputStream create() {
                throw new AssertionError("Expected createOrOverwrite()");
              }

              @Override
              public PositionOutputStream createOrOverwrite() {
                return new PositionOutputStream() {
                  @Override
                  public long getPos() {
                    return 0;
                  }

                  @Override
                  public void write(int b) throws IOException {
                    throw new IOException("boom on open");
                  }

                  @Override
                  public void write(byte[] b, int off, int len) throws IOException {
                    throw new IOException("boom on open");
                  }
                };
              }

              @Override
              public String location() {
                return delegate.location();
              }

              @Override
              public InputFile toInputFile() {
                return delegate.toInputFile();
              }
            };
          }

          @Override
          public void deleteFile(String path) {
            realTable.io().deleteFile(path);
          }
        };

    Table spyTable = Mockito.spy(realTable);
    Mockito.doReturn(failingOpenIo).when(spyTable).io();
    Catalog spyCatalog = Mockito.spy(catalogConfig.catalog());
    Mockito.doReturn(spyTable).when(spyCatalog).loadTable(tableId);

    WindowedValue<IcebergDestination> avroDest =
        WindowedValues.valueInGlobalWindow(
            IcebergDestination.builder()
                .setTableIdentifier(tableId)
                .setFileFormat(FileFormat.AVRO)
                .build());

    RecordWriterManager manager =
        new RecordWriterManager(mockCatalogConfigFor(spyCatalog), "fail_open", 1000, 3);
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1, "abcdef", true).build();

    RuntimeException error =
        assertThrows(RuntimeException.class, () -> manager.write(avroDest, row));
    assertThat(
        error.getMessage(),
        containsString("Encountered an error when creating a RecordWriter for table"));
    assertThat(error.getMessage(), containsString(tableId.toString()));
    assertTrue(error.getCause() instanceof IOException);
    assertEquals("boom on open", error.getCause().getMessage());
    assertEquals(0, manager.openWriters);
    assertThrows(IllegalStateException.class, manager::getSerializableDataFiles);

    PartitionKey directPk = new PartitionKey(realTable.spec(), realTable.schema());
    IOException directError =
        assertThrows(
            IOException.class,
            () -> new RecordWriter(spyTable, FileFormat.AVRO, "fail_open_direct", directPk));
    assertEquals("boom on open", directError.getMessage());
  }
}
