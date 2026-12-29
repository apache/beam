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

import static java.util.Arrays.asList;
import static java.util.Collections.singletonList;
import static org.apache.beam.sdk.io.iceberg.IcebergScanConfig.resolveSchema;
import static org.apache.beam.sdk.io.iceberg.IcebergUtils.icebergSchemaToBeamSchema;
import static org.apache.beam.sdk.io.iceberg.TestFixtures.createRecord;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasProperty;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.iceberg.IcebergIO.ReadRows.StartingStrategy;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.Geography;
import org.apache.beam.sdk.schemas.logicaltypes.Geometry;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.util.RowFilter;
import org.apache.beam.sdk.util.TestSecretRegistrar;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTime;
import org.joda.time.Duration;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@RunWith(Parameterized.class)
public class IcebergIOReadTest {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergIOReadTest.class);

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public TestPipeline testPipeline = TestPipeline.create();
  @Rule public TestName testName = new TestName();
  @Rule public transient ExpectedException thrown = ExpectedException.none();

  @Parameters
  public static Iterable<Object[]> data() {
    return asList(new Object[][] {{false}, {true}});
  }

  // TODO(#34168, ahmedabu98): Update tests when we close feature gaps between regular and cdc
  // sources
  @Parameter(0)
  public boolean useIncrementalScan;

  private org.apache.iceberg.Schema schemaForMode(
      org.apache.iceberg.Schema schema, Integer... identifierFieldIds) {
    if (!useIncrementalScan) {
      return schema;
    }
    return new org.apache.iceberg.Schema(schema.columns(), ImmutableSet.copyOf(identifierFieldIds));
  }

  static class PrintRow extends PTransform<PCollection<Row>, PCollection<Row>> {

    @Override
    public PCollection<Row> expand(PCollection<Row> input) {
      Schema inputSchema = input.getSchema();

      return input
          .apply(
              ParDo.of(
                  new DoFn<Row, Row>() {
                    @ProcessElement
                    public void process(@Element Row row, OutputReceiver<Row> output) {
                      LOG.info("Got row {}", row);
                      output.output(row);
                    }
                  }))
          .setRowSchema(inputSchema);
    }
  }

  @Test
  public void testFailWhenBothStartingSnapshotAndTimestampAreSet() {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .withCdc()
            .fromSnapshot(123L)
            .fromTimestamp(123L);

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage(
        "Invalid source configuration: only one of 'from_timestamp' or 'from_snapshot' can be set");
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testFailWhenBothEndingSnapshotAndTimestampAreSet() {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .withCdc()
            .from(tableId)
            .toSnapshot(123L)
            .toTimestamp(123L);

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage(
        "Invalid source configuration: only one of 'to_timestamp' or 'to_snapshot' can be set");
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testFailWhenStartingPointAndStartingStrategyAreSet() {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .withCdc()
            .from(tableId)
            .fromSnapshot(123L)
            .withStartingStrategy(StartingStrategy.EARLIEST);

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage(
        "Invalid source configuration: 'from_timestamp' and 'from_snapshot' are not allowed when 'starting_strategy' is set");
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testFailWhenPollIntervalIsSetOnBatchRead() {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .withCdc()
            .from(tableId)
            .withPollInterval(Duration.standardSeconds(5));

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage(
        "Invalid source configuration: 'poll_interval_seconds' can only be set when streaming is true");
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testCdcFailsWhenTableHasNoIdentifierFields() {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, TestFixtures.SCHEMA);
    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId).withCdc();

    thrown.expect(IllegalStateException.class);
    thrown.expectMessage("Cannot read CDC records");
    thrown.expectMessage("primary key fields");
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testFailWhenDropAndKeepAreSet() {
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, TestFixtures.SCHEMA);
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .keeping(asList("a"))
            .dropping(asList("b"))
            .withPollInterval(Duration.standardSeconds(5));

    if (useIncrementalScan) {
      read = read.withCdc();
    }

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage("Invalid source configuration: only one of 'keep' or 'drop' can be set");
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testFailWhenFilteringUnknownFields() {
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(tableId, TestFixtures.SCHEMA);
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .keeping(asList("id", "unknown"))
            .withPollInterval(Duration.standardSeconds(5));

    if (useIncrementalScan) {
      read = read.withCdc();
    }

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage(
        "Invalid source configuration: 'keep' specifies unknown field(s): [unknown]");
    read.expand(PBegin.in(testPipeline));
  }

  /** A filter that can't be converted fails at construction, not on the workers. */
  @Test
  public void testFailWhenFilterCannotBeConverted() {
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    warehouse.createTable(
        tableId,
        new org.apache.iceberg.Schema(
            ImmutableList.of(required(1, "ts", Types.TimestampType.withZone())),
            ImmutableSet.of(1)));
    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig()).from(tableId).withFilter("\"ts\" < 'not a timestamp'");

    if (useIncrementalScan) {
      read = read.withCdc();
    }

    thrown.expectCause(hasProperty("message", containsString("could not be parsed")));
    read.expand(PBegin.in(testPipeline));
  }

  @Test
  public void testProjectedSchema() {
    org.apache.iceberg.Schema original =
        new org.apache.iceberg.Schema(
            required(1, "a", StringType.get()),
            required(2, "b", StructType.of(required(5, "b.a", StringType.get()))),
            required(3, "c", StringType.get()),
            required(4, "d", StringType.get()));

    org.apache.iceberg.Schema projectDrop = resolveSchema(original, null, asList("a", "c"));
    org.apache.iceberg.Schema expectedDrop =
        new org.apache.iceberg.Schema(
            required(2, "b", StructType.of(required(5, "b.a", StringType.get()))),
            required(4, "d", StringType.get()));
    assertTrue(projectDrop.sameSchema(expectedDrop));

    org.apache.iceberg.Schema projectKeep = resolveSchema(original, asList("a", "c"), null);
    org.apache.iceberg.Schema expectedKeep =
        new org.apache.iceberg.Schema(
            required(1, "a", StringType.get()), required(3, "c", StringType.get()));
    assertTrue(projectKeep.sameSchema(expectedKeep));
  }

  @Test
  public void testProjectedSchemaWithNestedFields() {
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            required(1, "id", StringType.get()),
            required(
                2,
                "data",
                StructType.of(
                    required(3, "name", StringType.get()), required(4, "value", StringType.get()))),
            required(5, "metadata", StringType.get()));

    // test nested keep
    org.apache.iceberg.Schema projectKeep = resolveSchema(schema, asList("id", "data.name"), null);
    org.apache.iceberg.Schema expectedKeep =
        new org.apache.iceberg.Schema(
            required(1, "id", StringType.get()),
            required(2, "data", StructType.of(required(3, "name", StringType.get()))));
    assertTrue(projectKeep.sameSchema(expectedKeep));

    // test nested drop
    org.apache.iceberg.Schema projectDrop = resolveSchema(schema, null, asList("data.name"));
    org.apache.iceberg.Schema expectedDrop =
        new org.apache.iceberg.Schema(
            required(1, "id", StringType.get()),
            required(2, "data", StructType.of(required(4, "value", StringType.get()))),
            required(5, "metadata", StringType.get()));
    assertTrue(projectDrop.sameSchema(expectedDrop));
  }

  @Test
  public void testScanWithSecretPlaceholders() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of(
            "default", "secret_table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    Table simpleTable = warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    final Schema schema = icebergSchemaToBeamSchema(simpleTable.schema());

    List<List<Record>> expectedRecords = warehouse.commitData(simpleTable);

    // The warehouse is only found if the placeholder is resolved, at expansion (to read the
    // schema) and on workers (to scan the table).
    String hadoopSecret = "read-hadoop-secret-" + UUID.randomUUID();
    IcebergCatalogConfig catalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("secret_catalog")
            .setCatalogProperties(
                ImmutableMap.of(
                    "type",
                    CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                    "warehouse",
                    "${type:TestSecret;secret:" + warehouse.location + "}"))
            .setConfigProperties(
                ImmutableMap.of(
                    "beam.test.secret", "${type:CountingTestSecret;secret:" + hadoopSecret + "}"))
            .build();
    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig).from(tableId);

    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }
    final List<Row> expectedRows =
        expectedRecords.stream()
            .flatMap(List::stream)
            .map(record -> IcebergUtils.icebergRecordToBeamRow(schema, record))
            .collect(Collectors.toList());

    PCollection<Row> output = testPipeline.apply(read);

    PAssert.that(output)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(expectedRows.toArray()));
              return null;
            });

    testPipeline.run().waitUntilFinish();
    // The Hadoop configuration placeholder was resolved, and fetched once in this JVM.
    assertEquals(1, TestSecretRegistrar.fetches(hadoopSecret));
  }

  @Test
  public void testSimpleScan() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of(
            "default", "table.with.dots" + Long.toString(UUID.randomUUID().hashCode(), 16));
    Table simpleTable = warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    final Schema schema = icebergSchemaToBeamSchema(simpleTable.schema());

    List<List<Record>> expectedRecords = warehouse.commitData(simpleTable);

    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);

    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }
    final List<Row> expectedRows =
        expectedRecords.stream()
            .flatMap(List::stream)
            .map(record -> IcebergUtils.icebergRecordToBeamRow(schema, record))
            .collect(Collectors.toList());

    PCollection<Row> output = testPipeline.apply(read).apply(new PrintRow());

    PAssert.that(output)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(expectedRows.toArray()));
              return null;
            });

    testPipeline.run();
  }

  @Test
  public void testScanSelectedFields() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    Table simpleTable = warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    final Schema schema = icebergSchemaToBeamSchema(simpleTable.schema());

    List<List<Record>> expectedRecords = warehouse.commitData(simpleTable);

    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);

    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }

    final List<Row> originalRows =
        expectedRecords.stream()
            .flatMap(List::stream)
            .map(record -> IcebergUtils.icebergRecordToBeamRow(schema, record))
            .collect(Collectors.toList());

    // test keep fields
    read = read.keeping(singletonList("id"));
    PCollection<Row> outputKeep =
        testPipeline.apply("keep", read).apply("print keep", new PrintRow());
    RowFilter keepFilter = new RowFilter(schema).keep(singletonList("id"));
    PAssert.that(outputKeep)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(keepFilter.filter(originalRows).toArray()));
              return null;
            });

    // test drop fields
    read = read.keeping(null).dropping(singletonList("id"));
    PCollection<Row> outputDrop =
        testPipeline.apply("drop", read).apply("print drop", new PrintRow());
    RowFilter dropFilter = new RowFilter(schema).drop(singletonList("id"));
    PAssert.that(outputDrop)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(dropFilter.filter(originalRows).toArray()));
              return null;
            });

    testPipeline.run();
  }

  @Test
  public void testScanWithFilter() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    Table simpleTable = warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));

    List<List<Record>> expectedRecords = warehouse.commitData(simpleTable);

    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .withFilter(
                "\"id\" < 10 AND \"id\" >= 2 AND  \"data\" <> 'clammy' AND \"data\" <> 'brainy'")
            .keeping(Arrays.asList("id"));

    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }
    final Schema outputSchema = icebergSchemaToBeamSchema(TestFixtures.SCHEMA.select("id"));
    final List<Row> expectedRows =
        expectedRecords.stream()
            .flatMap(List::stream)
            .filter(
                record -> {
                  long id = checkStateNotNull((Long) record.getField("id"));
                  String data = checkStateNotNull((String) record.getField("data"));
                  return id < 10
                      && id >= 2
                      && !Objects.equals(data, "clammy")
                      && !Objects.equals(data, "brainy");
                })
            .map(record -> IcebergUtils.icebergRecordToBeamRow(outputSchema, record))
            .collect(Collectors.toList());

    PCollection<Row> output = testPipeline.apply(read).apply(new PrintRow());

    PAssert.that(output)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(expectedRows.toArray()));
              return null;
            });

    testPipeline.run();
  }

  /**
   * A projected read applies deletes on the row position, nested 'metadata.source' and 'id', which
   * is dropped after the deletes are written.
   */
  @Test
  public void testScanWithMergeOnReadDeletes() throws Exception {
    assumeFalse(useIncrementalScan);
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    Table table =
        warehouse.createTable(
            tableId,
            TestFixtures.NESTED_SCHEMA,
            null,
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
    DataFile file =
        warehouse.writeRecords(
            testName.getMethodName() + ".parquet",
            table.schema(),
            ImmutableList.of(
                createRecord(table.schema(), ImmutableMap.of("id", 1L, "data", "a")),
                createRecord(table.schema(), ImmutableMap.of("id", 2L, "data", "b")),
                createRecord(table.schema(), ImmutableMap.of("id", 3L, "data", "c")),
                createRecord(table.schema(), ImmutableMap.of("id", 4L, "data", "d")),
                icebergGenericRecord(
                    table.schema().asStruct(),
                    ImmutableMap.of(
                        "id", 5L, "data", "e", "metadata", ImmutableMap.of("source", "x")))));
    table.newFastAppend().appendFile(file).commit();
    org.apache.iceberg.Schema idSchema = table.schema().select("id");
    GenericFileWriterFactory deletes =
        new GenericFileWriterFactory.Builder(table)
            .equalityFieldIds(new int[] {1})
            .equalityDeleteRowSchema(idSchema)
            .build();
    PositionDeleteWriter<Record> positionDeletes =
        deletes.newPositionDeleteWriter(
            EncryptedFiles.plainAsEncryptedOutput(
                table.io().newOutputFile(file.location() + ".pos.parquet")),
            table.spec(),
            null);
    try (positionDeletes) {
      positionDeletes.write(PositionDelete.<Record>create().set(file.location(), 1L));
    }
    EqualityDeleteWriter<Record> equalityDeletes =
        deletes.newEqualityDeleteWriter(
            EncryptedFiles.plainAsEncryptedOutput(
                table.io().newOutputFile(file.location() + ".eq.parquet")),
            table.spec(),
            null);
    try (equalityDeletes) {
      equalityDeletes.write(createRecord(idSchema, ImmutableMap.of("id", 3L)));
    }
    org.apache.iceberg.Schema sourceSchema = table.schema().select("metadata.source");
    EqualityDeleteWriter<Record> nestedDeletes =
        new GenericFileWriterFactory.Builder(table)
            .equalityFieldIds(new int[] {4})
            .equalityDeleteRowSchema(sourceSchema)
            .build()
            .newEqualityDeleteWriter(
                EncryptedFiles.plainAsEncryptedOutput(
                    table.io().newOutputFile(file.location() + ".nested.parquet")),
                table.spec(),
                null);
    try (nestedDeletes) {
      nestedDeletes.write(
          icebergGenericRecord(
              sourceSchema.asStruct(),
              ImmutableMap.of("metadata", ImmutableMap.of("source", "x"))));
    }
    table
        .newRowDelta()
        .addDeletes(positionDeletes.toDeleteFile())
        .addDeletes(equalityDeletes.toDeleteFile())
        .addDeletes(nestedDeletes.toDeleteFile())
        .commit();
    table.updateSchema().deleteColumn("id").commit();

    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .withFilter("\"data\" <> 'd'")
            .keeping(singletonList("data"));
    Schema outputSchema = icebergSchemaToBeamSchema(table.schema().select("data"));

    PAssert.that(testPipeline.apply(read))
        .containsInAnyOrder(Row.withSchema(outputSchema).addValue("a").build());

    testPipeline.run();
  }

  @Test
  public void testReadSchemaWithRandomlyOrderedIds() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    org.apache.iceberg.Schema nestedSchema =
        new org.apache.iceberg.Schema(
            required(3, "b.a", Types.IntegerType.get()), required(4, "b.b", StringType.get()));
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            required(1, "a", Types.IntegerType.get()),
            required(2, "b", StructType.of(nestedSchema.columns())),
            required(5, "c", StringType.get()));
    schema = schemaForMode(schema, 1);

    // hadoop catalog will re-order by breadth-first ordering
    Table simpleTable = warehouse.createTable(tableId, schema);

    // move the nested field up to mess with the id ordering
    simpleTable.updateSchema().moveFirst("b").commit();
    schema = simpleTable.schema();

    Record nestedRec = org.apache.iceberg.data.GenericRecord.create(nestedSchema);
    nestedRec.setField("b.a", 1);
    nestedRec.setField("b.b", "str");
    Record rec = org.apache.iceberg.data.GenericRecord.create(schema);
    rec.setField("a", 1);
    rec.setField("b", nestedRec);
    rec.setField("c", "sss");

    Row nestedRow =
        Row.withSchema(icebergSchemaToBeamSchema(nestedSchema)).addValues(1, "str").build();
    Row expectedRow =
        Row.withSchema(icebergSchemaToBeamSchema(schema)).addValues(nestedRow, 1, "sss").build();

    DataFile file = warehouse.writeRecords("file1.parquet", schema, singletonList(rec));
    simpleTable.newFastAppend().appendFile(file).commit();

    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);
    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }
    PCollection<Row> output = testPipeline.apply(read).apply(new PrintRow());

    PAssert.that(output)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(expectedRow));
              return null;
            });

    testPipeline.run();
  }

  @Test
  public void testIdentityColumnScan() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    org.apache.iceberg.Schema baseSchema = schemaForMode(TestFixtures.SCHEMA, 1);
    Table simpleTable = warehouse.createTable(tableId, baseSchema);

    String identityColumnName = "identity";
    String identityColumnValue = "some-value";
    simpleTable.updateSchema().addColumn(identityColumnName, StringType.get()).commit();
    simpleTable.updateSpec().addField(identityColumnName).commit();

    PartitionSpec spec = simpleTable.spec();
    PartitionKey partitionKey = new PartitionKey(simpleTable.spec(), simpleTable.schema());
    partitionKey.set(0, identityColumnValue);

    simpleTable
        .newFastAppend()
        .appendFile(
            warehouse.writeRecords(
                "file1s1.parquet", baseSchema, spec, partitionKey, TestFixtures.FILE1SNAPSHOT1))
        .commit();

    final Schema schema = icebergSchemaToBeamSchema(simpleTable.schema());
    final List<Row> expectedRows =
        Stream.of(TestFixtures.FILE1SNAPSHOT1_DATA)
            .flatMap(List::stream)
            .map(
                d ->
                    ImmutableMap.<String, Object>builder()
                        .putAll(d)
                        .put(identityColumnName, identityColumnValue)
                        .build())
            .map(r -> createRecord(simpleTable.schema(), r))
            .map(record -> IcebergUtils.icebergRecordToBeamRow(schema, record))
            .collect(Collectors.toList());

    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);
    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }
    PCollection<Row> output = testPipeline.apply(read).apply(new PrintRow());

    PAssert.that(output)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(expectedRows.toArray()));
              return null;
            });

    testPipeline.run();
  }

  /**
   * Nanosecond timestamps read back exactly, also from an identity partition, and a filter keeps
   * their nanoseconds. In CDC mode the filter's residual also goes through JSON.
   */
  @Test
  public void testNanosTimestampScan() throws Exception {
    // a CDC filter on a nanos column fails: Iceberg's ExpressionParser reads its literal as micros
    assumeFalse(useIncrementalScan);
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    org.apache.iceberg.Schema schema =
        schemaForMode(
            new org.apache.iceberg.Schema(
                required(1, "id", Types.LongType.get()),
                required(2, "ts", Types.TimestampNanoType.withZone()),
                required(3, "local", Types.TimestampNanoType.withoutZone())),
            1);
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("ts").build();
    Table table =
        warehouse.createTable(
            tableId, schema, spec, ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));

    OffsetDateTime ts = OffsetDateTime.parse("2024-01-01T00:00:00.123456789Z");
    OffsetDateTime beforeEpoch = OffsetDateTime.parse("1969-12-31T23:59:59.999999999Z");
    LocalDateTime local = LocalDateTime.parse("2024-01-01T00:00:00.000000001");
    LocalDateTime max = LocalDateTime.parse("2262-04-11T23:47:16.854775807");
    for (OffsetDateTime partition : Arrays.asList(ts, beforeEpoch)) {
      PartitionKey partitionKey = new PartitionKey(spec, schema);
      partitionKey.set(0, DateTimeUtil.nanosFromTimestamptz(partition));
      List<Record> records =
          partition.equals(ts)
              ? Arrays.asList(
                  createRecord(schema, ImmutableMap.of("id", 1L, "ts", ts, "local", local)),
                  createRecord(
                      schema, ImmutableMap.of("id", 2L, "ts", ts, "local", local.plusNanos(1))))
              : Arrays.asList(
                  createRecord(schema, ImmutableMap.of("id", 3L, "ts", beforeEpoch, "local", max)));
      table
          .newFastAppend()
          .appendFile(
              warehouse.writeRecords(
                  partition.getYear() + ".parquet", schema, spec, partitionKey, records))
          .commit();
    }

    IcebergIO.ReadRows read =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .withFilter(
                "\"ts\" >= '1969-12-31T23:59:59.999999999'"
                    + " AND \"local\" > '2024-01-01T00:00:00.000000001'");
    Schema beamSchema = icebergSchemaToBeamSchema(table.schema());
    PAssert.that(testPipeline.apply(read))
        .containsInAnyOrder(
            Row.withSchema(beamSchema).addValues(2L, ts.toInstant(), local.plusNanos(1)).build(),
            Row.withSchema(beamSchema).addValues(3L, beforeEpoch.toInstant(), max).build());
    testPipeline.run();
  }

  /** Geo values read back with their CRS, also inside a list and a map. */
  @Test
  public void testGeoScan() throws Exception {
    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    org.apache.iceberg.Schema schema =
        schemaForMode(
            new org.apache.iceberg.Schema(
                required(1, "id", Types.LongType.get()),
                required(2, "shape", Types.GeometryType.of("EPSG:3857")),
                required(3, "place", Types.GeographyType.crs84()),
                required(4, "shapes", Types.ListType.ofRequired(6, Types.GeometryType.crs84())),
                required(
                    5,
                    "places",
                    Types.MapType.ofRequired(
                        7, 8, Types.StringType.get(), Types.GeographyType.crs84()))),
            1);
    Table table =
        warehouse.createTable(
            tableId,
            schema,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));
    byte[] point = TestFixtures.wkbPoint(1, 2);
    byte[] other = TestFixtures.wkbPoint(3, 4);
    Record record =
        createRecord(
            schema,
            ImmutableMap.of(
                "id",
                1L,
                "shape",
                ByteBuffer.wrap(point),
                "place",
                ByteBuffer.wrap(other),
                "shapes",
                Arrays.asList(ByteBuffer.wrap(point)),
                "places",
                ImmutableMap.of("a", ByteBuffer.wrap(other))));
    table
        .newFastAppend()
        .appendFile(warehouse.writeRecords("geo.parquet", schema, Arrays.asList(record)))
        .commit();

    Schema beamSchema =
        Schema.builder()
            .addInt64Field("id")
            .addLogicalTypeField("shape", Geometry.of("EPSG:3857"))
            .addLogicalTypeField("place", Geography.of())
            .addArrayField("shapes", Schema.FieldType.logicalType(Geometry.of()))
            .addMapField(
                "places", Schema.FieldType.STRING, Schema.FieldType.logicalType(Geography.of()))
            .build();
    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);
    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(table.currentSnapshot().snapshotId());
    }
    PAssert.that(testPipeline.apply(read))
        .containsInAnyOrder(
            Row.withSchema(beamSchema)
                .addValues(
                    1L, point, other, Collections.singletonList(point), ImmutableMap.of("a", other))
                .build());
    testPipeline.run();
  }

  @Test
  public void testNameMappingScan() throws Exception {
    org.apache.avro.Schema metadataSchema =
        org.apache.avro.Schema.createRecord(
            "metadata",
            null,
            null,
            false,
            ImmutableList.of(
                new org.apache.avro.Schema.Field(
                    "source",
                    org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING),
                    null,
                    null)));

    org.apache.avro.Schema avroSchema =
        org.apache.avro.Schema.createRecord(
            "test",
            null,
            null,
            false,
            ImmutableList.of(
                new org.apache.avro.Schema.Field(
                    "data",
                    org.apache.avro.Schema.create(org.apache.avro.Schema.Type.STRING),
                    null,
                    null),
                new org.apache.avro.Schema.Field(
                    "id",
                    org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG),
                    null,
                    null),
                new org.apache.avro.Schema.Field("metadata", metadataSchema, null, null)));

    List<Map<String, Object>> recordData =
        ImmutableList.<Map<String, Object>>builder()
            .add(
                ImmutableMap.of(
                    "id",
                    0L,
                    "data",
                    "clarification",
                    "metadata",
                    ImmutableMap.of("source", "systemA")))
            .add(
                ImmutableMap.of(
                    "id", 1L, "data", "risky", "metadata", ImmutableMap.of("source", "systemB")))
            .add(
                ImmutableMap.of(
                    "id", 2L, "data", "falafel", "metadata", ImmutableMap.of("source", "systemC")))
            .build();

    List<GenericRecord> avroRecords =
        recordData.stream()
            .map(data -> avroGenericRecord(avroSchema, data))
            .collect(Collectors.toList());

    Configuration hadoopConf = new Configuration();
    String path = createParquetFile(avroSchema, avroRecords);
    HadoopInputFile inputFile = HadoopInputFile.fromLocation(path, hadoopConf);

    NameMapping defaultMapping =
        NameMapping.of(
            MappedField.of(1, "id"),
            MappedField.of(2, "data"),
            MappedField.of(3, "metadata", MappedFields.of(MappedField.of(4, "source"))));
    ImmutableMap<String, String> tableProperties =
        ImmutableMap.<String, String>builder()
            .put(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(defaultMapping))
            .build();

    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    org.apache.iceberg.Schema tableSchema = schemaForMode(TestFixtures.NESTED_SCHEMA, 1);
    Table simpleTable =
        warehouse
            .buildTable(tableId, tableSchema)
            .withProperties(tableProperties)
            .withPartitionSpec(PartitionSpec.unpartitioned())
            .create();

    MetricsConfig metricsConfig = MetricsConfig.forTable(simpleTable);
    Metrics metrics = ParquetUtil.fileMetrics(inputFile, metricsConfig);
    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withFormat(FileFormat.PARQUET)
            .withInputFile(inputFile)
            .withMetrics(metrics)
            .build();

    final Schema beamSchema = icebergSchemaToBeamSchema(simpleTable.schema());

    simpleTable.newFastAppend().appendFile(dataFile).commit();

    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);
    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(simpleTable.currentSnapshot().snapshotId());
    }
    PCollection<Row> output = testPipeline.apply(read).apply(new PrintRow());

    final Row[] expectedRows =
        recordData.stream()
            .map(data -> icebergGenericRecord(simpleTable.schema().asStruct(), data))
            .map(record -> IcebergUtils.icebergRecordToBeamRow(beamSchema, record))
            .toArray(Row[]::new);

    PAssert.that(output)
        .satisfies(
            (Iterable<Row> rows) -> {
              assertThat(rows, containsInAnyOrder(expectedRows));
              return null;
            });

    testPipeline.run();
  }

  @Test
  public void testBatchDefaultsToEarliestStartingStrategy() throws IOException {
    runWithStartingStrategy(null, false);
  }

  @Test
  public void testStreamingDefaultsToLatestStartingStrategy() throws IOException {
    runWithStartingStrategy(null, true);
  }

  @Test
  public void testUseLatestStartingStrategyWithBatch() throws IOException {
    runWithStartingStrategy(StartingStrategy.LATEST, false);
  }

  @Test
  public void testUseEarliestStartingStrategyWithStreaming() throws IOException {
    runWithStartingStrategy(StartingStrategy.EARLIEST, true);
  }

  @Test
  public void testStreamingReadBetweenSnapshots() throws IOException {
    runReadWithBoundary(false, true);
  }

  @Test
  public void testBatchReadBetweenSnapshots() throws IOException {
    runReadWithBoundary(false, false);
  }

  @Test
  public void testStreamingReadBetweenTimestamps() throws IOException {
    runReadWithBoundary(false, true);
  }

  @Test
  public void testBatchReadBetweenTimestamps() throws IOException {
    runReadWithBoundary(false, false);
  }

  @Test
  public void testTimestampUpdateCompat() throws IOException {
    String val = "2026-07-15T13:18:20.053123+03:27";
    OffsetDateTime ts = OffsetDateTime.parse(val);

    TableIdentifier tableId =
        TableIdentifier.of("default", "table" + Long.toString(UUID.randomUUID().hashCode(), 16));
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            Collections.singletonList(required(1, "ts", Types.TimestampType.withZone())),
            ImmutableSet.of(1));
    Table table = warehouse.createTable(tableId, schema);
    DataFile file =
        warehouse.writeData(
            "date.parquet", schema, Collections.singletonList(ImmutableMap.of("ts", ts)));
    table.newFastAppend().appendFile(file).commit();

    IcebergIO.ReadRows read = IcebergIO.readRows(catalogConfig()).from(tableId);
    if (useIncrementalScan) {
      read = read.withCdc().toSnapshot(table.currentSnapshot().snapshotId());
    }

    Schema expectedBeamSchema =
        Schema.builder().addLogicalTypeField("ts", Timestamp.MICROS).build();
    Row expectedRow = Row.withSchema(expectedBeamSchema).addValue(ts.toInstant()).build();

    PCollection<Row> output = testPipeline.apply(read).apply(new PrintRow());
    PAssert.that(output).containsInAnyOrder(expectedRow);
    testPipeline.run().waitUntilFinish();

    // test again but with older versions that require primitive DATETIME type
    Schema expectedLegacyBeamSchema = Schema.builder().addDateTimeField("ts").build();
    Row expectedLegacyRow =
        Row.withSchema(expectedLegacyBeamSchema).addValue(DateTime.parse(val)).build();

    Pipeline testPipeline2 = Pipeline.create();
    testPipeline2.getOptions().as(StreamingOptions.class).setUpdateCompatibilityVersion("2.75.0");
    PCollection<Row> outputLegacy = testPipeline2.apply(read).apply(new PrintRow());
    PAssert.that(outputLegacy).containsInAnyOrder(expectedLegacyRow);
    testPipeline2.run().waitUntilFinish();
  }

  public void runWithStartingStrategy(@Nullable StartingStrategy strategy, boolean streaming)
      throws IOException {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    Table simpleTable = warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    Schema schema = icebergSchemaToBeamSchema(simpleTable.schema());

    List<List<Record>> expectedRecords = warehouse.commitData(simpleTable);
    if ((strategy == StartingStrategy.LATEST) || (streaming && strategy == null)) {
      expectedRecords = expectedRecords.subList(9, 12);
    }
    final List<Row> expectedRows =
        expectedRecords.stream()
            .flatMap(List::stream)
            .map(record -> IcebergUtils.icebergRecordToBeamRow(schema, record))
            .collect(Collectors.toList());

    IcebergIO.ReadRows readRows =
        IcebergIO.readRows(catalogConfig())
            .from(tableId)
            .withCdc()
            .streaming(streaming)
            .toSnapshot(simpleTable.currentSnapshot().snapshotId());
    if (strategy != null) {
      readRows = readRows.withStartingStrategy(strategy);
    }

    PCollection<Row> rows = testPipeline.apply(readRows);
    PCollection.IsBounded expectedBoundedness =
        streaming ? PCollection.IsBounded.UNBOUNDED : PCollection.IsBounded.BOUNDED;
    assertEquals(expectedBoundedness, rows.isBounded());

    PAssert.that(rows).containsInAnyOrder(expectedRows);
    testPipeline.run().waitUntilFinish();
  }

  public void runReadWithBoundary(boolean useSnapshotBoundary, boolean streaming)
      throws IOException {
    assumeTrue(useIncrementalScan);
    TableIdentifier tableId = TableIdentifier.of("default", testName.getMethodName());
    Table simpleTable = warehouse.createTable(tableId, schemaForMode(TestFixtures.SCHEMA, 1));
    Schema schema = icebergSchemaToBeamSchema(simpleTable.schema());

    // only read data committed in the second and third snapshots
    List<List<Record>> expectedRecords = warehouse.commitData(simpleTable).subList(3, 9);

    final List<Row> expectedRows =
        expectedRecords.stream()
            .flatMap(List::stream)
            .map(record -> IcebergUtils.icebergRecordToBeamRow(schema, record))
            .collect(Collectors.toList());

    List<Snapshot> snapshots = Lists.newArrayList(simpleTable.snapshots());
    Snapshot secondSnapshot = snapshots.get(1);
    Snapshot thirdSnapshot = snapshots.get(2);

    IcebergIO.ReadRows readRows =
        IcebergIO.readRows(catalogConfig()).withCdc().from(tableId).streaming(streaming);

    if (useSnapshotBoundary) {
      readRows =
          readRows.fromSnapshot(secondSnapshot.snapshotId()).toSnapshot(thirdSnapshot.snapshotId());
    } else { // use timestamp boundary
      readRows =
          readRows
              .fromTimestamp(secondSnapshot.timestampMillis() - 1)
              .toTimestamp(thirdSnapshot.timestampMillis() + 1);
    }

    PCollection<Row> rows = testPipeline.apply(readRows).apply(new PrintRow());
    PCollection.IsBounded expectedBoundedness =
        streaming ? PCollection.IsBounded.UNBOUNDED : PCollection.IsBounded.BOUNDED;
    assertEquals(expectedBoundedness, rows.isBounded());

    PAssert.that(rows).containsInAnyOrder(expectedRows);
    testPipeline.run();
  }

  @SuppressWarnings("unchecked")
  public static GenericRecord avroGenericRecord(
      org.apache.avro.Schema schema, Map<String, Object> values) {
    GenericRecord record = new GenericData.Record(schema);
    for (org.apache.avro.Schema.Field field : schema.getFields()) {
      Object rawValue = values.get(field.name());
      Object avroValue =
          rawValue instanceof Map
              ? avroGenericRecord(field.schema(), (Map<String, Object>) rawValue)
              : rawValue;
      record.put(field.name(), avroValue);
    }
    return record;
  }

  @SuppressWarnings("unchecked")
  public static Record icebergGenericRecord(StructType type, Map<String, Object> values) {
    org.apache.iceberg.data.GenericRecord record =
        org.apache.iceberg.data.GenericRecord.create(type);
    for (Types.NestedField field : type.fields()) {
      Object rawValue = values.get(field.name());
      Object value =
          rawValue instanceof Map
              ? icebergGenericRecord(field.type().asStructType(), (Map<String, Object>) rawValue)
              : rawValue;
      record.setField(field.name(), value);
    }
    return record;
  }

  public static String createParquetFile(org.apache.avro.Schema schema, List<GenericRecord> records)
      throws IOException {

    File tempFile = createTempFile();
    Path file = new Path(tempFile.getPath());

    AvroParquetWriter.Builder<GenericRecord> builder = AvroParquetWriter.builder(file);
    ParquetWriter<GenericRecord> parquetWriter = builder.withSchema(schema).build();
    for (GenericRecord record : records) {
      parquetWriter.write(record);
    }
    parquetWriter.close();

    return tempFile.getPath();
  }

  private static File createTempFile() throws IOException {
    File tempFile = File.createTempFile(ScanSourceTest.class.getSimpleName(), ".tmp");
    tempFile.deleteOnExit();
    boolean unused = tempFile.delete();
    return tempFile;
  }

  private IcebergCatalogConfig catalogConfig() {
    Map<String, String> catalogProps =
        ImmutableMap.<String, String>builder()
            .put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP)
            .put("warehouse", warehouse.location)
            .build();

    return IcebergCatalogConfig.builder()
        .setCatalogName("name")
        .setCatalogProperties(catalogProps)
        .build();
  }
}
