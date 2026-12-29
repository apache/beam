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

import static com.google.common.base.Preconditions.checkNotNull;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Deduplicate;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.FileIOParser;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.types.Types;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.hamcrest.Matchers;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class TableMetadataDriverTest implements Serializable {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();
  @Rule public transient TemporaryFolder tempFolder = new TemporaryFolder();

  private String warehouseLocation;
  private IcebergCatalogConfig catalogConfig;

  private static final Schema BEAM_SCHEMA =
      Schema.builder()
          .addInt64Field("id")
          .addStringField("data")
          .addNullableStringField("dest")
          .build();

  private static final org.apache.iceberg.Schema ICEBERG_SCHEMA =
      IcebergUtils.beamSchemaToIcebergSchema(
          Schema.builder().addInt64Field("id").addStringField("data").build());

  private static final TableIdentifier TABLE_ID = TableIdentifier.of("default", "table");

  private static final DynamicDestinations SINGLE_TABLE_DYNAMIC_DESTINATIONS =
      DynamicDestinations.singleTable(TABLE_ID, BEAM_SCHEMA);

  private static final DynamicDestinations DYNAMIC_DESTINATIONS =
      new DynamicDestinations() {
        @Override
        public Schema getDataSchema() {
          return BEAM_SCHEMA;
        }

        @Override
        public Row getData(Row element) {
          return element;
        }

        @Override
        public IcebergDestination instantiateDestination(String destination) {
          return IcebergDestination.builder()
              .setTableIdentifier(IcebergUtils.parseTableIdentifier(destination))
              .build();
        }

        @Override
        public String getTableStringIdentifier(ValueInSingleWindow<Row> element) {
          return element.getValue().getString("dest");
        }
      };

  static class ControllableTestClock implements TableMetadataDriver.Clock {
    private static final AtomicLong CURRENT_TIME = new AtomicLong(0L);

    public static void setTime(long millis) {
      CURRENT_TIME.set(millis);
    }

    @Override
    public long currentTimeMillis() {
      return CURRENT_TIME.get();
    }
  }

  @Before
  public void setUp() throws Exception {
    warehouseLocation = "file:" + tempFolder.newFolder().getAbsolutePath();
    catalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("hadoop")
            .setCatalogProperties(ImmutableMap.of("type", "hadoop", "warehouse", warehouseLocation))
            .build();
    ControllableTestClock.setTime(1000L);
    TableMetadataDriver.ExtractTableIdsDoFn.setGlobalTestClock(new ControllableTestClock());
  }

  @After
  public void tearDown() {
    TableMetadataDriver.ExtractTableIdsDoFn.setGlobalTestClock(null);
  }

  private Catalog getCatalog() {
    return CatalogUtil.loadCatalog(
        CatalogUtil.ICEBERG_CATALOG_HADOOP,
        "hadoop",
        ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation),
        new Configuration());
  }

  @Test
  public void rejectsMissingBranchBeforePublishingCachedSpec() {
    getCatalog().createTable(TABLE_ID, ICEBERG_SCHEMA);
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1L, "data", null).build();
    pipeline
        .apply(Create.of(row))
        .setRowSchema(BEAM_SCHEMA)
        .apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setBranch("audit")
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .build());
    Exception error = assertThrows(Exception.class, () -> pipeline.run().waitUntilFinish());
    assertThat(error.getMessage(), Matchers.containsString("audit"));
  }

  @Test
  public void testSingleTableExtractionAndSpecOutput() {
    Table realTable = getCatalog().createTable(TABLE_ID, ICEBERG_SCHEMA);

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      rows.add(
          Row.withSchema(BEAM_SCHEMA)
              .withFieldValue("id", (long) i)
              .withFieldValue("data", "val_" + i)
              .withFieldValue("dest", null)
              .build());
    }

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .build());

    String expectedTableIdString = IcebergUtils.tableIdentifierToString(TABLE_ID);

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(1, list.size());
              KV<String, @Nullable SerializableTableSpec> kv = list.get(0);
              assertEquals(expectedTableIdString, kv.getKey());
              SerializableTableSpec spec = kv.getValue();
              assertNotNull(spec);
              assertEquals(realTable.name(), spec.getName());
              assertEquals(realTable.location(), spec.getLocation());
              assertEquals(realTable.schema().asStruct(), spec.getSchema().asStruct());
              assertEquals(realTable.spec(), spec.getPartitionSpec());
              assertNotNull(spec.getFileIO());
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testSpecOutputKeepsSecretPlaceholders() {
    getCatalog().createTable(TABLE_ID, ICEBERG_SCHEMA);
    String placeholder = "${type:UpperCaseTestSecret;secret:driver-token}";
    IcebergCatalogConfig secretConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("hadoop")
            .setCatalogProperties(
                ImmutableMap.of(
                    "type", "hadoop", "warehouse", warehouseLocation, "custom.token", placeholder))
            .build();

    PCollection<Row> input =
        pipeline
            .apply(
                Create.of(
                    Row.withSchema(BEAM_SCHEMA)
                        .withFieldValue("id", 1L)
                        .withFieldValue("data", "val")
                        .withFieldValue("dest", null)
                        .build()))
            .setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(secretConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .build());

    // The specs are output to a PCollection, so their FileIO JSON has the placeholder, not the
    // secret. Their FileIO gets the resolved value.
    PAssert.that(specs)
        .satisfies(
            elements -> {
              SerializableTableSpec spec =
                  checkNotNull(Iterables.getOnlyElement(elements).getValue());
              String fileIoJson = spec.getFileIoJson();
              assertEquals(
                  placeholder, FileIOParser.fromJson(fileIoJson).properties().get("custom.token"));
              assertFalse(fileIoJson, fileIoJson.contains("DRIVER-TOKEN"));
              assertEquals("DRIVER-TOKEN", spec.getFileIO().properties().get("custom.token"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testMultipleDynamicDestinationsExtraction() {
    Catalog catalog = getCatalog();
    TableIdentifier tableA = TableIdentifier.of("default", "table_a");
    TableIdentifier tableB = TableIdentifier.of("default", "table_b");
    TableIdentifier tableC = TableIdentifier.of("default", "table_c");

    catalog.createTable(tableA, ICEBERG_SCHEMA);
    catalog.createTable(tableB, ICEBERG_SCHEMA);
    catalog.createTable(tableC, ICEBERG_SCHEMA);

    List<Row> rows =
        ImmutableList.of(
            Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.table_a").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.table_b").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(3L, "v3", "default.table_c").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(4L, "v4", "default.table_a").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(5L, "v5", "default.table_b").build());

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(3, list.size());
              Map<String, SerializableTableSpec> map =
                  list.stream().collect(ImmutableMap.toImmutableMap(KV::getKey, KV::getValue));
              assertTrue(map.containsKey("default.table_a"));
              assertTrue(map.containsKey("default.table_b"));
              assertTrue(map.containsKey("default.table_c"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testWindowedDeduplication() {
    Catalog catalog = getCatalog();
    TableIdentifier table1 = TableIdentifier.of("default", "t1");
    TableIdentifier table2 = TableIdentifier.of("default", "t2");

    catalog.createTable(table1, ICEBERG_SCHEMA);
    catalog.createTable(table2, ICEBERG_SCHEMA);

    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      String dest = (i % 2 == 0) ? "default.t1" : "default.t2";
      rows.add(Row.withSchema(BEAM_SCHEMA).addValues((long) i, "val_" + i, dest).build());
    }

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(2, list.size());
              Map<String, SerializableTableSpec> map =
                  list.stream().collect(ImmutableMap.toImmutableMap(KV::getKey, KV::getValue));
              assertTrue(map.containsKey("default.t1"));
              assertTrue(map.containsKey("default.t2"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testUnboundedGlobalWindowStreamingDeduplication() {
    Catalog catalog = getCatalog();
    TableIdentifier table1 = TableIdentifier.of("default", "stream_t1");
    TableIdentifier table2 = TableIdentifier.of("default", "stream_t2");

    catalog.createTable(table1, ICEBERG_SCHEMA);
    catalog.createTable(table2, ICEBERG_SCHEMA);

    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.stream_t1").build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.stream_t2").build();
    Row row3 = Row.withSchema(BEAM_SCHEMA).addValues(3L, "v3", "default.stream_t1").build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(row1)
            .addElements(row2)
            .addElements(row3)
            .advanceProcessingTime(Duration.standardSeconds(5))
            .advanceWatermarkToInfinity();

    PCollection<Row> input = pipeline.apply("StreamInput", stream);

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .setRefreshInterval(Duration.standardSeconds(2))
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(2, list.size());
              Map<String, SerializableTableSpec> map =
                  list.stream().collect(ImmutableMap.toImmutableMap(KV::getKey, KV::getValue));
              assertTrue(map.containsKey("default.stream_t1"));
              assertTrue(map.containsKey("default.stream_t2"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testMetadataRefreshedAcrossIntervals() {
    Catalog catalog = getCatalog();
    TableIdentifier tableId = TableIdentifier.of("default", "evolving_table");
    catalog.createTable(tableId, ICEBERG_SCHEMA);

    Duration refreshInterval = Duration.standardSeconds(2);
    ControllableTestClock.setTime(1000L);

    Row row1 =
        Row.withSchema(BEAM_SCHEMA).addValues(1L, "initial_data", "default.evolving_table").build();
    Row row2 =
        Row.withSchema(BEAM_SCHEMA)
            .addValues(2L, "trigger_update", "default.evolving_table")
            .build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(row1)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(row2)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .advanceWatermarkToInfinity();

    PCollection<Row> input =
        pipeline
            .apply("StreamInput", stream)
            .apply(
                "EvolveSchemaOnTriggerRow",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row row, OutputReceiver<Row> out) {
                        if ("trigger_update".equals(row.getString("data"))) {
                          ControllableTestClock.setTime(5000L);
                          Table table =
                              catalogConfig
                                  .catalog()
                                  .loadTable(
                                      IcebergUtils.parseTableIdentifier("default.evolving_table"));
                          table
                              .updateSchema()
                              .addColumn("new_col", Types.StringType.get())
                              .commit();
                        }
                        out.output(row);
                      }
                    }))
            .setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .setRefreshInterval(refreshInterval)
                .build());

    // Downstream consumer transform verifying that updated metadata is received
    PCollection<String> consumerReceivedSchemas =
        specs.apply(
            "ConsumerTransform",
            ParDo.of(
                new DoFn<KV<String, @Nullable SerializableTableSpec>, String>() {
                  @ProcessElement
                  public void processElement(
                      @Element KV<String, @Nullable SerializableTableSpec> element,
                      OutputReceiver<String> out) {
                    SerializableTableSpec spec = checkNotNull(element.getValue());
                    boolean hasNewCol = spec.getSchema().findField("new_col") != null;
                    out.output(hasNewCol ? "UPDATED_SCHEMA" : "INITIAL_SCHEMA");
                  }
                }));

    PAssert.that(consumerReceivedSchemas).containsInAnyOrder("INITIAL_SCHEMA", "UPDATED_SCHEMA");

    pipeline.run();
  }

  @Test
  public void testMetadataRefreshedAcrossIntervalsAsSideInput() {
    Catalog catalog = getCatalog();
    TableIdentifier tableId = TableIdentifier.of("default", "evolving_side_input_table");
    catalog.createTable(tableId, ICEBERG_SCHEMA);
    VendingHadoopCatalog.token = "token-1";
    IcebergCatalogConfig vendingCatalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("vending")
            .setCatalogProperties(
                ImmutableMap.of(
                    CatalogProperties.CATALOG_IMPL,
                    VendingHadoopCatalog.class.getName(),
                    CatalogProperties.WAREHOUSE_LOCATION,
                    warehouseLocation,
                    CatalogProperties.FILE_IO_IMPL,
                    ResolvingFileIO.class.getName()))
            .build();

    String tableIdStr = "default.evolving_side_input_table";
    Duration refreshInterval = Duration.standardSeconds(2);
    ControllableTestClock.setTime(1000L);
    ControllableTestClock testClock = new ControllableTestClock();

    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1L, "initial_data", tableIdStr).build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2L, "trigger_update", tableIdStr).build();
    Row row3 = Row.withSchema(BEAM_SCHEMA).addValues(3L, "post_update_data", tableIdStr).build();
    Row row4 = Row.withSchema(BEAM_SCHEMA).addValues(4L, "rotate_credentials", tableIdStr).build();
    Row row5 = Row.withSchema(BEAM_SCHEMA).addValues(5L, "post_rotation_data", tableIdStr).build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(row1)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(row2)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(row3)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(row4)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(row5)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .advanceWatermarkToInfinity();

    PCollection<Row> input =
        pipeline
            .apply("StreamInput", stream)
            .apply(
                "EvolveSchemaOnTriggerRow",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row row, OutputReceiver<Row> out) {
                        String data = row.getString("data");
                        if ("trigger_update".equals(data)) {
                          ControllableTestClock.setTime(5000L);
                          Table table =
                              catalogConfig
                                  .catalog()
                                  .loadTable(
                                      IcebergUtils.parseTableIdentifier(
                                          "default.evolving_side_input_table"));
                          table
                              .updateSchema()
                              .addColumn("new_col", Types.StringType.get())
                              .commit();
                        } else if ("post_update_data".equals(data)) {
                          ControllableTestClock.setTime(10000L);
                        } else if ("rotate_credentials".equals(data)) {
                          // The catalog vends new credentials, but the table doesn't change
                          ControllableTestClock.setTime(15000L);
                          VendingHadoopCatalog.token = "token-2";
                        } else if ("post_rotation_data".equals(data)) {
                          ControllableTestClock.setTime(20000L);
                        }
                        out.output(row);
                      }
                    }))
            .setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.asView(
                TableMetadataDriver.builder()
                    .setCatalogConfig(vendingCatalogConfig)
                    .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                    .setRefreshInterval(refreshInterval)
                    .build(),
                testClock));

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        String data = row.getString("data");
                        if ("trigger_update".equals(data) || "rotate_credentials".equals(data)) {
                          return;
                        }
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        SerializableTableSpec spec = viewMap.get(row.getString("dest"));
                        assertNotNull("Expected spec in side input view", spec);

                        SideInputTable sideInputTable = new SideInputTable(spec);
                        boolean hasNewCol = sideInputTable.schema().findField("new_col") != null;
                        String token =
                            ((SupportsStorageCredentials) sideInputTable.io())
                                .credentials()
                                .get(0)
                                .config()
                                .get("token");
                        out.output(
                            data
                                + ":"
                                + (hasNewCol ? "UPDATED_SCHEMA" : "INITIAL_SCHEMA")
                                + ":"
                                + token);
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved)
        .containsInAnyOrder(
            "initial_data:INITIAL_SCHEMA:token-1",
            "post_update_data:UPDATED_SCHEMA:token-1",
            "post_rotation_data:UPDATED_SCHEMA:token-2");

    pipeline.run();
  }

  /** A Hadoop catalog that vends {@link #token} as a storage credential on every table load. */
  public static class VendingHadoopCatalog extends HadoopCatalog {
    static volatile String token = "token-1";

    @Override
    public Table loadTable(TableIdentifier identifier) {
      Table table = super.loadTable(identifier);
      ((SupportsStorageCredentials) table.io())
          .setCredentials(
              ImmutableList.of(
                  StorageCredential.create(table.location(), ImmutableMap.of("token", token))));
      return table;
    }
  }

  @Test
  public void testMetadataRefreshedAcrossIntervalsAsSideInputWithMultipleTables() {
    Catalog catalog = getCatalog();
    TableIdentifier tableA = TableIdentifier.of("default", "multi_table_a");
    TableIdentifier tableB = TableIdentifier.of("default", "multi_table_b");
    catalog.createTable(tableA, ICEBERG_SCHEMA);
    catalog.createTable(tableB, ICEBERG_SCHEMA);

    String tableAStr = "default.multi_table_a";
    String tableBStr = "default.multi_table_b";
    Duration refreshInterval = Duration.standardSeconds(2);
    ControllableTestClock.setTime(1000L);
    ControllableTestClock testClock = new ControllableTestClock();

    Row rowSeedA = Row.withSchema(BEAM_SCHEMA).addValues(0L, "seed_a", tableAStr).build();
    Row rowSeedB = Row.withSchema(BEAM_SCHEMA).addValues(0L, "seed_b", tableBStr).build();
    Row rowA1 = Row.withSchema(BEAM_SCHEMA).addValues(1L, "a1", tableAStr).build();
    Row rowB1 = Row.withSchema(BEAM_SCHEMA).addValues(2L, "b1", tableBStr).build();
    Row rowTriggerUpdateA =
        Row.withSchema(BEAM_SCHEMA).addValues(3L, "trigger_update_a", tableAStr).build();
    Row rowA2 = Row.withSchema(BEAM_SCHEMA).addValues(4L, "a2", tableAStr).build();
    Row rowB2 = Row.withSchema(BEAM_SCHEMA).addValues(5L, "b2", tableBStr).build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(rowSeedA, rowSeedB)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowA1, rowB1)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowTriggerUpdateA)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowA2, rowB2)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .advanceWatermarkToInfinity();

    PCollection<Row> input =
        pipeline
            .apply("StreamInput", stream)
            .apply(
                "EvolveSchemaOnTriggerRow",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row row, OutputReceiver<Row> out) {
                        if ("trigger_update_a".equals(row.getString("data"))) {
                          ControllableTestClock.setTime(5000L);
                          Table table =
                              catalogConfig
                                  .catalog()
                                  .loadTable(
                                      IcebergUtils.parseTableIdentifier("default.multi_table_a"));
                          table
                              .updateSchema()
                              .addColumn("new_col_a", Types.StringType.get())
                              .commit();
                        }
                        out.output(row);
                      }
                    }))
            .setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.asView(
                TableMetadataDriver.builder()
                    .setCatalogConfig(catalogConfig)
                    .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                    .setRefreshInterval(refreshInterval)
                    .build(),
                testClock));

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        String data = row.getString("data");
                        if ("seed_a".equals(data)
                            || "seed_b".equals(data)
                            || "trigger_update_a".equals(data)) {
                          return;
                        }
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        SerializableTableSpec spec = viewMap.get(row.getString("dest"));
                        assertNotNull(
                            "Expected table " + row.getString("dest") + " in side input view",
                            spec);

                        SideInputTable sideInputTable = new SideInputTable(spec);
                        boolean hasNewColA = sideInputTable.schema().findField("new_col_a") != null;
                        out.output(
                            row.getString("data")
                                + ":"
                                + (hasNewColA ? "UPDATED_SCHEMA" : "INITIAL_SCHEMA"));
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved)
        .containsInAnyOrder(
            "a1:INITIAL_SCHEMA", "b1:INITIAL_SCHEMA", "a2:UPDATED_SCHEMA", "b2:INITIAL_SCHEMA");

    pipeline.run();
  }

  @Test
  public void testStreamingNonExistentTableEmitsEmptyMapWithoutBlockingConsumer() {
    Row row =
        Row.withSchema(BEAM_SCHEMA)
            .addValues(1L, "v1", "default.non_existent_streaming_table")
            .build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(row)
            .advanceWatermarkToInfinity();

    PCollection<Row> input = pipeline.apply("StreamInput", stream);

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .setRefreshInterval(Duration.standardSeconds(2))
                .build()
                .asView());

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        assertNotNull("View map should not be null", viewMap);
                        assertTrue(
                            "View map should be empty when all polled tables do not exist",
                            viewMap.isEmpty());
                        out.output("CONSUMER_UNBLOCKED_EMPTY_MAP");
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved).containsInAnyOrder("CONSUMER_UNBLOCKED_EMPTY_MAP");

    pipeline.run();
  }

  @Test
  public void testStreamingMixedExistingAndNonExistentTables() {
    Catalog catalog = getCatalog();
    TableIdentifier validTable = TableIdentifier.of("default", "mixed_valid_table");
    catalog.createTable(validTable, ICEBERG_SCHEMA);

    Row seedValidRow =
        Row.withSchema(BEAM_SCHEMA)
            .addValues(0L, "seed_valid", "default.mixed_valid_table")
            .build();
    Row seedMissingRow =
        Row.withSchema(BEAM_SCHEMA)
            .addValues(0L, "seed_missing", "default.mixed_missing_table")
            .build();
    Row validRow =
        Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.mixed_valid_table").build();
    Row missingRow =
        Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.mixed_missing_table").build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(seedValidRow, seedMissingRow)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(validRow, missingRow)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .advanceWatermarkToInfinity();

    PCollection<Row> input = pipeline.apply("StreamInput", stream);

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .setRefreshInterval(Duration.standardSeconds(2))
                .build()
                .asView());

    // Check the snapshots independently of when consumers read the streaming view.
    PAssert.that(checkNotNull(metadataView.getPCollection()))
        .satisfies(
            snapshots -> {
              boolean foundValidTable = false;
              for (Object value : snapshots) {
                Map<?, ?> snapshot = (Map<?, ?>) value;
                assertNotNull(snapshot);
                assertFalse(snapshot.containsKey("default.mixed_missing_table"));
                if (snapshot.containsKey("default.mixed_valid_table")) {
                  SerializableTableSpec spec =
                      (SerializableTableSpec) snapshot.get("default.mixed_valid_table");
                  assertNotNull(spec);
                  assertEquals("default.mixed_valid_table", spec.getTableIdentifierString());
                  assertEquals(ICEBERG_SCHEMA.asStruct(), spec.getSchema().asStruct());
                  foundValidTable = true;
                }
              }
              assertTrue("Expected valid table metadata in the snapshots", foundValidTable);
              return null;
            });

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        String data = row.getString("data");
                        if ("seed_valid".equals(data) || "seed_missing".equals(data)) {
                          return;
                        }
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        assertNotNull(viewMap);
                        assertFalse(viewMap.containsKey("default.mixed_missing_table"));
                        out.output(data);
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved).containsInAnyOrder("v1", "v2");

    pipeline.run();
  }

  @Test
  public void testMaximumCacheSizeInStreamingThrowsIllegalArgumentException() {
    pipeline.enableAbandonedNodeEnforcement(false);
    Row row = Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.test_table").build();
    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(row)
            .advanceWatermarkToInfinity();

    PCollection<Row> input = pipeline.apply("StreamInput", stream);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            input.apply(
                TableMetadataDriver.builder()
                    .setCatalogConfig(catalogConfig)
                    .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                    .setMaximumCacheSize(5)
                    .build()));
  }

  @Test
  public void testMalformedTableIdentifierSkippedWithoutFailingBundle() {
    Row validRow = Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.valid_table").build();
    Row malformedRow =
        Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.invalid..name///").build();

    getCatalog().createTable(TableIdentifier.of("default", "valid_table"), ICEBERG_SCHEMA);

    PCollection<Row> input =
        pipeline.apply(Create.of(validRow, malformedRow)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              Map<String, @Nullable SerializableTableSpec> map = new HashMap<>();
              for (KV<String, @Nullable SerializableTableSpec> elem : elements) {
                map.put(elem.getKey(), elem.getValue());
              }
              assertEquals(2, map.size());
              assertNotNull(map.get("default.valid_table"));
              assertNull(map.get("default.invalid..name///"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testMaximumCacheSizeCap() {
    Catalog catalog = getCatalog();
    for (int i = 1; i <= 6; i++) {
      catalog.createTable(TableIdentifier.of("default", "cap_table_" + i), ICEBERG_SCHEMA);
    }

    List<Row> rows = new ArrayList<>();
    for (int i = 1; i <= 6; i++) {
      rows.add(
          Row.withSchema(BEAM_SCHEMA)
              .addValues((long) i, "v_" + i, "default.cap_table_" + i)
              .build());
    }

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    int maxCacheSize = 3;
    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .setMaximumCacheSize(maxCacheSize)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(maxCacheSize, list.size());
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testUncappedByDefault() {
    Catalog catalog = getCatalog();
    for (int i = 1; i <= 10; i++) {
      catalog.createTable(TableIdentifier.of("default", "uncapped_table_" + i), ICEBERG_SCHEMA);
    }

    List<Row> rows = new ArrayList<>();
    for (int i = 1; i <= 10; i++) {
      rows.add(
          Row.withSchema(BEAM_SCHEMA)
              .addValues((long) i, "v_" + i, "default.uncapped_table_" + i)
              .build());
    }

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    // Without setting maximumCacheSize, all 10 distinct tables are emitted
    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(10, list.size());
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testNonExistentTableIsSkippedWithoutFailingBundle() {
    Catalog catalog = getCatalog();
    TableIdentifier validTable = TableIdentifier.of("default", "existing_table");
    catalog.createTable(validTable, ICEBERG_SCHEMA);

    List<Row> rows =
        ImmutableList.of(
            Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.existing_table").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.non_existent_table").build());

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    // Both existing and missing table entries are emitted; missing table has null spec
    PAssert.that(specs)
        .satisfies(
            elements -> {
              Map<String, @Nullable SerializableTableSpec> map = new HashMap<>();
              for (KV<String, @Nullable SerializableTableSpec> elem : elements) {
                map.put(elem.getKey(), elem.getValue());
              }
              assertEquals(2, map.size());
              assertNotNull(map.get("default.existing_table"));
              assertNull(map.get("default.non_existent_table"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testFiltersNullAndBlankTableIdentifiers() {
    TableIdentifier validTableId = TableIdentifier.of("default", "valid_dest_table");
    getCatalog().createTable(validTableId, ICEBERG_SCHEMA);

    List<Row> rows =
        ImmutableList.of(
            Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", null).build(),
            Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(3L, "v3", "   ").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(4L, "v4", "default.valid_dest_table").build());

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(1, list.size());
              assertEquals("default.valid_dest_table", list.get(0).getKey());
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testInvalidMaximumCacheSizeThrowsException() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .setMaximumCacheSize(0)
                .build());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .setMaximumCacheSize(-5)
                .build());
  }

  @Test
  public void testInvalidRefreshIntervalThrowsException() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .setRefreshInterval(Duration.ZERO)
                .build());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .setRefreshInterval(Duration.standardSeconds(-5))
                .build());
  }

  @Test
  public void testInvalidPollingBucketsThrowsException() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .setPollingBuckets(0)
                .build());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .setPollingBuckets(-2)
                .build());
  }

  @Test
  public void testConfigurablePollingBuckets() {
    Catalog catalog = getCatalog();
    TableIdentifier table1 = TableIdentifier.of("default", "bucket_t1");
    TableIdentifier table2 = TableIdentifier.of("default", "bucket_t2");
    catalog.createTable(table1, ICEBERG_SCHEMA);
    catalog.createTable(table2, ICEBERG_SCHEMA);

    List<Row> rows =
        ImmutableList.of(
            Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.bucket_t1").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.bucket_t2").build());

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .setPollingBuckets(2)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(2, list.size());
              Map<String, SerializableTableSpec> map =
                  list.stream().collect(ImmutableMap.toImmutableMap(KV::getKey, KV::getValue));
              assertTrue(map.containsKey("default.bucket_t1"));
              assertTrue(map.containsKey("default.bucket_t2"));
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testWindowPreservation() {
    Catalog catalog = getCatalog();
    TableIdentifier tableW1 = TableIdentifier.of("default", "table_w1");
    TableIdentifier tableW2 = TableIdentifier.of("default", "table_w2");

    catalog.createTable(tableW1, ICEBERG_SCHEMA);
    catalog.createTable(tableW2, ICEBERG_SCHEMA);

    Instant t1 = new Instant(1000);
    Instant t2 = new Instant(70000);

    PCollection<Row> input =
        pipeline
            .apply(
                Create.timestamped(
                    TimestampedValue.of(
                        Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.table_w1").build(),
                        t1),
                    TimestampedValue.of(
                        Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.table_w2").build(),
                        t2)))
            .setCoder(RowCoder.of(BEAM_SCHEMA))
            .apply(Window.into(FixedWindows.of(Duration.standardMinutes(1))));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs)
        .satisfies(
            elements -> {
              List<KV<String, @Nullable SerializableTableSpec>> list =
                  ImmutableList.copyOf(elements);
              assertEquals(2, list.size());
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testEmptyInputProducesEmptyOutput() {
    getCatalog().createTable(TABLE_ID, ICEBERG_SCHEMA);

    PCollection<Row> input = pipeline.apply(Create.empty(RowCoder.of(BEAM_SCHEMA)));

    PCollection<KV<String, @Nullable SerializableTableSpec>> specs =
        input.apply(
            TableMetadataDriver.builder()
                .setCatalogConfig(catalogConfig)
                .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
                .build());

    PAssert.that(specs).empty();

    pipeline.run();
  }

  @Test
  public void testDisplayData() {
    TableMetadataDriver driver =
        TableMetadataDriver.builder()
            .setCatalogConfig(catalogConfig)
            .setDynamicDestinations(SINGLE_TABLE_DYNAMIC_DESTINATIONS)
            .setMaximumCacheSize(42)
            .setRefreshInterval(Duration.standardMinutes(10))
            .setPollingBuckets(3)
            .build();

    DisplayData displayData = DisplayData.from(driver);
    Map<DisplayData.Identifier, DisplayData.Item> items = displayData.asMap();

    assertNotNull(displayData);
    boolean hasCacheSize = false;
    boolean hasRefreshInterval = false;
    boolean hasPollingBuckets = false;
    for (DisplayData.Item item : items.values()) {
      if ("maximumCacheSize".equals(item.getKey())) {
        assertEquals(42L, item.getValue());
        hasCacheSize = true;
      }
      if ("refreshInterval".equals(item.getKey())) {
        hasRefreshInterval = true;
      }
      if ("pollingBuckets".equals(item.getKey())) {
        assertEquals(3L, item.getValue());
        hasPollingBuckets = true;
      }
    }
    assertTrue(hasCacheSize);
    assertTrue(hasRefreshInterval);
    assertTrue(hasPollingBuckets);
  }

  @Test
  public void testViewAsMapIntegration() {
    PartitionSpec partitionSpec = PartitionSpec.builderFor(ICEBERG_SCHEMA).identity("data").build();
    getCatalog().createTable(TABLE_ID, ICEBERG_SCHEMA, partitionSpec);

    List<Row> rows =
        ImmutableList.of(
            Row.withSchema(BEAM_SCHEMA).addValues(10L, "partition_val_a", null).build(),
            Row.withSchema(BEAM_SCHEMA).addValues(20L, "partition_val_b", null).build());

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.asView(catalogConfig, SINGLE_TABLE_DYNAMIC_DESTINATIONS));

    String expectedTableIdString = IcebergUtils.tableIdentifierToString(TABLE_ID);

    PCollection<String> writtenFiles =
        input.apply(
            "WriteWithSideInputTable",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c)
                          throws Exception {
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        SerializableTableSpec spec = viewMap.get(expectedTableIdString);
                        assertNotNull(spec);

                        SideInputTable sideInputTable = new SideInputTable(spec);
                        PartitionKey partitionKey =
                            new PartitionKey(sideInputTable.spec(), sideInputTable.schema());
                        Record record = GenericRecord.create(sideInputTable.schema());
                        record.setField("id", row.getInt64("id"));
                        record.setField("data", row.getString("data"));
                        partitionKey.partition(record);

                        RecordWriter writer =
                            new RecordWriter(
                                sideInputTable,
                                FileFormat.PARQUET,
                                "side_input_test_file_" + row.getInt64("id"),
                                partitionKey,
                                ImmutableMap.of());
                        writer.write(record);
                        writer.close();

                        out.output(writer.getDataFile().path().toString());
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(writtenFiles)
        .satisfies(
            files -> {
              List<String> paths = ImmutableList.copyOf(files);
              assertEquals(2, paths.size());
              return null;
            });

    pipeline.run();
  }

  @Test
  public void testLatestSnapshotCombineFnKeepsHighestVersionOutOfOrder() {
    TableIdentifier tableIdA = TableIdentifier.of("default", "merge_table_a");
    Table realTableA = getCatalog().createTable(tableIdA, ICEBERG_SCHEMA);
    SerializableTableSpec baseA = TestFixtures.tableSpec(tableIdA, realTableA);
    SerializableTableSpec specAOld = baseA.toBuilder().setLastUpdatedMillis(1000L).build();
    SerializableTableSpec specANew = baseA.toBuilder().setLastUpdatedMillis(2000L).build();

    TableIdentifier tableIdB = TableIdentifier.of("default", "merge_table_b");
    Table realTableB = getCatalog().createTable(tableIdB, ICEBERG_SCHEMA);
    SerializableTableSpec baseB = TestFixtures.tableSpec(tableIdB, realTableB);
    SerializableTableSpec specB = baseB.toBuilder().setLastUpdatedMillis(1500L).build();

    TableMetadataDriver.LatestSnapshotCombineFn fn =
        new TableMetadataDriver.LatestSnapshotCombineFn();

    assertTrue(fn.defaultValue().isEmpty());

    KV<Long, Map<String, SerializableTableSpec>> v1 =
        KV.of(1L, ImmutableMap.of("tableA", specAOld));
    KV<Long, Map<String, SerializableTableSpec>> v2 =
        KV.of(2L, ImmutableMap.of("tableA", specAOld, "tableB", specB));
    // Version 3 evicts tableB and updates tableA.
    KV<Long, Map<String, SerializableTableSpec>> v3 =
        KV.of(3L, ImmutableMap.of("tableA", specANew));

    // Out-of-order arrival: v2 then stale v1 keeps v2 (tableB is not lost).
    KV<Long, Map<String, SerializableTableSpec>> accum = fn.createAccumulator();
    accum = fn.addInput(accum, v2);
    accum = fn.addInput(accum, v1);
    assertEquals(v2.getValue(), fn.extractOutput(accum));

    // Newer eviction snapshot v3 replaces v2 even though v3 has fewer keys.
    accum = fn.addInput(accum, v3);
    assertEquals(v3.getValue(), fn.extractOutput(accum));

    // Stale pre-eviction v2 arriving late cannot resurrect tableB.
    accum = fn.addInput(accum, v2);
    assertEquals(v3.getValue(), fn.extractOutput(accum));

    // Commutative mergeAccumulators picks the highest version regardless of input order.
    Map<String, SerializableTableSpec> mergedForward =
        fn.extractOutput(fn.mergeAccumulators(ImmutableList.of(v1, v2, v3)));
    Map<String, SerializableTableSpec> mergedReverse =
        fn.extractOutput(fn.mergeAccumulators(ImmutableList.of(v3, v2, v1)));
    assertEquals(v3.getValue(), mergedForward);
    assertEquals(mergedForward, mergedReverse);
  }

  @Test
  public void testIsNewerComparesTimestampAndSchemaId() {
    TableIdentifier tableId = TableIdentifier.of("default", "tie_break_table");
    Table realTable = getCatalog().createTable(tableId, ICEBERG_SCHEMA);
    SerializableTableSpec baseSpec = TestFixtures.tableSpec(tableId, realTable);
    SerializableTableSpec specT1S0 =
        baseSpec.toBuilder().setLastUpdatedMillis(1000L).setSchemaId(0).build();
    SerializableTableSpec specT1S1 =
        baseSpec.toBuilder().setLastUpdatedMillis(1000L).setSchemaId(1).build();
    SerializableTableSpec specT2S0 =
        baseSpec.toBuilder().setLastUpdatedMillis(2000L).setSchemaId(0).build();

    assertTrue(TableMetadataDriver.isNewer(specT2S0, specT1S1));
    assertFalse(TableMetadataDriver.isNewer(specT1S1, specT2S0));
    assertTrue(TableMetadataDriver.isNewer(specT1S1, specT1S0));
    assertFalse(TableMetadataDriver.isNewer(specT1S0, specT1S1));
    assertFalse(TableMetadataDriver.isNewer(specT1S0, specT1S0));
  }

  @Test
  public void testUnusedTablesEvictedFromStreamingCache() {
    TableIdentifier tableIdA = TableIdentifier.of("default", "evict_table_a");
    TableIdentifier tableIdB = TableIdentifier.of("default", "evict_table_b");
    getCatalog().createTable(tableIdA, ICEBERG_SCHEMA);
    getCatalog().createTable(tableIdB, ICEBERG_SCHEMA);

    String tableAStr = IcebergUtils.tableIdentifierToString(tableIdA);
    String tableBStr = IcebergUtils.tableIdentifierToString(tableIdB);

    Duration refreshInterval = Duration.standardSeconds(5);
    ControllableTestClock.setTime(1000L);
    ControllableTestClock testClock = new ControllableTestClock();

    Row rowSeedA = Row.withSchema(BEAM_SCHEMA).addValues(0L, "seed_a", tableAStr).build();
    Row rowSeedB = Row.withSchema(BEAM_SCHEMA).addValues(0L, "seed_b", tableBStr).build();
    Row rowA1 = Row.withSchema(BEAM_SCHEMA).addValues(1L, "a1", tableAStr).build();
    Row rowB1 = Row.withSchema(BEAM_SCHEMA).addValues(2L, "b1", tableBStr).build();
    Row rowTriggerEvictA =
        Row.withSchema(BEAM_SCHEMA).addValues(3L, "trigger_evict_a", tableAStr).build();
    Row rowA2 = Row.withSchema(BEAM_SCHEMA).addValues(4L, "a2", tableAStr).build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(rowSeedA, rowSeedB)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowA1, rowB1)
            .advanceProcessingTime(Duration.standardSeconds(6))
            .addElements(rowTriggerEvictA)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowA2)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .advanceWatermarkToInfinity();

    PCollection<Row> input =
        pipeline
            .apply("StreamInput", stream)
            .apply(
                "AdvanceClockOnTriggerRow",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row row, OutputReceiver<Row> out) {
                        if ("trigger_evict_a".equals(row.getString("data"))) {
                          ControllableTestClock.setTime(20000L);
                        }
                        out.output(row);
                      }
                    }))
            .setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.asView(
                TableMetadataDriver.builder()
                    .setCatalogConfig(catalogConfig)
                    .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                    .setRefreshInterval(refreshInterval)
                    .build(),
                testClock));

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        String data = row.getString("data");
                        if ("seed_a".equals(data)
                            || "seed_b".equals(data)
                            || "trigger_evict_a".equals(data)) {
                          return;
                        }
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        boolean hasA = viewMap.containsKey(tableAStr);
                        boolean hasB = viewMap.containsKey(tableBStr);
                        out.output(data + ":hasA=" + hasA + ",hasB=" + hasB);
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved)
        .containsInAnyOrder(
            "a1:hasA=true,hasB=true", "b1:hasA=true,hasB=true", "a2:hasA=true,hasB=false");

    pipeline.run();
  }

  @Test
  public void testBatchAllNonExistentTablesEmitsEmptyMapWithoutBlockingConsumer() {
    List<Row> rows =
        ImmutableList.of(
            Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", "default.missing_1").build(),
            Row.withSchema(BEAM_SCHEMA).addValues(2L, "v2", "default.missing_2").build());

    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView", TableMetadataDriver.asView(catalogConfig, DYNAMIC_DESTINATIONS));

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        out.output("size=" + viewMap.size());
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved).containsInAnyOrder("size=0", "size=0");

    pipeline.run();
  }

  @Test
  public void testAsViewWithDriverInstance() {
    TableIdentifier tableId = TableIdentifier.of("default", "as_view_driver_test");
    getCatalog().createTable(tableId, ICEBERG_SCHEMA);
    String tableStr = IcebergUtils.tableIdentifierToString(tableId);

    List<Row> rows =
        ImmutableList.of(Row.withSchema(BEAM_SCHEMA).addValues(1L, "v1", tableStr).build());
    PCollection<Row> input = pipeline.apply(Create.of(rows)).setCoder(RowCoder.of(BEAM_SCHEMA));

    TableMetadataDriver driver =
        TableMetadataDriver.builder()
            .setCatalogConfig(catalogConfig)
            .setDynamicDestinations(DYNAMIC_DESTINATIONS)
            .build();

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply("CreateMetadataView", driver.asView());

    PCollection<Boolean> hasTable =
        input.apply(
            "CheckSideInput",
            ParDo.of(
                    new DoFn<Row, Boolean>() {
                      @ProcessElement
                      public void processElement(OutputReceiver<Boolean> out, ProcessContext c) {
                        out.output(c.sideInput(metadataView).containsKey(tableStr));
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(hasTable).containsInAnyOrder(true);
    pipeline.run();
  }

  @Test
  public void testStreamingMissingTableSignalDoesNotEvictBeforeExpirationCutoff() {
    TableIdentifier tableId = TableIdentifier.of("default", "dropped_table");
    getCatalog().createTable(tableId, ICEBERG_SCHEMA);
    String tableStr = IcebergUtils.tableIdentifierToString(tableId);

    Duration refreshInterval = Duration.standardSeconds(2);
    ControllableTestClock.setTime(1000L);
    ControllableTestClock testClock = new ControllableTestClock();

    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1L, "initial", tableStr).build();
    Row rowDrop = Row.withSchema(BEAM_SCHEMA).addValues(2L, "trigger_drop", tableStr).build();
    Row rowPostDrop = Row.withSchema(BEAM_SCHEMA).addValues(3L, "post_drop", tableStr).build();
    Row rowTriggerEvict =
        Row.withSchema(BEAM_SCHEMA).addValues(4L, "trigger_evict", tableStr).build();
    Row rowAfterCutoff =
        Row.withSchema(BEAM_SCHEMA).addValues(5L, "after_cutoff", tableStr).build();

    TestStream<Row> stream =
        TestStream.create(RowCoder.of(BEAM_SCHEMA))
            .advanceWatermarkTo(new Instant(0))
            .addElements(row1)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowDrop)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowPostDrop)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowTriggerEvict)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .addElements(rowAfterCutoff)
            .advanceProcessingTime(Duration.standardSeconds(3))
            .advanceWatermarkToInfinity();

    PCollection<Row> input =
        pipeline
            .apply("StreamInput", stream)
            .apply(
                "ControlClockAndCatalogOnTriggerRows",
                ParDo.of(
                    new DoFn<Row, Row>() {
                      @ProcessElement
                      public void processElement(@Element Row row, OutputReceiver<Row> out) {
                        String data = row.getString("data");
                        if ("trigger_drop".equals(data)) {
                          ControllableTestClock.setTime(2000L);
                          catalogConfig
                              .catalog()
                              .dropTable(
                                  IcebergUtils.parseTableIdentifier("default.dropped_table"));
                        } else if ("trigger_evict".equals(data)) {
                          ControllableTestClock.setTime(20000L);
                        }
                        out.output(row);
                      }
                    }))
            .setCoder(RowCoder.of(BEAM_SCHEMA));

    PCollectionView<Map<String, SerializableTableSpec>> metadataView =
        input.apply(
            "CreateMetadataView",
            TableMetadataDriver.asView(
                TableMetadataDriver.builder()
                    .setCatalogConfig(catalogConfig)
                    .setDynamicDestinations(DYNAMIC_DESTINATIONS)
                    .setRefreshInterval(refreshInterval)
                    .build(),
                testClock));

    PCollection<String> consumerObserved =
        input.apply(
            "ConsumeSideInput",
            ParDo.of(
                    new DoFn<Row, String>() {
                      @ProcessElement
                      public void processElement(
                          @Element Row row, OutputReceiver<String> out, ProcessContext c) {
                        String data = row.getString("data");
                        if ("trigger_drop".equals(data) || "trigger_evict".equals(data)) {
                          return;
                        }
                        Map<String, SerializableTableSpec> viewMap = c.sideInput(metadataView);
                        out.output(data + ":hasTable=" + viewMap.containsKey(tableStr));
                      }
                    })
                .withSideInputs(metadataView));

    PAssert.that(consumerObserved)
        .containsInAnyOrder(
            "initial:hasTable=true", "post_drop:hasTable=true", "after_cutoff:hasTable=false");

    pipeline.run();
  }

  @Test
  public void testExtractTableIdsWorkerLocalPreFiltering() {
    TestStream.Builder<Row> streamBuilder = TestStream.create(BEAM_SCHEMA);
    for (int i = 0; i < 1000; i++) {
      streamBuilder =
          streamBuilder.addElements(
              Row.withSchema(BEAM_SCHEMA).addValues((long) i, "data", "default.table").build());
    }
    TestStream<Row> testStream = streamBuilder.advanceWatermarkToInfinity();

    PCollection<String> tableIds =
        pipeline
            .apply(testStream)
            .apply(
                ParDo.of(
                    new TableMetadataDriver.ExtractTableIdsDoFn(
                        SINGLE_TABLE_DYNAMIC_DESTINATIONS, Duration.standardMinutes(5))));

    // With worker-local pre-filtering, 1,000 rows emit at most 1 string per worker thread
    // rather than 1,000 strings
    PAssert.that(tableIds)
        .satisfies(
            actual -> {
              List<String> list = ImmutableList.copyOf(actual);
              for (String id : list) {
                assertEquals("default.table", id);
              }
              assertThat(list.size(), Matchers.lessThanOrEqualTo(100));
              return null;
            });

    PCollection<String> distinctIds =
        tableIds.apply(Deduplicate.<String>values().withDuration(Duration.standardMinutes(5)));
    PAssert.that(distinctIds).containsInAnyOrder("default.table");
    pipeline.run();
  }

  @Test
  public void testExtractTableIdsMultipleTables() {
    TestStream.Builder<Row> streamBuilder = TestStream.create(BEAM_SCHEMA);
    for (int i = 0; i < 100; i++) {
      streamBuilder =
          streamBuilder.addElements(
              Row.withSchema(BEAM_SCHEMA).addValues((long) i, "data", "default.table_a").build(),
              Row.withSchema(BEAM_SCHEMA)
                  .addValues((long) (i + 100), "data", "default.table_b")
                  .build());
    }
    TestStream<Row> testStream = streamBuilder.advanceWatermarkToInfinity();

    PCollection<String> tableIds =
        pipeline
            .apply(testStream)
            .apply(
                ParDo.of(
                    new TableMetadataDriver.ExtractTableIdsDoFn(
                        DYNAMIC_DESTINATIONS, Duration.standardMinutes(5))));

    PCollection<String> distinctIds =
        tableIds.apply(Deduplicate.<String>values().withDuration(Duration.standardMinutes(5)));
    PAssert.that(distinctIds).containsInAnyOrder("default.table_a", "default.table_b");
    pipeline.run();
  }

  @Test
  public void testExtractTableIdsCacheExpiration() {
    TableMetadataDriver.ExtractTableIdsDoFn doFn =
        new TableMetadataDriver.ExtractTableIdsDoFn(
            SINGLE_TABLE_DYNAMIC_DESTINATIONS, Duration.standardMinutes(10));
    ControllableTestClock testClock = new ControllableTestClock();
    ControllableTestClock.setTime(1000L);
    doFn.setClock(testClock);

    List<String> outputs = new ArrayList<>();
    DoFn.OutputReceiver<String> receiver =
        new DoFn.OutputReceiver<String>() {
          @Override
          public void output(String output) {
            outputs.add(output);
          }

          @Override
          public void outputWithTimestamp(String output, Instant timestamp) {
            outputs.add(output);
          }

          @Override
          public org.apache.beam.sdk.values.OutputBuilder<String> builder(String output) {
            throw new UnsupportedOperationException();
          }
        };

    Row row1 = Row.withSchema(BEAM_SCHEMA).addValues(1L, "data", "default.table").build();
    Row row2 = Row.withSchema(BEAM_SCHEMA).addValues(2L, "data", "default.table").build();
    Row row3 = Row.withSchema(BEAM_SCHEMA).addValues(3L, "data", "default.table").build();

    doFn.setup();
    doFn.processElement(row1, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING, Instant.now(), receiver);
    assertEquals(1, outputs.size());
    assertEquals("default.table", outputs.get(0));

    // Second element should be suppressed by worker-local cache
    doFn.processElement(row2, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING, Instant.now(), receiver);
    assertEquals(1, outputs.size());

    // Advance clock beyond interval / 2 (5 minutes)
    ControllableTestClock.setTime(1000L + Duration.standardMinutes(6).getMillis());

    // Third element arrives after expiration -> should be emitted
    doFn.processElement(row3, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING, Instant.now(), receiver);
    assertEquals(2, outputs.size());
    assertEquals("default.table", outputs.get(1));
  }

  @Test
  public void testExtractTableIdsIgnoresNullAndWhitespace() {
    List<Row> rows = new ArrayList<>();
    rows.add(Row.withSchema(BEAM_SCHEMA).addValues(1L, "data", (String) null).build());
    rows.add(Row.withSchema(BEAM_SCHEMA).addValues(2L, "data", "").build());
    rows.add(Row.withSchema(BEAM_SCHEMA).addValues(3L, "data", "   ").build());

    PCollection<String> tableIds =
        pipeline
            .apply(Create.of(rows))
            .apply(
                ParDo.of(
                    new TableMetadataDriver.ExtractTableIdsDoFn(
                        DYNAMIC_DESTINATIONS, Duration.standardMinutes(5))));

    PAssert.that(tableIds).empty();
    pipeline.run();
  }
}
