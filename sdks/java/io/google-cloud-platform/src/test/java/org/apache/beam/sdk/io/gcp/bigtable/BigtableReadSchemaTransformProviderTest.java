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
package org.apache.beam.sdk.io.gcp.bigtable;

import static org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.CELL_SCHEMA;
import static org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.FLATTENED_ROW_SCHEMA;
import static org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.ROW_SCHEMA;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.bigtable.v2.RowFilter;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClient;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminSettings;
import com.google.cloud.bigtable.admin.v2.models.CreateTableRequest;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.models.RowMutation;
import com.google.cloud.bigtable.emulator.v2.BigtableEmulatorRule;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransform;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransformConfiguration;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransformConfiguration.KeyRange;
import org.apache.beam.sdk.io.range.ByteKey;
import org.apache.beam.sdk.io.range.ByteKeyRange;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link BigtableReadSchemaTransformProvider}. */
@RunWith(JUnit4.class)
public class BigtableReadSchemaTransformProviderTest {

  private static final String PROJECT_ID = "test-project";
  private static final String INSTANCE_ID = "test-instance";
  private static final String TABLE_ID = "test-table";
  private static final String CF1 = "cf1";
  private static final String CF2 = "cf2";
  private static final List<String> TEST_KEYS =
      Arrays.asList("row-a", "row-b", "row-c", "row-d", "row-e");

  @ClassRule
  public static final BigtableEmulatorRule BIGTABLE_EMULATOR = BigtableEmulatorRule.create();

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static BigtableTableAdminClient adminClient;
  private static BigtableDataClient dataClient;

  @BeforeClass
  public static void setUpEmulator() throws IOException {
    BigtableTableAdminSettings adminSettings =
        BigtableTableAdminSettings.newBuilderForEmulator(BIGTABLE_EMULATOR.getPort())
            .setProjectId(PROJECT_ID)
            .setInstanceId(INSTANCE_ID)
            .build();
    adminClient = BigtableTableAdminClient.create(adminSettings);

    BigtableDataSettings dataSettings =
        BigtableDataSettings.newBuilderForEmulator(BIGTABLE_EMULATOR.getPort())
            .setProjectId(PROJECT_ID)
            .setInstanceId(INSTANCE_ID)
            .build();
    dataClient = BigtableDataClient.create(dataSettings);

    adminClient.createTable(CreateTableRequest.of(TABLE_ID).addFamily(CF1).addFamily(CF2));
    for (String key : TEST_KEYS) {
      dataClient.mutateRow(
          RowMutation.create(TABLE_ID, key)
              .setCell(CF1, "col1", 1000L, key + "-old")
              .setCell(CF1, "col1", 2000L, key + "-new")
              .setCell(CF2, "col2", 1000L, key + "-cf2"));
    }
  }

  @AfterClass
  public static void tearDownEmulator() {
    BigtableServiceFactory.closeAll();
    if (dataClient != null) {
      dataClient.close();
    }
    if (adminClient != null) {
      adminClient.close();
    }
  }

  private static String emulatorHost() {
    return "localhost:" + BIGTABLE_EMULATOR.getPort();
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static Row expectedFlattenedRow(
      String key, String family, String qualifier, List<Row> cells) {
    return expectedFlattenedRow(utf8(key), family, qualifier, cells);
  }

  private static Row expectedFlattenedRow(
      byte[] key, String family, String qualifier, List<Row> cells) {
    return Row.withSchema(FLATTENED_ROW_SCHEMA)
        .withFieldValue("key", key)
        .withFieldValue("family_name", family)
        .withFieldValue("column_qualifier", utf8(qualifier))
        .withFieldValue("cells", cells)
        .build();
  }

  private static Row expectedCell(String value, long timestampMicros) {
    return Row.withSchema(CELL_SCHEMA)
        .withFieldValue("value", value.getBytes(StandardCharsets.UTF_8))
        .withFieldValue("timestamp_micros", timestampMicros)
        .build();
  }

  private static BigtableReadSchemaTransformConfiguration.Builder baseConfigBuilder() {
    return BigtableReadSchemaTransformConfiguration.builder()
        .setProjectId(PROJECT_ID)
        .setInstanceId(INSTANCE_ID)
        .setTableId(TABLE_ID);
  }

  @Test
  public void testConfigurationSchema() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    Schema schema = provider.configurationSchema();

    assertFalse(schema.getField("project_id").getType().getNullable());
    assertFalse(schema.getField("instance_id").getType().getNullable());
    assertFalse(schema.getField("table_id").getType().getNullable());

    assertTrue(schema.getField("flatten").getType().getNullable());
    assertTrue(schema.getField("row_filter").getType().getNullable());
    assertEquals(Schema.TypeName.STRING, schema.getField("row_filter").getType().getTypeName());

    assertTrue(schema.getField("app_profile_id").getType().getNullable());
    assertEquals(Schema.TypeName.STRING, schema.getField("app_profile_id").getType().getTypeName());

    assertTrue(schema.getField("max_buffer_element_count").getType().getNullable());
    assertEquals(
        Schema.TypeName.INT32, schema.getField("max_buffer_element_count").getType().getTypeName());

    Schema.Field keyRangesField = schema.getField("key_ranges");
    assertTrue(keyRangesField.getType().getNullable());
    assertEquals(Schema.TypeName.ARRAY, keyRangesField.getType().getTypeName());
    Schema.FieldType elementType = keyRangesField.getType().getCollectionElementType();
    assertNotNull(elementType);
    assertFalse(elementType.getNullable());
    assertEquals(Schema.TypeName.ROW, elementType.getTypeName());
    Schema keyRangeSchema = elementType.getRowSchema();
    assertNotNull(keyRangeSchema);
    assertEquals(2, keyRangeSchema.getFieldCount());
    assertEquals("start_key", keyRangeSchema.getField(0).getName());
    assertEquals("end_key", keyRangeSchema.getField(1).getName());
    assertEquals(
        Schema.TypeName.BYTES, keyRangeSchema.getField("start_key").getType().getTypeName());
    assertEquals(Schema.TypeName.BYTES, keyRangeSchema.getField("end_key").getType().getTypeName());
    assertTrue(keyRangeSchema.getField("start_key").getType().getNullable());
    assertTrue(keyRangeSchema.getField("end_key").getType().getNullable());
  }

  @Test
  public void testBuildBigtableReadDefaults() {
    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider().from(baseConfigBuilder().build());

    BigtableIO.Read read = transform.buildBigtableRead();

    assertEquals("test-project", read.getBigtableConfig().getProjectId().get());
    assertEquals("test-instance", read.getBigtableConfig().getInstanceId().get());
    assertEquals("test-table", read.getBigtableReadOptions().getTableId().get());
    assertNull(read.getBigtableConfig().getAppProfileId());
    assertNull(read.getBigtableReadOptions().getRowFilter());
    assertNull(read.getBigtableReadOptions().getRowFilterTextProto());
    assertEquals(
        Collections.singletonList(ByteKeyRange.ALL_KEYS),
        read.getBigtableReadOptions().getKeyRanges().get());
    assertNull(read.getBigtableReadOptions().getMaxBufferElementCount());
    read.getBigtableConfig().validate();
    read.getBigtableReadOptions().validate();
  }

  @Test
  public void testBuildBigtableReadDefaultsFromRow() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    Schema configSchema = provider.configurationSchema();

    Row configRow =
        Row.withSchema(configSchema)
            .withFieldValue("project_id", "test-project")
            .withFieldValue("instance_id", "test-instance")
            .withFieldValue("table_id", "test-table")
            .build();

    BigtableReadSchemaTransform transform = (BigtableReadSchemaTransform) provider.from(configRow);
    BigtableIO.Read read = transform.buildBigtableRead();

    assertEquals("test-project", read.getBigtableConfig().getProjectId().get());
    assertEquals("test-instance", read.getBigtableConfig().getInstanceId().get());
    assertEquals("test-table", read.getBigtableReadOptions().getTableId().get());
    assertNull(read.getBigtableConfig().getAppProfileId());
    assertNull(read.getBigtableReadOptions().getRowFilter());
    assertEquals(
        Collections.singletonList(ByteKeyRange.ALL_KEYS),
        read.getBigtableReadOptions().getKeyRanges().get());
    assertNull(read.getBigtableReadOptions().getMaxBufferElementCount());
    read.getBigtableConfig().validate();
    read.getBigtableReadOptions().validate();
  }

  @Test
  public void testBuildBigtableReadWithRowFilter() {
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder().setRowFilter("cells_per_column_limit_filter: 1").build();

    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform) new BigtableReadSchemaTransformProvider().from(config);
    BigtableIO.Read read = transform.buildBigtableRead();

    RowFilter expected = RowFilter.newBuilder().setCellsPerColumnLimitFilter(1).build();
    assertNotNull(read.getBigtableReadOptions().getRowFilter());
    assertEquals(expected, read.getBigtableReadOptions().getRowFilter().get());
  }

  @Test
  public void testBuildBigtableReadWithChainedRowFilter() {
    String filterTextProto =
        "chain { filters { family_name_regex_filter: \"cf1\" }"
            + " filters { cells_per_column_limit_filter: 2 } }";
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder().setRowFilter(filterTextProto).build();

    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform) new BigtableReadSchemaTransformProvider().from(config);
    BigtableIO.Read read = transform.buildBigtableRead();

    RowFilter expected =
        RowFilter.newBuilder()
            .setChain(
                RowFilter.Chain.newBuilder()
                    .addFilters(RowFilter.newBuilder().setFamilyNameRegexFilter("cf1"))
                    .addFilters(RowFilter.newBuilder().setCellsPerColumnLimitFilter(2)))
            .build();
    assertNotNull(read.getBigtableReadOptions().getRowFilter());
    assertEquals(expected, read.getBigtableReadOptions().getRowFilter().get());
  }

  @Test
  public void testBuildBigtableReadWithAppProfileId() {
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder().setAppProfileId("my-app-profile").build();

    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform) new BigtableReadSchemaTransformProvider().from(config);
    BigtableIO.Read read = transform.buildBigtableRead();

    assertNotNull(read.getBigtableConfig().getAppProfileId());
    assertEquals("my-app-profile", read.getBigtableConfig().getAppProfileId().get());
  }

  @Test
  public void testBuildBigtableReadWithKeyRanges() {
    List<KeyRange> keyRanges =
        Arrays.asList(
            KeyRange.builder().setStartKey(null).setEndKey(utf8("b")).build(),
            KeyRange.builder().setStartKey(utf8("b")).setEndKey(utf8("m")).build(),
            KeyRange.builder().setStartKey(utf8("z")).setEndKey(new byte[0]).build());
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder().setKeyRanges(keyRanges).build();

    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform) new BigtableReadSchemaTransformProvider().from(config);
    BigtableIO.Read read = transform.buildBigtableRead();

    List<ByteKeyRange> expected =
        Arrays.asList(
            ByteKeyRange.of(ByteKey.EMPTY, ByteKey.copyFrom(utf8("b"))),
            ByteKeyRange.of(ByteKey.copyFrom(utf8("b")), ByteKey.copyFrom(utf8("m"))),
            ByteKeyRange.of(ByteKey.copyFrom(utf8("z")), ByteKey.EMPTY));
    assertEquals(expected, read.getBigtableReadOptions().getKeyRanges().get());
  }

  @Test
  public void testBuildBigtableReadWithOpenEndedAndRandomByteKeyRanges() {
    KeyRange allKeys = KeyRange.builder().build();
    BigtableReadSchemaTransform allKeysTransform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider()
                .from(baseConfigBuilder().setKeyRanges(Collections.singletonList(allKeys)).build());
    assertEquals(
        Collections.singletonList(ByteKeyRange.ALL_KEYS),
        allKeysTransform.buildBigtableRead().getBigtableReadOptions().getKeyRanges().get());

    // Non-UTF-8 arbitrary bytes (e.g. 0x00, 0x80, 0xff) are preserved losslessly.
    byte[] startBytes = new byte[] {0x00, (byte) 0x80, (byte) 0xff};
    byte[] endBytes = new byte[] {(byte) 0xfe, (byte) 0xff, 0x00};
    KeyRange binaryRange = KeyRange.builder().setStartKey(startBytes).setEndKey(endBytes).build();
    BigtableReadSchemaTransform binaryTransform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider()
                .from(
                    baseConfigBuilder()
                        .setKeyRanges(Collections.singletonList(binaryRange))
                        .build());
    assertEquals(
        Collections.singletonList(
            ByteKeyRange.of(ByteKey.copyFrom(startBytes), ByteKey.copyFrom(endBytes))),
        binaryTransform.buildBigtableRead().getBigtableReadOptions().getKeyRanges().get());

    // Unsorted non-overlapping ranges are valid.
    List<KeyRange> unsortedRanges =
        Arrays.asList(
            KeyRange.builder().setStartKey(utf8("n")).setEndKey(utf8("z")).build(),
            KeyRange.builder().setStartKey(utf8("a")).setEndKey(utf8("m")).build());
    BigtableReadSchemaTransform unsortedTransform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider()
                .from(baseConfigBuilder().setKeyRanges(unsortedRanges).build());
    assertEquals(
        Arrays.asList(
            ByteKeyRange.of(ByteKey.copyFrom(utf8("n")), ByteKey.copyFrom(utf8("z"))),
            ByteKeyRange.of(ByteKey.copyFrom(utf8("a")), ByteKey.copyFrom(utf8("m")))),
        unsortedTransform.buildBigtableRead().getBigtableReadOptions().getKeyRanges().get());
  }

  @Test
  public void testBuildBigtableReadWithMaxBufferElementCount() {
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder().setMaxBufferElementCount(100).build();

    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform) new BigtableReadSchemaTransformProvider().from(config);
    BigtableIO.Read read = transform.buildBigtableRead();

    assertEquals(Integer.valueOf(100), read.getBigtableReadOptions().getMaxBufferElementCount());
  }

  @Test
  public void testBuildBigtableReadWithAllOptionsFromRow() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    Schema configSchema = provider.configurationSchema();
    Schema keyRangeSchema =
        configSchema.getField("key_ranges").getType().getCollectionElementType().getRowSchema();

    Row range1 =
        Row.withSchema(keyRangeSchema)
            .withFieldValue("start_key", utf8("key-a"))
            .withFieldValue("end_key", utf8("key-m"))
            .build();
    Row range2 =
        Row.withSchema(keyRangeSchema)
            .withFieldValue("start_key", utf8("key-n"))
            .withFieldValue("end_key", null)
            .build();

    Row configRow =
        Row.withSchema(configSchema)
            .withFieldValue("project_id", "my-project")
            .withFieldValue("instance_id", "my-instance")
            .withFieldValue("table_id", "my-table")
            .withFieldValue("flatten", false)
            .withFieldValue("row_filter", "row_key_regex_filter: \"^key-.*\"")
            .withFieldValue("app_profile_id", "analytics-profile")
            .withFieldValue("key_ranges", Arrays.asList(range1, range2))
            .withFieldValue("max_buffer_element_count", 250)
            .build();

    BigtableReadSchemaTransform transform = (BigtableReadSchemaTransform) provider.from(configRow);
    BigtableIO.Read read = transform.buildBigtableRead();

    assertEquals("my-project", read.getBigtableConfig().getProjectId().get());
    assertEquals("my-instance", read.getBigtableConfig().getInstanceId().get());
    assertEquals("my-table", read.getBigtableReadOptions().getTableId().get());
    assertEquals("analytics-profile", read.getBigtableConfig().getAppProfileId().get());
    assertEquals(
        RowFilter.newBuilder().setRowKeyRegexFilter(ByteString.copyFromUtf8("^key-.*")).build(),
        read.getBigtableReadOptions().getRowFilter().get());
    assertEquals(
        Arrays.asList(
            ByteKeyRange.of(
                ByteKey.copyFrom("key-a".getBytes(StandardCharsets.UTF_8)),
                ByteKey.copyFrom("key-m".getBytes(StandardCharsets.UTF_8))),
            ByteKeyRange.of(
                ByteKey.copyFrom("key-n".getBytes(StandardCharsets.UTF_8)), ByteKey.EMPTY)),
        read.getBigtableReadOptions().getKeyRanges().get());
    assertEquals(Integer.valueOf(250), read.getBigtableReadOptions().getMaxBufferElementCount());
    read.getBigtableConfig().validate();
    read.getBigtableReadOptions().validate();
  }

  @Test
  public void testInvalidRequiredFields() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    List<BigtableReadSchemaTransformConfiguration> invalidConfigs =
        Arrays.asList(
            baseConfigBuilder().setProjectId("").build(),
            baseConfigBuilder().setInstanceId("").build(),
            baseConfigBuilder().setTableId("").build());

    for (BigtableReadSchemaTransformConfiguration config : invalidConfigs) {
      assertThrows(IllegalArgumentException.class, () -> provider.from(config));
    }
  }

  @Test
  public void testInvalidRowFilter() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    List<String> invalidFilters =
        Arrays.asList("", "   ", "# comment only", "unknown_field: 1", "chain { unclosed_brace");

    for (String filter : invalidFilters) {
      BigtableReadSchemaTransformConfiguration config =
          baseConfigBuilder().setRowFilter(filter).build();
      assertThrows(IllegalArgumentException.class, () -> provider.from(config));
    }
  }

  @Test
  public void testInvalidAppProfileId() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    for (String appProfileId : Arrays.asList("", "   ")) {
      BigtableReadSchemaTransformConfiguration config =
          baseConfigBuilder().setAppProfileId(appProfileId).build();
      assertThrows(IllegalArgumentException.class, () -> provider.from(config));
    }
  }

  @Test
  public void testInvalidKeyRanges() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    List<List<KeyRange>> invalidRanges =
        Arrays.asList(
            // Empty list
            Collections.emptyList(),
            // Null element
            Collections.singletonList(null),
            // Inverted range (start > end)
            Collections.singletonList(
                KeyRange.builder().setStartKey(utf8("z")).setEndKey(utf8("a")).build()),
            // Equal start and end
            Collections.singletonList(
                KeyRange.builder().setStartKey(utf8("a")).setEndKey(utf8("a")).build()),
            // Overlapping ranges
            Arrays.asList(
                KeyRange.builder().setStartKey(utf8("a")).setEndKey(utf8("d")).build(),
                KeyRange.builder().setStartKey(utf8("c")).setEndKey(utf8("f")).build()),
            // Overlapping ranges specified out of order
            Arrays.asList(
                KeyRange.builder().setStartKey(utf8("c")).setEndKey(utf8("f")).build(),
                KeyRange.builder().setStartKey(utf8("a")).setEndKey(utf8("d")).build()),
            // Overlapping with open-ended end
            Arrays.asList(
                KeyRange.builder().setStartKey(utf8("a")).build(),
                KeyRange.builder().setStartKey(utf8("b")).setEndKey(utf8("c")).build()),
            // Duplicate ranges
            Arrays.asList(
                KeyRange.builder().setStartKey(utf8("a")).setEndKey(utf8("b")).build(),
                KeyRange.builder().setStartKey(utf8("a")).setEndKey(utf8("b")).build()));

    for (List<KeyRange> ranges : invalidRanges) {
      BigtableReadSchemaTransformConfiguration config =
          baseConfigBuilder().setKeyRanges(ranges).build();
      assertThrows(IllegalArgumentException.class, () -> provider.from(config));
    }
  }

  @Test
  public void testInvalidMaxBufferElementCount() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    for (int count : Arrays.asList(0, -1, Integer.MIN_VALUE)) {
      BigtableReadSchemaTransformConfiguration config =
          baseConfigBuilder().setMaxBufferElementCount(count).build();
      assertThrows(IllegalArgumentException.class, () -> provider.from(config));
    }
  }

  @Test
  public void testReadWithRowFilterOnEmulator() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder()
            .setRowFilter(
                "chain { filters { family_name_regex_filter: \"cf1\" }"
                    + " filters { cells_per_column_limit_filter: 1 } }")
            .build();

    BigtableReadSchemaTransform transform =
        ((BigtableReadSchemaTransform) provider.from(config)).withEmulator(emulatorHost());
    PCollection<Row> output = PCollectionRowTuple.empty(pipeline).apply(transform).get("output");

    List<Row> expected =
        TEST_KEYS.stream()
            .map(
                key ->
                    expectedFlattenedRow(
                        key,
                        CF1,
                        "col1",
                        Collections.singletonList(expectedCell(key + "-new", 2000L))))
            .collect(Collectors.toList());

    PAssert.that(output).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testReadWithKeyRangesOnEmulator() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder()
            .setKeyRanges(
                Arrays.asList(
                    KeyRange.builder().setStartKey(utf8("row-b")).setEndKey(utf8("row-c")).build(),
                    KeyRange.builder().setStartKey(utf8("row-e")).build()))
            .build();

    BigtableReadSchemaTransform transform =
        ((BigtableReadSchemaTransform) provider.from(config)).withEmulator(emulatorHost());
    PCollection<Row> output = PCollectionRowTuple.empty(pipeline).apply(transform).get("output");

    List<Row> expected =
        Arrays.asList(
            expectedFlattenedRow(
                "row-b",
                CF1,
                "col1",
                Arrays.asList(expectedCell("row-b-new", 2000L), expectedCell("row-b-old", 1000L))),
            expectedFlattenedRow(
                "row-b", CF2, "col2", Collections.singletonList(expectedCell("row-b-cf2", 1000L))),
            expectedFlattenedRow(
                "row-e",
                CF1,
                "col1",
                Arrays.asList(expectedCell("row-e-new", 2000L), expectedCell("row-e-old", 1000L))),
            expectedFlattenedRow(
                "row-e", CF2, "col2", Collections.singletonList(expectedCell("row-e-cf2", 1000L))));

    PAssert.that(output).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testReadWithRowFilterKeyRangesAndMaxBufferFromRowOnEmulator() {
    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    Schema configSchema = provider.configurationSchema();
    Schema keyRangeSchema =
        configSchema.getField("key_ranges").getType().getCollectionElementType().getRowSchema();

    Row configRow =
        Row.withSchema(configSchema)
            .withFieldValue("project_id", PROJECT_ID)
            .withFieldValue("instance_id", INSTANCE_ID)
            .withFieldValue("table_id", TABLE_ID)
            .withFieldValue("flatten", false)
            .withFieldValue(
                "row_filter",
                "chain { filters { family_name_regex_filter: \"cf1\" }"
                    + " filters { cells_per_column_limit_filter: 1 } }")
            .withFieldValue(
                "key_ranges",
                Arrays.asList(
                    Row.withSchema(keyRangeSchema)
                        .withFieldValue("start_key", null)
                        .withFieldValue("end_key", utf8("row-b"))
                        .build(),
                    Row.withSchema(keyRangeSchema)
                        .withFieldValue("start_key", utf8("row-d"))
                        .withFieldValue("end_key", utf8("row-e"))
                        .build()))
            .withFieldValue("max_buffer_element_count", 1)
            .build();

    BigtableReadSchemaTransform transform =
        ((BigtableReadSchemaTransform) provider.from(configRow)).withEmulator(emulatorHost());
    PCollection<Row> output = PCollectionRowTuple.empty(pipeline).apply(transform).get("output");

    List<Row> expected =
        Arrays.asList("row-a", "row-d").stream()
            .map(
                key -> {
                  Map<String, List<Row>> cf1Cols = new HashMap<>();
                  cf1Cols.put("col1", Collections.singletonList(expectedCell(key + "-new", 2000L)));
                  Map<String, Map<String, List<Row>>> families = new HashMap<>();
                  families.put(CF1, cf1Cols);
                  return Row.withSchema(ROW_SCHEMA)
                      .withFieldValue("key", key.getBytes(StandardCharsets.UTF_8))
                      .withFieldValue("column_families", families)
                      .build();
                })
            .collect(Collectors.toList());

    PAssert.that(output).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testReadWithRandomByteKeyRangesOnEmulator() {
    String binaryTableId = "binary-keys-table";
    adminClient.createTable(CreateTableRequest.of(binaryTableId).addFamily(CF1));

    Random random = new Random(42L);
    List<byte[]> keys = new ArrayList<>();
    // Include explicit non-UTF-8 sequences alongside random byte arrays.
    keys.add(new byte[] {0x00, (byte) 0x80, (byte) 0xff, 0x01});
    keys.add(new byte[] {(byte) 0xff, (byte) 0xfe, (byte) 0x80, 0x00});
    for (int i = 0; i < 6; i++) {
      byte[] randomKey = new byte[16];
      random.nextBytes(randomKey);
      // Force non-UTF-8 high bytes so UTF-8 string conversion would corrupt them.
      randomKey[0] = (byte) (0x80 + i * 16);
      randomKey[1] = (byte) 0xff;
      keys.add(randomKey);
    }
    keys.sort(Comparator.comparing(ByteKey::copyFrom));

    for (int i = 0; i < keys.size(); i++) {
      dataClient.mutateRow(
          RowMutation.create(binaryTableId, ByteString.copyFrom(keys.get(i)))
              .setCell(CF1, "col1", 1000L, "val-" + i));
    }

    BigtableReadSchemaTransformProvider provider = new BigtableReadSchemaTransformProvider();
    Schema configSchema = provider.configurationSchema();
    Schema keyRangeSchema =
        configSchema.getField("key_ranges").getType().getCollectionElementType().getRowSchema();

    // Select [keys[2], keys[5]) -> keys[2], keys[3], keys[4].
    Row configRow =
        Row.withSchema(configSchema)
            .withFieldValue("project_id", PROJECT_ID)
            .withFieldValue("instance_id", INSTANCE_ID)
            .withFieldValue("table_id", binaryTableId)
            .withFieldValue(
                "key_ranges",
                Collections.singletonList(
                    Row.withSchema(keyRangeSchema)
                        .withFieldValue("start_key", keys.get(2))
                        .withFieldValue("end_key", keys.get(5))
                        .build()))
            .build();

    BigtableReadSchemaTransform transform =
        ((BigtableReadSchemaTransform) provider.from(configRow)).withEmulator(emulatorHost());
    PCollection<Row> output = PCollectionRowTuple.empty(pipeline).apply(transform).get("output");

    List<Row> expected = new ArrayList<>();
    for (int i = 2; i < 5; i++) {
      expected.add(
          expectedFlattenedRow(
              keys.get(i),
              CF1,
              "col1",
              Collections.singletonList(expectedCell("val-" + i, 1000L))));
    }

    PAssert.that(output).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }
}
