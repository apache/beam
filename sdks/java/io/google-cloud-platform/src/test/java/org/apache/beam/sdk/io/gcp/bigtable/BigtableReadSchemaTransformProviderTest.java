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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.bigtable.v2.RowFilter;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransform;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransformConfiguration;
import org.apache.beam.sdk.io.gcp.bigtable.BigtableReadSchemaTransformProvider.BigtableReadSchemaTransformConfiguration.KeyRange;
import org.apache.beam.sdk.io.range.ByteKey;
import org.apache.beam.sdk.io.range.ByteKeyRange;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link BigtableReadSchemaTransformProvider}. */
@RunWith(JUnit4.class)
public class BigtableReadSchemaTransformProviderTest {

  private static BigtableReadSchemaTransformConfiguration.Builder baseConfigBuilder() {
    return BigtableReadSchemaTransformConfiguration.builder()
        .setProjectId("test-project")
        .setInstanceId("test-instance")
        .setTableId("test-table");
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
    assertTrue(keyRangeSchema.hasField("start_key"));
    assertTrue(keyRangeSchema.hasField("end_key"));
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
            KeyRange.builder().setStartKey(null).setEndKey("b").build(),
            KeyRange.builder().setStartKey("b").setEndKey("m").build(),
            KeyRange.builder().setStartKey("z").setEndKey("").build());
    BigtableReadSchemaTransformConfiguration config =
        baseConfigBuilder().setKeyRanges(keyRanges).build();

    BigtableReadSchemaTransform transform =
        (BigtableReadSchemaTransform) new BigtableReadSchemaTransformProvider().from(config);
    BigtableIO.Read read = transform.buildBigtableRead();

    List<ByteKeyRange> expected =
        Arrays.asList(
            ByteKeyRange.of(ByteKey.EMPTY, ByteKey.copyFrom("b".getBytes(StandardCharsets.UTF_8))),
            ByteKeyRange.of(
                ByteKey.copyFrom("b".getBytes(StandardCharsets.UTF_8)),
                ByteKey.copyFrom("m".getBytes(StandardCharsets.UTF_8))),
            ByteKeyRange.of(ByteKey.copyFrom("z".getBytes(StandardCharsets.UTF_8)), ByteKey.EMPTY));
    assertEquals(expected, read.getBigtableReadOptions().getKeyRanges().get());
  }

  @Test
  public void testBuildBigtableReadWithOpenEndedAndUtf8KeyRanges() {
    KeyRange allKeys = KeyRange.builder().build();
    BigtableReadSchemaTransform allKeysTransform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider()
                .from(baseConfigBuilder().setKeyRanges(Collections.singletonList(allKeys)).build());
    assertEquals(
        Collections.singletonList(ByteKeyRange.ALL_KEYS),
        allKeysTransform.buildBigtableRead().getBigtableReadOptions().getKeyRanges().get());

    KeyRange utf8Range = KeyRange.builder().setStartKey("α").setEndKey("ω").build();
    BigtableReadSchemaTransform utf8Transform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider()
                .from(
                    baseConfigBuilder().setKeyRanges(Collections.singletonList(utf8Range)).build());
    assertEquals(
        Collections.singletonList(
            ByteKeyRange.of(
                ByteKey.copyFrom("α".getBytes(StandardCharsets.UTF_8)),
                ByteKey.copyFrom("ω".getBytes(StandardCharsets.UTF_8)))),
        utf8Transform.buildBigtableRead().getBigtableReadOptions().getKeyRanges().get());

    // Unsorted non-overlapping ranges are valid.
    List<KeyRange> unsortedRanges =
        Arrays.asList(
            KeyRange.builder().setStartKey("n").setEndKey("z").build(),
            KeyRange.builder().setStartKey("a").setEndKey("m").build());
    BigtableReadSchemaTransform unsortedTransform =
        (BigtableReadSchemaTransform)
            new BigtableReadSchemaTransformProvider()
                .from(baseConfigBuilder().setKeyRanges(unsortedRanges).build());
    assertEquals(
        Arrays.asList(
            ByteKeyRange.of(
                ByteKey.copyFrom("n".getBytes(StandardCharsets.UTF_8)),
                ByteKey.copyFrom("z".getBytes(StandardCharsets.UTF_8))),
            ByteKeyRange.of(
                ByteKey.copyFrom("a".getBytes(StandardCharsets.UTF_8)),
                ByteKey.copyFrom("m".getBytes(StandardCharsets.UTF_8)))),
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
            .withFieldValue("start_key", "key-a")
            .withFieldValue("end_key", "key-m")
            .build();
    Row range2 =
        Row.withSchema(keyRangeSchema)
            .withFieldValue("start_key", "key-n")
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
            Collections.singletonList(KeyRange.builder().setStartKey("z").setEndKey("a").build()),
            // Equal start and end
            Collections.singletonList(KeyRange.builder().setStartKey("a").setEndKey("a").build()),
            // Overlapping ranges
            Arrays.asList(
                KeyRange.builder().setStartKey("a").setEndKey("d").build(),
                KeyRange.builder().setStartKey("c").setEndKey("f").build()),
            // Overlapping ranges specified out of order
            Arrays.asList(
                KeyRange.builder().setStartKey("c").setEndKey("f").build(),
                KeyRange.builder().setStartKey("a").setEndKey("d").build()),
            // Overlapping with open-ended end
            Arrays.asList(
                KeyRange.builder().setStartKey("a").build(),
                KeyRange.builder().setStartKey("b").setEndKey("c").build()),
            // Duplicate ranges
            Arrays.asList(
                KeyRange.builder().setStartKey("a").setEndKey("b").build(),
                KeyRange.builder().setStartKey("a").setEndKey("b").build()));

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
}
