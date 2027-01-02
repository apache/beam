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
package org.apache.beam.sdk.schemas.logicaltypes;

import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.beam.sdk.util.RowJsonUtils.jsonToRow;
import static org.apache.beam.sdk.util.RowJsonUtils.newObjectMapperWith;
import static org.apache.beam.sdk.util.RowJsonUtils.rowToJson;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.variant.Variant;
import org.apache.beam.sdk.schemas.variant.VariantType;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.JsonToRow;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ToJson;
import org.apache.beam.sdk.util.RowJson.RowJsonDeserializer;
import org.apache.beam.sdk.util.RowJson.RowJsonSerializer;
import org.apache.beam.sdk.util.RowJson.UnsupportedRowJsonException;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for {@link org.apache.beam.sdk.util.RowJson}, {@link JsonToRow}, and {@link ToJson} with
 * Variant fields.
 */
@RunWith(JUnit4.class)
public class VariantRowJsonTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static final Schema EVENT_SCHEMA =
      Schema.builder().addInt64Field("id").addLogicalTypeField("payload", SqlTypes.VARIANT).build();

  private static final Variant LOGIN_PAYLOAD =
      Variant.parseJson("{\"event\":\"login\",\"device\":{\"os\":\"ios\"}}");

  @Test
  public void testJsonToRowAndBack() {
    ObjectMapper reader = newObjectMapperWith(RowJsonDeserializer.forSchema(EVENT_SCHEMA));
    ObjectMapper writer = newObjectMapperWith(RowJsonSerializer.forSchema(EVENT_SCHEMA));

    // Rows with differently shaped payloads share one schema.
    Row login =
        jsonToRow(
            reader,
            "{\"id\": 1, \"payload\": {\"event\": \"login\", \"device\": {\"os\": \"ios\"}}}");
    Row purchase =
        jsonToRow(
            reader,
            "{\"id\": 2, \"payload\": {\"event\": \"purchase\", \"amount\": 19.99,"
                + " \"items\": [\"sku-1\", \"sku-2\"]}}");

    assertEquals(LOGIN_PAYLOAD, login.getLogicalTypeValue("payload", Variant.class));
    Variant purchasePayload = purchase.getLogicalTypeValue("payload", Variant.class);
    assertEquals(new BigDecimal("19.99"), purchasePayload.get("$.amount").getDecimal());
    assertEquals("sku-2", purchasePayload.get("$.items[1]").getString());

    // The payload is written back as nested JSON, not as a quoted string.
    assertEquals(
        "{\"id\":2,\"payload\":{\"amount\":19.99,\"event\":\"purchase\",\"items\":[\"sku-1\",\"sku-2\"]}}",
        rowToJson(writer, purchase));
  }

  @Test
  public void testJsonToRowMatchesParseJsonNumberRules() {
    ObjectMapper reader = newObjectMapperWith(RowJsonDeserializer.forSchema(EVENT_SCHEMA));
    String payloadJson = "{\"amount\": 7.50, \"sci\": 1.5e3, \"items\": [1, 2]}";
    Row row = jsonToRow(reader, "{\"id\": 4, \"payload\": " + payloadJson + "}");
    Variant payload = row.getLogicalTypeValue("payload", Variant.class);

    // Same bytes as Variant.parseJson: 7.50 stays DECIMAL4 with scale 2, 1.5e3 becomes DOUBLE.
    assertEquals(new BigDecimal("7.50"), payload.get("$.amount").getDecimal());
    assertEquals(VariantType.DOUBLE, payload.get("$.sci").getType());
    assertEquals(1500.0, payload.get("$.sci").getDouble(), 0.0);
    Variant expected = Variant.parseJson(payloadJson);
    assertArrayEquals(expected.metadata(), payload.metadata());
    assertArrayEquals(expected.value(), payload.value());
  }

  @Test
  public void testJsonScalarAndNestedContainerPayloads() {
    Schema schema =
        Schema.builder()
            .addInt64Field("id")
            .addLogicalTypeField("scalar", SqlTypes.VARIANT)
            .addNullableField("maybe", FieldType.logicalType(SqlTypes.VARIANT))
            .addArrayField("list", FieldType.logicalType(SqlTypes.VARIANT))
            .addMapField("map", FieldType.STRING, FieldType.logicalType(SqlTypes.VARIANT))
            .build();
    ObjectMapper reader = newObjectMapperWith(RowJsonDeserializer.forSchema(schema));
    ObjectMapper writer = newObjectMapperWith(RowJsonSerializer.forSchema(schema));

    Row row =
        jsonToRow(
            reader,
            "{\"id\": 3, \"scalar\": \"just a string\", \"maybe\": null,"
                + " \"list\": [1, {\"k\": true}], \"map\": {\"a\": [10, 20]}}");
    assertEquals("just a string", row.getLogicalTypeValue("scalar", Variant.class).getString());
    assertNull(row.getValue("maybe"));
    List<Variant> list = new ArrayList<>(row.<Variant>getArray("list"));
    assertEquals(1L, list.get(0).getLong());
    assertTrue(list.get(1).get("$.k").getBoolean());
    Map<String, Variant> map = row.getMap("map");
    assertEquals(20L, map.get("a").get("$[1]").getLong());

    assertEquals(
        "{\"id\":3,\"scalar\":\"just a string\",\"maybe\":null,"
            + "\"list\":[1,{\"k\":true}],\"map\":{\"a\":[10,20]}}",
        rowToJson(writer, row));

    // A Variant holding Variant null writes out as JSON null.
    Row withVariantNull =
        Row.withSchema(EVENT_SCHEMA).addValues(5L, Variant.parseJson("null")).build();
    ObjectMapper eventWriter = newObjectMapperWith(RowJsonSerializer.forSchema(EVENT_SCHEMA));
    assertEquals("{\"id\":5,\"payload\":null}", rowToJson(eventWriter, withVariantNull));
  }

  @Test
  public void testRejectsNullInNonNullableVariantAndDuplicateKeys() {
    ObjectMapper reader = newObjectMapperWith(RowJsonDeserializer.forSchema(EVENT_SCHEMA));
    assertThrows(
        UnsupportedRowJsonException.class,
        () -> jsonToRow(reader, "{\"id\": 1, \"payload\": null}"));
    assertThrows(
        UnsupportedRowJsonException.class,
        () -> jsonToRow(reader, "{\"id\": 1, \"payload\": {\"a\": 1, \"a\": 2}}"));
  }

  /** End to end: JSON lines -> Rows with a Variant column -> transform -> JSON. */
  @Test
  @Category(NeedsRunner.class)
  public void testPipelineJsonToRowAndToJson() {
    PCollection<Row> events =
        pipeline
            .apply(
                Create.of(
                    "{\"id\": 1, \"payload\": {\"event\": \"login\", \"device\": {\"os\": \"ios\"}}}",
                    "{\"id\": 2, \"payload\": {\"event\": \"purchase\", \"amount\": 19.99,"
                        + " \"items\": [\"sku-1\", \"sku-2\"]}}"))
            .apply(JsonToRow.withSchema(EVENT_SCHEMA));

    PCollection<String> eventNames =
        events.apply(
            "ExtractEvent",
            MapElements.into(TypeDescriptors.strings())
                .via(
                    row ->
                        checkArgumentNotNull(
                                checkArgumentNotNull(
                                        row.getLogicalTypeValue("payload", Variant.class))
                                    .get("$.event"))
                            .getString()));
    PAssert.that(eventNames).containsInAnyOrder("login", "purchase");

    PAssert.that(events.apply(ToJson.of()))
        .containsInAnyOrder(
            "{\"id\":1,\"payload\":{\"device\":{\"os\":\"ios\"},\"event\":\"login\"}}",
            "{\"id\":2,\"payload\":{\"amount\":19.99,\"event\":\"purchase\",\"items\":[\"sku-1\",\"sku-2\"]}}");

    pipeline.run().waitUntilFinish();
  }
}
