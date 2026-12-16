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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.schemas.variant.Variant;
import org.apache.beam.sdk.schemas.variant.VariantType;
import org.apache.beam.sdk.values.Row;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link VariantLogicalType}. */
@RunWith(JUnit4.class)
public class VariantLogicalTypeTest {

  private static final Schema EVENT_SCHEMA =
      Schema.builder().addInt64Field("id").addLogicalTypeField("payload", SqlTypes.VARIANT).build();

  /** {"os": "ios"}: a one-key dictionary and an object with one short-string field. */
  private static final Variant PAYLOAD =
      Variant.of(
          new byte[] {0x11, 0x01, 0x00, 0x02, 'o', 's'},
          new byte[] {0x02, 0x01, 0x00, 0x00, 0x04, 0x0d, 'i', 'o', 's'});

  /** The int8 value 42, with an empty dictionary. */
  private static final Variant NUMBER =
      Variant.of(new byte[] {0x01, 0x00, 0x00}, new byte[] {0x0c, 42});

  /** Variant null, with an empty dictionary. */
  private static final Variant VARIANT_NULL =
      Variant.of(new byte[] {0x01, 0x00, 0x00}, new byte[] {0x00});

  @Test
  public void testIdentifierAndRepresentation() {
    assertEquals("beam:logical_type:variant:v1", VariantLogicalType.IDENTIFIER);
    assertEquals(VariantLogicalType.IDENTIFIER, SqlTypes.VARIANT.getIdentifier());
    assertNull(SqlTypes.VARIANT.getArgumentType());
    assertEquals(
        FieldType.row(
            Schema.builder().addByteArrayField("metadata").addByteArrayField("value").build()),
        SqlTypes.VARIANT.getBaseType());
  }

  @Test
  public void testBaseTypeRoundTrip() {
    Row base = SqlTypes.VARIANT.toBaseType(PAYLOAD);
    assertArrayEquals(PAYLOAD.metadata(), base.getBytes("metadata"));
    assertArrayEquals(PAYLOAD.value(), base.getBytes("value"));

    Variant back = SqlTypes.VARIANT.toInputType(base);
    assertEquals(PAYLOAD, back);
    assertEquals("ios", back.getField("os").getString());
  }

  @Test
  public void testRejectsNullRepresentationFields() {
    Schema nullableBase =
        Schema.builder()
            .addNullableField("metadata", FieldType.BYTES)
            .addNullableField("value", FieldType.BYTES)
            .build();
    Row nullMetadata = Row.withSchema(nullableBase).addValues(null, new byte[] {0x00}).build();
    assertThrows(IllegalArgumentException.class, () -> SqlTypes.VARIANT.toInputType(nullMetadata));
    Row nullValue =
        Row.withSchema(nullableBase).addValues(new byte[] {0x01, 0x00, 0x00}, null).build();
    assertThrows(IllegalArgumentException.class, () -> SqlTypes.VARIANT.toInputType(nullValue));
  }

  @Test
  public void testReadsRepresentationFieldsByNameWhenReordered() {
    Schema reorderedBase =
        Schema.builder().addByteArrayField("value").addByteArrayField("metadata").build();
    Row reordered =
        Row.withSchema(reorderedBase).addValues(PAYLOAD.value(), PAYLOAD.metadata()).build();
    assertEquals(PAYLOAD, SqlTypes.VARIANT.toInputType(reordered));
  }

  @Test
  public void testRowAccess() {
    Row row = Row.withSchema(EVENT_SCHEMA).addValues(1L, PAYLOAD).build();
    Variant payload = row.getLogicalTypeValue("payload", Variant.class);
    assertEquals(VariantType.OBJECT, payload.getType());
    assertEquals("ios", payload.getField("os").getString());
  }

  @Test
  public void testRowCoderRoundTrip() throws Exception {
    Schema schema =
        Schema.builder()
            .addInt64Field("id")
            .addLogicalTypeField("payload", SqlTypes.VARIANT)
            .addNullableField("maybe", FieldType.logicalType(SqlTypes.VARIANT))
            .addArrayField("many", FieldType.logicalType(SqlTypes.VARIANT))
            .build();
    Row row =
        Row.withSchema(schema)
            .addValues(7L, PAYLOAD, null, Arrays.asList(NUMBER, VARIANT_NULL))
            .build();

    RowCoder coder = RowCoder.of(schema);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    coder.encode(row, out);
    Row decoded = coder.decode(new ByteArrayInputStream(out.toByteArray()));

    assertEquals(row, decoded);
    assertEquals(PAYLOAD, decoded.getLogicalTypeValue("payload", Variant.class));
    assertNull(decoded.getValue("maybe"));
    List<Variant> many = new ArrayList<>(decoded.<Variant>getArray("many"));
    assertEquals(42L, many.get(0).getLong());
    assertTrue(many.get(1).isVariantNull());
  }

  @Test
  public void testSchemaTranslationUsesPortableUrn() {
    SchemaApi.Schema proto = SchemaTranslation.schemaToProto(EVENT_SCHEMA, true);
    SchemaApi.LogicalType logicalType = proto.getFields(1).getType().getLogicalType();
    assertEquals("beam:logical_type:variant:v1", logicalType.getUrn());
    // SDKs that don't know the URN see ROW<metadata: BYTES, value: BYTES>.
    SchemaApi.Schema representation = logicalType.getRepresentation().getRowType().getSchema();
    assertEquals("metadata", representation.getFields(0).getName());
    assertEquals(SchemaApi.AtomicType.BYTES, representation.getFields(0).getType().getAtomicType());
    assertEquals("value", representation.getFields(1).getName());
    assertEquals(SchemaApi.AtomicType.BYTES, representation.getFields(1).getType().getAtomicType());
    // A standard logical type needs no Java payload.
    assertTrue(logicalType.getPayload().isEmpty());

    Schema decoded = SchemaTranslation.schemaFromProto(proto);
    assertEquals(EVENT_SCHEMA, decoded);
    assertTrue(
        decoded.getField("payload").getType().getLogicalType() instanceof VariantLogicalType);
  }
}
