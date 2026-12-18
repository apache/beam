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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.model.pipeline.v1.SchemaApi;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.RowWireCodec;
import org.apache.beam.sdk.schemas.JavaBeanSchema;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.schemas.variant.MalformedVariantException;
import org.apache.beam.sdk.schemas.variant.Variant;
import org.apache.beam.sdk.schemas.variant.VariantType;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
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
    IllegalArgumentException metadataErr =
        assertThrows(
            IllegalArgumentException.class, () -> SqlTypes.VARIANT.toInputType(nullMetadata));
    assertTrue(metadataErr.getMessage(), metadataErr.getMessage().endsWith("null: metadata"));

    Row nullValue =
        Row.withSchema(nullableBase).addValues(new byte[] {0x01, 0x00, 0x00}, null).build();
    IllegalArgumentException valueErr =
        assertThrows(IllegalArgumentException.class, () -> SqlTypes.VARIANT.toInputType(nullValue));
    assertTrue(valueErr.getMessage(), valueErr.getMessage().endsWith("null: value"));

    Row bothNull = Row.withSchema(nullableBase).addValues(null, null).build();
    IllegalArgumentException bothErr =
        assertThrows(IllegalArgumentException.class, () -> SqlTypes.VARIANT.toInputType(bothNull));
    assertTrue(bothErr.getMessage(), bothErr.getMessage().endsWith("null: metadata and value"));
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
    // A nested value is a slice of its parent's buffer; it must encode only its own bytes.
    Variant nested = PAYLOAD.getField("os");
    Row withMaybe = Row.withSchema(schema).addValues(8L, nested, NUMBER, Arrays.asList()).build();

    // The coder must survive Java serialization, as it does when shipped to workers.
    RowCoder coder = SerializableUtils.clone(RowCoder.of(schema));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    coder.encode(row, out);
    Row decoded = coder.decode(new ByteArrayInputStream(out.toByteArray()));

    assertEquals(row, decoded);
    assertEquals(PAYLOAD, decoded.getLogicalTypeValue("payload", Variant.class));
    assertNull(decoded.getValue("maybe"));
    List<Variant> many = new ArrayList<>(decoded.<Variant>getArray("many"));
    assertEquals(42L, many.get(0).getLong());
    assertTrue(many.get(1).isVariantNull());

    out = new ByteArrayOutputStream();
    coder.encode(withMaybe, out);
    Row decodedMaybe = coder.decode(new ByteArrayInputStream(out.toByteArray()));
    assertEquals(withMaybe, decodedMaybe);
    Variant decodedNested = decodedMaybe.getLogicalTypeValue("payload", Variant.class);
    assertEquals("ios", decodedNested.getString());
    assertEquals(nested.value().length, decodedNested.value().length);
    assertEquals(NUMBER, decodedMaybe.getLogicalTypeValue("maybe", Variant.class));
  }

  @Test
  public void testNestedValueRoundTripsThroughBaseType() {
    Variant nested = PAYLOAD.getField("os");
    Row base = SqlTypes.VARIANT.toBaseType(nested);
    assertArrayEquals(nested.value(), base.getBytes("value"));
    assertEquals(nested, SqlTypes.VARIANT.toInputType(base));
  }

  @Test
  public void testRejectsMalformedRepresentation() {
    Row emptyValue =
        Row.withSchema(VariantLogicalType.BASE_SCHEMA)
            .addValues(new byte[] {0x01, 0x00, 0x00}, new byte[0])
            .build();
    assertThrows(MalformedVariantException.class, () -> SqlTypes.VARIANT.toInputType(emptyValue));
    Row badVersion =
        Row.withSchema(VariantLogicalType.BASE_SCHEMA)
            .addValues(new byte[] {0x02, 0x00, 0x00}, new byte[] {0x00})
            .build();
    assertThrows(MalformedVariantException.class, () -> SqlTypes.VARIANT.toInputType(badVersion));
  }

  /** A POJO with a Variant field, used to check that schema inference fails clearly. */
  public static class PojoWithVariant {
    public long id;
    public Variant payload;
  }

  /**
   * A JavaBean with a List of Variant field, used to check bean/collection inference fails clearly.
   */
  public static class BeanWithVariantList {
    private List<Variant> items = Collections.emptyList();

    public List<Variant> getItems() {
      return items;
    }

    public void setItems(List<Variant> items) {
      this.items = items;
    }
  }

  @Test
  public void testSchemaInferenceForVariantFieldsFailsClearly() {
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> new JavaFieldSchema().schemaFor(TypeDescriptor.of(PojoWithVariant.class)));
    assertTrue(e.getMessage(), e.getMessage().contains("SqlTypes.VARIANT"));

    UnsupportedOperationException beanErr =
        assertThrows(
            UnsupportedOperationException.class,
            () -> new JavaBeanSchema().schemaFor(TypeDescriptor.of(BeanWithVariantList.class)));
    assertTrue(beanErr.getMessage(), beanErr.getMessage().contains("SqlTypes.VARIANT"));

    UnsupportedOperationException topLevel =
        assertThrows(
            UnsupportedOperationException.class,
            () -> new JavaFieldSchema().schemaFor(TypeDescriptor.of(Variant.class)));
    assertTrue(topLevel.getMessage(), topLevel.getMessage().contains("SqlTypes.VARIANT"));
  }

  @Test
  public void testDirectCoderEqualityDeterminismAndWireFormat() throws Exception {
    FieldType variantFieldType = FieldType.logicalType(SqlTypes.VARIANT);
    Coder<Variant> coder1 = SchemaCoder.coderForFieldType(variantFieldType);
    Coder<Variant> coder2 = SchemaCoder.coderForFieldType(variantFieldType);
    assertEquals(coder1, coder2);
    assertEquals(coder1.hashCode(), coder2.hashCode());
    coder1.verifyDeterministic();
    assertTrue(coder1.consistentWithEquals());

    // Encoded bytes must match the beam:coder:row:v1 representation of ROW<metadata, value>.
    ByteArrayOutputStream directBytes = new ByteArrayOutputStream();
    coder1.encode(PAYLOAD, directBytes);
    ByteArrayOutputStream rowBytes = new ByteArrayOutputStream();
    RowCoder.of(VariantLogicalType.BASE_SCHEMA)
        .encode(SqlTypes.VARIANT.toBaseType(PAYLOAD), rowBytes);
    assertArrayEquals(rowBytes.toByteArray(), directBytes.toByteArray());
    assertEquals(PAYLOAD, coder1.decode(new ByteArrayInputStream(directBytes.toByteArray())));

    // Cloning a schema must isolate the logical type's base schema from static BASE_SCHEMA.
    UUID baseUuidBefore = VariantLogicalType.BASE_SCHEMA.getUUID();
    Schema clonedEventSchema = SerializableUtils.clone(EVENT_SCHEMA);
    Schema clonedBaseSchema =
        clonedEventSchema
            .getField("payload")
            .getType()
            .getLogicalType()
            .getBaseType()
            .getRowSchema();
    assertNotSame(VariantLogicalType.BASE_SCHEMA, clonedBaseSchema);
    clonedBaseSchema.setUUID(UUID.randomUUID());
    assertEquals(baseUuidBefore, VariantLogicalType.BASE_SCHEMA.getUUID());
  }

  @Test
  public void testDirectCoderByteSizeAndLargePayload() throws Exception {
    Coder<Variant> coder = SchemaCoder.coderForFieldType(FieldType.logicalType(SqlTypes.VARIANT));
    // Long string > 128 bytes exercises packBytes flush-and-return-0 and multi-byte VarInt sizing.
    byte[] textBytes = "x".repeat(200).getBytes(StandardCharsets.UTF_8);
    byte[] longStringVal = new byte[5 + textBytes.length];
    longStringVal[0] = (byte) (16 << 2); // PRIMITIVE_STRING
    longStringVal[1] = (byte) textBytes.length;
    System.arraycopy(textBytes, 0, longStringVal, 5, textBytes.length);
    Variant large = Variant.of(new byte[] {0x01, 0x00, 0x00}, longStringVal);
    // Large metadata (> 64 bytes) paired with a small inline value exercises flushing metadata
    // first and then flushing the trailing inline value bytes.
    byte[] bigKey = "k".repeat(80).getBytes(StandardCharsets.UTF_8);
    byte[] bigMeta = new byte[4 + bigKey.length];
    bigMeta[0] = 0x11; // v1, sorted, 1-byte offsets
    bigMeta[1] = 0x01; // 1 key
    bigMeta[2] = 0x00;
    bigMeta[3] = (byte) bigKey.length;
    System.arraycopy(bigKey, 0, bigMeta, 4, bigKey.length);
    Variant largeMetadataSmallValue = Variant.of(bigMeta, new byte[] {0x0c, 7});
    Variant nested = PAYLOAD.getField("os");

    for (Variant sample : Arrays.asList(PAYLOAD, nested, large, largeMetadataSmallValue)) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      coder.encode(sample, out);
      byte[] encoded = out.toByteArray();
      assertEquals(sample, coder.decode(new ByteArrayInputStream(encoded)));
      assertEquals(encoded.length, RowWireCodec.sizeOfVariant(sample));

      long[] observed = new long[1];
      ElementByteSizeObserver observer =
          new ElementByteSizeObserver() {
            @Override
            protected void reportElementSize(long elementByteSize) {
              observed[0] += elementByteSize;
            }
          };
      coder.registerByteSizeObserver(sample, observer);
      observer.advance();
      assertEquals(encoded.length, observed[0]);
    }
  }

  @Test
  public void testReadVariantRejectsCorruptWireStreams() {
    // Truncated stream (EOF).
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readVariant(new ByteArrayInputStream(new byte[0])));
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readVariant(new ByteArrayInputStream(new byte[] {2})));
    // Fewer than 2 fields.
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readVariant(new ByteArrayInputStream(new byte[] {1, 0})));
    // Null-bitmap bits set for metadata (0x01) or value (0x02).
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readVariant(new ByteArrayInputStream(new byte[] {2, 1, 0x01})));
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readVariant(new ByteArrayInputStream(new byte[] {2, 1, 0x02})));
    // Negative byte[] length (-1 as 5-byte VarInt).
    assertThrows(
        CoderException.class,
        () ->
            RowWireCodec.readVariant(
                new ByteArrayInputStream(new byte[] {2, 0, -1, -1, -1, -1, 15})));
    // Crafted payloads whose length/offset would overflow 32-bit int in valueSize().
    byte[] overflowString = new byte[] {(byte) (16 << 2), -1, -1, -1, 0x7F};
    assertThrows(
        MalformedVariantException.class,
        () -> Variant.of(new byte[] {0x01, 0x00, 0x00}, overflowString));
    assertThrows(
        CoderException.class,
        () ->
            RowWireCodec.readVariant(
                new ByteArrayInputStream(
                    new byte[] {2, 0, 3, 1, 0, 0, 5, (byte) (16 << 2), -1, -1, -1, 0x7F})));
    byte[] overflowArray = new byte[] {0x0F, 0x00, -1, -1, -1, 0x7F};
    assertThrows(
        MalformedVariantException.class,
        () -> Variant.of(new byte[] {0x01, 0x00, 0x00}, overflowArray));
  }

  @Test
  public void testFallbackCoderWhenEncodingPositionsOverridden() throws Exception {
    VariantLogicalType overridden = SerializableUtils.clone(new VariantLogicalType());
    Schema overriddenBase = overridden.getBaseType().getRowSchema();
    // Assign a fresh UUID so RowCoderGenerator does not cache under BASE_SCHEMA's UUID.
    overriddenBase.setUUID(UUID.randomUUID());
    Map<String, Integer> positions = new HashMap<>();
    positions.put(VariantLogicalType.VALUE_FIELD, 0);
    positions.put(VariantLogicalType.METADATA_FIELD, 1);
    overriddenBase.setEncodingPositions(positions);

    FieldType fieldType = FieldType.logicalType(overridden);
    Coder<Variant> coder1 = SchemaCoder.coderForFieldType(fieldType);
    Coder<Variant> coder2 = SchemaCoder.coderForFieldType(fieldType);
    assertEquals(coder1, coder2);
    assertEquals(coder1.hashCode(), coder2.hashCode());

    // Swapped encoding positions must produce the swapped-order bytes, distinct from the direct
    // coder's (metadata, value) bytes.
    ByteArrayOutputStream fallbackOut = new ByteArrayOutputStream();
    coder1.encode(PAYLOAD, fallbackOut);
    ByteArrayOutputStream expectedSwapped = new ByteArrayOutputStream();
    RowCoder.of(overriddenBase).encode(overridden.toBaseType(PAYLOAD), expectedSwapped);
    assertArrayEquals(expectedSwapped.toByteArray(), fallbackOut.toByteArray());
    ByteArrayOutputStream directOut = new ByteArrayOutputStream();
    SchemaCoder.coderForFieldType(FieldType.logicalType(SqlTypes.VARIANT))
        .encode(PAYLOAD, directOut);
    assertFalse(Arrays.equals(directOut.toByteArray(), fallbackOut.toByteArray()));
    assertEquals(PAYLOAD, coder1.decode(new ByteArrayInputStream(fallbackOut.toByteArray())));

    // Null encode and byte-size observation throw CoderException, matching the direct coder.
    assertThrows(CoderException.class, () -> coder1.encode(null, new ByteArrayOutputStream()));
    ElementByteSizeObserver noopObserver =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementByteSize) {}
        };
    assertThrows(CoderException.class, () -> coder1.registerByteSizeObserver(null, noopObserver));
    assertTrue(coder1.consistentWithEquals());
    assertSame(PAYLOAD, coder1.structuralValue(PAYLOAD));
    assertThrows(IllegalArgumentException.class, () -> coder1.structuralValue(null));

    // Distinct encoding-position overrides must not compare equal (both via setEncodingPositions
    // and via global RowCoder.overrideEncodingPositions).
    VariantLogicalType normalOrder = SerializableUtils.clone(new VariantLogicalType());
    Schema normalBase = normalOrder.getBaseType().getRowSchema();
    normalBase.setUUID(UUID.randomUUID());
    Map<String, Integer> normalPositions = new HashMap<>();
    normalPositions.put(VariantLogicalType.METADATA_FIELD, 0);
    normalPositions.put(VariantLogicalType.VALUE_FIELD, 1);
    normalBase.setEncodingPositions(normalPositions);
    assertNotEquals(coder1, SchemaCoder.coderForFieldType(FieldType.logicalType(normalOrder)));

    VariantLogicalType globalSwapped = SerializableUtils.clone(new VariantLogicalType());
    Schema globalSwappedBase = globalSwapped.getBaseType().getRowSchema();
    UUID swappedUuid = UUID.randomUUID();
    globalSwappedBase.setUUID(swappedUuid);
    RowCoder.overrideEncodingPositions(swappedUuid, positions);

    VariantLogicalType globalNormal = SerializableUtils.clone(new VariantLogicalType());
    Schema globalNormalBase = globalNormal.getBaseType().getRowSchema();
    UUID normalUuid = UUID.randomUUID();
    globalNormalBase.setUUID(normalUuid);
    RowCoder.overrideEncodingPositions(normalUuid, normalPositions);

    Coder<Variant> globalSwappedCoder =
        SchemaCoder.coderForFieldType(FieldType.logicalType(globalSwapped));
    Coder<Variant> globalNormalCoder =
        SchemaCoder.coderForFieldType(FieldType.logicalType(globalNormal));
    assertNotEquals(globalSwappedCoder, globalNormalCoder);
    assertEquals(coder1, globalSwappedCoder);
    assertEquals(coder1.hashCode(), globalSwappedCoder.hashCode());

    // Malformed Variant bytes must still be wrapped in CoderException on the fallback path.
    Row badRow =
        Row.withSchema(overriddenBase)
            .addValues(new byte[] {0x02, 0x00, 0x00}, new byte[] {0x00})
            .build();
    ByteArrayOutputStream badOut = new ByteArrayOutputStream();
    RowCoder.of(overriddenBase).encode(badRow, badOut);
    assertThrows(
        CoderException.class, () -> coder1.decode(new ByteArrayInputStream(badOut.toByteArray())));
  }

  @Test
  public void testNestedTruncatedOrCorruptChildThrowsOnSizeAndEncode() {
    // 1-element array whose outer header/offsets are valid (total data = 2 bytes), but whose
    // child slice at pos=4 is truncated or has an unknown primitive type id.
    byte[] meta = new byte[] {0x01, 0x00, 0x00};
    // Short string declaring length 10 ((10 << 2) | 1 = 0x29), only 2 bytes available.
    Variant truncShortStr =
        Variant.of(meta, new byte[] {0x03, 0x01, 0x00, 0x02, 0x29, 'a'}).getElement(0);
    // Fixed-width INT64 (6 << 2 = 0x18, needs 9 bytes), only 2 bytes available.
    Variant truncInt64 =
        Variant.of(meta, new byte[] {0x03, 0x01, 0x00, 0x02, 0x18, 0x01}).getElement(0);
    // Unknown primitive type id 21 (21 << 2 = 0x54).
    Variant unknownPrim =
        Variant.of(meta, new byte[] {0x03, 0x01, 0x00, 0x02, 0x54, 0x00}).getElement(0);

    Coder<Variant> directCoder =
        SchemaCoder.coderForFieldType(FieldType.logicalType(SqlTypes.VARIANT));
    VariantLogicalType overridden = SerializableUtils.clone(new VariantLogicalType());
    Schema overriddenBase = overridden.getBaseType().getRowSchema();
    overriddenBase.setUUID(UUID.randomUUID());
    Map<String, Integer> positions = new HashMap<>();
    positions.put(VariantLogicalType.VALUE_FIELD, 0);
    positions.put(VariantLogicalType.METADATA_FIELD, 1);
    overriddenBase.setEncodingPositions(positions);
    Coder<Variant> fallbackCoder = SchemaCoder.coderForFieldType(FieldType.logicalType(overridden));

    ElementByteSizeObserver noopObserver =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementByteSize) {}
        };
    for (Variant corrupt : Arrays.asList(truncShortStr, truncInt64, unknownPrim)) {
      assertThrows(MalformedVariantException.class, corrupt::valueSize);
      assertThrows(MalformedVariantException.class, corrupt::value);
      assertThrows(
          CoderException.class, () -> directCoder.encode(corrupt, new ByteArrayOutputStream()));
      assertThrows(
          CoderException.class, () -> directCoder.registerByteSizeObserver(corrupt, noopObserver));
      assertThrows(
          CoderException.class, () -> fallbackCoder.encode(corrupt, new ByteArrayOutputStream()));
      assertThrows(
          CoderException.class,
          () -> fallbackCoder.registerByteSizeObserver(corrupt, noopObserver));
    }
  }

  @Test
  public void testRowCoderRoundTripAfterProtoTranslationWithMapAndNestedRow() throws Exception {
    Schema innerSchema = Schema.builder().addLogicalTypeField("v", SqlTypes.VARIANT).build();
    Schema schema =
        Schema.builder()
            .addInt64Field("id")
            .addMapField("by_key", FieldType.STRING, FieldType.logicalType(SqlTypes.VARIANT))
            .addRowField("nested", innerSchema)
            .build();
    // Portable worker path: schema arrives from proto with UUIDs populated.
    Schema fromProto =
        SchemaTranslation.schemaFromProto(SchemaTranslation.schemaToProto(schema, true));
    Row innerRow =
        Row.withSchema(fromProto.getField("nested").getType().getRowSchema())
            .addValue(PAYLOAD)
            .build();
    Row row =
        Row.withSchema(fromProto)
            .addValues(1L, Collections.singletonMap("k", NUMBER), innerRow)
            .build();

    RowCoder coder = RowCoder.of(fromProto);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    coder.encode(row, out);
    Row decoded = coder.decode(new ByteArrayInputStream(out.toByteArray()));
    assertEquals(row, decoded);
    assertEquals(NUMBER, decoded.<String, Variant>getMap("by_key").get("k"));
    assertEquals(PAYLOAD, decoded.getRow("nested").getLogicalTypeValue("v", Variant.class));
  }

  @Test
  public void testRowCoderRejectsMalformedVariantWireBytes() throws Exception {
    // Encode a valid ROW<metadata, value> whose Variant bytes are malformed (bad version 2).
    Schema rawSchema =
        Schema.builder()
            .addInt64Field("id")
            .addRowField("payload", VariantLogicalType.BASE_SCHEMA)
            .build();
    Row badPayloadRow =
        Row.withSchema(VariantLogicalType.BASE_SCHEMA)
            .addValues(new byte[] {0x02, 0x00, 0x00}, new byte[] {0x00})
            .build();
    Row rawRow = Row.withSchema(rawSchema).addValues(1L, badPayloadRow).build();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    RowCoder.of(rawSchema).encode(rawRow, out);

    RowCoder variantCoder = RowCoder.of(EVENT_SCHEMA);
    assertThrows(
        CoderException.class,
        () -> variantCoder.decode(new ByteArrayInputStream(out.toByteArray())));
  }

  @Test
  public void testSchemaTranslationUsesPortableUrn() {
    SchemaApi.Schema proto = SchemaTranslation.schemaToProto(EVENT_SCHEMA, true);
    SchemaApi.LogicalType logicalType = proto.getFields(1).getType().getLogicalType();
    assertEquals("beam:logical_type:variant:v1", logicalType.getUrn());
    // The representation is ROW<metadata: BYTES, value: BYTES>.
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
