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
package org.apache.beam.sdk.coders;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.coders.Coder.NonDeterministicException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType.Value;
import org.apache.beam.sdk.schemas.logicaltypes.PassThroughLogicalType;
import org.apache.beam.sdk.testing.CoderProperties;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.ReadableInstant;
import org.junit.Assume;
import org.junit.Test;

/** Unit tests for {@link RowCoder}. */
public class RowCoderTest {

  @Test
  public void testPrimitiveTypes() throws Exception {
    Schema schema =
        Schema.builder()
            .addByteField("f_byte")
            .addInt16Field("f_int16")
            .addInt32Field("f_int32")
            .addInt64Field("f_int64")
            .addDecimalField("f_decimal")
            .addFloatField("f_float")
            .addDoubleField("f_double")
            .addStringField("f_string")
            .addDateTimeField("f_datetime")
            .addBooleanField("f_boolean")
            .build();

    DateTime dateTime =
        new DateTime().withDate(1979, 3, 14).withTime(1, 2, 3, 4).withZone(DateTimeZone.UTC);
    Row row =
        Row.withSchema(schema)
            .addValues(
                (byte) 0,
                (short) 1,
                2,
                3L,
                new BigDecimal("2.3"),
                1.2f,
                3.0d,
                "str",
                dateTime,
                false)
            .build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testNestedTypes() throws Exception {
    Schema nestedSchema = Schema.builder().addInt32Field("f1_int").addStringField("f1_str").build();
    Schema schema =
        Schema.builder().addInt32Field("f_int").addRowField("nested", nestedSchema).build();

    Row nestedRow = Row.withSchema(nestedSchema).addValues(18, "foobar").build();
    Row row = Row.withSchema(schema).addValues(42, nestedRow).build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testArrays() throws Exception {
    Schema schema = Schema.builder().addArrayField("f_array", FieldType.STRING).build();
    Row row = Row.withSchema(schema).addArray("one", "two", "three", "four").build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testIterables() throws Exception {
    Schema schema = Schema.builder().addIterableField("f_iter", FieldType.STRING).build();
    Row row =
        Row.withSchema(schema).addIterable(ImmutableList.of("one", "two", "three", "four")).build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testArrayOfRow() throws Exception {
    Schema nestedSchema = Schema.builder().addInt32Field("f1_int").addStringField("f1_str").build();
    FieldType collectionElementType = FieldType.row(nestedSchema);
    Schema schema = Schema.builder().addArrayField("f_array", collectionElementType).build();
    Row row =
        Row.withSchema(schema)
            .addArray(
                Row.withSchema(nestedSchema).addValues(1, "one").build(),
                Row.withSchema(nestedSchema).addValues(2, "two").build(),
                Row.withSchema(nestedSchema).addValues(3, "three").build())
            .build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testIterableOfRow() throws Exception {
    Schema nestedSchema = Schema.builder().addInt32Field("f1_int").addStringField("f1_str").build();
    FieldType collectionElementType = FieldType.row(nestedSchema);
    Schema schema = Schema.builder().addIterableField("f_iter", collectionElementType).build();
    Row row =
        Row.withSchema(schema)
            .addIterable(
                ImmutableList.of(
                    Row.withSchema(nestedSchema).addValues(1, "one").build(),
                    Row.withSchema(nestedSchema).addValues(2, "two").build(),
                    Row.withSchema(nestedSchema).addValues(3, "three").build()))
            .build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testArrayOfArray() throws Exception {
    FieldType arrayType = FieldType.array(FieldType.array(FieldType.INT32));
    Schema schema = Schema.builder().addField("f_array", arrayType).build();
    Row row =
        Row.withSchema(schema)
            .addArray(
                Lists.newArrayList(1, 2, 3, 4),
                Lists.newArrayList(5, 6, 7, 8),
                Lists.newArrayList(9, 10, 11, 12))
            .build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testIterableOfIterable() throws Exception {
    FieldType iterableType = FieldType.iterable(FieldType.array(FieldType.INT32));
    Schema schema = Schema.builder().addField("f_iter", iterableType).build();
    Row row =
        Row.withSchema(schema)
            .addIterable(
                ImmutableList.of(
                    Lists.newArrayList(1, 2, 3, 4),
                    Lists.newArrayList(5, 6, 7, 8),
                    Lists.newArrayList(9, 10, 11, 12)))
            .build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testLogicalType() throws Exception {
    EnumerationType enumeration = EnumerationType.create("one", "two", "three");
    Schema schema = Schema.builder().addLogicalTypeField("f_enum", enumeration).build();
    Row row = Row.withSchema(schema).addValue(enumeration.valueOf("two")).build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testLogicalTypeInCollection() throws Exception {
    EnumerationType enumeration = EnumerationType.create("one", "two", "three");
    Schema schema =
        Schema.builder().addArrayField("f_enum_array", FieldType.logicalType(enumeration)).build();
    Row row =
        Row.withSchema(schema)
            .addArray(enumeration.valueOf("two"), enumeration.valueOf("three"))
            .build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  private static class NestedLogicalType implements LogicalType<String, EnumerationType.Value> {
    EnumerationType enumeration;

    NestedLogicalType(EnumerationType enumeration) {
      this.enumeration = enumeration;
    }

    @Override
    public String getIdentifier() {
      return "";
    }

    @Override
    public FieldType getArgumentType() {
      return FieldType.STRING;
    }

    @Override
    public FieldType getBaseType() {
      return FieldType.logicalType(enumeration);
    }

    @Override
    @NonNull
    public Value toBaseType(@NonNull String input) {
      return enumeration.valueOf(input);
    }

    @Override
    @NonNull
    public String toInputType(@NonNull Value base) {
      return enumeration.toString(base);
    }
  }

  @Test
  public void testNestedLogicalTypes() throws Exception {
    EnumerationType enumeration = EnumerationType.create("one", "two", "three");
    Schema schema =
        Schema.builder()
            .addLogicalTypeField("f_nested_logical_type", new NestedLogicalType(enumeration))
            .build();
    Row row = Row.withSchema(schema).addValue("two").build();

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test(expected = NonDeterministicException.class)
  public void testVerifyDeterministic() throws NonDeterministicException {
    Schema schema =
        Schema.builder()
            .addField("f1", FieldType.DOUBLE)
            .addField("f2", FieldType.FLOAT)
            .addField("f3", FieldType.INT32)
            .build();
    RowCoder coder = RowCoder.of(schema);

    coder.verifyDeterministic();
  }

  @Test(expected = NonDeterministicException.class)
  public void testVerifyDeterministicNestedRow() throws NonDeterministicException {
    Schema schema =
        Schema.builder()
            .addField(
                "f1",
                FieldType.row(
                    Schema.builder()
                        .addField("a1", FieldType.DOUBLE)
                        .addField("a2", FieldType.INT64)
                        .build()))
            .build();
    RowCoder coder = RowCoder.of(schema);

    coder.verifyDeterministic();
  }

  @Test
  public void testConsistentWithEqualsBytesField() throws Exception {
    Schema schema = Schema.of(Schema.Field.of("f1", FieldType.BYTES));
    Row row1 = Row.withSchema(schema).addValue(new byte[] {1, 2, 3, 4}).build();
    Row row2 = Row.withSchema(schema).addValue(new byte[] {1, 2, 3, 4}).build();
    RowCoder coder = RowCoder.of(schema);

    Assume.assumeTrue(coder.consistentWithEquals());

    CoderProperties.coderConsistentWithEquals(coder, row1, row2);
  }

  @Test
  public void testEqualsMapWithBytesKeyFieldWorksOnReferenceEquality() throws Exception {
    FieldType fieldType = FieldType.map(FieldType.BYTES, FieldType.INT32);
    Schema schema = Schema.of(Schema.Field.of("f1", fieldType));
    RowCoder coder = RowCoder.of(schema);

    Map<byte[], Integer> map = Collections.singletonMap(new byte[] {1, 2, 3, 4}, 1);
    Row row1 = Row.withSchema(schema).addValue(map).build();
    Row row2 = Row.withSchema(schema).addValue(map).build();

    Assume.assumeTrue(coder.consistentWithEquals());

    CoderProperties.coderConsistentWithEquals(coder, row1, row2);
  }

  @Test
  public void testConsistentWithEqualsArrayOfBytes() throws Exception {
    FieldType fieldType = FieldType.array(FieldType.BYTES);
    Schema schema = Schema.of(Schema.Field.of("f1", fieldType));
    RowCoder coder = RowCoder.of(schema);

    List<byte[]> list1 = Collections.singletonList(new byte[] {1, 2, 3, 4});
    Row row1 = Row.withSchema(schema).addValue(list1).build();

    List<byte[]> list2 = Collections.singletonList(new byte[] {1, 2, 3, 4});
    Row row2 = Row.withSchema(schema).addValue(list2).build();

    Assume.assumeTrue(coder.consistentWithEquals());

    CoderProperties.coderConsistentWithEquals(coder, row1, row2);
  }

  @Test
  public void testConsistentWithEqualsArrayOfArrayOfBytes() throws Exception {
    FieldType fieldType = FieldType.array(FieldType.array(FieldType.BYTES));
    Schema schema = Schema.of(Schema.Field.of("f1", fieldType));
    RowCoder coder = RowCoder.of(schema);

    List<byte[]> innerList1 = Collections.singletonList(new byte[] {1, 2, 3, 4});
    List<List<byte[]>> list1 = Collections.singletonList(innerList1);
    Row row1 = Row.withSchema(schema).addValue(list1).build();

    List<byte[]> innerList2 = Collections.singletonList(new byte[] {1, 2, 3, 4});
    List<List<byte[]>> list2 = Collections.singletonList(innerList2);
    Row row2 = Row.withSchema(schema).addValue(list2).build();

    Assume.assumeTrue(coder.consistentWithEquals());

    CoderProperties.coderConsistentWithEquals(coder, row1, row2);
  }

  @Test
  public void testConsistentWithEqualsArrayWithNull() throws Exception {
    Schema schema =
        Schema.builder()
            .addField("a", Schema.FieldType.array(Schema.FieldType.INT32.withNullable(true)))
            .build();

    Row row = Row.withSchema(schema).addValue(Arrays.asList(1, null)).build();
    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testConsistentWithEqualsIterableWithNull() throws Exception {
    Schema schema =
        Schema.builder()
            .addField("a", Schema.FieldType.iterable(Schema.FieldType.INT32.withNullable(true)))
            .build();

    Row row = Row.withSchema(schema).addValue(Arrays.asList(1, null)).build();
    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testConsistentWithEqualsMapWithNull() throws Exception {
    Schema schema =
        Schema.builder()
            .addField(
                "a",
                Schema.FieldType.map(
                    Schema.FieldType.INT32, Schema.FieldType.INT32.withNullable(true)))
            .build();

    Row row = Row.withSchema(schema).addValue(Collections.singletonMap(1, null)).build();
    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  @Test
  public void testEncodingPositionReorderFields() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .build();
    Schema schema2 =
        Schema.builder()
            .addNullableField("f_string", FieldType.STRING)
            .addNullableField("f_int32", FieldType.INT32)
            .build();
    schema2.setEncodingPositions(ImmutableMap.of("f_int32", 0, "f_string", 1));
    Row row =
        Row.withSchema(schema1)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    Row expected =
        Row.withSchema(schema2)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(row, os);
    Row decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(expected, decoded);
  }

  @Test
  public void testEncodingPositionReorderFieldsWithNulls() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .build();
    Schema schema2 =
        Schema.builder()
            .addNullableField("f_string", FieldType.STRING)
            .addNullableField("f_int32", FieldType.INT32)
            .build();
    schema2.setEncodingPositions(ImmutableMap.of("f_int32", 0, "f_string", 1));
    Row schema1row =
        Row.withSchema(schema1)
            .withFieldValue("f_int32", null)
            .withFieldValue("f_string", "hello world!")
            .build();

    Row schema2row =
        Row.withSchema(schema2)
            .withFieldValue("f_int32", null)
            .withFieldValue("f_string", "hello world!")
            .build();

    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(schema1row, os);
    Row schema1to2decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(schema2row, schema1to2decoded);

    os.reset();
    RowCoder.of(schema2).encode(schema2row, os);
    Row schema2to1decoded = RowCoder.of(schema1).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(schema1row, schema2to1decoded);
  }

  @Test
  public void testEncodingPositionReorderViaStaticOverride() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("failsafeTableRowPayload", FieldType.STRING)
            .addByteArrayField("payload")
            .addNullableField("timestamp", FieldType.INT32)
            .addNullableField("unknownFieldsPayload", FieldType.STRING)
            .build();
    UUID uuid = UUID.randomUUID();
    schema1.setUUID(uuid);

    Row row =
        Row.withSchema(schema1)
            .addValues("", "hello world!".getBytes(StandardCharsets.UTF_8), 1, "")
            .build();
    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(row, os);
    // Pretend that we are restarting and want to recover from persisted state with a compatible
    // schema using the
    // overridden encoding positions.
    RowCoder.clearGeneratedRowCoders();
    RowCoder.overrideEncodingPositions(
        uuid,
        ImmutableMap.of(
            "failsafeTableRowPayload", 0, "payload", 1, "timestamp", 2, "unknownFieldsPayload", 3));

    Schema schema2 =
        Schema.builder()
            .addByteArrayField("payload")
            .addNullableField("timestamp", FieldType.INT32)
            .addNullableField("unknownFieldsPayload", FieldType.STRING)
            .addNullableField("failsafeTableRowPayload", FieldType.STRING)
            .build();
    schema2.setUUID(uuid);

    Row expected =
        Row.withSchema(schema2)
            .addValues("hello world!".getBytes(StandardCharsets.UTF_8), 1, "", "")
            .build();
    Row decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(expected, decoded);
  }

  @Test
  public void testEncodingPositionReorderViaStaticOverrideWithNulls() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("failsafeTableRowPayload", FieldType.BYTES)
            .addByteArrayField("payload")
            .addNullableField("timestamp", FieldType.INT32)
            .addNullableField("unknownFieldsPayload", FieldType.BYTES)
            .build();
    UUID uuid = UUID.randomUUID();
    schema1.setUUID(uuid);

    Row row =
        Row.withSchema(schema1)
            .addValues(null, "hello world!".getBytes(StandardCharsets.UTF_8), 1, null)
            .build();
    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(row, os);
    // Pretend that we are restarting and want to recover from persisted state with a compatible
    // schema using the overridden encoding positions.
    RowCoder.clearGeneratedRowCoders();
    RowCoder.overrideEncodingPositions(
        uuid,
        ImmutableMap.of(
            "failsafeTableRowPayload", 0, "payload", 1, "timestamp", 2, "unknownFieldsPayload", 3));

    Schema schema2 =
        Schema.builder()
            .addByteArrayField("payload")
            .addNullableField("timestamp", FieldType.INT32)
            .addNullableField("unknownFieldsPayload", FieldType.BYTES)
            .addNullableField("failsafeTableRowPayload", FieldType.BYTES)
            .build();
    schema2.setUUID(uuid);

    Row expected =
        Row.withSchema(schema2)
            .addValues("hello world!".getBytes(StandardCharsets.UTF_8), 1, null, null)
            .build();
    Row decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(expected, decoded);
  }

  @Test
  public void testEncodingPositionAddNewFields() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .build();
    Schema schema2 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .addNullableField("f_boolean", FieldType.BOOLEAN)
            .build();
    Row row =
        Row.withSchema(schema1)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    Row expected =
        Row.withSchema(schema2)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(row, os);
    Row decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(expected, decoded);
  }

  @Test
  public void testEncodingPositionAddNewFieldsAndReorderExisting() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .build();
    Schema schema2 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_boolean", FieldType.BOOLEAN)
            .addNullableField("f_string", FieldType.STRING)
            .build();
    schema2.setEncodingPositions(ImmutableMap.of("f_int32", 0, "f_string", 1, "f_boolean", 2));

    Row row =
        Row.withSchema(schema1)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    Row expected =
        Row.withSchema(schema2)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(row, os);
    Row decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(expected, decoded);
  }

  @Test
  public void testEncodingPositionRemoveFields() throws Exception {
    Schema schema1 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .addNullableField("f_boolean", FieldType.BOOLEAN)
            .build();

    Schema schema2 =
        Schema.builder()
            .addNullableField("f_int32", FieldType.INT32)
            .addNullableField("f_string", FieldType.STRING)
            .build();

    Row row =
        Row.withSchema(schema1)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .withFieldValue("f_boolean", true)
            .build();

    Row expected =
        Row.withSchema(schema2)
            .withFieldValue("f_int32", 42)
            .withFieldValue("f_string", "hello world!")
            .build();

    ByteArrayOutputStream os = new ByteArrayOutputStream();
    RowCoder.of(schema1).encode(row, os);
    Row decoded = RowCoder.of(schema2).decode(new ByteArrayInputStream(os.toByteArray()));
    assertEquals(expected, decoded);
  }

  @Test
  public void testStaticEncoding() throws Exception {
    Schema schema =
        Schema.builder()
            .addInt32Field("f_int32")
            .addStringField("f_string")
            .setOptions(
                Schema.Options.builder()
                    .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
                    .build())
            .build();
    Row row = Row.withSchema(schema).addValues(42, "hello world!").build();
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    RowCoder.of(schema).encode(row, bos);
    assertEquals(14, bos.toByteArray().length);

    CoderProperties.coderDecodeEncodeEqual(RowCoder.of(schema), row);
  }

  private static class DateTimePassThroughLogicalType
      extends PassThroughLogicalType<ReadableInstant> {
    DateTimePassThroughLogicalType(FieldType baseType) {
      super("datetime_passthrough", FieldType.STRING, "", baseType);
    }
  }

  @Test
  public void testDateTimeLogicalTypeCoderMethods() throws Exception {
    Coder<ReadableInstant> coder =
        SchemaCoder.coderForFieldType(
            FieldType.logicalType(new DateTimePassThroughLogicalType(FieldType.DATETIME)));

    DateTime utc = new DateTime(123456789L, DateTimeZone.UTC);
    DateTime plusTwo = new DateTime(123456789L, DateTimeZone.forOffsetHours(2));

    // Encoding/decoding and structuralValue consistency across different DateTimeZones for the
    // same instant (DateTime.equals is false across zones, but Instant encoding is identical).
    CoderProperties.coderDecodeEncodeEqual(coder, utc);
    assertEquals(coder.structuralValue(utc), coder.structuralValue(plusTwo));
    assertThrows(IllegalArgumentException.class, () -> coder.structuralValue(null));

    // Byte size observation must convert ReadableInstant -> Instant without ClassCastException.
    assertTrue(coder.isRegisterByteSizeObserverCheap(utc));
    long[] observedBytes = new long[1];
    ElementByteSizeObserver observer =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementByteSize) {
            observedBytes[0] += elementByteSize;
          }
        };
    coder.registerByteSizeObserver(utc, observer);
    observer.advance();
    assertTrue(observedBytes[0] > 0);

    // Nullable DATETIME base type should also convert ReadableInstant -> Instant.
    Coder<ReadableInstant> nullableCoder =
        SchemaCoder.coderForFieldType(
            FieldType.logicalType(
                new DateTimePassThroughLogicalType(FieldType.DATETIME.withNullable(true))));
    CoderProperties.coderDecodeEncodeEqual(nullableCoder, utc);
    assertEquals(nullableCoder.structuralValue(utc), nullableCoder.structuralValue(plusTwo));
    assertTrue(nullableCoder.isRegisterByteSizeObserverCheap(utc));
  }
}
