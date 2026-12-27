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
package org.apache.beam.sdk.values;

import static org.apache.beam.sdk.schemas.Schema.toSchema;
import static org.apache.beam.sdk.values.Row.toRow;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.FixedBytes;
import org.apache.beam.sdk.util.SerializableUtils;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;

/** Unit tests for {@link Row}. */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
})
public class RowTest {

  @Rule public ExpectedException thrown = ExpectedException.none();

  @Test
  public void testCreatesNullRecord() {
    Schema type =
        Stream.of(
                Schema.Field.of("f_byte", FieldType.BYTE).withNullable(true),
                Schema.Field.of("f_int16", FieldType.INT16).withNullable(true),
                Schema.Field.of("f_int32", FieldType.INT32).withNullable(true),
                Schema.Field.of("f_int64", FieldType.INT64).withNullable(true),
                Schema.Field.of("f_decimal", FieldType.DECIMAL).withNullable(true),
                Schema.Field.of("f_float", FieldType.FLOAT).withNullable(true),
                Schema.Field.of("f_double", FieldType.DOUBLE).withNullable(true),
                Schema.Field.of("f_string", FieldType.STRING).withNullable(true),
                Schema.Field.of("f_datetime", FieldType.DATETIME).withNullable(true),
                Schema.Field.of("f_boolean", FieldType.BOOLEAN).withNullable(true),
                Schema.Field.of("f_array", FieldType.array(FieldType.DATETIME)).withNullable(true),
                Schema.Field.of("f_iter", FieldType.iterable(FieldType.DATETIME))
                    .withNullable(true),
                Schema.Field.of("f_map", FieldType.map(FieldType.INT32, FieldType.DOUBLE))
                    .withNullable(true))
            .collect(toSchema());

    Row row = Row.nullRow(type);

    assertNull(row.getByte("f_byte"));
    assertNull(row.getByte(0));
    assertNull(row.getInt16("f_int16"));
    assertNull(row.getInt16(1));
    assertNull(row.getInt32("f_int32"));
    assertNull(row.getInt32(2));
    assertNull(row.getInt64("f_int64"));
    assertNull(row.getInt64(3));
    assertNull(row.getDecimal("f_decimal"));
    assertNull(row.getDecimal(4));
    assertNull(row.getFloat("f_float"));
    assertNull(row.getFloat(5));
    assertNull(row.getDouble("f_double"));
    assertNull(row.getDouble(6));
    assertNull(row.getString("f_string"));
    assertNull(row.getString(7));
    assertNull(row.getDateTime("f_datetime"));
    assertNull(row.getDateTime(8));
    assertNull(row.getBoolean("f_boolean"));
    assertNull(row.getBoolean(9));
    assertNull(row.getBoolean("f_array"));
    assertNull(row.getBoolean(10));
    assertNull(row.getBoolean("f_iter"));
    assertNull(row.getBoolean(11));
    assertNull(row.getBoolean("f_map"));
    assertNull(row.getBoolean(12));
  }

  @Test
  public void testRejectsNullRecord() {
    Schema type = Stream.of(Schema.Field.of("f_int", Schema.FieldType.INT32)).collect(toSchema());
    thrown.expect(IllegalArgumentException.class);
    Row.nullRow(type);
  }

  @Test
  public void testCreatesRecord() {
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
        new DateTime().withDate(1979, 03, 14).withTime(1, 2, 3, 4).withZone(DateTimeZone.UTC);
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

    assertEquals((byte) 0, (Object) row.getByte("f_byte"));
    assertEquals((byte) 0, (Object) row.getByte(0));
    assertEquals((short) 1, (Object) row.getInt16("f_int16"));
    assertEquals((short) 1, (Object) row.getInt16(1));
    assertEquals((int) 2, (Object) row.getInt32("f_int32"));
    assertEquals((int) 2, (Object) row.getInt32(2));
    assertEquals((long) 3, (Object) row.getInt64("f_int64"));
    assertEquals((long) 3, (Object) row.getInt64(3));
    assertEquals(new BigDecimal("2.3"), row.getDecimal("f_decimal"));
    assertEquals(new BigDecimal("2.3"), row.getDecimal(4));
    assertEquals(1.2f, row.getFloat("f_float"), 0);
    assertEquals(1.2f, row.getFloat(5), 0);
    assertEquals(3.0d, row.getDouble("f_double"), 0);
    assertEquals(3.0d, row.getDouble(6), 0);
    assertEquals("str", row.getString("f_string"));
    assertEquals("str", row.getString(7));
    assertEquals(dateTime, row.getDateTime("f_datetime"));
    assertEquals(dateTime, row.getDateTime(8));
    assertFalse(row.getBoolean("f_boolean"));
    assertFalse(row.getBoolean(9));
  }

  @Test
  public void testCreatesNestedRow() {
    Schema nestedType =
        Stream.of(Schema.Field.of("f1_str", Schema.FieldType.STRING)).collect(toSchema());

    Schema type =
        Stream.of(
                Schema.Field.of("f_int", Schema.FieldType.INT32),
                Schema.Field.of("nested", Schema.FieldType.row(nestedType)))
            .collect(toSchema());
    Row nestedRow = Row.withSchema(nestedType).addValues("foobar").build();
    Row row = Row.withSchema(type).addValues(42, nestedRow).build();
    assertEquals((int) 42, (Object) row.getInt32("f_int"));
    assertEquals("foobar", row.getRow("nested").getString("f1_str"));
  }

  @Test
  public void testCreatesArray() {
    List<Integer> data = Lists.newArrayList(2, 3, 5, 7);
    Schema type =
        Stream.of(Schema.Field.of("array", Schema.FieldType.array(Schema.FieldType.INT32)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));
  }

  @Test
  public void testCreatesIterable() {
    List<Integer> data = Lists.newArrayList(2, 3, 5, 7);
    Schema type =
        Stream.of(Schema.Field.of("iter", Schema.FieldType.iterable(Schema.FieldType.INT32)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, Lists.newArrayList(row.getIterable("iter")));
  }

  @Test
  public void testCreatesAndComparesNullArray() {
    List<Integer> data = null;
    Schema type =
        Stream.of(Schema.Field.nullable("array", Schema.FieldType.array(Schema.FieldType.INT32)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));

    Row otherNonNull = Row.withSchema(type).addValue(ImmutableList.of(1, 2, 3)).build();
    Row otherNull = Row.withSchema(type).addValue(null).build();
    assertNotEquals(otherNonNull, row);
    assertEquals(otherNull, row);
  }

  @Test
  public void testCreatesAndComparesNullIterable() {
    List<Integer> data = null;
    Schema type =
        Stream.of(Schema.Field.nullable("iter", Schema.FieldType.iterable(Schema.FieldType.INT32)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, (List) row.getArray("iter"));

    Row otherNonNull = Row.withSchema(type).addValue(ImmutableList.of(1, 2, 3)).build();
    Row otherNull = Row.withSchema(type).addValue(null).build();
    assertNotEquals(otherNonNull, row);
    assertEquals(otherNull, row);
  }

  @Test
  public void testCreatesArrayWithNullElement() {
    List<Integer> data = Lists.newArrayList(2, null, 5, null);
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "array", Schema.FieldType.array(Schema.FieldType.INT32.withNullable(true))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));
  }

  @Test
  public void testCreatesIterableWithNullElement() {
    List<Integer> data = Lists.newArrayList(2, null, 5, null);
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "iter", Schema.FieldType.iterable(Schema.FieldType.INT32.withNullable(true))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, Lists.newArrayList(row.getIterable("iter")));
  }

  @Test
  public void testCreatesRowArray() {
    Schema nestedType = Stream.of(Schema.Field.of("f1_str", FieldType.STRING)).collect(toSchema());
    List<Row> data =
        Lists.newArrayList(
            Row.withSchema(nestedType).addValues("one").build(),
            Row.withSchema(nestedType).addValues("two").build(),
            Row.withSchema(nestedType).addValues("three").build());

    Schema type =
        Stream.of(Schema.Field.of("array", FieldType.array(FieldType.row(nestedType))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));
  }

  @Test
  public void testCreatesRowIterable() {
    Schema nestedType = Stream.of(Schema.Field.of("f1_str", FieldType.STRING)).collect(toSchema());
    List<Row> data =
        Lists.newArrayList(
            Row.withSchema(nestedType).addValues("one").build(),
            Row.withSchema(nestedType).addValues("two").build(),
            Row.withSchema(nestedType).addValues("three").build());

    Schema type =
        Stream.of(Schema.Field.of("iter", FieldType.iterable(FieldType.row(nestedType))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, Lists.newArrayList(row.getIterable("iter")));
  }

  @Test
  public void testCreatesArrayArray() {
    List<List<Integer>> data = Lists.<List<Integer>>newArrayList(Lists.newArrayList(1, 2, 3, 4));
    Schema type =
        Stream.of(Schema.Field.of("array", FieldType.array(FieldType.array(FieldType.INT32))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));
  }

  @Test
  public void testCreatesIterableArray() {
    List<List<Integer>> data = Lists.<List<Integer>>newArrayList(Lists.newArrayList(1, 2, 3, 4));
    Schema type =
        Stream.of(Schema.Field.of("iter", FieldType.iterable(FieldType.array(FieldType.INT32))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, Lists.newArrayList(row.getIterable("iter")));
  }

  @Test
  public void testCreatesArrayArrayWithNullElement() {
    List<List<Integer>> data =
        Lists.<List<Integer>>newArrayList(Lists.newArrayList(1, null, 3, null), null);
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "array",
                    FieldType.array(
                            FieldType.array(FieldType.INT32.withNullable(true)).withNullable(true))
                        .withNullable(true)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));
  }

  @Test
  public void testCreatesIterableIterableWithNullElement() {
    List<List<Integer>> data =
        Lists.<List<Integer>>newArrayList(Lists.newArrayList(1, null, 3, null), null);
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "iter",
                    FieldType.iterable(
                            FieldType.iterable(FieldType.INT32.withNullable(true))
                                .withNullable(true))
                        .withNullable(true)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, Lists.newArrayList(row.getIterable("iter")));
  }

  @Test
  public void testCreatesArrayOfMap() {
    List<Map<Integer, String>> data =
        ImmutableList.<Map<Integer, String>>builder()
            .add(ImmutableMap.of(1, "value1"))
            .add(ImmutableMap.of(2, "value2"))
            .build();
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "array", FieldType.array(FieldType.map(FieldType.INT32, FieldType.STRING))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addArray(data).build();
    assertEquals(data, (List) row.getArray("array"));
  }

  @Test
  public void testCreatesIterableOfMap() {
    List<Map<Integer, String>> data =
        ImmutableList.<Map<Integer, String>>builder()
            .add(ImmutableMap.of(1, "value1"))
            .add(ImmutableMap.of(2, "value2"))
            .build();
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "iter", FieldType.iterable(FieldType.map(FieldType.INT32, FieldType.STRING))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addIterable(data).build();
    assertEquals(data, Lists.newArrayList(row.getIterable("iter")));
  }

  @Test
  public void testCreateMapWithPrimitiveValue() {
    Map<Integer, String> data =
        ImmutableMap.<Integer, String>builder()
            .put(1, "value1")
            .put(2, "value2")
            .put(3, "value3")
            .put(4, "value4")
            .build();
    Schema type =
        Stream.of(Schema.Field.of("map", FieldType.map(FieldType.INT32, FieldType.STRING)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, row.getMap("map"));
  }

  @Test
  public void testCreateAndCompareNullMap() {
    List<Integer> data = null;
    Schema type =
        Stream.of(Schema.Field.nullable("map", FieldType.map(FieldType.INT32, FieldType.STRING)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, (List) row.getArray("map"));

    Row otherNonNull = Row.withSchema(type).addValue(ImmutableMap.of(1, "value1")).build();
    Row otherNull = Row.withSchema(type).addValue(null).build();
    assertNotEquals(otherNonNull, row);
    assertEquals(otherNull, row);
  }

  @Test
  public void testCreateAndCompareMapWithNullValue() {
    Map<Integer, String> data = new HashMap();
    data.put(1, "value1");
    data.put(2, "value2");
    data.put(3, null);
    data.put(4, null);
    Schema type =
        Stream.of(Schema.Field.of("map", FieldType.map(FieldType.INT32, FieldType.STRING, true)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, row.getMap("map"));

    Map<Integer, String> onlyNullValueData = new HashMap();
    onlyNullValueData.put(1, null);
    onlyNullValueData.put(2, null);

    Map<Integer, String> otherOnlyNullValueData = new HashMap();
    otherOnlyNullValueData.put(3, null);
    otherOnlyNullValueData.put(4, null);

    Row otherNonNullValue =
        Row.withSchema(type)
            .addValue(ImmutableMap.of(1, "value1", 2, "value2", 3, "value3", 4, "value4"))
            .build();
    Row otherNullValue = Row.withSchema(type).addValue(data).build();
    Row onlyNullValue = Row.withSchema(type).addValue(onlyNullValueData).build();
    Row otherOnlyNullValue = Row.withSchema(type).addValue(otherOnlyNullValueData).build();
    assertNotEquals(otherNonNullValue, row);
    assertEquals(otherNullValue, row);
    assertNotEquals(onlyNullValue, otherOnlyNullValue);
  }

  @Test
  public void testCreateMapWithArrayValue() {
    Map<Integer, List<String>> data =
        ImmutableMap.<Integer, List<String>>builder()
            .put(1, Arrays.asList("value1"))
            .put(2, Arrays.asList("value2"))
            .build();
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "map", FieldType.map(FieldType.INT32, FieldType.array(FieldType.STRING))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, row.getMap("map"));
  }

  @Test
  public void testCreateMapWithMapValue() {
    Map<Integer, Map<Integer, String>> data =
        ImmutableMap.<Integer, Map<Integer, String>>builder()
            .put(1, ImmutableMap.of(1, "value1"))
            .put(2, ImmutableMap.of(2, "value2"))
            .build();
    Schema type =
        Stream.of(
                Schema.Field.of(
                    "map",
                    FieldType.map(
                        FieldType.INT32, FieldType.map(FieldType.INT32, FieldType.STRING))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, row.getMap("map"));
  }

  @Test
  public void testCreateMapWithMapValueWithNull() {
    Map<Integer, Map<Integer, String>> data = new HashMap();
    Map<Integer, String> innerData = new HashMap();
    innerData.put(11, null);
    innerData.put(12, "value3");
    data.put(1, ImmutableMap.of(1, "value1"));
    data.put(2, ImmutableMap.of(2, "value2"));
    data.put(3, null);
    data.put(4, innerData);

    Schema type =
        Stream.of(
                Schema.Field.of(
                    "map",
                    FieldType.map(
                        FieldType.INT32,
                        FieldType.map(FieldType.INT32, FieldType.STRING, true),
                        true)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, row.getMap("map"));
  }

  @Test
  public void testCreateMapWithRowValue() {
    Schema nestedType = Stream.of(Schema.Field.of("f1_str", FieldType.STRING)).collect(toSchema());
    Map<Integer, Row> data =
        ImmutableMap.<Integer, Row>builder()
            .put(1, Row.withSchema(nestedType).addValues("one").build())
            .put(2, Row.withSchema(nestedType).addValues("two").build())
            .build();
    Schema type =
        Stream.of(Schema.Field.of("map", FieldType.map(FieldType.INT32, FieldType.row(nestedType))))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(data).build();
    assertEquals(data, row.getMap("map"));
  }

  @Test
  public void testLogicalTypeWithRowValue() {
    EnumerationType enumerationType = EnumerationType.create("zero", "one", "two");
    Schema type =
        Stream.of(Schema.Field.of("f1_enum", FieldType.logicalType(enumerationType)))
            .collect(toSchema());
    Row row = Row.withSchema(type).addValue(enumerationType.valueOf("zero")).build();
    assertEquals(enumerationType.valueOf(0), row.getValue(0));
    assertEquals(
        enumerationType.valueOf("zero"), row.getLogicalTypeValue(0, EnumerationType.Value.class));
  }

  @Test
  public void testLogicalTypeWithRowValueName() {
    EnumerationType enumerationType = EnumerationType.create("zero", "one", "two");
    Schema type =
        Stream.of(Schema.Field.of("f1_enum", FieldType.logicalType(enumerationType)))
            .collect(toSchema());
    Row row =
        Row.withSchema(type).withFieldValue("f1_enum", enumerationType.valueOf("zero")).build();
    assertEquals(enumerationType.valueOf(0), row.getValue(0));
    assertEquals(
        enumerationType.valueOf("zero"), row.getLogicalTypeValue(0, EnumerationType.Value.class));
  }

  @Test
  public void testLogicalTypeWithRowValueOverride() {
    EnumerationType enumerationType = EnumerationType.create("zero", "one", "two");
    Schema type =
        Stream.of(Schema.Field.of("f1_enum", FieldType.logicalType(enumerationType)))
            .collect(toSchema());
    Row row =
        Row.withSchema(type).withFieldValue("f1_enum", enumerationType.valueOf("zero")).build();
    Row overriddenRow =
        Row.fromRow(row).withFieldValue("f1_enum", enumerationType.valueOf("one")).build();
    assertEquals(enumerationType.valueOf(1), overriddenRow.getValue(0));
    assertEquals(
        enumerationType.valueOf("one"),
        overriddenRow.getLogicalTypeValue(0, EnumerationType.Value.class));
  }

  @Test
  public void testCreateWithNames() {
    Schema type =
        Stream.of(
                Schema.Field.of("f_str", FieldType.STRING),
                Schema.Field.of("f_byte", FieldType.BYTE),
                Schema.Field.of("f_short", FieldType.INT16),
                Schema.Field.of("f_int", FieldType.INT32),
                Schema.Field.of("f_long", FieldType.INT64),
                Schema.Field.of("f_float", FieldType.FLOAT),
                Schema.Field.of("f_double", FieldType.DOUBLE),
                Schema.Field.of("f_decimal", FieldType.DECIMAL),
                Schema.Field.of("f_boolean", FieldType.BOOLEAN),
                Schema.Field.of("f_datetime", FieldType.DATETIME),
                Schema.Field.of("f_bytes", FieldType.BYTES),
                Schema.Field.of("f_array", FieldType.array(FieldType.STRING)),
                Schema.Field.of("f_iterable", FieldType.iterable(FieldType.STRING)),
                Schema.Field.of("f_map", FieldType.map(FieldType.STRING, FieldType.STRING)))
            .collect(toSchema());

    DateTime dateTime =
        new DateTime().withDate(1979, 03, 14).withTime(1, 2, 3, 4).withZone(DateTimeZone.UTC);
    byte[] bytes = new byte[] {1, 2, 3, 4};

    Row row =
        Row.withSchema(type)
            .withFieldValue("f_str", "str1")
            .withFieldValue("f_byte", (byte) 42)
            .withFieldValue("f_short", (short) 43)
            .withFieldValue("f_int", (int) 44)
            .withFieldValue("f_long", (long) 45)
            .withFieldValue("f_float", (float) 3.14)
            .withFieldValue("f_double", (double) 3.141)
            .withFieldValue("f_decimal", new BigDecimal("3.1415"))
            .withFieldValue("f_boolean", true)
            .withFieldValue("f_datetime", dateTime)
            .withFieldValue("f_bytes", bytes)
            .withFieldValue("f_array", Lists.newArrayList("one", "two"))
            .withFieldValue("f_iterable", Lists.newArrayList("one", "two", "three"))
            .withFieldValue("f_map", ImmutableMap.of("hello", "goodbye", "here", "there"))
            .build();

    Row expectedRow =
        Row.withSchema(type)
            .addValues(
                "str1",
                (byte) 42,
                (short) 43,
                (int) 44,
                (long) 45,
                (float) 3.14,
                (double) 3.141,
                new BigDecimal("3.1415"),
                true,
                dateTime,
                bytes,
                Lists.newArrayList("one", "two"),
                Lists.newArrayList("one", "two", "three"),
                ImmutableMap.of("hello", "goodbye", "here", "there"))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testCreateWithNestedNames() {
    Schema nestedType =
        Stream.of(
                Schema.Field.of("f_str", FieldType.STRING),
                Schema.Field.of("f_int", FieldType.INT32))
            .collect(toSchema());
    Schema topType =
        Stream.of(
                Schema.Field.of("top_int", FieldType.INT32),
                Schema.Field.of("f_nested", FieldType.row(nestedType)))
            .collect(toSchema());
    Row row =
        Row.withSchema(topType)
            .withFieldValue("top_int", 42)
            .withFieldValue("f_nested.f_str", "string")
            .withFieldValue("f_nested.f_int", 43)
            .build();

    Row expectedRow =
        Row.withSchema(topType)
            .addValues(42, Row.withSchema(nestedType).addValues("string", 43).build())
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testCreateWithCollectionNames() {
    Schema type =
        Stream.of(
                Schema.Field.of("f_array", FieldType.array(FieldType.INT32)),
                Schema.Field.of("f_iterable", FieldType.iterable(FieldType.INT32)),
                Schema.Field.of("f_map", FieldType.map(FieldType.STRING, FieldType.STRING)))
            .collect(toSchema());

    Row row =
        Row.withSchema(type)
            .withFieldValue("f_array", ImmutableList.of(1, 2, 3))
            .withFieldValue("f_iterable", ImmutableList.of(1, 2, 3))
            .withFieldValue("f_map", ImmutableMap.of("one", "two"))
            .build();

    Row expectedRow =
        Row.withSchema(type)
            .addValues(
                ImmutableList.of(1, 2, 3), ImmutableList.of(1, 2, 3), ImmutableMap.of("one", "two"))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testOverrideRow() {
    Schema type =
        Stream.of(
                Schema.Field.of("f_str", FieldType.STRING),
                Schema.Field.of("f_int", FieldType.INT32))
            .collect(toSchema());
    Row sourceRow =
        Row.withSchema(type).withFieldValue("f_str", "string").withFieldValue("f_int", 42).build();

    Row modifiedRow = Row.fromRow(sourceRow).withFieldValue("f_str", "modifiedString").build();

    Row expectedRow =
        Row.withSchema(type)
            .withFieldValue("f_str", "modifiedString")
            .withFieldValue("f_int", 42)
            .build();
    assertEquals(expectedRow, modifiedRow);
  }

  @Test
  public void testOverrideNestedRow() {
    Schema nestedType =
        Stream.of(
                Schema.Field.of("f_str", FieldType.STRING),
                Schema.Field.of("f_int", FieldType.INT32))
            .collect(toSchema());
    Schema topType =
        Stream.of(
                Schema.Field.of("top_int", FieldType.INT32),
                Schema.Field.of("f_nested", FieldType.row(nestedType)))
            .collect(toSchema());
    Row sourceRow =
        Row.withSchema(topType)
            .withFieldValue("top_int", 42)
            .withFieldValue("f_nested.f_str", "string")
            .withFieldValue("f_nested.f_int", 43)
            .build();
    Row modifiedRow =
        Row.fromRow(sourceRow)
            .withFieldValue("f_nested.f_str", "modifiedString")
            .withFieldValue("f_nested.f_int", 143)
            .build();

    Row expectedRow =
        Row.withSchema(topType)
            .withFieldValue("top_int", 42)
            .withFieldValue("f_nested.f_str", "modifiedString")
            .withFieldValue("f_nested.f_int", 143)
            .build();
    assertEquals(expectedRow, modifiedRow);
  }

  @Test
  public void testCollector() {
    Schema type =
        Stream.of(
                Schema.Field.of("f_int", FieldType.INT32),
                Schema.Field.of("f_str", FieldType.STRING),
                Schema.Field.of("f_double", FieldType.DOUBLE))
            .collect(toSchema());

    Row row = Stream.of(1, "2", 3.0d).collect(toRow(type));

    assertEquals(1, row.<Object>getValue("f_int"));
    assertEquals("2", row.getValue("f_str"));
    assertEquals(3.0d, row.<Object>getValue("f_double"));
  }

  @Test
  public void testThrowsForIncorrectNumberOfFields() {
    Schema type =
        Stream.of(
                Schema.Field.of("f_int", FieldType.INT32),
                Schema.Field.of("f_str", FieldType.STRING),
                Schema.Field.of("f_double", FieldType.DOUBLE))
            .collect(toSchema());

    thrown.expect(IllegalArgumentException.class);
    Row.withSchema(type).addValues(1, "2").build();
  }

  @Test
  public void testByteArrayEquality() {
    byte[] a0 = new byte[] {1, 2, 3, 4};
    byte[] b0 = new byte[] {1, 2, 3, 4};

    Schema schema = Schema.of(Schema.Field.of("bytes", Schema.FieldType.BYTES));

    Row a = Row.withSchema(schema).addValue(a0).build();
    Row b = Row.withSchema(schema).addValue(b0).build();

    assertEquals(a, b);
  }

  @Test
  public void testByteBufferEquality() {
    byte[] a0 = new byte[] {1, 2, 3, 4};
    byte[] b0 = new byte[] {1, 2, 3, 4};

    Schema schema = Schema.of(Schema.Field.of("bytes", Schema.FieldType.BYTES));

    Row a = Row.withSchema(schema).addValue(ByteBuffer.wrap(a0)).build();
    Row b = Row.withSchema(schema).addValue(ByteBuffer.wrap(b0)).build();

    assertEquals(a, b);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testLogicalTypeWithInvalidInputValueByFieldName() {
    Schema schema = Schema.builder().addLogicalTypeField("char", FixedBytes.of(10)).build();
    byte[] byteArrayWithLengthFive = {1, 2, 3, 4, 5};
    Row.withSchema(schema).withFieldValue("char", byteArrayWithLengthFive).build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testLogicalTypeWithInvalidInputValueByFieldIndex() {
    Schema schema = Schema.builder().addLogicalTypeField("char", FixedBytes.of(10)).build();
    byte[] byteArrayWithLengthFive = {1, 2, 3, 4, 5};
    Row.withSchema(schema).addValues(byteArrayWithLengthFive).build();
  }

  @Test
  public void testFixedBytes() {
    Schema schema = Schema.builder().addLogicalTypeField("char", FixedBytes.of(10)).build();
    byte[] byteArray = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    Row row = Row.withSchema(schema).withFieldValue("char", byteArray).build();
    assertTrue(Arrays.equals(byteArray, row.getLogicalTypeValue("char", byte[].class)));
  }

  @Test
  public void testWithFieldValues() {
    EnumerationType enumerationType = EnumerationType.create("zero", "one", "two");
    Schema schema = Schema.builder().addLogicalTypeField("f1_enum", enumerationType).build();
    Row row =
        Row.withSchema(schema)
            .withFieldValues(ImmutableMap.of("f1_enum", enumerationType.valueOf("zero")))
            .build();
    assertEquals(enumerationType.valueOf(0), row.getValue(0));
    assertEquals(
        enumerationType.valueOf("zero"), row.getLogicalTypeValue(0, EnumerationType.Value.class));
  }

  @Test
  public void testSorted() {
    Schema unsortedNestedSchema =
        Schema.builder().addStringField("bb").addStringField("aa").addStringField("cc").build();
    Schema unsortedSchema =
        Schema.builder()
            .addStringField("d")
            .addStringField("c")
            .addRowField("e", unsortedNestedSchema)
            .addStringField("b")
            .addStringField("a")
            .build();
    Row unsortedNestedRow =
        Row.withSchema(unsortedNestedSchema).addValues("bb_val", "aa_val", "cc_val").build();
    Row unsortedRow =
        Row.withSchema(unsortedSchema)
            .addValues("d_val", "c_val", unsortedNestedRow, "b_val", "a_val")
            .build();

    Row expectedSortedNestedRow =
        Row.withSchema(unsortedNestedSchema.sorted())
            .addValues("aa_val", "bb_val", "cc_val")
            .build();
    Row expectedSortedRow =
        Row.withSchema(unsortedSchema.sorted())
            .addValues("a_val", "b_val", "c_val", "d_val", expectedSortedNestedRow)
            .build();

    Row sortedRow = unsortedRow.sorted();
    assertEquals(expectedSortedNestedRow, sortedRow.getRow("e"));
    assertEquals(expectedSortedRow, sortedRow);
    assertNotEquals(unsortedRow, sortedRow);
  }

  @Test
  public void testToSnakeCase() {
    Schema innerSchema =
        Schema.builder()
            .addStringField("myFirstNestedStringField")
            .addStringField("mySecondNestedStringField")
            .build();
    Schema schema =
        Schema.builder()
            .addStringField("myFirstStringField")
            .addStringField("mySecondStringField")
            .addRowField("myRowField", innerSchema)
            .build();

    Row innerRow = Row.withSchema(innerSchema).addValues("nested1", "nested2").build();
    Row row = Row.withSchema(schema).addValues("str1", "str2", innerRow).build();

    Row expectedSnakeCaseInnerRow =
        Row.withSchema(innerSchema.toSnakeCase()).addValues("nested1", "nested2").build();
    Row expectedSnakeCaseRow =
        Row.withSchema(schema.toSnakeCase())
            .addValues("str1", "str2", expectedSnakeCaseInnerRow)
            .build();

    assertEquals(expectedSnakeCaseInnerRow, row.toSnakeCase().getRow("my_row_field"));
    assertEquals(expectedSnakeCaseRow, row.toSnakeCase());
  }

  @Test
  public void testToCamelCase() {
    Schema innerSchema =
        Schema.builder()
            .addStringField("my_first_nested_string_field")
            .addStringField("my_second_nested_string_field")
            .build();
    Schema schema =
        Schema.builder()
            .addStringField("my_first_string_field")
            .addStringField("my_second_string_field")
            .addRowField("my_row_field", innerSchema)
            .build();

    Row innerRow = Row.withSchema(innerSchema).addValues("nested1", "nested2").build();
    Row row = Row.withSchema(schema).addValues("str1", "str2", innerRow).build();

    Row expectedCamelCaseInnerRow =
        Row.withSchema(innerSchema.toCamelCase()).addValues("nested1", "nested2").build();
    Row expectedCamelCaseRow =
        Row.withSchema(schema.toCamelCase())
            .addValues("str1", "str2", expectedCamelCaseInnerRow)
            .build();

    assertEquals(expectedCamelCaseInnerRow, row.toCamelCase().getRow("myRowField"));
    assertEquals(expectedCamelCaseRow, row.toCamelCase());
  }

  @Test
  public void testLogicalTypeDeepEqualsAndHashCode() {
    EnumerationType enumType = EnumerationType.create("A", "B");
    FieldType fixedBytesType = FieldType.logicalType(FixedBytes.of(4));
    FieldType enumFieldType = FieldType.logicalType(enumType);
    Schema schema =
        Schema.builder().addField("bytes", fixedBytesType).addField("enum", enumFieldType).build();

    Row row1 =
        Row.withSchema(schema).addValues(new byte[] {1, 2, 3, 4}, enumType.valueOf("A")).build();
    Row row2 =
        Row.withSchema(schema).addValues(new byte[] {1, 2, 3, 4}, enumType.valueOf("A")).build();
    Row differentRow =
        Row.withSchema(schema).addValues(new byte[] {1, 2, 3, 5}, enumType.valueOf("A")).build();

    assertEquals(row1, row2);
    assertEquals(row1.hashCode(), row2.hashCode());
    assertNotEquals(row1, differentRow);

    // Logical type deepHashCode must hash the converted base representation.
    assertEquals(
        Row.Equals.deepHashCode(enumType.valueOf("B"), enumFieldType),
        Row.Equals.deepHashCode(1, enumType.getBaseType()));
    assertEquals(
        Arrays.hashCode(new byte[] {1, 2, 3, 4}),
        Row.Equals.deepHashCode(new byte[] {1, 2, 3, 4}, fixedBytesType));
  }

  @Test
  public void testRowWithGettersAndRowWithStorageHashCodeParity() {
    FieldType fixedBytesType = FieldType.logicalType(FixedBytes.of(4));
    Schema schema =
        Schema.builder()
            .addInt32Field("id")
            .addByteArrayField("bytes")
            .addArrayField("tags", FieldType.STRING)
            .addMapField("counts", FieldType.STRING, FieldType.INT32)
            .addField("fixed", fixedBytesType)
            .build();

    Row storageRow =
        Row.withSchema(schema)
            .addValues(
                42,
                new byte[] {1, 2, 3},
                ImmutableList.of("a", "b"),
                ImmutableMap.of("k", 7),
                new byte[] {9, 8, 7, 6})
            .build();

    List<FieldValueGetter<Object, Object>> getters =
        Arrays.asList(
            new FieldValueGetter<Object, Object>() {
              @Override
              public Object get(Object object) {
                return 42;
              }

              @Override
              public String name() {
                return "id";
              }
            },
            new FieldValueGetter<Object, Object>() {
              @Override
              public Object get(Object object) {
                return new byte[] {1, 2, 3};
              }

              @Override
              public String name() {
                return "bytes";
              }
            },
            new FieldValueGetter<Object, Object>() {
              @Override
              public Object get(Object object) {
                return ImmutableList.of("a", "b");
              }

              @Override
              public String name() {
                return "tags";
              }
            },
            new FieldValueGetter<Object, Object>() {
              @Override
              public Object get(Object object) {
                return ImmutableMap.of("k", 7);
              }

              @Override
              public String name() {
                return "counts";
              }
            },
            new FieldValueGetter<Object, Object>() {
              @Override
              public Object get(Object object) {
                return new byte[] {9, 8, 7, 6};
              }

              @Override
              public String name() {
                return "fixed";
              }
            });

    // Wrap two distinct target objects whose identity equals/hashCode differ.
    Row gettersRow1 =
        Row.withFieldValueGetters(schema, getters, new Object(), TypeDescriptor.of(Object.class));
    Row gettersRow2 =
        Row.withFieldValueGetters(schema, getters, new Object(), TypeDescriptor.of(Object.class));

    assertEquals(storageRow, gettersRow1);
    assertEquals(gettersRow1, storageRow);
    assertEquals(gettersRow1, gettersRow2);
    assertEquals(storageRow.hashCode(), gettersRow1.hashCode());
    assertEquals(gettersRow1.hashCode(), gettersRow2.hashCode());
  }

  @Test
  public void testRowWithStorageArrayAndListSerialization() {
    Schema schema = Schema.builder().addInt32Field("id").addNullableStringField("name").build();

    Row fromArray = Row.attachValues(schema, 7, null);
    Row fromList = Row.attachValues(schema, Arrays.asList(7, null));

    assertEquals(fromArray, fromList);
    assertEquals(Arrays.asList(7, null), fromArray.getValues());
    assertEquals(Arrays.asList(7, null), fromList.getValues());
    assertEquals(2, fromArray.getFieldCount());
    assertEquals(Integer.valueOf(7), fromArray.getInt32(0));
    assertNull(fromArray.getString(1));

    Row cloned = SerializableUtils.clone(fromArray);
    assertEquals(fromArray, cloned);
    assertEquals(Arrays.asList(7, null), cloned.getValues());

    Schema emptySchema = Schema.builder().build();
    Row emptyRow = Row.withSchema(emptySchema).build();
    assertEquals(0, emptyRow.getFieldCount());
    assertTrue(emptyRow.getValues().isEmpty());
  }

  @Test
  public void testFieldValueBuilderFlatAndNestedOverrides() {
    Schema innerSchema =
        Schema.builder().addStringField("innerStr").addInt32Field("innerInt").build();
    Schema schema =
        Schema.builder()
            .addStringField("name")
            .addNullableInt64Field("optLong")
            .addRowField("nested", innerSchema)
            .build();

    Row inner =
        Row.withSchema(innerSchema)
            .withFieldValue("innerStr", "hello")
            .withFieldValue("innerInt", 10)
            .build();
    Row base =
        Row.withSchema(schema)
            .withFieldValue("name", "alice")
            .withFieldValue("nested", inner)
            .build();
    assertEquals("alice", base.getString("name"));
    assertNull(base.getInt64("optLong"));
    assertEquals(inner, base.getRow("nested"));

    // Flat override via fromRow
    Row flatUpdated =
        Row.fromRow(base).withFieldValue("name", "bob").withFieldValue("optLong", 99L).build();
    assertEquals("bob", flatUpdated.getString("name"));
    assertEquals(Long.valueOf(99L), flatUpdated.getInt64("optLong"));
    assertEquals(inner, flatUpdated.getRow("nested"));

    // Mixed flat + dotted nested override via fromRow
    Row nestedUpdated =
        Row.fromRow(flatUpdated)
            .withFieldValue("name", "charlie")
            .withFieldValue("nested.innerInt", 42)
            .build();
    assertEquals("charlie", nestedUpdated.getString("name"));
    assertEquals(Long.valueOf(99L), nestedUpdated.getInt64("optLong"));
    assertEquals("hello", nestedUpdated.getRow("nested").getString("innerStr"));
    assertEquals(Integer.valueOf(42), nestedUpdated.getRow("nested").getInt32("innerInt"));

    // Direct override replacing an earlier nested override wins and clears the nested node.
    Row replaced =
        Row.fromRow(flatUpdated)
            .withFieldValue("nested.innerInt", 77)
            .withFieldValue(
                "nested", Row.withSchema(innerSchema).addValues("replaced", 999).build())
            .build();
    assertEquals("replaced", replaced.getRow("nested").getString("innerStr"));
    assertEquals(Integer.valueOf(999), replaced.getRow("nested").getInt32("innerInt"));

    // Reverse order: direct override followed by nested override composes on top of replacement.
    Row composed =
        Row.fromRow(flatUpdated)
            .withFieldValue(
                "nested", Row.withSchema(innerSchema).addValues("replaced", 999).build())
            .withFieldValue("nested.innerInt", 42)
            .build();
    assertEquals("replaced", composed.getRow("nested").getString("innerStr"));
    assertEquals(Integer.valueOf(42), composed.getRow("nested").getInt32("innerInt"));

    // Direct null override followed by nested override builds a fresh nested Row without leaking
    // the original sourceRow's child fields.
    Schema nullableInner =
        Schema.builder().addNullableStringField("s").addNullableInt32Field("n").build();
    Schema withNullableNested = Schema.builder().addNullableRowField("sub", nullableInner).build();
    Row baseWithSub =
        Row.withSchema(withNullableNested)
            .addValue(Row.withSchema(nullableInner).addValues("orig", 1).build())
            .build();
    Row nullThenNested =
        Row.fromRow(baseWithSub).withFieldValue("sub", null).withFieldValue("sub.n", 55).build();
    assertNull(nullThenNested.getRow("sub").getString("s"));
    assertEquals(Integer.valueOf(55), nullThenNested.getRow("sub").getInt32("n"));

    // Explicit null override on nullable field via fromRow.
    Row nulled = Row.fromRow(flatUpdated).withFieldValue("optLong", null).build();
    assertNull(nulled.getInt64("optLong"));

    // Deeply nested (3-level) dotted override.
    Schema outerSchema = Schema.builder().addRowField("mid", schema).build();
    Row outer = Row.withSchema(outerSchema).addValue(base).build();
    Row deepUpdated = Row.fromRow(outer).withFieldValue("mid.nested.innerStr", "deep").build();
    assertEquals("deep", deepUpdated.getRow("mid").getRow("nested").getString("innerStr"));
    assertEquals(
        Integer.valueOf(10), deepUpdated.getRow("mid").getRow("nested").getInt32("innerInt"));

    // Unknown/invalid field paths throw eagerly without mutating builder state.
    Row.FieldValueBuilder builder = Row.fromRow(base);
    assertThrows(
        IllegalArgumentException.class, () -> builder.withFieldValue("nested.no_such_field", 1));
    assertThrows(IllegalArgumentException.class, () -> builder.withFieldValue("name.child", 1));
    assertThrows(IllegalArgumentException.class, () -> builder.withFieldValue("nested.", 1));
    assertThrows(
        IllegalArgumentException.class, () -> builder.withFieldValue("nested..innerInt", 1));
    assertThrows(IllegalArgumentException.class, () -> builder.withFieldValue(".name", 1));
    assertEquals(base, builder.build());

    Row.FieldValueBuilder deepBuilder = Row.fromRow(outer);
    assertThrows(
        IllegalArgumentException.class, () -> deepBuilder.withFieldValue("mid.nested.", 1));
    assertThrows(
        IllegalArgumentException.class,
        () -> deepBuilder.withFieldValue("mid.nested..innerStr", 1));
    assertThrows(
        IllegalArgumentException.class,
        () -> deepBuilder.withFieldValue("mid.nested.innerStr[x]", 1));
    assertEquals(outer, deepBuilder.build());

    // 5-level deep dotted path (exercises int[4] -> int[8] resize in FieldOverrides).
    Schema d5Schema = Schema.builder().addStringField("leaf").build();
    Schema d4Schema = Schema.builder().addRowField("d4", d5Schema).build();
    Schema d3Schema = Schema.builder().addRowField("d3", d4Schema).build();
    Schema d2Schema = Schema.builder().addRowField("d2", d3Schema).build();
    Schema d1Schema = Schema.builder().addRowField("d1", d2Schema).build();
    Row d1Row = Row.withSchema(d1Schema).withFieldValue("d1.d2.d3.d4.leaf", "deep5").build();
    assertEquals(
        "deep5", d1Row.getRow("d1").getRow("d2").getRow("d3").getRow("d4").getString("leaf"));

    // Multi-level fallback targeting non-ROW array field throws without mutating nullable parent.
    Schema withArrOfRow =
        Schema.builder()
            .addNullableRowField(
                "holder",
                Schema.builder().addArrayField("items", FieldType.row(innerSchema)).build())
            .build();
    Row nullHolderRow = Row.nullRow(withArrOfRow);
    Row.FieldValueBuilder arrBuilder = Row.fromRow(nullHolderRow);
    assertThrows(
        IllegalArgumentException.class,
        () -> arrBuilder.withFieldValue("holder.items[].innerStr", "bad"));
    assertNull(arrBuilder.build().getRow("holder"));

    // Nested override targeting a field whose inner description differs (Beam SQL / BigQuery /
    // Avro / Protobuf compatibility): must continue to succeed just like master.
    Schema describedInner =
        Schema.builder()
            .addField(Schema.Field.of("innerStr", FieldType.STRING).withDescription("doc"))
            .addInt32Field("innerInt")
            .build();
    Row withDescribedInner =
        Row.withSchema(schema)
            .addValues("x", null, Row.withSchema(describedInner).addValues("v", 5).build())
            .build();
    assertEquals("v", withDescribedInner.getRow("nested").getString("innerStr"));

    // withFieldValue(Integer, Object) valid, out-of-range, and null index.
    Row byId = Row.fromRow(base).withFieldValue(0, "dave").withFieldValue(1, 77L).build();
    assertEquals("dave", byId.getString("name"));
    assertEquals(Long.valueOf(77L), byId.getInt64("optLong"));
    assertThrows(IllegalArgumentException.class, () -> Row.fromRow(base).withFieldValue(-1, "x"));
    assertThrows(IllegalArgumentException.class, () -> Row.fromRow(base).withFieldValue(99, "x"));
    assertThrows(
        IllegalArgumentException.class,
        () -> Row.fromRow(base).withFieldValue((Integer) null, "x"));

    // Wildcard keys in withFieldValues(Map) and invalid keys in withFieldAccessDescriptors(Map).
    assertThrows(
        IllegalArgumentException.class,
        () -> Row.fromRow(base).withFieldValues(ImmutableMap.of("*", "bad")));
    assertThrows(
        IllegalArgumentException.class,
        () -> Row.fromRow(base).withFieldValues(ImmutableMap.of("nested.*", "bad")));
    Row byDescriptor =
        Row.fromRow(base)
            .withFieldAccessDescriptors(
                ImmutableMap.of(FieldAccessDescriptor.withFieldNames("name"), "eve"))
            .build();
    assertEquals("eve", byDescriptor.getString("name"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            Row.fromRow(base)
                .withFieldAccessDescriptors(
                    ImmutableMap.of(FieldAccessDescriptor.withFieldIds(99), "x")));
  }

  @Test
  public void testBuilderReuseFailedBuildAndAttachValues() {
    Schema schema = Schema.builder().addStringField("a").addInt32Field("b").build();
    Row.Builder builder = Row.withSchema(schema).addValue("x").addValue(1);
    Row first = builder.build();
    Row second = builder.build();
    assertEquals(first, second);
    // Throwing build() leaves the builder invalid on retry.
    Row.Builder bad = Row.withSchema(schema).addValue(null).addValue(1);
    assertThrows(IllegalArgumentException.class, bad::build);
    assertThrows(IllegalArgumentException.class, bad::build);
    // Post-build mutation does not affect already-built Rows.
    assertThrows(IllegalArgumentException.class, () -> builder.addValue("extra").build());
    assertEquals(2, first.getFieldCount());
    // Varargs attachValues on a fresh Builder (lazily initialized values == null).
    Row attached = Row.withSchema(schema).attachValues("x", 1);
    assertEquals(first, attached);
  }

  @Test
  public void testToRowGetBaseValuesNullRowAndEmptyTransforms() {
    Schema empty = Schema.of();
    Row emptyNull = Row.nullRow(empty);
    assertEquals(0, emptyNull.getFieldCount());
    assertTrue(emptyNull.getBaseValues().isEmpty());
    assertEquals(emptyNull, emptyNull.sorted());
    assertEquals(emptyNull, emptyNull.toSnakeCase());
    assertEquals(emptyNull, emptyNull.toCamelCase());

    Schema flat = Schema.builder().addStringField("myStr").addInt32Field("myInt").build();
    assertThrows(IllegalArgumentException.class, () -> Row.nullRow(flat));
    Row collected = Stream.<Object>of("hi", 7).parallel().collect(toRow(flat));
    assertEquals("hi", collected.getString("myStr"));
    assertEquals(Integer.valueOf(7), collected.getInt32("myInt"));
    assertEquals(Arrays.asList("hi", 7), collected.getBaseValues());
    assertThrows(
        IllegalArgumentException.class, () -> Stream.<Object>of("onlyOne").collect(toRow(flat)));
    assertEquals(0, Stream.empty().collect(toRow(flat)).getFieldCount());

    // Nullable nested row stays null through sorted/toSnakeCase/toCamelCase.
    Schema inner = Schema.builder().addStringField("bField").addInt32Field("aField").build();
    Schema outer =
        Schema.builder()
            .addNullableRowField("myRow", inner)
            .addNullableStringField("firstField")
            .build();
    Row withNullNested = Row.withSchema(outer).addValues(null, "v").build();
    assertNull(withNullNested.sorted().getRow("myRow"));
    assertNull(withNullNested.toSnakeCase().getRow("my_row"));
    assertNull(withNullNested.toSnakeCase().toCamelCase().getRow("myRow"));
  }

  @Test
  public void testLogicalTypeBytesEqualsAndHashCode() {
    Schema.LogicalType<ByteBuffer, byte[]> wrappedBytesType =
        new Schema.LogicalType<ByteBuffer, byte[]>() {
          @Override
          public String getIdentifier() {
            return "wrapped_bytes";
          }

          @Override
          public FieldType getArgumentType() {
            return FieldType.STRING;
          }

          @Override
          public String getArgument() {
            return "";
          }

          @Override
          public FieldType getBaseType() {
            return FieldType.BYTES;
          }

          @Override
          public byte[] toBaseType(ByteBuffer input) {
            byte[] bytes = new byte[input.remaining()];
            input.duplicate().get(bytes);
            return bytes;
          }

          @Override
          public ByteBuffer toInputType(byte[] base) {
            return ByteBuffer.wrap(base);
          }
        };

    Schema schema = Schema.builder().addLogicalTypeField("f_bytes", wrappedBytesType).build();
    Row row1 = Row.withSchema(schema).addValue(ByteBuffer.wrap(new byte[] {1, 2, 3, 4})).build();
    Row row2 = Row.withSchema(schema).addValue(ByteBuffer.wrap(new byte[] {1, 2, 3, 4})).build();

    assertEquals(row1, row2);
    assertEquals(row1.hashCode(), row2.hashCode());
  }

  @Test
  public void testSlicedDirectAndReadOnlyByteBufferEquality() {
    byte[] expected = new byte[] {2, 3, 4};
    ByteBuffer offsetZeroSlice = ByteBuffer.wrap(new byte[] {2, 3, 4, 99, 100}, 0, 3).slice();
    ByteBuffer offsetZeroUnsliced = ByteBuffer.wrap(new byte[] {2, 3, 4, 99, 100}, 0, 3);
    ByteBuffer offsetOneSlice = ByteBuffer.wrap(new byte[] {99, 2, 3, 4, 99}, 1, 3).slice();
    ByteBuffer offsetOneUnsliced = ByteBuffer.wrap(new byte[] {99, 2, 3, 4, 99}, 1, 3);
    ByteBuffer pooled = ByteBuffer.allocate(16);
    pooled.put(expected);
    pooled.flip();
    ByteBuffer pooledSlice = pooled.slice();
    ByteBuffer readOnly = ByteBuffer.wrap(expected).asReadOnlyBuffer();
    ByteBuffer direct = ByteBuffer.allocateDirect(expected.length);
    direct.put(expected);
    direct.flip();
    ByteBuffer emptySlice = ByteBuffer.wrap(new byte[] {99, 99}, 0, 0).slice();

    Schema schema = Schema.of(Schema.Field.of("bytes", Schema.FieldType.BYTES));

    Row rowFromBytes = Row.withSchema(schema).addValue(expected).build();
    Row rowFromOffsetZeroSlice = Row.withSchema(schema).addValue(offsetZeroSlice).build();
    Row rowFromOffsetZeroUnsliced = Row.withSchema(schema).addValue(offsetZeroUnsliced).build();
    Row rowFromOffsetOneSlice = Row.withSchema(schema).addValue(offsetOneSlice).build();
    Row rowFromOffsetOneUnsliced = Row.withSchema(schema).addValue(offsetOneUnsliced).build();
    Row rowFromPooledSlice = Row.withSchema(schema).addValue(pooledSlice).build();
    Row rowFromReadOnly = Row.withSchema(schema).withFieldValue("bytes", readOnly).build();
    Row rowFromDirect = Row.withSchema(schema).withFieldValue("bytes", direct).build();
    Row rowFromEmptySlice = Row.withSchema(schema).addValue(emptySlice).build();

    assertEquals(rowFromBytes, rowFromOffsetZeroSlice);
    assertEquals(rowFromBytes, rowFromOffsetZeroUnsliced);
    assertEquals(rowFromBytes, rowFromOffsetOneSlice);
    assertEquals(rowFromBytes, rowFromOffsetOneUnsliced);
    assertEquals(rowFromBytes, rowFromPooledSlice);
    assertEquals(rowFromBytes, rowFromReadOnly);
    assertEquals(rowFromBytes, rowFromDirect);
    assertArrayEquals(expected, rowFromOffsetZeroSlice.getBytes(0));
    assertArrayEquals(expected, rowFromOffsetZeroUnsliced.getBytes(0));
    assertArrayEquals(expected, rowFromOffsetOneSlice.getBytes(0));
    assertArrayEquals(expected, rowFromOffsetOneUnsliced.getBytes(0));
    assertArrayEquals(expected, rowFromPooledSlice.getBytes(0));
    assertArrayEquals(expected, rowFromReadOnly.getBytes(0));
    assertArrayEquals(expected, rowFromDirect.getBytes(0));
    assertArrayEquals(new byte[0], rowFromEmptySlice.getBytes(0));
    // Source ByteBuffer positions must not be mutated during Row capture.
    assertEquals(3, offsetZeroSlice.remaining());
    assertEquals(3, offsetZeroUnsliced.remaining());
    assertEquals(3, offsetOneSlice.remaining());
    assertEquals(3, offsetOneUnsliced.remaining());
    assertEquals(3, pooledSlice.remaining());
    assertEquals(3, readOnly.remaining());
    assertEquals(3, direct.remaining());
    assertEquals(0, emptySlice.remaining());
  }

  @Test
  public void testIterableCapturedInSinglePass() {
    Schema schema = Schema.builder().addIterableField("it", FieldType.STRING).build();
    int[] iterations = new int[1];
    Iterable<String> oneShot =
        () -> {
          iterations[0]++;
          if (iterations[0] > 1) {
            throw new IllegalStateException("Iterable traversed more than once");
          }
          return ImmutableList.of("a", "b", "c").iterator();
        };
    Row row = Row.withSchema(schema).addIterable(oneShot).build();
    assertEquals(1, iterations[0]);
    assertEquals(ImmutableList.of("a", "b", "c"), Lists.newArrayList(row.getIterable("it")));
  }

  @Test
  public void testSchemaVerificationVerifyFieldValue() {
    assertEquals("ok", SchemaVerification.verifyFieldValue("ok", FieldType.STRING, "f"));
    assertNull(SchemaVerification.verifyFieldValue(null, FieldType.STRING.withNullable(true), "f"));
    assertThrows(
        IllegalArgumentException.class,
        () -> SchemaVerification.verifyFieldValue(null, FieldType.STRING, "f"));
  }
}
