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
package org.apache.beam.sdk.schemas.utils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/** Tests for {@link SelectHelpers}. */
@RunWith(Parameterized.class)
public class SelectHelpersTest {
  @Parameterized.Parameter public boolean useOptimizedSelect;

  @Parameters
  public static Collection<Object[]> data() {
    return Arrays.asList(new Object[][] {{false}, {true}});
  }

  static final Schema FLAT_SCHEMA =
      Schema.builder()
          .addStringField("field1")
          .addInt32Field("field2")
          .addDoubleField("field3")
          .addStringField("field_extra")
          .build();
  static final Row FLAT_ROW =
      Row.withSchema(FLAT_SCHEMA).addValues("first", 42, 3.14, "extra").build();

  static final Schema NESTED_SCHEMA =
      Schema.builder().addRowField("nested", FLAT_SCHEMA).addStringField("foo").build();
  static final Row NESTED_ROW = Row.withSchema(NESTED_SCHEMA).addValues(FLAT_ROW, "").build();

  static final Schema DOUBLE_NESTED_SCHEMA =
      Schema.builder().addRowField("nested2", NESTED_SCHEMA).build();
  static final Row DOUBLE_NESTED_ROW =
      Row.withSchema(DOUBLE_NESTED_SCHEMA).addValue(NESTED_ROW).build();

  static final Schema ARRAY_SCHEMA =
      Schema.builder()
          .addArrayField("primitiveArray", FieldType.INT32)
          .addArrayField("rowArray", FieldType.row(FLAT_SCHEMA))
          .addArrayField("arrayOfRowArray", FieldType.array(FieldType.row(FLAT_SCHEMA)))
          .addArrayField("nestedRowArray", FieldType.row(NESTED_SCHEMA))
          .build();
  static final Row ARRAY_ROW =
      Row.withSchema(ARRAY_SCHEMA)
          .addArray(1, 2)
          .addArray(FLAT_ROW, FLAT_ROW)
          .addArray(ImmutableList.of(FLAT_ROW), ImmutableList.of(FLAT_ROW))
          .addArray(NESTED_ROW, NESTED_ROW)
          .build();

  static final Schema ITERABLE_SCHEMA =
      Schema.builder()
          .addIterableField("primitiveIter", FieldType.INT32)
          .addIterableField("rowIter", FieldType.row(FLAT_SCHEMA))
          .addIterableField("iterOfRowIter", FieldType.iterable(FieldType.row(FLAT_SCHEMA)))
          .addIterableField("nestedRowIter", FieldType.row(NESTED_SCHEMA))
          .build();
  static final Row ITERABLE_ROW =
      Row.withSchema(ARRAY_SCHEMA)
          .addIterable(ImmutableList.of(1, 2))
          .addIterable(ImmutableList.of(FLAT_ROW, FLAT_ROW))
          .addIterable(ImmutableList.of(ImmutableList.of(FLAT_ROW), ImmutableList.of(FLAT_ROW)))
          .addIterable(ImmutableList.of(NESTED_ROW, NESTED_ROW))
          .build();
  static final Schema MAP_SCHEMA =
      Schema.builder().addMapField("map", FieldType.INT32, FieldType.row(FLAT_SCHEMA)).build();
  static final Row MAP_ROW =
      Row.withSchema(MAP_SCHEMA).addValue(ImmutableMap.of(1, FLAT_ROW)).build();

  static final Schema MAP_ARRAY_SCHEMA =
      Schema.builder()
          .addMapField("map", FieldType.INT32, FieldType.array(FieldType.row(FLAT_SCHEMA)))
          .build();
  static final Row MAP_ARRAY_ROW =
      Row.withSchema(MAP_ARRAY_SCHEMA)
          .addValue(ImmutableMap.of(1, ImmutableList.of(FLAT_ROW)))
          .build();

  static final Schema MAP_ITERABLE_SCHEMA =
      Schema.builder()
          .addMapField("map", FieldType.INT32, FieldType.iterable(FieldType.row(FLAT_SCHEMA)))
          .build();
  static final Row MAP_ITERABLE_ROW =
      Row.withSchema(MAP_ITERABLE_SCHEMA)
          .addValue(ImmutableMap.of(1, ImmutableList.of(FLAT_ROW)))
          .build();

  Row selectRow(Schema inputScema, FieldAccessDescriptor fieldAccessDescriptor, Row row) {
    RowSelector rowSelector =
        useOptimizedSelect
            ? SelectHelpers.getRowSelectorOptimized(inputScema, fieldAccessDescriptor)
            : SelectHelpers.getRowSelector(inputScema, fieldAccessDescriptor);
    return rowSelector.select(row);
  }

  @Test
  public void testSelectAll() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("*").resolve(FLAT_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(FLAT_SCHEMA, fieldAccessDescriptor);
    assertEquals(FLAT_SCHEMA, outputSchema);

    Row row = selectRow(FLAT_SCHEMA, fieldAccessDescriptor, FLAT_ROW);
    assertEquals(FLAT_ROW, row);
  }

  @Test
  public void testsSimpleSelectSingle() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("field1").resolve(FLAT_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(FLAT_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema = Schema.builder().addStringField("field1").build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(FLAT_SCHEMA, fieldAccessDescriptor, FLAT_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValue("first").build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testsSimpleSelectSingleWithUnderscore() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("field_extra").resolve(FLAT_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(FLAT_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema = Schema.builder().addStringField("field_extra").build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(FLAT_SCHEMA, fieldAccessDescriptor, FLAT_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValue("extra").build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testsSimpleSelectMultiple() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("field1", "field3").resolve(FLAT_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(FLAT_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addStringField("field1").addDoubleField("field3").build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(FLAT_SCHEMA, fieldAccessDescriptor, FLAT_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValues("first", 3.14).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectedNested() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("nested").resolve(NESTED_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(NESTED_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema = Schema.builder().addRowField("nested", FLAT_SCHEMA).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(NESTED_SCHEMA, fieldAccessDescriptor, NESTED_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValue(FLAT_ROW).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectedNestedSingle() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("nested.field1").resolve(NESTED_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(NESTED_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema = Schema.builder().addStringField("field1").build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(NESTED_SCHEMA, fieldAccessDescriptor, NESTED_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValue("first").build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectedNestedWildcard() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(NESTED_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(NESTED_SCHEMA, fieldAccessDescriptor);
    assertEquals(FLAT_SCHEMA, outputSchema);

    Row row = selectRow(NESTED_SCHEMA, fieldAccessDescriptor, NESTED_ROW);
    assertEquals(FLAT_ROW, row);
  }

  @Test
  public void testSelectDoubleNested() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("nested2.nested.field1").resolve(DOUBLE_NESTED_SCHEMA);
    Schema outputSchema =
        SelectHelpers.getOutputSchema(DOUBLE_NESTED_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema = Schema.builder().addStringField("field1").build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(DOUBLE_NESTED_SCHEMA, fieldAccessDescriptor, DOUBLE_NESTED_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValue("first").build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectArrayOfPrimitive() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("primitiveArray").resolve(ARRAY_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ARRAY_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addArrayField("primitiveArray", FieldType.INT32).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ARRAY_SCHEMA, fieldAccessDescriptor, ARRAY_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addArray(1, 2).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectIterableOfPrimitive() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("primitiveIter").resolve(ITERABLE_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ITERABLE_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addIterableField("primitiveIter", FieldType.INT32).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ITERABLE_SCHEMA, fieldAccessDescriptor, ITERABLE_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addIterable(ImmutableList.of(1, 2)).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectArrayOfRow() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("rowArray").resolve(ARRAY_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ARRAY_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addArrayField("rowArray", FieldType.row(FLAT_SCHEMA)).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ARRAY_SCHEMA, fieldAccessDescriptor, ARRAY_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addArray(FLAT_ROW, FLAT_ROW).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectIterableOfRow() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("rowIter").resolve(ITERABLE_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ITERABLE_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addIterableField("rowIter", FieldType.row(FLAT_SCHEMA)).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ITERABLE_SCHEMA, fieldAccessDescriptor, ITERABLE_ROW);
    Row expectedRow =
        Row.withSchema(expectedSchema).addIterable(ImmutableList.of(FLAT_ROW, FLAT_ROW)).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectArrayOfRowPartial() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("rowArray[].field1").resolve(ARRAY_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ARRAY_SCHEMA, fieldAccessDescriptor);

    Schema expectedSchema = Schema.builder().addArrayField("field1", FieldType.STRING).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ARRAY_SCHEMA, fieldAccessDescriptor, ARRAY_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addArray("first", "first").build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectIterableOfRowPartial() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("rowIter[].field1").resolve(ITERABLE_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ITERABLE_SCHEMA, fieldAccessDescriptor);

    Schema expectedSchema = Schema.builder().addIterableField("field1", FieldType.STRING).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ITERABLE_SCHEMA, fieldAccessDescriptor, ITERABLE_ROW);
    Row expectedRow =
        Row.withSchema(expectedSchema).addIterable(ImmutableList.of("first", "first")).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectArrayOfRowArray() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("arrayOfRowArray[][].field1").resolve(ARRAY_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ARRAY_SCHEMA, fieldAccessDescriptor);

    Schema expectedSchema =
        Schema.builder().addArrayField("field1", FieldType.array(FieldType.STRING)).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ARRAY_SCHEMA, fieldAccessDescriptor, ARRAY_ROW);

    Row expectedRow =
        Row.withSchema(expectedSchema)
            .addArray(ImmutableList.of("first"), ImmutableList.of("first"))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectIterableOfRowIterable() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("iterOfRowIter[][].field1").resolve(ITERABLE_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ITERABLE_SCHEMA, fieldAccessDescriptor);

    Schema expectedSchema =
        Schema.builder().addIterableField("field1", FieldType.iterable(FieldType.STRING)).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ITERABLE_SCHEMA, fieldAccessDescriptor, ITERABLE_ROW);

    Row expectedRow =
        Row.withSchema(expectedSchema)
            .addIterable(ImmutableList.of(ImmutableList.of("first"), ImmutableList.of("first")))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectArrayOfNestedRow() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("nestedRowArray[].nested.field1")
            .resolve(ARRAY_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ARRAY_SCHEMA, fieldAccessDescriptor);

    Schema.builder().addStringField("field1").build();
    Schema expectedSchema = Schema.builder().addArrayField("field1", FieldType.STRING).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ARRAY_SCHEMA, fieldAccessDescriptor, ARRAY_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addArray("first", "first").build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectIterableOfNestedRow() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("nestedRowIter[].nested.field1")
            .resolve(ITERABLE_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(ITERABLE_SCHEMA, fieldAccessDescriptor);

    Schema.builder().addStringField("field1").build();
    Schema expectedSchema = Schema.builder().addIterableField("field1", FieldType.STRING).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(ITERABLE_SCHEMA, fieldAccessDescriptor, ITERABLE_ROW);
    Row expectedRow =
        Row.withSchema(expectedSchema).addIterable(ImmutableList.of("first", "first")).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectMapOfRowSelectSingle() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("map{}.field1").resolve(MAP_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(MAP_SCHEMA, fieldAccessDescriptor);

    Schema.builder().addStringField("field1").build();
    Schema expectedSchema =
        Schema.builder().addMapField("field1", FieldType.INT32, FieldType.STRING).build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(MAP_SCHEMA, fieldAccessDescriptor, MAP_ROW);
    Row expectedRow = Row.withSchema(expectedSchema).addValue(ImmutableMap.of(1, "first")).build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectMapOfRowSelectAll() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("map{}.*").resolve(MAP_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(MAP_SCHEMA, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder()
            .addMapField("field1", FieldType.INT32, FieldType.STRING)
            .addMapField("field2", FieldType.INT32, FieldType.INT32)
            .addMapField("field3", FieldType.INT32, FieldType.DOUBLE)
            .addMapField("field_extra", FieldType.INT32, FieldType.STRING)
            .build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(MAP_SCHEMA, fieldAccessDescriptor, MAP_ROW);
    Row expectedRow =
        Row.withSchema(expectedSchema)
            .addValue(ImmutableMap.of(1, FLAT_ROW.getValue(0)))
            .addValue(ImmutableMap.of(1, FLAT_ROW.getValue(1)))
            .addValue(ImmutableMap.of(1, FLAT_ROW.getValue(2)))
            .addValue(ImmutableMap.of(1, FLAT_ROW.getValue(3)))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectMapOfArray() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("map.field1").resolve(MAP_ARRAY_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(MAP_ARRAY_SCHEMA, fieldAccessDescriptor);

    Schema expectedSchema =
        Schema.builder()
            .addMapField("field1", FieldType.INT32, FieldType.array(FieldType.STRING))
            .build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(MAP_ARRAY_SCHEMA, fieldAccessDescriptor, MAP_ARRAY_ROW);

    Row expectedRow =
        Row.withSchema(expectedSchema)
            .addValue(ImmutableMap.of(1, ImmutableList.of("first")))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectMapOfIterable() {
    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("map.field1").resolve(MAP_ITERABLE_SCHEMA);
    Schema outputSchema = SelectHelpers.getOutputSchema(MAP_ITERABLE_SCHEMA, fieldAccessDescriptor);

    Schema expectedSchema =
        Schema.builder()
            .addMapField("field1", FieldType.INT32, FieldType.iterable(FieldType.STRING))
            .build();
    assertEquals(expectedSchema, outputSchema);

    Row row = selectRow(MAP_ITERABLE_SCHEMA, fieldAccessDescriptor, MAP_ITERABLE_ROW);

    Row expectedRow =
        Row.withSchema(expectedSchema)
            .addValue(ImmutableMap.of(1, ImmutableList.of("first")))
            .build();
    assertEquals(expectedRow, row);
  }

  @Test
  public void testSelectFieldOfRecord() {
    Schema f1 = Schema.builder().addInt64Field("f0").build();
    Schema f2 = Schema.builder().addRowField("f1", f1).build();
    Schema f3 = Schema.builder().addRowField("f2", f2).build();

    Row r1 = Row.withSchema(f1).addValue(42L).build(); // {"f0": 42}
    Row r2 = Row.withSchema(f2).addValue(r1).build(); // {"f1": {"f0": 42}}
    Row r3 = Row.withSchema(f3).addValue(r2).build(); // {"f2": {"f1": {"f0": 42}}}

    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("f2.f1").resolve(f3);

    Schema outputSchema = SelectHelpers.getOutputSchema(f3, fieldAccessDescriptor);

    Row out = selectRow(f3, fieldAccessDescriptor, r3);

    assertEquals(f2, outputSchema);
    assertEquals(r2, out);
  }

  @Test
  public void testSelectFieldOfRecordOrRecord() {
    Schema f1 = Schema.builder().addInt64Field("f0").build();
    Schema f2 = Schema.builder().addRowField("f1", f1).build();
    Schema f3 = Schema.builder().addRowField("f2", f2).build();
    Schema f4 = Schema.builder().addRowField("f3", f3).build();

    Row r1 = Row.withSchema(f1).addValue(42L).build(); // {"f0": 42}
    Row r2 = Row.withSchema(f2).addValue(r1).build(); // {"f1": {"f0": 42}}
    Row r3 = Row.withSchema(f3).addValue(r2).build(); // {"f2": {"f1": {"f0": 42}}}
    Row r4 = Row.withSchema(f4).addValue(r3).build(); // {"f3": {"f2": {"f1": {"f0": 42}}}}

    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("f3.f2").resolve(f4);

    Schema outputSchema = SelectHelpers.getOutputSchema(f4, fieldAccessDescriptor);

    Row out = selectRow(f4, fieldAccessDescriptor, r4);

    assertEquals(f3, outputSchema);
    assertEquals(r3, out);
  }

  @Test
  public void testArrayRowArray() {
    Schema f1 = Schema.builder().addStringField("f0").build();
    Schema f2 = Schema.builder().addArrayField("f1", FieldType.row(f1)).build();
    Schema f3 = Schema.builder().addRowField("f2", f2).build();
    Schema f4 = Schema.builder().addArrayField("f3", FieldType.row(f3)).build();

    Row r1 = Row.withSchema(f1).addValue("first").build();
    Row r2 = Row.withSchema(f2).addArray(r1, r1).build();
    Row r3 = Row.withSchema(f3).addValue(r2).build();
    Row r4 = Row.withSchema(f4).addArray(r3, r3).build();

    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("f3.f2.f1.f0").resolve(f4);
    Schema outputSchema = SelectHelpers.getOutputSchema(f4, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addArrayField("f0", FieldType.array(FieldType.STRING)).build();
    assertEquals(expectedSchema, outputSchema);
    Row out = selectRow(f4, fieldAccessDescriptor, r4);
    Row expected =
        Row.withSchema(outputSchema)
            .addArray(Lists.newArrayList("first", "first"), Lists.newArrayList("first", "first"))
            .build();
    assertEquals(expected, out);
  }

  @Test
  public void testIterableRowIterable() {
    Schema f1 = Schema.builder().addStringField("f0").build();
    Schema f2 = Schema.builder().addIterableField("f1", FieldType.row(f1)).build();
    Schema f3 = Schema.builder().addRowField("f2", f2).build();
    Schema f4 = Schema.builder().addIterableField("f3", FieldType.row(f3)).build();

    Row r1 = Row.withSchema(f1).addValue("first").build();
    Row r2 = Row.withSchema(f2).addIterable(ImmutableList.of(r1, r1)).build();
    Row r3 = Row.withSchema(f3).addValue(r2).build();
    Row r4 = Row.withSchema(f4).addIterable(ImmutableList.of(r3, r3)).build();

    FieldAccessDescriptor fieldAccessDescriptor =
        FieldAccessDescriptor.withFieldNames("f3.f2.f1.f0").resolve(f4);
    Schema outputSchema = SelectHelpers.getOutputSchema(f4, fieldAccessDescriptor);
    Schema expectedSchema =
        Schema.builder().addIterableField("f0", FieldType.iterable(FieldType.STRING)).build();
    assertEquals(expectedSchema, outputSchema);
    Row out = selectRow(f4, fieldAccessDescriptor, r4);
    Row expected =
        Row.withSchema(outputSchema)
            .addIterable(
                ImmutableList.of(
                    ImmutableList.of("first", "first"), ImmutableList.of("first", "first")))
            .build();
    assertEquals(expected, out);
  }

  static final Schema NESTED_NULLABLE_SCHEMA =
      Schema.builder()
          .addNullableField("nested", FieldType.row(FLAT_SCHEMA))
          .addNullableField("nestedArray", FieldType.array(FieldType.row(FLAT_SCHEMA)))
          .addNullableField(
              "nestedMap", FieldType.map(FieldType.STRING, FieldType.row(FLAT_SCHEMA)))
          .build();
  static final Row NESTED_NULLABLE_ROW = Row.nullRow(NESTED_NULLABLE_SCHEMA);

  @Test
  public void testNullableSchema() {
    FieldAccessDescriptor fieldAccessDescriptor1 =
        FieldAccessDescriptor.withFieldNames("nested.field1").resolve(NESTED_NULLABLE_SCHEMA);
    Schema schema1 = SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor1);
    Schema expectedSchema1 = Schema.builder().addNullableField("field1", FieldType.STRING).build();
    assertEquals(expectedSchema1, schema1);

    FieldAccessDescriptor fieldAccessDescriptor2 =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(NESTED_NULLABLE_SCHEMA);
    Schema schema2 = SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor2);
    Schema expectedSchema2 =
        Schema.builder()
            .addNullableField("field1", FieldType.STRING)
            .addNullableField("field2", FieldType.INT32)
            .addNullableField("field3", FieldType.DOUBLE)
            .addNullableField("field_extra", FieldType.STRING)
            .build();
    assertEquals(expectedSchema2, schema2);
  }

  @Test
  public void testNullableSchemaArray() {
    FieldAccessDescriptor fieldAccessDescriptor1 =
        FieldAccessDescriptor.withFieldNames("nestedArray.field1").resolve(NESTED_NULLABLE_SCHEMA);
    Schema schema1 = SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor1);
    Schema expectedSchema1 =
        Schema.builder().addNullableField("field1", FieldType.array(FieldType.STRING)).build();
    assertEquals(expectedSchema1, schema1);

    FieldAccessDescriptor fieldAccessDescriptor2 =
        FieldAccessDescriptor.withFieldNames("nestedArray.*").resolve(NESTED_NULLABLE_SCHEMA);
    Schema schema2 = SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor2);
    Schema expectedSchema2 =
        Schema.builder()
            .addNullableField("field1", FieldType.array(FieldType.STRING))
            .addNullableField("field2", FieldType.array(FieldType.INT32))
            .addNullableField("field3", FieldType.array(FieldType.DOUBLE))
            .addNullableField("field_extra", FieldType.array(FieldType.STRING))
            .build();
    assertEquals(expectedSchema2, schema2);
  }

  @Test
  public void testNullableSchemaMap() {
    FieldAccessDescriptor fieldAccessDescriptor1 =
        FieldAccessDescriptor.withFieldNames("nestedMap.field1").resolve(NESTED_NULLABLE_SCHEMA);
    Schema schema1 = SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor1);
    Schema expectedSchema1 =
        Schema.builder()
            .addNullableField("field1", FieldType.map(FieldType.STRING, FieldType.STRING))
            .build();
    assertEquals(expectedSchema1, schema1);

    FieldAccessDescriptor fieldAccessDescriptor2 =
        FieldAccessDescriptor.withFieldNames("nestedMap.*").resolve(NESTED_NULLABLE_SCHEMA);
    Schema schema2 = SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor2);
    Schema expectedSchema2 =
        Schema.builder()
            .addNullableField("field1", FieldType.map(FieldType.STRING, FieldType.STRING))
            .addNullableField("field2", FieldType.map(FieldType.STRING, FieldType.INT32))
            .addNullableField("field3", FieldType.map(FieldType.STRING, FieldType.DOUBLE))
            .addNullableField("field_extra", FieldType.map(FieldType.STRING, FieldType.STRING))
            .build();
    assertEquals(expectedSchema2, schema2);
  }

  @Test
  public void testSelectNullableNestedRow() {
    FieldAccessDescriptor fieldAccessDescriptor1 =
        FieldAccessDescriptor.withFieldNames("nested.field1").resolve(NESTED_NULLABLE_SCHEMA);
    Row out1 =
        selectRow(
            NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor1, Row.nullRow(NESTED_NULLABLE_SCHEMA));
    assertNull(out1.getValue(0));

    FieldAccessDescriptor fieldAccessDescriptor2 =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(NESTED_NULLABLE_SCHEMA);
    Row out2 =
        selectRow(
            NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor2, Row.nullRow(NESTED_NULLABLE_SCHEMA));
    assertEquals(Collections.nCopies(4, null), out2.getValues());
  }

  @Test
  public void testSelectNullableNestedRowArray() {
    FieldAccessDescriptor fieldAccessDescriptor1 =
        FieldAccessDescriptor.withFieldNames("nestedArray.field1").resolve(NESTED_NULLABLE_SCHEMA);
    Row out1 =
        selectRow(
            NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor1, Row.nullRow(NESTED_NULLABLE_SCHEMA));
    assertNull(out1.getValue(0));

    FieldAccessDescriptor fieldAccessDescriptor2 =
        FieldAccessDescriptor.withFieldNames("nestedArray.*").resolve(NESTED_NULLABLE_SCHEMA);
    Row out2 =
        selectRow(
            NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor2, Row.nullRow(NESTED_NULLABLE_SCHEMA));
    assertEquals(Collections.nCopies(4, null), out2.getValues());
  }

  @Test
  public void testSelectNullableNestedRowMap() {
    FieldAccessDescriptor fieldAccessDescriptor1 =
        FieldAccessDescriptor.withFieldNames("nestedMap.field1").resolve(NESTED_NULLABLE_SCHEMA);
    Row out1 =
        selectRow(
            NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor1, Row.nullRow(NESTED_NULLABLE_SCHEMA));
    assertNull(out1.getValue(0));

    FieldAccessDescriptor fieldAccessDescriptor2 =
        FieldAccessDescriptor.withFieldNames("nestedMap.*").resolve(NESTED_NULLABLE_SCHEMA);
    Row out2 =
        selectRow(
            NESTED_NULLABLE_SCHEMA, fieldAccessDescriptor2, Row.nullRow(NESTED_NULLABLE_SCHEMA));
    assertEquals(Collections.nCopies(4, null), out2.getValues());
  }

  @Test
  public void testNestedFieldOrderDoesNotCollideInCache() {
    Schema s1 = Schema.builder().addStringField("a").build();
    Schema s2 = Schema.builder().addInt32Field("b").build();
    Schema outer = Schema.builder().addRowField("n1", s1).addRowField("n2", s2).build();
    Row row =
        Row.withSchema(outer)
            .addValues(
                Row.withSchema(s1).addValue("hello").build(),
                Row.withSchema(s2).addValue(7).build())
            .build();

    FieldAccessDescriptor descAB =
        FieldAccessDescriptor.withFieldNames("n1.a", "n2.b").resolve(outer);
    FieldAccessDescriptor descBA =
        FieldAccessDescriptor.withFieldNames("n2.b", "n1.a").resolve(outer);

    Row outAB = selectRow(outer, descAB, row);
    Row outBA = selectRow(outer, descBA, row);

    assertEquals(Arrays.asList("a", "b"), outAB.getSchema().getFieldNames());
    assertEquals(Arrays.asList("b", "a"), outBA.getSchema().getFieldNames());
    assertEquals("hello", outAB.getValue(0));
    assertEquals(Integer.valueOf(7), outAB.getValue(1));
    assertEquals(Integer.valueOf(7), outBA.getValue(0));
    assertEquals("hello", outBA.getValue(1));
  }

  @Test
  public void testSelectAllRespectsOutputSchemaUuid() {
    Schema inputSchema = Schema.builder().addStringField("a").addInt32Field("b").build();
    Schema outputSchema = Schema.builder().addStringField("a").addInt32Field("b").build();
    UUID inUuid = UUID.randomUUID();
    UUID outUuid = UUID.randomUUID();
    inputSchema.setUUID(inUuid);
    outputSchema.setUUID(outUuid);

    Row input = Row.withSchema(inputSchema).addValues("v", 1).build();
    FieldAccessDescriptor all = FieldAccessDescriptor.withAllFields().resolve(inputSchema);
    RowSelector selector =
        useOptimizedSelect
            ? SelectHelpers.getRowSelectorOptimized(inputSchema, all, outputSchema)
            : SelectHelpers.getRowSelector(inputSchema, all, outputSchema);
    Row out = selector.select(input);
    assertEquals(outUuid, out.getSchema().getUUID());
    assertEquals("v", out.getString("a"));
    assertEquals(Integer.valueOf(1), out.getInt32("b"));
  }

  @Test
  public void testWideFlatSelectFallback() {
    int count = 300;
    Schema.Builder builder = Schema.builder();
    Object[] values = new Object[count];
    String[] selectedNames = new String[count];
    for (int i = 0; i < count; i++) {
      String name = "f" + i;
      builder.addInt32Field(name);
      values[i] = i;
      selectedNames[i] = "f" + (count - 1 - i);
    }
    Schema wideSchema = builder.build();
    Row wideRow = Row.withSchema(wideSchema).addValues(values).build();
    FieldAccessDescriptor reversed =
        FieldAccessDescriptor.withFieldNames(selectedNames).resolve(wideSchema);
    Row out = selectRow(wideSchema, reversed, wideRow);
    assertEquals(count, out.getFieldCount());
    for (int i = 0; i < count; i++) {
      assertEquals(Integer.valueOf(count - 1 - i), out.getValue(i));
    }
  }

  @Test
  public void testSelectListWithNullElementClearsScratch() {
    Schema elemSchema = Schema.builder().addStringField("s").addInt32Field("i").build();
    Schema outerSchema =
        Schema.builder()
            .addArrayField("items", FieldType.row(elemSchema).withNullable(true))
            .build();
    Row r1 = Row.withSchema(elemSchema).addValues("first", 1).build();
    Row r2 = Row.withSchema(elemSchema).addValues("second", 2).build();
    Row outer = Row.withSchema(outerSchema).addArray(Arrays.asList(r1, null, r2)).build();

    FieldAccessDescriptor desc =
        FieldAccessDescriptor.withFieldNames("items.s", "items.i").resolve(outerSchema);
    Row out = selectRow(outerSchema, desc, outer);
    assertEquals(Arrays.asList("first", null, "second"), out.getValue(0));
    assertEquals(Arrays.asList(1, null, 2), out.getValue(1));
  }

  @Test
  public void testSelectNullInputOnNonNullableSchemas() {
    // Wildcard (*) on non-nullable schema (both matching and different outputSchema UUID).
    FieldAccessDescriptor all = FieldAccessDescriptor.withAllFields().resolve(FLAT_SCHEMA);
    Row nullAll = selectRow(FLAT_SCHEMA, all, null);
    assertEquals(Collections.nCopies(4, null), nullAll.getValues());

    Schema otherFlat = Schema.builder().addFields(FLAT_SCHEMA.getFields()).build();
    RowSelector rewrapSelector =
        useOptimizedSelect
            ? SelectHelpers.getRowSelectorOptimized(FLAT_SCHEMA, all, otherFlat)
            : SelectHelpers.getRowSelector(FLAT_SCHEMA, all, otherFlat);
    Row nullRewrap = rewrapSelector.select(null);
    assertEquals(otherFlat.getUUID(), nullRewrap.getSchema().getUUID());
    assertEquals(Collections.nCopies(4, null), nullRewrap.getValues());

    // Single nested wildcard (nested.*) on non-nullable schema.
    FieldAccessDescriptor nestedAll =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(NESTED_SCHEMA);
    Row nullNestedAll = selectRow(NESTED_SCHEMA, nestedAll, null);
    assertEquals(Collections.nCopies(4, null), nullNestedAll.getValues());

    // Single field, contiguous slice, non-contiguous flat, single nested path, multi-field nested.
    assertEquals(
        Collections.singletonList(null),
        selectRow(
                FLAT_SCHEMA,
                FieldAccessDescriptor.withFieldNames("field2").resolve(FLAT_SCHEMA),
                null)
            .getValues());
    assertEquals(
        Arrays.asList(null, null),
        selectRow(
                FLAT_SCHEMA,
                FieldAccessDescriptor.withFieldNames("field2", "field3").resolve(FLAT_SCHEMA),
                null)
            .getValues());
    assertEquals(
        Arrays.asList(null, null),
        selectRow(
                FLAT_SCHEMA,
                FieldAccessDescriptor.withFieldNames("field3", "field1").resolve(FLAT_SCHEMA),
                null)
            .getValues());
    assertEquals(
        Collections.singletonList(null),
        selectRow(
                DOUBLE_NESTED_SCHEMA,
                FieldAccessDescriptor.withFieldNames("nested2.nested.field1")
                    .resolve(DOUBLE_NESTED_SCHEMA),
                null)
            .getValues());
    assertEquals(
        Arrays.asList(null, null),
        selectRow(
                NESTED_SCHEMA,
                FieldAccessDescriptor.withFieldNames("nested.field1", "foo").resolve(NESTED_SCHEMA),
                null)
            .getValues());
  }

  @Test
  public void testSelectEmptyDescriptor() {
    FieldAccessDescriptor empty = FieldAccessDescriptor.create().resolve(FLAT_SCHEMA);
    Row outNonNull = selectRow(FLAT_SCHEMA, empty, FLAT_ROW);
    assertEquals(0, outNonNull.getFieldCount());
    Row outNull = selectRow(FLAT_SCHEMA, empty, null);
    assertEquals(0, outNull.getFieldCount());
  }

  @Test
  public void testSelectWildcardsWithRuntimeDifferentUuidAndNullabilityWidening() {
    // 1. Runtime Row with structurally equal Schema carrying a different UUID than outputSchema.
    Schema flatClone = Schema.builder().addFields(FLAT_SCHEMA.getFields()).build();
    Row flatCloneRow = Row.withSchema(flatClone).addValues("a", 1, 2.0, "b").build();
    FieldAccessDescriptor all = FieldAccessDescriptor.withAllFields().resolve(FLAT_SCHEMA);
    Row outAll = selectRow(FLAT_SCHEMA, all, flatCloneRow);
    assertEquals(FLAT_SCHEMA.getUUID(), outAll.getSchema().getUUID());
    assertEquals("a", outAll.getString("field1"));

    // 2. Single nested wildcard where outputSchema == nestedSchema (allowDirectReturn = true),
    // but runtime nested Row carries a different UUID than nestedSchema.
    Row outerWithCloneNested = Row.withSchema(NESTED_SCHEMA).addValues(flatCloneRow, "tag").build();
    FieldAccessDescriptor nestedAll =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(NESTED_SCHEMA);
    RowSelector nestedDirectSelector =
        useOptimizedSelect
            ? SelectHelpers.getRowSelectorOptimized(NESTED_SCHEMA, nestedAll, FLAT_SCHEMA)
            : SelectHelpers.getRowSelector(NESTED_SCHEMA, nestedAll, FLAT_SCHEMA);
    Row outNested = nestedDirectSelector.select(outerWithCloneNested);
    assertEquals(FLAT_SCHEMA.getUUID(), outNested.getSchema().getUUID());
    assertEquals("a", outNested.getString("field1"));

    // 3. Single nested wildcard on nullable parent with non-null child (widened output
    // nullability).
    Row nullableOuterNonNull =
        Row.withSchema(NESTED_NULLABLE_SCHEMA).addValues(FLAT_ROW, null, null).build();
    FieldAccessDescriptor nullableNestedAll =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(NESTED_NULLABLE_SCHEMA);
    Schema expectedWidened =
        SelectHelpers.getOutputSchema(NESTED_NULLABLE_SCHEMA, nullableNestedAll);
    RowSelector widenedSelector =
        useOptimizedSelect
            ? SelectHelpers.getRowSelectorOptimized(
                NESTED_NULLABLE_SCHEMA, nullableNestedAll, expectedWidened)
            : SelectHelpers.getRowSelector(
                NESTED_NULLABLE_SCHEMA, nullableNestedAll, expectedWidened);
    Row outWidened = widenedSelector.select(nullableOuterNonNull);
    assertEquals(expectedWidened, outWidened.getSchema());
    assertEquals(expectedWidened.getUUID(), outWidened.getSchema().getUUID());
    assertEquals("first", outWidened.getString("field1"));
    assertEquals(Integer.valueOf(42), outWidened.getInt32("field2"));
  }

  @Test
  public void testSelectExplicitAllFieldsContiguousSliceAndSinglePath() {
    // Explicit all-fields in index order on a flat schema (including container fields whose
    // FieldDescriptors carry LIST(ALL)/MAP(ALL) qualifiers from FieldAccessDescriptor.resolve).
    Schema flatWithContainers =
        Schema.builder()
            .addStringField("s")
            .addArrayField("arr", FieldType.INT32)
            .addMapField("mp", FieldType.STRING, FieldType.INT32)
            .build();
    Row flatContainerRow =
        Row.withSchema(flatWithContainers)
            .addValues("v", Arrays.asList(1, 2), ImmutableMap.of("k", 3))
            .build();
    FieldAccessDescriptor explicitContainerAll =
        FieldAccessDescriptor.withFieldNames("s", "arr", "mp").resolve(flatWithContainers);
    Row outContainerAll = selectRow(flatWithContainers, explicitContainerAll, flatContainerRow);
    assertSame(flatContainerRow, outContainerAll);

    // Explicit all-fields in index order on FLAT_SCHEMA.
    FieldAccessDescriptor explicitAll =
        FieldAccessDescriptor.withFieldNames("field1", "field2", "field3", "field_extra")
            .resolve(FLAT_SCHEMA);
    Row outExplicit = selectRow(FLAT_SCHEMA, explicitAll, FLAT_ROW);
    assertSame(FLAT_ROW, outExplicit);

    // Explicit all-fields with matching outputSchema UUID.
    RowSelector explicitSameUuid =
        useOptimizedSelect
            ? SelectHelpers.getRowSelectorOptimized(FLAT_SCHEMA, explicitAll, FLAT_SCHEMA)
            : SelectHelpers.getRowSelector(FLAT_SCHEMA, explicitAll, FLAT_SCHEMA);
    Row outSameUuid = explicitSameUuid.select(FLAT_ROW);
    assertEquals(FLAT_SCHEMA.getUUID(), outSameUuid.getSchema().getUUID());
    assertEquals(FLAT_ROW, outSameUuid);

    // Middle contiguous slice (field2, field3).
    FieldAccessDescriptor slice =
        FieldAccessDescriptor.withFieldNames("field2", "field3").resolve(FLAT_SCHEMA);
    Row outSlice = selectRow(FLAT_SCHEMA, slice, FLAT_ROW);
    assertEquals(Arrays.asList(42, 3.14), outSlice.getValues());

    // Single nested path (2 hops) with non-null and null intermediate rows.
    FieldAccessDescriptor singlePath =
        FieldAccessDescriptor.withFieldNames("nested2.nested.field2").resolve(DOUBLE_NESTED_SCHEMA);
    assertEquals(
        Integer.valueOf(42),
        selectRow(DOUBLE_NESTED_SCHEMA, singlePath, DOUBLE_NESTED_ROW).getValue(0));

    Schema nullablePathSchema =
        Schema.builder()
            .addNullableRowField("nested", Schema.builder().addNullableStringField("leaf").build())
            .build();
    FieldAccessDescriptor nullableLeafPath =
        FieldAccessDescriptor.withFieldNames("nested.leaf").resolve(nullablePathSchema);
    Row nullParent = Row.withSchema(nullablePathSchema).addValue(null).build();
    assertNull(selectRow(nullablePathSchema, nullableLeafPath, nullParent).getValue(0));
    Row nullLeaf =
        Row.withSchema(nullablePathSchema)
            .addValue(
                Row.withSchema(nullablePathSchema.getField("nested").getType().getRowSchema())
                    .addValue(null)
                    .build())
            .build();
    assertNull(selectRow(nullablePathSchema, nullableLeafPath, nullLeaf).getValue(0));
  }

  public static class InnerPojo {
    public String s;
    public int i;

    public InnerPojo() {}

    public InnerPojo(String s, int i) {
      this.s = s;
      this.i = i;
    }
  }

  public static class OuterPojo {
    public InnerPojo nested;
    public List<InnerPojo> items;
    public String tag;

    public OuterPojo() {}

    public OuterPojo(InnerPojo nested, List<InnerPojo> items, String tag) {
      this.nested = nested;
      this.items = items;
      this.tag = tag;
    }
  }

  @Test
  public void testSelectWithRowWithGettersMaterializesNestedRows() {
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<OuterPojo> type = TypeDescriptor.of(OuterPojo.class);
    Schema schema = provider.schemaFor(type);
    OuterPojo pojo =
        new OuterPojo(
            new InnerPojo("in", 7),
            Arrays.asList(new InnerPojo("a", 1), new InnerPojo("b", 2)),
            "t");
    Row rwg = provider.toRowFunction(type).apply(pojo);

    // Wildcard (*) must not leak RowWithGetters with raw POJOs in getValues().
    Row allOut = selectRow(schema, FieldAccessDescriptor.withAllFields().resolve(schema), rwg);
    assertTrue(allOut instanceof RowWithStorage);
    assertTrue(allOut.getValues().get(schema.indexOf("nested")) instanceof Row);
    assertEquals("in", allOut.getRow("nested").getString("s"));

    // Explicit all-fields.
    String[] allNames = schema.getFieldNames().toArray(new String[0]);
    Row explicitOut =
        selectRow(schema, FieldAccessDescriptor.withFieldNames(allNames).resolve(schema), rwg);
    assertTrue(explicitOut instanceof RowWithStorage);
    assertTrue(explicitOut.getValues().get(schema.indexOf("nested")) instanceof Row);

    // Single field, contiguous slice, single nested wildcard, single nested path, list selection.
    Row singleOut =
        selectRow(schema, FieldAccessDescriptor.withFieldNames("nested").resolve(schema), rwg);
    assertTrue(singleOut.getValue(0) instanceof Row);
    assertEquals("in", ((Row) singleOut.getValue(0)).getString("s"));

    Row nestedAllOut =
        selectRow(schema, FieldAccessDescriptor.withFieldNames("nested.*").resolve(schema), rwg);
    assertTrue(nestedAllOut instanceof RowWithStorage);
    assertEquals("in", nestedAllOut.getString("s"));
    assertEquals(Integer.valueOf(7), nestedAllOut.getInt32("i"));

    Row nestedLeafOut =
        selectRow(schema, FieldAccessDescriptor.withFieldNames("nested.s").resolve(schema), rwg);
    assertEquals("in", nestedLeafOut.getString(0));

    Row multiNestedOut =
        selectRow(
            schema, FieldAccessDescriptor.withFieldNames("tag", "nested.i").resolve(schema), rwg);
    assertEquals("t", multiNestedOut.getString(0));
    assertEquals(Integer.valueOf(7), multiNestedOut.getInt32(1));

    Row listOut =
        selectRow(
            schema,
            FieldAccessDescriptor.withFieldNames("items.s", "items.i").resolve(schema),
            rwg);
    assertEquals(Arrays.asList("a", "b"), listOut.getValue(0));
    assertEquals(Arrays.asList(1, 2), listOut.getValue(1));
  }

  @Test
  public void testScratchClearingAcrossMapPartialSubRowAndNestedContainers() {
    Schema elemSchema = Schema.builder().addStringField("s").addInt32Field("i").build();
    Row r1 = Row.withSchema(elemSchema).addValues("first", 1).build();
    Row r2 = Row.withSchema(elemSchema).addValues("second", 2).build();

    // 1. MAP<String, @Nullable ROW> with null value between non-null values.
    Schema mapSchema =
        Schema.builder()
            .addMapField("m", FieldType.STRING, FieldType.row(elemSchema).withNullable(true))
            .build();
    Map<String, Row> orderedMap = new LinkedHashMap<>();
    orderedMap.put("k1", r1);
    orderedMap.put("k2", null);
    orderedMap.put("k3", r2);
    Row mapRow = Row.withSchema(mapSchema).addValue(orderedMap).build();
    Row outMap =
        selectRow(
            mapSchema,
            FieldAccessDescriptor.withFieldNames("m.s", "m.i").resolve(mapSchema),
            mapRow);
    Map<String, Object> expectedS = new LinkedHashMap<>();
    expectedS.put("k1", "first");
    expectedS.put("k2", null);
    expectedS.put("k3", "second");
    Map<String, Object> expectedI = new LinkedHashMap<>();
    expectedI.put("k1", 1);
    expectedI.put("k2", null);
    expectedI.put("k3", 2);
    assertEquals(expectedS, outMap.getValue(0));
    assertEquals(expectedI, outMap.getValue(1));

    // 2. ARRAY<ROW<tag, @Nullable sub: ROW<s, i>>> (partial-slice clearRange with startSlot > 0).
    Schema itemSchema =
        Schema.builder().addStringField("tag").addNullableRowField("sub", elemSchema).build();
    Schema partialOuterSchema =
        Schema.builder().addArrayField("items", FieldType.row(itemSchema)).build();
    Row item1 = Row.withSchema(itemSchema).addValues("t1", r1).build();
    Row item2 = Row.withSchema(itemSchema).addValues("t2", null).build();
    Row item3 = Row.withSchema(itemSchema).addValues("t3", r2).build();
    Row partialOuter =
        Row.withSchema(partialOuterSchema).addArray(Arrays.asList(item1, item2, item3)).build();
    Row outPartial =
        selectRow(
            partialOuterSchema,
            FieldAccessDescriptor.withFieldNames("items.tag", "items.sub.s", "items.sub.i")
                .resolve(partialOuterSchema),
            partialOuter);
    assertEquals(Arrays.asList("t1", "t2", "t3"), outPartial.getValue(0));
    assertEquals(Arrays.asList("first", null, "second"), outPartial.getValue(1));
    assertEquals(Arrays.asList(1, null, 2), outPartial.getValue(2));

    // 3. ARRAY<@Nullable ARRAY<ROW<s, i>>> (reused-scratch empty + null transitions in
    // processList).
    Schema nestedArrSchema =
        Schema.builder()
            .addArrayField("lists", FieldType.array(FieldType.row(elemSchema)).withNullable(true))
            .build();
    Row nestedArrRow =
        Row.withSchema(nestedArrSchema)
            .addArray(
                Arrays.asList(
                    Collections.singletonList(r1),
                    Collections.emptyList(),
                    null,
                    Collections.singletonList(r2)))
            .build();
    Row outNestedArr =
        selectRow(
            nestedArrSchema,
            FieldAccessDescriptor.withFieldNames("lists.s", "lists.i").resolve(nestedArrSchema),
            nestedArrRow);
    assertEquals(
        Arrays.asList(
            Collections.singletonList("first"),
            Collections.emptyList(),
            null,
            Collections.singletonList("second")),
        outNestedArr.getValue(0));
    assertEquals(
        Arrays.asList(
            Collections.singletonList(1),
            Collections.emptyList(),
            null,
            Collections.singletonList(2)),
        outNestedArr.getValue(1));

    // 4. ARRAY<@Nullable MAP<String, ROW<s, i>>> (reused-scratch empty + null in processMap).
    Schema nestedMapArrSchema =
        Schema.builder()
            .addArrayField(
                "maps",
                FieldType.map(FieldType.STRING, FieldType.row(elemSchema)).withNullable(true))
            .build();
    Row nestedMapArrRow =
        Row.withSchema(nestedMapArrSchema)
            .addArray(
                Arrays.asList(
                    ImmutableMap.of("a", r1),
                    Collections.emptyMap(),
                    null,
                    ImmutableMap.of("b", r2)))
            .build();
    Row outNestedMapArr =
        selectRow(
            nestedMapArrSchema,
            FieldAccessDescriptor.withFieldNames("maps.s", "maps.i").resolve(nestedMapArrSchema),
            nestedMapArrRow);
    assertEquals(
        Arrays.asList(
            ImmutableMap.of("a", "first"),
            Collections.emptyMap(),
            null,
            ImmutableMap.of("b", "second")),
        outNestedMapArr.getValue(0));
    assertEquals(
        Arrays.asList(
            ImmutableMap.of("a", 1), Collections.emptyMap(), null, ImmutableMap.of("b", 2)),
        outNestedMapArr.getValue(1));
  }

  @Test
  public void testSelectNonCollectionIterableAndEmptyContainers() {
    Schema elemSchema = Schema.builder().addStringField("s").addInt32Field("i").build();
    Row r1 = Row.withSchema(elemSchema).addValues("one", 1).build();
    Row r2 = Row.withSchema(elemSchema).addValues("two", 2).build();

    // Single-pass non-Collection Iterable (must only call iterator() once).
    Schema iterSchema =
        Schema.builder().addIterableField("items", FieldType.row(elemSchema)).build();
    AtomicInteger iteratorCalls = new AtomicInteger();
    Iterable<Row> singlePass =
        new Iterable<Row>() {
          @Override
          public Iterator<Row> iterator() {
            if (iteratorCalls.incrementAndGet() > 1) {
              throw new IllegalStateException("Single-pass Iterable iterated more than once");
            }
            return Arrays.asList(r1, r2).iterator();
          }
        };
    Row iterRow = Row.attachValues(iterSchema, new Object[] {singlePass});
    Row outIter =
        selectRow(
            iterSchema,
            FieldAccessDescriptor.withFieldNames("items.s", "items.i").resolve(iterSchema),
            iterRow);
    assertEquals(1, iteratorCalls.get());
    assertEquals(Arrays.asList("one", "two"), outIter.getValue(0));
    assertEquals(Arrays.asList(1, 2), outIter.getValue(1));

    // Empty ARRAY and empty MAP containers.
    Schema emptyContainerSchema =
        Schema.builder()
            .addArrayField("arr", FieldType.row(elemSchema))
            .addMapField("mp", FieldType.STRING, FieldType.row(elemSchema))
            .build();
    Row emptyRow =
        Row.withSchema(emptyContainerSchema)
            .addValues(Collections.emptyList(), Collections.emptyMap())
            .build();
    Row outEmpty =
        selectRow(
            emptyContainerSchema,
            FieldAccessDescriptor.create()
                .withFieldNameAs("arr.s", "arr_s")
                .withFieldNameAs("arr.i", "arr_i")
                .withFieldNameAs("mp.s", "mp_s")
                .withFieldNameAs("mp.i", "mp_i")
                .resolve(emptyContainerSchema),
            emptyRow);
    assertEquals(Collections.emptyList(), outEmpty.getValue(0));
    assertEquals(Collections.emptyList(), outEmpty.getValue(1));
    assertEquals(Collections.emptyMap(), outEmpty.getValue(2));
    assertEquals(Collections.emptyMap(), outEmpty.getValue(3));
  }

  @Test
  public void testWideNestedContainerFallback() {
    // 2-level ARRAY<ARRAY<ROW<120 fields>>> exceeds the 6000-byte bytecode budget once container
    // distribution loops are properly accounted for, exercising fallback to RowSelectPlan.
    int count = 120;
    Schema.Builder elemBuilder = Schema.builder();
    Object[] values = new Object[count];
    for (int i = 0; i < count; i++) {
      elemBuilder.addInt32Field("f" + i);
      values[i] = i;
    }
    Schema elemSchema = elemBuilder.build();
    Row elemRow = Row.withSchema(elemSchema).addValues(values).build();
    Schema outerSchema =
        Schema.builder()
            .addArrayField("nested", FieldType.array(FieldType.row(elemSchema)))
            .build();
    Row outerRow =
        Row.withSchema(outerSchema)
            .addArray(Collections.singletonList(Collections.singletonList(elemRow)))
            .build();

    FieldAccessDescriptor desc =
        FieldAccessDescriptor.withFieldNames("nested.*").resolve(outerSchema);
    Row out = selectRow(outerSchema, desc, outerRow);
    assertEquals(count, out.getFieldCount());
    for (int i = 0; i < count; i++) {
      assertEquals(Collections.singletonList(Collections.singletonList(i)), out.getValue(i));
    }
  }
}
