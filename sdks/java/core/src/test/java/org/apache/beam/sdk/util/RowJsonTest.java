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
package org.apache.beam.sdk.util;

import static org.apache.beam.sdk.testing.JsonMatcher.jsonStringLike;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasProperty;
import static org.hamcrest.Matchers.stringContainsInOrder;
import static org.junit.Assert.assertThrows;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.node.BigIntegerNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.VariableString;
import org.apache.beam.sdk.util.RowJson.RowJsonDeserializer;
import org.apache.beam.sdk.util.RowJson.RowJsonDeserializer.NullBehavior;
import org.apache.beam.sdk.util.RowJson.RowJsonSerializer;
import org.apache.beam.sdk.util.RowJson.UnsupportedRowJsonException;
import org.apache.beam.sdk.values.Row;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Instant;
import org.joda.time.ReadableInstant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/** Unit tests for {@link RowJson.RowJsonDeserializer} and {@link RowJson.RowJsonSerializer}. */
@RunWith(Enclosed.class)
public class RowJsonTest {
  @RunWith(Parameterized.class)
  public static class ValueTests {
    @Parameter(0)
    public String name;

    @Parameter(1)
    public Schema schema;

    @Parameter(2)
    public String serializedString;

    @Parameter(3)
    public Row row;

    @Parameters(name = "{0}")
    public static Collection<Object[]> data() {
      return ImmutableList.of(
          makeFlatRowTestCase(),
          makeLogicalTypeTestCase(),
          makeArrayFieldTestCase(),
          makeArrayOfArraysTestCase(),
          makeNestedRowTestCase(),
          makeDoublyNestedRowTestCase(),
          makeNullsTestCase(),
          makeMapFieldTestCase());
    }

    private static Object[] makeFlatRowTestCase() {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addInt16Field("f_int16")
              .addInt32Field("f_int32")
              .addInt64Field("f_int64")
              .addFloatField("f_float")
              .addDoubleField("f_double")
              .addBooleanField("f_boolean")
              .addStringField("f_string")
              .addDecimalField("f_decimal")
              .addDateTimeField("f_timestamp")
              .build();

      String rowString =
          "{\n"
              + "\"f_byte\" : 12,\n"
              + "\"f_int16\" : 22,\n"
              + "\"f_int32\" : 32,\n"
              + "\"f_int64\" : 42,\n"
              + "\"f_float\" : 1.02E5,\n"
              + "\"f_double\" : 62.2,\n"
              + "\"f_boolean\" : true,\n"
              + "\"f_string\" : \"hello\",\n"
              + "\"f_decimal\" : 123.12,\n"
              + "\"f_timestamp\" : \"2021-11-18T08:45:38.000Z\"\n"
              + "}";

      Row expectedRow =
          Row.withSchema(schema)
              .addValues(
                  (byte) 12,
                  (short) 22,
                  32,
                  (long) 42,
                  1.02E5f,
                  62.2d,
                  true,
                  "hello",
                  new BigDecimal("123.12"),
                  new DateTime(2021, 11, 18, 8, 45, 38, DateTimeZone.UTC).toInstant())
              .build();

      return new Object[] {"Flat row", schema, rowString, expectedRow};
    }

    private static Object[] makeLogicalTypeTestCase() {
      EnumerationType enumType = EnumerationType.create("ZERO", "ONE", "TWO");
      Schema schema =
          Schema.builder()
              .addLogicalTypeField("f_passThroughString", VariableString.of(10))
              .addLogicalTypeField("f_enum", enumType)
              .build();

      // fixed string will do padding
      String rowString =
          "{\n" + "\"f_passThroughString\" : \"hello\",\n" + "\"f_enum\" : 1\n" + "}";

      Row expectedRow = Row.withSchema(schema).addValues("hello", enumType.valueOf("ONE")).build();

      return new Object[] {"Logical Types", schema, rowString, expectedRow};
    }

    private static Object[] makeArrayFieldTestCase() {

      Schema schema =
          Schema.builder()
              .addInt32Field("f_int32")
              .addArrayField("f_intArray", FieldType.INT32)
              .build();

      String rowString =
          "{\n" + "\"f_int32\" : 32,\n" + "\"f_intArray\" : [ 1, 2, 3, 4, 5]\n" + "}";

      Row expectedRow = Row.withSchema(schema).addValues(32, Arrays.asList(1, 2, 3, 4, 5)).build();

      return new Object[] {"Array field", schema, rowString, expectedRow};
    }

    private static Object[] makeArrayOfArraysTestCase() {
      Schema schema =
          Schema.builder()
              .addArrayField("f_arrayOfIntArrays", FieldType.array(FieldType.INT32))
              .build();

      String rowString = "{\n" + "\"f_arrayOfIntArrays\" : [ [1, 2], [3, 4], [5]]\n" + "}";

      Row expectedRow =
          Row.withSchema(schema)
              .addArray(Arrays.asList(1, 2), Arrays.asList(3, 4), Arrays.asList(5))
              .build();

      return new Object[] {"Array of arrays", schema, rowString, expectedRow};
    }

    private static Object[] makeNestedRowTestCase() {
      Schema nestedRowSchema =
          Schema.builder().addInt32Field("f_nestedInt32").addStringField("f_nestedString").build();

      Schema schema =
          Schema.builder().addInt32Field("f_int32").addRowField("f_row", nestedRowSchema).build();

      String rowString =
          "{\n"
              + "\"f_int32\" : 32,\n"
              + "\"f_row\" : {\n"
              + "             \"f_nestedInt32\" : 54,\n"
              + "             \"f_nestedString\" : \"foo\"\n"
              + "            }\n"
              + "}";

      Row expectedRow =
          Row.withSchema(schema)
              .addValues(32, Row.withSchema(nestedRowSchema).addValues(54, "foo").build())
              .build();

      return new Object[] {"Nested row", schema, rowString, expectedRow};
    }

    private static Object[] makeDoublyNestedRowTestCase() {

      Schema doubleNestedRowSchema =
          Schema.builder().addStringField("f_doubleNestedString").build();

      Schema nestedRowSchema =
          Schema.builder().addRowField("f_nestedRow", doubleNestedRowSchema).build();

      Schema schema = Schema.builder().addRowField("f_row", nestedRowSchema).build();

      String rowString =
          "{\n"
              + "\"f_row\" : {\n"
              + "             \"f_nestedRow\" : {\n"
              + "                                \"f_doubleNestedString\":\"foo\"\n"
              + "                             }\n"
              + "            }\n"
              + "}";

      Row expectedRow =
          Row.withSchema(schema)
              .addValues(
                  Row.withSchema(nestedRowSchema)
                      .addValues(Row.withSchema(doubleNestedRowSchema).addValues("foo").build())
                      .build())
              .build();

      return new Object[] {"Doubly nested row", schema, rowString, expectedRow};
    }

    private static Object[] makeNullsTestCase() {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addNullableField("f_string", FieldType.STRING)
              .build();

      String rowString = "{\n" + "\"f_byte\" : 12,\n" + "\"f_string\" : null\n" + "}";

      Row expectedRow = Row.withSchema(schema).addValues((byte) 12, null).build();

      return new Object[] {"Nulls", schema, rowString, expectedRow};
    }

    private static Object[] makeMapFieldTestCase() {
      Schema schema =
          Schema.builder().addMapField("f_map", FieldType.STRING, FieldType.INT32).build();

      String rowString = "{\n" + "\"f_map\" : {\"key1\": 1, \"key2\": 2}\n" + "}";

      Map<String, Integer> expectedMap = new HashMap<>();
      expectedMap.put("key1", 1);
      expectedMap.put("key2", 2);

      Row expectedRow = Row.withSchema(schema).addValues(expectedMap).build();

      return new Object[] {"Map field", schema, rowString, expectedRow};
    }

    @Test
    public void testDeserialize() throws IOException {
      Row parsedRow =
          newObjectMapperWith(
                  RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema))
              .readValue(serializedString, Row.class);

      assertThat(row, equalTo(parsedRow));
    }

    @Test
    public void testSerialize() throws IOException {
      String str =
          newObjectMapperWith(
                  RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema))
              .writeValueAsString(row);

      assertThat(str, jsonStringLike(serializedString));
    }

    @Test
    public void testRoundTrip_KeepNulls_AcceptMissingOrNull() throws IOException {
      ObjectMapper objectMapper =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema).withDropNullsOnWrite(false),
              RowJsonDeserializer.forSchema(schema)
                  .withNullBehavior(NullBehavior.ACCEPT_MISSING_OR_NULL));
      Row parsedRow = objectMapper.readValue(objectMapper.writeValueAsString(row), Row.class);

      assertThat(row, equalTo(parsedRow));
    }

    @Test
    public void testRoundTrip_DropNulls_AcceptMissingOrNull() throws IOException {
      ObjectMapper objectMapper =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema).withDropNullsOnWrite(true),
              RowJsonDeserializer.forSchema(schema)
                  .withNullBehavior(NullBehavior.ACCEPT_MISSING_OR_NULL));
      Row parsedRow = objectMapper.readValue(objectMapper.writeValueAsString(row), Row.class);

      assertThat(row, equalTo(parsedRow));
    }

    @Test
    public void testRoundTrip_DropNulls_RequireMissing() throws IOException {
      ObjectMapper objectMapper =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema).withDropNullsOnWrite(true),
              RowJsonDeserializer.forSchema(schema).withNullBehavior(NullBehavior.REQUIRE_MISSING));
      Row parsedRow = objectMapper.readValue(objectMapper.writeValueAsString(row), Row.class);

      assertThat(row, equalTo(parsedRow));
    }

    @Test
    public void testRoundTrip_KeepNulls_RequireNull() throws IOException {
      ObjectMapper objectMapper =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema).withDropNullsOnWrite(false),
              RowJsonDeserializer.forSchema(schema).withNullBehavior(NullBehavior.REQUIRE_NULL));
      Row parsedRow = objectMapper.readValue(objectMapper.writeValueAsString(row), Row.class);

      assertThat(row, equalTo(parsedRow));
    }
  }

  @RunWith(JUnit4.class)
  public static class DeserializerTests {
    private static final Boolean BOOLEAN_TRUE_VALUE = true;
    private static final String BOOLEAN_TRUE_STRING = "true";
    private static final Byte BYTE_VALUE = 126;
    private static final String BYTE_STRING = "126";
    private static final Short SHORT_VALUE = 32766;
    private static final String SHORT_STRING = "32766";
    private static final Integer INT_VALUE = 2147483646;
    private static final String INT_STRING = "2147483646";
    private static final Long LONG_VALUE = 9223372036854775806L;
    private static final String LONG_STRING = "9223372036854775806";
    private static final Float FLOAT_VALUE = 1.02e5f;
    private static final String FLOAT_STRING = "1.02e5";
    private static final Double DOUBLE_VALUE = 1.02d;
    private static final String DOUBLE_STRING = "1.02";
    private static final String DATETIME_STRING = "2014-09-27T20:30:00.450Z";
    private static final ReadableInstant DATETIME_VALUE =
        DateTime.parse(DATETIME_STRING).toInstant();

    @Rule public ExpectedException thrown = ExpectedException.none();

    @Test
    public void testThrowsForMismatchedArrayField() throws Exception {

      Schema schema =
          Schema.builder()
              .addArrayField("f_arrayOfIntArrays", FieldType.array(FieldType.INT32))
              .build();

      String rowString =
          "{\n"
              + "\"f_arrayOfIntArrays\" : { }\n" // expect array, get object
              + "}";

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("Expected JSON array");

      newObjectMapperWith(
              RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema))
          .readValue(rowString, Row.class);
    }

    @Test
    public void testThrowsForMismatchedRowField() throws Exception {
      Schema nestedRowSchema =
          Schema.builder().addInt32Field("f_nestedInt32").addStringField("f_nestedString").build();

      Schema schema =
          Schema.builder().addInt32Field("f_int32").addRowField("f_row", nestedRowSchema).build();

      String rowString =
          "{\n"
              + "\"f_int32\" : 32,\n"
              + "\"f_row\" : []\n" // expect object, get array
              + "}";

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("Expected JSON object");

      newObjectMapperWith(
              RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema))
          .readValue(rowString, Row.class);
    }

    @Test
    public void testThrowsForMissingNotNullableField() throws Exception {
      Schema schema = Schema.builder().addByteField("f_byte").addStringField("f_string").build();

      String rowString = "{\n" + "\"f_byte\" : 12\n" + "}";

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("'f_string' is not present");

      newObjectMapperWith(RowJsonDeserializer.forSchema(schema)).readValue(rowString, Row.class);
    }

    @Test
    public void testRequireNullThrowsForMissingNullableField() throws Exception {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addNullableField("f_string", FieldType.STRING)
              .build();

      String rowString = "{\n" + "\"f_byte\" : 12\n" + "}";

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("'f_string'");

      newObjectMapperWith(
              RowJsonDeserializer.forSchema(schema).withNullBehavior(NullBehavior.REQUIRE_NULL))
          .readValue(rowString, Row.class);
    }

    @Test
    public void testRequireNullAcceptsNullValue() throws Exception {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addNullableField("f_string", FieldType.STRING)
              .build();

      String rowString = "{\"f_byte\": 12, \"f_string\": null}";

      assertThat(
          newObjectMapperWith(
                  RowJsonDeserializer.forSchema(schema).withNullBehavior(NullBehavior.REQUIRE_NULL))
              .readValue(rowString, Row.class),
          equalTo(
              Row.withSchema(schema)
                  .withFieldValue("f_byte", (byte) 12)
                  .withFieldValue("f_string", null)
                  .build()));
    }

    @Test
    public void testRequireMissingThrowsForNullValue() throws Exception {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addNullableField("f_string", FieldType.STRING)
              .build();

      String rowString = "{\"f_byte\": 12, \"f_string\": null}";

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("'f_string'");

      newObjectMapperWith(
              RowJsonDeserializer.forSchema(schema).withNullBehavior(NullBehavior.REQUIRE_MISSING))
          .readValue(rowString, Row.class);
    }

    @Test
    public void testRequireMissingAcceptsMissingField() throws Exception {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addNullableField("f_string", FieldType.STRING)
              .build();

      String rowString = "{\"f_byte\": 12}";

      assertThat(
          newObjectMapperWith(
                  RowJsonDeserializer.forSchema(schema)
                      .withNullBehavior(NullBehavior.REQUIRE_MISSING))
              .readValue(rowString, Row.class),
          equalTo(
              Row.withSchema(schema)
                  .withFieldValue("f_byte", (byte) 12)
                  .withFieldValue("f_string", null)
                  .build()));
    }

    @Test
    public void testDeserializerThrowsForUnsupportedArrayElementType() throws Exception {
      Schema schema = Schema.builder().addArrayField("f_bytesArray", FieldType.BYTES).build();

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("BYTES");
      thrown.expectMessage("f_bytesArray[]");
      thrown.expectMessage("not supported");

      RowJson.RowJsonDeserializer.forSchema(schema);
    }

    @Test
    public void testDeserializerThrowsForUnsupportedNestedFieldType() throws Exception {
      Schema nestedSchema = Schema.builder().addArrayField("f_bytesArray", FieldType.BYTES).build();

      Schema schema = Schema.builder().addRowField("f_nestedRow", nestedSchema).build();

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("BYTES");
      thrown.expectMessage("f_nestedRow.f_bytesArray[]");
      thrown.expectMessage("not supported");

      RowJson.RowJsonDeserializer.forSchema(schema);
    }

    @Test
    public void testDeserializerThrowsForMultipleUnsupportedFieldTypes() throws Exception {
      Schema schema =
          Schema.builder()
              .addInt32Field("f_int32")
              .addByteArrayField("f_bytes")
              .addArrayField("f_bytesArray", FieldType.BYTES)
              .build();

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("f_bytes=BYTES");
      thrown.expectMessage("f_bytesArray[]=BYTES");
      thrown.expectMessage("not supported");

      RowJson.RowJsonDeserializer.forSchema(schema);
    }

    @Test
    public void testSupportedBooleanConversions() throws Exception {
      testSupportedConversion(FieldType.BOOLEAN, BOOLEAN_TRUE_STRING, BOOLEAN_TRUE_VALUE);
    }

    @Test
    public void testSupportedStringConversions() throws Exception {
      testSupportedConversion(FieldType.STRING, quoted(FLOAT_STRING), FLOAT_STRING);
    }

    @Test
    public void testSupportedByteConversions() throws Exception {
      testSupportedConversion(FieldType.BYTE, BYTE_STRING, BYTE_VALUE);
    }

    @Test
    public void testSupportedShortConversions() throws Exception {
      testSupportedConversion(FieldType.INT16, BYTE_STRING, (short) BYTE_VALUE);
      testSupportedConversion(FieldType.INT16, SHORT_STRING, SHORT_VALUE);
    }

    @Test
    public void testSupportedIntConversions() throws Exception {
      testSupportedConversion(FieldType.INT32, BYTE_STRING, (int) BYTE_VALUE);
      testSupportedConversion(FieldType.INT32, SHORT_STRING, (int) SHORT_VALUE);
      testSupportedConversion(FieldType.INT32, INT_STRING, INT_VALUE);
    }

    @Test
    public void testSupportedLongConversions() throws Exception {
      testSupportedConversion(FieldType.INT64, BYTE_STRING, (long) BYTE_VALUE);
      testSupportedConversion(FieldType.INT64, SHORT_STRING, (long) SHORT_VALUE);
      testSupportedConversion(FieldType.INT64, INT_STRING, (long) INT_VALUE);
      testSupportedConversion(FieldType.INT64, LONG_STRING, LONG_VALUE);
    }

    @Test
    public void testSupportedFloatConversions() throws Exception {
      testSupportedConversion(FieldType.FLOAT, FLOAT_STRING, FLOAT_VALUE);
      testSupportedConversion(FieldType.FLOAT, SHORT_STRING, (float) SHORT_VALUE);

      // Integral literals a float still represents exactly: 2^24 is the largest contiguous one,
      // and Integer.MIN_VALUE is exact because it is a power of two. Both are accepted today and
      // must stay accepted -- they are what keeps the fix from being an across-the-board reject.
      testSupportedConversion(FieldType.FLOAT, "16777216", 16777216.0f);
      testSupportedConversion(
          FieldType.FLOAT, String.valueOf(Integer.MIN_VALUE), (float) Integer.MIN_VALUE);
    }

    @Test
    public void testSupportedDoubleConversions() throws Exception {
      testSupportedConversion(FieldType.DOUBLE, DOUBLE_STRING, DOUBLE_VALUE);
      testSupportedConversion(FieldType.DOUBLE, FLOAT_STRING, (double) FLOAT_VALUE);
      testSupportedConversion(FieldType.DOUBLE, INT_STRING, (double) INT_VALUE);

      // Integral literals beyond int range that a double still represents exactly. Epoch millis
      // is the everyday case; 2^31 is the exact boundary where the old asInt() truncation kicked
      // in, and 2^53 is the largest contiguous integral double.
      testSupportedConversion(FieldType.DOUBLE, "1609459200000", 1609459200000.0d);
      testSupportedConversion(FieldType.DOUBLE, "-1609459200000", -1609459200000.0d);
      testSupportedConversion(FieldType.DOUBLE, "2147483648", 2147483648.0d);
      testSupportedConversion(FieldType.DOUBLE, "9007199254740992", 9007199254740992.0d);
    }

    @Test
    public void testSupportedDatetimeConversions() throws Exception {
      testSupportedConversion(FieldType.DATETIME, quoted(DATETIME_STRING), DATETIME_VALUE);
    }

    @Test
    public void testSupportedDatetimeWithSpaceConversions() throws Exception {
      String datetimeWithSpace = DATETIME_STRING.replace('T', ' ');
      testSupportedConversion(FieldType.DATETIME, quoted(datetimeWithSpace), DATETIME_VALUE);
    }

    private void testSupportedConversion(
        FieldType fieldType, String jsonFieldValue, Object expectedRowFieldValue) throws Exception {

      String fieldName = "f_" + fieldType.getTypeName().name().toLowerCase();
      Schema schema = schemaWithField(fieldName, fieldType);
      Row expectedRow = Row.withSchema(schema).addValues(expectedRowFieldValue).build();
      ObjectMapper jsonParser =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema));

      Row parsedRow = jsonParser.readValue(jsonObjectWith(fieldName, jsonFieldValue), Row.class);

      assertThat(expectedRow, equalTo(parsedRow));
    }

    @Test
    public void testUnsupportedBooleanConversions() throws Exception {
      testUnsupportedConversion(FieldType.BOOLEAN, quoted(BOOLEAN_TRUE_STRING));
      testUnsupportedConversion(FieldType.BOOLEAN, BYTE_STRING);
      testUnsupportedConversion(FieldType.BOOLEAN, SHORT_STRING);
      testUnsupportedConversion(FieldType.BOOLEAN, INT_STRING);
      testUnsupportedConversion(FieldType.BOOLEAN, LONG_STRING);
      testUnsupportedConversion(FieldType.BOOLEAN, FLOAT_STRING);
      testUnsupportedConversion(FieldType.BOOLEAN, DOUBLE_STRING);
    }

    @Test
    public void testUnsupportedStringConversions() throws Exception {
      testUnsupportedConversion(FieldType.STRING, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.STRING, BYTE_STRING);
      testUnsupportedConversion(FieldType.STRING, SHORT_STRING);
      testUnsupportedConversion(FieldType.STRING, INT_STRING);
      testUnsupportedConversion(FieldType.STRING, LONG_STRING);
      testUnsupportedConversion(FieldType.STRING, FLOAT_STRING);
      testUnsupportedConversion(FieldType.STRING, DOUBLE_STRING);
    }

    @Test
    public void testUnsupportedByteConversions() throws Exception {
      testUnsupportedConversion(FieldType.BYTE, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.BYTE, quoted(BYTE_STRING));
      testUnsupportedConversion(FieldType.BYTE, SHORT_STRING);
      testUnsupportedConversion(FieldType.BYTE, INT_STRING);
      testUnsupportedConversion(FieldType.BYTE, LONG_STRING);
      testUnsupportedConversion(FieldType.BYTE, FLOAT_STRING);
      testUnsupportedConversion(FieldType.BYTE, DOUBLE_STRING);
    }

    @Test
    public void testUnsupportedShortConversions() throws Exception {
      testUnsupportedConversion(FieldType.INT16, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.INT16, quoted(SHORT_STRING));
      testUnsupportedConversion(FieldType.INT16, INT_STRING);
      testUnsupportedConversion(FieldType.INT16, LONG_STRING);
      testUnsupportedConversion(FieldType.INT16, FLOAT_STRING);
      testUnsupportedConversion(FieldType.INT16, DOUBLE_STRING);
    }

    @Test
    public void testUnsupportedIntConversions() throws Exception {
      testUnsupportedConversion(FieldType.INT32, quoted(INT_STRING));
      testUnsupportedConversion(FieldType.INT32, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.INT32, LONG_STRING);
      testUnsupportedConversion(FieldType.INT32, FLOAT_STRING);
      testUnsupportedConversion(FieldType.INT32, DOUBLE_STRING);
    }

    @Test
    public void testUnsupportedLongConversions() throws Exception {
      testUnsupportedConversion(FieldType.INT64, quoted(LONG_STRING));
      testUnsupportedConversion(FieldType.INT64, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.INT64, FLOAT_STRING);
      testUnsupportedConversion(FieldType.INT64, DOUBLE_STRING);
    }

    @Test
    public void testUnsupportedFloatConversions() throws Exception {
      testUnsupportedConversion(FieldType.FLOAT, quoted(FLOAT_STRING));
      testUnsupportedConversion(FieldType.FLOAT, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.FLOAT, DOUBLE_STRING);
      testUnsupportedConversion(FieldType.FLOAT, INT_STRING); // too large to fit
    }

    @Test
    public void testUnsupportedDoubleConversions() throws Exception {
      testUnsupportedConversion(FieldType.DOUBLE, quoted(DOUBLE_STRING));
      testUnsupportedConversion(FieldType.DOUBLE, BOOLEAN_TRUE_STRING);
      testUnsupportedConversion(FieldType.DOUBLE, LONG_STRING); // too large to fit
    }

    // The three cases below get a method each on purpose. testUnsupportedConversion relies on the
    // ExpectedException rule, which is satisfied by the first exception to leave the test method,
    // so a second call in the same body never runs and the assertion would be silently dead.

    @Test
    public void testUnsupportedFloatConversionAtIntegerMaxValue() throws Exception {
      // Integer.MAX_VALUE, and the guard against "fixing" this extractor with an int round-trip.
      // (float) 2147483647 rounds up to 2147483648, and narrowing 2147483648 back to int
      // saturates at Integer.MAX_VALUE, so the round-trip wrongly accepts it and stores
      // 2147483648.0. INT_STRING in testUnsupportedFloatConversions is far smaller and does not
      // exercise this -- and, being the fourth call in that method, never runs anyway.
      testUnsupportedConversion(FieldType.FLOAT, "2147483647");
    }

    @Test
    public void testUnsupportedFloatConversionAtDoubleOverflow() throws Exception {
      // 1e400 overflows double to +Infinity; without a finiteness check, (double) (float) Infinity
      // == Infinity would wrongly accept it as Float.POSITIVE_INFINITY.
      testUnsupportedConversion(FieldType.FLOAT, "1e400");
    }

    @Test
    public void testUnsupportedDoubleConversionJustPastContiguousRange() throws Exception {
      // 2^53 + 1, the first integer a double cannot represent.
      testUnsupportedConversion(FieldType.DOUBLE, "9007199254740993");
    }

    @Test
    public void testUnsupportedDoubleConversionAtLongMaxValue() throws Exception {
      // Long.MAX_VALUE, and the guard against "fixing" this extractor by swapping asInt() for
      // asLong(). (double) Long.MAX_VALUE rounds up to 2^63, and narrowing 2^63 back to long
      // saturates at Long.MAX_VALUE, so a long round-trip wrongly accepts it and stores
      // 9223372036854775808. LONG_STRING above is 2^63 - 2 and does not exercise this.
      testUnsupportedConversion(FieldType.DOUBLE, "9223372036854775807");
    }

    @Test
    public void testByteArrayHelpersRoundTripAndErrors() {
      Schema schema = Schema.builder().addInt32Field("f_int").addStringField("f_str").build();
      Row expected = Row.withSchema(schema).addValues(42, "hello").build();
      ObjectMapper mapper =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema));

      byte[] jsonBytes = RowJsonUtils.rowToJsonAsBytes(mapper, expected);
      Row parsed = RowJsonUtils.jsonToRow(mapper, jsonBytes);
      assertThat(parsed, equalTo(expected));

      assertThrows(
          UnsupportedRowJsonException.class,
          () -> RowJsonUtils.jsonToRow(mapper, "{malformed".getBytes(StandardCharsets.UTF_8)));
      assertThrows(
          UnsupportedRowJsonException.class,
          () ->
              RowJsonUtils.jsonToRow(
                  mapper, "{\"f_int\": \"not_an_int\"}".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    public void testWithDropNullsOnWriteNullTreatedAsFalse() throws Exception {
      Schema schema = Schema.builder().addNullableStringField("f_str").build();
      Row row = Row.withSchema(schema).addValue(null).build();
      ObjectMapper mapper =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema).withDropNullsOnWrite(null),
              RowJsonDeserializer.forSchema(schema));

      assertThat(mapper.writeValueAsString(row), jsonStringLike("{\"f_str\": null}"));
    }

    @Test
    public void testSkipsUnknownNestedObjectsAndArrays() throws Exception {
      Schema schema = Schema.builder().addInt32Field("f_int").build();
      ObjectMapper mapper = newObjectMapperWith(RowJsonDeserializer.forSchema(schema));

      String json =
          "{\"unknown_obj\": {\"a\": [1, 2, {\"b\": true}]}, "
              + "\"unknown_arr\": [{\"x\": \"y\"}, [3, 4]], "
              + "\"f_int\": 7}";
      Row parsed = mapper.readValue(json, Row.class);
      assertThat(parsed, equalTo(Row.withSchema(schema).addValue(7).build()));
    }

    @Test
    public void testDuplicateKeysLastValueWins() throws Exception {
      Schema schema = Schema.builder().addInt32Field("f_int").build();
      ObjectMapper mapper = newObjectMapperWith(RowJsonDeserializer.forSchema(schema));

      Row parsed = mapper.readValue("{\"f_int\": 1, \"f_int\": 2}", Row.class);
      assertThat(parsed, equalTo(Row.withSchema(schema).addValue(2).build()));
    }

    @Test
    public void testHighPrecisionDoubleAndDecimalLiterals() throws Exception {
      Schema schema =
          Schema.builder()
              .addDoubleField("f_d1")
              .addDoubleField("f_d2")
              .addDoubleField("f_d3")
              .addDoubleField("f_d4")
              .addDecimalField("f_dec")
              .build();
      ObjectMapper mapper = newObjectMapperWith(RowJsonDeserializer.forSchema(schema));

      String json =
          "{\"f_d1\": 0.33333333333333331, "
              + "\"f_d2\": 3.14159265358979323846, "
              + "\"f_d3\": 1.0000000000000001, "
              + "\"f_d4\": 1e-325, "
              + "\"f_dec\": 12345678901234567890.12345678901234567890}";
      Row parsed = mapper.readValue(json, Row.class);
      assertThat(
          parsed,
          equalTo(
              Row.withSchema(schema)
                  .addValues(
                      Double.parseDouble("0.33333333333333331"),
                      Double.parseDouble("3.14159265358979323846"),
                      Double.parseDouble("1.0000000000000001"),
                      0.0d,
                      new BigDecimal("12345678901234567890.12345678901234567890"))
                  .build()));

      ObjectMapper bigDecimalMapper =
          newObjectMapperWith(RowJsonDeserializer.forSchema(schema))
              .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
      assertThrows(
          UnsupportedRowJsonException.class, () -> bigDecimalMapper.readValue(json, Row.class));
    }

    @Test
    public void testExactLargeLongToDouble() throws Exception {
      Schema schema = Schema.builder().addDoubleField("f_min").addDoubleField("f_pow60").build();
      ObjectMapper mapper = newObjectMapperWith(RowJsonDeserializer.forSchema(schema));

      long pow60 = 1L << 60;
      String json = "{\"f_min\": " + Long.MIN_VALUE + ", \"f_pow60\": " + pow60 + "}";
      Row parsed = mapper.readValue(json, Row.class);
      assertThat(
          parsed,
          equalTo(
              Row.withSchema(schema).addValues((double) Long.MIN_VALUE, (double) pow60).build()));
    }

    @Test
    public void testTreeToValueWithWidenedNumericNodes() throws Exception {
      Schema schema =
          Schema.builder()
              .addByteField("f_byte")
              .addInt16Field("f_short")
              .addInt32Field("f_int")
              .addInt64Field("f_long")
              .addFloatField("f_float")
              .addDoubleField("f_double")
              .addDoubleField("f_double_dec")
              .build();
      ObjectMapper mapper = newObjectMapperWith(RowJsonDeserializer.forSchema(schema));

      ObjectNode node = mapper.createObjectNode();
      node.set("f_byte", LongNode.valueOf(12L));
      node.set("f_short", BigIntegerNode.valueOf(BigInteger.valueOf(123)));
      node.set("f_int", LongNode.valueOf(456L));
      node.set("f_long", BigIntegerNode.valueOf(BigInteger.valueOf(789L)));
      node.set("f_float", LongNode.valueOf(42L));
      node.set("f_double", BigIntegerNode.valueOf(BigInteger.valueOf(1L << 60)));
      node.set("f_double_dec", DecimalNode.valueOf(new BigDecimal("12.5")));

      Row parsed = mapper.treeToValue(node, Row.class);
      assertThat(
          parsed,
          equalTo(
              Row.withSchema(schema)
                  .addValues((byte) 12, (short) 123, 456, 789L, 42.0f, (double) (1L << 60), 12.5d)
                  .build()));

      ObjectNode inexactDecimal = node.deepCopy();
      inexactDecimal.set(
          "f_double_dec", DecimalNode.valueOf(new BigDecimal("0.33333333333333331")));
      assertThrows(
          UnsupportedRowJsonException.class, () -> mapper.treeToValue(inexactDecimal, Row.class));
    }

    @Test
    public void testSqlDateTimeInvalidValuesThrow() {
      Schema dateSchema = Schema.builder().addLogicalTypeField("f_date", SqlTypes.DATE).build();
      ObjectMapper dateMapper = newObjectMapperWith(RowJsonDeserializer.forSchema(dateSchema));
      assertThrows(
          UnsupportedRowJsonException.class,
          () -> dateMapper.readValue("{\"f_date\": \"not-a-date\"}", Row.class));
      assertThrows(
          UnsupportedRowJsonException.class,
          () -> dateMapper.readValue("{\"f_date\": 12345}", Row.class));

      Schema timeSchema = Schema.builder().addLogicalTypeField("f_time", SqlTypes.TIME).build();
      ObjectMapper timeMapper = newObjectMapperWith(RowJsonDeserializer.forSchema(timeSchema));
      assertThrows(
          UnsupportedRowJsonException.class,
          () -> timeMapper.readValue("{\"f_time\": \"not-a-time\"}", Row.class));
      assertThrows(
          UnsupportedRowJsonException.class,
          () -> timeMapper.readValue("{\"f_time\": 12345}", Row.class));

      Schema dtSchema = Schema.builder().addLogicalTypeField("f_dt", SqlTypes.DATETIME).build();
      ObjectMapper dtMapper = newObjectMapperWith(RowJsonDeserializer.forSchema(dtSchema));
      assertThrows(
          UnsupportedRowJsonException.class,
          () -> dtMapper.readValue("{\"f_dt\": \"not-a-datetime\"}", Row.class));
      assertThrows(
          UnsupportedRowJsonException.class,
          () -> dtMapper.readValue("{\"f_dt\": 12345}", Row.class));
    }

    @Test
    public void testIsoDateTimeFastPathMatchesJoda() throws Exception {
      String[] timestamps = {
        "0001-01-01T00:00:00Z",
        "1900-02-28T23:59:59Z",
        "1969-12-31T23:59:59.000Z",
        "1969-12-31T23:59:59.001Z",
        "1969-12-31T23:59:59.999Z",
        "1970-01-01T00:00:00Z",
        "1970-01-01T00:00:00.000+01:00",
        "1970-01-01T00:00:00.000-01:00",
        "2000-02-29T12:34:56.7Z",
        "2000-02-29T12:34:56.78Z",
        "2024-02-29T23:59:59.987654321Z",
        "2026-12-09 23:15:35.123+05:30",
        "2026-12-09T23:15:35-0800",
        "2026-12-09T23:15:35+0000",
        "2026-12-09T00:00:00+00:00",
        "2026-12-09T00:00:00-00:00",
        "2100-03-01T00:00:00Z",
        "9999-12-31T23:59:59.999Z",
        // Fallback paths (handled by Joda DateTime.parse)
        "0000-01-01T00:00:00Z",
        "2021-11-18T08:45:38+02",
        "2021-11-18T08:45:38,450Z",
        "2021-11-18T08:45:38",
      };

      Schema schema = schemaWithField("f_dt", FieldType.DATETIME);
      ObjectMapper mapper = RowJsonUtils.newObjectMapperWith(RowJsonDeserializer.forSchema(schema));
      for (String ts : timestamps) {
        String normalized = ts.replace(' ', 'T');
        Instant expected = DateTime.parse(normalized).toInstant();
        Row parsed = mapper.readValue(jsonObjectWith("f_dt", quoted(ts)), Row.class);
        assertThat("Mismatch for timestamp: " + ts, parsed.getValue("f_dt"), equalTo(expected));
        assertThat(
            "Row equality mismatch for timestamp: " + ts,
            parsed,
            equalTo(Row.withSchema(schema).addValues(expected).build()));
      }
    }

    @Test
    public void testIsoDateTimeInvalidTimestampsRejected() {
      String[] invalidTimestamps = {
        "2023-02-29T00:00:00Z", // non-leap year
        "1900-02-29T00:00:00Z", // century non-leap year
        "2023-13-01T00:00:00Z", // invalid month
        "2023-01-32T00:00:00Z", // invalid day
        "2023-01-01T25:00:00Z", // invalid hour
        "2023-01-01T00:60:00Z", // invalid minute
        "2023-01-01T00:00:60Z", // invalid second
        "2023-01-01T00:00:00.Z", // empty fraction
        "2021-11-18T08:45:38.1234567890Z", // >9 fractional digits rejected by Joda
        "2023-01-01T00:00:00+25:00", // invalid tz offset
        "not-a-timestamp",
      };

      Schema schema = schemaWithField("f_dt", FieldType.DATETIME);
      ObjectMapper mapper = RowJsonUtils.newObjectMapperWith(RowJsonDeserializer.forSchema(schema));
      for (String ts : invalidTimestamps) {
        try {
          mapper.readValue(jsonObjectWith("f_dt", quoted(ts)), Row.class);
          throw new AssertionError("Expected UnsupportedRowJsonException for invalid ts: " + ts);
        } catch (UnsupportedRowJsonException expected) {
          assertThat(expected.getMessage(), stringContainsInOrder(Arrays.asList("f_dt")));
        } catch (IOException e) {
          throw new AssertionError("Unexpected IOException for invalid ts: " + ts, e);
        }
      }
    }

    @Test
    public void testEmptySchemaAndNullableCollectionsAndSqlLogicalTypes() throws Exception {
      Schema emptySchema = Schema.builder().build();
      Row emptyParsed =
          RowJsonUtils.newObjectMapperWith(RowJsonDeserializer.forSchema(emptySchema))
              .readValue("{}", Row.class);
      assertThat(emptyParsed, equalTo(Row.withSchema(emptySchema).build()));

      Schema complexSchema =
          Schema.builder()
              .addArrayField("f_arr", FieldType.STRING)
              .addMapField("f_map", FieldType.STRING, FieldType.INT32.withNullable(true))
              .addLogicalTypeField("f_date", SqlTypes.DATE)
              .addLogicalTypeField("f_time", SqlTypes.TIME)
              .addLogicalTypeField("f_ldt", SqlTypes.DATETIME)
              .build();

      String json =
          "{"
              + "\"f_arr\": [\"a\", \"b\"],"
              + "\"f_map\": {\"k1\": 1, \"k2\": null},"
              + "\"f_date\": \"2024-02-29\","
              + "\"f_time\": \"12:34:56\","
              + "\"f_ldt\": \"2024-02-29T12:34:56\""
              + "}";

      Map<String, Integer> expectedMap = new HashMap<>();
      expectedMap.put("k1", 1);
      expectedMap.put("k2", null);
      Row expected =
          Row.withSchema(complexSchema)
              .addValues(
                  Arrays.asList("a", "b"),
                  expectedMap,
                  LocalDate.of(2024, 2, 29),
                  LocalTime.of(12, 34, 56),
                  LocalDateTime.of(2024, 2, 29, 12, 34, 56))
              .build();

      Row parsed =
          RowJsonUtils.newObjectMapperWith(RowJsonDeserializer.forSchema(complexSchema))
              .readValue(json, Row.class);
      assertThat(parsed, equalTo(expected));
    }

    @Test
    public void testLogicalTypeValidationPreservedWithAttachValues() throws Exception {
      Schema schema =
          Schema.builder().addLogicalTypeField("f_varstr", VariableString.of(5)).build();
      ObjectMapper mapper = RowJsonUtils.newObjectMapperWith(RowJsonDeserializer.forSchema(schema));

      thrown.expect(IllegalArgumentException.class);
      mapper.readValue("{\"f_varstr\": \"toolong\"}", Row.class);
    }

    @Test
    public void testRootNonObjectAndDirectNullRejected() throws Exception {
      Schema schema = Schema.builder().addStringField("f_str").build();
      RowJsonDeserializer deserializer = RowJsonDeserializer.forSchema(schema);
      ObjectMapper mapper = RowJsonUtils.newObjectMapperWith(deserializer);

      try {
        mapper.readValue("[1, 2]", Row.class);
        throw new AssertionError("Expected UnsupportedRowJsonException for array root");
      } catch (UnsupportedRowJsonException expected) {
        assertThat(
            expected.getMessage(),
            stringContainsInOrder(Arrays.asList("Expected JSON object for field 'root'")));
      }

      thrown.expect(UnsupportedRowJsonException.class);
      thrown.expectMessage("Non-nullable field 'root' has value null");
      try (com.fasterxml.jackson.core.JsonParser jp = mapper.getFactory().createParser("null")) {
        jp.setCodec(mapper);
        deserializer.deserialize(jp, null);
      }
    }

    @Test
    public void testFastDoubleParserEdgeValues() throws Exception {
      Schema schema = schemaWithField("f_double", FieldType.DOUBLE);
      ObjectMapper mapper = RowJsonUtils.newObjectMapperWith(RowJsonDeserializer.forSchema(schema));
      String[] rawDoubles = {
        "0.0",
        "-0.0",
        "0.1",
        "0.30000000000000004",
        "4.9E-324",
        "2.2250738585072014E-308",
        "1.7976931348623157E308",
        "-1.7976931348623157E308",
        "9007199254740992",
      };
      for (String raw : rawDoubles) {
        Row parsed = mapper.readValue(jsonObjectWith("f_double", raw), Row.class);
        assertThat(
            "Double mismatch for: " + raw,
            parsed.getDouble("f_double"),
            equalTo(Double.parseDouble(raw)));
      }
    }

    @Test
    public void testDeserializerSerializable() throws Exception {
      Schema schema =
          Schema.builder()
              .addStringField("f_str")
              .addDateTimeField("f_dt")
              .addNullableField("f_opt", FieldType.INT64)
              .build();
      RowJsonDeserializer original =
          RowJsonDeserializer.forSchema(schema).withNullBehavior(NullBehavior.REQUIRE_MISSING);
      RowJsonDeserializer cloned = SerializableUtils.clone(original);

      Row parsed =
          RowJsonUtils.newObjectMapperWith(cloned)
              .readValue("{\"f_str\":\"ok\",\"f_dt\":\"2026-12-09T23:15:35.123Z\"}", Row.class);
      assertThat(
          parsed,
          equalTo(
              Row.withSchema(schema)
                  .addValues("ok", DateTime.parse("2026-12-09T23:15:35.123Z").toInstant(), null)
                  .build()));
    }

    private void testUnsupportedConversion(FieldType fieldType, String jsonFieldValue)
        throws Exception {

      String fieldName = "f_" + fieldType.getTypeName().name().toLowerCase();

      Schema schema = schemaWithField(fieldName, fieldType);
      ObjectMapper jsonParser =
          newObjectMapperWith(
              RowJsonSerializer.forSchema(schema), RowJsonDeserializer.forSchema(schema));

      thrown.expectMessage(fieldName);
      thrown.expectCause(unsupportedWithMessage(jsonFieldValue, "out of range"));

      jsonParser.readValue(jsonObjectWith(fieldName, jsonFieldValue), Row.class);
    }
  }

  private static String quoted(String string) {
    return "\"" + string + "\"";
  }

  private static Schema schemaWithField(String fieldName, FieldType fieldType) {
    return Schema.builder().addField(fieldName, fieldType).build();
  }

  private static String jsonObjectWith(String fieldName, String fieldValue) {
    return "{\n" + "\"" + fieldName + "\" : " + fieldValue + "\n" + "}";
  }

  private static Matcher<UnsupportedRowJsonException> unsupportedWithMessage(String... message) {
    return allOf(
        Matchers.isA(UnsupportedRowJsonException.class),
        hasProperty("message", stringContainsInOrder(Arrays.asList(message))));
  }

  private static ObjectMapper newObjectMapperWith(
      RowJsonSerializer ser, RowJsonDeserializer deser) {
    SimpleModule simpleModule = new SimpleModule("rowSerializationTesModule");
    simpleModule.addSerializer(Row.class, ser);
    simpleModule.addDeserializer(Row.class, deser);
    ObjectMapper objectMapper = new ObjectMapper();
    objectMapper.registerModule(simpleModule);
    return objectMapper;
  }

  private static ObjectMapper newObjectMapperWith(RowJsonDeserializer deser) {
    SimpleModule simpleModule = new SimpleModule("rowSerializationTesModule");
    simpleModule.addDeserializer(Row.class, deser);
    ObjectMapper objectMapper = new ObjectMapper();
    objectMapper.registerModule(simpleModule);
    return objectMapper;
  }
}
