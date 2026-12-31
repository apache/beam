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

import static org.apache.beam.sdk.io.iceberg.IcebergUtils.TypeAndMaxId;
import static org.apache.beam.sdk.io.iceberg.IcebergUtils.beamFieldTypeToIcebergFieldType;
import static org.apache.beam.sdk.io.iceberg.IcebergUtils.parseTableIdentifier;
import static org.apache.beam.sdk.io.iceberg.IcebergUtils.tableIdentifierToString;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType;
import org.apache.beam.sdk.schemas.logicaltypes.FixedPrecisionNumeric;
import org.apache.beam.sdk.schemas.logicaltypes.FixedString;
import org.apache.beam.sdk.schemas.logicaltypes.Geography;
import org.apache.beam.sdk.schemas.logicaltypes.Geometry;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NullType;
import org.apache.beam.sdk.schemas.logicaltypes.SchemaLogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.VariableBytes;
import org.apache.beam.sdk.schemas.logicaltypes.VariableString;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.Row;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.UUIDUtil;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test class for {@link IcebergUtils}. */
@RunWith(Enclosed.class)
public class IcebergUtilsTest {
  private static final Schema.FieldType TIMESTAMP_NANOS =
      Schema.FieldType.logicalType(Timestamp.NANOS);
  private static final Schema.FieldType DATETIME_NANOS =
      Schema.FieldType.logicalType(org.apache.beam.sdk.schemas.logicaltypes.DateTime.NANOS);

  @RunWith(JUnit4.class)
  public static class TableIdentifierTests {

    @Test
    public void parseTableIdentifierParsesJson() {
      TableIdentifier identifier =
          parseTableIdentifier(
              " {\"namespace\": [\"dogs\", \"owners.and.handlers\"],"
                  + " \"name\": \"food.with.dots\"}");

      assertArrayEquals(
          new String[] {"dogs", "owners.and.handlers"}, identifier.namespace().levels());
      assertEquals("food.with.dots", identifier.name());
    }

    @Test
    public void parseTableIdentifierParsesLegacyDottedString() {
      TableIdentifier identifier = parseTableIdentifier("dogs.owners.and.handlers.food");

      assertArrayEquals(
          new String[] {"dogs", "owners", "and", "handlers"}, identifier.namespace().levels());
      assertEquals("food", identifier.name());
    }

    @Test
    public void tableIdentifierToStringRoundTripsSpecialCharacters() {
      TableIdentifier expected =
          TableIdentifier.of("dogs", "owners.and.handlers", "food.with.dots");

      assertEquals(expected, parseTableIdentifier(tableIdentifierToString(expected)));
    }

    @Test
    public void tableIdentifierToStringUsesLegacyFormWhenUnambiguous() {
      assertEquals("dogs.food", tableIdentifierToString(TableIdentifier.of("dogs", "food")));
    }

    @Test
    public void tableIdentifierToStringUsesJsonForLegacyStringsThatLookLikeJson() {
      TableIdentifier expected = TableIdentifier.of("{dogs}", "{food}");

      assertEquals(expected, parseTableIdentifier(tableIdentifierToString(expected)));
    }

    @Test
    public void tableIdentifierToStringDoesNotUseJsonForPartialJsonLikeStrings() {
      TableIdentifier expected = TableIdentifier.of("{dogs}", "food");

      assertEquals("{dogs}.food", tableIdentifierToString(expected));
      assertEquals(expected, parseTableIdentifier(tableIdentifierToString(expected)));
    }

    @Test
    public void parseTableIdentifierRejectsInvalidJsonIdentifier() {
      assertThrows(
          IllegalArgumentException.class, () -> parseTableIdentifier("{\"table_name\":\"food\"}"));
    }
  }

  @RunWith(JUnit4.class)
  public static class RowToRecordTests {
    /**
     * Checks a value that when converted to Iceberg type is the same value when interpreted in
     * Java.
     */
    private void checkRowValueToRecordValue(
        Schema.FieldType sourceType, Type destType, Object value) {
      checkRowValueToRecordValue(sourceType, value, destType, value);
    }

    private void checkRowValueToRecordValue(
        Schema.FieldType sourceType, Object sourceValue, Type destType, Object destValue) {
      Schema beamSchema = Schema.of(Schema.Field.of("v", sourceType));
      Row row = Row.withSchema(beamSchema).addValues(sourceValue).build();

      org.apache.iceberg.Schema icebergSchema =
          new org.apache.iceberg.Schema(required(0, "v", destType));
      Record record = IcebergUtils.beamRowToIcebergRecord(icebergSchema, row);

      assertThat(record.getField("v"), equalTo(destValue));
    }

    private Record toIcebergRecord(Type destType, String sourceValue) {
      Schema beamSchema = Schema.of(Schema.Field.of("v", Schema.FieldType.STRING));
      Row row = Row.withSchema(beamSchema).addValues(sourceValue).build();
      return IcebergUtils.beamRowToIcebergRecord(
          new org.apache.iceberg.Schema(required(0, "v", destType)), row);
    }

    @Test
    public void testBoolean() {
      checkRowValueToRecordValue(Schema.FieldType.BOOLEAN, Types.BooleanType.get(), true);
      checkRowValueToRecordValue(Schema.FieldType.BOOLEAN, Types.BooleanType.get(), false);
    }

    @Test
    public void testInteger() {
      checkRowValueToRecordValue(Schema.FieldType.INT32, Types.IntegerType.get(), -13);
      checkRowValueToRecordValue(Schema.FieldType.INT32, Types.IntegerType.get(), 42);
      checkRowValueToRecordValue(Schema.FieldType.INT32, Types.IntegerType.get(), 0);
    }

    @Test
    public void testLong() {
      checkRowValueToRecordValue(Schema.FieldType.INT64, Types.LongType.get(), 13L);
      checkRowValueToRecordValue(Schema.FieldType.INT64, Types.LongType.get(), 42L);
    }

    @Test
    public void testFloat() {
      checkRowValueToRecordValue(Schema.FieldType.FLOAT, Types.FloatType.get(), 3.14159f);
      checkRowValueToRecordValue(Schema.FieldType.FLOAT, Types.FloatType.get(), 42.0f);
    }

    @Test
    public void testDouble() {
      checkRowValueToRecordValue(Schema.FieldType.DOUBLE, Types.DoubleType.get(), 3.14159);
    }

    @Test
    public void testDate() {
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(SqlTypes.DATE),
          Types.DateType.get(),
          DateTimeUtil.dateFromDays(12345));
    }

    @Test
    public void testTime() {
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(SqlTypes.TIME),
          Types.TimeType.get(),
          DateTimeUtil.timeFromMicros(12345678L));
    }

    @Test
    public void testTimestamp() {
      // SqlTypes.DATETIME
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          Types.TimestampType.withoutZone(),
          DateTimeUtil.timestampFromMicros(123456789L));

      // Schema.FieldType.DATETIME
      DateTime dateTime =
          new DateTime().withDate(1979, 03, 14).withTime(1, 2, 3, 4).withZone(DateTimeZone.UTC);
      checkRowValueToRecordValue(
          Schema.FieldType.DATETIME,
          dateTime,
          Types.TimestampType.withoutZone(),
          DateTimeUtil.timestampFromMicros(dateTime.getMillis() * 1000L));

      // Schema.FieldType.INT64
      long micros = 1234567890L;
      checkRowValueToRecordValue(
          Schema.FieldType.INT64,
          micros,
          Types.TimestampType.withoutZone(),
          DateTimeUtil.timestampFromMicros(micros));

      // Schema.FieldType.STRING
      String val = "2024-10-08T13:18:20.053";
      LocalDateTime localDateTime = LocalDateTime.of(2024, 10, 8, 13, 18, 20, 53_000_000);
      checkRowValueToRecordValue(
          Schema.FieldType.STRING, val, Types.TimestampType.withoutZone(), localDateTime);

      // Schema.FieldType.STRING, with a space separating date and time
      checkRowValueToRecordValue(
          Schema.FieldType.STRING,
          "2024-10-08 13:18:20.053",
          Types.TimestampType.withoutZone(),
          localDateTime);

      // Timestamp.MICROS, too far out for a long of nanos
      LocalDateTime farOut = LocalDateTime.parse("9999-12-31T23:59:59.123456");
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(Timestamp.MICROS),
          farOut.toInstant(ZoneOffset.UTC),
          Types.TimestampType.withoutZone(),
          farOut);
    }

    @Test
    public void testTimestampWithZone() {
      String val = "2024-10-08T13:18:20.053+03:27";
      DateTime dateTime = DateTime.parse(val);
      OffsetDateTime offsetDateTime = OffsetDateTime.parse(val);
      LocalDateTime localDateTime =
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
      // Timestamp.MICROS
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(Timestamp.MICROS),
          offsetDateTime.toInstant(),
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));

      // Timestamp.MICROS, too far out for a long of nanos
      for (String farOut :
          Arrays.asList(
              "9999-12-31T23:59:59.123456Z", "9999-12-31T23:59:59Z", "0001-01-01T00:00:00Z")) {
        checkRowValueToRecordValue(
            Schema.FieldType.logicalType(Timestamp.MICROS),
            OffsetDateTime.parse(farOut).toInstant(),
            Types.TimestampType.withZone(),
            OffsetDateTime.parse(farOut));
      }

      // SqlTypes.DATETIME
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          localDateTime,
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));

      // Schema.FieldType.DATETIME
      checkRowValueToRecordValue(
          Schema.FieldType.DATETIME,
          dateTime,
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));

      // Schema.FieldType.INT64
      checkRowValueToRecordValue(
          Schema.FieldType.INT64,
          DateTimeUtil.microsFromTimestamptz(offsetDateTime),
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));

      // Schema.FieldType.STRING
      checkRowValueToRecordValue(
          Schema.FieldType.STRING,
          val,
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));

      // Schema.FieldType.STRING, with a space separating date and time
      checkRowValueToRecordValue(
          Schema.FieldType.STRING,
          "2024-10-08 13:18:20.053+03:27",
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));
      checkRowValueToRecordValue(
          Schema.FieldType.STRING,
          "2024-10-08 09:51:20.053Z",
          Types.TimestampType.withZone(),
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));

      // Schema.FieldType.STRING, with a zone ID or an offset after a space
      for (String zoned :
          Arrays.asList(
              "2024-10-08 09:51:20.053 UTC",
              "2024-10-08T09:51:20.053 UTC",
              "2024-10-08 05:51:20.053 America/New_York",
              "2024-10-08 13:18:20.053 +03:27",
              "2024-10-08 09:51:20.053 Z")) {
        checkRowValueToRecordValue(
            Schema.FieldType.STRING,
            zoned,
            Types.TimestampType.withZone(),
            offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC));
      }
    }

    @Test
    public void testTimestampWithZoneStringWithoutExactlyOneOffsetOrZoneId() {
      for (String val :
          Arrays.asList(
              "2024-10-08T09:51:20.053",
              "2024-10-08 09:51:20.053",
              "2024-10-08 09:51:20.053Z UTC",
              "2024-10-08 13:18:20.053+03:27 America/New_York",
              "2024-10-08T13:18:20.053+03:27 UTC")) {
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withZone(), val));
      }
    }

    @Test
    public void testTimestampWithZoneStringAtDaylightSavingTransition() {
      // 02:30 does not exist in New York on 2024-03-10 and is shifted forward to 03:30 EDT.
      checkRowValueToRecordValue(
          Schema.FieldType.STRING,
          "2024-03-10 02:30:00 America/New_York",
          Types.TimestampType.withZone(),
          OffsetDateTime.of(2024, 3, 10, 7, 30, 0, 0, ZoneOffset.UTC));
      // 01:30 occurs twice in New York on 2024-11-03 and resolves to the earlier offset, EDT.
      checkRowValueToRecordValue(
          Schema.FieldType.STRING,
          "2024-11-03 01:30:00 America/New_York",
          Types.TimestampType.withZone(),
          OffsetDateTime.of(2024, 11, 3, 5, 30, 0, 0, ZoneOffset.UTC));
    }

    @Test
    public void testTimestampWithZoneStringWithInvalidZone() {
      for (String val :
          Arrays.asList(
              "2024-10-08 09:51:20.053 ",
              "2024-10-08 09:51:20.053UTC",
              "2024-10-08 09:51:20.053 utc",
              "2024-10-08 09:51:20.053 Mars/Olympus",
              "2024-10-08 09:51:20.053[UTC]")) {
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withZone(), val));
      }
    }

    @Test
    public void testTimestampNanos() {
      OffsetDateTime nanos = OffsetDateTime.parse("2024-10-08T13:18:20.123456789Z");
      LocalDateTime localNanos = nanos.toLocalDateTime();
      Type timestamptzNs = Types.TimestampNanoType.withZone();
      Type timestampNs = Types.TimestampNanoType.withoutZone();

      // either nanos type keeps every digit, in either column
      checkRowValueToRecordValue(TIMESTAMP_NANOS, nanos.toInstant(), timestamptzNs, nanos);
      checkRowValueToRecordValue(TIMESTAMP_NANOS, nanos.toInstant(), timestampNs, localNanos);
      checkRowValueToRecordValue(DATETIME_NANOS, localNanos, timestampNs, localNanos);
      checkRowValueToRecordValue(DATETIME_NANOS, localNanos, timestamptzNs, nanos);
      checkRowValueToRecordValue(
          Schema.FieldType.STRING, "2024-10-08T13:18:20.123456789", timestampNs, localNanos);

      // a micros type
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          localNanos.withNano(123_456_000),
          timestamptzNs,
          nanos.withNano(123_456_000));

      // INT64 means micros, which a nanos column doesn't take
      UnsupportedOperationException int64 =
          assertThrows(
              UnsupportedOperationException.class,
              () -> checkRowValueToRecordValue(Schema.FieldType.INT64, 1L, timestampNs, null));
      assertEquals(
          "Cannot write field 'v': INT64 values are not supported for Iceberg type timestamp_ns. "
              + "Use a timestamp type such as Timestamp.NANOS.",
          int64.getMessage());

      // a value outside the nanos range fails instead of wrapping, also inside a list
      Instant max = Instant.parse("2262-04-11T23:47:16.854775807Z");
      Instant min = Instant.parse("1677-09-21T00:12:43.145224192Z");
      checkRowValueToRecordValue(TIMESTAMP_NANOS, max, timestamptzNs, max.atOffset(ZoneOffset.UTC));
      checkRowValueToRecordValue(TIMESTAMP_NANOS, min, timestamptzNs, min.atOffset(ZoneOffset.UTC));
      IllegalArgumentException outOfRange =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  checkRowValueToRecordValue(
                      TIMESTAMP_NANOS, max.plusNanos(1), timestamptzNs, null));
      assertEquals(
          "Cannot write field 'v': 2262-04-11T23:47:16.854775808Z is outside the range of Iceberg"
              + " type timestamptz_ns, 1677-09-21T00:12:43.145224192Z to"
              + " 2262-04-11T23:47:16.854775807Z.",
          outOfRange.getMessage());
      assertThrows(
          IllegalArgumentException.class,
          () ->
              checkRowValueToRecordValue(
                  Schema.FieldType.array(DATETIME_NANOS),
                  Arrays.asList(LocalDateTime.ofInstant(min.minusNanos(1), ZoneOffset.UTC)),
                  Types.ListType.ofRequired(1, timestampNs),
                  null));
      assertThrows(
          IllegalArgumentException.class,
          () ->
              checkRowValueToRecordValue(
                  Schema.FieldType.STRING,
                  "2262-04-11T23:47:16.854775808 UTC",
                  timestamptzNs,
                  null));
    }

    @Test
    public void testTimestampStringWithInvalidSeparator() {
      for (String val :
          Arrays.asList(
              "2024-10-08 T13:18:20.053", "2024-10-0813:18:20.053", "2024-10-08  13:18:20.053")) {
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withoutZone(), val));
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withZone(), val + "Z"));
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withZone(), val + " UTC"));
      }
    }

    @Test
    public void testTimestampStringWithInvalidDate() {
      for (String val :
          Arrays.asList(
              "2023-02-29T13:18:20",
              "2023-02-29 13:18:20",
              "2024-04-31T13:18:20",
              "2024-04-31 13:18:20")) {
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withoutZone(), val));
        assertThrows(
            DateTimeParseException.class,
            () -> toIcebergRecord(Types.TimestampType.withZone(), val + "Z"));
      }
    }

    @Test
    public void testFixed() {
      byte[] bytes = new byte[] {1, 2, 3, 4};
      checkRowValueToRecordValue(Schema.FieldType.BYTES, bytes, Types.FixedType.ofLength(4), bytes);
    }

    @Test
    public void testBinary() {
      byte[] bytes = new byte[] {1, 2, 3, 4};
      checkRowValueToRecordValue(
          Schema.FieldType.BYTES, bytes, Types.BinaryType.get(), ByteBuffer.wrap(bytes));
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(Geometry.of()),
          bytes,
          Types.GeometryType.crs84(),
          ByteBuffer.wrap(bytes));
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(Geography.of()),
          bytes,
          Types.GeographyType.crs84(),
          ByteBuffer.wrap(bytes));
    }

    @Test
    public void testUuid() {
      UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
      checkRowValueToRecordValue(
          Schema.FieldType.BYTES, UUIDUtil.convert(uuid), Types.UUIDType.get(), uuid);
      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(SqlTypes.UUID), Types.UUIDType.get(), uuid);
    }

    @Test
    public void testDecimal() {
      BigDecimal num = BigDecimal.valueOf(123.456);

      checkRowValueToRecordValue(Schema.FieldType.DECIMAL, Types.DecimalType.of(6, 3), num);
    }

    @Test
    public void testEnumeration() {
      EnumerationType enumType = EnumerationType.create("ONE", "TWO", "THREE");

      checkRowValueToRecordValue(
          Schema.FieldType.logicalType(enumType),
          enumType.valueOf("TWO"),
          Types.StringType.get(),
          "TWO");
    }

    @Test
    public void testUnknown() {
      // an unknown column only holds null, so a value fails instead of being dropped
      Schema beamSchema = Schema.of(Schema.Field.nullable("v", Schema.FieldType.STRING));
      org.apache.iceberg.Schema icebergSchema =
          new org.apache.iceberg.Schema(optional(1, "v", Types.UnknownType.get()));
      Row row = Row.withSchema(beamSchema).addValue("abc").build();
      UnsupportedOperationException e =
          assertThrows(
              UnsupportedOperationException.class,
              () -> IcebergUtils.beamRowToIcebergRecord(icebergSchema, row));
      assertEquals(
          "Cannot write field 'v': Iceberg type unknown is not supported.", e.getMessage());

      // a null value stays null
      Row nullRow = Row.withSchema(beamSchema).addValue(null).build();
      assertNull(IcebergUtils.beamRowToIcebergRecord(icebergSchema, nullRow).getField("v"));

      // the column maps to a nullable NullType field and back, also inside a list or a map
      Schema.FieldType nullType = Schema.FieldType.logicalType(new NullType()).withNullable(true);
      Schema nullTypeSchema =
          Schema.builder()
              .addNullableField("v", nullType)
              .addNullableField("l", Schema.FieldType.array(nullType))
              .addNullableField("m", Schema.FieldType.map(Schema.FieldType.STRING, nullType))
              .build();
      org.apache.iceberg.Schema unknownSchema =
          new org.apache.iceberg.Schema(
              optional(1, "v", Types.UnknownType.get()),
              optional(2, "l", Types.ListType.ofOptional(4, Types.UnknownType.get())),
              optional(
                  3,
                  "m",
                  Types.MapType.ofOptional(5, 6, Types.StringType.get(), Types.UnknownType.get())));
      assertEquals(nullTypeSchema, IcebergUtils.icebergSchemaToBeamSchema(unknownSchema));
      assertEquals(
          unknownSchema.asStruct(),
          IcebergUtils.beamSchemaToIcebergSchema(nullTypeSchema).asStruct());
    }

    @Test
    public void testStruct() {
      Schema schema = Schema.builder().addStringField("nested_str").build();
      Row beamRow = Row.withSchema(schema).addValue("str_value").build();

      Types.NestedField nestedFieldType = required(1, "nested_str", Types.StringType.get());
      GenericRecord icebergRow =
          GenericRecord.create(new org.apache.iceberg.Schema(nestedFieldType));
      icebergRow.setField("nested_str", "str_value");

      checkRowValueToRecordValue(
          Schema.FieldType.row(schema), beamRow, Types.StructType.of(nestedFieldType), icebergRow);
    }

    @Test
    public void testMap() {
      Map<String, Integer> map =
          ImmutableMap.<String, Integer>builder().put("a", 123).put("b", 456).put("c", 789).build();

      checkRowValueToRecordValue(
          Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32),
          Types.MapType.ofRequired(1, 2, Types.StringType.get(), Types.IntegerType.get()),
          map);

      // a null value stays null
      checkRowValueToRecordValue(
          Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.BYTES.withNullable(true)),
          Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.BinaryType.get()),
          Collections.singletonMap("a", null));
    }

    @Test
    public void testList() {
      List<String> list = Arrays.asList("abc", "xyz", "123", "foo", "bar");

      checkRowValueToRecordValue(
          Schema.FieldType.array(Schema.FieldType.STRING),
          Types.ListType.ofRequired(1, Types.StringType.get()),
          list);

      // a null element stays null
      checkRowValueToRecordValue(
          Schema.FieldType.array(Schema.FieldType.BYTES.withNullable(true)),
          Types.ListType.ofOptional(1, Types.BinaryType.get()),
          Collections.singletonList(null));
    }

    @Test
    public void testListOfRecords() {
      Record actual =
          IcebergUtils.beamRowToIcebergRecord(RECORD_LIST_ICEBERG_SCHEMA, ROW_LIST_OF_ROWS);
      assertEquals(RECORD_LIST_OF_RECORDS, actual);
    }

    @Test
    public void testIterableOfRecords() {
      Record actual =
          IcebergUtils.beamRowToIcebergRecord(RECORD_LIST_ICEBERG_SCHEMA, ROW_ITERABLE_OF_ROWS);
      assertEquals(RECORD_LIST_OF_RECORDS, actual);
    }

    @Test
    public void testMapOfRecords() {
      Record actual =
          IcebergUtils.beamRowToIcebergRecord(RECORD_MAP_ICEBERG_SCHEMA, ROW_MAP_OF_ROWS);
      assertEquals(RECORD_MAP_OF_RECORDS, actual);
    }

    @Test
    public void testNullListElementsOnWrite() {
      // written where the table's elements are optional, structs included
      Types.StructType struct = Types.StructType.of(required(3, "x", Types.StringType.get()));
      Schema.FieldType beamStruct =
          Schema.FieldType.row(Schema.builder().addStringField("x").build()).withNullable(true);
      checkRowValueToRecordValue(
          Schema.FieldType.array(beamStruct),
          Types.ListType.ofOptional(1, struct),
          Collections.singletonList(null));

      // refused, naming the field, where the table requires them
      Schema beamSchema =
          Schema.builder().addArrayField("l", Schema.FieldType.INT32.withNullable(true)).build();
      org.apache.iceberg.Schema icebergSchema =
          new org.apache.iceberg.Schema(
              required(1, "l", Types.ListType.ofRequired(2, Types.IntegerType.get())));
      Row row = Row.withSchema(beamSchema).addValue(Arrays.asList(1, null)).build();
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () -> IcebergUtils.beamRowToIcebergRecord(icebergSchema, row));
      assertThat(error.getMessage(), containsString("null list element in field 'l'"));
    }
  }

  @RunWith(JUnit4.class)
  public static class RecordToRowTests {
    private void checkRecordValueToRowValue(
        Type sourceType, Schema.FieldType destType, Object value) {
      checkRecordValueToRowValue(sourceType, value, destType, value);
    }

    private void checkRecordValueToRowValue(
        Type sourceType, Object sourceValue, Schema.FieldType destType, Object destValue) {
      Schema beamSchema = Schema.of(Schema.Field.of("v", destType));

      org.apache.iceberg.Schema icebergSchema =
          new org.apache.iceberg.Schema(required(0, "v", sourceType));
      Record record = GenericRecord.create(icebergSchema);
      record.setField("v", sourceValue);

      Row row = IcebergUtils.icebergRecordToBeamRow(beamSchema, record);

      assertThat(row.getValue("v"), equalTo(destValue));
    }

    @Test
    public void testBoolean() {
      checkRecordValueToRowValue(Types.BooleanType.get(), Schema.FieldType.BOOLEAN, true);
      checkRecordValueToRowValue(Types.BooleanType.get(), Schema.FieldType.BOOLEAN, false);
    }

    @Test
    public void testInteger() {
      checkRecordValueToRowValue(Types.IntegerType.get(), Schema.FieldType.INT32, -13);
      checkRecordValueToRowValue(Types.IntegerType.get(), Schema.FieldType.INT32, 42);
      checkRecordValueToRowValue(Types.IntegerType.get(), Schema.FieldType.INT32, 0);
    }

    @Test
    public void testLong() {
      checkRecordValueToRowValue(Types.LongType.get(), Schema.FieldType.INT64, 13L);
      checkRecordValueToRowValue(Types.LongType.get(), Schema.FieldType.INT64, 42L);
    }

    @Test
    public void testFloat() {
      checkRecordValueToRowValue(Types.FloatType.get(), Schema.FieldType.FLOAT, 3.14159f);
      checkRecordValueToRowValue(Types.FloatType.get(), Schema.FieldType.FLOAT, 42.0f);
    }

    @Test
    public void testDouble() {
      checkRecordValueToRowValue(Types.DoubleType.get(), Schema.FieldType.DOUBLE, 3.14159);
    }

    @Test
    public void testDate() {
      checkRecordValueToRowValue(
          Types.DateType.get(),
          Schema.FieldType.logicalType(SqlTypes.DATE),
          DateTimeUtil.dateFromDays(12345));

      // Rows skip Row.Builder's checks, so a value that isn't a date must still fail here.
      assertThrows(
          ClassCastException.class,
          () ->
              checkRecordValueToRowValue(
                  Types.ListType.ofRequired(1, Types.DateType.get()),
                  Schema.FieldType.array(Schema.FieldType.logicalType(SqlTypes.DATE)),
                  Arrays.asList(true)));
    }

    @Test
    public void testTime() {
      checkRecordValueToRowValue(
          Types.TimeType.get(),
          Schema.FieldType.logicalType(SqlTypes.TIME),
          DateTimeUtil.timeFromMicros(1234567L));
    }

    @Test
    public void testTimestamp() {
      // SqlTypes.DATETIME
      LocalDateTime localDateTime = DateTimeUtil.timestampFromMicros(123456789L);
      checkRecordValueToRowValue(
          Types.TimestampType.withoutZone(),
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          localDateTime);

      // SqlTypes.DATETIME inside a list
      checkRecordValueToRowValue(
          Types.ListType.ofRequired(1, Types.TimestampType.withoutZone()),
          Schema.FieldType.array(Schema.FieldType.logicalType(SqlTypes.DATETIME)),
          Arrays.asList(localDateTime));

      // Schema.FieldType.DATETIME
      DateTime dateTime =
          new DateTime().withDate(1979, 03, 14).withTime(1, 2, 3, 4).withZone(DateTimeZone.UTC);
      checkRecordValueToRowValue(
          Types.TimestampType.withoutZone(),
          dateTime.getMillis() * 1000L,
          Schema.FieldType.DATETIME,
          dateTime);
    }

    @Test
    public void testTimestampWithZone() {
      String timestamp = "2024-10-08T13:18:20.053+03:27";
      OffsetDateTime offsetDateTime = OffsetDateTime.parse(timestamp);
      LocalDateTime localDateTime =
          offsetDateTime.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();

      // Timestamp.MICROS
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          offsetDateTime,
          Schema.FieldType.logicalType(Timestamp.MICROS),
          offsetDateTime.toInstant());
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          DateTimeUtil.microsFromTimestamptz(offsetDateTime),
          Schema.FieldType.logicalType(Timestamp.MICROS),
          offsetDateTime.toInstant());
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          timestamp,
          Schema.FieldType.logicalType(Timestamp.MICROS),
          offsetDateTime.toInstant());

      // SqlTypes.DATETIME
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          offsetDateTime,
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          localDateTime);
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          localDateTime,
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          localDateTime);
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          DateTimeUtil.microsFromTimestamptz(offsetDateTime),
          Schema.FieldType.logicalType(SqlTypes.DATETIME),
          localDateTime);

      // Schema.FieldType.DATETIME
      DateTime dateTime = DateTime.parse(timestamp).withZone(DateTimeZone.UTC);
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(), offsetDateTime, Schema.FieldType.DATETIME, dateTime);
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(), localDateTime, Schema.FieldType.DATETIME, dateTime);
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(),
          DateTimeUtil.microsFromTimestamptz(offsetDateTime),
          Schema.FieldType.DATETIME,
          dateTime);
      checkRecordValueToRowValue(
          Types.TimestampType.withZone(), timestamp, Schema.FieldType.DATETIME, dateTime);
    }

    @Test
    public void testTimestampNanos() {
      OffsetDateTime nanos = OffsetDateTime.parse("2024-10-08T13:18:20.123456789Z");
      // a Long, such as an identity partition value or a key bound, is nanos too
      long nanosLong = DateTimeUtil.nanosFromTimestamptz(nanos);
      for (Object value : Arrays.asList(nanos, nanosLong)) {
        checkRecordValueToRowValue(
            Types.TimestampNanoType.withZone(), value, TIMESTAMP_NANOS, nanos.toInstant());
      }
      for (Object value : Arrays.asList(nanos.toLocalDateTime(), nanosLong)) {
        checkRecordValueToRowValue(
            Types.TimestampNanoType.withoutZone(), value, DATETIME_NANOS, nanos.toLocalDateTime());
      }
    }

    @Test
    public void testUpdateCompatibilityVersionGatesTimestamptzMapping() {
      org.apache.iceberg.Schema icebergSchema =
          new org.apache.iceberg.Schema(required(0, "ts", Types.TimestampType.withZone()));

      // A pinned, older update-compatibility version keeps the legacy DATETIME mapping on read.
      Schema pinnedOld = IcebergUtils.icebergSchemaToBeamSchema(icebergSchema, "2.50.0");
      assertEquals(Schema.FieldType.DATETIME, pinnedOld.getField("ts").getType());

      // An unset (null) or future update-compatibility version uses the new micros mapping.
      Schema unpinned = IcebergUtils.icebergSchemaToBeamSchema(icebergSchema, null);
      assertEquals(
          Schema.FieldType.logicalType(Timestamp.MICROS), unpinned.getField("ts").getType());
    }

    @Test
    public void testFixed() {
      byte[] bytes = new byte[] {1, 2, 3, 4};
      checkRecordValueToRowValue(Types.FixedType.ofLength(4), bytes, Schema.FieldType.BYTES, bytes);
    }

    @Test
    public void testBinary() {
      byte[] bytes = new byte[] {1, 2, 3, 4};
      checkRecordValueToRowValue(
          Types.BinaryType.get(), ByteBuffer.wrap(bytes), Schema.FieldType.BYTES, bytes);
      // geo values read only the buffer's remaining bytes
      byte[] padded = new byte[] {0, 1, 2, 3, 4, 0};
      checkRecordValueToRowValue(
          Types.GeometryType.crs84(),
          ByteBuffer.wrap(padded, 1, 4),
          Schema.FieldType.logicalType(Geometry.of()),
          bytes);
      checkRecordValueToRowValue(
          Types.GeographyType.crs84(),
          ByteBuffer.wrap(padded, 1, 4),
          Schema.FieldType.logicalType(Geography.of()),
          bytes);
      // a BYTES logical type gets its own Java type back
      SchemaLogicalType schemaType = new SchemaLogicalType();
      Schema schema = Schema.builder().addInt64Field("id").build();
      checkRecordValueToRowValue(
          Types.BinaryType.get(),
          ByteBuffer.wrap(schemaType.toBaseType(schema)),
          Schema.FieldType.logicalType(schemaType),
          schema);
    }

    @Test
    public void testUuid() {
      UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
      checkRecordValueToRowValue(
          Types.UUIDType.get(), uuid, Schema.FieldType.BYTES, UUIDUtil.convert(uuid));
    }

    @Test
    public void testNestedValuesRoundTrip() throws Exception {
      ByteBuffer binary = ByteBuffer.wrap(new byte[] {1, 2, 3});
      UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
      OffsetDateTime timestamptz = OffsetDateTime.parse("9999-12-31T23:59:59.123456Z");
      OffsetDateTime nanos = OffsetDateTime.parse("2024-10-08T13:18:20.123456789Z");
      Type binaryType = Types.BinaryType.get();
      Type uuidType = Types.UUIDType.get();
      Type timestamptzType = Types.TimestampType.withZone();
      Type timestampNsType = Types.TimestampNanoType.withoutZone();
      Type stringType = Types.StringType.get();
      Types.StructType structType = Types.StructType.of(required(1, "uuid", uuidType));
      Record struct = GenericRecord.create(structType).copy("uuid", uuid);

      Map<Type, Object> values =
          ImmutableMap.<Type, Object>builder()
              .put(Types.ListType.ofRequired(2, binaryType), Arrays.asList(binary))
              .put(Types.ListType.ofRequired(2, uuidType), Arrays.asList(uuid))
              .put(Types.ListType.ofRequired(2, timestamptzType), Arrays.asList(timestamptz))
              .put(
                  Types.MapType.ofRequired(2, 3, binaryType, binaryType),
                  ImmutableMap.of(binary, binary))
              .put(Types.MapType.ofRequired(2, 3, uuidType, uuidType), ImmutableMap.of(uuid, uuid))
              .put(
                  Types.MapType.ofRequired(2, 3, timestamptzType, timestamptzType),
                  ImmutableMap.of(timestamptz, timestamptz))
              .put(
                  Types.ListType.ofRequired(2, Types.TimestampNanoType.withZone()),
                  Arrays.asList(nanos))
              .put(
                  Types.MapType.ofRequired(2, 3, timestampNsType, timestampNsType),
                  ImmutableMap.of(nanos.toLocalDateTime(), nanos.toLocalDateTime()))
              .put(
                  Types.ListType.ofRequired(2, Types.GeometryType.of("EPSG:3857")),
                  Arrays.asList(binary))
              .put(
                  Types.MapType.ofRequired(2, 3, stringType, Types.GeographyType.crs84()),
                  ImmutableMap.of("a", binary))
              .put(
                  Types.ListType.ofRequired(2, Types.ListType.ofRequired(3, structType)),
                  Arrays.asList(Arrays.asList(struct)))
              .put(
                  Types.ListType.ofRequired(
                      2, Types.MapType.ofRequired(3, 4, stringType, structType)),
                  Arrays.asList(ImmutableMap.of("a", struct)))
              .put(
                  Types.MapType.ofRequired(
                      2, 3, stringType, Types.ListType.ofRequired(4, structType)),
                  ImmutableMap.of("a", Arrays.asList(struct)))
              .build();

      for (Map.Entry<Type, Object> entry : values.entrySet()) {
        org.apache.iceberg.Schema icebergSchema =
            new org.apache.iceberg.Schema(required(0, "v", entry.getKey()));
        Schema beamSchema = IcebergUtils.icebergSchemaToBeamSchema(icebergSchema);
        Record record = GenericRecord.create(icebergSchema).copy("v", entry.getValue());

        Row row = IcebergUtils.icebergRecordToBeamRow(beamSchema, record);
        Row decoded = CoderUtils.clone(RowCoder.of(beamSchema), row);

        assertEquals(record, IcebergUtils.beamRowToIcebergRecord(icebergSchema, decoded));
      }
    }

    @Test
    public void testNullStructElements() {
      Record listRecord =
          GenericRecord.create(RECORD_LIST_ICEBERG_SCHEMA)
              .copy("list", Collections.singletonList(null));
      Record mapRecord =
          GenericRecord.create(RECORD_MAP_ICEBERG_SCHEMA)
              .copy("map", Collections.singletonMap("key", null));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergUtils.icebergRecordToBeamRow(ROW_LIST_BEAM_SCHEMA, listRecord));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergUtils.icebergRecordToBeamRow(ROW_MAP_BEAM_SCHEMA, mapRecord));

      Row listRow =
          Row.withSchema(ROW_LIST_BEAM_SCHEMA).attachValues(Collections.singletonList(null), true);
      Row mapRow =
          Row.withSchema(ROW_MAP_BEAM_SCHEMA).attachValues(Collections.singletonMap("key", null));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergUtils.beamRowToIcebergRecord(RECORD_LIST_ICEBERG_SCHEMA, listRow));
      assertThrows(
          IllegalArgumentException.class,
          () -> IcebergUtils.beamRowToIcebergRecord(RECORD_MAP_ICEBERG_SCHEMA, mapRow));
    }

    @Test
    public void testNullListElementsOnRead() {
      Types.StructType struct = Types.StructType.of(optional(3, "x", Types.StringType.get()));
      org.apache.iceberg.Schema schema =
          new org.apache.iceberg.Schema(optional(1, "l", Types.ListType.ofOptional(2, struct)));
      Schema beamSchema = IcebergUtils.icebergSchemaToBeamSchema(schema);
      Record record = GenericRecord.create(schema).copy("l", Collections.singletonList(null));

      Row row = IcebergUtils.icebergRecordToBeamRow(beamSchema, record);

      assertThat(row.getValue("l"), equalTo(Collections.singletonList(null)));
    }

    @Test
    public void testDecimal() {
      BigDecimal num = BigDecimal.valueOf(123.456);

      checkRecordValueToRowValue(Types.DecimalType.of(6, 3), Schema.FieldType.DECIMAL, num);
    }

    @Test
    public void testStruct() {
      Schema schema = Schema.builder().addStringField("nested_str").build();
      Row beamRow = Row.withSchema(schema).addValue("str_value").build();

      Types.NestedField nestedFieldType = required(1, "nested_str", Types.StringType.get());
      GenericRecord icebergRow =
          GenericRecord.create(new org.apache.iceberg.Schema(nestedFieldType));
      icebergRow.setField("nested_str", "str_value");

      checkRecordValueToRowValue(
          Types.StructType.of(nestedFieldType), icebergRow, Schema.FieldType.row(schema), beamRow);
    }

    @Test
    public void testMap() {
      Map<String, Integer> map =
          ImmutableMap.<String, Integer>builder().put("a", 123).put("b", 456).put("c", 789).build();

      checkRecordValueToRowValue(
          Types.MapType.ofRequired(1, 2, Types.StringType.get(), Types.IntegerType.get()),
          Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32),
          map);

      // a null value is fine when the Beam type allows it
      Map<String, ByteBuffer> nullValue = Collections.singletonMap("a", null);
      checkRecordValueToRowValue(
          Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.BinaryType.get()),
          nullValue,
          Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.BYTES.withNullable(true)),
          nullValue);
      Map<String, Integer> nullInt = Collections.singletonMap("a", null);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              checkRecordValueToRowValue(
                  Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.IntegerType.get()),
                  nullInt,
                  Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32),
                  nullInt));
    }

    @Test
    public void testList() {
      List<String> list = Arrays.asList("abc", "xyz", "123", "foo", "bar");

      checkRecordValueToRowValue(
          Types.ListType.ofRequired(1, Types.StringType.get()),
          Schema.FieldType.iterable(Schema.FieldType.STRING),
          list);

      // A logical type no Iceberg column maps to still rejects a value it can't hold.
      assertThrows(
          ClassCastException.class,
          () ->
              checkRecordValueToRowValue(
                  Types.ListType.ofRequired(1, Types.StringType.get()),
                  Schema.FieldType.array(Schema.FieldType.logicalType(SqlTypes.UUID)),
                  list));

      // a null element is only fine when the Beam type allows it
      Type nullableList = Types.ListType.ofOptional(1, Types.BinaryType.get());
      List<ByteBuffer> nullElement = Collections.singletonList(null);
      checkRecordValueToRowValue(
          nullableList,
          nullElement,
          Schema.FieldType.array(Schema.FieldType.BYTES.withNullable(true)),
          nullElement);
      Schema.FieldType requiredElements = Schema.FieldType.array(Schema.FieldType.BYTES);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              checkRecordValueToRowValue(nullableList, nullElement, requiredElements, nullElement));
      List<String> nullString = Collections.singletonList(null);
      assertThrows(
          IllegalArgumentException.class,
          () ->
              checkRecordValueToRowValue(
                  Types.ListType.ofOptional(1, Types.StringType.get()),
                  nullString,
                  Schema.FieldType.array(Schema.FieldType.STRING),
                  nullString));
    }

    @Test
    public void testListOfRecords() {
      Row actual =
          IcebergUtils.icebergRecordToBeamRow(ROW_LIST_BEAM_SCHEMA, RECORD_LIST_OF_RECORDS);
      assertEquals(ROW_LIST_OF_ROWS, actual);
    }

    @Test
    public void testIterableOfRecords() {
      Row actual =
          IcebergUtils.icebergRecordToBeamRow(ROW_ITERABLE_BEAM_SCHEMA, RECORD_ITERABLE_OF_RECORDS);
      assertEquals(ROW_ITERABLE_OF_ROWS, actual);
    }

    @Test
    public void testMapOfRecords() {
      Row actual = IcebergUtils.icebergRecordToBeamRow(ROW_MAP_BEAM_SCHEMA, RECORD_MAP_OF_RECORDS);
      assertEquals(ROW_MAP_OF_ROWS, actual);
    }
  }

  static final Schema NESTED_BEAM_SCHEMA =
      Schema.builder()
          .addArrayField("str_list", Schema.FieldType.STRING)
          .addInt32Field("int")
          .build();
  static final Schema ROW_LIST_BEAM_SCHEMA =
      Schema.builder()
          .addArrayField("list", Schema.FieldType.row(NESTED_BEAM_SCHEMA))
          .addBooleanField("bool")
          .build();
  static final Schema ROW_ITERABLE_BEAM_SCHEMA =
      Schema.builder()
          .addIterableField("list", Schema.FieldType.row(NESTED_BEAM_SCHEMA))
          .addBooleanField("bool")
          .build();
  static final Schema ROW_MAP_BEAM_SCHEMA =
      Schema.builder()
          .addMapField("map", Schema.FieldType.STRING, Schema.FieldType.row(NESTED_BEAM_SCHEMA))
          .build();
  static final org.apache.iceberg.Schema NESTED_ICEBERG_SCHEMA =
      new org.apache.iceberg.Schema(
          required(4, "str_list", Types.ListType.ofRequired(6, Types.StringType.get())),
          required(5, "int", Types.IntegerType.get()));
  static final org.apache.iceberg.Schema RECORD_LIST_ICEBERG_SCHEMA =
      new org.apache.iceberg.Schema(
          required(
              1,
              "list",
              Types.ListType.ofRequired(3, Types.StructType.of(NESTED_ICEBERG_SCHEMA.columns()))),
          required(2, "bool", Types.BooleanType.get()));
  static final org.apache.iceberg.Schema RECORD_MAP_ICEBERG_SCHEMA =
      new org.apache.iceberg.Schema(
          required(
              1,
              "map",
              Types.MapType.ofRequired(
                  2,
                  3,
                  Types.StringType.get(),
                  Types.StructType.of(NESTED_ICEBERG_SCHEMA.columns()))));
  static final List<Record> LIST_OF_RECORDS =
      Arrays.asList(
          GenericRecord.create(NESTED_ICEBERG_SCHEMA)
              .copy(ImmutableMap.of("str_list", Arrays.asList("a", "b", "c"), "int", 123)),
          GenericRecord.create(NESTED_ICEBERG_SCHEMA)
              .copy(ImmutableMap.of("str_list", Arrays.asList("x", "y", "z"), "int", 789)));
  static final Record RECORD_LIST_OF_RECORDS =
      GenericRecord.create(RECORD_LIST_ICEBERG_SCHEMA)
          .copy(ImmutableMap.of("list", LIST_OF_RECORDS, "bool", true));
  static final Record RECORD_ITERABLE_OF_RECORDS =
      GenericRecord.create(RECORD_LIST_ICEBERG_SCHEMA)
          .copy(
              ImmutableMap.of(
                  "list", Iterables.unmodifiableIterable(LIST_OF_RECORDS), "bool", true));
  static final List<Row> LIST_OF_ROWS =
      Arrays.asList(
          Row.withSchema(NESTED_BEAM_SCHEMA).addValues(Arrays.asList("a", "b", "c"), 123).build(),
          Row.withSchema(NESTED_BEAM_SCHEMA).addValues(Arrays.asList("x", "y", "z"), 789).build());
  static final Row ROW_LIST_OF_ROWS =
      Row.withSchema(ROW_LIST_BEAM_SCHEMA).addValues(LIST_OF_ROWS, true).build();
  static final Row ROW_ITERABLE_OF_ROWS =
      Row.withSchema(ROW_ITERABLE_BEAM_SCHEMA)
          .addValues(Iterables.unmodifiableIterable(LIST_OF_ROWS), true)
          .build();
  static final Record RECORD_MAP_OF_RECORDS =
      GenericRecord.create(RECORD_MAP_ICEBERG_SCHEMA)
          .copy(
              ImmutableMap.of(
                  "map",
                  ImmutableMap.of(
                      "key_1",
                      GenericRecord.create(NESTED_ICEBERG_SCHEMA)
                          .copy(
                              ImmutableMap.of(
                                  "str_list", Arrays.asList("a", "b", "c"), "int", 123)),
                      "key_2",
                      GenericRecord.create(NESTED_ICEBERG_SCHEMA)
                          .copy(
                              ImmutableMap.of(
                                  "str_list", Arrays.asList("x", "y", "z"), "int", 789)))));
  static final Row ROW_MAP_OF_ROWS =
      Row.withSchema(ROW_MAP_BEAM_SCHEMA)
          .addValues(
              ImmutableMap.of(
                  "key_1",
                  Row.withSchema(NESTED_BEAM_SCHEMA)
                      .addValues(Arrays.asList("a", "b", "c"), 123)
                      .build(),
                  "key_2",
                  Row.withSchema(NESTED_BEAM_SCHEMA)
                      .addValues(Arrays.asList("x", "y", "z"), 789)
                      .build()))
          .build();

  @RunWith(JUnit4.class)
  public static class SchemaTests {
    private static class BeamFieldTypeTestCase {
      final int icebergFieldId;
      final Schema.FieldType beamType;
      final int expectedMaxId;
      final Type expectedIcebergType;

      BeamFieldTypeTestCase(
          int icebergFieldId,
          Schema.FieldType beamType,
          int expectedMaxId,
          Type expectedIcebergType) {
        this.icebergFieldId = icebergFieldId;
        this.beamType = beamType;
        this.expectedMaxId = expectedMaxId;
        this.expectedIcebergType = expectedIcebergType;
      }
    }

    private void checkTypes(List<BeamFieldTypeTestCase> testCases) {
      for (BeamFieldTypeTestCase testCase : testCases) {
        TypeAndMaxId ret =
            beamFieldTypeToIcebergFieldType(testCase.beamType, testCase.icebergFieldId);

        assertEquals(testCase.expectedMaxId, ret.maxId);
        checkEquals(testCase.expectedIcebergType, ret.type);
      }
    }

    private void checkEquals(Type expected, Type actual) {
      if (expected.isListType() && actual.isListType()) {
        Type nestedExpected = expected.asListType().elementType();
        Type nestedActual = actual.asListType().elementType();

        assertEquals(nestedExpected.typeId(), nestedActual.typeId());
        checkEquals(nestedExpected, nestedActual);
      } else {
        assertEquals(expected, actual);
      }
    }

    @Test
    public void testOptionalListElementsAndMapValuesAreNullable() {
      org.apache.iceberg.Schema schema =
          new org.apache.iceberg.Schema(
              optional(1, "l", Types.ListType.ofOptional(2, Types.IntegerType.get())),
              optional(
                  3,
                  "m",
                  Types.MapType.ofOptional(4, 5, Types.StringType.get(), Types.IntegerType.get())));

      Schema beamSchema = IcebergUtils.icebergSchemaToBeamSchema(schema);
      assertTrue(beamSchema.getField("l").getType().getCollectionElementType().getNullable());
      assertTrue(beamSchema.getField("m").getType().getMapValueType().getNullable());

      // a pipeline updated from an earlier Beam version keeps the encoding it had
      Schema earlier = IcebergUtils.icebergSchemaToBeamSchema(schema, "2.79.0");
      assertFalse(earlier.getField("l").getType().getCollectionElementType().getNullable());
      assertFalse(earlier.getField("m").getType().getMapValueType().getNullable());
    }

    @Test
    public void testPrimitiveBeamFieldTypeToIcebergFieldType() {
      // primitive types don't use the nested field ID
      List<BeamFieldTypeTestCase> primitives =
          Arrays.asList(
              new BeamFieldTypeTestCase(1, Schema.FieldType.BOOLEAN, 0, Types.BooleanType.get()),
              new BeamFieldTypeTestCase(3, Schema.FieldType.INT32, 2, Types.IntegerType.get()),
              new BeamFieldTypeTestCase(6, Schema.FieldType.INT64, 5, Types.LongType.get()),
              new BeamFieldTypeTestCase(10, Schema.FieldType.FLOAT, 9, Types.FloatType.get()),
              new BeamFieldTypeTestCase(7, Schema.FieldType.DOUBLE, 6, Types.DoubleType.get()),
              new BeamFieldTypeTestCase(11, Schema.FieldType.STRING, 10, Types.StringType.get()),
              new BeamFieldTypeTestCase(15, Schema.FieldType.BYTES, 14, Types.BinaryType.get()),
              // as in Flink, precision 7 to 9 creates a nanos column, and 0 to 6 a micros one
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.logicalType(Timestamp.MILLIS),
                  0,
                  Types.TimestampType.withZone()),
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.logicalType(Timestamp.of(7)),
                  0,
                  Types.TimestampNanoType.withZone()),
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.logicalType(
                      org.apache.beam.sdk.schemas.logicaltypes.DateTime.MILLIS),
                  0,
                  Types.TimestampType.withoutZone()),
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.logicalType(
                      org.apache.beam.sdk.schemas.logicaltypes.DateTime.of(7)),
                  0,
                  Types.TimestampNanoType.withoutZone()),
              // POJO java.time.Instant fields
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.logicalType(new NanosInstant()),
                  0,
                  Types.TimestampNanoType.withZone()));

      checkTypes(primitives);
    }

    @Test
    public void testArrayBeamFieldTypeToIcebergFieldType() {
      // Iceberg's ListType reserves one nested ID for its element type
      List<BeamFieldTypeTestCase> listTypes =
          Arrays.asList(
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.array(Schema.FieldType.BOOLEAN),
                  1,
                  Types.ListType.ofRequired(1, Types.BooleanType.get())),
              new BeamFieldTypeTestCase(
                  3,
                  Schema.FieldType.iterable(Schema.FieldType.INT32),
                  3,
                  Types.ListType.ofRequired(3, Types.IntegerType.get())),
              new BeamFieldTypeTestCase(
                  6,
                  Schema.FieldType.array(Schema.FieldType.INT64),
                  6,
                  Types.ListType.ofRequired(6, Types.LongType.get())),
              new BeamFieldTypeTestCase(
                  10,
                  Schema.FieldType.array(Schema.FieldType.FLOAT),
                  10,
                  Types.ListType.ofRequired(10, Types.FloatType.get())),
              new BeamFieldTypeTestCase(
                  7,
                  Schema.FieldType.iterable(Schema.FieldType.DOUBLE),
                  7,
                  Types.ListType.ofRequired(7, Types.DoubleType.get())),
              new BeamFieldTypeTestCase(
                  11,
                  Schema.FieldType.array(Schema.FieldType.STRING),
                  11,
                  Types.ListType.ofRequired(11, Types.StringType.get())),
              new BeamFieldTypeTestCase(
                  15,
                  Schema.FieldType.iterable(Schema.FieldType.BYTES),
                  15,
                  Types.ListType.ofRequired(15, Types.BinaryType.get())),
              new BeamFieldTypeTestCase(
                  23,
                  Schema.FieldType.array(
                      Schema.FieldType.array(Schema.FieldType.iterable(Schema.FieldType.STRING))),
                  25,
                  Types.ListType.ofRequired(
                      23,
                      Types.ListType.ofRequired(
                          24, Types.ListType.ofRequired(25, Types.StringType.get())))));

      checkTypes(listTypes);
    }

    @Test
    public void testStructBeamFieldTypeToIcebergFieldType() {
      // Iceberg sets one unique field ID for each nested type.
      List<BeamFieldTypeTestCase> listTypes =
          Arrays.asList(
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.row(Schema.builder().addStringField("str").build()),
                  1,
                  Types.StructType.of(
                      Types.NestedField.required(1, "str", Types.StringType.get()))),
              new BeamFieldTypeTestCase(
                  3,
                  Schema.FieldType.row(Schema.builder().addInt32Field("int").build()),
                  3,
                  Types.StructType.of(
                      Types.NestedField.required(3, "int", Types.IntegerType.get()))),
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.row(BEAM_SCHEMA_PRIMITIVE),
                  15,
                  Types.StructType.of(ICEBERG_SCHEMA_PRIMITIVE.columns())),
              new BeamFieldTypeTestCase(
                  15,
                  Schema.FieldType.row(
                      Schema.builder()
                          .addArrayField("arr", Schema.FieldType.STRING)
                          .addNullableStringField("str")
                          .build()),
                  17,
                  Types.StructType.of(
                      Types.NestedField.required(
                          15, "arr", Types.ListType.ofRequired(17, Types.StringType.get())),
                      Types.NestedField.optional(16, "str", Types.StringType.get()))),
              new BeamFieldTypeTestCase(
                  20,
                  Schema.FieldType.row(
                      Schema.builder()
                          .addRowField(
                              "row",
                              Schema.builder()
                                  .addRowField(
                                      "nested_row", Schema.builder().addStringField("str").build())
                                  .build())
                          .addNullableRowField(
                              "nullable_row", Schema.builder().addInt64Field("long").build())
                          .build()),
                  24,
                  Types.StructType.of(
                      Types.NestedField.required(
                          20,
                          "row",
                          Types.StructType.of(
                              Types.NestedField.required(
                                  22,
                                  "nested_row",
                                  Types.StructType.of(
                                      Types.NestedField.required(
                                          23, "str", Types.StringType.get()))))),
                      Types.NestedField.optional(
                          21,
                          "nullable_row",
                          Types.StructType.of(
                              Types.NestedField.required(24, "long", Types.LongType.get()))))));

      checkTypes(listTypes);
    }

    @Test
    public void testMapBeamFieldTypeToIcebergFieldType() {
      // Iceberg's MapType reserves two nested IDs. one for its key type and one for its value type.
      List<BeamFieldTypeTestCase> primitives =
          Arrays.asList(
              new BeamFieldTypeTestCase(
                  1,
                  Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32),
                  2,
                  Types.MapType.ofRequired(1, 2, Types.StringType.get(), Types.IntegerType.get())),
              new BeamFieldTypeTestCase(
                  6,
                  Schema.FieldType.map(
                      Schema.FieldType.FLOAT, Schema.FieldType.array(Schema.FieldType.STRING)),
                  8,
                  Types.MapType.ofRequired(
                      6,
                      7,
                      Types.FloatType.get(),
                      Types.ListType.ofRequired(8, Types.StringType.get()))),
              new BeamFieldTypeTestCase(
                  10,
                  Schema.FieldType.map(
                      Schema.FieldType.STRING,
                      Schema.FieldType.map(
                          Schema.FieldType.BOOLEAN,
                          Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32))),
                  15,
                  Types.MapType.ofRequired(
                      10,
                      11,
                      Types.StringType.get(),
                      Types.MapType.ofRequired(
                          12,
                          13,
                          Types.BooleanType.get(),
                          Types.MapType.ofRequired(
                              14, 15, Types.StringType.get(), Types.IntegerType.get())))),
              new BeamFieldTypeTestCase(
                  15,
                  Schema.FieldType.map(
                      Schema.FieldType.row(Schema.builder().addStringField("str").build()),
                      Schema.FieldType.row(Schema.builder().addInt32Field("int").build())),
                  18,
                  Types.MapType.ofRequired(
                      15,
                      16,
                      Types.StructType.of(
                          Types.NestedField.required(17, "str", Types.StringType.get())),
                      Types.StructType.of(
                          Types.NestedField.required(18, "int", Types.IntegerType.get())))));

      checkTypes(primitives);
    }

    static final Schema BEAM_SCHEMA_PRIMITIVE =
        Schema.builder()
            .addInt32Field("int")
            .addFloatField("float")
            .addNullableDoubleField("double")
            .addInt64Field("long")
            .addNullableStringField("str")
            .addNullableBooleanField("bool")
            .addByteArrayField("bytes")
            .addLogicalTypeField("datetime_tz", Timestamp.MICROS)
            .addLogicalTypeField("datetime", SqlTypes.DATETIME)
            .addLogicalTypeField("time", SqlTypes.TIME)
            .addLogicalTypeField("date", SqlTypes.DATE)
            .addField("datetime_tz_ns", TIMESTAMP_NANOS)
            .addField("datetime_ns", DATETIME_NANOS)
            .addLogicalTypeField("geometry", Geometry.of("EPSG:3857"))
            .addLogicalTypeField(
                "geography", Geography.of("OGC:CRS84", Geography.EdgeAlgorithm.KARNEY))
            .build();

    static final org.apache.iceberg.Schema ICEBERG_SCHEMA_PRIMITIVE =
        new org.apache.iceberg.Schema(
            required(1, "int", Types.IntegerType.get()),
            required(2, "float", Types.FloatType.get()),
            optional(3, "double", Types.DoubleType.get()),
            required(4, "long", Types.LongType.get()),
            optional(5, "str", Types.StringType.get()),
            optional(6, "bool", Types.BooleanType.get()),
            required(7, "bytes", Types.BinaryType.get()),
            required(8, "datetime_tz", Types.TimestampType.withZone()),
            required(9, "datetime", Types.TimestampType.withoutZone()),
            required(10, "time", Types.TimeType.get()),
            required(11, "date", Types.DateType.get()),
            required(12, "datetime_tz_ns", Types.TimestampNanoType.withZone()),
            required(13, "datetime_ns", Types.TimestampNanoType.withoutZone()),
            required(14, "geometry", Types.GeometryType.of("EPSG:3857")),
            required(15, "geography", Types.GeographyType.of("OGC:CRS84", EdgeAlgorithm.KARNEY)));

    @Test
    public void testPrimitiveBeamSchemaToIcebergSchema() {
      org.apache.iceberg.Schema convertedIcebergSchema =
          IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA_PRIMITIVE);

      assertTrue(convertedIcebergSchema.sameSchema(ICEBERG_SCHEMA_PRIMITIVE));
    }

    @Test
    public void testPrimitiveIcebergSchemaToBeamSchema() {
      Schema convertedBeamSchema = IcebergUtils.icebergSchemaToBeamSchema(ICEBERG_SCHEMA_PRIMITIVE);

      assertEquals(BEAM_SCHEMA_PRIMITIVE, convertedBeamSchema);
    }

    @Test
    public void testUnsupportedGeoCrs() {
      // Iceberg can't parse these CRSs back from the table's metadata, or trims their spaces
      Map<String, Schema.LogicalType<byte[], byte[]>> unsupported =
          ImmutableMap.of(
              "WGS 84 (G1762)", Geometry.of("WGS 84 (G1762)"),
              " EPSG:3857", Geometry.of(" EPSG:3857"),
              "a,b", Geography.of("a,b"),
              "EPSG:4326 ", Geography.of("EPSG:4326 "));
      for (Map.Entry<String, Schema.LogicalType<byte[], byte[]>> crs : unsupported.entrySet()) {
        Schema beamSchema = Schema.builder().addLogicalTypeField("shape", crs.getValue()).build();
        IllegalArgumentException e =
            assertThrows(
                IllegalArgumentException.class,
                () -> IcebergUtils.beamSchemaToIcebergSchema(beamSchema));
        assertThat(e.getMessage(), containsString("'" + crs.getKey() + "'"));
      }
    }

    static final Schema BEAM_SCHEMA_LIST =
        Schema.builder()
            .addArrayField("arr_str", Schema.FieldType.STRING)
            .addArrayField("arr_int", Schema.FieldType.INT32)
            .addArrayField("arr_bool", Schema.FieldType.BOOLEAN)
            .build();
    static final org.apache.iceberg.Schema ICEBERG_SCHEMA_LIST =
        new org.apache.iceberg.Schema(
            required(1, "arr_str", Types.ListType.ofRequired(4, Types.StringType.get())),
            required(2, "arr_int", Types.ListType.ofRequired(5, Types.IntegerType.get())),
            required(3, "arr_bool", Types.ListType.ofRequired(6, Types.BooleanType.get())));

    @Test
    public void testArrayBeamSchemaToIcebergSchema() {
      org.apache.iceberg.Schema convertedIcebergSchema =
          IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA_LIST);

      assertTrue(convertedIcebergSchema.sameSchema(ICEBERG_SCHEMA_LIST));
    }

    @Test
    public void testArrayIcebergSchemaToBeamSchema() {
      Schema convertedBeamSchema = IcebergUtils.icebergSchemaToBeamSchema(ICEBERG_SCHEMA_LIST);

      assertEquals(BEAM_SCHEMA_LIST, convertedBeamSchema);
    }

    static final Schema BEAM_SCHEMA_MAP =
        Schema.builder()
            .addMapField("str_int", Schema.FieldType.STRING, Schema.FieldType.INT32)
            .addNullableMapField("long_bool", Schema.FieldType.INT64, Schema.FieldType.BOOLEAN)
            .build();

    static final org.apache.iceberg.Schema ICEBERG_SCHEMA_MAP =
        new org.apache.iceberg.Schema(
            required(
                1,
                "str_int",
                Types.MapType.ofRequired(3, 4, Types.StringType.get(), Types.IntegerType.get())),
            optional(
                2,
                "long_bool",
                Types.MapType.ofRequired(5, 6, Types.LongType.get(), Types.BooleanType.get())));

    @Test
    public void testMapBeamSchemaToIcebergSchema() {
      org.apache.iceberg.Schema convertedIcebergSchema =
          IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA_MAP);

      assertTrue(convertedIcebergSchema.sameSchema(ICEBERG_SCHEMA_MAP));
    }

    @Test
    public void testMapIcebergSchemaToBeamSchema() {
      Schema convertedBeamSchema = IcebergUtils.icebergSchemaToBeamSchema(ICEBERG_SCHEMA_MAP);

      assertEquals(BEAM_SCHEMA_MAP, convertedBeamSchema);
    }

    static final Schema BEAM_SCHEMA_STRUCT =
        Schema.builder()
            .addRowField(
                "row",
                Schema.builder()
                    .addStringField("str")
                    .addNullableInt32Field("int")
                    .addInt64Field("long")
                    .build())
            .addNullableRowField(
                "nullable_row",
                Schema.builder().addNullableStringField("str").addBooleanField("bool").build())
            .build();

    static final org.apache.iceberg.Schema ICEBERG_SCHEMA_STRUCT =
        new org.apache.iceberg.Schema(
            required(
                1,
                "row",
                Types.StructType.of(
                    required(3, "str", Types.StringType.get()),
                    optional(4, "int", Types.IntegerType.get()),
                    required(5, "long", Types.LongType.get()))),
            optional(
                2,
                "nullable_row",
                Types.StructType.of(
                    optional(6, "str", Types.StringType.get()),
                    required(7, "bool", Types.BooleanType.get()))));

    @Test
    public void testStructBeamSchemaToIcebergSchema() {
      org.apache.iceberg.Schema convertedIcebergSchema =
          IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA_STRUCT);

      assertTrue(convertedIcebergSchema.sameSchema(ICEBERG_SCHEMA_STRUCT));
    }

    @Test
    public void testStructIcebergSchemaToBeamSchema() {
      Schema convertedBeamSchema = IcebergUtils.icebergSchemaToBeamSchema(ICEBERG_SCHEMA_STRUCT);

      assertEquals(BEAM_SCHEMA_STRUCT, convertedBeamSchema);
    }

    static final Schema BEAM_SCHEMA_JDBC_ALL_TYPES =
        Schema.builder()
            .addField("array_field", Schema.FieldType.array(Schema.FieldType.STRING)) // from ARRAY
            .addField("bigint_field", Schema.FieldType.INT64) // from BIGINT
            .addField(
                "binary_field",
                Schema.FieldType.logicalType(VariableBytes.of("BINARY", 10))) // from BINARY
            .addField("bit_field", Schema.FieldType.BOOLEAN) // from BIT
            .addField("boolean_field", Schema.FieldType.BOOLEAN) // from BOOLEAN
            .addField(
                "char_field", Schema.FieldType.logicalType(FixedString.of("CHAR", 10))) // from CHAR
            .addField("date_field", Schema.FieldType.logicalType(SqlTypes.DATE)) // from DATE
            .addField("decimal_field", Schema.FieldType.DECIMAL) // from DECIMAL
            .addField("double_field", Schema.FieldType.DOUBLE) // from DOUBLE
            .addField("float_field", Schema.FieldType.DOUBLE) // from FLOAT
            .addField("integer_field", Schema.FieldType.INT32) // from INTEGER
            .addField(
                "longnvarchar_field",
                Schema.FieldType.logicalType(
                    VariableString.of("LONGNVARCHAR", 100))) // from LONGNVARCHAR
            .addField(
                "longvarbinary_field",
                Schema.FieldType.logicalType(
                    VariableBytes.of("LONGVARBINARY", 100))) // from LONGVARBINARY
            .addField(
                "longvarchar_field",
                Schema.FieldType.logicalType(
                    VariableString.of("LONGVARCHAR", 100))) // from LONGVARCHAR
            .addField(
                "nchar_field",
                Schema.FieldType.logicalType(FixedString.of("NCHAR", 10))) // from NCHAR
            .addField(
                "numeric_field",
                Schema.FieldType.logicalType(FixedPrecisionNumeric.of(10, 5))) // from NUMERIC
            .addField(
                "nvarchar_field",
                Schema.FieldType.logicalType(VariableString.of("NVARCHAR", 100))) // from NVARCHAR
            .addField("real_field", Schema.FieldType.FLOAT) // from REAL
            .addField("smallint_field", Schema.FieldType.INT16) // from SMALLINT
            .addField("time_field", Schema.FieldType.logicalType(SqlTypes.TIME)) // from TIME
            .addField(
                "timestamp_field",
                Schema.FieldType.logicalType(SqlTypes.DATETIME)) // from TIMESTAMP
            .addField(
                "timestamp_with_timezone_field",
                Schema.FieldType.DATETIME) // from TIMESTAMP_WITH_TIMEZONE
            .addField("tinyint_field", Schema.FieldType.BYTE) // from TINYINT
            .addField(
                "varbinary_field",
                Schema.FieldType.logicalType(VariableBytes.of("VARBINARY", 100))) // from VARBINARY
            .addField(
                "varchar_field",
                Schema.FieldType.logicalType(VariableString.of("VARCHAR", 100))) // from VARCHAR
            .addField("blob_field", Schema.FieldType.BYTES) // from BLOB
            .addField("clob_field", Schema.FieldType.STRING) // from CLOB
            .addField(
                "uuid_field", Schema.FieldType.logicalType(new UuidLogicalType())) // from UUID
            .build();

    static final org.apache.iceberg.Schema ICEBERG_SCHEMA_JDBC_ALL_TYPES =
        new org.apache.iceberg.Schema(
            required(1, "array_field", Types.ListType.ofRequired(29, Types.StringType.get())),
            required(2, "bigint_field", Types.LongType.get()),
            required(3, "binary_field", Types.BinaryType.get()),
            required(4, "bit_field", Types.BooleanType.get()),
            required(5, "boolean_field", Types.BooleanType.get()),
            required(6, "char_field", Types.StringType.get()),
            required(7, "date_field", Types.DateType.get()),
            required(8, "decimal_field", Types.StringType.get()),
            required(9, "double_field", Types.DoubleType.get()),
            required(10, "float_field", Types.DoubleType.get()),
            required(11, "integer_field", Types.IntegerType.get()),
            required(12, "longnvarchar_field", Types.StringType.get()),
            required(13, "longvarbinary_field", Types.BinaryType.get()),
            required(14, "longvarchar_field", Types.StringType.get()),
            required(15, "nchar_field", Types.StringType.get()),
            required(16, "numeric_field", Types.DecimalType.of(10, 5)),
            required(17, "nvarchar_field", Types.StringType.get()),
            required(18, "real_field", Types.FloatType.get()),
            required(19, "smallint_field", Types.StringType.get()),
            required(20, "time_field", Types.TimeType.get()),
            required(21, "timestamp_field", Types.TimestampType.withoutZone()),
            required(22, "timestamp_with_timezone_field", Types.TimestampType.withZone()),
            required(23, "tinyint_field", Types.StringType.get()),
            required(24, "varbinary_field", Types.BinaryType.get()),
            required(25, "varchar_field", Types.StringType.get()),
            required(26, "blob_field", Types.BinaryType.get()),
            required(27, "clob_field", Types.StringType.get()),
            required(28, "uuid_field", Types.UUIDType.get()));

    @Test
    public void testJdbcBeamSchemaToIcebergSchema() {
      org.apache.iceberg.Schema convertedIcebergSchema =
          IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA_JDBC_ALL_TYPES);

      assertTrue(convertedIcebergSchema.sameSchema(ICEBERG_SCHEMA_JDBC_ALL_TYPES));
    }

    static final EnumerationType TEST_ENUMERATION_TYPE =
        EnumerationType.create("ONE", "TWO", "THREE");

    static final Schema BEAM_SCHEMA_ENUMERATION =
        Schema.builder()
            .addLogicalTypeField("status", TEST_ENUMERATION_TYPE)
            .addNullableField(
                "optional_status", Schema.FieldType.logicalType(TEST_ENUMERATION_TYPE))
            .build();

    static final org.apache.iceberg.Schema ICEBERG_SCHEMA_ENUMERATION =
        new org.apache.iceberg.Schema(
            required(1, "status", Types.StringType.get()),
            optional(2, "optional_status", Types.StringType.get()));

    @Test
    public void testEnumerationBeamSchemaToIcebergSchema() {
      // Iceberg has no enum type, so EnumerationType fields are stored as strings. This is a
      // one-way conversion: converting ICEBERG_SCHEMA_ENUMERATION back with
      // icebergSchemaToBeamSchema will not recover EnumerationType, only plain STRING fields.
      org.apache.iceberg.Schema convertedIcebergSchema =
          IcebergUtils.beamSchemaToIcebergSchema(BEAM_SCHEMA_ENUMERATION);

      assertTrue(convertedIcebergSchema.sameSchema(ICEBERG_SCHEMA_ENUMERATION));
    }
  }
}
