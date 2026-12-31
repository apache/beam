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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.schemas.logicaltypes.OneOfType.Value;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.joda.time.Chronology;
import org.joda.time.DateTimeFieldType;
import org.joda.time.DateTimeZone;
import org.joda.time.ReadableInstant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/** Unit tests for logical types. */
public class LogicalTypesTest {
  /** ISO WKB for POINT (1 2), little-endian. */
  private static final byte[] POINT = {
    1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, -16, 63, 0, 0, 0, 0, 0, 0, 0, 64
  };

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testEnumeration() {
    Map<String, Integer> enumMap = ImmutableMap.of("FIRST", 1, "SECOND", 2);
    EnumerationType enumeration = EnumerationType.create(enumMap);
    assertEquals(enumeration.valueOf(1), enumeration.valueOf("FIRST"));
    assertEquals(enumeration.valueOf(2), enumeration.valueOf("SECOND"));
    assertEquals("FIRST", enumeration.toString(enumeration.valueOf(1)));
    assertEquals(1, enumeration.valueOf("FIRST").getValue());
    assertEquals("SECOND", enumeration.toString(enumeration.valueOf(2)));
    assertEquals(2, enumeration.valueOf("SECOND").getValue());

    Schema schema =
        Schema.builder().addLogicalTypeField("enum", EnumerationType.create(enumMap)).build();
    Row row1 = Row.withSchema(schema).addValue(enumeration.valueOf(1)).build();
    Row row2 = Row.withSchema(schema).addValue(enumeration.valueOf("FIRST")).build();
    assertEquals(row1, row2);
    assertEquals(1, row1.getLogicalTypeValue(0, EnumerationType.Value.class).getValue());

    Row row3 = Row.withSchema(schema).addValue(enumeration.valueOf(2)).build();
    Row row4 = Row.withSchema(schema).addValue(enumeration.valueOf("SECOND")).build();
    assertEquals(row3, row4);
    assertEquals(2, row3.getLogicalTypeValue(0, EnumerationType.Value.class).getValue());
  }

  @Test
  public void testOneOf() {
    OneOfType oneOf =
        OneOfType.create(Field.of("string", FieldType.STRING), Field.of("int32", FieldType.INT32));
    Schema schema = Schema.builder().addLogicalTypeField("union", oneOf).build();

    Row stringOneOf =
        Row.withSchema(schema).addValue(oneOf.createValue("string", "stringValue")).build();
    Value union = stringOneOf.getLogicalTypeValue(0, OneOfType.Value.class);
    assertEquals("string", oneOf.getCaseEnumType().toString(union.getCaseType()));
    assertEquals("stringValue", union.getValue());

    Row intOneOf = Row.withSchema(schema).addValue(oneOf.createValue("int32", 42)).build();
    union = intOneOf.getLogicalTypeValue(0, OneOfType.Value.class);
    assertEquals("int32", oneOf.getCaseEnumType().toString(union.getCaseType()));
    assertEquals(42, (int) union.getValue());

    // Validate schema equality.
    OneOfType oneOf2 =
        OneOfType.create(Field.of("string", FieldType.STRING), Field.of("int32", FieldType.INT32));
    assertEquals(oneOf.getOneOfSchema(), oneOf2.getOneOfSchema());
    Schema schema2 = Schema.builder().addLogicalTypeField("union", oneOf2).build();
    assertEquals(schema, schema2);
    Row stringOneOf2 =
        Row.withSchema(schema2).addValue(oneOf.createValue("string", "stringValue")).build();
    assertEquals(stringOneOf, stringOneOf2);
  }

  @Test
  public void testNanosInstant() {
    Schema rowSchema = new NanosInstant().getBaseType().getRowSchema();
    Instant now = Instant.now();
    Row nowAsRow = Row.withSchema(rowSchema).addValues(now.getEpochSecond(), now.getNano()).build();

    Schema schema = Schema.builder().addLogicalTypeField("now", new NanosInstant()).build();
    Row row = Row.withSchema(schema).addValues(now).build();
    assertEquals(now, row.getLogicalTypeValue(0, Instant.class));
    assertEquals(nowAsRow, row.getBaseValue(0, Row.class));
  }

  @Test
  public void testNanosDuration() {
    Schema rowSchema = new NanosInstant().getBaseType().getRowSchema();
    Duration duration = Duration.ofSeconds(123, 42);
    Row durationAsRow = Row.withSchema(rowSchema).addValues(123L, 42).build();

    Schema schema = Schema.builder().addLogicalTypeField("duration", new NanosDuration()).build();
    Row row = Row.withSchema(schema).addValues(duration).build();
    assertEquals(duration, row.getLogicalTypeValue(0, Duration.class));
    assertEquals(durationAsRow, row.getBaseValue(0, Row.class));
  }

  @Test
  public void testUuid() {
    Schema rowSchema = new UuidLogicalType().getBaseType().getRowSchema();
    UUID uuid = UUID.randomUUID();
    Row uuidAsRow =
        Row.withSchema(rowSchema)
            .addValues(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits())
            .build();

    Schema schema = Schema.builder().addLogicalTypeField("uuid", new UuidLogicalType()).build();
    Row row = Row.withSchema(schema).addValues(uuid).build();
    assertEquals(uuid, row.getLogicalTypeValue(0, UUID.class));
    assertEquals(uuidAsRow, row.getBaseValue(0, Row.class));
  }

  @Test
  public void testSchema() {
    Schema schemaValue =
        Schema.of(
            Field.of("fieldOne", FieldType.BOOLEAN),
            Field.of("nested", FieldType.logicalType(new SchemaLogicalType())));

    Schema schema = Schema.builder().addLogicalTypeField("schema", new SchemaLogicalType()).build();
    Row row = Row.withSchema(schema).addValues(schemaValue).build();
    assertEquals(schemaValue, row.getLogicalTypeValue(0, Schema.class));

    // Check base type conversion.
    assertEquals(
        schemaValue,
        new SchemaLogicalType().toInputType(new SchemaLogicalType().toBaseType(schemaValue)));
  }

  @Test
  public void testFixedPrecisionNumeric() {
    final int precision = 10;
    final int scale = 2;

    Schema argumentSchema =
        Schema.builder().addInt32Field("precision").addInt32Field("scale").build();

    // invalid schema
    final Schema invalidArgumentSchema =
        Schema.builder().addInt32Field("invalid").addInt32Field("schema").build();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            FixedPrecisionNumeric.of(
                Row.withSchema(invalidArgumentSchema).addValues(precision, scale).build()));

    // FixedPrecisionNumeric specified precision and scale
    FixedPrecisionNumeric numeric =
        FixedPrecisionNumeric.of(
            Row.withSchema(argumentSchema).addValues(precision, scale).build());
    Schema schema = Schema.builder().addLogicalTypeField("decimal", numeric).build();

    // check argument valid case
    BigDecimal decimal = BigDecimal.valueOf(1_000_000_001, scale);
    Row row = Row.withSchema(schema).addValues(decimal).build();
    assertEquals(decimal, row.getLogicalTypeValue(0, BigDecimal.class));

    // check argument invalid case (value out of precision limit)
    decimal = BigDecimal.valueOf(100_000_000_001L, scale);
    assertThrows(IllegalArgumentException.class, Row.withSchema(schema).addValues(decimal)::build);

    // FixedPrecisionNumeric without specifying precision
    numeric = FixedPrecisionNumeric.of(scale);
    schema = Schema.builder().addLogicalTypeField("decimal", numeric).build();

    // check argument always valid  (precision limit unspecified)
    decimal = BigDecimal.valueOf(1_000_000_001, scale);
    row = Row.withSchema(schema).addValues(decimal).build();
    assertEquals(decimal, row.getLogicalTypeValue(0, BigDecimal.class));

    decimal = BigDecimal.valueOf(100_000_000_001L, scale);
    row = Row.withSchema(schema).addValues(decimal).build();
    assertEquals(decimal, row.getLogicalTypeValue(0, BigDecimal.class));
  }

  @Test
  public void testFixedBytes() {
    FixedBytes fixedBytes = FixedBytes.of(5);

    // check argument valid case, with padding
    byte[] resultBytes = fixedBytes.toInputType(new byte[] {0x1, 0x2, 0x3});
    assertArrayEquals(new byte[] {0x1, 0x2, 0x3, 0x0, 0x0}, resultBytes);

    // check argument invalid case
    assertThrows(
        IllegalArgumentException.class,
        () -> fixedBytes.toInputType(new byte[] {0x1, 0x2, 0x3, 0x4, 0x5, 0x6}));
  }

  @Test
  public void testVariableBytes() {
    VariableBytes variableBytes = VariableBytes.of(5);

    // check argument valid case, no padding
    byte[] resultBytes = variableBytes.toInputType(new byte[] {0x1, 0x2, 0x3});
    assertArrayEquals(new byte[] {0x1, 0x2, 0x3}, resultBytes);

    // check argument invalid case
    assertThrows(
        IllegalArgumentException.class,
        () -> variableBytes.toInputType(new byte[] {0x1, 0x2, 0x3, 0x4, 0x5, 0x6}));
  }

  @Test
  public void testFixedString() {
    FixedString fixedString = FixedString.of(5);

    // check argument valid case, with padding
    String resultString = fixedString.toInputType("123");
    assertEquals("123  ", resultString);

    // check argument invalid case
    assertThrows(IllegalArgumentException.class, () -> fixedString.toInputType("123456"));
  }

  @Test
  public void testVariableString() {
    VariableString varibaleString = VariableString.of(5);

    // check argument valid case, no padding
    String resultString = varibaleString.toInputType("123");
    assertEquals("123", resultString);

    // check argument invalid case
    assertThrows(IllegalArgumentException.class, () -> varibaleString.toInputType("123456"));
  }

  @Test
  public void testTimestampMillis() {
    Timestamp timestampType = Timestamp.MILLIS;
    assertEquals(3, timestampType.getArgument().intValue());

    // Positive timestamp with millisecond precision
    Instant instant = Instant.ofEpochSecond(1609459200, 123_000_000); // 2021-01-01 00:00:00.123 UTC
    Schema schema = Schema.builder().addLogicalTypeField("ts", timestampType).build();
    Row row = Row.withSchema(schema).addValue(instant).build();

    assertEquals(instant, row.getLogicalTypeValue(0, Instant.class));

    // Check base type conversion
    Row baseRow = row.getBaseValue(0, Row.class);
    assertEquals(1609459200L, baseRow.getInt64("seconds").longValue());
    assertEquals((short) 123, baseRow.getInt16("subseconds").shortValue());
  }

  @Test
  public void testTimestampMicros() {
    Timestamp timestampType = Timestamp.MICROS;
    assertEquals(6, timestampType.getArgument().intValue());

    // Positive timestamp with microsecond precision
    Instant instant =
        Instant.ofEpochSecond(1609459200, 123_456_000); // 2021-01-01 00:00:00.123456 UTC
    Schema schema = Schema.builder().addLogicalTypeField("ts", timestampType).build();
    Row row = Row.withSchema(schema).addValue(instant).build();

    assertEquals(instant, row.getLogicalTypeValue(0, Instant.class));

    // Check base type conversion uses INT32 for micros
    Row baseRow = row.getBaseValue(0, Row.class);
    assertEquals(1609459200L, baseRow.getInt64("seconds").longValue());
    assertEquals(123_456, baseRow.getInt32("subseconds").intValue());
  }

  @Test
  public void testTimestampNanos() {
    Timestamp timestampType = Timestamp.NANOS;
    assertEquals(9, timestampType.getArgument().intValue());

    // Positive timestamp with nanosecond precision
    Instant instant =
        Instant.ofEpochSecond(1609459200, 123_456_789); // 2021-01-01 00:00:00.123456789 UTC
    Schema schema = Schema.builder().addLogicalTypeField("ts", timestampType).build();
    Row row = Row.withSchema(schema).addValue(instant).build();

    assertEquals(instant, row.getLogicalTypeValue(0, Instant.class));

    // Check base type conversion uses INT32 for nanos
    Row baseRow = row.getBaseValue(0, Row.class);
    assertEquals(1609459200L, baseRow.getInt64("seconds").longValue());
    assertEquals(123_456_789, baseRow.getInt32("subseconds").intValue());
  }

  @Test
  public void testTimestampNegative() {
    Timestamp timestampType = Timestamp.MICROS;

    // Negative timestamp: -1.5 seconds before epoch
    // Should be represented as {seconds: -2, subseconds: 500000}
    Instant instant = Instant.ofEpochSecond(-2, 500_000_000);
    Schema schema = Schema.builder().addLogicalTypeField("ts", timestampType).build();
    Row row = Row.withSchema(schema).addValue(instant).build();

    assertEquals(instant, row.getLogicalTypeValue(0, Instant.class));

    // Verify the internal representation
    Row baseRow = row.getBaseValue(0, Row.class);
    assertEquals(-2L, baseRow.getInt64("seconds").longValue());
    assertEquals(500_000, baseRow.getInt32("subseconds").intValue());
  }

  @Test
  public void testTimestampZero() {
    Timestamp timestampType = Timestamp.MICROS;

    // Epoch timestamp
    Instant instant = Instant.ofEpochSecond(0, 0);
    Schema schema = Schema.builder().addLogicalTypeField("ts", timestampType).build();
    Row row = Row.withSchema(schema).addValue(instant).build();

    assertEquals(instant, row.getLogicalTypeValue(0, Instant.class));

    Row baseRow = row.getBaseValue(0, Row.class);
    assertEquals(0L, baseRow.getInt64("seconds").longValue());
    assertEquals(0, baseRow.getInt32("subseconds").intValue());
  }

  @Test
  public void testTimestampPrecisionBoundary() {
    // Test the boundary between INT16 and INT32 representation
    Timestamp precision4 = Timestamp.of(4);
    Timestamp precision5 = Timestamp.of(5);

    // Precision 4 should use INT16
    Instant instant4 = Instant.ofEpochSecond(100, 999_900_000);
    Schema schema4 = Schema.builder().addLogicalTypeField("ts", precision4).build();
    Row row4 = Row.withSchema(schema4).addValue(instant4).build();
    Row baseRow4 = row4.getBaseValue(0, Row.class);
    assertEquals((short) 999_9, baseRow4.getInt16("subseconds").shortValue());

    // Precision 5 should use INT32
    Instant instant5 = Instant.ofEpochSecond(100, 999_990_000);
    Schema schema5 = Schema.builder().addLogicalTypeField("ts", precision5).build();
    Row row5 = Row.withSchema(schema5).addValue(instant5).build();
    Row baseRow5 = row5.getBaseValue(0, Row.class);
    assertEquals(999_99, baseRow5.getInt32("subseconds").intValue());
  }

  @Test
  public void testTimestampDataLossDetection() {
    Timestamp millisType = Timestamp.MILLIS;

    // Try to store microsecond-precision instant in millis logical type
    Instant instant = Instant.ofEpochSecond(100, 123_456_000); // Has microseconds
    Schema schema = Schema.builder().addLogicalTypeField("ts", millisType).build();

    // Should throw because 123_456_000 nanos is not divisible by 1_000_000
    assertThrows(
        IllegalStateException.class, () -> Row.withSchema(schema).addValue(instant).build());
  }

  @Test
  public void testTimestampDataLossDetectionNanos() {
    Timestamp microsType = Timestamp.MICROS;

    // Try to store nanosecond-precision instant in micros logical type
    Instant instant = Instant.ofEpochSecond(100, 123_456_789); // Has nanoseconds
    Schema schema = Schema.builder().addLogicalTypeField("ts", microsType).build();

    // Should throw because 123_456_789 nanos is not divisible by 1_000
    assertThrows(
        IllegalStateException.class, () -> Row.withSchema(schema).addValue(instant).build());
  }

  @Test
  public void testTimestampInvalidPrecision() {
    assertThrows(IllegalArgumentException.class, () -> Timestamp.of(-1));
    assertThrows(IllegalArgumentException.class, () -> Timestamp.of(10));
  }

  @Test
  public void testTimestampRoundTrip() {
    // Test that we can round-trip through base type for all precisions
    for (int precision = 0; precision <= 9; precision++) {
      Timestamp timestampType = Timestamp.of(precision);

      long nanos = 123_456_789;
      int scalingFactor = (int) Math.pow(10, 9 - precision);
      nanos = (nanos / scalingFactor) * scalingFactor;

      Instant original = Instant.ofEpochSecond(1609459200, nanos);

      Row baseRow = timestampType.toBaseType(original);
      Instant roundTripped = timestampType.toInputType(baseRow);

      assertEquals(original, roundTripped);
    }
  }

  @Test
  public void testTimestampNegativeRoundTrip() {
    Timestamp timestampType = Timestamp.MICROS;

    Instant original = Instant.ofEpochSecond(-100, 500_000_000);
    Row baseRow = timestampType.toBaseType(original);
    Instant roundTripped = timestampType.toInputType(baseRow);

    assertEquals(original, roundTripped);

    assertEquals(-100L, baseRow.getInt64("seconds").longValue());
    assertEquals(500_000, baseRow.getInt32("subseconds").intValue());
  }

  @Test
  public void testTimestampArgumentType() {
    Timestamp timestampType = Timestamp.MICROS;

    // Check argument type is INT32
    assertEquals(FieldType.INT32, timestampType.getArgumentType());

    // Check argument value
    assertEquals(Integer.valueOf(6), timestampType.getArgument());
  }

  @Test
  public void testTimestampBaseTypeStructure() {
    Timestamp millisType = Timestamp.MILLIS;
    Timestamp microsType = Timestamp.MICROS;

    // Check base type is a row schema
    assertEquals(Schema.TypeName.ROW, millisType.getBaseType().getTypeName());
    assertEquals(Schema.TypeName.ROW, microsType.getBaseType().getTypeName());

    // Check millis uses INT16 for subseconds (precision < 5)
    Schema millisSchema = millisType.getBaseType().getRowSchema();
    assertEquals(2, millisSchema.getFieldCount());
    assertEquals("seconds", millisSchema.getField(0).getName());
    assertEquals(FieldType.INT64, millisSchema.getField(0).getType());
    assertEquals("subseconds", millisSchema.getField(1).getName());
    assertEquals(FieldType.INT16, millisSchema.getField(1).getType());

    // Check micros uses INT32 for subseconds (precision >= 5)
    Schema microsSchema = microsType.getBaseType().getRowSchema();
    assertEquals(2, microsSchema.getFieldCount());
    assertEquals("seconds", microsSchema.getField(0).getName());
    assertEquals(FieldType.INT64, microsSchema.getField(0).getType());
    assertEquals("subseconds", microsSchema.getField(1).getName());
    assertEquals(FieldType.INT32, microsSchema.getField(1).getType());
  }

  @Test
  public void testTimestampCorruptedDataNegativeSubseconds() {
    Timestamp timestampType = Timestamp.MICROS;
    Schema baseSchema = timestampType.getBaseType().getRowSchema();

    // Create a corrupted row with negative subseconds
    Row corruptedRow =
        Row.withSchema(baseSchema)
            .addValue(-1L) // seconds
            .addValue(-500_000) // subseconds
            .build();

    assertThrows(IllegalArgumentException.class, () -> timestampType.toInputType(corruptedRow));
  }

  @Test
  public void testTimestampCorruptedDataOutOfRangeSubseconds() {
    Timestamp millisType = Timestamp.MILLIS;
    Schema baseSchema = millisType.getBaseType().getRowSchema();

    // Create a corrupted row with subseconds > 999 for millis precision
    Row corruptedRow =
        Row.withSchema(baseSchema)
            .addValue(100L) // seconds
            .addValue((short) 1000) // subseconds
            .build();

    // Should throw when trying to convert back to Instant
    assertThrows(IllegalArgumentException.class, () -> millisType.toInputType(corruptedRow));
  }

  @Test
  public void testTimestampExtremeValues() {
    Timestamp timestampType = Timestamp.MICROS;
    int scalingFactor = 1000; // For micros

    // Round MAX/MIN to microsecond boundaries
    Instant nearMin = Instant.MIN.plusSeconds(1000);
    long nanos = (long) (nearMin.getNano() / scalingFactor) * scalingFactor;
    nearMin = Instant.ofEpochSecond(nearMin.getEpochSecond(), nanos);

    Schema schema = Schema.builder().addLogicalTypeField("ts", timestampType).build();
    Row minRow = Row.withSchema(schema).addValue(nearMin).build();
    assertEquals(nearMin, minRow.getLogicalTypeValue(0, Instant.class));

    // Same for MAX
    Instant nearMax = Instant.MAX.minusSeconds(1000);
    nanos = (long) (nearMax.getNano() / scalingFactor) * scalingFactor;
    nearMax = Instant.ofEpochSecond(nearMax.getEpochSecond(), nanos);

    Row maxRow = Row.withSchema(schema).addValue(nearMax).build();
    assertEquals(nearMax, maxRow.getLogicalTypeValue(0, Instant.class));
  }

  @Test
  public void testDateTimePrecision() {
    LocalDateTime nanos = LocalDateTime.of(2020, 8, 13, 14, 14, 14, 123_456_789);
    assertEquals(nanos, DateTime.NANOS.toInputType(DateTime.NANOS.toBaseType(nanos)));
    // SqlTypes.DATETIME has no precision, so it keeps every digit.
    assertEquals("", SqlTypes.DATETIME.getArgument());
    assertEquals(nanos, SqlTypes.DATETIME.toInputType(SqlTypes.DATETIME.toBaseType(nanos)));
    // A precision refuses finer digits, as Timestamp does.
    assertEquals(6, (int) DateTime.MICROS.getArgument());
    assertThrows(IllegalStateException.class, () -> DateTime.MICROS.toBaseType(nanos));
    Row micros = DateTime.MICROS.toBaseType(nanos.withNano(123_456_000));
    assertEquals(51_254_123_456_000L, (long) micros.getInt64(DateTime.TIME_FIELD_NAME));
    // Finer digits arriving to decode mean corrupt data.
    Row corrupt =
        Row.withSchema(DateTime.DATETIME_SCHEMA).addValues(18487L, 51_254_123_456_001L).build();
    assertThrows(IllegalArgumentException.class, () -> DateTime.MICROS.toInputType(corrupt));
    assertThrows(IllegalArgumentException.class, () -> DateTime.of(10));
    assertThrows(IllegalArgumentException.class, () -> DateTime.of(-1));
    assertEquals("", DateTime.of("").getArgument());
    assertThrows(IllegalArgumentException.class, () -> DateTime.of("6"));
  }

  @Test
  public void testDateTimeReadsPreviouslySerializedForm() throws Exception {
    // A DateTime that Beam 2.77 Java-serialized, before DateTime had a precision. Flink savepoints
    // and serialized coders hold this form.
    byte[] serialized =
        Base64.getDecoder()
            .decode(
                "rO0ABXNyADFvcmcuYXBhY2hlLmJlYW0uc2RrLnNjaGVtYXMubG9naWNhbHR5cGVzLkRhdGVUaW1l"
                    + "1eeu8KHzxyUCAAB4cA==");
    DateTime dateTime;
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(serialized))) {
      dateTime = (DateTime) in.readObject();
    }
    assertEquals("", dateTime.getArgument());
    LocalDateTime nanos = LocalDateTime.of(2020, 8, 13, 14, 14, 14, 123_456_789);
    assertEquals(nanos, dateTime.toInputType(dateTime.toBaseType(nanos)));
  }

  @Test
  public void testGeometryAndGeography() {
    assertEquals(FieldType.BYTES, Geometry.of().getBaseType());
    assertEquals(FieldType.BYTES, Geography.of().getBaseType());
    assertEquals(
        FieldType.logicalType(Geometry.of("OGC:CRS84")), FieldType.logicalType(Geometry.of()));
    assertEquals(
        FieldType.logicalType(Geography.of("OGC:CRS84")), FieldType.logicalType(Geography.of()));

    // the CRS is kept as given
    assertEquals("ogc:crs84", Geometry.of("ogc:crs84").getCrs());
    assertNotEquals(
        FieldType.logicalType(Geometry.of()), FieldType.logicalType(Geometry.of("ogc:crs84")));
    assertThrows(IllegalArgumentException.class, () -> Geometry.of(""));
    assertThrows(IllegalArgumentException.class, () -> Geography.of(""));
    assertThrows(IllegalArgumentException.class, () -> Geography.of("OGC:CRS84", null));
    assertEquals("a,b", Geography.of("a,b").getCrs());

    // a geography's edge algorithm is part of its type, and spherical by default
    assertEquals(Geography.EdgeAlgorithm.SPHERICAL, Geography.of().getAlgorithm());
    assertEquals(
        FieldType.logicalType(Geography.of()),
        FieldType.logicalType(Geography.of("OGC:CRS84", Geography.EdgeAlgorithm.SPHERICAL)));
    assertNotEquals(
        FieldType.logicalType(Geography.of()),
        FieldType.logicalType(Geography.of("OGC:CRS84", Geography.EdgeAlgorithm.KARNEY)));

    // other SDKs send these types without a Java payload
    Schema schema =
        Schema.builder()
            .addLogicalTypeField("shape", Geometry.of())
            .addLogicalTypeField("place", Geography.of())
            .addLogicalTypeField("route", Geography.of("EPSG:4326", Geography.EdgeAlgorithm.KARNEY))
            .build();
    Schema decoded =
        SchemaTranslation.schemaFromProto(SchemaTranslation.schemaToProto(schema, false));
    assertEquals(Geometry.class, decoded.getField("shape").getType().getLogicalType().getClass());
    assertEquals(Geography.class, decoded.getField("place").getType().getLogicalType().getClass());
    assertEquals(schema.getField("route").getType(), decoded.getField("route").getType());
  }

  @Test
  @Category(NeedsRunner.class)
  public void testGeometryAndGeographyRows() {
    Schema schema =
        Schema.builder()
            .addLogicalTypeField("geometry", Geometry.of("EPSG:3857"))
            .addLogicalTypeField("geography", Geography.of())
            .build();
    Row row = Row.withSchema(schema).addValues(POINT, POINT).build();
    Row copy = Row.withSchema(schema).addValues(POINT.clone(), POINT.clone()).build();
    assertEquals(row.hashCode(), copy.hashCode());

    PAssert.that(pipeline.apply(Create.of(row).withRowSchema(schema))).containsInAnyOrder(row);
    pipeline.run();
  }

  @Test
  public void testNullType() {
    Schema schema =
        Schema.builder().addNullableField("u", FieldType.logicalType(new NullType())).build();
    assertEquals(FieldType.STRING, new NullType().getBaseType());
    // the field only holds null
    assertThrows(ClassCastException.class, () -> Row.withSchema(schema).addValue("abc").build());

    // other SDKs send it without a Java payload
    Schema decoded =
        SchemaTranslation.schemaFromProto(SchemaTranslation.schemaToProto(schema, false));
    assertEquals(NullType.class, decoded.getField("u").getType().getLogicalType().getClass());
  }

  @SuppressWarnings("unchecked")
  private static <T> T javaSerializationRoundTrip(T obj) throws Exception {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(baos)) {
      out.writeObject(obj);
    }
    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      return (T) in.readObject();
    }
  }

  @Test
  public void testEnumerationSparseGapsAndErrors() {
    // Dense with gaps (indices 1 and 3, gaps at 0 and 2).
    EnumerationType denseGap = EnumerationType.create(ImmutableMap.of("FIRST", 1, "THIRD", 3));
    assertEquals(FieldType.map(FieldType.STRING, FieldType.INT32), denseGap.getArgumentType());
    assertSame(denseGap.valueOf(1), denseGap.valueOf("FIRST"));
    assertSame(denseGap.valueOf(3), denseGap.valueOf("THIRD"));
    for (int v : new int[] {Integer.MIN_VALUE, -1, 0, 1, Integer.MAX_VALUE}) {
      assertEquals(Objects.hash(v), new EnumerationType.Value(v).hashCode());
    }
    assertEquals("FIRST", denseGap.getEnumName(1));
    assertEquals("THIRD", denseGap.getEnumName(3));
    assertNull(denseGap.getEnumName(-1));
    assertNull(denseGap.getEnumName(0));
    assertNull(denseGap.getEnumName(2));
    assertNull(denseGap.getEnumName(10));
    assertEquals(new EnumerationType.Value(-1), denseGap.valueOf(-1));
    assertEquals(new EnumerationType.Value(2), denseGap.valueOf(2));
    assertEquals(new EnumerationType.Value(10), denseGap.valueOf(10));
    assertThrows(IllegalArgumentException.class, () -> denseGap.valueOf("UNKNOWN"));
    assertThrows(
        IllegalArgumentException.class, () -> denseGap.toString(new EnumerationType.Value(2)));
    assertThrows(
        IllegalArgumentException.class, () -> denseGap.toString(new EnumerationType.Value(-1)));

    // Sparse: ID > 256.
    EnumerationType largeId = EnumerationType.create(ImmutableMap.of("LOW", 10, "HIGH", 500));
    assertSame(largeId.valueOf(500), largeId.valueOf("HIGH"));
    assertEquals("HIGH", largeId.getEnumName(500));
    assertEquals("LOW", largeId.toString(largeId.valueOf(10)));
    assertNull(largeId.getEnumName(999));
    assertEquals(new EnumerationType.Value(999), largeId.valueOf(999));
    assertThrows(
        IllegalArgumentException.class, () -> largeId.toString(new EnumerationType.Value(999)));

    // Sparse: negative and extreme int IDs (exercises overflow-safe sorting & binary search).
    EnumerationType negativeId =
        EnumerationType.create(
            ImmutableMap.of("MIN", Integer.MIN_VALUE, "NEG", -5, "MAX", Integer.MAX_VALUE));
    assertSame(negativeId.valueOf(Integer.MIN_VALUE), negativeId.valueOf("MIN"));
    assertSame(negativeId.valueOf(-5), negativeId.valueOf("NEG"));
    assertSame(negativeId.valueOf(Integer.MAX_VALUE), negativeId.valueOf("MAX"));
    assertEquals("MIN", negativeId.getEnumName(Integer.MIN_VALUE));
    assertEquals("NEG", negativeId.getEnumName(-5));
    assertEquals("MAX", negativeId.getEnumName(Integer.MAX_VALUE));
    assertNull(negativeId.getEnumName(0));

    // Sparse: max <= 256 but exceeds max(size * 2, 64).
    EnumerationType sparseRatio = EnumerationType.create(ImmutableMap.of("A", 0, "B", 100));
    assertSame(sparseRatio.valueOf(100), sparseRatio.valueOf("B"));
    assertEquals("B", sparseRatio.getEnumName(100));
    assertNull(sparseRatio.getEnumName(50));

    // Empty enum.
    EnumerationType empty = EnumerationType.create(Collections.emptyMap());
    assertNull(empty.getEnumName(0));
    assertEquals(new EnumerationType.Value(0), empty.valueOf(0));
  }

  @Test
  public void testEnumerationReadsPreviouslySerializedForm() throws Exception {
    // An EnumerationType serialized before a static initializer was added.
    byte[] serialized =
        Base64.getDecoder()
            .decode(
                "rO0ABXNyADhvcmcuYXBhY2hlLmJlYW0uc2RrLnNjaGVtYXMubG9naWNhbHR5cGVzLkVudW1l"
                    + "cmF0aW9uVHlwZdLKpuy1JYs8AgACTAAKZW51bVZhbHVlc3QAIUxjb20vZ29vZ2xlL2NvbW1v"
                    + "bi9jb2xsZWN0L0JpTWFwO0wABnZhbHVlc3QAEExqYXZhL3V0aWwvTGlzdDt4cHNyADdjb20u"
                    + "Z29vZ2xlLmNvbW1vbi5jb2xsZWN0LkltbXV0YWJsZUJpTWFwJFNlcmlhbGl6ZWRGb3JtAAAA"
                    + "AAAAAAACAAB4cgA1Y29tLmdvb2dsZS5jb21tb24uY29sbGVjdC5JbW11dGFibGVNYXAkU2Vy"
                    + "aWFsaXplZEZvcm0AAAAAAAAAAAIAAkwABGtleXN0ABJMamF2YS9sYW5nL09iamVjdDtMAAZ2"
                    + "YWx1ZXNxAH4ABnhwdXIAE1tMamF2YS5sYW5nLk9iamVjdDuQzlifEHMpbAIAAHhwAAAAAnQA"
                    + "BUZJUlNUdAAGU0VDT05EdXEAfgAIAAAAAnNyABFqYXZhLmxhbmcuSW50ZWdlchLioKT3gYc4"
                    + "AgABSQAFdmFsdWV4cgAQamF2YS5sYW5nLk51bWJlcoaslR0LlOCLAgAAeHAAAAABc3EAfgAN"
                    + "AAAAAnNyABNqYXZhLnV0aWwuQXJyYXlMaXN0eIHSHZnHYZ0DAAFJAARzaXpleHAAAAACdwQA"
                    + "AAACcQB+AApxAH4AC3g=");
    EnumerationType deserialized;
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(serialized))) {
      deserialized = (EnumerationType) in.readObject();
    }
    assertEquals(
        -3257607844867503300L,
        ObjectStreamClass.lookup(EnumerationType.class).getSerialVersionUID());
    assertEquals(1, deserialized.valueOf("FIRST").getValue());
    assertSame(deserialized.valueOf(1), deserialized.valueOf("FIRST"));
    assertEquals("SECOND", deserialized.toString(deserialized.valueOf(2)));
    assertEquals(Integer.valueOf(2), deserialized.toBaseType(deserialized.valueOf("SECOND")));
    assertEquals(deserialized.valueOf(1), deserialized.toInputType(1));
  }

  @Test
  public void testOneOfAllScalarTypes() {
    OneOfType oneOf =
        OneOfType.create(
            Field.of("str", FieldType.STRING),
            Field.of("i64", FieldType.INT64),
            Field.of("i32", FieldType.INT32),
            Field.of("dbl", FieldType.DOUBLE),
            Field.of("flt", FieldType.FLOAT),
            Field.of("bool", FieldType.BOOLEAN),
            Field.of("b", FieldType.BYTE),
            Field.of("i16", FieldType.INT16),
            Field.of("dec", FieldType.DECIMAL),
            Field.of("bytes", FieldType.BYTES),
            Field.of("dt", FieldType.DATETIME));

    org.joda.time.Instant jodaInstant = new org.joda.time.Instant(1_700_000_000_000L);
    org.joda.time.DateTime jodaDateTime =
        new org.joda.time.DateTime(1_700_000_000_500L, DateTimeZone.UTC);

    Map<String, Object> scalarValues =
        ImmutableMap.<String, Object>builder()
            .put("str", "hello")
            .put("i64", 1234567890123L)
            .put("i32", 42)
            .put("dbl", 3.14)
            .put("flt", 2.5f)
            .put("bool", true)
            .put("b", (byte) 7)
            .put("i16", (short) 300)
            .put("dec", new BigDecimal("12.34"))
            .put("bytes", new byte[] {1, 2, 3})
            .put("dt", jodaInstant)
            .build();

    for (Map.Entry<String, Object> entry : scalarValues.entrySet()) {
      Value val = oneOf.createValue(entry.getKey(), entry.getValue());
      assertEquals(
          oneOf.getOneOfSchema().getField(entry.getKey()).getType(), oneOf.getFieldType(val));
      Row baseRow = oneOf.toBaseType(val);
      Value decoded = oneOf.toInputType(baseRow);
      assertEquals(val.getCaseType(), decoded.getCaseType());
      if (entry.getValue() instanceof byte[]) {
        assertArrayEquals((byte[]) entry.getValue(), (byte[]) decoded.getValue());
      } else {
        assertEquals(entry.getValue(), decoded.getValue());
        assertEquals(val, decoded);
        assertEquals(Objects.hash(val.getCaseType(), val.getValue()), val.hashCode());
      }
    }

    // ByteBuffer coercion on BYTES branch matches Row.Builder parity (array() semantics, including
    // unflipped and sliced buffers).
    ByteBuffer unflipped = ByteBuffer.allocate(4).putInt(42);
    assertArrayEquals(
        unflipped.array(),
        (byte[])
            oneOf.toInputType(oneOf.toBaseType(oneOf.createValue("bytes", unflipped))).getValue());
    ByteBuffer sliced = ByteBuffer.wrap(new byte[] {9, 10, 11, 12, 13});
    sliced.position(1);
    sliced.limit(4);
    assertArrayEquals(
        new byte[] {9, 10, 11, 12, 13},
        (byte[])
            oneOf.toInputType(oneOf.toBaseType(oneOf.createValue("bytes", sliced))).getValue());

    // AbstractInstant (non-Instant) coercion on DATETIME branch succeeds, while a custom
    // non-AbstractInstant ReadableInstant throws ClassCastException (matching Row.Builder).
    Value dtVal = oneOf.createValue("dt", jodaDateTime);
    Value dtDecoded = oneOf.toInputType(oneOf.toBaseType(dtVal));
    assertEquals(jodaDateTime.toInstant(), dtDecoded.getValue());
    ReadableInstant customReadableInstant =
        new ReadableInstant() {
          @Override
          public long getMillis() {
            return 1000L;
          }

          @Override
          public Chronology getChronology() {
            return jodaDateTime.getChronology();
          }

          @Override
          public DateTimeZone getZone() {
            return DateTimeZone.UTC;
          }

          @Override
          public int get(DateTimeFieldType type) {
            return 0;
          }

          @Override
          public boolean isSupported(DateTimeFieldType field) {
            return false;
          }

          @Override
          public org.joda.time.Instant toInstant() {
            return new org.joda.time.Instant(1000L);
          }

          @Override
          public boolean isEqual(ReadableInstant instant) {
            return false;
          }

          @Override
          public boolean isAfter(ReadableInstant instant) {
            return false;
          }

          @Override
          public boolean isBefore(ReadableInstant instant) {
            return false;
          }

          @Override
          public int compareTo(ReadableInstant o) {
            return 0;
          }
        };
    assertThrows(
        ClassCastException.class,
        () -> oneOf.toBaseType(oneOf.createValue("dt", customReadableInstant)));

    // HashCode parity with Objects.hash(caseType, value), including null components.
    assertNotEquals(oneOf.createValue("str", "a"), oneOf.createValue("str", "b"));
    assertEquals(
        Objects.hash(oneOf.getCaseEnumType().valueOf("str"), null),
        new Value(oneOf.getCaseEnumType().valueOf("str"), null).hashCode());
    assertEquals(Objects.hash(null, "a"), new Value(null, "a").hashCode());
  }

  @Test
  public void testOneOfFallbackAndComplexTypes() {
    Schema nestedSchema = Schema.builder().addStringField("s").build();
    OneOfType oneOf =
        OneOfType.create(
            Field.of("str", FieldType.STRING),
            Field.of("i64", FieldType.INT64),
            Field.of("i32", FieldType.INT32),
            Field.of("dbl", FieldType.DOUBLE),
            Field.of("flt", FieldType.FLOAT),
            Field.of("bool", FieldType.BOOLEAN),
            Field.of("b", FieldType.BYTE),
            Field.of("i16", FieldType.INT16),
            Field.of("dec", FieldType.DECIMAL),
            Field.of("bytes", FieldType.BYTES),
            Field.of("dt", FieldType.DATETIME),
            Field.of("row", FieldType.row(nestedSchema)),
            Field.of("arr", FieldType.array(FieldType.STRING)),
            Field.of("map", FieldType.map(FieldType.STRING, FieldType.INT32)),
            Field.of("uuid", FieldType.logicalType(new UuidLogicalType())),
            Field.of("num", FieldType.logicalType(FixedPrecisionNumeric.of(5, 2))));

    // ROW and LOGICAL_TYPE fast paths, plus ARRAY/MAP fallback Row.Builder path.
    Row nested = Row.withSchema(nestedSchema).addValue("inner").build();
    assertEquals(
        nested, oneOf.toInputType(oneOf.toBaseType(oneOf.createValue("row", nested))).getValue());
    assertEquals(
        Arrays.asList("x", "y"),
        oneOf
            .toInputType(oneOf.toBaseType(oneOf.createValue("arr", Arrays.asList("x", "y"))))
            .getValue());
    assertEquals(
        ImmutableMap.of("k", 1),
        oneOf
            .toInputType(oneOf.toBaseType(oneOf.createValue("map", ImmutableMap.of("k", 1))))
            .getValue());
    UUID uuid = UUID.randomUUID();
    assertEquals(
        uuid, oneOf.toInputType(oneOf.toBaseType(oneOf.createValue("uuid", uuid))).getValue());
    BigDecimal validDec = new BigDecimal("12.34");
    assertEquals(
        validDec,
        oneOf.toInputType(oneOf.toBaseType(oneOf.createValue("num", validDec))).getValue());
    assertThrows(
        IllegalArgumentException.class,
        () -> oneOf.toBaseType(oneOf.createValue("num", new BigDecimal("123456"))));

    // Null value in Value bypasses fast path cleanly and yields an all-null row.
    Row nullRow = oneOf.toBaseType(new Value(oneOf.getCaseEnumType().valueOf("str"), null));
    assertThrows(IllegalArgumentException.class, () -> oneOf.toInputType(nullRow));

    // Type mismatches on every fast-path branch throw ClassCastException.
    Object badValue = new Object();
    for (String field :
        Arrays.asList(
            "str", "i64", "i32", "dbl", "flt", "bool", "b", "i16", "dec", "bytes", "dt", "row",
            "uuid")) {
      assertThrows(
          ClassCastException.class, () -> oneOf.toBaseType(oneOf.createValue(field, badValue)));
    }
  }

  @Test
  public void testOneOfSparseGapsErrorsAndSerialization() throws Exception {
    // Dense with gap and non-monotonic enum IDs: indices 3 and 1 (gaps at 0 and 2).
    OneOfType denseGap =
        OneOfType.create(
            Arrays.asList(Field.of("a", FieldType.STRING), Field.of("b", FieldType.INT32)),
            ImmutableMap.of("a", 3, "b", 1));
    assertEquals(
        "a",
        denseGap
            .getCaseEnumType()
            .toString(
                denseGap
                    .toInputType(denseGap.toBaseType(denseGap.createValue(3, "v")))
                    .getCaseType()));
    assertEquals(
        42, denseGap.toInputType(denseGap.toBaseType(denseGap.createValue(1, 42))).getValue());
    assertThrows(
        IllegalArgumentException.class,
        () -> denseGap.toBaseType(new Value(new EnumerationType.Value(-1), "v")));
    assertThrows(
        IllegalArgumentException.class,
        () -> denseGap.toBaseType(new Value(new EnumerationType.Value(2), "v")));
    assertThrows(
        IllegalArgumentException.class,
        () -> denseGap.toBaseType(new Value(new EnumerationType.Value(10), "v")));

    // Error cases on toInputType: zero fields set and multiple fields set.
    Row emptyUnionRow = Row.withSchema(denseGap.getOneOfSchema()).addValues(null, null).build();
    assertThrows(IllegalArgumentException.class, () -> denseGap.toInputType(emptyUnionRow));
    Row multiUnionRow = Row.withSchema(denseGap.getOneOfSchema()).addValues("s", 1).build();
    assertThrows(IllegalArgumentException.class, () -> denseGap.toInputType(multiUnionRow));

    // Sparse: ID > 256.
    OneOfType sparseLarge =
        OneOfType.create(
            Arrays.asList(Field.of("a", FieldType.STRING), Field.of("b", FieldType.INT32)),
            ImmutableMap.of("a", 10, "b", 500));
    Value sparseVal = sparseLarge.createValue(500, 99);
    assertEquals(sparseVal, sparseLarge.toInputType(sparseLarge.toBaseType(sparseVal)));
    assertEquals(FieldType.INT32.withNullable(true), sparseLarge.getFieldType(sparseVal));
    assertThrows(
        IllegalArgumentException.class,
        () -> sparseLarge.toBaseType(new Value(new EnumerationType.Value(999), 1)));

    // Sparse: negative and extreme int IDs (exercises overflow-safe packed sorting & binary
    // search).
    OneOfType sparseNeg =
        OneOfType.create(
            Arrays.asList(
                Field.of("min", FieldType.STRING),
                Field.of("neg", FieldType.STRING),
                Field.of("max", FieldType.INT32)),
            ImmutableMap.of("min", Integer.MIN_VALUE, "neg", -1, "max", Integer.MAX_VALUE));
    assertEquals(
        "lo",
        sparseNeg
            .toInputType(sparseNeg.toBaseType(sparseNeg.createValue(Integer.MIN_VALUE, "lo")))
            .getValue());
    assertEquals(
        "ok",
        sparseNeg.toInputType(sparseNeg.toBaseType(sparseNeg.createValue(-1, "ok"))).getValue());
    assertEquals(
        9,
        sparseNeg
            .toInputType(sparseNeg.toBaseType(sparseNeg.createValue(Integer.MAX_VALUE, 9)))
            .getValue());

    // Sparse: max <= 256 but exceeds max(fieldCount * 2, 64).
    OneOfType sparseRatio =
        OneOfType.create(
            Arrays.asList(Field.of("a", FieldType.STRING), Field.of("b", FieldType.INT32)),
            ImmutableMap.of("a", 0, "b", 100));
    assertEquals(
        7,
        sparseRatio
            .toInputType(sparseRatio.toBaseType(sparseRatio.createValue(100, 7)))
            .getValue());

    // Empty OneOfType.
    OneOfType emptyOneOf = OneOfType.create(Collections.emptyList());
    assertThrows(
        IllegalArgumentException.class,
        () -> emptyOneOf.toBaseType(new Value(new EnumerationType.Value(0), "x")));

    // Pinned serialVersionUID matches pre-change default UID.
    assertEquals(
        1082865313802084943L, ObjectStreamClass.lookup(OneOfType.class).getSerialVersionUID());

    // Java serialization round-trip rebuilds transient lookupCache for both dense and sparse.
    OneOfType deserializedDense = javaSerializationRoundTrip(denseGap);
    assertEquals(denseGap.getBaseType(), deserializedDense.getBaseType());
    assertEquals(
        "hello",
        deserializedDense
            .toInputType(deserializedDense.toBaseType(deserializedDense.createValue("a", "hello")))
            .getValue());

    OneOfType deserializedSparse = javaSerializationRoundTrip(sparseLarge);
    assertEquals(sparseLarge.getBaseType(), deserializedSparse.getBaseType());
    assertEquals(
        sparseVal, deserializedSparse.toInputType(deserializedSparse.toBaseType(sparseVal)));
  }

  @Test
  public void testMicrosInstantAndNanosTypeSerialization() throws Exception {
    MicrosInstant microsInstant = new MicrosInstant();
    Instant instant = Instant.ofEpochSecond(1_700_000_000L, 123_456_000);
    Row baseRow = microsInstant.toBaseType(instant);
    assertEquals(instant, microsInstant.toInputType(baseRow));
    assertEquals(baseRow.getSchema(), microsInstant.getBaseType().getRowSchema());
    // Second call hits cached baseType.
    assertSame(microsInstant.getBaseType(), microsInstant.getBaseType());
    // Large micros (> Integer.MAX_VALUE / 1000) exercises 64-bit 1000L multiplication without int
    // overflow.
    Row largeMicrosRow = Row.withSchema(baseRow.getSchema()).addValues(100L, 5_000_000).build();
    assertEquals(Instant.ofEpochSecond(105L, 0), microsInstant.toInputType(largeMicrosRow));
    // Sub-microsecond precision throws AssertionError.
    assertThrows(
        AssertionError.class,
        () -> microsInstant.toBaseType(Instant.ofEpochSecond(1_700_000_000L, 123_456_789)));

    // Deserialized MicrosInstant, NanosInstant, and NanosDuration rebuild transient cachedBaseType.
    MicrosInstant deserializedMicros = javaSerializationRoundTrip(microsInstant);
    assertEquals(microsInstant.getBaseType(), deserializedMicros.getBaseType());
    assertEquals(instant, deserializedMicros.toInputType(deserializedMicros.toBaseType(instant)));

    NanosInstant nanosInstant = new NanosInstant();
    NanosInstant deserializedNanos = javaSerializationRoundTrip(nanosInstant);
    assertEquals(nanosInstant.getBaseType(), deserializedNanos.getBaseType());
    assertSame(deserializedNanos.getBaseType(), deserializedNanos.getBaseType());

    NanosDuration nanosDuration = new NanosDuration();
    NanosDuration deserializedDuration = javaSerializationRoundTrip(nanosDuration);
    assertEquals(nanosDuration.getBaseType(), deserializedDuration.getBaseType());
    Duration dur = Duration.ofSeconds(12, 345);
    assertEquals(dur, deserializedDuration.toInputType(deserializedDuration.toBaseType(dur)));
  }

  @Test
  public void testDateTimeAndUuidFallbackFieldOrder() {
    // DateTime with non-standard field order and structurally equal separate Schema instance both
    // exercise the by-name lookup fallback.
    Schema reversedDateTimeSchema =
        Schema.builder()
            .addInt64Field(DateTime.TIME_FIELD_NAME)
            .addInt64Field(DateTime.DATE_FIELD_NAME)
            .build();
    LocalDateTime ldt = LocalDateTime.of(2020, 8, 13, 14, 15, 16, 123_000_000);
    Row reversedDateTimeRow =
        Row.withSchema(reversedDateTimeSchema)
            .addValues(ldt.toLocalTime().toNanoOfDay(), ldt.toLocalDate().toEpochDay())
            .build();
    assertEquals(DateTime.DATETIME_SCHEMA, DateTime.MILLIS.getBaseType().getRowSchema());
    assertEquals(ldt, DateTime.MILLIS.toInputType(reversedDateTimeRow));
    Schema distinctDateTimeSchema =
        Schema.builder()
            .addInt64Field(DateTime.DATE_FIELD_NAME)
            .addInt64Field(DateTime.TIME_FIELD_NAME)
            .build();
    Row distinctDateTimeRow =
        Row.withSchema(distinctDateTimeSchema)
            .addValues(ldt.toLocalDate().toEpochDay(), ldt.toLocalTime().toNanoOfDay())
            .build();
    assertEquals(ldt, DateTime.MILLIS.toInputType(distinctDateTimeRow));

    // Malformed DateTime rows: Time is validated before Date is read, and nullable nulls throw.
    Schema timeOnlySchema =
        Schema.builder().addNullableInt64Field(DateTime.TIME_FIELD_NAME).build();
    IllegalArgumentException missingTimeEx =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                DateTime.MILLIS.toInputType(Row.withSchema(timeOnlySchema).addValue(null).build()));
    assertEquals(
        "While trying to convert to LocalDateTime: Row missing time field",
        missingTimeEx.getMessage());
    Schema nullableDateTimeSchema =
        Schema.builder()
            .addNullableInt64Field(DateTime.DATE_FIELD_NAME)
            .addNullableInt64Field(DateTime.TIME_FIELD_NAME)
            .build();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            DateTime.MILLIS.toInputType(
                Row.withSchema(nullableDateTimeSchema).addValues(null, 0L).build()));

    // UuidLogicalType with reversed field order, structurally equal separate Schema, and nulls.
    UuidLogicalType uuidType = new UuidLogicalType();
    UUID uuid = UUID.randomUUID();
    Schema reversedUuidSchema =
        Schema.builder()
            .addInt64Field(UuidLogicalType.LEAST_SIGNIFICANT_BITS_FIELD_NAME)
            .addInt64Field(UuidLogicalType.MOST_SIGNIFICANT_BITS_FIELD_NAME)
            .build();
    Row reversedUuidRow =
        Row.withSchema(reversedUuidSchema)
            .addValues(uuid.getLeastSignificantBits(), uuid.getMostSignificantBits())
            .build();
    assertEquals(uuid, uuidType.toInputType(reversedUuidRow));
    Schema nullableUuidSchema =
        Schema.builder()
            .addNullableInt64Field(UuidLogicalType.MOST_SIGNIFICANT_BITS_FIELD_NAME)
            .addNullableInt64Field(UuidLogicalType.LEAST_SIGNIFICANT_BITS_FIELD_NAME)
            .build();
    assertThrows(
        IllegalStateException.class,
        () -> uuidType.toInputType(Row.withSchema(nullableUuidSchema).addValues(null, 1L).build()));
    assertThrows(
        IllegalStateException.class,
        () -> uuidType.toInputType(Row.withSchema(nullableUuidSchema).addValues(1L, null).build()));
  }

  @Test
  public void testFixedPrecisionNumericEdgeCases() throws Exception {
    FixedPrecisionNumeric numeric = FixedPrecisionNumeric.of(5, 2);
    // Null base passes through.
    assertNull(numeric.toInputType(null));
    // Scale > configured scale (3 > 2), precision <= 5, rounds losslessly (1.200 == 1.2).
    BigDecimal trailingZeros = new BigDecimal("1.200");
    assertEquals(trailingZeros, numeric.toInputType(trailingZeros));
    // Second call reuses cached MathContext.
    assertEquals(trailingZeros, numeric.toInputType(trailingZeros));
    // Overflow after deserialization rebuilds transient MathContext.
    FixedPrecisionNumeric deserialized = javaSerializationRoundTrip(numeric);
    assertThrows(
        IllegalArgumentException.class, () -> deserialized.toInputType(new BigDecimal("123456")));
  }

  @Test
  public void testTimestampMissingFieldsAndSerialization() throws Exception {
    // Missing subseconds (precision < 5, INT16) and missing seconds.
    Schema nullableSmallSchema =
        Schema.builder()
            .addNullableInt64Field("seconds")
            .addNullableInt16Field("subseconds")
            .build();
    Row missingSmallSub = Row.withSchema(nullableSmallSchema).addValues(100L, null).build();
    assertThrows(
        IllegalArgumentException.class, () -> Timestamp.MILLIS.toInputType(missingSmallSub));
    Row missingSeconds = Row.withSchema(nullableSmallSchema).addValues(null, (short) 5).build();
    assertThrows(
        IllegalArgumentException.class, () -> Timestamp.MILLIS.toInputType(missingSeconds));

    // Missing subseconds (precision >= 5, INT32).
    Schema nullableLargeSchema =
        Schema.builder()
            .addNullableInt64Field("seconds")
            .addNullableInt32Field("subseconds")
            .build();
    Row missingLargeSub = Row.withSchema(nullableLargeSchema).addValues(100L, null).build();
    assertThrows(
        IllegalArgumentException.class, () -> Timestamp.MICROS.toInputType(missingLargeSub));

    // Deserialized Timestamp rebuilds transient cachedBaseType.
    Timestamp deserialized = javaSerializationRoundTrip(Timestamp.MICROS);
    assertEquals(Timestamp.MICROS.getBaseType(), deserialized.getBaseType());
    assertSame(deserialized.getBaseType(), deserialized.getBaseType());
  }

  @Test
  public void testAdditionalLogicalTypeOptimizationsAndEdgeCases() {
    // NanosType / NanosInstant / NanosDuration SUIDs preserved and schemas shared across instances.
    assertEquals(
        5761878861761977356L, ObjectStreamClass.lookup(NanosType.class).getSerialVersionUID());
    assertEquals(
        -2593349326733235392L, ObjectStreamClass.lookup(NanosInstant.class).getSerialVersionUID());
    assertEquals(
        -885767730344906646L, ObjectStreamClass.lookup(NanosDuration.class).getSerialVersionUID());
    assertSame(new MicrosInstant().getBaseType(), new MicrosInstant().getBaseType());
    assertSame(new NanosInstant().getBaseType(), new NanosInstant().getBaseType());
    assertSame(new NanosDuration().getBaseType(), new NanosDuration().getBaseType());

    // DateTime singleton caching & positional fast path on structurally equal separate Schema.
    assertSame(DateTime.MILLIS, DateTime.of(3));
    assertSame(DateTime.of(""), DateTime.of(""));
    assertThrows(IllegalArgumentException.class, () -> DateTime.of(-1));
    assertThrows(IllegalArgumentException.class, () -> DateTime.of(10));
    Schema separateDateTimeSchema =
        Schema.builder()
            .addInt64Field(DateTime.DATE_FIELD_NAME)
            .addInt64Field(DateTime.TIME_FIELD_NAME)
            .build();
    LocalDateTime preEpochDt = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123_000_000);
    Row separateDtRow =
        Row.withSchema(separateDateTimeSchema)
            .addValues(
                preEpochDt.toLocalDate().toEpochDay(), preEpochDt.toLocalTime().toNanoOfDay())
            .build();
    assertEquals(preEpochDt, DateTime.MILLIS.toInputType(separateDtRow));
    Row badSeparateDtRow =
        Row.withSchema(separateDateTimeSchema)
            .addValues(preEpochDt.toLocalDate().toEpochDay(), 123_456_789L)
            .build();
    assertThrows(
        IllegalArgumentException.class, () -> DateTime.MILLIS.toInputType(badSeparateDtRow));

    // UuidLogicalType positional fast path on structurally equal separate Schema.
    UUID uuid = UUID.randomUUID();
    Schema separateUuidSchema =
        Schema.builder()
            .addInt64Field(UuidLogicalType.MOST_SIGNIFICANT_BITS_FIELD_NAME)
            .addInt64Field(UuidLogicalType.LEAST_SIGNIFICANT_BITS_FIELD_NAME)
            .build();
    Row separateUuidRow =
        Row.withSchema(separateUuidSchema)
            .addValues(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits())
            .build();
    assertEquals(uuid, new UuidLogicalType().toInputType(separateUuidRow));

    // EnumerationType null name lookup and exact 256 (dense) vs 257 (sparse) threshold.
    Map<String, Integer> map256 = new HashMap<>();
    Map<String, Integer> map257 = new HashMap<>();
    for (int i = 0; i <= 128; i++) {
      int id = i * 2;
      map256.put("E_" + id, id);
      map257.put("E_" + id, id == 256 ? 257 : id);
    }
    EnumerationType dense256 = EnumerationType.create(map256);
    EnumerationType sparse257 = EnumerationType.create(map257);
    assertSame(dense256.valueOf(256), dense256.valueOf("E_256"));
    assertEquals("E_256", dense256.getEnumName(256));
    assertThrows(IllegalArgumentException.class, () -> dense256.valueOf((String) null));
    assertSame(sparse257.valueOf(257), sparse257.valueOf("E_256"));
    assertEquals("E_256", sparse257.getEnumName(257));
    assertThrows(IllegalArgumentException.class, () -> sparse257.valueOf((String) null));

    // OneOfType ByteBuffer fast path, null value fast path, ITERABLE, nested OneOfType, and
    // non-RowWithStorage (RowWithGetters) toInputType.
    OneOfType innerOneOf =
        OneOfType.create(Field.of("a", FieldType.STRING), Field.of("b", FieldType.INT32));
    OneOfType outerOneOf =
        OneOfType.create(
            Field.of("bytes", FieldType.BYTES),
            Field.of("iter", FieldType.iterable(FieldType.STRING)),
            Field.of("nested", FieldType.logicalType(innerOneOf)));
    byte[] payload = new byte[] {1, 2, 3};
    Row bbRow = outerOneOf.toBaseType(outerOneOf.createValue("bytes", ByteBuffer.wrap(payload)));
    assertArrayEquals(payload, (byte[]) outerOneOf.toInputType(bbRow).getValue());
    Row nullValRow =
        outerOneOf.toBaseType(
            new OneOfType.Value(outerOneOf.getCaseEnumType().valueOf("bytes"), null));
    assertNull(nullValRow.getValue(0));
    assertNull(nullValRow.getValue(1));
    assertNull(nullValRow.getValue(2));
    Row iterRow = outerOneOf.toBaseType(outerOneOf.createValue("iter", Arrays.asList("x", "y")));
    assertEquals(Arrays.asList("x", "y"), outerOneOf.toInputType(iterRow).getValue());
    OneOfType.Value innerVal = innerOneOf.createValue("a", "hello");
    Row nestedRow = outerOneOf.toBaseType(outerOneOf.createValue("nested", innerVal));
    assertEquals(innerVal, outerOneOf.toInputType(nestedRow).getValue());

    // Non-RowWithStorage (RowWithGetters) exercises the fallback loop in OneOfType.toInputType.
    Row gettersRow =
        Row.withSchema(innerOneOf.getOneOfSchema())
            .withFieldValueGetters(
                (typeDesc, schema) ->
                    Arrays.asList(
                        new FieldValueGetter<String, Object>() {
                          @Override
                          public Object get(String target) {
                            return target;
                          }

                          @Override
                          public String name() {
                            return "a";
                          }
                        },
                        new FieldValueGetter<String, Object>() {
                          @Override
                          public Object get(String target) {
                            return null;
                          }

                          @Override
                          public String name() {
                            return "b";
                          }
                        }),
                "fromGetters",
                TypeDescriptor.of(String.class));
    assertEquals(innerOneOf.createValue("a", "fromGetters"), innerOneOf.toInputType(gettersRow));

    // FixedPrecisionNumeric: precision > configured but lossless trailing zeros, precision == 0,
    // and invalid precision < -1.
    FixedPrecisionNumeric numeric52 = FixedPrecisionNumeric.of(5, 2);
    BigDecimal wideTrailingZeros = new BigDecimal("1.200000");
    assertEquals(wideTrailingZeros, numeric52.toInputType(wideTrailingZeros));
    FixedPrecisionNumeric unlimited = FixedPrecisionNumeric.of(0, 0);
    assertEquals(new BigDecimal("1234567890"), unlimited.toInputType(new BigDecimal("1234567890")));
    FixedPrecisionNumeric invalidPrec = FixedPrecisionNumeric.of(-2, 0);
    assertThrows(
        IllegalArgumentException.class, () -> invalidPrec.toInputType(new BigDecimal("1")));
  }
}
