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
package org.apache.beam.sdk.schemas.variant;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.FixedPrecisionNumeric;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.schemas.logicaltypes.VariableString;
import org.apache.beam.sdk.values.Row;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link Variant#get(String, FieldType)} and {@link Variant#tryGet}. */
@RunWith(JUnit4.class)
public class VariantTypedGetTest {
  private static final byte[] EMPTY_METADATA = new byte[] {1, 0, 0};

  private static Variant vector(String name) {
    return Variant.of(ParquetTestingVectors.metadata(name), ParquetTestingVectors.value(name));
  }

  private static Variant floatVariant(float value) {
    ByteBuffer buf = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN);
    buf.put((byte) VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_FLOAT));
    buf.putFloat(value);
    return Variant.of(EMPTY_METADATA, buf.array());
  }

  private static Variant doubleVariant(double value) {
    ByteBuffer buf = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN);
    buf.put((byte) VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_DOUBLE));
    buf.putDouble(value);
    return Variant.of(EMPTY_METADATA, buf.array());
  }

  @Test
  public void testPrimitiveAndNumericConversions() {
    Variant v =
        Variant.parseJson(
            "{\"id\": 42, \"wholeDecimal\": 42.00, \"amount\": 19.99, \"big\": 300,"
                + " \"dbl\": 1.5e2, \"ok\": true, \"user\": \"amy\", \"tags\": [\"a\", \"b\"],"
                + " \"none\": null}");

    assertEquals(Byte.valueOf((byte) 42), v.get("$.id", FieldType.BYTE));
    assertEquals(Short.valueOf((short) 42), v.get("$.id", FieldType.INT16));
    assertEquals(Integer.valueOf(42), v.get("$.id", FieldType.INT32));
    assertEquals(Long.valueOf(42), v.get("$.id", FieldType.INT64));
    assertEquals(Long.valueOf(42), v.get("$.wholeDecimal", FieldType.INT64));
    assertEquals(42.0f, (Float) v.get("$.id", FieldType.FLOAT), 0.0f);
    assertEquals(19.99, (Double) v.get("$.amount", FieldType.DOUBLE), 0.0);
    assertEquals(new BigDecimal("19.99"), v.get("$.amount", FieldType.DECIMAL));
    assertEquals(new BigDecimal("150.0"), v.get("$.dbl", FieldType.DECIMAL));
    assertEquals(Boolean.TRUE, v.get("$.ok", FieldType.BOOLEAN));
    assertEquals("amy", v.get("$.user", FieldType.STRING));

    // Non-string values convert to their JSON text.
    assertEquals("42", v.get("$.id", FieldType.STRING));
    assertEquals("[\"a\",\"b\"]", v.get("$.tags", FieldType.STRING));

    // Sub-Variants.
    Variant tags = v.get("$.tags", FieldType.logicalType(SqlTypes.VARIANT));
    assertTrue(Variant.logicallyEqual(Variant.parseJson("[\"a\",\"b\"]"), tags));

    // Missing path and Variant null both return null.
    assertNull(v.get("$.missing", FieldType.INT64));
    assertNull(v.get("$.none", FieldType.INT64));
    assertNull(v.get("$.none", FieldType.logicalType(SqlTypes.VARIANT)));
  }

  @Test
  public void testFailedCastsAndTryGet() {
    Variant v =
        Variant.parseJson("{\"amount\": 19.99, \"big\": 300, \"dbl\": 1.0e0, \"user\": \"amy\"}");

    // Wrong type, fractional decimal, range overflow, and inexact floating-point to integer.
    assertThrows(IllegalArgumentException.class, () -> v.get("$.user", FieldType.INT64));
    assertThrows(IllegalArgumentException.class, () -> v.get("$.amount", FieldType.INT64));
    assertThrows(IllegalArgumentException.class, () -> v.get("$.big", FieldType.BYTE));
    assertThrows(IllegalArgumentException.class, () -> v.get("$.dbl", FieldType.INT64));

    assertNull(v.tryGet("$.user", FieldType.INT64));
    assertNull(v.tryGet("$.amount", FieldType.INT64));
    assertNull(v.tryGet("$.big", FieldType.BYTE));
    assertNull(v.tryGet("$.dbl", FieldType.INT64));
    assertEquals(Long.valueOf(300), v.tryGet("$.big", FieldType.INT64));

    // Non-finite floats/doubles cannot convert to DECIMAL, finite floats keep shortest decimal.
    Variant nan = doubleVariant(Double.NaN);
    Variant inf = doubleVariant(Double.POSITIVE_INFINITY);
    Variant floatNan = floatVariant(Float.NaN);
    assertThrows(IllegalArgumentException.class, () -> nan.get("$", FieldType.DECIMAL));
    assertThrows(IllegalArgumentException.class, () -> inf.get("$", FieldType.DECIMAL));
    assertThrows(IllegalArgumentException.class, () -> floatNan.get("$", FieldType.DECIMAL));
    assertNull(nan.tryGet("$", FieldType.DECIMAL));
    assertNull(inf.tryGet("$", FieldType.DECIMAL));
    assertNull(floatNan.tryGet("$", FieldType.DECIMAL));
    assertEquals(Double.POSITIVE_INFINITY, (Double) inf.get("$", FieldType.DOUBLE), 0.0);

    Variant f123 = floatVariant(123.45f);
    assertEquals(new BigDecimal("123.45"), f123.get("$", FieldType.DECIMAL));
    assertEquals(
        new BigDecimal("123.45"),
        f123.get("$", FieldType.logicalType(FixedPrecisionNumeric.of(5, 2))));

    // Single-rounding DECIMAL and INT64 -> FLOAT.
    assertEquals(
        1.0000001f,
        (Float) Variant.parseJson("1.0000001788139343").get("$", FieldType.FLOAT),
        0.0f);
    assertEquals(
        Math.scalb(1.0f, 54) + Math.scalb(1.0f, 31),
        (Float) Variant.parseJson("18014401730707455").get("$", FieldType.FLOAT),
        0.0f);

    // Malformed paths still throw even for tryGet.
    assertThrows(IllegalArgumentException.class, () -> v.tryGet("user", FieldType.STRING));
  }

  @Test
  public void testTemporalBinaryUuidAndFixedPrecisionTypes() {
    assertEquals(
        LocalDate.of(2025, 4, 16),
        vector("primitive_date").get("$", FieldType.logicalType(SqlTypes.DATE)));
    assertEquals(
        Instant.parse("2025-04-16T16:34:56.780Z"),
        vector("primitive_timestamp").get("$", FieldType.logicalType(Timestamp.MICROS)));
    assertEquals(
        Instant.parse("2025-04-16T16:34:56.780Z"),
        vector("primitive_timestamp").get("$", FieldType.logicalType(new MicrosInstant())));
    assertEquals(
        Instant.parse("2025-04-16T16:34:56.780Z"),
        vector("primitive_timestamp").get("$", FieldType.logicalType(new NanosInstant())));
    assertEquals(
        org.joda.time.Instant.parse("2025-04-16T16:34:56.780Z"),
        vector("primitive_timestamp").get("$", FieldType.DATETIME));
    assertEquals(
        LocalDateTime.parse("2025-04-16T12:34:56.780"),
        vector("primitive_timestampntz").get("$", FieldType.logicalType(SqlTypes.DATETIME)));
    assertEquals(
        LocalTime.parse("12:33:54.123456"),
        vector("primitive_time").get("$", FieldType.logicalType(SqlTypes.TIME)));
    assertEquals(
        UUID.fromString("f24f9b64-81fa-49d1-b74e-8c09a6e31c56"),
        vector("primitive_uuid").get("$", FieldType.logicalType(SqlTypes.UUID)));
    assertArrayEquals(
        new byte[] {
          0x03,
          0x13,
          0x37,
          (byte) 0xde,
          (byte) 0xad,
          (byte) 0xbe,
          (byte) 0xef,
          (byte) 0xca,
          (byte) 0xfe
        },
        vector("primitive_binary").get("$", FieldType.BYTES));
    assertEquals(
        1234567936.0,
        ((Float) vector("primitive_float").get("$", FieldType.FLOAT)).doubleValue(),
        0.0);

    FieldType dec5 = FieldType.logicalType(FixedPrecisionNumeric.of(5, 2));
    Variant amount = Variant.parseJson("{\"ok\": 123.45, \"tooWide\": 123456.78}");
    assertEquals(new BigDecimal("123.45"), amount.get("$.ok", dec5));
    assertThrows(IllegalArgumentException.class, () -> amount.get("$.tooWide", dec5));
    assertNull(amount.tryGet("$.tooWide", dec5));

    assertNull(vector("primitive_date").tryGet("$", FieldType.logicalType(SqlTypes.UUID)));

    // Nanosecond timestamps: accepted by NANOS / unspecified DateTime, rejected by coarser types.
    Variant tsNanos = vector("primitive_timestamp_nanos");
    Instant expectedNanos = Instant.parse("2024-11-07T12:33:54.123456789Z");
    assertEquals(expectedNanos, tsNanos.get("$", FieldType.logicalType(new NanosInstant())));
    assertEquals(expectedNanos, tsNanos.get("$", FieldType.logicalType(Timestamp.NANOS)));
    assertThrows(
        IllegalArgumentException.class,
        () -> tsNanos.get("$", FieldType.logicalType(Timestamp.MICROS)));
    assertNull(tsNanos.tryGet("$", FieldType.logicalType(Timestamp.MICROS)));
    assertThrows(
        IllegalArgumentException.class,
        () -> tsNanos.get("$", FieldType.logicalType(new MicrosInstant())));
    assertNull(tsNanos.tryGet("$", FieldType.logicalType(new MicrosInstant())));

    Variant tsNtzNanos = vector("primitive_timestampntz_nanos");
    LocalDateTime expectedNtzNanos = LocalDateTime.parse("2024-11-07T12:33:54.123456789");
    assertEquals(expectedNtzNanos, tsNtzNanos.get("$", FieldType.logicalType(SqlTypes.DATETIME)));
    assertEquals(expectedNtzNanos, tsNtzNanos.get("$", FieldType.logicalType(DateTime.NANOS)));
    assertThrows(
        IllegalArgumentException.class,
        () -> tsNtzNanos.get("$", FieldType.logicalType(DateTime.MICROS)));
    assertNull(tsNtzNanos.tryGet("$", FieldType.logicalType(DateTime.MICROS)));

    // Extracted logical type values are accepted by Row.Builder without error.
    Schema rowSchema =
        Schema.builder()
            .addLogicalTypeField("ts_micros", Timestamp.MICROS)
            .addLogicalTypeField("ts_nanos", Timestamp.NANOS)
            .addLogicalTypeField("dt_nanos", DateTime.NANOS)
            .addLogicalTypeField("dec", FixedPrecisionNumeric.of(5, 2))
            .build();
    Row built =
        Row.withSchema(rowSchema)
            .addValues(
                vector("primitive_timestamp").get("$", FieldType.logicalType(Timestamp.MICROS)),
                tsNanos.get("$", FieldType.logicalType(Timestamp.NANOS)),
                tsNtzNanos.get("$", FieldType.logicalType(DateTime.NANOS)),
                amount.get("$.ok", dec5))
            .build();
    assertEquals(expectedNanos, built.getLogicalTypeValue("ts_nanos", Instant.class));
  }

  @Test
  public void testUnsupportedTargetTypesMalformedAndNullArguments() {
    Variant v = Variant.parseJson("{\"a\": [1, 2]}");
    FieldType arrayType = FieldType.array(FieldType.INT64);
    FieldType mapType = FieldType.map(FieldType.STRING, FieldType.INT64);
    FieldType rowType = FieldType.row(Schema.builder().addInt64Field("x").build());
    FieldType unsupportedLogical = FieldType.logicalType(VariableString.of(10));

    assertThrows(UnsupportedOperationException.class, () -> v.get("$.a", arrayType));
    assertThrows(UnsupportedOperationException.class, () -> v.tryGet("$.a", arrayType));
    assertThrows(UnsupportedOperationException.class, () -> v.get("$.missing", mapType));
    assertThrows(UnsupportedOperationException.class, () -> v.tryGet("$.missing", rowType));
    assertThrows(UnsupportedOperationException.class, () -> v.get("$.a", unsupportedLogical));
    assertThrows(UnsupportedOperationException.class, () -> v.tryGet("$.a", unsupportedLogical));
    assertThrows(NullPointerException.class, () -> v.get(null, FieldType.INT64));
    assertThrows(NullPointerException.class, () -> v.tryGet(null, FieldType.INT64));
    assertThrows(NullPointerException.class, () -> v.get("$", null));
    assertThrows(NullPointerException.class, () -> v.tryGet("$", null));

    // Corrupt Variant bytes must throw MalformedVariantException even for tryGet.
    ByteBuffer badTime = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN);
    badTime.put((byte) VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_TIME));
    badTime.putLong(-1L);
    Variant corrupt = Variant.of(EMPTY_METADATA, badTime.array());
    assertThrows(
        MalformedVariantException.class,
        () -> corrupt.get("$", FieldType.logicalType(SqlTypes.TIME)));
    assertThrows(
        MalformedVariantException.class,
        () -> corrupt.tryGet("$", FieldType.logicalType(SqlTypes.TIME)));
  }
}
