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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.util.SerializableUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for {@link Variant}, including conformance against the official vectors from <a
 * href="https://github.com/apache/parquet-testing/tree/master/variant">apache/parquet-testing</a>.
 */
@RunWith(JUnit4.class)
public class VariantTest {

  private static Variant vector(String name) {
    return Variant.of(ParquetTestingVectors.metadata(name), ParquetTestingVectors.value(name));
  }

  /**
   * Builds an object whose values are int8 integers. Keys are written to the dictionary in the
   * given order (so the dictionary may be unsorted), and field ids are ordered by key as the spec
   * requires.
   */
  private static Variant intObject(Map<String, Integer> fields) {
    return intObject(fields, VariantEncoding::compareKeys);
  }

  /** Like {@link #intObject(Map)}, with field ids ordered by {@code keyOrder}. */
  private static Variant intObject(Map<String, Integer> fields, Comparator<String> keyOrder) {
    List<String> dictionary = new ArrayList<>(fields.keySet());
    // Metadata: header, dictionary size, offsets, key bytes. Use 2-byte sizes and offsets.
    ByteArrayOutputStream keyBytes = new ByteArrayOutputStream();
    List<Integer> keyOffsets = new ArrayList<>();
    for (String key : dictionary) {
      keyOffsets.add(keyBytes.size());
      byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
      keyBytes.write(bytes, 0, bytes.length);
    }
    keyOffsets.add(keyBytes.size());
    ByteArrayOutputStream metadata = new ByteArrayOutputStream();
    metadata.write(0x01 | (1 << 6)); // version 1, unsorted, 2-byte offsets
    writeLe(metadata, dictionary.size(), 2);
    for (int offset : keyOffsets) {
      writeLe(metadata, offset, 2);
    }
    byte[] keys = keyBytes.toByteArray();
    metadata.write(keys, 0, keys.length);

    // Value: object with 4-byte element count, 2-byte field ids and 2-byte offsets.
    List<String> sortedKeys = new ArrayList<>(dictionary);
    sortedKeys.sort(keyOrder);
    int n = sortedKeys.size();
    ByteArrayOutputStream value = new ByteArrayOutputStream();
    int valueHeader = (1 << 4) | (1 << 2) | 1; // is_large, 2-byte ids, 2-byte offsets
    value.write((valueHeader << 2) | VariantEncoding.BASIC_TYPE_OBJECT);
    writeLe(value, n, 4);
    for (String key : sortedKeys) {
      writeLe(value, dictionary.indexOf(key), 2);
    }
    for (int i = 0; i <= n; i++) {
      writeLe(value, 2 * i, 2); // each int8 value is 2 bytes
    }
    for (String key : sortedKeys) {
      value.write(VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_INT8));
      value.write(fields.get(key));
    }
    return Variant.of(metadata.toByteArray(), value.toByteArray());
  }

  private static void writeLe(ByteArrayOutputStream out, int value, int size) {
    for (int i = 0; i < size; i++) {
      out.write(value >>> (8 * i));
    }
  }

  private static final byte[] EMPTY_METADATA = {0x01, 0x00, 0x00};

  // ---------------------------------------------------------------------------------------------
  // parquet-testing conformance vectors
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testConformancePrimitives() {
    assertTrue(vector("primitive_null").isVariantNull());
    assertTrue(vector("primitive_boolean_true").getBoolean());
    assertFalse(vector("primitive_boolean_false").getBoolean());

    assertEquals(VariantType.INT8, vector("primitive_int8").getType());
    assertEquals(42L, vector("primitive_int8").getLong());
    assertEquals(VariantType.INT16, vector("primitive_int16").getType());
    assertEquals(1234L, vector("primitive_int16").getLong());
    assertEquals(VariantType.INT32, vector("primitive_int32").getType());
    assertEquals(123456L, vector("primitive_int32").getLong());
    assertEquals(VariantType.INT64, vector("primitive_int64").getType());
    assertEquals(1234567890123456789L, vector("primitive_int64").getLong());

    assertEquals(VariantType.DOUBLE, vector("primitive_double").getType());
    assertEquals(1234567890.1234, vector("primitive_double").getDouble(), 0.0);
    assertEquals(VariantType.FLOAT, vector("primitive_float").getType());
    // The vector stores 1234567940 as a FLOAT, which rounds to exactly 1234567936. Compared as a
    // double because float literals print differently across JDKs (FloatingPointLiteralPrecision).
    assertEquals(1234567936.0, vector("primitive_float").getFloat(), 0.0);

    assertEquals(VariantType.DECIMAL4, vector("primitive_decimal4").getType());
    assertEquals(new BigDecimal("12.34"), vector("primitive_decimal4").getDecimal());
    assertEquals(VariantType.DECIMAL8, vector("primitive_decimal8").getType());
    assertEquals(new BigDecimal("12345678.90"), vector("primitive_decimal8").getDecimal());
    assertEquals(VariantType.DECIMAL16, vector("primitive_decimal16").getType());
    assertEquals(
        new BigDecimal("12345678912345678.90"), vector("primitive_decimal16").getDecimal());

    assertEquals(LocalDate.of(2025, 4, 16), vector("primitive_date").getDate());
    assertEquals(
        Instant.parse("2025-04-16T16:34:56.780Z"), vector("primitive_timestamp").getTimestamp());
    assertEquals(
        LocalDateTime.parse("2025-04-16T12:34:56.780"),
        vector("primitive_timestampntz").getTimestampNtz());
    assertEquals(VariantType.TIMESTAMP_NANOS, vector("primitive_timestamp_nanos").getType());
    assertEquals(
        Instant.parse("2024-11-07T12:33:54.123456789Z"),
        vector("primitive_timestamp_nanos").getTimestamp());
    assertEquals(VariantType.TIMESTAMP_NTZ_NANOS, vector("primitive_timestampntz_nanos").getType());
    assertEquals(
        LocalDateTime.parse("2024-11-07T12:33:54.123456789"),
        vector("primitive_timestampntz_nanos").getTimestampNtz());
    assertEquals(LocalTime.parse("12:33:54.123456"), vector("primitive_time").getTime());
    assertEquals(
        UUID.fromString("f24f9b64-81fa-49d1-b74e-8c09a6e31c56"),
        vector("primitive_uuid").getUuid());

    assertArrayEquals(
        Base64.getDecoder().decode("AxM33q2+78r+"), vector("primitive_binary").getBinary());
    assertEquals("Less than 64 bytes (\u2764\ufe0f with utf8)", vector("short_string").getString());
    assertTrue(vector("primitive_string").getString().startsWith("This string is longer than 64"));
    assertTrue(vector("primitive_string").getString().endsWith("\ud83e\udd26!!"));
    assertEquals(VariantType.STRING, vector("long_string").getType());
  }

  @Test
  public void testConformanceObjects() {
    assertEquals(VariantType.OBJECT, vector("object_empty").getType());
    assertEquals(0, vector("object_empty").objectSize());

    Variant primitive = vector("object_primitive");
    assertEquals(7, primitive.objectSize());
    assertEquals(
        ImmutableList.of(
            "boolean_false_field",
            "boolean_true_field",
            "double_field",
            "int_field",
            "null_field",
            "string_field",
            "timestamp_field"),
        primitive.fieldNames());
    assertEquals(1L, primitive.getField("int_field").getLong());
    assertEquals("Apache Parquet", primitive.getField("string_field").getString());
    assertTrue(primitive.getField("null_field").isVariantNull());
    assertTrue(primitive.getField("boolean_true_field").getBoolean());
    assertFalse(primitive.getField("boolean_false_field").getBoolean());
    assertNull(primitive.getField("no_such_field"));

    // Field values in this vector are not stored in key order; offsets must be honoured.
    Variant nested = vector("object_nested");
    assertEquals(ImmutableList.of("id", "observation", "species"), nested.fieldNames());
    assertEquals(1L, nested.getField("id").getLong());
    Variant observation = nested.getField("observation");
    assertEquals("In the Volcano", observation.getField("location").getString());
    assertEquals("12:34:56", observation.getField("time").getString());
    assertEquals(456L, observation.getField("value").getField("humidity").getLong());
    assertEquals(123L, observation.getField("value").getField("temperature").getLong());
    assertEquals("lava monster", nested.getField("species").getField("name").getString());
    assertEquals(6789L, nested.getField("species").getField("population").getLong());

    // 1-byte field ids with 2-byte field offsets (more than 255 bytes of field data).
    Variant wideOffsets = vector("object_wide_offsets");
    assertEquals(ImmutableList.of("id", "padding"), wideOffsets.fieldNames());
    assertEquals(1L, wideOffsets.getField("id").getLong());
    assertEquals("x".repeat(300), wideOffsets.getField("padding").getString());

    // 2-byte field ids (262 dictionary keys) with 1-byte offsets in the nested object, and a
    // 4-byte element count (is_large) in the outer object.
    Variant wideFieldIds = vector("object_wide_field_ids");
    assertEquals(261, wideFieldIds.objectSize());
    assertEquals("f000", wideFieldIds.fieldNames().get(0));
    assertEquals("nested", wideFieldIds.fieldNames().get(260));
    for (int i = 0; i < 260; i++) {
      assertEquals(i % 128, wideFieldIds.getField(String.format("f%03d", i)).getLong());
    }
    Variant last = wideFieldIds.getField("nested");
    assertEquals(ImmutableList.of("last"), last.fieldNames());
    assertEquals(1L, last.getField("last").getLong());
  }

  @Test
  public void testConformanceArrays() {
    assertEquals(0, vector("array_empty").arraySize());

    Variant primitive = vector("array_primitive");
    assertEquals(4, primitive.arraySize());
    assertEquals(2L, primitive.getElement(0).getLong());
    assertEquals(9L, primitive.getElement(3).getLong());

    Variant nested = vector("array_nested");
    assertEquals(3, nested.arraySize());
    Variant first = nested.getElement(0);
    assertEquals(1L, first.getField("id").getLong());
    assertEquals("Spider", first.getField("thing").getField("names").getElement(1).getString());
    assertTrue(nested.getElement(1).isVariantNull());
    Variant third = nested.getElement(2);
    assertEquals("if", third.getField("type").getString());
    assertTrue(third.getField("names").getElement(2).isVariantNull());
  }

  @Test
  public void testNestedValueIsStandalone() {
    // A nested value plus the outer metadata is itself a valid Variant (spec property).
    Variant observation = vector("object_nested").getField("observation");
    Variant copy = Variant.of(observation.metadata(), observation.value());
    assertEquals(observation, copy);
    assertEquals("In the Volcano", copy.getField("location").getString());
  }

  @Test
  public void testTopLevelValueIsZeroCopy() {
    byte[] metadata = ParquetTestingVectors.metadata("object_nested");
    byte[] value = ParquetTestingVectors.value("object_nested");
    Variant v = Variant.of(metadata, value);
    assertSame(metadata, v.metadata());
    assertSame(value, v.value());
  }

  // ---------------------------------------------------------------------------------------------
  // Large objects, key order and equality
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testLargeObjectUsesBinarySearch() {
    // > 255 fields: is_large count, 2-byte ids and offsets, and the binary search path.
    Map<String, Integer> fields = new LinkedHashMap<>();
    for (int i = 299; i >= 0; i--) {
      fields.put(String.format("field_%03d", i), i % 100);
    }
    Variant v = intObject(fields);
    assertEquals(300, v.objectSize());
    assertEquals("field_000", v.fieldNames().get(0));
    assertEquals(0L, v.getField("field_000").getLong());
    assertEquals(99L, v.getField("field_299").getLong());
    assertEquals(50L, v.getField("field_150").getLong());
    assertNull(v.getField("field_300"));
    assertNull(v.getField("aaa"));
  }

  @Test
  public void testKeysAreSortedByUtf8ByteOrder() {
    // U+FFFD sorts before U+1F600 in UTF-8 / code point order, but after it in UTF-16
    // (String.compareTo), because U+1F600 is encoded as the surrogate pair D83D DE00.
    String bmp = "\uFFFD";
    String emoji = "\uD83D\uDE00";
    assertTrue(VariantEncoding.compareKeys(bmp, emoji) < 0);
    assertTrue(bmp.compareTo(emoji) > 0);

    Map<String, Integer> fields = new LinkedHashMap<>();
    for (int i = 0; i < 40; i++) {
      fields.put(String.format("k%02d", i), i);
    }
    fields.put(emoji, 2);
    fields.put(bmp, 1);
    Variant v = intObject(fields); // more than 32 fields: binary search
    assertEquals(1L, v.getField(bmp).getLong());
    assertEquals(2L, v.getField(emoji).getLong());
    assertEquals(emoji, v.fieldNames().get(41));
  }

  @Test
  public void testFindsKeysWrittenInUtf16OrderByOlderSpark() {
    // Older Spark versions sorted object keys with String.compareTo (UTF-16 order), which puts the
    // emoji (surrogate pair D83D DE00) before U+FFFD. Both keys must still be found.
    String bmp = "\uFFFD";
    String emoji = "\uD83D\uDE00";
    Map<String, Integer> fields = new LinkedHashMap<>();
    for (int i = 0; i < 40; i++) {
      fields.put(String.format("k%02d", i), i);
    }
    fields.put(bmp, 1);
    fields.put(emoji, 2);
    Variant v = intObject(fields, String::compareTo); // more than 32 fields: binary search
    assertEquals(emoji, v.fieldNames().get(40));
    assertEquals(1L, v.getField(bmp).getLong());
    assertEquals(2L, v.getField(emoji).getLong());
    assertEquals(39L, v.getField("k39").getLong());
    assertNull(v.getField("\uD83D\uDE01"));
  }

  @Test
  public void testEqualsComparesBytes() {
    Variant int8 = Variant.of(EMPTY_METADATA, new byte[] {0x0C, 1});
    Variant sameBytes = Variant.of(EMPTY_METADATA.clone(), new byte[] {0x0C, 1});
    Variant int64 = Variant.of(EMPTY_METADATA, new byte[] {0x18, 1, 0, 0, 0, 0, 0, 0, 0});
    assertEquals(int8, sameBytes);
    assertEquals(int8.hashCode(), sameBytes.hashCode());
    // Logically equal, but encoded differently.
    assertNotEquals(int8, int64);
    assertTrue(Variant.logicallyEqual(int8, int64));

    // A nested value equals a top-level Variant with the same bytes.
    Variant observation = vector("object_nested").getField("observation");
    Variant copy = Variant.of(observation.metadata().clone(), observation.value().clone());
    assertEquals(observation, copy);
    assertEquals(observation.hashCode(), copy.hashCode());
  }

  @Test
  public void testLogicallyEqual() {
    // Same logical number in different physical types (spec equivalence classes).
    Variant int8 = Variant.of(EMPTY_METADATA, new byte[] {0x0C, 1});
    Variant int64 = Variant.of(EMPTY_METADATA, new byte[] {0x18, 1, 0, 0, 0, 0, 0, 0, 0});
    Variant decimal = Variant.of(EMPTY_METADATA, new byte[] {0x20, 2, 100, 0, 0, 0}); // 1.00
    Variant doubleOne =
        Variant.of(EMPTY_METADATA, new byte[] {0x1C, 0, 0, 0, 0, 0, 0, (byte) 0xF0, 0x3F});
    assertTrue(Variant.logicallyEqual(int8, int64));
    assertTrue(Variant.logicallyEqual(int8, decimal));
    // Exact numerics and floating point are different classes.
    assertFalse(Variant.logicallyEqual(int8, doubleOne));

    // Dictionary order does not matter.
    Map<String, Integer> ab = new LinkedHashMap<>();
    ab.put("a", 1);
    ab.put("b", 2);
    Map<String, Integer> ba = new LinkedHashMap<>();
    ba.put("b", 2);
    ba.put("a", 1);
    assertNotEquals(intObject(ab), intObject(ba));
    assertTrue(Variant.logicallyEqual(intObject(ab), intObject(ba)));
    ba.put("b", 3);
    assertFalse(Variant.logicallyEqual(intObject(ab), intObject(ba)));

    // Short and long strings with the same content are equal.
    Variant shortString = Variant.of(EMPTY_METADATA, new byte[] {0x09, 'h', 'i'});
    Variant longString = Variant.of(EMPTY_METADATA, new byte[] {0x40, 2, 0, 0, 0, 'h', 'i'});
    assertTrue(Variant.logicallyEqual(shortString, longString));
  }

  @Test
  public void testFloatAndDoubleAreDifferentClasses() {
    Variant float15 = Variant.of(EMPTY_METADATA, new byte[] {0x38, 0, 0, (byte) 0xC0, 0x3F});
    Variant double15 =
        Variant.of(EMPTY_METADATA, new byte[] {0x1C, 0, 0, 0, 0, 0, 0, (byte) 0xF8, 0x3F});
    assertEquals(1.5f, float15.getFloat(), 0.0f);
    assertEquals(1.5, double15.getDouble(), 0.0);
    assertFalse(Variant.logicallyEqual(float15, double15));
    assertTrue(Variant.logicallyEqual(float15, Variant.of(EMPTY_METADATA, float15.value())));
  }

  // ---------------------------------------------------------------------------------------------
  // Serialization
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testJavaSerializationRoundTrip() {
    Variant v = vector("object_nested");
    Variant copy = SerializableUtils.clone(v);
    assertEquals(v, copy);
    assertEquals("In the Volcano", copy.getField("observation").getField("location").getString());
  }

  @Test
  public void testNestedValueSerializesOnlyItsOwnBytes() {
    Variant parent = vector("object_nested");
    Variant species = parent.getField("species");
    Variant copy = SerializableUtils.clone(species);
    assertEquals(species, copy);
    assertEquals("lava monster", copy.getField("name").getString());
    assertEquals(species.value().length, copy.value().length);
    assertTrue(
        SerializableUtils.serializeToByteArray(species).length
            < SerializableUtils.serializeToByteArray(parent).length);
  }

  // ---------------------------------------------------------------------------------------------
  // Errors
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testMalformedInputIsRejected() {
    assertThrows(MalformedVariantException.class, () -> Variant.of(new byte[0], new byte[] {0}));
    // Unsupported metadata version 2.
    assertThrows(
        MalformedVariantException.class, () -> Variant.of(new byte[] {2, 0, 0}, new byte[] {0}));
    // Empty value.
    assertThrows(MalformedVariantException.class, () -> Variant.of(EMPTY_METADATA, new byte[0]));
    // int64 header without its 8 data bytes.
    assertThrows(
        MalformedVariantException.class, () -> Variant.of(EMPTY_METADATA, new byte[] {0x18, 1}));
  }

  @Test
  public void testDecimalOutOfRangeIsRejected() {
    // Scale 39 is above the spec maximum of 38.
    Variant badScale = Variant.of(EMPTY_METADATA, new byte[] {0x20, 39, 1, 0, 0, 0});
    assertThrows(MalformedVariantException.class, badScale::getDecimal);
    // DECIMAL4 holding 1000000000 (10 digits) exceeds its maximum precision of 9.
    Variant badDecimal4 =
        Variant.of(EMPTY_METADATA, new byte[] {0x20, 0, 0x00, (byte) 0xCA, (byte) 0x9A, 0x3B});
    assertThrows(MalformedVariantException.class, badDecimal4::getDecimal);
    // The same value is valid as a DECIMAL8.
    Variant decimal8 =
        Variant.of(
            EMPTY_METADATA, new byte[] {0x24, 0, 0x00, (byte) 0xCA, (byte) 0x9A, 0x3B, 0, 0, 0, 0});
    assertEquals(new BigDecimal("1000000000"), decimal8.getDecimal());
  }

  private static Variant time(long micros) {
    byte[] value = new byte[9];
    value[0] = (byte) VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_TIME);
    VariantEncoding.writeLittleEndian(value, 1, micros, 8);
    return Variant.of(EMPTY_METADATA, value);
  }

  @Test
  public void testTimeOutOfRangeIsRejected() {
    long microsPerDay = 86_400_000_000L;
    assertEquals(LocalTime.MIDNIGHT, time(0).getTime());
    assertEquals(LocalTime.parse("23:59:59.999999"), time(microsPerDay - 1).getTime());
    assertThrows(MalformedVariantException.class, time(microsPerDay)::getTime);
    assertThrows(MalformedVariantException.class, time(-1)::getTime);
    assertThrows(MalformedVariantException.class, time(Long.MAX_VALUE)::getTime);
  }

  @Test
  public void testUnknownPrimitiveTypeIsRejected() {
    // Primitive type id 21 is not defined by the spec.
    assertThrows(
        MalformedVariantException.class, () -> Variant.of(EMPTY_METADATA, new byte[] {21 << 2}));
  }

  @Test
  public void testWrongTypeAccessThrows() {
    Variant string = vector("short_string");
    assertThrows(IllegalStateException.class, string::getLong);
    assertThrows(IllegalStateException.class, string::getDate);
    assertThrows(IllegalStateException.class, string::objectSize);
    assertThrows(IllegalStateException.class, () -> string.getElement(0));
    assertThrows(IndexOutOfBoundsException.class, () -> vector("array_primitive").getElement(4));
  }

  @Test
  public void testToStringDoesNotExposeContent() {
    assertEquals("Variant{type=OBJECT, valueSize=3}", vector("object_empty").toString());
  }
}
