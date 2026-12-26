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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link Variant#parseJson}, {@link Variant#toJson} and {@link Variant#get(String)}. */
@RunWith(JUnit4.class)
public class VariantJsonTest {

  private static final byte[] EMPTY_METADATA = {0x01, 0x00, 0x00};

  private static Variant vector(String name) {
    return Variant.of(ParquetTestingVectors.metadata(name), ParquetTestingVectors.value(name));
  }

  private static Variant get(Variant v, String path) {
    Variant result = v.get(path);
    assertNotNull("no value at " + path, result);
    return result;
  }

  // ---------------------------------------------------------------------------------------------
  // parseJson: primitives
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testParsesLiterals() {
    assertTrue(Variant.parseJson("null").isVariantNull());
    assertTrue(Variant.parseJson("true").getBoolean());
    assertFalse(Variant.parseJson("false").getBoolean());
    assertEquals("hi", Variant.parseJson("\"hi\"").getString());
  }

  @Test
  public void testIntegersUseSmallestType() {
    assertEquals(VariantType.INT8, Variant.parseJson("127").getType());
    assertEquals(VariantType.INT8, Variant.parseJson("-128").getType());
    assertEquals(VariantType.INT16, Variant.parseJson("128").getType());
    assertEquals(VariantType.INT32, Variant.parseJson("32768").getType());
    assertEquals(VariantType.INT64, Variant.parseJson("2147483648").getType());
    assertEquals(Long.MIN_VALUE, Variant.parseJson("-9223372036854775808").getLong());
    assertEquals(Long.MAX_VALUE, Variant.parseJson("9223372036854775807").getLong());
  }

  @Test
  public void testNumbersWithoutExponentAreExactDecimals() {
    Variant price = Variant.parseJson("7.50");
    assertEquals(VariantType.DECIMAL4, price.getType());
    assertEquals(new BigDecimal("7.50"), price.getDecimal());

    assertEquals(VariantType.DECIMAL4, Variant.parseJson("-0.5").getType());
    assertEquals(VariantType.DECIMAL8, Variant.parseJson("12345678.90").getType());
    assertEquals(VariantType.DECIMAL16, Variant.parseJson("12345678912345678.90").getType());

    // One past Long.MAX_VALUE does not fit an integer type, so it becomes a decimal.
    Variant big = Variant.parseJson("9223372036854775808");
    assertEquals(VariantType.DECIMAL16, big.getType());
    assertEquals(new BigDecimal("9223372036854775808"), big.getDecimal());

    // Negative DECIMAL16 exercises two's-complement sign extension in 16 bytes.
    Variant negBig = Variant.parseJson("-9223372036854775809.25");
    assertEquals(VariantType.DECIMAL16, negBig.getType());
    assertEquals(new BigDecimal("-9223372036854775809.25"), negBig.getDecimal());

    // Full 38-digit positive and negative DECIMAL16 boundaries.
    String max38 = "9".repeat(38);
    Variant maxDec16 = Variant.parseJson(max38);
    assertEquals(VariantType.DECIMAL16, maxDec16.getType());
    assertEquals(new BigDecimal(max38), maxDec16.getDecimal());
    Variant minDec16 = Variant.parseJson("-" + max38);
    assertEquals(VariantType.DECIMAL16, minDec16.getType());
    assertEquals(new BigDecimal("-" + max38), minDec16.getDecimal());

    // Scale thresholds: > 9 -> DECIMAL8, > 18 -> DECIMAL16.
    Variant scale10 = Variant.parseJson("0.0000000001");
    assertEquals(VariantType.DECIMAL8, scale10.getType());
    assertEquals(new BigDecimal("0.0000000001"), scale10.getDecimal());

    Variant scale19 = Variant.parseJson("0.0000000000000000001");
    assertEquals(VariantType.DECIMAL16, scale19.getType());
    assertEquals(new BigDecimal("0.0000000000000000001"), scale19.getDecimal());
  }

  @Test
  public void testExponentsAndHugeNumbersAreDoubles() {
    Variant withExponent = Variant.parseJson("1.5e2");
    assertEquals(VariantType.DOUBLE, withExponent.getType());
    assertEquals(150.0, withExponent.getDouble(), 0.0);

    // 39 digits or scale > 38 exceeds DECIMAL16, so it becomes a double.
    Variant tooLong = Variant.parseJson("123456789012345678901234567890123456789");
    assertEquals(VariantType.DOUBLE, tooLong.getType());
    Variant scale39 = Variant.parseJson("0." + "0".repeat(38) + "1");
    assertEquals(VariantType.DOUBLE, scale39.getType());

    // Numbers that overflow double range are rejected rather than becoming Infinity.
    assertThrows(IllegalArgumentException.class, () -> Variant.parseJson("1e500"));
    assertThrows(IllegalArgumentException.class, () -> Variant.parseJson("-1e500"));
    assertThrows(IllegalArgumentException.class, () -> Variant.parseJson("1" + "0".repeat(310)));
    assertNull(Variant.tryParseJson("1e500"));
  }

  @Test
  public void testStrings() {
    String shortText = "caf\u00e9 \"quoted\"\n\u2764\ufe0f";
    assertEquals(
        shortText, Variant.parseJson("\"caf\\u00e9 \\\"quoted\\\"\\n\u2764\ufe0f\"").getString());

    // 63 UTF-8 bytes fits in a short string; 64 UTF-8 bytes (even with < 64 chars) uses long.
    String exact63Bytes = "a".repeat(61) + "\u00e9"; // 61 + 2 = 63 UTF-8 bytes
    Variant short63 = Variant.parseJson("\"" + exact63Bytes + "\"");
    assertEquals(
        VariantEncoding.BASIC_TYPE_SHORT_STRING, VariantEncoding.basicType(short63.value()[0]));
    assertEquals(exact63Bytes, short63.getString());

    String multiByte64 = "\u00e9".repeat(32); // 32 chars, 64 UTF-8 bytes
    Variant long64 = Variant.parseJson("\"" + multiByte64 + "\"");
    assertEquals(VariantEncoding.PRIMITIVE_STRING << 2, long64.value()[0]);
    assertEquals(multiByte64, long64.getString());

    // Strings longer than 63 bytes use the long string encoding.
    String longText = "x".repeat(300);
    Variant longString = Variant.parseJson("\"" + longText + "\"");
    assertEquals(VariantEncoding.PRIMITIVE_STRING << 2, longString.value()[0]);
    assertEquals(longText, longString.getString());
  }

  // ---------------------------------------------------------------------------------------------
  // parseJson: objects, arrays and canonical encoding
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testObjectsAndArrays() {
    Variant v =
        Variant.parseJson(
            "{\"id\": 1, \"tags\": [\"a\", null, 2.5], \"device\": {\"os\": \"ios\"}, \"e\": {}}");
    assertEquals(VariantType.OBJECT, v.getType());
    assertEquals(ImmutableList.of("device", "e", "id", "tags"), v.fieldNames());
    assertEquals(1L, get(v, "$.id").getLong());
    assertEquals("ios", get(v, "$.device.os").getString());
    assertEquals(3, get(v, "$.tags").arraySize());
    assertTrue(get(v, "$.tags[1]").isVariantNull());
    assertEquals(new BigDecimal("2.5"), get(v, "$.tags[2]").getDecimal());
    assertEquals(0, get(v, "$.e").objectSize());
  }

  @Test
  public void testEncodingIsCanonical() {
    // Same logical value, different key order and whitespace: identical bytes.
    Variant a = Variant.parseJson("{\"b\": 1, \"a\": {\"y\": true, \"x\": [1, 2]}}");
    Variant b = Variant.parseJson("{\"a\":{\"x\":[1,2],\"y\":true},\"b\":1}");
    assertEquals(a, b);
    assertArrayEquals(a.metadata(), b.metadata());
    assertArrayEquals(a.value(), b.value());

    // Keys are sorted by UTF-8 byte order (U+FFFD before U+1F600, unlike UTF-16 String.compareTo).
    Variant unicodeKeys = Variant.parseJson("{\"\uD83D\uDE00\": 2, \"\uFFFD\": 1}");
    assertEquals(ImmutableList.of("\uFFFD", "\uD83D\uDE00"), unicodeKeys.fieldNames());
  }

  @Test
  public void testReencodesConformanceVectorsToIdenticalBytes() {
    // Every vector that JSON can express must come back byte-for-byte identical.
    for (String name :
        ImmutableList.of(
            "primitive_int8",
            "primitive_int16",
            "primitive_int32",
            "primitive_int64",
            "primitive_decimal4",
            "primitive_decimal8",
            "primitive_decimal16",
            "primitive_boolean_true",
            "primitive_boolean_false",
            "primitive_null",
            "short_string",
            "primitive_string",
            "array_empty",
            "object_empty")) {
      Variant expected = vector(name);
      Variant actual = Variant.parseJson(expected.toJson());
      assertArrayEquals(name + " metadata", expected.metadata(), actual.metadata());
      assertArrayEquals(name + " value", expected.value(), actual.value());
    }
  }

  @Test
  public void testLargeContainersUseWiderEncodings() {
    // 300 keys need 2-byte field ids and a 4-byte element count.
    StringBuilder json = new StringBuilder("{");
    for (int i = 0; i < 300; i++) {
      json.append(i == 0 ? "" : ",").append("\"k").append(i).append("\":").append(i);
    }
    Variant object = Variant.parseJson(json.append("}").toString());
    assertEquals(300, object.objectSize());
    assertEquals(299L, get(object, "$.k299").getLong());
    assertEquals(0L, get(object, "$.k0").getLong());

    // More than 65535 bytes of data need 3-byte offsets.
    String big = "y".repeat(70_000);
    Variant array = Variant.parseJson("[\"" + big + "\", 1]");
    assertEquals(big, get(array, "$[0]").getString());
    assertEquals(1L, get(array, "$[1]").getLong());

    // 300 array elements need a 4-byte element count (is_large).
    StringBuilder arrayJson = new StringBuilder("[");
    for (int i = 0; i < 300; i++) {
      arrayJson.append(i == 0 ? "" : ",").append(i);
    }
    Variant largeArray = Variant.parseJson(arrayJson.append("]").toString());
    assertEquals(300, largeArray.arraySize());
    assertEquals(0L, get(largeArray, "$[0]").getLong());
    assertEquals(255L, get(largeArray, "$[255]").getLong());
    assertEquals(299L, get(largeArray, "$[299]").getLong());
  }

  // ---------------------------------------------------------------------------------------------
  // parseJson / tryParseJson: errors
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testInvalidJsonIsRejected() {
    for (String bad :
        ImmutableList.of(
            "",
            "   ",
            "{",
            "[1,",
            "{\"a\":}",
            "{\"a\": 1, \"a\": 2}", // duplicate key
            "{\"a\": null, \"a\": 1}", // duplicate key whose first value is null
            "1 2", // trailing content
            "\"\\ud800\"", // lone high surrogate
            "\"\\udc00\"", // lone low surrogate
            "{\"\\ud800\": 1}", // lone surrogate in object key
            "nul")) {
      assertThrows(bad, IllegalArgumentException.class, () -> Variant.parseJson(bad));
      assertNull(bad, Variant.tryParseJson(bad));
    }
    assertNull(Variant.tryParseJson(null));
    assertThrows(NullPointerException.class, () -> Variant.parseJson(null));
  }

  @Test
  public void testDeeplyNestedJsonIsRejected() {
    String deep = "[".repeat(5000) + "]".repeat(5000);
    assertThrows(IllegalArgumentException.class, () -> Variant.parseJson(deep));
  }

  // ---------------------------------------------------------------------------------------------
  // toJson
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testToJsonRoundTrip() {
    String json = "{\"a\":[1,2.50,\"x\",null,true,false],\"b\":{\"c\":-7},\"d\":1.5E10}";
    assertEquals(json, Variant.parseJson(json).toJson());
  }

  @Test
  public void testToJsonOfConformanceVectors() {
    assertEquals(
        "{\"id\":1,\"observation\":{\"location\":\"In the Volcano\",\"time\":\"12:34:56\","
            + "\"value\":{\"humidity\":456,\"temperature\":123}},"
            + "\"species\":{\"name\":\"lava monster\",\"population\":6789}}",
        vector("object_nested").toJson());
    assertEquals("12.34", vector("primitive_decimal4").toJson());
    assertEquals("\"2025-04-16\"", vector("primitive_date").toJson());
    assertEquals("\"2025-04-16T16:34:56.780Z\"", vector("primitive_timestamp").toJson());
    assertEquals("\"2025-04-16T12:34:56.780\"", vector("primitive_timestampntz").toJson());
    assertEquals(
        "\"2024-11-07T12:33:54.123456789Z\"", vector("primitive_timestamp_nanos").toJson());
    assertEquals(
        "\"2024-11-07T12:33:54.123456789\"", vector("primitive_timestampntz_nanos").toJson());
    assertEquals("\"12:33:54.123456\"", vector("primitive_time").toJson());
    assertEquals("\"f24f9b64-81fa-49d1-b74e-8c09a6e31c56\"", vector("primitive_uuid").toJson());
    assertEquals("\"AxM33q2+78r+\"", vector("primitive_binary").toJson());
    assertEquals(
        "1.5", Variant.of(EMPTY_METADATA, new byte[] {0x38, 0, 0, (byte) 0xC0, 0x3F}).toJson());
    // Exact-minute TIME and TIMESTAMP_NTZ must still include :00 seconds.
    assertEquals(
        "\"00:00:00\"",
        Variant.of(EMPTY_METADATA, new byte[] {0x44, 0, 0, 0, 0, 0, 0, 0, 0}).toJson());
    assertEquals(
        "\"1970-01-01T00:00:00\"",
        Variant.of(EMPTY_METADATA, new byte[] {0x34, 0, 0, 0, 0, 0, 0, 0, 0}).toJson());
    // A nested Variant slice serializes only its own subtree.
    assertEquals(
        "{\"name\":\"lava monster\",\"population\":6789}",
        vector("object_nested").getField("species").toJson());
  }

  @Test
  public void testToJsonOfNonFiniteFloatsAndDoubles() {
    byte[] nan = new byte[9];
    nan[0] = VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_DOUBLE);
    VariantEncoding.writeLittleEndian(nan, 1, Double.doubleToLongBits(Double.NaN), 8);
    assertEquals("\"NaN\"", Variant.of(EMPTY_METADATA, nan).toJson());

    byte[] negInf = new byte[9];
    negInf[0] = VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_DOUBLE);
    VariantEncoding.writeLittleEndian(
        negInf, 1, Double.doubleToLongBits(Double.NEGATIVE_INFINITY), 8);
    assertEquals("\"-Infinity\"", Variant.of(EMPTY_METADATA, negInf).toJson());

    byte[] floatInf = new byte[5];
    floatInf[0] = VariantEncoding.primitiveHeader(VariantEncoding.PRIMITIVE_FLOAT);
    VariantEncoding.writeLittleEndian(
        floatInf, 1, Float.floatToRawIntBits(Float.POSITIVE_INFINITY), 4);
    assertEquals("\"Infinity\"", Variant.of(EMPTY_METADATA, floatInf).toJson());
  }

  // ---------------------------------------------------------------------------------------------
  // get(path)
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testGetPath() {
    Variant v =
        Variant.parseJson(
            "{\"device\": {\"os\": \"ios\"}, \"items\": [\"a\", \"b\"], \"a.b\": 1, \"\": 2,"
                + " \"a.b'c\\\"d\": 3, \"a\\\\b\": 4, \"n\": null}");
    assertEquals(v, get(v, "$"));
    assertEquals("ios", get(v, "$.device.os").getString());
    assertEquals("ios", get(v, "$['device']['os']").getString());
    assertEquals("ios", get(v, "$[\"device\"].os").getString());
    assertEquals("b", get(v, "$.items[1]").getString());
    assertEquals(1L, get(v, "$['a.b']").getLong());
    assertEquals(2L, get(v, "$['']").getLong());
    assertEquals(3L, get(v, "$['a.b\\'c\"d']").getLong());
    assertEquals(3L, get(v, "$[\"a.b'c\\\"d\"]").getLong());
    assertEquals(4L, get(v, "$['a\\\\b']").getLong());
    assertTrue(get(v, "$.n").isVariantNull());

    assertNull(v.get("$.missing"));
    assertNull(v.get("$.items[2]")); // index out of range
    assertNull(v.get("$.device[0]")); // index into an object
    assertNull(v.get("$.items.a")); // key into an array
    assertNull(v.get("$.device.os.x")); // key into a string
  }

  @Test
  public void testMalformedPathsAreRejected() {
    Variant v = Variant.parseJson("{\"a\": [1]}");
    for (String bad :
        ImmutableList.of(
            "",
            "a",
            "$.",
            "$.a]",
            "$a",
            "$[",
            "$[]",
            "$[x]",
            "$[-1]",
            "$[2147483648]",
            "$[\u0660]",
            "$['a",
            "$['a\\",
            "$['a\\nb']",
            "$['a\\\"b']")) {
      assertThrows(bad, IllegalArgumentException.class, () -> v.get(bad));
    }
    assertThrows(NullPointerException.class, () -> v.get(null));
  }
}
