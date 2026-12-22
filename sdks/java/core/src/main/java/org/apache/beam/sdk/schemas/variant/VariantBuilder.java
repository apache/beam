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

import static org.apache.beam.sdk.schemas.variant.VariantEncoding.BASIC_TYPE_ARRAY;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.BASIC_TYPE_OBJECT;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.BASIC_TYPE_SHORT_STRING;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.MAX_DECIMAL16_PRECISION;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.MAX_DECIMAL4_PRECISION;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.MAX_DECIMAL8_PRECISION;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.primitiveHeader;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.sizeInBytes;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.writeLittleEndian;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.exc.InputCoercionException;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Encodes JSON text as a {@link Variant}.
 *
 * <p>The JSON is first read into a small tree ({@code Map}, {@code List}, {@code Long}, {@code
 * BigDecimal}, {@code Double}, {@code String}, {@code Boolean} or {@code null}) and then encoded.
 * The output is canonical: the metadata dictionary holds exactly the keys used, sorted and unique;
 * object fields are sorted by key in unsigned UTF-8 byte order; and integers, ids and offsets use
 * the smallest width that fits.
 */
final class VariantBuilder {
  private VariantBuilder() {}

  static final JsonFactory JSON_FACTORY = new JsonFactory();

  // ---------------------------------------------------------------------------------------------
  // JSON -> tree
  // ---------------------------------------------------------------------------------------------

  static Variant parseJson(String json) {
    try (JsonParser parser = JSON_FACTORY.createParser(json)) {
      JsonToken token = parser.nextToken();
      if (token == null) {
        throw new IllegalArgumentException("Cannot parse empty JSON text as a Variant");
      }
      @Nullable Object tree = readJson(parser, token);
      if (parser.nextToken() != null) {
        throw new IllegalArgumentException("Unexpected trailing content after the JSON value");
      }
      return encode(tree);
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid JSON: " + e.getMessage(), e);
    }
  }

  /**
   * Reads the current JSON value from {@code parser} using the same rules as {@link #parseJson}.
   */
  static Variant parseCurrentValue(JsonParser parser) throws IOException {
    JsonToken token = parser.currentToken();
    if (token == null) {
      throw new IllegalArgumentException("Parser is not positioned on a JSON value");
    }
    return encode(readJson(parser, token));
  }

  private static @Nullable Object readJson(JsonParser parser, JsonToken token) throws IOException {
    switch (token) {
      case START_OBJECT:
        {
          Map<String, @Nullable Object> map = new LinkedHashMap<>();
          JsonToken next;
          while ((next = parser.nextToken()) == JsonToken.FIELD_NAME) {
            String key = checkUnicode(parser.currentName());
            if (map.containsKey(key)) {
              throw new IllegalArgumentException("Duplicate key in JSON object: " + key);
            }
            map.put(key, readJson(parser, nextValue(parser)));
          }
          if (next != JsonToken.END_OBJECT) {
            throw new IllegalArgumentException("Unterminated JSON object");
          }
          return map;
        }
      case START_ARRAY:
        {
          List<@Nullable Object> list = new ArrayList<>();
          JsonToken next;
          while ((next = parser.nextToken()) != JsonToken.END_ARRAY) {
            if (next == null) {
              throw new IllegalArgumentException("Unterminated JSON array");
            }
            list.add(readJson(parser, next));
          }
          return list;
        }
      case VALUE_STRING:
        return checkUnicode(parser.getText());
      case VALUE_NUMBER_INT:
        try {
          return parser.getLongValue();
        } catch (InputCoercionException e) {
          // Too large for a long: a decimal if it fits, otherwise a double.
          return decimalOrDouble(parser);
        }
      case VALUE_NUMBER_FLOAT:
        return decimalOrDouble(parser);
      case VALUE_TRUE:
        return Boolean.TRUE;
      case VALUE_FALSE:
        return Boolean.FALSE;
      case VALUE_NULL:
        return null;
      default:
        throw new IllegalArgumentException("Unexpected JSON token " + token);
    }
  }

  private static JsonToken nextValue(JsonParser parser) throws IOException {
    JsonToken token = parser.nextToken();
    if (token == null) {
      throw new IllegalArgumentException("Unterminated JSON object");
    }
    return token;
  }

  /**
   * A number written without an exponent whose precision and scale are at most 38 is encoded as an
   * exact decimal; any other number is encoded as a double.
   */
  private static Object decimalOrDouble(JsonParser parser) throws IOException {
    String text = parser.getText();
    boolean plain = true;
    for (int i = 0; i < text.length() && plain; i++) {
      char c = text.charAt(i);
      plain = c == '-' || c == '.' || (c >= '0' && c <= '9');
    }
    if (plain) {
      BigDecimal decimal = new BigDecimal(text);
      if (decimal.precision() <= MAX_DECIMAL16_PRECISION
          && decimal.scale() <= MAX_DECIMAL16_PRECISION) {
        return decimal;
      }
    }
    double d = parser.getDoubleValue();
    if (!Double.isFinite(d)) {
      throw new IllegalArgumentException("JSON number overflows double range");
    }
    return d;
  }

  /**
   * Rejects strings with unpaired UTF-16 surrogates. They are not valid Unicode, and encoding them
   * as UTF-8 would silently replace them with U+FFFD.
   */
  private static String checkUnicode(String s) {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (Character.isHighSurrogate(c)) {
        if (i + 1 >= s.length() || !Character.isLowSurrogate(s.charAt(i + 1))) {
          throw new IllegalArgumentException(
              String.format("Invalid Unicode in JSON string: lone surrogate U+%04X", (int) c));
        }
        i++;
      } else if (Character.isLowSurrogate(c)) {
        throw new IllegalArgumentException(
            String.format("Invalid Unicode in JSON string: lone surrogate U+%04X", (int) c));
      }
    }
    return s;
  }

  // ---------------------------------------------------------------------------------------------
  // Tree -> bytes
  // ---------------------------------------------------------------------------------------------

  private static Variant encode(@Nullable Object tree) {
    TreeSet<String> keys = new TreeSet<>(VariantEncoding::compareKeys);
    collectKeys(tree, keys);
    Map<String, Integer> ids = new HashMap<>();
    for (String key : keys) {
      ids.put(key, ids.size());
    }
    return Variant.of(encodeMetadata(new ArrayList<>(keys)), encodeValue(tree, ids));
  }

  private static void collectKeys(@Nullable Object value, TreeSet<String> keys) {
    if (value instanceof Map) {
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        keys.add(key(entry));
        collectKeys(entry.getValue(), keys);
      }
    } else if (value instanceof List) {
      for (@Nullable Object element : (List<?>) value) {
        collectKeys(element, keys);
      }
    }
  }

  /** Keys of the JSON tree are always non-null strings (they come from JSON field names). */
  private static String key(Map.Entry<?, ?> entry) {
    return (String) checkArgumentNotNull(entry.getKey());
  }

  private static byte[] encodeMetadata(List<String> sortedKeys) {
    int dictionarySize = sortedKeys.size();
    List<byte[]> keyBytes = new ArrayList<>(dictionarySize);
    int totalBytes = 0;
    for (String key : sortedKeys) {
      byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
      keyBytes.add(bytes);
      totalBytes = Math.addExact(totalBytes, bytes.length);
    }
    int offsetSize = sizeInBytes(Math.max(totalBytes, dictionarySize));
    int header =
        VariantEncoding.VERSION
            | (dictionarySize > 0 ? VariantEncoding.SORTED_STRINGS_BIT : 0)
            | ((offsetSize - 1) << 6);
    int offsetsBytes = Math.multiplyExact(offsetSize, Math.addExact(dictionarySize, 2));
    byte[] out = new byte[Math.addExact(Math.addExact(1, offsetsBytes), totalBytes)];
    out[0] = (byte) header;
    writeLittleEndian(out, 1, dictionarySize, offsetSize);
    int offsetPos = 1 + offsetSize;
    int stringPos = offsetPos + (dictionarySize + 1) * offsetSize;
    int offset = 0;
    for (int i = 0; i < dictionarySize; i++) {
      writeLittleEndian(out, offsetPos + i * offsetSize, offset, offsetSize);
      byte[] bytes = keyBytes.get(i);
      System.arraycopy(bytes, 0, out, stringPos + offset, bytes.length);
      offset += bytes.length;
    }
    writeLittleEndian(out, offsetPos + dictionarySize * offsetSize, offset, offsetSize);
    return out;
  }

  private static byte[] encodeValue(@Nullable Object value, Map<String, Integer> ids) {
    if (value == null) {
      return new byte[] {primitiveHeader(VariantEncoding.PRIMITIVE_NULL)};
    } else if (value instanceof Boolean) {
      return new byte[] {
        primitiveHeader(
            (Boolean) value ? VariantEncoding.PRIMITIVE_TRUE : VariantEncoding.PRIMITIVE_FALSE)
      };
    } else if (value instanceof Long) {
      return encodeLong((Long) value);
    } else if (value instanceof Double) {
      byte[] out = new byte[9];
      out[0] = primitiveHeader(VariantEncoding.PRIMITIVE_DOUBLE);
      writeLittleEndian(out, 1, Double.doubleToLongBits((Double) value), 8);
      return out;
    } else if (value instanceof BigDecimal) {
      return encodeDecimal((BigDecimal) value);
    } else if (value instanceof String) {
      return encodeString((String) value);
    } else if (value instanceof Map) {
      TreeMap<String, @Nullable Object> sorted = new TreeMap<>(VariantEncoding::compareKeys);
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        sorted.put(key(entry), entry.getValue());
      }
      List<byte[]> children = new ArrayList<>(sorted.size());
      for (@Nullable Object child : sorted.values()) {
        children.add(encodeValue(child, ids));
      }
      return encodeObject(new ArrayList<>(sorted.keySet()), children, ids);
    } else if (value instanceof List) {
      List<byte[]> children = new ArrayList<>();
      for (@Nullable Object element : (List<?>) value) {
        children.add(encodeValue(element, ids));
      }
      return encodeArray(children);
    }
    throw new IllegalStateException("Cannot encode " + value.getClass().getName());
  }

  /** Uses the smallest of INT8, INT16, INT32 and INT64 that holds the value. */
  private static byte[] encodeLong(long value) {
    int type;
    int size;
    if (value == (byte) value) {
      type = VariantEncoding.PRIMITIVE_INT8;
      size = 1;
    } else if (value == (short) value) {
      type = VariantEncoding.PRIMITIVE_INT16;
      size = 2;
    } else if (value == (int) value) {
      type = VariantEncoding.PRIMITIVE_INT32;
      size = 4;
    } else {
      type = VariantEncoding.PRIMITIVE_INT64;
      size = 8;
    }
    byte[] out = new byte[1 + size];
    out[0] = primitiveHeader(type);
    writeLittleEndian(out, 1, value, size);
    return out;
  }

  /**
   * Uses DECIMAL4 when precision and scale are at most 9, DECIMAL8 when they are at most 18 and
   * DECIMAL16 otherwise. The caller guarantees both are at most 38.
   */
  private static byte[] encodeDecimal(BigDecimal value) {
    int scale = value.scale();
    int precision = value.precision();
    BigInteger unscaled = value.unscaledValue();
    if (scale <= MAX_DECIMAL4_PRECISION && precision <= MAX_DECIMAL4_PRECISION) {
      return decimalBytes(VariantEncoding.PRIMITIVE_DECIMAL4, scale, unscaled.longValue(), 4);
    } else if (scale <= MAX_DECIMAL8_PRECISION && precision <= MAX_DECIMAL8_PRECISION) {
      return decimalBytes(VariantEncoding.PRIMITIVE_DECIMAL8, scale, unscaled.longValue(), 8);
    }
    byte[] out = new byte[18];
    out[0] = primitiveHeader(VariantEncoding.PRIMITIVE_DECIMAL16);
    out[1] = (byte) scale;
    byte[] bigEndian = unscaled.toByteArray(); // at most 16 bytes for 38 digits
    byte sign = (byte) (unscaled.signum() < 0 ? -1 : 0);
    for (int i = 0; i < 16; i++) {
      out[2 + i] = i < bigEndian.length ? bigEndian[bigEndian.length - 1 - i] : sign;
    }
    return out;
  }

  private static byte[] decimalBytes(int type, int scale, long unscaled, int size) {
    byte[] out = new byte[2 + size];
    out[0] = primitiveHeader(type);
    out[1] = (byte) scale;
    writeLittleEndian(out, 2, unscaled, size);
    return out;
  }

  /** Strings up to 63 bytes use the one-byte short string header; longer ones use STRING. */
  private static byte[] encodeString(String value) {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    if (bytes.length <= VariantEncoding.MAX_SHORT_STRING_LENGTH) {
      byte[] out = new byte[1 + bytes.length];
      out[0] = (byte) ((bytes.length << 2) | BASIC_TYPE_SHORT_STRING);
      System.arraycopy(bytes, 0, out, 1, bytes.length);
      return out;
    }
    byte[] out = new byte[Math.addExact(5, bytes.length)];
    out[0] = primitiveHeader(VariantEncoding.PRIMITIVE_STRING);
    writeLittleEndian(out, 1, bytes.length, 4);
    System.arraycopy(bytes, 0, out, 5, bytes.length);
    return out;
  }

  private static byte[] encodeObject(
      List<String> sortedNames, List<byte[]> children, Map<String, Integer> ids) {
    int n = sortedNames.size();
    int maxId = 0;
    int[] fieldIds = new int[n];
    for (int i = 0; i < n; i++) {
      Integer id = ids.get(sortedNames.get(i));
      if (id == null) {
        throw new IllegalStateException("Key missing from dictionary: " + sortedNames.get(i));
      }
      fieldIds[i] = id;
      maxId = Math.max(maxId, id);
    }
    int dataSize = totalSize(children);
    boolean isLarge = n > 0xFF;
    int numSize = isLarge ? 4 : 1;
    int idSize = sizeInBytes(maxId);
    int offsetSize = sizeInBytes(dataSize);
    int idBytes = Math.multiplyExact(n, idSize);
    int offsetBytes = Math.multiplyExact(Math.addExact(n, 1), offsetSize);
    int dataPos = Math.addExact(Math.addExact(1 + numSize, idBytes), offsetBytes);
    byte[] out = new byte[Math.addExact(dataPos, dataSize)];
    int valueHeader = ((isLarge ? 1 : 0) << 4) | ((idSize - 1) << 2) | (offsetSize - 1);
    out[0] = (byte) ((valueHeader << 2) | BASIC_TYPE_OBJECT);
    writeLittleEndian(out, 1, n, numSize);
    int idPos = 1 + numSize;
    for (int i = 0; i < n; i++) {
      writeLittleEndian(out, idPos + i * idSize, fieldIds[i], idSize);
    }
    writeChildren(out, idPos + n * idSize, offsetSize, dataPos, children);
    return out;
  }

  private static byte[] encodeArray(List<byte[]> children) {
    int n = children.size();
    int dataSize = totalSize(children);
    boolean isLarge = n > 0xFF;
    int numSize = isLarge ? 4 : 1;
    int offsetSize = sizeInBytes(dataSize);
    int offsetBytes = Math.multiplyExact(Math.addExact(n, 1), offsetSize);
    int dataPos = Math.addExact(1 + numSize, offsetBytes);
    byte[] out = new byte[Math.addExact(dataPos, dataSize)];
    int valueHeader = ((isLarge ? 1 : 0) << 2) | (offsetSize - 1);
    out[0] = (byte) ((valueHeader << 2) | BASIC_TYPE_ARRAY);
    writeLittleEndian(out, 1, n, numSize);
    writeChildren(out, 1 + numSize, offsetSize, dataPos, children);
    return out;
  }

  private static int totalSize(List<byte[]> children) {
    int size = 0;
    for (byte[] child : children) {
      size = Math.addExact(size, child.length);
    }
    return size;
  }

  private static void writeChildren(
      byte[] out, int offsetPos, int offsetSize, int dataPos, List<byte[]> children) {
    int offset = 0;
    for (int i = 0; i < children.size(); i++) {
      writeLittleEndian(out, offsetPos + i * offsetSize, offset, offsetSize);
      byte[] child = children.get(i);
      System.arraycopy(child, 0, out, dataPos + offset, child.length);
      offset += child.length;
    }
    writeLittleEndian(out, offsetPos + children.size() * offsetSize, offset, offsetSize);
  }
}
