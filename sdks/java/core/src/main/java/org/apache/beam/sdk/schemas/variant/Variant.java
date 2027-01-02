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
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.BASIC_TYPE_PRIMITIVE;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.BASIC_TYPE_SHORT_STRING;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.basicType;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.checkBounds;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.readSigned;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.readUnsigned;
import static org.apache.beam.sdk.schemas.variant.VariantEncoding.valueHeader;
import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;

import com.fasterxml.jackson.core.JsonGenerator;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.FixedPrecisionNumeric;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.schemas.logicaltypes.VariantLogicalType;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A semi-structured value (object, array or primitive) stored in the <a
 * href="https://github.com/apache/parquet-format/blob/master/VariantEncoding.md">Parquet Variant
 * binary encoding</a>, version 1.
 *
 * <p>A {@code Variant} is a pair of byte arrays, {@link #metadata()} (a dictionary of object keys)
 * and {@link #value()} (the self-describing encoded value). This is the same representation used by
 * Apache Iceberg v3, Apache Spark ({@code VariantVal}) and Apache Flink ({@code BinaryVariant}), so
 * the bytes can be exchanged with those systems as-is.
 *
 * <h3>Reading values</h3>
 *
 * <pre>{@code
 * Variant v = Variant.of(metadataBytes, valueBytes); // e.g. bytes read from Iceberg or Spark
 * if (v.getType() == VariantType.OBJECT) {
 *   Variant os = v.getField("device").getField("os");
 *   String value = os.getString();
 * }
 * }</pre>
 *
 * <h3>JSON</h3>
 *
 * <pre>{@code
 * Variant v = Variant.parseJson("{\"event\": \"login\", \"device\": {\"os\": \"ios\"}}");
 * v.get("$.device.os").getString();                          // "ios"
 * String os = v.get("$.device.os", Schema.FieldType.STRING); // "ios"
 * Long n = v.tryGet("$.device.os", Schema.FieldType.INT64);  // null: not a number
 * v.toJson(); // {"device":{"os":"ios"},"event":"login"}
 * }</pre>
 *
 * <h3>Equality</h3>
 *
 * <p>{@link #equals} and {@link #hashCode} compare the encoded bytes ({@link #metadata()} and
 * {@link #value()}), like Spark's {@code VariantVal} and Flink's {@code BinaryVariant}. The same
 * logical value can have different encodings, so use {@link #logicallyEqual} to compare values
 * instead: for example an INT8 {@code 1} logically equals an INT64 {@code 1} and a DECIMAL {@code
 * 1.0}, and object field order and dictionary layout do not matter. For the same reason, a Variant
 * should not be used as (part of) a grouping key.
 *
 * <p>Instances are immutable as long as the arrays passed to {@link #of} are not modified.
 */
public final class Variant implements Serializable {
  private static final long serialVersionUID = 1L;

  /** Objects with at most this many fields are searched linearly. */
  private static final int LINEAR_SEARCH_THRESHOLD = 32;

  /** Largest decimal precision of DECIMAL4, DECIMAL8 and DECIMAL16 values. */
  private static final int MAX_DECIMAL4_PRECISION = 9;

  private static final int MAX_DECIMAL8_PRECISION = 18;
  private static final int MAX_DECIMAL16_PRECISION = 38;

  /** Largest decimal scale allowed by the spec, for every decimal type. */
  private static final int MAX_DECIMAL_SCALE = 38;

  private static final long MICROS_PER_DAY = 86_400_000_000L;

  /** Variant type of each primitive type id, or {@code null} for unknown ids. */
  private static final @Nullable VariantType[] PRIMITIVE_TYPES = new VariantType[1 << 6];

  static {
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_NULL] = VariantType.NULL;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_TRUE] = VariantType.BOOLEAN;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_FALSE] = VariantType.BOOLEAN;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_INT8] = VariantType.INT8;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_INT16] = VariantType.INT16;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_INT32] = VariantType.INT32;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_INT64] = VariantType.INT64;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_DOUBLE] = VariantType.DOUBLE;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_DECIMAL4] = VariantType.DECIMAL4;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_DECIMAL8] = VariantType.DECIMAL8;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_DECIMAL16] = VariantType.DECIMAL16;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_DATE] = VariantType.DATE;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_TIMESTAMP] = VariantType.TIMESTAMP;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ] = VariantType.TIMESTAMP_NTZ;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_FLOAT] = VariantType.FLOAT;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_BINARY] = VariantType.BINARY;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_STRING] = VariantType.STRING;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_TIME] = VariantType.TIME;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_TIMESTAMP_NANOS] = VariantType.TIMESTAMP_NANOS;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ_NANOS] =
        VariantType.TIMESTAMP_NTZ_NANOS;
    PRIMITIVE_TYPES[VariantEncoding.PRIMITIVE_UUID] = VariantType.UUID;
  }

  private final byte[] metadata;
  private final byte[] valueBuffer;

  /** Start of this value inside {@link #valueBuffer}. Non-zero for nested values. */
  private final int pos;

  private Variant(byte[] metadata, byte[] valueBuffer, int pos) {
    this.metadata = metadata;
    this.valueBuffer = valueBuffer;
    this.pos = pos;
  }

  // ---------------------------------------------------------------------------------------------
  // Factories
  // ---------------------------------------------------------------------------------------------

  /**
   * Wraps existing Variant-encoded bytes without copying them. Throws {@link
   * MalformedVariantException} if the header bytes are invalid.
   */
  public static Variant of(byte[] metadata, byte[] value) {
    Objects.requireNonNull(metadata, "metadata");
    Objects.requireNonNull(value, "value");
    if (metadata.length < 1) {
      throw new MalformedVariantException("Variant metadata must not be empty");
    }
    int version = metadata[0] & VariantEncoding.VERSION_MASK;
    if (version != VariantEncoding.VERSION) {
      throw new MalformedVariantException("Unsupported Variant metadata version " + version);
    }
    if (value.length < 1) {
      throw new MalformedVariantException("Variant value must not be empty");
    }
    Variant variant = new Variant(metadata, value, 0);
    // Validates the header and ensures the encoded value fits within the buffer.
    variant.valueSize();
    return variant;
  }

  /**
   * Parses JSON text into a Variant.
   *
   * <ul>
   *   <li>Integers use the smallest of INT8, INT16, INT32 and INT64 that fits.
   *   <li>Other numbers written without an exponent are exact decimals when they need at most 38
   *       digits; all remaining numbers (with an exponent, or too many digits) are DOUBLE.
   *   <li>Strings stay strings; dates and timestamps are not detected.
   *   <li>Duplicate object keys are an error.
   * </ul>
   *
   * <p>The result is canonical: object fields are sorted by key and the metadata dictionary holds
   * exactly the keys used, so the same JSON value always produces the same bytes.
   *
   * @throws IllegalArgumentException if {@code json} is not valid JSON, contains duplicate object
   *     keys, unpaired UTF-16 surrogates, or a number that overflows {@code double} range.
   */
  public static Variant parseJson(String json) {
    Objects.requireNonNull(json, "json");
    return VariantBuilder.parseJson(json);
  }

  /**
   * Like {@link #parseJson}, but returns {@code null} instead of throwing when {@code json} is
   * {@code null} or not valid JSON.
   */
  public static @Nullable Variant tryParseJson(@Nullable String json) {
    if (json == null) {
      return null;
    }
    try {
      return VariantBuilder.parseJson(json);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Raw bytes
  // ---------------------------------------------------------------------------------------------

  /** The metadata (key dictionary) bytes. Zero-copy: the returned array must not be modified. */
  public byte[] metadata() {
    return metadata;
  }

  /**
   * The encoded value bytes. For a top-level Variant this is the array passed to {@link #of}
   * (zero-copy); for a nested value obtained via {@link #getField} etc. it is a copy of the value's
   * slice. The returned array must not be modified.
   */
  public byte[] value() {
    int size = valueSize();
    if (pos == 0 && size == valueBuffer.length) {
      return valueBuffer;
    }
    return Arrays.copyOfRange(valueBuffer, pos, pos + size);
  }

  // ---------------------------------------------------------------------------------------------
  // Type inspection
  // ---------------------------------------------------------------------------------------------

  private int header() {
    checkBounds(valueBuffer, pos, 1);
    return valueBuffer[pos] & 0xFF;
  }

  /** Returns the type of this value. */
  public VariantType getType() {
    int header = header();
    switch (basicType(header)) {
      case BASIC_TYPE_SHORT_STRING:
        return VariantType.STRING;
      case BASIC_TYPE_OBJECT:
        return VariantType.OBJECT;
      case BASIC_TYPE_ARRAY:
        return VariantType.ARRAY;
      default:
        return primitiveVariantType(valueHeader(header));
    }
  }

  private static VariantType primitiveVariantType(int primitiveType) {
    // valueHeader() returns 6 bits, so primitiveType is always a valid index.
    VariantType type = PRIMITIVE_TYPES[primitiveType];
    if (type == null) {
      throw new MalformedVariantException("Unknown Variant primitive type " + primitiveType);
    }
    return type;
  }

  /** Whether this is Variant null (JSON null). Distinct from a SQL/Java null field. */
  public boolean isVariantNull() {
    return getType() == VariantType.NULL;
  }

  /** Total encoded size of this value in bytes, without copying the underlying slice. */
  public int valueSize() {
    return checkedSize(rawValueSize());
  }

  private long rawValueSize() {
    int header = header();
    int vh = valueHeader(header);
    switch (basicType(header)) {
      case BASIC_TYPE_SHORT_STRING:
        return 1L + vh;
      case BASIC_TYPE_OBJECT:
        {
          ContainerLayout layout = objectLayout();
          return (long) (layout.dataStart - pos) + layout.offset(layout.numElements);
        }
      case BASIC_TYPE_ARRAY:
        {
          ContainerLayout layout = arrayLayout();
          return (long) (layout.dataStart - pos) + layout.offset(layout.numElements);
        }
      default:
        switch (vh) {
          case VariantEncoding.PRIMITIVE_NULL:
          case VariantEncoding.PRIMITIVE_TRUE:
          case VariantEncoding.PRIMITIVE_FALSE:
            return 1L;
          case VariantEncoding.PRIMITIVE_INT8:
            return 2L;
          case VariantEncoding.PRIMITIVE_INT16:
            return 3L;
          case VariantEncoding.PRIMITIVE_INT32:
          case VariantEncoding.PRIMITIVE_DATE:
          case VariantEncoding.PRIMITIVE_FLOAT:
            return 5L;
          case VariantEncoding.PRIMITIVE_INT64:
          case VariantEncoding.PRIMITIVE_DOUBLE:
          case VariantEncoding.PRIMITIVE_TIMESTAMP:
          case VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ:
          case VariantEncoding.PRIMITIVE_TIME:
          case VariantEncoding.PRIMITIVE_TIMESTAMP_NANOS:
          case VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ_NANOS:
            return 9L;
          case VariantEncoding.PRIMITIVE_DECIMAL4:
            return 6L;
          case VariantEncoding.PRIMITIVE_DECIMAL8:
            return 10L;
          case VariantEncoding.PRIMITIVE_DECIMAL16:
            return 18L;
          case VariantEncoding.PRIMITIVE_UUID:
            return 17L;
          case VariantEncoding.PRIMITIVE_BINARY:
          case VariantEncoding.PRIMITIVE_STRING:
            return 5L + readUnsigned(valueBuffer, pos + 1, 4);
          default:
            throw new MalformedVariantException("Unknown Variant primitive type " + vh);
        }
    }
  }

  private int checkedSize(long size) {
    if (size < 0 || size > valueBuffer.length - pos) {
      throw new MalformedVariantException(
          String.format(
              "Variant value is truncated: header requires %d bytes, got %d",
              size, valueBuffer.length - pos));
    }
    return (int) size;
  }

  // ---------------------------------------------------------------------------------------------
  // Primitive accessors
  // ---------------------------------------------------------------------------------------------

  private IllegalStateException wrongType(String expected) {
    return new IllegalStateException(
        String.format("Expected a Variant %s but found %s", expected, getType()));
  }

  public boolean getBoolean() {
    int header = header();
    if (basicType(header) == BASIC_TYPE_PRIMITIVE) {
      int type = valueHeader(header);
      if (type == VariantEncoding.PRIMITIVE_TRUE) {
        return true;
      } else if (type == VariantEncoding.PRIMITIVE_FALSE) {
        return false;
      }
    }
    throw wrongType("BOOLEAN");
  }

  /** Returns an INT8, INT16, INT32 or INT64 value as a {@code long}. */
  public long getLong() {
    switch (getType()) {
      case INT8:
        return readSigned(valueBuffer, pos + 1, 1);
      case INT16:
        return readSigned(valueBuffer, pos + 1, 2);
      case INT32:
        return readSigned(valueBuffer, pos + 1, 4);
      case INT64:
        return readSigned(valueBuffer, pos + 1, 8);
      default:
        throw wrongType("integer");
    }
  }

  /** Returns a DOUBLE or FLOAT value as a {@code double}. */
  public double getDouble() {
    switch (getType()) {
      case DOUBLE:
        return Double.longBitsToDouble(readSigned(valueBuffer, pos + 1, 8));
      case FLOAT:
        return getFloat();
      default:
        throw wrongType("DOUBLE");
    }
  }

  public float getFloat() {
    if (getType() != VariantType.FLOAT) {
      throw wrongType("FLOAT");
    }
    return Float.intBitsToFloat((int) readSigned(valueBuffer, pos + 1, 4));
  }

  /** Returns a DECIMAL4/8/16 value, or an integer value converted to a decimal. */
  public BigDecimal getDecimal() {
    VariantType type = getType();
    switch (type) {
      case INT8:
      case INT16:
      case INT32:
      case INT64:
        return BigDecimal.valueOf(getLong());
      case DECIMAL4:
      case DECIMAL8:
      case DECIMAL16:
        {
          checkBounds(valueBuffer, pos + 1, 1);
          int scale = valueBuffer[pos + 1] & 0xFF;
          if (scale > MAX_DECIMAL_SCALE) {
            throw new MalformedVariantException(
                String.format("Decimal scale %d exceeds %d", scale, MAX_DECIMAL_SCALE));
          }
          if (type == VariantType.DECIMAL4) {
            return checkPrecision(
                BigDecimal.valueOf(readSigned(valueBuffer, pos + 2, 4), scale),
                MAX_DECIMAL4_PRECISION);
          } else if (type == VariantType.DECIMAL8) {
            return checkPrecision(
                BigDecimal.valueOf(readSigned(valueBuffer, pos + 2, 8), scale),
                MAX_DECIMAL8_PRECISION);
          }
          checkBounds(valueBuffer, pos + 2, 16);
          byte[] bigEndian = new byte[16];
          for (int i = 0; i < 16; i++) {
            bigEndian[i] = valueBuffer[pos + 2 + 15 - i];
          }
          return checkPrecision(
              new BigDecimal(new BigInteger(bigEndian), scale), MAX_DECIMAL16_PRECISION);
        }
      default:
        throw wrongType("DECIMAL");
    }
  }

  private BigDecimal checkPrecision(BigDecimal decimal, int maxPrecision) {
    if (decimal.precision() > maxPrecision) {
      throw new MalformedVariantException(
          String.format(
              "Decimal precision %d exceeds %d for %s",
              decimal.precision(), maxPrecision, getType()));
    }
    return decimal;
  }

  public String getString() {
    int header = header();
    if (basicType(header) == BASIC_TYPE_SHORT_STRING) {
      int length = valueHeader(header);
      checkBounds(valueBuffer, pos + 1, length);
      return new String(valueBuffer, pos + 1, length, StandardCharsets.UTF_8);
    }
    if (basicType(header) == BASIC_TYPE_PRIMITIVE
        && valueHeader(header) == VariantEncoding.PRIMITIVE_STRING) {
      int length = readUnsigned(valueBuffer, pos + 1, 4);
      checkBounds(valueBuffer, pos + 5, length);
      return new String(valueBuffer, pos + 5, length, StandardCharsets.UTF_8);
    }
    throw wrongType("STRING");
  }

  public byte[] getBinary() {
    if (getType() != VariantType.BINARY) {
      throw wrongType("BINARY");
    }
    int length = readUnsigned(valueBuffer, pos + 1, 4);
    checkBounds(valueBuffer, pos + 5, length);
    return Arrays.copyOfRange(valueBuffer, pos + 5, pos + 5 + length);
  }

  public LocalDate getDate() {
    if (getType() != VariantType.DATE) {
      throw wrongType("DATE");
    }
    return LocalDate.ofEpochDay(readSigned(valueBuffer, pos + 1, 4));
  }

  /** Returns a TIMESTAMP or TIMESTAMP_NANOS (UTC adjusted) value. */
  public Instant getTimestamp() {
    VariantType type = getType();
    if (type == VariantType.TIMESTAMP) {
      return microsToInstant(readSigned(valueBuffer, pos + 1, 8));
    } else if (type == VariantType.TIMESTAMP_NANOS) {
      return nanosToInstant(readSigned(valueBuffer, pos + 1, 8));
    }
    throw wrongType("TIMESTAMP");
  }

  /** Returns a TIMESTAMP_NTZ or TIMESTAMP_NTZ_NANOS value. */
  public LocalDateTime getTimestampNtz() {
    VariantType type = getType();
    Instant instant;
    if (type == VariantType.TIMESTAMP_NTZ) {
      instant = microsToInstant(readSigned(valueBuffer, pos + 1, 8));
    } else if (type == VariantType.TIMESTAMP_NTZ_NANOS) {
      instant = nanosToInstant(readSigned(valueBuffer, pos + 1, 8));
    } else {
      throw wrongType("TIMESTAMP_NTZ");
    }
    return LocalDateTime.ofEpochSecond(instant.getEpochSecond(), instant.getNano(), ZoneOffset.UTC);
  }

  public LocalTime getTime() {
    if (getType() != VariantType.TIME) {
      throw wrongType("TIME");
    }
    long micros = readSigned(valueBuffer, pos + 1, 8);
    if (micros < 0 || micros >= MICROS_PER_DAY) {
      throw new MalformedVariantException(
          String.format("TIME value %d is not in [0, %d) microseconds", micros, MICROS_PER_DAY));
    }
    return LocalTime.ofNanoOfDay(micros * 1000L);
  }

  public UUID getUuid() {
    if (getType() != VariantType.UUID) {
      throw wrongType("UUID");
    }
    checkBounds(valueBuffer, pos + 1, 16);
    long msb = 0;
    long lsb = 0;
    for (int i = 0; i < 8; i++) {
      msb = (msb << 8) | (valueBuffer[pos + 1 + i] & 0xFF);
      lsb = (lsb << 8) | (valueBuffer[pos + 9 + i] & 0xFF);
    }
    return new UUID(msb, lsb);
  }

  private static Instant microsToInstant(long micros) {
    return Instant.ofEpochSecond(
        Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000L);
  }

  private static Instant nanosToInstant(long nanos) {
    return Instant.ofEpochSecond(
        Math.floorDiv(nanos, 1_000_000_000L), Math.floorMod(nanos, 1_000_000_000L));
  }

  // ---------------------------------------------------------------------------------------------
  // Objects and arrays
  // ---------------------------------------------------------------------------------------------

  /** Parsed header of an object or array. */
  private final class ContainerLayout {
    final int numElements;
    final int idStart; // objects only
    final int idSize; // objects only
    final int offsetStart;
    final int offsetSize;
    final int dataStart;

    ContainerLayout(int numElements, int idStart, int idSize, int offsetStart, int offsetSize) {
      this.numElements = numElements;
      this.idStart = idStart;
      this.idSize = idSize;
      this.offsetStart = offsetStart;
      this.offsetSize = offsetSize;
      long dataStartLong = (long) offsetStart + ((long) numElements + 1L) * offsetSize;
      if (dataStartLong > valueBuffer.length) {
        throw new MalformedVariantException(
            String.format(
                "Variant container header exceeds buffer length: need %d bytes, got %d",
                dataStartLong, valueBuffer.length));
      }
      this.dataStart = (int) dataStartLong;
    }

    int offset(int i) {
      return readUnsigned(valueBuffer, offsetStart + i * offsetSize, offsetSize);
    }

    int fieldId(int i) {
      return readUnsigned(valueBuffer, idStart + i * idSize, idSize);
    }

    Variant child(int i) {
      return new Variant(metadata, valueBuffer, dataStart + offset(i));
    }
  }

  private ContainerLayout objectLayout() {
    int vh = valueHeader(header());
    int offsetSize = (vh & 0x03) + 1;
    int idSize = ((vh >> 2) & 0x03) + 1;
    boolean isLarge = ((vh >> 4) & 0x01) == 1;
    int numSize = isLarge ? 4 : 1;
    int numElements = readUnsigned(valueBuffer, pos + 1, numSize);
    int idStart = pos + 1 + numSize;
    long offsetStartLong = (long) idStart + (long) numElements * idSize;
    if (offsetStartLong > valueBuffer.length) {
      throw new MalformedVariantException(
          String.format(
              "Variant object header exceeds buffer length: need %d bytes, got %d",
              offsetStartLong, valueBuffer.length));
    }
    return new ContainerLayout(numElements, idStart, idSize, (int) offsetStartLong, offsetSize);
  }

  private ContainerLayout arrayLayout() {
    int vh = valueHeader(header());
    int offsetSize = (vh & 0x03) + 1;
    boolean isLarge = ((vh >> 2) & 0x01) == 1;
    int numSize = isLarge ? 4 : 1;
    int numElements = readUnsigned(valueBuffer, pos + 1, numSize);
    return new ContainerLayout(numElements, 0, 0, pos + 1 + numSize, offsetSize);
  }

  private ContainerLayout requireObject() {
    if (basicType(header()) != BASIC_TYPE_OBJECT) {
      throw wrongType("OBJECT");
    }
    return objectLayout();
  }

  private ContainerLayout requireArray() {
    if (basicType(header()) != BASIC_TYPE_ARRAY) {
      throw wrongType("ARRAY");
    }
    return arrayLayout();
  }

  /** Number of fields of an OBJECT. */
  public int objectSize() {
    return requireObject().numElements;
  }

  /** Field names of an OBJECT, in encoded (lexicographic) order. */
  public List<String> fieldNames() {
    ContainerLayout layout = requireObject();
    List<String> names = new ArrayList<>(layout.numElements);
    for (int i = 0; i < layout.numElements; i++) {
      names.add(metadataKey(layout.fieldId(i)));
    }
    return Collections.unmodifiableList(names);
  }

  /** Returns the value of field {@code name} of an OBJECT, or {@code null} if it is missing. */
  public @Nullable Variant getField(String name) {
    ContainerLayout layout = requireObject();
    int n = layout.numElements;
    if (n <= LINEAR_SEARCH_THRESHOLD) {
      for (int i = 0; i < n; i++) {
        if (metadataKey(layout.fieldId(i)).equals(name)) {
          return layout.child(i);
        }
      }
      return null;
    }
    // Field ids are sorted by field name in unsigned UTF-8 byte order, so binary search.
    Variant field = binarySearch(layout, name, VariantEncoding::compareKeys);
    if (field == null && containsSurrogate(name)) {
      // Older Spark versions sorted keys in UTF-16 order (String.compareTo). The two orders differ
      // only for keys with a code unit at or above U+D800, so retry in UTF-16 order for those.
      field = binarySearch(layout, name, String::compareTo);
    }
    return field;
  }

  private @Nullable Variant binarySearch(
      ContainerLayout layout, String name, Comparator<String> keyOrder) {
    int lo = 0;
    int hi = layout.numElements - 1;
    while (lo <= hi) {
      int mid = (lo + hi) >>> 1;
      int cmp = keyOrder.compare(metadataKey(layout.fieldId(mid)), name);
      if (cmp == 0) {
        return layout.child(mid);
      } else if (cmp < 0) {
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return null;
  }

  private static boolean containsSurrogate(String name) {
    for (int i = 0; i < name.length(); i++) {
      if (name.charAt(i) >= Character.MIN_SURROGATE) {
        return true;
      }
    }
    return false;
  }

  /** Number of elements of an ARRAY. */
  public int arraySize() {
    return requireArray().numElements;
  }

  /** Returns element {@code index} of an ARRAY. */
  public Variant getElement(int index) {
    ContainerLayout layout = requireArray();
    if (index < 0 || index >= layout.numElements) {
      throw new IndexOutOfBoundsException(
          String.format(
              "Index %d out of bounds for Variant array of size %d", index, layout.numElements));
    }
    return layout.child(index);
  }

  private String metadataKey(int id) {
    int header = metadata[0] & 0xFF;
    int offsetSize = ((header >> 6) & 0x03) + 1;
    int dictionarySize = readUnsigned(metadata, 1, offsetSize);
    if (id < 0 || id >= dictionarySize) {
      throw new MalformedVariantException(
          String.format("Field id %d out of range for dictionary of size %d", id, dictionarySize));
    }
    int offsetStart = 1 + offsetSize;
    int stringStart = offsetStart + (dictionarySize + 1) * offsetSize;
    int start = readUnsigned(metadata, offsetStart + id * offsetSize, offsetSize);
    int end = readUnsigned(metadata, offsetStart + (id + 1) * offsetSize, offsetSize);
    if (end < start) {
      throw new MalformedVariantException("Metadata offsets are not monotonic");
    }
    checkBounds(metadata, stringStart + start, end - start);
    return new String(metadata, stringStart + start, end - start, StandardCharsets.UTF_8);
  }

  /**
   * Returns the value at a JSON path.
   *
   * <p>The path starts with {@code $} (this value), followed by any number of {@code .name}, {@code
   * ['name']}, {@code ["name"]} or {@code [index]} segments, for example {@code $.device.os} or
   * {@code $.items[0]['sku.id']}. Inside quoted keys, {@code \\} and the matching quote ({@code \'}
   * or {@code \"}) may be escaped; other escape sequences are rejected.
   *
   * @return the value, or {@code null} if the path does not exist: a missing key, an index out of
   *     range, or a segment applied to a value of the wrong type. A JSON {@code null} at the path
   *     is returned as a Variant null (see {@link #isVariantNull()}).
   * @throws IllegalArgumentException if the path is malformed.
   */
  public @Nullable Variant get(String path) {
    Objects.requireNonNull(path, "path");
    Variant current = this;
    for (Object segment : VariantPath.parse(path)) {
      @Nullable Variant next = null;
      if (segment instanceof String) {
        if (basicType(current.header()) == BASIC_TYPE_OBJECT) {
          next = current.getField((String) segment);
        }
      } else {
        int index = (Integer) segment;
        if (basicType(current.header()) == BASIC_TYPE_ARRAY && index < current.arraySize()) {
          next = current.getElement(index);
        }
      }
      if (next == null) {
        return null;
      }
      current = next;
    }
    return current;
  }

  private static final Set<String> SUPPORTED_LOGICAL_TYPE_IDENTIFIERS =
      ImmutableSet.of(
          VariantLogicalType.IDENTIFIER,
          SqlTypes.DATE.getIdentifier(),
          SqlTypes.TIME.getIdentifier(),
          SqlTypes.DATETIME.getIdentifier(),
          Timestamp.IDENTIFIER,
          MicrosInstant.IDENTIFIER,
          NanosInstant.IDENTIFIER,
          SqlTypes.UUID.getIdentifier(),
          FixedPrecisionNumeric.IDENTIFIER);

  /**
   * Extracts the value at {@code path} and converts it to a Beam schema type.
   *
   * <p>Supported target types: {@code BOOLEAN}, {@code BYTE}, {@code INT16}, {@code INT32}, {@code
   * INT64}, {@code FLOAT}, {@code DOUBLE}, {@code DECIMAL}, {@code STRING}, {@code BYTES}, {@code
   * DATETIME} (millisecond precision), and the logical types {@link SqlTypes#DATE}, {@link
   * SqlTypes#TIME}, {@link SqlTypes#DATETIME}, {@link Timestamp}, {@link MicrosInstant}, {@link
   * NanosInstant}, {@link SqlTypes#UUID}, {@link FixedPrecisionNumeric}, and {@link
   * SqlTypes#VARIANT}.
   *
   * <p>Integer targets accept any exact numeric (integer or decimal) that has no fractional part
   * and fits in the target range. {@code STRING} accepts any value; non-strings are returned as
   * JSON text.
   *
   * @return the converted value (the logical type's input type for logical types), or {@code null}
   *     if the path does not exist or holds Variant null.
   * @throws IllegalArgumentException if the path is malformed or the value cannot be converted to
   *     {@code type}.
   * @throws UnsupportedOperationException if {@code type} is not a supported target type.
   */
  @SuppressWarnings("TypeParameterUnusedInFormals")
  public <T> @Nullable T get(String path, Schema.FieldType type) {
    return getTyped(path, type, true);
  }

  /**
   * Like {@link #get(String, Schema.FieldType)}, but returns {@code null} instead of throwing when
   * the value cannot be converted. A malformed path still throws {@link IllegalArgumentException},
   * and an unsupported target type still throws {@link UnsupportedOperationException}.
   */
  @SuppressWarnings("TypeParameterUnusedInFormals")
  public <T> @Nullable T tryGet(String path, Schema.FieldType type) {
    return getTyped(path, type, false);
  }

  @SuppressWarnings("TypeParameterUnusedInFormals")
  private <T> @Nullable T getTyped(String path, Schema.FieldType type, boolean throwOnCastFailure) {
    Objects.requireNonNull(type, "type");
    validateTargetType(type);
    Variant value = get(path);
    if (value == null || value.isVariantNull()) {
      return null;
    }
    try {
      @SuppressWarnings("unchecked")
      T result = (T) value.convertTo(type);
      return result;
    } catch (MalformedVariantException e) {
      throw e;
    } catch (IllegalStateException | ArithmeticException | IllegalArgumentException e) {
      if (!throwOnCastFailure) {
        return null;
      }
      throw new IllegalArgumentException(
          String.format("Cannot convert Variant %s at %s to %s", value.getType(), path, type), e);
    }
  }

  private static void validateTargetType(Schema.FieldType type) {
    switch (type.getTypeName()) {
      case BOOLEAN:
      case BYTE:
      case INT16:
      case INT32:
      case INT64:
      case FLOAT:
      case DOUBLE:
      case DECIMAL:
      case STRING:
      case BYTES:
      case DATETIME:
        return;
      case LOGICAL_TYPE:
        String identifier = checkArgumentNotNull(type.getLogicalType()).getIdentifier();
        if (SUPPORTED_LOGICAL_TYPE_IDENTIFIERS.contains(identifier)) {
          return;
        }
        throw new UnsupportedOperationException(
            "Converting a Variant to " + type + " is not supported");
      default:
        throw new UnsupportedOperationException(
            "Converting a Variant to "
                + type
                + " is not supported; extract it as SqlTypes.VARIANT instead");
    }
  }

  private Object convertTo(Schema.FieldType type) {
    switch (type.getTypeName()) {
      case BOOLEAN:
        return getBoolean();
      case BYTE:
        return exactInteger().byteValueExact();
      case INT16:
        return exactInteger().shortValueExact();
      case INT32:
        return exactInteger().intValueExact();
      case INT64:
        return exactInteger().longValueExact();
      case FLOAT:
        return numericAsFloat();
      case DOUBLE:
        return numericAsDouble();
      case DECIMAL:
        return numericAsDecimal();
      case STRING:
        return getType() == VariantType.STRING ? getString() : toJson();
      case BYTES:
        return getBinary();
      case DATETIME:
        return new org.joda.time.Instant(getTimestamp().toEpochMilli());
      case LOGICAL_TYPE:
        return convertToLogicalType(
            checkArgumentNotNull(type.getLogicalType()).getIdentifier(), type);
      default:
        throw new UnsupportedOperationException(
            "Converting a Variant to "
                + type
                + " is not supported; extract it as SqlTypes.VARIANT instead");
    }
  }

  private Object convertToLogicalType(String identifier, Schema.FieldType type) {
    if (VariantLogicalType.IDENTIFIER.equals(identifier)) {
      return this;
    } else if (SqlTypes.DATE.getIdentifier().equals(identifier)) {
      return getDate();
    } else if (SqlTypes.TIME.getIdentifier().equals(identifier)) {
      return getTime();
    } else if (SqlTypes.DATETIME.getIdentifier().equals(identifier)) {
      LocalDateTime dt = getTimestampNtz();
      Schema.LogicalType<?, ?> logicalType = checkArgumentNotNull(type.getLogicalType());
      if (logicalType instanceof DateTime) {
        ((DateTime) logicalType).toBaseType(dt);
      }
      return dt;
    } else if (Timestamp.IDENTIFIER.equals(identifier)) {
      Instant ts = getTimestamp();
      Schema.LogicalType<?, ?> logicalType = checkArgumentNotNull(type.getLogicalType());
      if (logicalType instanceof Timestamp) {
        ((Timestamp) logicalType).toBaseType(ts);
      }
      return ts;
    } else if (MicrosInstant.IDENTIFIER.equals(identifier)) {
      Instant ts = getTimestamp();
      Timestamp.MICROS.toBaseType(ts);
      return ts;
    } else if (NanosInstant.IDENTIFIER.equals(identifier)) {
      return getTimestamp();
    } else if (SqlTypes.UUID.getIdentifier().equals(identifier)) {
      return getUuid();
    } else if (FixedPrecisionNumeric.IDENTIFIER.equals(identifier)) {
      BigDecimal decimal = numericAsDecimal();
      Schema.LogicalType<?, ?> logicalType = checkArgumentNotNull(type.getLogicalType());
      if (logicalType instanceof FixedPrecisionNumeric) {
        return ((FixedPrecisionNumeric) logicalType).toInputType(decimal);
      }
      return decimal;
    }
    throw new UnsupportedOperationException(
        "Converting a Variant to " + type + " is not supported");
  }

  /** Any exact numeric (integer or decimal) with no fractional part. */
  private BigInteger exactInteger() {
    return getDecimal().toBigIntegerExact();
  }

  private BigDecimal numericAsDecimal() {
    VariantType type = getType();
    if (type == VariantType.FLOAT) {
      float f = getFloat();
      if (!Float.isFinite(f)) {
        throw new ArithmeticException("Cannot convert non-finite floating-point value to DECIMAL");
      }
      return new BigDecimal(Float.toString(f));
    }
    if (type == VariantType.DOUBLE) {
      double d = getDouble();
      if (!Double.isFinite(d)) {
        throw new ArithmeticException("Cannot convert non-finite floating-point value to DECIMAL");
      }
      return BigDecimal.valueOf(d);
    }
    return getDecimal();
  }

  private float numericAsFloat() {
    VariantType type = getType();
    if (type == VariantType.FLOAT) {
      return getFloat();
    }
    if (type == VariantType.DOUBLE) {
      return (float) getDouble();
    }
    return getDecimal().floatValue();
  }

  private double numericAsDouble() {
    VariantType type = getType();
    if (type == VariantType.FLOAT || type == VariantType.DOUBLE) {
      return getDouble();
    }
    return getDecimal().doubleValue();
  }

  // ---------------------------------------------------------------------------------------------
  // JSON
  // ---------------------------------------------------------------------------------------------

  /**
   * Returns this value as JSON text.
   *
   * <p>Object fields are written in key order. Types JSON does not have are written as strings:
   * DATE, TIME, TIMESTAMP and UUID in ISO-8601 / canonical form (UTC-adjusted timestamps end in
   * {@code Z}), BINARY as base64, and non-finite FLOAT / DOUBLE values as {@code "NaN"}, {@code
   * "Infinity"} or {@code "-Infinity"}. Decimals keep their scale, for example {@code 7.50}.
   */
  public String toJson() {
    StringWriter writer = new StringWriter();
    try (JsonGenerator gen = VariantBuilder.JSON_FACTORY.createGenerator(writer)) {
      writeJson(gen);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return writer.toString();
  }

  private void writeJson(JsonGenerator gen) throws IOException {
    VariantType type = getType();
    switch (type) {
      case NULL:
        gen.writeNull();
        break;
      case BOOLEAN:
        gen.writeBoolean(getBoolean());
        break;
      case INT8:
      case INT16:
      case INT32:
      case INT64:
        gen.writeNumber(getLong());
        break;
      case FLOAT:
        gen.writeNumber(getFloat());
        break;
      case DOUBLE:
        gen.writeNumber(getDouble());
        break;
      case DECIMAL4:
      case DECIMAL8:
      case DECIMAL16:
        gen.writeNumber(getDecimal().toPlainString());
        break;
      case STRING:
        gen.writeString(getString());
        break;
      case BINARY:
        gen.writeBinary(getBinary());
        break;
      case DATE:
        gen.writeString(getDate().toString());
        break;
      case TIMESTAMP:
      case TIMESTAMP_NANOS:
        gen.writeString(getTimestamp().toString());
        break;
      case TIMESTAMP_NTZ:
      case TIMESTAMP_NTZ_NANOS:
        {
          LocalDateTime dt = getTimestampNtz();
          gen.writeString(
              dt.getSecond() == 0 && dt.getNano() == 0 ? dt.toString() + ":00" : dt.toString());
          break;
        }
      case TIME:
        {
          LocalTime t = getTime();
          gen.writeString(
              t.getSecond() == 0 && t.getNano() == 0 ? t.toString() + ":00" : t.toString());
          break;
        }
      case UUID:
        gen.writeString(getUuid().toString());
        break;
      case OBJECT:
        {
          ContainerLayout layout = objectLayout();
          gen.writeStartObject();
          for (int i = 0; i < layout.numElements; i++) {
            gen.writeFieldName(metadataKey(layout.fieldId(i)));
            layout.child(i).writeJson(gen);
          }
          gen.writeEndObject();
          break;
        }
      case ARRAY:
        {
          ContainerLayout layout = arrayLayout();
          gen.writeStartArray();
          for (int i = 0; i < layout.numElements; i++) {
            layout.child(i).writeJson(gen);
          }
          gen.writeEndArray();
          break;
        }
      default:
        throw new IllegalStateException("Unhandled Variant type " + type);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Equality
  // ---------------------------------------------------------------------------------------------

  /** Groups of types whose values are compared with each other. */
  private enum Family {
    NULL,
    BOOLEAN,
    EXACT_NUMERIC,
    FLOAT,
    DOUBLE,
    STRING,
    BINARY,
    DATE,
    TIMESTAMP,
    TIMESTAMP_NTZ,
    TIME,
    UUID,
    OBJECT,
    ARRAY
  }

  private static Family family(VariantType type) {
    switch (type) {
      case NULL:
        return Family.NULL;
      case BOOLEAN:
        return Family.BOOLEAN;
      case INT8:
      case INT16:
      case INT32:
      case INT64:
      case DECIMAL4:
      case DECIMAL8:
      case DECIMAL16:
        return Family.EXACT_NUMERIC;
      case FLOAT:
        return Family.FLOAT;
      case DOUBLE:
        return Family.DOUBLE;
      case STRING:
        return Family.STRING;
      case BINARY:
        return Family.BINARY;
      case DATE:
        return Family.DATE;
      case TIMESTAMP:
      case TIMESTAMP_NANOS:
        return Family.TIMESTAMP;
      case TIMESTAMP_NTZ:
      case TIMESTAMP_NTZ_NANOS:
        return Family.TIMESTAMP_NTZ;
      case TIME:
        return Family.TIME;
      case UUID:
        return Family.UUID;
      case OBJECT:
        return Family.OBJECT;
      case ARRAY:
        return Family.ARRAY;
      default:
        throw new IllegalStateException("Unhandled Variant type " + type);
    }
  }

  @Override
  public boolean equals(@Nullable Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof Variant)) {
      return false;
    }
    Variant other = (Variant) o;
    return Arrays.equals(metadata, other.metadata) && Arrays.equals(value(), other.value());
  }

  @Override
  public int hashCode() {
    return 31 * Arrays.hashCode(metadata) + Arrays.hashCode(value());
  }

  /**
   * Whether {@code a} and {@code b} hold the same logical value, regardless of how they are
   * encoded.
   *
   * <p>Values are compared within the <a
   * href="https://github.com/apache/parquet-format/blob/master/VariantEncoding.md#encoding-types">equivalence
   * classes</a> of the spec: INT8 to INT64 and DECIMAL4 to DECIMAL16 compare by numeric value, a
   * timestamp compares equal to its nanosecond-precision counterpart, and objects compare by their
   * set of fields regardless of field order or dictionary layout. FLOAT and DOUBLE are separate
   * classes, so a FLOAT never equals a DOUBLE.
   */
  public static boolean logicallyEqual(Variant a, Variant b) {
    Family family = family(a.getType());
    if (family != family(b.getType())) {
      return false;
    }
    switch (family) {
      case NULL:
        return true;
      case BOOLEAN:
        return a.getBoolean() == b.getBoolean();
      case EXACT_NUMERIC:
        return a.getDecimal().compareTo(b.getDecimal()) == 0;
      case FLOAT:
        return Float.compare(a.getFloat(), b.getFloat()) == 0;
      case DOUBLE:
        return Double.compare(a.getDouble(), b.getDouble()) == 0;
      case STRING:
        return a.getString().equals(b.getString());
      case BINARY:
        return Arrays.equals(a.getBinary(), b.getBinary());
      case DATE:
        return a.getDate().equals(b.getDate());
      case TIMESTAMP:
        return a.getTimestamp().equals(b.getTimestamp());
      case TIMESTAMP_NTZ:
        return a.getTimestampNtz().equals(b.getTimestampNtz());
      case TIME:
        return a.getTime().equals(b.getTime());
      case UUID:
        return a.getUuid().equals(b.getUuid());
      case OBJECT:
        {
          ContainerLayout layout = a.objectLayout();
          if (layout.numElements != b.objectSize()) {
            return false;
          }
          for (int i = 0; i < layout.numElements; i++) {
            Variant other = b.getField(a.metadataKey(layout.fieldId(i)));
            if (other == null || !logicallyEqual(layout.child(i), other)) {
              return false;
            }
          }
          return true;
        }
      case ARRAY:
        {
          int n = a.arraySize();
          if (n != b.arraySize()) {
            return false;
          }
          for (int i = 0; i < n; i++) {
            if (!logicallyEqual(a.getElement(i), b.getElement(i))) {
              return false;
            }
          }
          return true;
        }
      default:
        throw new IllegalStateException("Unhandled family " + family);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Serialization
  // ---------------------------------------------------------------------------------------------

  /**
   * Serializes only this value's own bytes, not the whole parent buffer of a nested value, and
   * validates them again on deserialization.
   */
  private Object writeReplace() {
    return new SerializedForm(metadata, value());
  }

  private void readObject(ObjectInputStream in) throws InvalidObjectException {
    throw new InvalidObjectException("Variant must be deserialized through its serialized form");
  }

  /** Serialized form of a {@link Variant}: its metadata and value bytes. */
  private static final class SerializedForm implements Serializable {
    private static final long serialVersionUID = 1L;

    private final byte[] metadata;
    private final byte[] value;

    SerializedForm(byte[] metadata, byte[] value) {
      this.metadata = metadata;
      this.value = value;
    }

    private Object readResolve() {
      return Variant.of(metadata, value);
    }
  }

  @Override
  public String toString() {
    return "Variant{type=" + getType() + ", valueSize=" + valueSize() + "}";
  }
}
