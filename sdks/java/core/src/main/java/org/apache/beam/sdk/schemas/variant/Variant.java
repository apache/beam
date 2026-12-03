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

import java.io.Serializable;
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
import java.util.UUID;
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
 * <h3>Equality</h3>
 *
 * <p>{@link #equals} and {@link #hashCode} compare the <em>logical</em> value: for example an INT8
 * {@code 1} equals an INT64 {@code 1} and a DECIMAL {@code 1.0}, and object field order and
 * dictionary layout do not matter. Because logically equal values can have different encodings, a
 * Variant should not be used as (part of) a grouping key.
 *
 * <p>Instances are immutable as long as the arrays passed to {@link #of} are not modified.
 */
public final class Variant implements Serializable {
  private static final long serialVersionUID = 1L;

  /** Objects with at most this many fields are searched linearly. */
  private static final int LINEAR_SEARCH_THRESHOLD = 32;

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
    int size = variant.valueSize();
    if (size > value.length) {
      throw new MalformedVariantException(
          String.format(
              "Variant value is truncated: header requires %d bytes, got %d", size, value.length));
    }
    return variant;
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
    switch (primitiveType) {
      case VariantEncoding.PRIMITIVE_NULL:
        return VariantType.NULL;
      case VariantEncoding.PRIMITIVE_TRUE:
      case VariantEncoding.PRIMITIVE_FALSE:
        return VariantType.BOOLEAN;
      case VariantEncoding.PRIMITIVE_INT8:
        return VariantType.INT8;
      case VariantEncoding.PRIMITIVE_INT16:
        return VariantType.INT16;
      case VariantEncoding.PRIMITIVE_INT32:
        return VariantType.INT32;
      case VariantEncoding.PRIMITIVE_INT64:
        return VariantType.INT64;
      case VariantEncoding.PRIMITIVE_DOUBLE:
        return VariantType.DOUBLE;
      case VariantEncoding.PRIMITIVE_DECIMAL4:
        return VariantType.DECIMAL4;
      case VariantEncoding.PRIMITIVE_DECIMAL8:
        return VariantType.DECIMAL8;
      case VariantEncoding.PRIMITIVE_DECIMAL16:
        return VariantType.DECIMAL16;
      case VariantEncoding.PRIMITIVE_DATE:
        return VariantType.DATE;
      case VariantEncoding.PRIMITIVE_TIMESTAMP:
        return VariantType.TIMESTAMP;
      case VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ:
        return VariantType.TIMESTAMP_NTZ;
      case VariantEncoding.PRIMITIVE_FLOAT:
        return VariantType.FLOAT;
      case VariantEncoding.PRIMITIVE_BINARY:
        return VariantType.BINARY;
      case VariantEncoding.PRIMITIVE_STRING:
        return VariantType.STRING;
      case VariantEncoding.PRIMITIVE_TIME:
        return VariantType.TIME;
      case VariantEncoding.PRIMITIVE_TIMESTAMP_NANOS:
        return VariantType.TIMESTAMP_NANOS;
      case VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ_NANOS:
        return VariantType.TIMESTAMP_NTZ_NANOS;
      case VariantEncoding.PRIMITIVE_UUID:
        return VariantType.UUID;
      default:
        throw new MalformedVariantException("Unknown Variant primitive type " + primitiveType);
    }
  }

  /** Whether this is Variant null (JSON null). Distinct from a SQL/Java null field. */
  public boolean isVariantNull() {
    return getType() == VariantType.NULL;
  }

  /** Total encoded size of this value in bytes. */
  int valueSize() {
    int header = header();
    int vh = valueHeader(header);
    switch (basicType(header)) {
      case BASIC_TYPE_SHORT_STRING:
        return 1 + vh;
      case BASIC_TYPE_OBJECT:
        {
          ContainerLayout layout = objectLayout();
          return layout.dataStart - pos + layout.offset(layout.numElements);
        }
      case BASIC_TYPE_ARRAY:
        {
          ContainerLayout layout = arrayLayout();
          return layout.dataStart - pos + layout.offset(layout.numElements);
        }
      default:
        switch (vh) {
          case VariantEncoding.PRIMITIVE_NULL:
          case VariantEncoding.PRIMITIVE_TRUE:
          case VariantEncoding.PRIMITIVE_FALSE:
            return 1;
          case VariantEncoding.PRIMITIVE_INT8:
            return 2;
          case VariantEncoding.PRIMITIVE_INT16:
            return 3;
          case VariantEncoding.PRIMITIVE_INT32:
          case VariantEncoding.PRIMITIVE_DATE:
          case VariantEncoding.PRIMITIVE_FLOAT:
            return 5;
          case VariantEncoding.PRIMITIVE_INT64:
          case VariantEncoding.PRIMITIVE_DOUBLE:
          case VariantEncoding.PRIMITIVE_TIMESTAMP:
          case VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ:
          case VariantEncoding.PRIMITIVE_TIME:
          case VariantEncoding.PRIMITIVE_TIMESTAMP_NANOS:
          case VariantEncoding.PRIMITIVE_TIMESTAMP_NTZ_NANOS:
            return 9;
          case VariantEncoding.PRIMITIVE_DECIMAL4:
            return 6;
          case VariantEncoding.PRIMITIVE_DECIMAL8:
            return 10;
          case VariantEncoding.PRIMITIVE_DECIMAL16:
            return 18;
          case VariantEncoding.PRIMITIVE_UUID:
            return 17;
          case VariantEncoding.PRIMITIVE_BINARY:
          case VariantEncoding.PRIMITIVE_STRING:
            return 5 + readUnsigned(valueBuffer, pos + 1, 4);
          default:
            throw new MalformedVariantException("Unknown Variant primitive type " + vh);
        }
    }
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
          if (type == VariantType.DECIMAL4) {
            return BigDecimal.valueOf(readSigned(valueBuffer, pos + 2, 4), scale);
          } else if (type == VariantType.DECIMAL8) {
            return BigDecimal.valueOf(readSigned(valueBuffer, pos + 2, 8), scale);
          }
          checkBounds(valueBuffer, pos + 2, 16);
          byte[] bigEndian = new byte[16];
          for (int i = 0; i < 16; i++) {
            bigEndian[i] = valueBuffer[pos + 2 + 15 - i];
          }
          return new BigDecimal(new BigInteger(bigEndian), scale);
        }
      default:
        throw wrongType("DECIMAL");
    }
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
    return LocalTime.ofNanoOfDay(readSigned(valueBuffer, pos + 1, 8) * 1000L);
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
      this.dataStart = offsetStart + (numElements + 1) * offsetSize;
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
    return new ContainerLayout(
        numElements, idStart, idSize, idStart + numElements * idSize, offsetSize);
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

  // ---------------------------------------------------------------------------------------------
  // Equality
  // ---------------------------------------------------------------------------------------------

  /** Groups of types whose values are compared with each other. */
  private enum Family {
    NULL,
    BOOLEAN,
    EXACT_NUMERIC,
    FLOATING_POINT,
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
      case DOUBLE:
        return Family.FLOATING_POINT;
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
    return logicallyEqual(this, (Variant) o);
  }

  private static boolean logicallyEqual(Variant a, Variant b) {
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
      case FLOATING_POINT:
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

  @Override
  public int hashCode() {
    Family family = family(getType());
    switch (family) {
      case NULL:
        return 0;
      case BOOLEAN:
        return Boolean.hashCode(getBoolean());
      case EXACT_NUMERIC:
        {
          BigDecimal d = getDecimal();
          return d.signum() == 0 ? 0 : d.stripTrailingZeros().hashCode();
        }
      case FLOATING_POINT:
        return Double.hashCode(getDouble());
      case STRING:
        return getString().hashCode();
      case BINARY:
        return Arrays.hashCode(getBinary());
      case DATE:
        return getDate().hashCode();
      case TIMESTAMP:
        return getTimestamp().hashCode();
      case TIMESTAMP_NTZ:
        return getTimestampNtz().hashCode();
      case TIME:
        return getTime().hashCode();
      case UUID:
        return getUuid().hashCode();
      case OBJECT:
        {
          // Order independent.
          ContainerLayout layout = objectLayout();
          int h = 17;
          for (int i = 0; i < layout.numElements; i++) {
            h += metadataKey(layout.fieldId(i)).hashCode() ^ layout.child(i).hashCode();
          }
          return h;
        }
      case ARRAY:
        {
          int h = 19;
          int n = arraySize();
          for (int i = 0; i < n; i++) {
            h = 31 * h + getElement(i).hashCode();
          }
          return h;
        }
      default:
        throw new IllegalStateException("Unhandled family " + family);
    }
  }

  @Override
  public String toString() {
    return "Variant{type=" + getType() + ", valueSize=" + valueSize() + "}";
  }
}
