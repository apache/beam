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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.SchemaTranslation;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.joda.time.base.AbstractInstant;

/**
 * A logical type representing a union of fields. This logical type is initialized with a set of
 * field and represents a union of those fields. This logical type is backed by a Row object
 * containing one nullable field matching each input field, and one additional {@link
 * EnumerationType} logical type field that indicates which field is set.
 */
public class OneOfType implements LogicalType<OneOfType.Value, Row> {
  // Preserves Java serialization compatibility across compilers and future edits (OneOfType is
  // Java-serialized into SchemaApi.LogicalType.payload).
  private static final long serialVersionUID = 1082865313802084943L;

  public static final String IDENTIFIER = "OneOf";

  private static final int MAX_DENSE_CASE_VALUE = 256;

  private final Schema oneOfSchema;
  private final EnumerationType enumerationType;
  private final byte[] schemaProtoRepresentation;

  @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
  private transient volatile @Nullable LookupCache lookupCache;

  private static final class LookupCache {
    static final byte KIND_DIRECT = 0;
    static final byte KIND_BYTES = 1;
    static final byte KIND_DATETIME = 2;
    static final byte KIND_LOGICAL = 3;
    static final byte KIND_FALLBACK = 4;

    final FieldType baseType;
    final EnumerationType.Value[] fieldIndexToCase;
    final FieldType[] fieldIndexToType;
    final byte[] fieldIndexKind;
    final Class<?>[] fieldIndexToExpectedClass;
    final int @Nullable [] denseCaseToFieldIndex;
    final int @Nullable [] sparseCaseIds;
    final int @Nullable [] sparseFieldIndices;

    LookupCache(Schema oneOfSchema, EnumerationType enumerationType) {
      int fieldCount = oneOfSchema.getFieldCount();
      this.baseType = FieldType.row(oneOfSchema);
      this.fieldIndexToCase = new EnumerationType.Value[fieldCount];
      this.fieldIndexToType = new FieldType[fieldCount];
      this.fieldIndexKind = new byte[fieldCount];
      this.fieldIndexToExpectedClass = new Class<?>[fieldCount];
      int min = Integer.MAX_VALUE;
      int max = Integer.MIN_VALUE;
      for (int i = 0; i < fieldCount; i++) {
        Field field = oneOfSchema.getField(i);
        int iv = checkStateNotNull(enumerationType.getEnumValue(field.getName()));
        fieldIndexToCase[i] = new EnumerationType.Value(iv);
        FieldType type = field.getType();
        fieldIndexToType[i] = type;
        initFieldCoercion(i, type);
        if (iv < min) {
          min = iv;
        }
        if (iv > max) {
          max = iv;
        }
      }
      boolean useDense =
          fieldCount > 0
              && min >= 0
              && max <= MAX_DENSE_CASE_VALUE
              && max <= Math.max(fieldCount * 2, 64);
      if (useDense) {
        int[] dense = new int[max + 1];
        Arrays.fill(dense, -1);
        for (int i = 0; i < fieldCount; i++) {
          dense[fieldIndexToCase[i].getValue()] = i;
        }
        this.denseCaseToFieldIndex = dense;
        this.sparseCaseIds = null;
        this.sparseFieldIndices = null;
      } else {
        long[] packed = new long[fieldCount];
        for (int i = 0; i < fieldCount; i++) {
          packed[i] = (((long) fieldIndexToCase[i].getValue()) << 32) | (i & 0xFFFFFFFFL);
        }
        Arrays.sort(packed);
        int[] sIds = new int[fieldCount];
        int[] sIndices = new int[fieldCount];
        for (int i = 0; i < fieldCount; i++) {
          sIds[i] = (int) (packed[i] >> 32);
          sIndices[i] = (int) packed[i];
        }
        this.denseCaseToFieldIndex = null;
        this.sparseCaseIds = sIds;
        this.sparseFieldIndices = sIndices;
      }
    }

    private void initFieldCoercion(int index, FieldType type) {
      switch (type.getTypeName()) {
        case STRING:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = String.class;
          break;
        case INT64:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Long.class;
          break;
        case INT32:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Integer.class;
          break;
        case DOUBLE:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Double.class;
          break;
        case FLOAT:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Float.class;
          break;
        case BOOLEAN:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Boolean.class;
          break;
        case BYTE:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Byte.class;
          break;
        case INT16:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Short.class;
          break;
        case DECIMAL:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = BigDecimal.class;
          break;
        case ROW:
          fieldIndexKind[index] = KIND_DIRECT;
          fieldIndexToExpectedClass[index] = Row.class;
          break;
        case BYTES:
          fieldIndexKind[index] = KIND_BYTES;
          fieldIndexToExpectedClass[index] = byte[].class;
          break;
        case DATETIME:
          fieldIndexKind[index] = KIND_DATETIME;
          fieldIndexToExpectedClass[index] = Instant.class;
          break;
        case LOGICAL_TYPE:
          fieldIndexKind[index] = KIND_LOGICAL;
          fieldIndexToExpectedClass[index] = Void.class;
          break;
        default:
          fieldIndexKind[index] = KIND_FALLBACK;
          fieldIndexToExpectedClass[index] = Void.class;
          break;
      }
    }

    int getFieldIndex(int caseValue) {
      if (denseCaseToFieldIndex != null) {
        if (caseValue >= 0 && caseValue < denseCaseToFieldIndex.length) {
          int idx = denseCaseToFieldIndex[caseValue];
          if (idx >= 0) {
            return idx;
          }
        }
      } else {
        int pos = Arrays.binarySearch(checkStateNotNull(sparseCaseIds), caseValue);
        if (pos >= 0) {
          return checkStateNotNull(sparseFieldIndices)[pos];
        }
      }
      throw unknownCaseValue(caseValue);
    }

    private static IllegalArgumentException unknownCaseValue(int caseValue) {
      return new IllegalArgumentException(String.format("Unknown enumeration value %s", caseValue));
    }
  }

  private LookupCache getLookupCache() {
    LookupCache cache = lookupCache;
    if (cache == null) {
      cache = new LookupCache(oneOfSchema, enumerationType);
      lookupCache = cache;
    }
    return cache;
  }

  private OneOfType(List<Field> fields) {
    this(fields, null);
  }

  private OneOfType(List<Field> fields, @Nullable Map<String, Integer> enumMap) {
    List<Field> nullableFields =
        fields.stream().map(f -> f.withNullable(true)).collect(Collectors.toList());
    if (enumMap != null) {
      nullableFields.stream().forEach(f -> checkArgument(enumMap.containsKey(f.getName())));
      enumerationType = EnumerationType.create(enumMap);
    } else {
      List<String> enumValues =
          nullableFields.stream().map(Field::getName).collect(Collectors.toList());
      enumerationType = EnumerationType.create(enumValues);
    }
    oneOfSchema = Schema.builder().addFields(nullableFields).build();
    schemaProtoRepresentation =
        SchemaTranslation.schemaToProto(oneOfSchema, false, false).toByteArray();
  }

  /** Create an {@link OneOfType} logical type. */
  public static OneOfType create(Field... fields) {
    return create(Arrays.asList(fields));
  }

  /** Create an {@link OneOfType} logical type. */
  public static OneOfType create(List<Field> fields) {
    return new OneOfType(fields);
  }

  /**
   * Create an {@link OneOfType} logical type. This method allows control over the integer values in
   * the generated enum.
   */
  public static OneOfType create(List<Field> fields, Map<String, Integer> enumValues) {
    return new OneOfType(fields, enumValues);
  }

  /** Returns the schema of the underlying {@link Row} that is used to represent the union. */
  public Schema getOneOfSchema() {
    return oneOfSchema;
  }

  /** Returns the {@link EnumerationType} that is used to represent the case type. */
  public EnumerationType getCaseEnumType() {
    return enumerationType;
  }

  @Override
  public String getIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public FieldType getArgumentType() {
    return FieldType.BYTES;
  }

  @Override
  public byte[] getArgument() {
    return schemaProtoRepresentation;
  }

  @Override
  public FieldType getBaseType() {
    return getLookupCache().baseType;
  }

  /** Create a {@link Value} specifying which field to set and the value to set. */
  public <T extends @NonNull Object> Value createValue(String caseValue, T value) {
    return createValue(getCaseEnumType().valueOf(caseValue), value);
  }

  /** Create a {@link Value} specifying which field to set and the value to set. */
  public <T extends @NonNull Object> Value createValue(int caseValue, T value) {
    return createValue(getCaseEnumType().valueOf(caseValue), value);
  }

  /** Create a {@link Value} specifying which field to set and the value to set. */
  public <T extends @NonNull Object> Value createValue(EnumerationType.Value caseType, T value) {
    return new Value(caseType, value);
  }

  public FieldType getFieldType(OneOfType.Value oneOneValue) {
    LookupCache cache = getLookupCache();
    return cache.fieldIndexToType[cache.getFieldIndex(oneOneValue.getCaseType().getValue())];
  }

  @Override
  public Row toBaseType(Value input) {
    LookupCache cache = getLookupCache();
    int setFieldIndex = cache.getFieldIndex(input.getCaseType().getValue());
    Object val = input.getValue();
    int fieldCount = cache.fieldIndexToType.length;
    if (val == null) {
      return Row.attachValues(oneOfSchema, new @Nullable Object[fieldCount]);
    }
    if (cache.fieldIndexToExpectedClass[setFieldIndex].isInstance(val)) {
      return attachSingleValue(fieldCount, setFieldIndex, val);
    }
    byte kind = cache.fieldIndexKind[setFieldIndex];
    if (kind == LookupCache.KIND_LOGICAL) {
      @SuppressWarnings("unchecked")
      LogicalType<Object, Object> logicalType =
          (LogicalType<Object, Object>)
              checkStateNotNull(cache.fieldIndexToType[setFieldIndex].getLogicalType());
      return attachSingleValue(
          fieldCount, setFieldIndex, logicalType.toInputType(logicalType.toBaseType(val)));
    } else if (kind == LookupCache.KIND_BYTES) {
      if (val instanceof ByteBuffer) {
        return attachSingleValue(fieldCount, setFieldIndex, ((ByteBuffer) val).array());
      }
    } else if (kind == LookupCache.KIND_DATETIME) {
      if (val instanceof AbstractInstant) {
        return attachSingleValue(fieldCount, setFieldIndex, ((AbstractInstant) val).toInstant());
      }
    }
    return buildViaBuilder(fieldCount, setFieldIndex, val);
  }

  private Row attachSingleValue(int fieldCount, int setFieldIndex, @Nullable Object value) {
    @Nullable Object[] values = new @Nullable Object[fieldCount];
    values[setFieldIndex] = value;
    return Row.attachValues(oneOfSchema, values);
  }

  private Row buildViaBuilder(int fieldCount, int setFieldIndex, Object val) {
    Row.Builder builder = Row.withSchema(oneOfSchema);
    for (int i = 0; i < fieldCount; ++i) {
      builder.addValue(i == setFieldIndex ? val : null);
    }
    return builder.build();
  }

  @Override
  public Value toInputType(Row base) {
    LookupCache cache = getLookupCache();
    int foundIdx = -1;
    Object oneOfValue = null;
    if (base instanceof RowWithStorage) {
      @Nullable Object[] rawValues = ((RowWithStorage) base).getRawArray();
      for (int i = 0, fieldCount = rawValues.length; i < fieldCount; ++i) {
        Object value = rawValues[i];
        if (value != null) {
          if (foundIdx >= 0) {
            throw multipleFieldsSet();
          }
          foundIdx = i;
          oneOfValue = value;
        }
      }
    } else {
      for (int i = 0, fieldCount = base.getFieldCount(); i < fieldCount; ++i) {
        Object value = base.getValue(i);
        if (value != null) {
          if (foundIdx >= 0) {
            throw multipleFieldsSet();
          }
          foundIdx = i;
          oneOfValue = value;
        }
      }
    }
    if (foundIdx < 0) {
      throw noValueSet();
    }
    return createValue(cache.fieldIndexToCase[foundIdx], checkStateNotNull(oneOfValue));
  }

  private IllegalArgumentException multipleFieldsSet() {
    return new IllegalArgumentException(String.format("More than one field set in union %s", this));
  }

  private IllegalArgumentException noValueSet() {
    return new IllegalArgumentException(String.format("No value set in union %s", this));
  }

  @Override
  public String toString() {
    return "OneOf: " + oneOfSchema;
  }

  /**
   * Represents a single OneOf value. Each object contains an {@link EnumerationType.Value}
   * specifying which field is set along with the value of that field.
   */
  public static class Value {
    private final EnumerationType.Value caseType;
    private final Object value;

    public Value(EnumerationType.Value caseType, Object value) {
      this.caseType = caseType;
      this.value = value;
    }

    /** Returns the enumeration that specified which OneOf field is set. */
    public EnumerationType.Value getCaseType() {
      return caseType;
    }

    /** Returns the current value of the OneOf as the destination type. */
    public <T> T getValue(Class<T> clazz) {
      return (T) value;
    }

    /** Returns the current value of the OneOf. */
    public Object getValue() {
      return value;
    }

    @Override
    public String toString() {
      return "caseType: " + caseType + " Value: " + value;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Value)) {
        return false;
      }
      Value value1 = (Value) o;
      return Objects.equals(caseType, value1.caseType) && Objects.equals(value, value1.value);
    }

    @Override
    public int hashCode() {
      return 31 * (31 + Objects.hashCode(caseType)) + Objects.hashCode(value);
    }
  }
}
