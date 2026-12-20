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
package org.apache.beam.sdk.schemas.transforms;

import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import java.io.Serializable;
import java.lang.ref.WeakReference;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.RandomAccess;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.utils.SchemaZipFold;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Set of utilities for casting rows between schemas. */
@AutoValue
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public abstract class Cast<T> extends PTransform<PCollection<T>, PCollection<Row>> {

  public abstract Schema outputSchema();

  public abstract Validator validator();

  public static <T> Cast<T> of(Schema outputSchema, Validator validator) {
    return new AutoValue_Cast<>(outputSchema, validator);
  }

  public static <T> Cast<T> widening(Schema outputSchema) {
    return new AutoValue_Cast<>(outputSchema, Widening.of());
  }

  public static <T> Cast<T> narrowing(Schema outputSchema) {
    return new AutoValue_Cast<>(outputSchema, Narrowing.of());
  }

  /** Describes compatibility errors during casting. */
  @AutoValue
  public abstract static class CompatibilityError implements Serializable {

    public abstract List<String> path();

    public abstract String message();

    public static CompatibilityError create(List<String> path, String message) {
      return new AutoValue_Cast_CompatibilityError(path, message);
    }
  }

  /** Interface for statically validating casts. */
  public interface Validator extends Serializable {
    List<CompatibilityError> apply(Schema input, Schema output);
  }

  /**
   * Widening changes to type that can represent any possible value of the original type.
   *
   * <p>Standard widening conversions:
   *
   * <ul>
   *   <li>BYTE to INT16, INT32, INT64, FLOAT, DOUBLE, DECIMAL
   *   <li>INT16 to INT32, INT64, FLOAT, DOUBLE, DECIMAL
   *   <li>INT32 to INT64, FLOAT, DOUBLE, DECIMAL
   *   <li>INT64 to FLOAT, DOUBLE, DECIMAL
   *   <li>FLOAT to DOUBLE, DECIMAL
   *   <li>DOUBLE to DECIMAL
   * </ul>
   *
   * <p>Row widening:
   *
   * <ul>
   *   <li>wider schema to schema with a subset of fields
   *   <li>non-nullable fields to nullable fields
   * </ul>
   *
   * <p>Widening doesn't lose information about the overall magnitude in following cases:
   *
   * <ul>
   *   <li>integral type to another integral type
   *   <li>BYTE or INT16 to FLOAT, DOUBLE or DECIMAL
   *   <li>INT32 to DOUBLE
   * </ul>
   *
   * <p>Other conversions to may cause loss of precision.
   */
  public static class Widening implements Validator {
    private final Widening.Fold fold = new Widening.Fold();

    public static Widening of() {
      return new Widening();
    }

    @Override
    public String toString() {
      return "Cast.Widening";
    }

    @Override
    public List<CompatibilityError> apply(final Schema input, final Schema output) {
      return fold.apply(input, output);
    }

    private static class Fold extends SchemaZipFold<List<CompatibilityError>> {

      @Override
      public List<CompatibilityError> accumulate(
          List<CompatibilityError> left, List<CompatibilityError> right) {
        return ImmutableList.<CompatibilityError>builder().addAll(left).addAll(right).build();
      }

      @Override
      public List<CompatibilityError> accept(
          Context context, Optional<Field> left, Optional<Field> right) {
        if (!left.isPresent() && !right.isPresent()) {
          return Collections.emptyList();
        } else if (left.isPresent() && !right.isPresent()) {
          return Collections.emptyList();
        } else if (!left.isPresent() && right.isPresent()) {
          return Collections.singletonList(
              CompatibilityError.create(context.path(), "Field is missing in output schema"));
        } else {
          if (left.get().getType().getNullable() && !right.get().getType().getNullable()) {
            return Collections.singletonList(
                CompatibilityError.create(
                    context.path(), "Can't cast nullable field to non-nullable field"));
          }
        }

        return Collections.emptyList();
      }

      @Override
      public List<CompatibilityError> accept(Context context, FieldType input, FieldType output) {
        TypeName inputType = input.getTypeName();
        TypeName outputType = output.getTypeName();

        boolean supertype = outputType.isSupertypeOf(inputType);

        if (isIntegral(inputType) && isDecimal(outputType)) {
          return Collections.emptyList();
        } else if (!supertype) {
          return Collections.singletonList(
              CompatibilityError.create(
                  context.path(), "Can't cast '" + inputType + "' to '" + outputType + "'"));
        }

        return Collections.emptyList();
      }
    }
  }

  /**
   * Narrowing changes type without guarantee to preserve data.
   *
   * <p>Standard narrowing conversions:
   *
   * <ul>
   *   <li>any conversions of {@link Widening}
   *   <li>conversions the opposite to {@link Widening}
   * </ul>
   *
   * <p>Row narrowing
   *
   * <ul>
   *   <li>wider schema to schema with a subset of fields
   *   <li>non-nullable fields to nullable fields
   *   <li>nullable fields to non-nullable fields
   * </ul>
   */
  public static class Narrowing implements Validator {
    private final Narrowing.Fold fold = new Narrowing.Fold();

    public static Narrowing of() {
      return new Narrowing();
    }

    @Override
    public String toString() {
      return "Cast.Narrowing";
    }

    @Override
    public List<CompatibilityError> apply(final Schema input, final Schema output) {
      return fold.apply(input, output);
    }

    private static class Fold extends SchemaZipFold<List<CompatibilityError>> {

      @Override
      public List<CompatibilityError> accumulate(
          List<CompatibilityError> left, List<CompatibilityError> right) {
        return ImmutableList.<CompatibilityError>builder().addAll(left).addAll(right).build();
      }

      @Override
      public List<CompatibilityError> accept(
          Context context, Optional<Field> left, Optional<Field> right) {

        if (!left.isPresent() && right.isPresent()) {
          return Collections.singletonList(
              CompatibilityError.create(context.path(), "Field is missing in output schema"));
        }

        return Collections.emptyList();
      }

      @Override
      public List<CompatibilityError> accept(Context context, FieldType input, FieldType output) {
        TypeName inputType = input.getTypeName();
        TypeName outputType = output.getTypeName();

        boolean supertype = outputType.isSupertypeOf(inputType);
        boolean subtype = outputType.isSubtypeOf(inputType);

        if (isDecimal(inputType) && isIntegral(outputType)) {
          return Collections.emptyList();
        } else if (!supertype && !subtype) {
          return Collections.singletonList(
              CompatibilityError.create(
                  context.path(), "Can't cast '" + inputType + "' to '" + outputType + "'"));
        }

        return Collections.emptyList();
      }
    }
  }

  /** Checks if type is integral. */
  public static boolean isIntegral(TypeName type) {
    return type == TypeName.BYTE
        || type == TypeName.INT16
        || type == TypeName.INT32
        || type == TypeName.INT64;
  }

  /** Checks if type is decimal. */
  public static boolean isDecimal(TypeName type) {
    return type == TypeName.FLOAT || type == TypeName.DOUBLE || type == TypeName.DECIMAL;
  }

  public void verifyCompatibility(Schema inputSchema) {
    List<CompatibilityError> errors = validator().apply(inputSchema, outputSchema());

    if (!errors.isEmpty()) {
      String reason =
          errors.stream()
              .map(x -> Joiner.on('.').join(x.path()) + ": " + x.message())
              .collect(Collectors.joining("\n\t"));

      throw new IllegalArgumentException(
          "Cast isn't compatible using " + validator() + ":\n\t" + reason);
    }
  }

  /**
   * Cache key for {@link #castPlanCache}. Stores UUIDs separately because {@link Schema#equals}
   * ignores UUID differences on structurally identical schemas, whereas a cast with an explicit
   * output UUID must preserve it.
   */
  private static final class SchemaPair {
    final Schema inputSchema;
    final Schema outputSchema;
    final @Nullable UUID inputUuid;
    final @Nullable UUID outputUuid;
    final int hash;

    SchemaPair(Schema inputSchema, Schema outputSchema) {
      this.inputSchema = inputSchema;
      this.outputSchema = outputSchema;
      this.inputUuid = inputSchema.getUUID();
      this.outputUuid = outputSchema.getUUID();
      int h = inputSchema.hashCode();
      h = 31 * h + outputSchema.hashCode();
      h = 31 * h + Objects.hashCode(inputUuid);
      h = 31 * h + Objects.hashCode(outputUuid);
      this.hash = h;
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    @SuppressWarnings("ReferenceEquality")
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SchemaPair)) {
        return false;
      }
      SchemaPair that = (SchemaPair) o;
      return Objects.equals(inputUuid, that.inputUuid)
          && Objects.equals(outputUuid, that.outputUuid)
          && (inputSchema == that.inputSchema || inputSchema.equals(that.inputSchema))
          && (outputSchema == that.outputSchema || outputSchema.equals(that.outputSchema));
    }
  }

  private static final class LastCastPlan {
    final Schema inputSchema;
    final Schema outputSchema;
    final @Nullable UUID inputUuid;
    final @Nullable UUID outputUuid;
    final RowCastPlan plan;

    LastCastPlan(Schema inputSchema, Schema outputSchema, RowCastPlan plan) {
      this.inputSchema = inputSchema;
      this.outputSchema = outputSchema;
      this.inputUuid = inputSchema.getUUID();
      this.outputUuid = outputSchema.getUUID();
      this.plan = plan;
    }

    @SuppressWarnings("ReferenceEquality")
    boolean matches(Schema in, Schema out) {
      return in == inputSchema
          && out == outputSchema
          && Objects.equals(inputUuid, in.getUUID())
          && Objects.equals(outputUuid, out.getUUID());
    }
  }

  private static final int MAX_CACHED_PLANS = 256;
  private static volatile ConcurrentHashMap<SchemaPair, LastCastPlan> castPlanCache =
      new ConcurrentHashMap<>();
  // Single-entry thread-local L1 cache for hot Cast.castRow loops; holds only a WeakReference so
  // worker threads cannot pin user Schema/LogicalType ClassLoaders once castPlanCache resets.
  private static final ThreadLocal<@Nullable WeakReference<LastCastPlan>> LAST_CAST_PLAN =
      new ThreadLocal<>();

  /** Converts a non-null field value according to a precompiled cast plan. */
  private interface ValueCaster {
    Object cast(Object nonNullValue);
  }

  private static final class RowFieldCaster implements ValueCaster {
    final RowCastPlan nestedPlan;

    RowFieldCaster(RowCastPlan nestedPlan) {
      this.nestedPlan = nestedPlan;
    }

    @Override
    public Object cast(Object nonNullValue) {
      return nestedPlan.cast((Row) nonNullValue);
    }
  }

  private static final class LogicalTypeCaster implements ValueCaster {
    final Schema.LogicalType<Object, Object> outputLogicalType;

    @SuppressWarnings("unchecked")
    LogicalTypeCaster(Schema.LogicalType<?, ?> outputLogicalType) {
      this.outputLogicalType = (Schema.LogicalType<Object, Object>) outputLogicalType;
    }

    @Override
    public Object cast(Object nonNullValue) {
      // Matches RowUtils.CapturingRowCases.processLogicalType normalization/validation semantics
      // (e.g., right-padding FixedString and rejecting incompatible logical-type InputT values).
      return outputLogicalType.toInputType(outputLogicalType.toBaseType(nonNullValue));
    }
  }

  private static final class CollectionCaster implements ValueCaster {
    final @Nullable ValueCaster elemCaster;
    final boolean checkElemNonNull;
    final boolean sameCollectionKind;

    CollectionCaster(
        @Nullable ValueCaster elemCaster, boolean checkElemNonNull, boolean sameCollectionKind) {
      this.elemCaster = elemCaster;
      this.checkElemNonNull = checkElemNonNull;
      this.sameCollectionKind = sameCollectionKind;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Object cast(Object nonNullValue) {
      Iterable<Object> inputValues = (Iterable<Object>) nonNullValue;
      if (inputValues instanceof Collection) {
        Collection<Object> col = (Collection<Object>) inputValues;
        int size = col.size();
        if (size == 0) {
          return Collections.emptyList();
        }
        // Zero-copy fast path for nullability-only narrowing on matching collection kinds.
        if (elemCaster == null && sameCollectionKind) {
          if (checkElemNonNull) {
            if (col instanceof List && col instanceof RandomAccess) {
              List<Object> list = (List<Object>) col;
              for (int i = 0; i < size; i++) {
                if (list.get(i) == null) {
                  throw new IllegalArgumentException(
                      "Cannot cast null element to non-nullable collection element.");
                }
              }
            } else {
              for (Object elem : col) {
                if (elem == null) {
                  throw new IllegalArgumentException(
                      "Cannot cast null element to non-nullable collection element.");
                }
              }
            }
          }
          return col;
        }
        List<Object> outputValues = new ArrayList<>(size);
        if (col instanceof List && col instanceof RandomAccess) {
          List<Object> list = (List<Object>) col;
          for (int i = 0; i < size; i++) {
            Object elem = list.get(i);
            outputValues.add(castElement(elem));
          }
        } else {
          for (Object elem : col) {
            outputValues.add(castElement(elem));
          }
        }
        return outputValues;
      }
      List<Object> outputValues = new ArrayList<>();
      for (Object elem : inputValues) {
        outputValues.add(castElement(elem));
      }
      return outputValues;
    }

    private @Nullable Object castElement(@Nullable Object elem) {
      if (elem == null) {
        if (checkElemNonNull) {
          throw new IllegalArgumentException(
              "Cannot cast null element to non-nullable collection element.");
        }
        return null;
      }
      return elemCaster != null ? elemCaster.cast(elem) : elem;
    }
  }

  private static final class MapCaster implements ValueCaster {
    final @Nullable ValueCaster keyCaster;
    final @Nullable ValueCaster valCaster;
    final boolean checkKeyNonNull;
    final boolean checkValNonNull;

    MapCaster(
        @Nullable ValueCaster keyCaster,
        @Nullable ValueCaster valCaster,
        boolean checkKeyNonNull,
        boolean checkValNonNull) {
      this.keyCaster = keyCaster;
      this.valCaster = valCaster;
      this.checkKeyNonNull = checkKeyNonNull;
      this.checkValNonNull = checkValNonNull;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Object cast(Object nonNullValue) {
      Map<Object, Object> inputMap = (Map<Object, Object>) nonNullValue;
      if (inputMap.isEmpty()) {
        return Collections.emptyMap();
      }
      // Zero-copy fast path for nullability-only narrowing: scan without rehashing/copying.
      if (keyCaster == null && valCaster == null) {
        if (checkKeyNonNull && checkValNonNull) {
          for (Map.Entry<Object, Object> entry : inputMap.entrySet()) {
            if (entry.getKey() == null) {
              throw new IllegalArgumentException(
                  "Cannot cast null map key to non-nullable key type.");
            }
            if (entry.getValue() == null) {
              throw new IllegalArgumentException(
                  "Cannot cast null map value to non-nullable value type.");
            }
          }
        } else if (checkKeyNonNull) {
          for (Object k : inputMap.keySet()) {
            if (k == null) {
              throw new IllegalArgumentException(
                  "Cannot cast null map key to non-nullable key type.");
            }
          }
        } else if (checkValNonNull) {
          for (Object v : inputMap.values()) {
            if (v == null) {
              throw new IllegalArgumentException(
                  "Cannot cast null map value to non-nullable value type.");
            }
          }
        }
        return inputMap;
      }
      Map<Object, Object> outputMap = Maps.newHashMapWithExpectedSize(inputMap.size());
      for (Map.Entry<Object, Object> entry : inputMap.entrySet()) {
        Object k = entry.getKey();
        Object v = entry.getValue();
        Object outK;
        if (k == null) {
          if (checkKeyNonNull) {
            throw new IllegalArgumentException(
                "Cannot cast null map key to non-nullable key type.");
          }
          outK = null;
        } else {
          outK = keyCaster == null ? k : keyCaster.cast(k);
        }
        Object outV;
        if (v == null) {
          if (checkValNonNull) {
            throw new IllegalArgumentException(
                "Cannot cast null map value to non-nullable value type.");
          }
          outV = null;
        } else {
          outV = valCaster == null ? v : valCaster.cast(v);
        }
        outputMap.put(outK, outV);
      }
      return outputMap;
    }
  }

  private static boolean isSameLogicalType(FieldType input, FieldType output) {
    Schema.LogicalType<?, ?> inLt = input.getLogicalType();
    Schema.LogicalType<?, ?> outLt = output.getLogicalType();
    if (inLt == null || outLt == null) {
      return false;
    }
    return inLt.getClass() == outLt.getClass()
        && Objects.equals(inLt.getIdentifier(), outLt.getIdentifier())
        && Objects.equals(inLt.getArgumentType(), outLt.getArgumentType())
        && Row.Equals.deepEquals(inLt.getArgument(), outLt.getArgument(), inLt.getArgumentType())
        && inLt.getBaseType().equals(outLt.getBaseType());
  }

  @VisibleForTesting
  static final class RowCastPlan {
    enum Mode {
      EXACT_IDENTITY,
      REWRAP_ONLY,
      PROJECT_ONLY,
      TRANSFORM
    }

    final Schema inputSchema;
    final Schema outputSchema;
    final Mode mode;
    final boolean preserveExactUuid;
    final int[] srcIndices;
    final int maxSrcIndex;
    final boolean isPrefixProjection;
    final @Nullable ValueCaster[] fieldCasters;
    final @Nullable String @Nullable [] nonNullFieldNames;

    RowCastPlan(
        Schema inputSchema,
        Schema outputSchema,
        Mode mode,
        boolean preserveExactUuid,
        int[] srcIndices,
        int maxSrcIndex,
        boolean isPrefixProjection,
        @Nullable ValueCaster[] fieldCasters,
        @Nullable String @Nullable [] nonNullFieldNames) {
      this.inputSchema = inputSchema;
      this.outputSchema = outputSchema;
      this.mode = mode;
      this.preserveExactUuid = preserveExactUuid;
      this.srcIndices = srcIndices;
      this.maxSrcIndex = maxSrcIndex;
      this.isPrefixProjection = isPrefixProjection;
      this.fieldCasters = fieldCasters;
      this.nonNullFieldNames = nonNullFieldNames;
    }

    @SuppressWarnings("ReferenceEquality")
    Row cast(Row input) {
      if (mode == Mode.EXACT_IDENTITY) {
        if (!preserveExactUuid || outputSchema.getUUID() == null) {
          return input;
        }
        Schema actualSchema = input.getSchema();
        if (actualSchema == outputSchema
            || actualSchema == inputSchema
            || outputSchema.getUUID().equals(actualSchema.getUUID())) {
          return input;
        }
      }
      int outCount = srcIndices.length;
      // Guard getRawArray() length so malformed/short backing arrays fall back to input.getValue(),
      // preserving RowWithStorage's IllegalArgumentException behavior.
      @Nullable Object[] raw =
          input instanceof RowWithStorage ? ((RowWithStorage) input).getRawArray() : null;
      if (mode == Mode.EXACT_IDENTITY || mode == Mode.REWRAP_ONLY) {
        if (raw != null && raw.length == outCount) {
          return Row.attachValues(outputSchema, raw);
        }
        @Nullable Object[] out = new Object[outCount];
        for (int i = 0; i < outCount; i++) {
          out[i] = input.getValue(i);
        }
        return Row.attachValues(outputSchema, out);
      }

      if (raw != null && raw.length <= maxSrcIndex) {
        raw = null;
      }
      @Nullable Object[] out = new Object[outCount];
      if (mode == Mode.PROJECT_ONLY) {
        if (raw != null) {
          if (isPrefixProjection) {
            System.arraycopy(raw, 0, out, 0, outCount);
          } else {
            for (int i = 0; i < outCount; i++) {
              out[i] = raw[srcIndices[i]];
            }
          }
        } else {
          for (int i = 0; i < outCount; i++) {
            out[i] = input.getValue(srcIndices[i]);
          }
        }
        return Row.attachValues(outputSchema, out);
      }

      @Nullable String @Nullable [] nonNullNames = this.nonNullFieldNames;
      for (int i = 0; i < outCount; i++) {
        Object v = raw != null ? raw[srcIndices[i]] : input.getValue(srcIndices[i]);
        if (v == null) {
          if (nonNullNames != null && nonNullNames[i] != null) {
            throw new IllegalArgumentException("Field " + nonNullNames[i] + " is not nullable.");
          }
          out[i] = null;
        } else {
          ValueCaster caster = fieldCasters[i];
          out[i] = caster != null ? caster.cast(v) : v;
        }
      }
      return Row.attachValues(outputSchema, out);
    }

    static RowCastPlan compile(Schema inputSchema, Schema outputSchema, boolean preserveExactUuid) {
      int outCount = outputSchema.getFieldCount();
      int[] srcIndices = new int[outCount];
      int maxSrcIndex = -1;
      @Nullable ValueCaster[] fieldCasters = new ValueCaster[outCount];
      @Nullable String @Nullable [] nonNullFieldNames = null;
      boolean isPrefixProjection = true;
      boolean anyCaster = false;

      for (int i = 0; i < outCount; i++) {
        Schema.Field outputField = outputSchema.getField(i);
        int fromIdx = inputSchema.indexOf(outputField.getName());
        srcIndices[i] = fromIdx;
        if (fromIdx > maxSrcIndex) {
          maxSrcIndex = fromIdx;
        }
        if (fromIdx != i) {
          isPrefixProjection = false;
        }
        Schema.Field inputField = inputSchema.getField(fromIdx);
        FieldType inType = inputField.getType();
        FieldType outType = outputField.getType();
        if (inType.getNullable() && !outType.getNullable()) {
          if (nonNullFieldNames == null) {
            nonNullFieldNames = new String[outCount];
          }
          nonNullFieldNames[i] = outputField.getName();
        }
        ValueCaster caster = compileValueCaster(inType, outType, preserveExactUuid);
        fieldCasters[i] = caster;
        if (caster != null) {
          anyCaster = true;
        }
      }

      boolean sameOrder = isPrefixProjection && inputSchema.getFieldCount() == outCount;
      Mode mode;
      if (!anyCaster && nonNullFieldNames == null) {
        if (sameOrder) {
          // In Cast.expand() (preserveExactUuid=false), the output PCollection gets
          // .setRowSchema(targetSchema), so distinct random Schema UUIDs need not force nested
          // array copies or map rehashing. In Cast.castRow() (preserveExactUuid=true), preserve
          // explicit non-null output UUIDs while allowing null output UUIDs to pass through.
          boolean outputUuidCompatible =
              !preserveExactUuid
                  || outputSchema.getUUID() == null
                  || outputSchema.getUUID().equals(inputSchema.getUUID());
          mode =
              (inputSchema.equals(outputSchema) && outputUuidCompatible)
                  ? Mode.EXACT_IDENTITY
                  : Mode.REWRAP_ONLY;
        } else {
          mode = Mode.PROJECT_ONLY;
        }
      } else {
        mode = Mode.TRANSFORM;
      }

      return new RowCastPlan(
          inputSchema,
          outputSchema,
          mode,
          preserveExactUuid,
          srcIndices,
          maxSrcIndex,
          isPrefixProjection,
          fieldCasters,
          nonNullFieldNames);
    }

    private static @Nullable ValueCaster compileValueCaster(
        FieldType input, FieldType output, boolean preserveExactUuid) {
      TypeName inputType = input.getTypeName();
      TypeName outputType = output.getTypeName();
      switch (inputType) {
        case ROW:
          if (outputType != TypeName.ROW) {
            throw new IllegalArgumentException("Cannot cast ROW to " + outputType);
          }
          RowCastPlan nestedPlan =
              compile(input.getRowSchema(), output.getRowSchema(), preserveExactUuid);
          if (nestedPlan.mode == Mode.EXACT_IDENTITY) {
            return null;
          }
          return new RowFieldCaster(nestedPlan);
        case ARRAY:
        case ITERABLE:
          {
            if (!outputType.isCollectionType()) {
              throw new IllegalArgumentException("Cannot cast " + inputType + " to " + outputType);
            }
            FieldType inElem = input.getCollectionElementType();
            FieldType outElem = output.getCollectionElementType();
            ValueCaster elemCaster = compileValueCaster(inElem, outElem, preserveExactUuid);
            boolean checkElemNonNull = inElem.getNullable() && !outElem.getNullable();
            boolean sameCollectionKind = inputType == outputType;
            if (elemCaster == null && !checkElemNonNull && sameCollectionKind) {
              return null;
            }
            return new CollectionCaster(elemCaster, checkElemNonNull, sameCollectionKind);
          }
        case MAP:
          {
            if (outputType != TypeName.MAP) {
              throw new IllegalArgumentException("Cannot cast MAP to " + outputType);
            }
            FieldType inKey = input.getMapKeyType();
            FieldType outKey = output.getMapKeyType();
            FieldType inVal = input.getMapValueType();
            FieldType outVal = output.getMapValueType();
            ValueCaster keyCaster = compileValueCaster(inKey, outKey, preserveExactUuid);
            ValueCaster valCaster = compileValueCaster(inVal, outVal, preserveExactUuid);
            boolean checkKeyNonNull = inKey.getNullable() && !outKey.getNullable();
            boolean checkValNonNull = inVal.getNullable() && !outVal.getNullable();
            if (keyCaster == null && valCaster == null && !checkKeyNonNull && !checkValNonNull) {
              return null;
            }
            return new MapCaster(keyCaster, valCaster, checkKeyNonNull, checkValNonNull);
          }
        case LOGICAL_TYPE:
          if (outputType != TypeName.LOGICAL_TYPE) {
            throw new IllegalArgumentException("Cannot cast LOGICAL_TYPE to " + outputType);
          }
          if (isSameLogicalType(input, output)) {
            return null;
          }
          return new LogicalTypeCaster(output.getLogicalType());
        default:
          if (inputType == outputType) {
            return null;
          }
          if (inputType.isNumericType() && outputType.isNumericType()) {
            return compileNumericCaster(inputType, outputType);
          }
          throw new IllegalArgumentException("Cannot cast " + inputType + " to " + outputType);
      }
    }

    private static ValueCaster compileNumericCaster(TypeName inputType, TypeName outputType) {
      if (inputType == outputType) {
        return v -> v;
      }
      switch (outputType) {
        case BYTE:
          return v -> ((Number) v).byteValue();
        case INT16:
          return v -> ((Number) v).shortValue();
        case INT32:
          return v -> ((Number) v).intValue();
        case INT64:
          return v -> ((Number) v).longValue();
        case FLOAT:
          return v -> ((Number) v).floatValue();
        case DOUBLE:
          return v -> ((Number) v).doubleValue();
        case DECIMAL:
          switch (inputType) {
            case BYTE:
            case INT16:
            case INT32:
              return v -> BigDecimal.valueOf(((Number) v).intValue());
            case INT64:
              return v -> BigDecimal.valueOf(((Number) v).longValue());
            case FLOAT:
            case DOUBLE:
              // Preserve exact binary IEEE-754 representation (matches BigDecimal(double)).
              return v -> new BigDecimal(((Number) v).doubleValue());
            default:
              throw new AssertionError("Unexpected numeric type: " + inputType);
          }
        default:
          throw new AssertionError("Unexpected numeric type: " + outputType);
      }
    }
  }

  private static RowCastPlan getCastPlan(Schema inputSchema, Schema outputSchema) {
    WeakReference<LastCastPlan> ref = LAST_CAST_PLAN.get();
    LastCastPlan last = ref != null ? ref.get() : null;
    if (last != null && last.matches(inputSchema, outputSchema)) {
      return last.plan;
    }
    SchemaPair key = new SchemaPair(inputSchema, outputSchema);
    ConcurrentHashMap<SchemaPair, LastCastPlan> cache = castPlanCache;
    if (cache.size() >= MAX_CACHED_PLANS && !cache.containsKey(key)) {
      cache = new ConcurrentHashMap<>();
      castPlanCache = cache;
    }
    LastCastPlan entry =
        cache.computeIfAbsent(
            key,
            k ->
                new LastCastPlan(
                    inputSchema,
                    outputSchema,
                    RowCastPlan.compile(inputSchema, outputSchema, /* preserveExactUuid= */ true)));
    LAST_CAST_PLAN.set(new WeakReference<>(entry));
    return entry.plan;
  }

  private static final class CastDoFn<T> extends DoFn<T, Row> {
    private final Schema inputSchema;
    private final Schema targetSchema;
    private final @Nullable SerializableFunction<T, Row> toRowFn;
    // RowCastPlan contains non-serializable ValueCaster lambdas; compile once per worker in @Setup.
    private transient @Nullable RowCastPlan plan;

    CastDoFn(
        Schema inputSchema, Schema targetSchema, @Nullable SerializableFunction<T, Row> toRowFn) {
      this.inputSchema = inputSchema;
      this.targetSchema = targetSchema;
      this.toRowFn = toRowFn;
    }

    private RowCastPlan getOrCreatePlan() {
      RowCastPlan localPlan = this.plan;
      if (localPlan == null) {
        localPlan = RowCastPlan.compile(inputSchema, targetSchema, /* preserveExactUuid= */ false);
        this.plan = localPlan;
      }
      return localPlan;
    }

    @Setup
    public void setup() {
      getOrCreatePlan();
    }

    @ProcessElement
    public void process(@Element T element, OutputReceiver<Row> r) {
      RowCastPlan localPlan = getOrCreatePlan();
      Row row = toRowFn != null ? toRowFn.apply(element) : (Row) element;
      r.output(row == null ? null : localPlan.cast(row));
    }
  }

  @Override
  public PCollection<Row> expand(PCollection<T> input) {
    Schema inputSchema = input.getSchema();
    Schema targetSchema = outputSchema();

    verifyCompatibility(inputSchema);

    @Nullable SerializableFunction<T, Row> toRowFn =
        SchemaUtils.isIdentityFunction(input.getToRowFunction()) ? null : input.getToRowFunction();

    return input
        .apply(ParDo.of(new CastDoFn<>(inputSchema, targetSchema, toRowFn)))
        .setRowSchema(targetSchema);
  }

  @SuppressWarnings("ReferenceEquality")
  public static Row castRow(Row input, Schema inputSchema, Schema outputSchema) {
    if (input == null) {
      return null;
    }
    if (inputSchema == outputSchema && input.getSchema() == outputSchema) {
      return input;
    }
    return getCastPlan(inputSchema, outputSchema).cast(input);
  }

  public static Number castNumber(Number value, TypeName input, TypeName output) {
    if (!input.isNumericType()) {
      throw new RuntimeException("Can't cast non-numeric types: " + input);
    }

    if (!output.isNumericType()) {
      throw new RuntimeException("Can't cast numbers to non-numeric type: " + output);
    }

    if (value == null) {
      return null;
    }

    if (input == output) {
      return value;
    }

    switch (output) {
      case BYTE:
        return value.byteValue();

      case INT16:
        return value.shortValue();

      case INT32:
        return value.intValue();

      case INT64:
        return value.longValue();

      case FLOAT:
        return value.floatValue();

      case DOUBLE:
        return value.doubleValue();

      case DECIMAL:
        switch (input) {
          case BYTE:
          case INT16:
          case INT32:
            return BigDecimal.valueOf(value.intValue());

          case INT64:
            return BigDecimal.valueOf(value.longValue());

          case FLOAT:
          case DOUBLE:
            return new BigDecimal(value.doubleValue());

          default:
            throw new AssertionError("Unexpected numeric type: " + input);
        }

      default:
        throw new AssertionError("Unexpected numeric type: " + output);
    }
  }

  @SuppressWarnings("unchecked")
  public static Object castValue(Object inputValue, FieldType input, FieldType output) {

    TypeName inputType = input.getTypeName();
    TypeName outputType = output.getTypeName();

    if (inputValue == null) {
      return null;
    }

    switch (inputType) {
      case ROW:
        if (outputType != TypeName.ROW) {
          throw new IllegalArgumentException("Cannot cast ROW to " + outputType);
        }
        return castRow((Row) inputValue, input.getRowSchema(), output.getRowSchema());

      case ARRAY:
      case ITERABLE:
        {
          if (!outputType.isCollectionType()) {
            throw new IllegalArgumentException("Cannot cast " + inputType + " to " + outputType);
          }
          FieldType inElem = input.getCollectionElementType();
          FieldType outElem = output.getCollectionElementType();
          boolean checkElemNonNull = inElem.getNullable() && !outElem.getNullable();
          Iterable<Object> inputValues = (Iterable<Object>) inputValue;
          List<Object> outputValues =
              inputValues instanceof Collection
                  ? new ArrayList<>(((Collection<?>) inputValues).size())
                  : new ArrayList<>();

          for (Object elem : inputValues) {
            if (elem == null && checkElemNonNull) {
              throw new IllegalArgumentException(
                  "Cannot cast null element to non-nullable collection element.");
            }
            outputValues.add(castValue(elem, inElem, outElem));
          }

          return outputValues;
        }

      case MAP:
        {
          if (outputType != TypeName.MAP) {
            throw new IllegalArgumentException("Cannot cast MAP to " + outputType);
          }
          FieldType inKey = input.getMapKeyType();
          FieldType outKey = output.getMapKeyType();
          FieldType inVal = input.getMapValueType();
          FieldType outVal = output.getMapValueType();
          boolean checkKeyNonNull = inKey.getNullable() && !outKey.getNullable();
          boolean checkValNonNull = inVal.getNullable() && !outVal.getNullable();
          Map<Object, Object> inputMap = (Map<Object, Object>) inputValue;
          Map<Object, Object> outputMap = Maps.newHashMapWithExpectedSize(inputMap.size());

          for (Map.Entry<Object, Object> entry : inputMap.entrySet()) {
            Object k = entry.getKey();
            Object v = entry.getValue();
            if (k == null && checkKeyNonNull) {
              throw new IllegalArgumentException(
                  "Cannot cast null map key to non-nullable key type.");
            }
            if (v == null && checkValNonNull) {
              throw new IllegalArgumentException(
                  "Cannot cast null map value to non-nullable value type.");
            }
            outputMap.put(castValue(k, inKey, outKey), castValue(v, inVal, outVal));
          }

          return outputMap;
        }

      case LOGICAL_TYPE:
        if (outputType != TypeName.LOGICAL_TYPE) {
          throw new IllegalArgumentException("Cannot cast LOGICAL_TYPE to " + outputType);
        }
        if (isSameLogicalType(input, output)) {
          return inputValue;
        }
        // Matches RowUtils.CapturingRowCases.processLogicalType normalization/validation semantics.
        Schema.LogicalType<Object, Object> outLt =
            (Schema.LogicalType<Object, Object>) output.getLogicalType();
        return outLt.toInputType(outLt.toBaseType(inputValue));

      default:
        if (inputType.equals(outputType)) {
          return inputValue;
        }

        if (inputType.isNumericType()) {
          return castNumber((Number) inputValue, inputType, outputType);
        } else {
          throw new IllegalArgumentException("input should be array, map, numeric or row");
        }
    }
  }
}
