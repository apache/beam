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
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.RandomAccess;
import java.util.stream.Collectors;
import org.apache.beam.sdk.coders.CannotProvideCoderException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.FieldTypeDescriptors;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.utils.RowSelector;
import org.apache.beam.sdk.schemas.utils.SelectHelpers;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.CombineFns;
import org.apache.beam.sdk.transforms.CombineFns.ComposedCombineFn;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.apache.beam.sdk.values.TupleTag;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.joda.time.base.AbstractInstant;

/** This is the builder used by {@link Group} to build up a composed {@link CombineFn}. */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes"
})
class SchemaAggregateFn {
  static Inner create() {
    return new AutoValue_SchemaAggregateFn_Inner.Builder()
        .setFieldAggregations(Lists.newArrayList())
        .build();
  }

  @SuppressWarnings("unchecked")
  private static LogicalType<Object, Object> @Nullable [] buildLogicalUnwrapChain(
      FieldType fieldType) {
    if (!fieldType.getTypeName().isLogicalType()) {
      return null;
    }
    List<LogicalType<Object, Object>> chain = new ArrayList<>(2);
    FieldType cur = fieldType;
    while (cur.getTypeName().isLogicalType()) {
      LogicalType<Object, Object> lt = (LogicalType<Object, Object>) cur.getLogicalType();
      chain.add(lt);
      cur = lt.getBaseType();
    }
    return chain.toArray(new LogicalType[0]);
  }

  private static @Nullable Object applyUnwrapChain(
      @Nullable Object value, LogicalType<Object, Object> @Nullable [] chain) {
    if (value == null || chain == null) {
      return value;
    }
    Object cur = value;
    for (int i = 0; i < chain.length; i++) {
      cur = chain[i].toBaseType(cur);
      if (cur == null) {
        return null;
      }
    }
    return cur;
  }

  /** Implementation of {@link #create}. */
  @AutoValue
  @AutoValue.CopyAnnotations
  @SuppressWarnings("rawtypes")
  abstract static class Inner extends CombineFn<Row, Object[], Row> {
    private static final int NO_CACHE_SLOT = -1;
    private static final int MERGE_CHUNK_SIZE = 64;

    private enum OutputCoercion {
      DIRECT,
      ARRAY,
      DATETIME,
      BYTES,
      LOGICAL_TYPE
    }

    // Transient execution plan lazily derived from fieldAggregations/inputSchema/outputSchema.
    // Bypasses per-row ByteBuddy RowSelector / ComposedCombineFn dispatch and per-key Row.Builder /
    // CoCombineResult allocation. Published via volatile so concurrent lazy initialization has no
    // data races (JLS §17.4.5); every field on ExecutionPlan and its FieldExtractors is final and
    // arrays are fully populated before constructor exit.
    @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
    private transient volatile @Nullable ExecutionPlan plan;

    /**
     * Deduplication key for sharing non-trivial extracted values across multiple aggregations on
     * the same input row. Includes {@code inputSubSchema} because {@link FieldAccessDescriptor}'s
     * {@code nestedFieldsAccessed} map uses order-insensitive {@code Map.equals}, whereas extracted
     * multi-field {@link Row}s depend on schema field order. Sharing references across combiners is
     * safe because Beam {@link CombineFn#addInput} must not mutate inputs.
     */
    static final class ExtractionKey {
      final FieldAccessDescriptor fieldsToAggregate;
      final boolean aggregateBaseValues;
      final @Nullable Schema inputSubSchema;

      ExtractionKey(
          FieldAccessDescriptor fieldsToAggregate,
          boolean aggregateBaseValues,
          @Nullable Schema inputSubSchema) {
        this.fieldsToAggregate = fieldsToAggregate;
        this.aggregateBaseValues = aggregateBaseValues;
        this.inputSubSchema = inputSubSchema;
      }

      @Override
      public boolean equals(@Nullable Object o) {
        if (this == o) {
          return true;
        }
        if (!(o instanceof ExtractionKey)) {
          return false;
        }
        ExtractionKey other = (ExtractionKey) o;
        return aggregateBaseValues == other.aggregateBaseValues
            && Objects.equals(fieldsToAggregate, other.fieldsToAggregate)
            && Objects.equals(inputSubSchema, other.inputSubSchema);
      }

      @Override
      public int hashCode() {
        return Objects.hash(fieldsToAggregate, aggregateBaseValues, inputSubSchema);
      }
    }

    private static final class ExecutionPlan {
      final CombineFn<Object, Object, Object>[] combineFns;
      // Non-null when every aggregation directly reads a single top-level field (no flattening or
      // logical unwrapping). Enables zero-allocation, zero-dispatch extraction from RowWithStorage.
      final int @Nullable [] directFieldIndices;
      final int maxDirectFieldIndex;
      // Used when directFieldIndices == null; null entries indicate slots served from
      // readCacheSlot.
      final @Nullable FieldExtractor @Nullable [] extractors;
      // For non-trivial extractors shared by multiple aggregations: writeCacheSlot[i] >= 0 writes
      // the extracted value into cache[slot]; readCacheSlot[i] >= 0 reuses cache[slot] without
      // re-extracting. Both are NO_CACHE_SLOT (-1) when uncached.
      final int @Nullable [] writeCacheSlot;
      final int @Nullable [] readCacheSlot;
      final int reuseCacheCount;

      // Fast-path output coercion metadata. Fast path handles top-level scalars, ROW, DATETIME,
      // BYTES, LOGICAL_TYPE, and ARRAY of simple scalars (validating runtime types & nullability
      // and defensively copying arrays). ITERABLE, MAP, and ARRAY of complex elements fall back to
      // Row.Builder (useFullRowBuilder == true) so recursive validation/coercion remains in
      // RowUtils.CapturingRowCases.
      final OutputCoercion[] outputCoercions;
      final Class<?>[] expectedOutputClass;
      final LogicalType<Object, Object>[] outputLogicalTypes;
      final boolean useFullRowBuilder;
      final boolean[] outputNullable;
      final boolean[] outputArrayElemNullable;
      final Schema outputSchema;

      @SuppressWarnings("unchecked")
      ExecutionPlan(Schema inputSchema, Schema outputSchema, List<FieldAggregation> aggregations) {
        int n = aggregations.size();
        this.combineFns = new CombineFn[n];
        this.outputCoercions = new OutputCoercion[n];
        this.expectedOutputClass = new Class<?>[n];
        this.outputLogicalTypes = new LogicalType[n];
        this.outputNullable = new boolean[n];
        this.outputArrayElemNullable = new boolean[n];
        this.outputSchema = outputSchema;

        int[] topLevelIndices = new int[n];
        int maxTopIdx = -1;
        boolean allDirectTopLevel = true;
        int[][] resolvedPaths = new int[n][];
        LogicalType<Object, Object>[][] unwrapChains = new LogicalType[n][];

        boolean fullBuilder = false;
        for (int i = 0; i < n; i++) {
          FieldAggregation agg = aggregations.get(i);
          combineFns[i] = agg.fn;

          if (agg.fieldsToAggregate.referencesSingleField()) {
            LogicalType<Object, Object> @Nullable [] unwrapChain =
                agg.aggregateBaseValues
                    ? buildLogicalUnwrapChain(agg.flattenedInputSubSchema.getField(0).getType())
                    : null;
            unwrapChains[i] = unwrapChain;
            if (!agg.needsFlattening
                && agg.flattenedInputSubSchema.getField(0).getType().getTypeName()
                    != TypeName.ROW) {
              resolvedPaths[i] =
                  SchemaUtils.tryResolveSingleFieldPath(inputSchema, agg.fieldsToAggregate);
            }
            if (resolvedPaths[i] != null && resolvedPaths[i].length == 1 && unwrapChain == null) {
              int idx = resolvedPaths[i][0];
              topLevelIndices[i] = idx;
              if (idx > maxTopIdx) {
                maxTopIdx = idx;
              }
            } else {
              topLevelIndices[i] = -1;
              allDirectTopLevel = false;
            }
          } else {
            topLevelIndices[i] = -1;
            allDirectTopLevel = false;
          }

          FieldType outType = outputSchema.getField(i).getType();
          if (classifyOutputField(i, outType)) {
            fullBuilder = true;
          }
        }
        this.useFullRowBuilder = fullBuilder;

        if (allDirectTopLevel) {
          this.directFieldIndices = topLevelIndices;
          this.maxDirectFieldIndex = maxTopIdx;
          this.extractors = null;
          this.writeCacheSlot = null;
          this.readCacheSlot = null;
          this.reuseCacheCount = 0;
        } else {
          this.directFieldIndices = null;
          this.maxDirectFieldIndex = -1;
          FieldExtractor[] exts = new FieldExtractor[n];
          int[] writeSlots = new int[n];
          int[] readSlots = new int[n];
          Arrays.fill(writeSlots, NO_CACHE_SLOT);
          Arrays.fill(readSlots, NO_CACHE_SLOT);
          Map<ExtractionKey, Integer> seenExtractors = Maps.newHashMapWithExpectedSize(n);
          int nextCacheSlot = 0;

          for (int i = 0; i < n; i++) {
            if (topLevelIndices[i] >= 0) {
              // Top-level reads are cheaper than allocating a per-row cache array, so never cache.
              exts[i] = new DirectTopLevelExtractor(topLevelIndices[i]);
              continue;
            }
            FieldAggregation agg = aggregations.get(i);
            ExtractionKey extKey =
                new ExtractionKey(
                    agg.fieldsToAggregate, agg.aggregateBaseValues, agg.inputSubSchema);
            Integer prev = seenExtractors.get(extKey);
            if (prev != null) {
              int cacheSlot = writeSlots[prev];
              if (cacheSlot == NO_CACHE_SLOT) {
                cacheSlot = nextCacheSlot++;
                writeSlots[prev] = cacheSlot;
              }
              readSlots[i] = cacheSlot;
            } else {
              exts[i] =
                  buildNonTrivialExtractor(inputSchema, agg, resolvedPaths[i], unwrapChains[i]);
              seenExtractors.put(extKey, i);
            }
          }
          this.extractors = exts;
          this.writeCacheSlot = nextCacheSlot > 0 ? writeSlots : null;
          this.readCacheSlot = nextCacheSlot > 0 ? readSlots : null;
          this.reuseCacheCount = nextCacheSlot;
        }
      }

      /**
       * Populates coercion/validation metadata for output slot {@code i}. Returns {@code true} if
       * the field requires full {@link Row.Builder} validation/coercion.
       */
      @SuppressWarnings("unchecked")
      private boolean classifyOutputField(int i, FieldType outType) {
        outputNullable[i] = outType.getNullable();
        TypeName typeName = outType.getTypeName();
        Class<?> directClass = directClassForTypeName(typeName);
        if (directClass != null) {
          outputCoercions[i] = OutputCoercion.DIRECT;
          expectedOutputClass[i] = directClass;
          return false;
        }
        switch (typeName) {
          case DATETIME:
            outputCoercions[i] = OutputCoercion.DATETIME;
            expectedOutputClass[i] = Void.class;
            return false;
          case BYTES:
            outputCoercions[i] = OutputCoercion.BYTES;
            expectedOutputClass[i] = byte[].class;
            return false;
          case LOGICAL_TYPE:
            outputCoercions[i] = OutputCoercion.LOGICAL_TYPE;
            expectedOutputClass[i] = Void.class;
            outputLogicalTypes[i] = (LogicalType<Object, Object>) outType.getLogicalType();
            return false;
          case ARRAY:
            FieldType elemType = outType.getCollectionElementType();
            Class<?> elemClass = directArrayElementClass(elemType);
            if (elemClass == null) {
              outputCoercions[i] = OutputCoercion.ARRAY;
              expectedOutputClass[i] = Void.class;
              return true;
            }
            outputCoercions[i] = OutputCoercion.ARRAY;
            expectedOutputClass[i] = elemClass;
            outputArrayElemNullable[i] = elemType.getNullable();
            return false;
          case ITERABLE:
          case MAP:
          default:
            outputCoercions[i] = OutputCoercion.DIRECT;
            expectedOutputClass[i] = Void.class;
            return true;
        }
      }

      private static @Nullable Class<?> directClassForTypeName(TypeName typeName) {
        switch (typeName) {
          case BYTE:
            return Byte.class;
          case INT16:
            return Short.class;
          case INT32:
            return Integer.class;
          case INT64:
            return Long.class;
          case FLOAT:
            return Float.class;
          case DOUBLE:
            return Double.class;
          case BOOLEAN:
            return Boolean.class;
          case STRING:
            return String.class;
          case DECIMAL:
            return BigDecimal.class;
          case ROW:
            return Row.class;
          default:
            return null;
        }
      }

      /** Positive allowlist of simple scalar element types that need no recursive coercion. */
      private static @Nullable Class<?> directArrayElementClass(@Nullable FieldType elemType) {
        if (elemType == null || elemType.getTypeName() == TypeName.ROW) {
          return null;
        }
        return directClassForTypeName(elemType.getTypeName());
      }

      private static FieldExtractor buildNonTrivialExtractor(
          Schema inputSchema,
          FieldAggregation agg,
          int @Nullable [] directPath,
          LogicalType<Object, Object> @Nullable [] unwrapChain) {
        if (!agg.fieldsToAggregate.referencesSingleField()) {
          return new SelectorMultiExtractor(inputSchema, agg);
        }
        if (directPath != null) {
          return new DirectPathExtractor(directPath, unwrapChain);
        }
        return new SelectorSingleExtractor(inputSchema, agg, unwrapChain);
      }
    }

    private interface FieldExtractor {
      @Nullable Object extract(Row row);
    }

    private static final class DirectTopLevelExtractor implements FieldExtractor {
      private final int fieldIdx;

      DirectTopLevelExtractor(int fieldIdx) {
        this.fieldIdx = fieldIdx;
      }

      @Override
      public @Nullable Object extract(Row row) {
        return row == null ? null : row.getValue(fieldIdx);
      }
    }

    private static final class DirectPathExtractor implements FieldExtractor {
      private final int[] path;
      private final LogicalType<Object, Object> @Nullable [] unwrapChain;

      DirectPathExtractor(int[] path, LogicalType<Object, Object> @Nullable [] unwrapChain) {
        this.path = path;
        this.unwrapChain = unwrapChain;
      }

      @Override
      public @Nullable Object extract(Row row) {
        return applyUnwrapChain(SchemaUtils.readFieldPath(row, path), unwrapChain);
      }
    }

    private static final class SelectorSingleExtractor implements FieldExtractor {
      private final RowSelector rowSelector;
      private final @Nullable RowSelector flatteningSelector;
      private final LogicalType<Object, Object> @Nullable [] unwrapChain;

      SelectorSingleExtractor(
          Schema inputSchema,
          FieldAggregation agg,
          LogicalType<Object, Object> @Nullable [] unwrapChain) {
        this.rowSelector =
            SelectHelpers.getRowSelectorOptimized(inputSchema, agg.fieldsToAggregate);
        this.flatteningSelector =
            agg.needsFlattening
                ? SelectHelpers.getRowSelectorOptimized(
                    agg.inputSubSchema, agg.flattenedFieldAccessDescriptor)
                : null;
        this.unwrapChain = unwrapChain;
      }

      @Override
      public @Nullable Object extract(Row row) {
        Row selected = rowSelector.select(row);
        if (flatteningSelector != null) {
          selected = flatteningSelector.select(selected);
        }
        return applyUnwrapChain(selected.getValue(0), unwrapChain);
      }
    }

    private static final class SelectorMultiExtractor implements FieldExtractor {
      private final RowSelector rowSelector;

      SelectorMultiExtractor(Schema inputSchema, FieldAggregation agg) {
        this.rowSelector =
            SelectHelpers.getRowSelectorOptimized(inputSchema, agg.fieldsToAggregate);
      }

      @Override
      public Row extract(Row row) {
        return rowSelector.select(row);
      }
    }

    private ExecutionPlan getPlan() {
      ExecutionPlan p = this.plan;
      if (p == null) {
        p = new ExecutionPlan(getInputSchema(), getOutputSchema(), getFieldAggregations());
        this.plan = p;
      }
      return p;
    }

    // Represents an aggregation of one or more fields.
    static class FieldAggregation<FieldT, AccumT, OutputT> implements Serializable {
      FieldAccessDescriptor fieldsToAggregate;
      private final boolean aggregateBaseValues;
      // The specification of the output field.
      private final Field outputField;
      // The combine function.
      private final CombineFn<FieldT, AccumT, OutputT> fn;
      // The TupleTag identifying this aggregation element in the composed combine fn.
      private final TupleTag<Object> combineTag;
      // The schema corresponding to the subset of input fields being aggregated.
      private final @Nullable Schema inputSubSchema;
      private final @Nullable FieldAccessDescriptor flattenedFieldAccessDescriptor;
      // The flattened version of inputSubSchema.
      private final @Nullable Schema flattenedInputSubSchema;
      // The output schema resulting from the aggregation.
      private final Schema aggregationSchema;
      private final boolean needsFlattening;

      FieldAggregation(
          FieldAccessDescriptor fieldsToAggregate,
          boolean aggregateBaseValues,
          Field outputField,
          CombineFn<FieldT, AccumT, OutputT> fn,
          TupleTag<Object> combineTag) {
        this(
            fieldsToAggregate,
            aggregateBaseValues,
            outputField,
            fn,
            combineTag,
            Schema.builder().addField(outputField).build(),
            null);
      }

      FieldAggregation(
          FieldAccessDescriptor fieldsToAggregate,
          boolean aggregateBaseValues,
          Field outputField,
          CombineFn<FieldT, AccumT, OutputT> fn,
          TupleTag<Object> combineTag,
          Schema aggregationSchema,
          @Nullable Schema inputSchema) {
        this.aggregateBaseValues = aggregateBaseValues;
        if (inputSchema != null) {
          this.fieldsToAggregate = fieldsToAggregate.resolve(inputSchema);
          if (aggregateBaseValues) {
            Preconditions.checkArgument(fieldsToAggregate.referencesSingleField());
          }
          this.inputSubSchema = SelectHelpers.getOutputSchema(inputSchema, this.fieldsToAggregate);
          this.flattenedFieldAccessDescriptor =
              SelectHelpers.allLeavesDescriptor(inputSubSchema, SelectHelpers.CONCAT_FIELD_NAMES);
          this.flattenedInputSubSchema =
              SelectHelpers.getOutputSchema(inputSubSchema, flattenedFieldAccessDescriptor);
          this.needsFlattening = !this.inputSubSchema.equals(flattenedInputSubSchema);
        } else {
          this.fieldsToAggregate = fieldsToAggregate;
          this.inputSubSchema = null;
          this.flattenedFieldAccessDescriptor = null;
          this.flattenedInputSubSchema = null;
          this.needsFlattening = false;
        }
        this.outputField = outputField;
        this.fn = fn;
        this.combineTag = combineTag;
        this.aggregationSchema = aggregationSchema;
      }

      // The Schema is not necessarily known when the SchemaAggregateFn is created. Once the schema
      // is known, resolve will be called with the proper schema.
      FieldAggregation<FieldT, AccumT, OutputT> resolve(Schema schema) {
        return new FieldAggregation<>(
            fieldsToAggregate,
            aggregateBaseValues,
            outputField,
            fn,
            combineTag,
            aggregationSchema,
            schema);
      }
    }

    abstract Builder toBuilder();

    @AutoValue.Builder
    @AutoValue.CopyAnnotations
    @SuppressWarnings("rawtypes")
    abstract static class Builder {
      abstract Builder setInputSchema(@Nullable Schema inputSchema);

      abstract Builder setOutputSchema(@Nullable Schema outputSchema);

      abstract Builder setComposedCombineFn(@Nullable ComposedCombineFn composedCombineFn);

      abstract Builder setFieldAggregations(List<FieldAggregation> fieldAggregations);

      abstract Inner build();
    }

    abstract @Nullable Schema getInputSchema();

    abstract @Nullable Schema getOutputSchema();

    abstract @Nullable ComposedCombineFn getComposedCombineFn();

    abstract List<FieldAggregation> getFieldAggregations();

    /** Once the schema is known, this function is called by the {@link Group} transform. */
    @SuppressWarnings("unchecked")
    Inner withSchema(Schema inputSchema) {
      List<FieldAggregation> fieldAggregations =
          getFieldAggregations().stream()
              .map(f -> f.resolve(inputSchema))
              .collect(Collectors.toList());

      ComposedCombineFn composedCombineFn = null;
      // ComposedCombineFn is retained solely to provide wire-compatible
      // CombineFns.ComposedAccumulatorCoder (which is private to CombineFns); runtime extraction
      // executes through ExecutionPlan.
      SimpleFunction<Row, Object> coderPlaceholderFn = CoderPlaceholderExtractFn.INSTANCE;
      for (int i = 0; i < fieldAggregations.size(); ++i) {
        FieldAggregation fieldAggregation = fieldAggregations.get(i);
        Coder extractOutputCoder;
        if (fieldAggregation.fieldsToAggregate.referencesSingleField()) {
          FieldType fieldType = fieldAggregation.flattenedInputSubSchema.getField(0).getType();
          if (fieldAggregation.aggregateBaseValues) {
            while (fieldType.getTypeName().isLogicalType()) {
              fieldType = fieldType.getLogicalType().getBaseType();
            }
          }
          extractOutputCoder = SchemaCoder.coderForFieldType(fieldType);
        } else {
          extractOutputCoder = SchemaCoder.of(fieldAggregation.inputSubSchema);
        }
        if (i == 0) {
          composedCombineFn =
              CombineFns.compose()
                  .with(
                      coderPlaceholderFn,
                      extractOutputCoder,
                      fieldAggregation.fn,
                      fieldAggregation.combineTag);
        } else {
          composedCombineFn =
              composedCombineFn.with(
                  coderPlaceholderFn,
                  extractOutputCoder,
                  fieldAggregation.fn,
                  fieldAggregation.combineTag);
        }
      }

      return toBuilder()
          .setInputSchema(inputSchema)
          .setComposedCombineFn(composedCombineFn)
          .setFieldAggregations(fieldAggregations)
          .build();
    }

    /** Aggregate all values of a set of fields into an output field. */
    <CombineInputT, AccumT, CombineOutputT> Inner aggregateFields(
        FieldAccessDescriptor fieldsToAggregate,
        boolean aggregateBaseValues,
        CombineFn<CombineInputT, AccumT, CombineOutputT> fn,
        String outputFieldName) {
      return aggregateFields(
          fieldsToAggregate,
          aggregateBaseValues,
          fn,
          Field.of(outputFieldName, FieldTypeDescriptors.fieldTypeForJavaType(fn.getOutputType())));
    }

    /** Aggregate all values of a set of fields into an output field. */
    <CombineInputT, AccumT, CombineOutputT> Inner aggregateFields(
        FieldAccessDescriptor fieldsToAggregate,
        boolean aggregateBaseValues,
        CombineFn<CombineInputT, AccumT, CombineOutputT> fn,
        Field outputField) {
      // Copy before mutating to keep AutoValue instances immutable when reused by callers.
      List<FieldAggregation> fieldAggregations = new ArrayList<>(getFieldAggregations());
      TupleTag<Object> combineTag = new TupleTag<>(Integer.toString(fieldAggregations.size()));
      FieldAggregation fieldAggregation =
          new FieldAggregation<>(
              fieldsToAggregate, aggregateBaseValues, outputField, fn, combineTag);
      fieldAggregations.add(fieldAggregation);

      return toBuilder()
          .setOutputSchema(getOutputSchema(fieldAggregations))
          .setFieldAggregations(fieldAggregations)
          .build();
    }

    private Schema getOutputSchema(List<FieldAggregation> fieldAggregations) {
      Schema.Builder outputSchema = Schema.builder();
      for (FieldAggregation aggregation : fieldAggregations) {
        outputSchema.addField(aggregation.outputField);
      }
      return outputSchema.build();
    }

    /** Placeholder extract function used solely when constructing ComposedCombineFn's coder. */
    private static final class CoderPlaceholderExtractFn extends SimpleFunction<Row, Object> {
      static final CoderPlaceholderExtractFn INSTANCE = new CoderPlaceholderExtractFn();

      @Override
      public Object apply(Row input) {
        throw new UnsupportedOperationException("Executed via SchemaAggregateFn.ExecutionPlan");
      }
    }

    @Override
    public Object[] createAccumulator() {
      CombineFn<Object, Object, Object>[] fns = getPlan().combineFns;
      Object[] acc = new Object[fns.length];
      for (int i = 0; i < fns.length; i++) {
        acc[i] = fns[i].createAccumulator();
      }
      return acc;
    }

    @Override
    public Object[] addInput(Object[] accumulator, Row input) {
      ExecutionPlan p = getPlan();
      int[] directIndices = p.directFieldIndices;
      if (directIndices != null) {
        addInputDirect(accumulator, input, p.combineFns, directIndices, p.maxDirectFieldIndex);
      } else {
        addInputGeneral(accumulator, input, p);
      }
      return accumulator;
    }

    private static void addInputGeneral(Object[] accumulator, Row input, ExecutionPlan p) {
      CombineFn<Object, Object, Object>[] fns = p.combineFns;
      FieldExtractor[] exts = p.extractors;
      int n = fns.length;
      int cacheCount = p.reuseCacheCount;
      if (cacheCount == 0) {
        for (int i = 0; i < n; i++) {
          Object cur = accumulator[i];
          Object next = fns[i].addInput(cur, exts[i].extract(input));
          if (next != cur) {
            accumulator[i] = next;
          }
        }
      } else if (cacheCount == 1) {
        Object cachedVal = null;
        int[] writeSlots = p.writeCacheSlot;
        int[] readSlots = p.readCacheSlot;
        for (int i = 0; i < n; i++) {
          Object val;
          if (readSlots[i] != NO_CACHE_SLOT) {
            val = cachedVal;
          } else {
            val = exts[i].extract(input);
            if (writeSlots[i] != NO_CACHE_SLOT) {
              cachedVal = val;
            }
          }
          Object cur = accumulator[i];
          Object next = fns[i].addInput(cur, val);
          if (next != cur) {
            accumulator[i] = next;
          }
        }
      } else {
        Object[] cache = new Object[cacheCount];
        int[] writeSlots = p.writeCacheSlot;
        int[] readSlots = p.readCacheSlot;
        for (int i = 0; i < n; i++) {
          Object val;
          int readSlot = readSlots[i];
          if (readSlot != NO_CACHE_SLOT) {
            val = cache[readSlot];
          } else {
            val = exts[i].extract(input);
            int writeSlot = writeSlots[i];
            if (writeSlot != NO_CACHE_SLOT) {
              cache[writeSlot] = val;
            }
          }
          Object cur = accumulator[i];
          Object next = fns[i].addInput(cur, val);
          if (next != cur) {
            accumulator[i] = next;
          }
        }
      }
    }

    private static void addInputDirect(
        Object[] accumulator,
        Row input,
        CombineFn<Object, Object, Object>[] fns,
        int[] directIndices,
        int maxDirectFieldIndex) {
      int n = fns.length;
      if (input instanceof RowWithStorage) {
        @Nullable Object[] raw = ((RowWithStorage) input).getRawArray();
        if (raw.length > maxDirectFieldIndex) {
          for (int i = 0; i < n; i++) {
            Object cur = accumulator[i];
            Object next = fns[i].addInput(cur, raw[directIndices[i]]);
            if (next != cur) {
              accumulator[i] = next;
            }
          }
          return;
        }
      }
      if (input == null) {
        for (int i = 0; i < n; i++) {
          Object cur = accumulator[i];
          Object next = fns[i].addInput(cur, null);
          if (next != cur) {
            accumulator[i] = next;
          }
        }
        return;
      }
      for (int i = 0; i < n; i++) {
        Object cur = accumulator[i];
        Object next = fns[i].addInput(cur, input.getValue(directIndices[i]));
        if (next != cur) {
          accumulator[i] = next;
        }
      }
    }

    @Override
    public Object[] compact(Object[] accumulator) {
      CombineFn<Object, Object, Object>[] fns = getPlan().combineFns;
      for (int i = 0; i < fns.length; i++) {
        Object cur = accumulator[i];
        Object next = fns[i].compact(cur);
        if (next != cur) {
          accumulator[i] = next;
        }
      }
      return accumulator;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Object[] mergeAccumulators(Iterable<Object[]> accumulators) {
      CombineFn<Object, Object, Object>[] fns = getPlan().combineFns;
      if (accumulators instanceof List && accumulators instanceof RandomAccess) {
        List<Object[]> list = (List<Object[]>) accumulators;
        if (list.isEmpty()) {
          return createAccumulator();
        }
        // Reuses the first accumulator in place, matching CombineFns.ComposedCombineFn.
        Object[] merged = list.get(0);
        for (int i = 0; i < fns.length; i++) {
          merged[i] = fns[i].mergeAccumulators(new RandomAccessSlotIterable(list, i));
        }
        return merged;
      }

      Iterator<Object[]> iter = accumulators.iterator();
      if (!iter.hasNext()) {
        return createAccumulator();
      }
      // Single-pass bounded-chunk merge avoids re-iterating uncached state-backed iterables
      // (e.g. StateBackedIterable) once per aggregation slot while keeping memory O(1).
      // Fast-path 1- and 2-element iterables (common in streaming state compaction and lifted
      // combines) to avoid allocating a full MERGE_CHUNK_SIZE array per key.
      Object[] merged = iter.next();
      if (!iter.hasNext()) {
        for (int i = 0; i < fns.length; i++) {
          merged[i] = fns[i].mergeAccumulators(Collections.singletonList(merged[i]));
        }
        return merged;
      }
      Object[] second = iter.next();
      if (!iter.hasNext()) {
        Object[][] pair = new Object[][] {merged, second};
        mergeChunkInto(fns, pair, 2, merged);
        return merged;
      }
      Object[][] chunk = new Object[MERGE_CHUNK_SIZE][];
      chunk[0] = merged;
      chunk[1] = second;
      int count = 2;
      while (true) {
        while (count < MERGE_CHUNK_SIZE && iter.hasNext()) {
          chunk[count++] = iter.next();
        }
        mergeChunkInto(fns, chunk, count, merged);
        if (!iter.hasNext()) {
          return merged;
        }
        Arrays.fill(chunk, 1, count, null);
        chunk[0] = merged;
        count = 1;
      }
    }

    private static void mergeChunkInto(
        CombineFn<Object, Object, Object>[] fns, Object[][] chunk, int count, Object[] merged) {
      for (int i = 0; i < fns.length; i++) {
        merged[i] = fns[i].mergeAccumulators(new ArrayChunkSlotIterable(chunk, count, i));
      }
    }

    private static final class RandomAccessSlotIterable implements Iterable<Object> {
      private final List<Object[]> source;
      private final int slotIndex;

      RandomAccessSlotIterable(List<Object[]> source, int slotIndex) {
        this.source = source;
        this.slotIndex = slotIndex;
      }

      @Override
      public Iterator<Object> iterator() {
        return new RandomAccessSlotIterator(source, slotIndex);
      }

      private static final class RandomAccessSlotIterator implements Iterator<Object> {
        private final List<Object[]> source;
        private final int slotIndex;
        private final int size;
        private int cursor;

        RandomAccessSlotIterator(List<Object[]> source, int slotIndex) {
          this.source = source;
          this.slotIndex = slotIndex;
          this.size = source.size();
        }

        @Override
        public boolean hasNext() {
          return cursor < size;
        }

        @Override
        public Object next() {
          if (cursor >= size) {
            throw new NoSuchElementException();
          }
          return source.get(cursor++)[slotIndex];
        }
      }
    }

    private static final class ArrayChunkSlotIterable implements Iterable<Object> {
      private final Object[][] chunk;
      private final int count;
      private final int slotIndex;

      ArrayChunkSlotIterable(Object[][] chunk, int count, int slotIndex) {
        this.chunk = chunk;
        this.count = count;
        this.slotIndex = slotIndex;
      }

      @Override
      public Iterator<Object> iterator() {
        return new ArrayChunkSlotIterator(chunk, count, slotIndex);
      }

      private static final class ArrayChunkSlotIterator implements Iterator<Object> {
        private final Object[][] chunk;
        private final int count;
        private final int slotIndex;
        private int cursor;

        ArrayChunkSlotIterator(Object[][] chunk, int count, int slotIndex) {
          this.chunk = chunk;
          this.count = count;
          this.slotIndex = slotIndex;
        }

        @Override
        public boolean hasNext() {
          return cursor < count;
        }

        @Override
        public Object next() {
          if (cursor >= count) {
            throw new NoSuchElementException();
          }
          return chunk[cursor++][slotIndex];
        }
      }
    }

    @Override
    @SuppressWarnings("unchecked")
    public Coder<Object[]> getAccumulatorCoder(CoderRegistry registry, Coder<Row> inputCoder)
        throws CannotProvideCoderException {
      return getComposedCombineFn().getAccumulatorCoder(registry, inputCoder);
    }

    @Override
    public Coder<Row> getDefaultOutputCoder(CoderRegistry registry, Coder<Row> inputCoder) {
      return SchemaCoder.of(getOutputSchema());
    }

    @Override
    public Row extractOutput(Object[] accumulator) {
      ExecutionPlan p = getPlan();
      CombineFn<Object, Object, Object>[] fns = p.combineFns;
      int n = fns.length;
      if (p.useFullRowBuilder) {
        OutputCoercion[] coercions = p.outputCoercions;
        Row.Builder output = Row.withSchema(p.outputSchema);
        for (int i = 0; i < n; i++) {
          Object val = fns[i].extractOutput(accumulator[i]);
          if (coercions[i] == OutputCoercion.BYTES && val instanceof ByteBuffer) {
            val = coerceBytes(val);
          }
          output.addValue(val);
        }
        return output.build();
      }
      Object[] outValues = new Object[n];
      OutputCoercion[] coercions = p.outputCoercions;
      Class<?>[] expectedClasses = p.expectedOutputClass;
      boolean[] nullable = p.outputNullable;
      for (int i = 0; i < n; i++) {
        Object val = fns[i].extractOutput(accumulator[i]);
        if (val == null) {
          if (!nullable[i]) {
            throw nonNullableFieldError(p.outputSchema, i);
          }
          continue;
        }
        OutputCoercion mode = coercions[i];
        if (mode == OutputCoercion.DIRECT) {
          outValues[i] = expectedClasses[i].cast(val);
        } else {
          Object coerced = coerceOutputValue(p, i, mode, val);
          if (coerced == null && !nullable[i]) {
            throw nonNullableFieldError(p.outputSchema, i);
          }
          outValues[i] = coerced;
        }
      }
      return Row.attachValues(p.outputSchema, outValues);
    }

    private static @Nullable Object coerceOutputValue(
        ExecutionPlan p, int index, OutputCoercion mode, Object val) {
      switch (mode) {
        case ARRAY:
          return copyAndValidateArray(p, index, val);
        case DATETIME:
          return val instanceof Instant ? val : ((AbstractInstant) val).toInstant();
        case BYTES:
          return coerceBytes(val);
        case LOGICAL_TYPE:
          LogicalType<Object, Object> lt = p.outputLogicalTypes[index];
          return lt.toInputType(lt.toBaseType(val));
        default:
          throw new IllegalStateException("Unexpected OutputCoercion: " + mode);
      }
    }

    private static List<Object> copyAndValidateArray(ExecutionPlan p, int index, Object val) {
      boolean elemNullable = p.outputArrayElemNullable[index];
      Class<?> elemClass = p.expectedOutputClass[index];
      // Always defensively copy into a fresh ArrayList so combiners that return their mutable
      // accumulator list directly (e.g. Sample.anyCombineFn) cannot corrupt emitted Rows in
      // accumulating streaming modes.
      if (val instanceof List && val instanceof RandomAccess) {
        List<?> src = (List<?>) val;
        int m = src.size();
        List<Object> copy = new ArrayList<>(m);
        for (int j = 0; j < m; j++) {
          copy.add(
              validateArrayElement(src.get(j), elemNullable, elemClass, p.outputSchema, index));
        }
        return copy;
      }
      Collection<?> collection = (Collection<?>) val;
      List<Object> copy = new ArrayList<>(collection.size());
      for (Object elem : collection) {
        copy.add(validateArrayElement(elem, elemNullable, elemClass, p.outputSchema, index));
      }
      return copy;
    }

    private static @Nullable Object validateArrayElement(
        @Nullable Object elem,
        boolean elemNullable,
        Class<?> elemClass,
        Schema outputSchema,
        int index) {
      if (elem == null) {
        if (!elemNullable) {
          throw new IllegalArgumentException(
              String.format(
                  "Array field %s does not allow null elements",
                  outputSchema.getField(index).getName()));
        }
        return null;
      }
      return elemClass.cast(elem);
    }

    private static byte[] coerceBytes(Object val) {
      if (val instanceof byte[]) {
        return (byte[]) val;
      }
      if (val instanceof ByteBuffer) {
        ByteBuffer bb = (ByteBuffer) val;
        if (bb.hasArray()) {
          int offset = bb.arrayOffset();
          return Arrays.copyOfRange(bb.array(), offset + bb.position(), offset + bb.limit());
        }
        ByteBuffer slice = bb.slice();
        byte[] bytes = new byte[slice.remaining()];
        slice.get(bytes);
        return bytes;
      }
      return (byte[]) val;
    }

    private static IllegalArgumentException nonNullableFieldError(Schema outputSchema, int index) {
      return new IllegalArgumentException(
          String.format("Field %s is not nullable", outputSchema.getField(index).getName()));
    }
  }
}
