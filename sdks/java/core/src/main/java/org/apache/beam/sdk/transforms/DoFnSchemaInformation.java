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
package org.apache.beam.sdk.transforms;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DefaultTypeConversionsFactory;
import org.apache.beam.sdk.schemas.utils.ConvertHelpers;
import org.apache.beam.sdk.schemas.utils.RowSelector;
import org.apache.beam.sdk.schemas.utils.SelectHelpers.RowSelectorContainer;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithGetters;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.dataflow.qual.Pure;

/** Represents information about how a DoFn extracts schemas. */
@AutoValue
@Internal
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes"
})
public abstract class DoFnSchemaInformation implements Serializable {
  /**
   * The schema of the @Element parameter. If the Java type does not match the input PCollection but
   * the schemas are compatible, Beam will automatically convert between the Java types.
   */
  @Pure
  public abstract List<SerializableFunction<?, ?>> getElementConverters();

  /** Effective FieldAccessDescriptor applied by DoFn. */
  @Pure
  public abstract FieldAccessDescriptor getFieldAccessDescriptor();

  /** Create an instance. */
  @Pure
  public static DoFnSchemaInformation create() {
    return new AutoValue_DoFnSchemaInformation.Builder()
        .setElementConverters(Collections.emptyList())
        .setFieldAccessDescriptor(FieldAccessDescriptor.create())
        .build();
  }

  /** The builder object. */
  @AutoValue.Builder
  public abstract static class Builder {
    abstract Builder setElementConverters(List<SerializableFunction<?, ?>> converters);

    abstract Builder setFieldAccessDescriptor(FieldAccessDescriptor descriptor);

    @Pure
    abstract DoFnSchemaInformation build();
  }

  @Pure
  public abstract Builder toBuilder();

  /**
   * Specified a parameter that is a selection from an input schema (specified using FieldAccess).
   * This method is called when the input parameter itself has a schema. The input parameter does
   * not need to be a Row. If it is a type with a compatible registered schema, then the conversion
   * will be done automatically.
   *
   * @param inputCoder The coder for the ParDo's input elements.
   * @param selectDescriptor The descriptor describing which field to select.
   * @param selectOutputSchema The schema of the selected parameter.
   * @param parameterCoder The coder for the input parameter to the method.
   * @param unbox If unbox is true, then the select result is a 1-field schema that needs to be
   *     unboxed.
   * @return
   */
  DoFnSchemaInformation withSelectFromSchemaParameter(
      SchemaCoder<?> inputCoder,
      FieldAccessDescriptor selectDescriptor,
      Schema selectOutputSchema,
      SchemaCoder<?> parameterCoder,
      boolean unbox) {
    List<SerializableFunction<?, ?>> converters =
        ImmutableList.<SerializableFunction<?, ?>>builder()
            .addAll(getElementConverters())
            .add(
                ConversionFunction.of(
                    inputCoder.getSchema(),
                    inputCoder.getToRowFunction(),
                    parameterCoder.getFromRowFunction(),
                    selectDescriptor,
                    unbox))
            .build();

    return toBuilder().setElementConverters(converters).build();
  }

  /**
   * Specified a parameter that is a selection from an input schema (specified using FieldAccess).
   * This method is called when the input parameter is a Java type that does not itself have a
   * schema, e.g. long, or String. In this case we expect the selection predicate to return a
   * single-field row with a field of the output type.
   *
   * @param inputCoder The coder for the ParDo's input elements.
   * @param selectDescriptor The descriptor describing which field to select.
   * @param selectOutputSchema The schema of the selected parameter.
   * @param elementT The type of the method's input parameter.
   * @return
   */
  DoFnSchemaInformation withUnboxPrimitiveParameter(
      SchemaCoder inputCoder,
      FieldAccessDescriptor selectDescriptor,
      Schema selectOutputSchema,
      TypeDescriptor<?> elementT) {
    if (selectOutputSchema.getFieldCount() != 1) {
      throw new RuntimeException("Parameter has no schema and the input is not a simple type.");
    }
    FieldType fieldType = selectOutputSchema.getField(0).getType();
    if (fieldType.getTypeName().isCompositeType()) {
      throw new RuntimeException("Parameter has no schema and the input is not a primitive type.");
    }

    List<SerializableFunction<?, ?>> converters =
        ImmutableList.<SerializableFunction<?, ?>>builder()
            .addAll(getElementConverters())
            .add(
                UnboxingConversionFunction.of(
                    inputCoder.getSchema(),
                    inputCoder.getToRowFunction(),
                    selectDescriptor,
                    selectOutputSchema,
                    elementT))
            .build();

    return toBuilder().setElementConverters(converters).build();
  }

  /**
   * Specified a descriptor of fields accessed from an input schema.
   *
   * @param selectDescriptor The descriptor describing which field to select.
   * @return
   */
  DoFnSchemaInformation withFieldAccessDescriptor(FieldAccessDescriptor selectDescriptor) {

    FieldAccessDescriptor descriptor =
        FieldAccessDescriptor.union(ImmutableList.of(getFieldAccessDescriptor(), selectDescriptor));

    return toBuilder().setFieldAccessDescriptor(descriptor).build();
  }

  /**
   * Converts a DoFn input element into a schema-typed parameter.
   *
   * <p>Invariants: {@code toRowFunction == null} and {@code fromRowFunction == null} represent
   * identity conversions. Exactly one selection mode is active: {@code selectAll} (whole-row
   * pass-through, never unboxing), {@code directUnboxPath != null} (direct single-field nested row
   * unboxing), or {@code rowSelector != null} (general fallback).
   */
  private static class ConversionFunction<InputT, OutputT>
      implements SerializableFunction<InputT, OutputT> {
    private final @Nullable SerializableFunction<InputT, Row> toRowFunction;
    private final @Nullable SerializableFunction<Row, OutputT> fromRowFunction;
    private final boolean unbox;
    private final boolean selectAll;
    private final int @Nullable [] directUnboxPath;
    private final @Nullable RowSelector rowSelector;

    private ConversionFunction(
        Schema inputSchema,
        SerializableFunction<InputT, Row> toRowFunction,
        SerializableFunction<Row, OutputT> fromRowFunction,
        FieldAccessDescriptor selectDescriptor,
        boolean unbox) {
      this.toRowFunction = SchemaUtils.isIdentityFunction(toRowFunction) ? null : toRowFunction;
      this.fromRowFunction =
          SchemaUtils.isIdentityFunction(fromRowFunction) ? null : fromRowFunction;
      this.unbox = unbox;
      if (selectDescriptor.getAllFields() && !unbox) {
        this.selectAll = true;
        this.directUnboxPath = null;
        this.rowSelector = null;
      } else if (unbox) {
        int @Nullable [] path =
            selectDescriptor.getAllFields() && inputSchema.getFieldCount() == 1
                ? new int[] {0}
                : SchemaUtils.tryResolveSingleFieldPath(inputSchema, selectDescriptor);
        this.selectAll = false;
        this.directUnboxPath = path;
        this.rowSelector =
            path == null ? new RowSelectorContainer(inputSchema, selectDescriptor, true) : null;
      } else {
        this.selectAll = false;
        this.directUnboxPath = null;
        this.rowSelector = new RowSelectorContainer(inputSchema, selectDescriptor, true);
      }
    }

    public static <InputT, OutputT> ConversionFunction of(
        Schema inputSchema,
        SerializableFunction<InputT, Row> toRowFunction,
        SerializableFunction<Row, OutputT> fromRowFunction,
        FieldAccessDescriptor selectDescriptor,
        boolean unbox) {
      return new ConversionFunction<>(
          inputSchema, toRowFunction, fromRowFunction, selectDescriptor, unbox);
    }

    private static @Nullable Row materializeIfRowWithGetters(@Nullable Row row) {
      if (!(row instanceof RowWithGetters)) {
        return row;
      }
      // Materialize RowWithGetters into a RowWithStorage before exposing it to @Element Row
      // consumers so Row.getValues() returns converted Row/collection values (not raw POJOs),
      // eager top-level non-null checks run, and flat non-Serializable POJOs yield serializable
      // Rows.
      Schema schema = row.getSchema();
      int count = schema.getFieldCount();
      @Nullable Object[] values = new Object[count];
      for (int i = 0; i < count; i++) {
        values[i] = row.getValue(i);
      }
      return Row.attachValues(schema, values);
    }

    @Override
    @SuppressWarnings("unchecked")
    public OutputT apply(InputT input) {
      Row row = toRowFunction != null ? toRowFunction.apply(input) : (Row) input;
      Row selected;
      if (selectAll) {
        selected = fromRowFunction == null ? materializeIfRowWithGetters(row) : row;
      } else if (directUnboxPath != null) {
        selected = (Row) SchemaUtils.readFieldPath(row, directUnboxPath);
      } else {
        selected = rowSelector.select(row);
        if (unbox && selected != null) {
          selected = selected.getRow(0);
        }
      }
      return fromRowFunction != null ? fromRowFunction.apply(selected) : (OutputT) selected;
    }
  }

  /**
   * This function is used when the schema is a singleton schema containing a single primitive field
   * and the Java type we are converting to is that of the primitive field.
   */
  private static class UnboxingConversionFunction<InputT, OutputT>
      implements SerializableFunction<InputT, OutputT> {
    private final @Nullable SerializableFunction<InputT, Row> toRowFunction;
    private final FieldType primitiveType;
    private final TypeDescriptor<?> primitiveOutputType;
    private final int @Nullable [] directPath;
    private final @Nullable RowSelector rowSelector;
    private final boolean isIdentityConversion;
    private transient volatile @Nullable SerializableFunction<Object, OutputT> conversionFunction;

    private UnboxingConversionFunction(
        Schema inputSchema,
        SerializableFunction<InputT, Row> toRowFunction,
        FieldAccessDescriptor selectDescriptor,
        Schema selectOutputSchema,
        TypeDescriptor<?> primitiveOutputType) {
      this.toRowFunction = SchemaUtils.isIdentityFunction(toRowFunction) ? null : toRowFunction;
      this.primitiveType = selectOutputSchema.getField(0).getType();
      this.primitiveOutputType = primitiveOutputType;
      int @Nullable [] path =
          selectDescriptor.getAllFields() && inputSchema.getFieldCount() == 1
              ? new int[] {0}
              : SchemaUtils.tryResolveSingleFieldPath(inputSchema, selectDescriptor);
      this.directPath = path;
      this.rowSelector =
          path == null ? new RowSelectorContainer(inputSchema, selectDescriptor, true) : null;
      this.isIdentityConversion =
          ConvertHelpers.isIdentityPrimitiveConversion(
              this.primitiveType, primitiveOutputType, DefaultTypeConversionsFactory.INSTANCE);
    }

    public static <InputT> UnboxingConversionFunction of(
        Schema inputSchema,
        SerializableFunction<InputT, Row> toRowFunction,
        FieldAccessDescriptor selectDescriptor,
        Schema selectOutputSchema,
        TypeDescriptor<?> primitiveOutputType) {
      return new UnboxingConversionFunction<>(
          inputSchema, toRowFunction, selectDescriptor, selectOutputSchema, primitiveOutputType);
    }

    @Override
    @SuppressWarnings("unchecked")
    public OutputT apply(InputT input) {
      Row row = toRowFunction != null ? toRowFunction.apply(input) : (Row) input;
      Object value;
      if (directPath != null) {
        value = SchemaUtils.readFieldPath(row, directPath);
      } else {
        Row selected = rowSelector.select(row);
        value = selected != null ? selected.getValue(0) : null;
      }
      if (isIdentityConversion) {
        return (OutputT) value;
      }
      SerializableFunction<Object, OutputT> conv = this.conversionFunction;
      if (conv == null) {
        conv = initConversionFunction();
      }
      return conv.apply(value);
    }

    private SerializableFunction<Object, OutputT> initConversionFunction() {
      synchronized (this) {
        SerializableFunction<Object, OutputT> existing = this.conversionFunction;
        if (existing != null) {
          return existing;
        }
        SerializableFunction<?, OutputT> fn =
            ConvertHelpers.getConvertPrimitive(
                primitiveType, primitiveOutputType, DefaultTypeConversionsFactory.INSTANCE);
        @SuppressWarnings("unchecked")
        SerializableFunction<Object, OutputT> typed = (SerializableFunction<Object, OutputT>) fn;
        this.conversionFunction = typed;
        return typed;
      }
    }
  }
}
