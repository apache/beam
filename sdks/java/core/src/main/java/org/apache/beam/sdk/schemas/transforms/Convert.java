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

import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DefaultTypeConversionsFactory;
import org.apache.beam.sdk.schemas.utils.ConvertHelpers;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;

/** A set of utilities for converting between different objects supporting schemas. */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class Convert {
  /**
   * Convert a {@link PCollection}{@literal <InputT>} into a {@link PCollection}{@literal <Row>}.
   *
   * <p>The input {@link PCollection} must have a schema attached. The output collection will have
   * the same schema as the input.
   */
  public static <InputT> PTransform<PCollection<InputT>, PCollection<Row>> toRows() {
    return to(Row.class);
  }

  /**
   * Convert a {@link PCollection}{@literal <Row>} into a {@link PCollection}{@literal <OutputT>}.
   *
   * <p>The output schema will be inferred using the schema registry. A schema must be registered
   * for this type, or the conversion will fail.
   */
  public static <OutputT> PTransform<PCollection<Row>, PCollection<OutputT>> fromRows(
      Class<OutputT> clazz) {
    return to(clazz);
  }

  /**
   * Convert a {@link PCollection}{@literal <Row>} into a {@link PCollection}{@literal <OutputT>}.
   *
   * <p>The output schema will be inferred using the schema registry. A schema must be registered
   * for this type, or the conversion will fail.
   */
  public static <OutputT> PTransform<PCollection<Row>, PCollection<OutputT>> fromRows(
      TypeDescriptor<OutputT> typeDescriptor) {
    return to(typeDescriptor);
  }

  /**
   * Convert a {@link PCollection}{@literal <InputT>} to a {@link PCollection}{@literal <OutputT>}.
   *
   * <p>This function allows converting between two types as long as the two types have
   * <i>compatible</i> schemas. Two schemas are said to be <i>compatible</i> if they recursively
   * have fields with the same names, but possibly different orders. If the source schema can be
   * unboxed to match the target schema (i.e. the source schema contains a single field that is
   * compatible with the target schema), then conversion also succeeds.
   */
  public static <InputT, OutputT> PTransform<PCollection<InputT>, PCollection<OutputT>> to(
      Class<OutputT> clazz) {
    return to(TypeDescriptor.of(clazz));
  }

  /**
   * Convert a {@link PCollection}{@literal <InputT>} to a {@link PCollection}{@literal <OutputT>}.
   *
   * <p>This function allows converting between two types as long as the two types have
   * <i>compatible</i> schemas. Two schemas are said to be <i>compatible</i> if they recursively
   * have fields with the same names, but possibly different orders. If the source schema can be
   * unboxed to match the target schema (i.e. the source schema contains a single field that is
   * compatible with the target schema), then conversion also succeeds.
   */
  public static <InputT, OutputT> PTransform<PCollection<InputT>, PCollection<OutputT>> to(
      TypeDescriptor<OutputT> typeDescriptor) {
    return new ConvertTransform<>(typeDescriptor);
  }

  private static final class ConvertRowDoFn<InputT, OutputT> extends DoFn<InputT, OutputT> {
    private final @Nullable SerializableFunction<InputT, Row> toRowFn;
    private final @Nullable SerializableFunction<Row, OutputT> fromRowFn;
    private final boolean unbox;

    ConvertRowDoFn(
        @Nullable SerializableFunction<InputT, Row> toRowFn,
        @Nullable SerializableFunction<Row, OutputT> fromRowFn,
        boolean unbox) {
      this.toRowFn = toRowFn;
      this.fromRowFn = fromRowFn;
      this.unbox = unbox;
    }

    @ProcessElement
    @SuppressWarnings("unchecked")
    public void processElement(@Element InputT element, OutputReceiver<OutputT> o) {
      Row row = toRowFn != null ? toRowFn.apply(element) : (Row) element;
      Row target = unbox ? row.getRow(0) : row;
      o.output(fromRowFn != null ? fromRowFn.apply(target) : (OutputT) target);
    }
  }

  private static final class UnboxIdentityPrimitiveDoFn<InputT, OutputT>
      extends DoFn<InputT, OutputT> {
    private final @Nullable SerializableFunction<InputT, Row> toRowFn;

    UnboxIdentityPrimitiveDoFn(@Nullable SerializableFunction<InputT, Row> toRowFn) {
      this.toRowFn = toRowFn;
    }

    @ProcessElement
    @SuppressWarnings("unchecked")
    public void processElement(@Element InputT element, OutputReceiver<OutputT> o) {
      Row row = toRowFn != null ? toRowFn.apply(element) : (Row) element;
      o.output((OutputT) row.getValue(0));
    }
  }

  private static final class UnboxPrimitiveDoFn<InputT, OutputT> extends DoFn<InputT, OutputT> {
    private final @Nullable SerializableFunction<InputT, Row> toRowFn;
    private final FieldType unboxedType;
    private final TypeDescriptor<OutputT> targetType;
    // Dynamically generated ByteBuddy converter is non-serializable; recreate on workers in @Setup.
    private transient @Nullable SerializableFunction<Object, OutputT> convertPrimitive;

    UnboxPrimitiveDoFn(
        @Nullable SerializableFunction<InputT, Row> toRowFn,
        FieldType unboxedType,
        TypeDescriptor<OutputT> targetType) {
      this.toRowFn = toRowFn;
      this.unboxedType = unboxedType;
      this.targetType = targetType;
    }

    @SuppressWarnings("unchecked")
    private SerializableFunction<Object, OutputT> getOrCreateConverter() {
      SerializableFunction<Object, OutputT> fn = this.convertPrimitive;
      if (fn == null) {
        fn =
            (SerializableFunction<Object, OutputT>)
                ConvertHelpers.getConvertPrimitive(
                    unboxedType, targetType, DefaultTypeConversionsFactory.INSTANCE);
        this.convertPrimitive = fn;
      }
      return fn;
    }

    @Setup
    public void setup() {
      getOrCreateConverter();
    }

    @ProcessElement
    public void processElement(@Element InputT element, OutputReceiver<OutputT> o) {
      Row row = toRowFn != null ? toRowFn.apply(element) : (Row) element;
      o.output(getOrCreateConverter().apply(row.getValue(0)));
    }
  }

  private static class ConvertTransform<InputT, OutputT>
      extends PTransform<PCollection<InputT>, PCollection<OutputT>> {
    TypeDescriptor<OutputT> outputTypeDescriptor;

    ConvertTransform(TypeDescriptor<OutputT> outputTypeDescriptor) {
      this.outputTypeDescriptor = outputTypeDescriptor;
    }

    @Override
    public PCollection<OutputT> expand(PCollection<InputT> input) {
      if (!input.hasSchema()) {
        throw new RuntimeException("Convert requires a schema on the input.");
      }

      @SuppressWarnings("unchecked")
      SchemaCoder<InputT> coder = (SchemaCoder<InputT>) input.getCoder();
      if (coder.getEncodedTypeDescriptor().equals(outputTypeDescriptor)) {
        @SuppressWarnings("unchecked")
        PCollection<OutputT> passthrough = (PCollection<OutputT>) input;
        return passthrough;
      }
      SchemaRegistry registry = input.getPipeline().getSchemaRegistry();
      ConvertHelpers.ConvertedSchemaInformation<OutputT> converted =
          ConvertHelpers.getConvertedSchemaInformation(
              input.getSchema(), outputTypeDescriptor, registry);
      boolean unbox = converted.unboxedType != null;
      @Nullable SerializableFunction<InputT, Row> toRowFn =
          SchemaUtils.isIdentityFunction(coder.getToRowFunction())
              ? null
              : coder.getToRowFunction();
      PCollection<OutputT> output;
      if (converted.outputSchemaCoder != null) {
        @Nullable SerializableFunction<Row, OutputT> fromRowFn =
            SchemaUtils.isIdentityFunction(converted.outputSchemaCoder.getFromRowFunction())
                ? null
                : converted.outputSchemaCoder.getFromRowFunction();
        output = input.apply(ParDo.of(new ConvertRowDoFn<>(toRowFn, fromRowFn, unbox)));
        output.setCoder(converted.outputSchemaCoder);
      } else {
        FieldType unboxedType = converted.unboxedType;
        // Validate conversion eagerly at pipeline construction time without serializing any
        // dynamically generated ByteBuddy class.
        SerializableFunction<?, ?> validated =
            ConvertHelpers.getConvertPrimitive(
                unboxedType, outputTypeDescriptor, DefaultTypeConversionsFactory.INSTANCE);
        DoFn<InputT, OutputT> doFn =
            SchemaUtils.isIdentityFunction(validated)
                ? new UnboxIdentityPrimitiveDoFn<>(toRowFn)
                : new UnboxPrimitiveDoFn<>(toRowFn, unboxedType, outputTypeDescriptor);
        output = input.apply(ParDo.of(doFn));

        output.setTypeDescriptor(outputTypeDescriptor);
        // TODO: Support boxing in Convert (e.g. Long -> Row with Schema { Long }).
      }
      return output;
    }
  }
}
