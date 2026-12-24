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

import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.utils.RowSelector;
import org.apache.beam.sdk.schemas.utils.SelectHelpers;
import org.apache.beam.sdk.schemas.utils.SelectHelpers.RowSelectorContainer;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;

public class WithKeys<T> extends PTransform<PCollection<T>, PCollection<KV<Row, T>>> {
  private final FieldAccessDescriptor fieldAccessDescriptor;

  public static <T> WithKeys<T> of(FieldAccessDescriptor fieldAccessDescriptor) {
    return new WithKeys<>(fieldAccessDescriptor);
  }

  private WithKeys(FieldAccessDescriptor fieldAccessDescriptor) {
    this.fieldAccessDescriptor = fieldAccessDescriptor;
  }

  /**
   * Extracts key rows using {@code @Element T} plus explicit {@code toRowFunction} (rather than
   * {@code @Element Row}) to avoid {@code DoFnSchemaInformation.ConversionFunction} full-row
   * materialization overhead. {@code toRowFunction == null} iff {@code T} is already {@link Row}.
   */
  private static final class SelectKeysDoFn<T> extends DoFn<T, KV<Row, T>> {
    private final RowSelectorContainer selectorContainer;
    private final @Nullable SerializableFunction<T, Row> toRowFunction;
    private transient @Nullable RowSelector rowSelector;

    SelectKeysDoFn(
        RowSelectorContainer selectorContainer,
        @Nullable SerializableFunction<T, Row> toRowFunction) {
      this.selectorContainer = selectorContainer;
      this.toRowFunction = toRowFunction;
    }

    @Setup
    public void setup() {
      this.rowSelector = selectorContainer.getOrCreateSelector();
    }

    @ProcessElement
    @SuppressWarnings("nullness")
    public void process(@Element T element, OutputReceiver<KV<Row, T>> o) {
      RowSelector selector = this.rowSelector;
      // Defensive lazy fallback if process() is invoked directly outside a runner @Setup lifecycle.
      if (selector == null) {
        selector = selectorContainer.getOrCreateSelector();
        this.rowSelector = selector;
      }
      Row row = toRowFunction != null ? toRowFunction.apply(element) : (Row) element;
      o.output(KV.of(selector.select(row), element));
    }
  }

  @Override
  public PCollection<KV<Row, T>> expand(PCollection<T> input) {
    Schema schema = input.getSchema();
    TypeDescriptor<T> typeDescriptor = input.getTypeDescriptor();
    if (typeDescriptor == null) {
      throw new RuntimeException("Null type descriptor on input.");
    }
    SerializableFunction<T, Row> inputToRow = input.getToRowFunction();
    SerializableFunction<Row, T> fromRowFunction = input.getFromRowFunction();
    @Nullable SerializableFunction<T, Row> toRowFunction =
        SchemaUtils.isIdentityFunction(inputToRow) ? null : inputToRow;

    FieldAccessDescriptor resolved = fieldAccessDescriptor.resolve(schema);
    Schema keySchema = SelectHelpers.getOutputSchema(schema, resolved);
    RowSelectorContainer selectorContainer =
        new RowSelectorContainer(schema, resolved, keySchema, true);

    return input
        .apply("selectKeys", ParDo.of(new SelectKeysDoFn<>(selectorContainer, toRowFunction)))
        .setCoder(
            KvCoder.of(
                SchemaCoder.of(keySchema),
                SchemaCoder.of(schema, typeDescriptor, inputToRow, fromRowFunction)));
  }
}
