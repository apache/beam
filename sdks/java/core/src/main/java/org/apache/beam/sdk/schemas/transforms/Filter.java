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
import com.google.common.collect.Lists;
import java.io.Serializable;
import java.util.List;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.utils.RowSelector;
import org.apache.beam.sdk.schemas.utils.SelectHelpers;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A {@link PTransform} for filtering a collection of schema types.
 *
 * <p>Separate Predicates can be registered for different schema fields, and the result is allowed
 * to pass if all predicates return true. The output type is the same as the input type.
 *
 * <p>For example, consider the following schema type:
 *
 * <pre>{@code
 * public class Location {
 *   public double latitude;
 *   public double longitude;
 * }
 * }</pre>
 *
 * In order to examine only locations in south Manhattan, you would write:
 *
 * <pre>{@code
 * PCollection<Location> locations = readLocations();
 * locations.apply(Filter.create()
 *    .whereFieldName("latitude", lat -> lat < 40.720 && lat > 40.699)
 *    .whereFieldName("longitude", long -> long < -73.969 && long > -74.747));
 * }</pre>
 *
 * Predicates that require examining multiple fields at once are also supported. For example,
 * consider the following class representing a user account:
 *
 * <pre>{@code
 * class UserAccount {
 *   public double spendOnBooks;
 *   public double spendOnMovies;
 *       ...
 * }
 * }</pre>
 *
 * Say you want to examine only users whos total spend is above $100. You could write:
 *
 * <pre>{@code
 * PCollection<UserAccount> users = readUsers();
 * users.apply(Filter.create()
 *    .whereFieldNames(Lists.newArrayList("spendOnBooks", "spendOnMovies"),
 *        row -> return row.getDouble("spendOnBooks") + row.getDouble("spendOnMovies") > 100.00));
 * }</pre>
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class Filter {
  public static <T> Inner<T> create() {
    return new Inner<T>();
  }

  /** Precompiled per-predicate filter step avoiding enclosing-transform capture. */
  private static final class CompiledFilter implements Serializable {
    final boolean selectsSingle;
    final int @Nullable [] directPath;
    final @Nullable FieldAccessDescriptor selectorDescriptor;
    final @Nullable SerializableFunction<Object, Boolean> singlePredicate;
    final @Nullable SerializableFunction<Row, Boolean> rowPredicate;

    private CompiledFilter(
        boolean selectsSingle,
        int @Nullable [] directPath,
        @Nullable FieldAccessDescriptor selectorDescriptor,
        @Nullable SerializableFunction<Object, Boolean> singlePredicate,
        @Nullable SerializableFunction<Row, Boolean> rowPredicate) {
      this.selectsSingle = selectsSingle;
      this.directPath = directPath;
      this.selectorDescriptor = selectorDescriptor;
      this.singlePredicate = singlePredicate;
      this.rowPredicate = rowPredicate;
    }

    static CompiledFilter singleDirect(
        int[] directPath, SerializableFunction<Object, Boolean> predicate) {
      return new CompiledFilter(true, directPath, null, predicate, null);
    }

    static CompiledFilter singleSelected(
        FieldAccessDescriptor selectorDescriptor, SerializableFunction<Object, Boolean> predicate) {
      return new CompiledFilter(true, null, selectorDescriptor, predicate, null);
    }

    static CompiledFilter multiField(
        FieldAccessDescriptor selectorDescriptor, SerializableFunction<Row, Boolean> predicate) {
      return new CompiledFilter(false, null, selectorDescriptor, null, predicate);
    }
  }

  private static final class FilterDoFn<T> extends DoFn<T, T> {
    private final Schema inputSchema;
    private final CompiledFilter[] compiledFilters;
    private final boolean hasSelectors;
    private final @Nullable SerializableFunction<T, Row> toRowFn;
    private transient @Nullable RowSelector[] selectors;

    FilterDoFn(
        Schema inputSchema,
        CompiledFilter[] compiledFilters,
        boolean hasSelectors,
        @Nullable SerializableFunction<T, Row> toRowFn) {
      this.inputSchema = inputSchema;
      this.compiledFilters = compiledFilters;
      this.hasSelectors = hasSelectors;
      this.toRowFn = toRowFn;
    }

    @Setup
    public void setup() {
      if (hasSelectors) {
        initSelectors();
      }
    }

    private RowSelector[] initSelectors() {
      RowSelector[] local = new RowSelector[compiledFilters.length];
      for (int i = 0; i < compiledFilters.length; i++) {
        FieldAccessDescriptor descriptor = compiledFilters[i].selectorDescriptor;
        if (descriptor != null) {
          local[i] = SelectHelpers.getRowSelectorOptimized(inputSchema, descriptor);
        }
      }
      this.selectors = local;
      return local;
    }

    @ProcessElement
    public void process(@Element T element, OutputReceiver<T> o) {
      if (compiledFilters.length == 0) {
        o.output(element);
        return;
      }
      RowSelector[] localSelectors = null;
      if (hasSelectors) {
        localSelectors = this.selectors;
        if (localSelectors == null) {
          localSelectors = initSelectors();
        }
      }
      Row row = toRowFn != null ? toRowFn.apply(element) : (Row) element;
      for (int i = 0; i < compiledFilters.length; i++) {
        CompiledFilter f = compiledFilters[i];
        if (f.selectsSingle) {
          Object value =
              f.directPath != null
                  ? SchemaUtils.readFieldPath(row, f.directPath)
                  : localSelectors[i].select(row).getValue(0);
          if (!f.singlePredicate.apply(value)) {
            return;
          }
        } else {
          Row selected = localSelectors[i].select(row);
          if (!f.rowPredicate.apply(selected)) {
            return;
          }
        }
      }
      // All filters passed. Output the original element directly.
      o.output(element);
    }
  }

  /** Implementation of the filter. */
  public static class Inner<T> extends PTransform<PCollection<T>, PCollection<T>> {

    @AutoValue
    abstract static class FilterDescription<FieldT> implements Serializable {
      abstract FieldAccessDescriptor getFieldAccessDescriptor();

      abstract SerializableFunction<FieldT, Boolean> getPredicate();

      abstract boolean getSelectsSingleField();

      @AutoValue.Builder
      abstract static class Builder<FieldT> {
        abstract Builder<FieldT> setFieldAccessDescriptor(
            FieldAccessDescriptor fieldAccessDescriptor);

        abstract Builder<FieldT> setPredicate(SerializableFunction<FieldT, Boolean> predicate);

        abstract Builder<FieldT> setSelectsSingleField(boolean unbox);

        abstract FilterDescription<FieldT> build();
      }
    }

    private final List<FilterDescription<?>> filters = Lists.newArrayList();

    /** Set a predicate based on the value of a field, where the field is specified by name. */
    public <FieldT> Inner<T> whereFieldName(
        String fieldName, SerializableFunction<FieldT, Boolean> predicate) {
      filters.add(
          new AutoValue_Filter_Inner_FilterDescription.Builder<FieldT>()
              .setFieldAccessDescriptor(FieldAccessDescriptor.withFieldNames(fieldName))
              .setPredicate(predicate)
              .setSelectsSingleField(true)
              .build());
      return this;
    }

    /** Set a predicate based on the value of a field, where the field is specified by id. */
    public <FieldT> Inner<T> whereFieldId(
        int fieldId, SerializableFunction<FieldT, Boolean> predicate) {
      filters.add(
          new AutoValue_Filter_Inner_FilterDescription.Builder<FieldT>()
              .setFieldAccessDescriptor(FieldAccessDescriptor.withFieldIds(fieldId))
              .setPredicate(predicate)
              .setSelectsSingleField(true)
              .build());
      return this;
    }

    /** Set a predicate based on the value of multipled fields, specified by name. */
    public Inner<T> whereFieldNames(
        List<String> fieldNames, SerializableFunction<Row, Boolean> predicate) {
      filters.add(
          new AutoValue_Filter_Inner_FilterDescription.Builder<Row>()
              .setFieldAccessDescriptor(FieldAccessDescriptor.withFieldNames(fieldNames))
              .setPredicate(predicate)
              .setSelectsSingleField(false)
              .build());
      return this;
    }

    /** Set a predicate based on the value of multipled fields, specified by id. */
    public Inner<T> whereFieldIds(
        List<Integer> fieldIds, SerializableFunction<Row, Boolean> predicate) {
      filters.add(
          new AutoValue_Filter_Inner_FilterDescription.Builder<Row>()
              .setFieldAccessDescriptor(FieldAccessDescriptor.withFieldIds(fieldIds))
              .setPredicate(predicate)
              .setSelectsSingleField(false)
              .build());
      return this;
    }

    @Override
    @SuppressWarnings("unchecked")
    public PCollection<T> expand(PCollection<T> input) {
      Schema inputSchema = input.getSchema();
      int count = filters.size();
      CompiledFilter[] compiledFilters = new CompiledFilter[count];
      boolean anySelector = false;
      for (int i = 0; i < count; i++) {
        FilterDescription<?> f = filters.get(i);
        FieldAccessDescriptor resolved = f.getFieldAccessDescriptor().resolve(inputSchema);
        if (f.getSelectsSingleField()) {
          SerializableFunction<Object, Boolean> predicate =
              (SerializableFunction<Object, Boolean>) f.getPredicate();
          int[] path = SchemaUtils.tryResolveSingleFieldPath(inputSchema, resolved);
          if (path != null) {
            compiledFilters[i] = CompiledFilter.singleDirect(path, predicate);
          } else {
            // Validate output schema eagerly at pipeline construction time.
            SelectHelpers.getOutputSchema(inputSchema, resolved);
            compiledFilters[i] = CompiledFilter.singleSelected(resolved, predicate);
            anySelector = true;
          }
        } else {
          SelectHelpers.getOutputSchema(inputSchema, resolved);
          SerializableFunction<Row, Boolean> predicate =
              (SerializableFunction<Row, Boolean>) f.getPredicate();
          compiledFilters[i] = CompiledFilter.multiField(resolved, predicate);
          anySelector = true;
        }
      }

      @Nullable SerializableFunction<T, Row> toRowFn =
          SchemaUtils.isIdentityFunction(input.getToRowFunction())
              ? null
              : input.getToRowFunction();

      return input.apply(
          ParDo.of(new FilterDoFn<>(inputSchema, compiledFilters, anySelector, toRowFn)));
    }
  }
}
