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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.schemas.transforms.CoGroup.CoGbkConverter.ConvertType;
import org.apache.beam.sdk.schemas.utils.RowSelector;
import org.apache.beam.sdk.schemas.utils.SelectHelpers;
import org.apache.beam.sdk.schemas.utils.SelectHelpers.RowSelectorContainer;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A transform that performs equijoins across multiple schema {@link PCollection}s.
 *
 * <p>This transform has similarities to {@link CoGroupByKey}, however works on PCollections that
 * have schemas. This allows users of the transform to simply specify schema fields to join on. The
 * output type of the transform is {@code Row} that contains one row field for the key and an
 * ITERABLE
 * field for each input containing the rows that joined on that key; by default the cross product is
 * not expanded, but the cross product can be optionally expanded. By default the key field is named
 * "key" (the name can be overridden using withKeyField) and has index 0. The tags in the
 * PCollectionTuple control the names of the value fields in the Row.
 *
 * <p>For example, the following demonstrates joining three PCollections on the "user" and "country"
 * fields:
 *
 * <pre>{@code PCollection<Row> joined =
 *   PCollectionTuple.of("input1", input1, "input2", input2, "input3", input3)
 *     .apply(CoGroup.join(By.fieldNames("user", "country")));
 * }</pre>
 *
 * <p>In the above case, the key schema will contain the two string fields "user" and "country"; in
 * this case, the schemas for Input1, Input2, Input3 must all have fields named "user" and
 * "country". The remainder of the Row will contain three iterable of Row fields named "input1"
 * "input2" and "input3". This contains all inputs that came in on any of the inputs for that key.
 * Standard join types (inner join, outer join, etc.) can be accomplished by expanding the cross
 * product of these iterables in various ways.
 *
 * <p>To put it in other words, the key schema is convertible to the following POJO:
 *
 * <pre>{@code @DefaultSchema(JavaFieldSchema.class)
 * public class JoinedKey {
 *   public String user;
 *   public String country;
 * }</pre>
 *
 *  <p>The value schema is convertible to the following POJO:
 *
 *  <pre>{@code @DefaultSchema(JavaFieldSchema.class)
 *  public class JoinedValue {
 *    public JoinedKey key;
 *    // The below lists contain all values from each of the three inputs that match on the given
 *    // key.
 *    public Iterable<Input1Type> input1;
 *    public Iterable<Input2Type> input2;
 *    public Iterable<Input3Type> input3;
 *  }
 *
 * PCollection<JoinedValue> values = joined.apply(Convert.to(JoinedValue.class));
 *
 * PCollection<JoinedKey> keys = values
 *     .apply(Select.fieldNames("key"))
 *     .apply(Convert.to(JoinedKey.class));
 * }</pre>
 *
 *
 *
 * <p>It's also possible to join between different fields in two inputs, as long as the types of
 * those fields match. In this case, fields must be specified for every input PCollection. For
 * example:
 *
 * <pre>{@code PCollection<Row> joined
 *      = PCollectionTuple.of("input1Tag", input1, "input2Tag", input2)
 *   .apply(CoGroup
 *     .join("input1Tag", By.fieldNames("referringUser")))
 *     .join("input2Tag", By.fieldNames("user")));
 * }</pre>
 *
 * <p>Traditional (SQL) joins are cross-product joins. All rows that match the join condition are
 * combined into individual rows and returned; in fact any SQL inner joins is a subset of the
 * cross-product of two tables. This transform also supports the same functionality using the {@link
 * Impl#crossProductJoin()} method.
 *
 * <p>For example, consider the SQL join: SELECT * FROM input1 INNER JOIN input2 ON input1.user =
 * input2.user
 *
 * <p>You could express this with:
 *
 * <pre>{@code
 * PCollection<Row> joined = PCollectionTuple.of("input1", input1, "input2", input2)
 *   .apply(CoGroup.join(By.fieldNames("user")).crossProductJoin();
 * }</pre>
 *
 * <p>The schema of the output PCollection contains a nested message for each of input1 and input2.
 * Like above, you could use the {@link Convert} transform to convert it to the following POJO:
 *
 * <pre>{@code
 * {@literal @}DefaultSchema(JavaFieldSchema.class)
 * public class JoinedValue {
 *   public Input1Type input1;
 *   public Input2Type input2;
 * }
 * }</pre>
 *
 * <p> {@link Select#flattenedSchema()}  can then be used to flatten all the subfields into one
 * single
 * top-level row containing all the fields in both Input1 and Input2; this will often be combined
 * with a {@link Select} transform to select out the fields of interest, as the key fields will be
 * identical between input1 and input2.
 *
 * <p>This transform also supports outer-join semantics. By default, all input PCollections must
 * participate fully in the join, providing inner-join semantics. This means that the join will only
 * produce values for "Bob" if all inputs have values for "Bob;" if even a single input does not
 * have a value for "Bob," an inner-join will produce no value. However, if you mark that input as
 * having optional participation then the join will contain values for "Bob," as long as at least
 * one input has a "Bob" value; null values will be added for inputs that have no "Bob" values. To
 * continue the SQL example:
 *
 * <p>SELECT * FROM input1 LEFT OUTER JOIN input2 ON input1.user = input2.user
 *
 * <p>Is equivalent to:
 *
 * <pre>{@code
 * PCollection<Row> joined = PCollectionTuple.of("input1", input1, "input2", input2)
 *   .apply(CoGroup.join("input1", By.fieldNames("user").withOptionalParticipation())
 *                 .join("input2", By.fieldNames("user"))
 *                 .crossProductJoin();
 * }</pre>
 *
 * <p>SELECT * FROM input1 RIGHT OUTER JOIN input2 ON input1.user = input2.user
 *
 * <p>Is equivalent to:
 *
 * <pre>{@code
 * PCollection<Row> joined = PCollectionTuple.of("input1", input1, "input2", input2)
 *   .apply(CoGroup.join("input1", By.fieldNames("user"))
 *                 .join("input2", By.fieldNames("user").withOptionalParticipation())
 *                 .crossProductJoin();
 * }</pre>
 *
 * <p>and SELECT * FROM input1 FULL OUTER JOIN input2 ON input1.user = input2.user
 *
 * <p>Is equivalent to:
 *
 * <pre>{@code
 * PCollection<Row> joined = PCollectionTuple.of("input1", input1, "input2", input2)
 *   .apply(CoGroup.join("input1", By.fieldNames("user").withOptionalParticipation())
 *                 .join("input2", By.fieldNames("user").withOptionalParticipation())
 *                 .crossProductJoin();
 * }</pre>
 *
 * <p>While the above examples use two inputs to mimic SQL's left and right join semantics, the
 * {@link CoGroup} transform supports any number of inputs, and optional participation can be
 * specified on any subset of them.
 *
 * <p>Do note that cross-product joins while simpler and easier to program, can cause performance
 * problems.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class CoGroup {
  private static final List<@Nullable Row> NULL_LIST = Collections.singletonList(null);
  private static final boolean[] EMPTY_BOOLEANS = new boolean[0];
  private static final int[] EMPTY_INTS = new int[0];

  private static boolean isNullOrEmpty(@Nullable Iterable<@Nullable Row> rows) {
    if (rows == null) {
      return true;
    }
    if (rows instanceof Collection) {
      return ((Collection<?>) rows).isEmpty();
    }
    return !rows.iterator().hasNext();
  }

  @SuppressWarnings("ReferenceEquality")
  private static boolean sameWindow(@Nullable BoundedWindow a, BoundedWindow b) {
    return a == b || (a != null && a.equals(b));
  }

  private static <T> @Nullable SerializableFunction<T, Row> nonIdentityToRowFunction(
      PCollection<T> pCollection) {
    SerializableFunction<T, Row> fn = pCollection.getToRowFunction();
    return SchemaUtils.isIdentityFunction(fn) ? null : fn;
  }

  /**
   * Defines the set of fields to extract for the join key, as well as other per-input join options.
   */
  @AutoValue
  public abstract static class By implements Serializable {
    abstract FieldAccessDescriptor getFieldAccessDescriptor();

    abstract boolean getOptionalParticipation();

    abstract boolean getSideInput();

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setFieldAccessDescriptor(FieldAccessDescriptor fieldAccessDescriptor);

      abstract Builder setOptionalParticipation(boolean optionalParticipation);

      abstract Builder setSideInput(boolean sideInput);

      abstract By build();
    }

    /** Join by the following field names. */
    public static By fieldNames(String... fieldNames) {
      return fieldAccessDescriptor(FieldAccessDescriptor.withFieldNames(fieldNames));
    }

    /** Join by the following field ids. */
    public static By fieldIds(Integer... fieldIds) {
      return fieldAccessDescriptor(FieldAccessDescriptor.withFieldIds(fieldIds));
    }

    /** Join by the following field access descriptor. */
    public static By fieldAccessDescriptor(FieldAccessDescriptor fieldAccessDescriptor) {
      return new AutoValue_CoGroup_By.Builder()
          .setFieldAccessDescriptor(fieldAccessDescriptor)
          .setOptionalParticipation(false)
          .setSideInput(false)
          .build();
    }

    /**
     * Means that this field will participate in a join even when not present, similar to SQL
     * outer-join semantics. Missing entries will be replaced by nulls.
     *
     * <p>This only affects the results of expandCrossProduct.
     */
    public By withOptionalParticipation() {
      return toBuilder().setOptionalParticipation(true).build();
    }

    public By withSideInput() {
      return toBuilder().setSideInput(true).build();
    }
  }

  static class JoinArguments implements Serializable {
    private final @Nullable By allInputsJoinArgs;
    private final Map<String, By> joinArgsMap;

    JoinArguments(@Nullable By allInputsJoinArgs) {
      this.allInputsJoinArgs = allInputsJoinArgs;
      this.joinArgsMap = Collections.emptyMap();
    }

    JoinArguments(Map<String, By> joinArgsMap) {
      this.allInputsJoinArgs = null;
      this.joinArgsMap = joinArgsMap;
    }

    JoinArguments with(String tag, By clause) {
      return new JoinArguments(
          new ImmutableMap.Builder<String, By>().putAll(joinArgsMap).put(tag, clause).build());
    }

    private @Nullable FieldAccessDescriptor getFieldAccessDescriptor(String tag) {
      return (allInputsJoinArgs != null)
          ? allInputsJoinArgs.getFieldAccessDescriptor()
          : joinArgsMap.get(tag).getFieldAccessDescriptor();
    }

    private boolean getOptionalParticipation(String tag) {
      return (allInputsJoinArgs != null)
          ? allInputsJoinArgs.getOptionalParticipation()
          : joinArgsMap.get(tag).getOptionalParticipation();
    }

    private boolean getSideInputSource(String tag) {
      return (allInputsJoinArgs != null)
          ? allInputsJoinArgs.getSideInput()
          : joinArgsMap.get(tag).getSideInput();
    }
  }

  /**
   * Join all input PCollections using the same args.
   *
   * <p>The same fields and other options are used in all input PCollections.
   */
  public static Impl join(By clause) {
    return new Impl(new JoinArguments(clause));
  }

  /**
   * Specify the following join arguments (including fields to join by_ for the specified
   * PCollection.
   *
   * <p>Each PCollection in the input must have args specified for the join key.
   */
  public static Impl join(String tag, By clause) {
    return new Impl(new JoinArguments(ImmutableMap.of(tag, clause)));
  }

  /**
   * Typed holder for the single main input in a map-side broadcast (or 1-way) expanded join,
   * avoiding raw wildcard casts and correlated nullable sentinel fields.
   */
  private static final class FusedMainInput<T> {
    final PCollection<T> input;
    final FieldAccessDescriptor keyDescriptor;
    final int slotIndex;
    final boolean restampKey;

    FusedMainInput(
        PCollection<T> input,
        FieldAccessDescriptor keyDescriptor,
        int slotIndex,
        boolean restampKey) {
      this.input = input;
      this.keyDescriptor = keyDescriptor;
      this.slotIndex = slotIndex;
      this.restampKey = restampKey;
    }

    PCollection<Row> applyExpanded(
        JoinInformation joinInformation, JoinArguments joinArgs, Schema outputSchema) {
      @Nullable SerializableFunction<T, Row> toRowFn = nonIdentityToRowFunction(input);
      if (joinInformation.sortedTags.size() == 1) {
        return input.apply(ParDo.of(new SingleInputExpandDoFn<>(toRowFn, outputSchema)));
      }
      return input.apply(
          ParDo.of(
                  new FusedExpandBroadcastJoin<>(
                      joinInformation,
                      joinArgs,
                      input.getSchema(),
                      keyDescriptor,
                      slotIndex,
                      restampKey,
                      toRowFn,
                      outputSchema))
              .withSideInputs(joinInformation.sideInputs.values()));
    }
  }

  private static <T> FusedMainInput<T> createFusedMainInput(
      PCollection<T> input,
      FieldAccessDescriptor keyDescriptor,
      int slotIndex,
      boolean restampKey) {
    return new FusedMainInput<>(input, keyDescriptor, slotIndex, restampKey);
  }

  /**
   * Pipeline-construction-only summary information needed for implementing the join. Not serialized
   * to workers.
   *
   * <p>Slot invariant: {@code sortedTags} order matches {@code componentSchemas} ({@link TreeMap})
   * iteration order and the output {@link Schema} field order (offset {@code +1} in unexpanded mode
   * where field {@code 0} is the key). Every slot {@code i} is present in either {@code sideInputs}
   * or {@code indexToTupleTag} (or equals {@code fusedMainInput.slotIndex}).
   */
  static class JoinInformation {
    enum BuildMode {
      CO_GROUP_BY_KEY,
      ALLOW_FUSED_BROADCAST
    }

    final KeyedPCollectionTuple<Row> keyedPCollectionTuple;
    final Map<Integer, PCollectionView<Map<Row, Iterable<Row>>>> sideInputs;
    final Schema keySchema;
    final TreeMap<String, Schema> componentSchemas;
    final List<String> sortedTags;
    final Map<Integer, TupleTag<Row>> indexToTupleTag;
    final @Nullable FusedMainInput<?> fusedMainInput;

    private JoinInformation(
        KeyedPCollectionTuple<Row> keyedPCollectionTuple,
        Map<Integer, PCollectionView<Map<Row, Iterable<Row>>>> sideInputs,
        Schema keySchema,
        TreeMap<String, Schema> componentSchemas,
        List<String> sortedTags,
        Map<Integer, TupleTag<Row>> indexToTupleTag,
        @Nullable FusedMainInput<?> fusedMainInput) {
      this.keyedPCollectionTuple = keyedPCollectionTuple;
      this.sideInputs = sideInputs;
      this.keySchema = keySchema;
      this.componentSchemas = componentSchemas;
      this.sortedTags = sortedTags;
      this.indexToTupleTag = indexToTupleTag;
      this.fusedMainInput = fusedMainInput;
    }

    static JoinInformation from(
        PCollectionTuple input,
        Function<String, FieldAccessDescriptor> getFieldAccessDescriptor,
        Function<String, Boolean> getIsSideInput,
        BuildMode buildMode) {
      Preconditions.checkArgument(
          !input.getAll().isEmpty(), "CoGroup requires at least one input PCollection.");
      KeyedPCollectionTuple<Row> keyedPCollectionTuple =
          KeyedPCollectionTuple.empty(input.getPipeline());

      List<String> sortedTags =
          input.getAll().keySet().stream()
              .map(TupleTag::getId)
              .sorted()
              .collect(Collectors.toList());
      int numInputs = sortedTags.size();
      Map<String, Integer> tagToSlot = Maps.newHashMapWithExpectedSize(numInputs);
      for (int i = 0; i < numInputs; i++) {
        tagToSlot.put(sortedTags.get(i), i);
      }

      // Keep componentSchemas in a TreeMap so its iteration order matches sortedTags and yields a
      // deterministic output schema.
      TreeMap<String, Schema> componentSchemas = Maps.newTreeMap();
      PCollection<?>[] pcsBySlot = new PCollection<?>[numInputs];
      FieldAccessDescriptor[] resolvedBySlot = new FieldAccessDescriptor[numInputs];
      Schema[] keySchemaBySlot = new Schema[numInputs];
      boolean[] isSideBySlot = new boolean[numInputs];

      Schema keySchema = null;
      int mainCount = 0;
      for (Map.Entry<TupleTag<?>, PCollection<?>> entry : input.getAll().entrySet()) {
        String tag = entry.getKey().getId();
        int slot = checkNotNull(tagToSlot.get(tag));
        PCollection<?> pc = entry.getValue();
        Schema schema = pc.getSchema();
        componentSchemas.put(tag, schema);
        FieldAccessDescriptor fieldAccessDescriptor = getFieldAccessDescriptor.apply(tag);
        if (fieldAccessDescriptor == null) {
          throw new IllegalStateException("No fields were set for input " + tag);
        }
        boolean isSide = Boolean.TRUE.equals(getIsSideInput.apply(tag));
        isSideBySlot[slot] = isSide;
        if (!isSide) {
          mainCount++;
        }
        // Resolve the key schema, keeping the fields in the order specified by the user.
        // Otherwise, if different field names are specified for different PCollections, they
        // might not match up.
        // The key schema contains the field names from the first PCollection specified.
        FieldAccessDescriptor resolved = fieldAccessDescriptor.resolve(schema);
        Schema currentKeySchema = SelectHelpers.getOutputSchema(schema, resolved);
        pcsBySlot[slot] = pc;
        resolvedBySlot[slot] = resolved;
        keySchemaBySlot[slot] = currentKeySchema;
        if (keySchema == null) {
          keySchema = currentKeySchema;
        } else {
          keySchema = SchemaUtils.mergeWideningNullable(keySchema, currentKeySchema);
        }
      }

      // Instantiate one shared SchemaCoder so all main/side key rows carry the exact same key
      // schema UUID (enabling O(1) Schema.equals short-circuiting on broadcast/side-input hits).
      SchemaCoder<Row> keyCoder = SchemaCoder.of(checkNotNull(keySchema));
      keySchema = keyCoder.getSchema();

      // In expanded mode with a single main input, always keep execution map-side (never fall back
      // to CoGroupByKey) to preserve unbounded streaming broadcast joins, element timestamps, and
      // non-deterministic composite key support.
      boolean fuseSingleMain = buildMode == BuildMode.ALLOW_FUSED_BROADCAST && mainCount == 1;

      Map<Integer, PCollectionView<Map<Row, Iterable<Row>>>> sideInputs = Maps.newHashMap();
      Map<Integer, TupleTag<Row>> indexToTupleTag = Maps.newHashMap();
      FusedMainInput<?> fusedMainInput = null;

      // Second loop now that keySchema is finalized and UUID-stamped.
      for (int slot = 0; slot < numInputs; slot++) {
        String tag = sortedTags.get(slot);
        PCollection<?> pc = pcsBySlot[slot];
        FieldAccessDescriptor resolved = resolvedBySlot[slot];
        boolean restampKey = needsNestedKeyRestamp(keySchemaBySlot[slot], keySchema);

        if (isSideBySlot[slot]) {
          PCollection<KV<Row, Row>> keyedPCollection =
              extractKey(pc, pc.getSchema(), keySchema, keyCoder, resolved, restampKey, tag);
          sideInputs.put(
              slot, keyedPCollection.apply("computeSideInputView" + tag, View.asMultimap()));
        } else if (fuseSingleMain) {
          fusedMainInput = createFusedMainInput(pc, resolved, slot, restampKey);
        } else {
          TupleTag<Row> rowTag = new TupleTag<>(tag);
          indexToTupleTag.put(slot, rowTag);
          PCollection<KV<Row, Row>> keyedPCollection =
              extractKey(pc, pc.getSchema(), keySchema, keyCoder, resolved, restampKey, tag);
          keyedPCollectionTuple = keyedPCollectionTuple.and(rowTag, keyedPCollection);
        }
      }
      return new JoinInformation(
          keyedPCollectionTuple,
          sideInputs,
          keySchema,
          componentSchemas,
          sortedTags,
          indexToTupleTag,
          fusedMainInput);
    }

    private static <T> PCollection<KV<Row, Row>> extractKey(
        PCollection<T> pCollection,
        Schema schema,
        Schema keySchema,
        SchemaCoder<Row> keyCoder,
        FieldAccessDescriptor keyFields,
        boolean restampKey,
        String tag) {
      @Nullable SerializableFunction<T, Row> toRowFn = nonIdentityToRowFunction(pCollection);
      RowSelectorContainer selectorContainer =
          new RowSelectorContainer(schema, keyFields, keySchema, true);
      return pCollection
          .apply(
              "extractKey" + tag,
              ParDo.of(new ExtractKeyDoFn<>(selectorContainer, keySchema, restampKey, toRowFn)))
          .setCoder(KvCoder.of(keyCoder, SchemaCoder.of(schema)));
    }
  }

  /**
   * Extracts join keys using {@code @Element T} plus explicit {@code toRowFunction} (rather than
   * {@code @Element Row}) to avoid {@code DoFnSchemaInformation.ConversionFunction} full-row
   * materialization overhead. {@code toRowFunction == null} iff {@code T} is already {@link Row}.
   */
  private static final class ExtractKeyDoFn<T> extends DoFn<T, KV<Row, Row>> {
    private final RowSelectorContainer selectorContainer;
    private final Schema keySchema;
    private final boolean restampKey;
    private final @Nullable SerializableFunction<T, Row> toRowFunction;
    private transient @Nullable RowSelector rowSelector;

    ExtractKeyDoFn(
        RowSelectorContainer selectorContainer,
        Schema keySchema,
        boolean restampKey,
        @Nullable SerializableFunction<T, Row> toRowFunction) {
      this.selectorContainer = selectorContainer;
      this.keySchema = keySchema;
      this.restampKey = restampKey;
      this.toRowFunction = toRowFunction;
    }

    @Setup
    public void setup() {
      this.rowSelector = selectorContainer.getOrCreateSelector();
    }

    @ProcessElement
    public void process(@Element T element, OutputReceiver<KV<Row, Row>> o) {
      RowSelector selector = this.rowSelector;
      // Defensive lazy fallback if process() is invoked directly outside a runner @Setup lifecycle.
      if (selector == null) {
        selector = selectorContainer.getOrCreateSelector();
        this.rowSelector = selector;
      }
      Row row = toRowFunction != null ? toRowFunction.apply(element) : (Row) element;
      Row key = selector.select(row);
      if (restampKey) {
        key = restampRow(key, keySchema);
      }
      o.output(KV.of(key, row));
    }
  }

  /**
   * Wraps each element of a single-input expanded join into a 1-field {@link Row} without compiling
   * an unused key selector or observing {@link BoundedWindow}.
   */
  private static final class SingleInputExpandDoFn<T> extends DoFn<T, Row> {
    private final @Nullable SerializableFunction<T, Row> toRowFunction;
    private final Schema outputSchema;

    SingleInputExpandDoFn(
        @Nullable SerializableFunction<T, Row> toRowFunction, Schema outputSchema) {
      Preconditions.checkState(
          outputSchema.getFieldCount() == 1,
          "SingleInputExpandDoFn requires 1 output field, got %s",
          outputSchema.getFieldCount());
      this.toRowFunction = toRowFunction;
      this.outputSchema = outputSchema;
    }

    @ProcessElement
    public void process(@Element T element, OutputReceiver<Row> o) {
      Row row = toRowFunction != null ? toRowFunction.apply(element) : (Row) element;
      o.output(Row.attachValues(outputSchema, row));
    }
  }

  static void verify(PCollectionTuple input, JoinArguments joinArgs) {
    if (joinArgs.allInputsJoinArgs == null) {
      // If explicit join tags were specified, then they must match the input tuple.
      Set<String> inputTags =
          input.getAll().keySet().stream().map(TupleTag::getId).collect(Collectors.toSet());
      Set<String> joinTags = joinArgs.joinArgsMap.keySet();
      if (!inputTags.equals(joinTags)) {
        throw new IllegalArgumentException(
            "The input PCollectionTuple has tags: "
                + inputTags
                + " and the join was specified for tags "
                + joinTags
                + ". These do not match.");
      }
    }
  }

  /**
   * Returns {@code true} iff {@code sourceSchema} and {@code targetSchema} (known to have
   * compatible widened types) contain any nested {@link Schema.TypeName#ROW} schema—directly or
   * inside {@code ARRAY}/{@code ITERABLE}/{@code MAP}/{@code LOGICAL_TYPE}—whose {@link
   * Schema#equals} differs, requiring recursive re-stamping of extracted key rows so {@link
   * Row#equals} matches side-input multimap keys.
   */
  @VisibleForTesting
  static boolean needsNestedKeyRestamp(Schema sourceSchema, Schema targetSchema) {
    int count = Math.min(sourceSchema.getFieldCount(), targetSchema.getFieldCount());
    for (int i = 0; i < count; i++) {
      if (fieldTypeNeedsNestedRowRestamp(
          sourceSchema.getField(i).getType(), targetSchema.getField(i).getType())) {
        return true;
      }
    }
    return false;
  }

  private static boolean fieldTypeNeedsNestedRowRestamp(FieldType source, FieldType target) {
    switch (target.getTypeName()) {
      case ROW:
        Schema srcRow = source.getRowSchema();
        Schema tgtRow = target.getRowSchema();
        return srcRow == null || tgtRow == null || !srcRow.equals(tgtRow);
      case ARRAY:
      case ITERABLE:
        FieldType srcElem = source.getCollectionElementType();
        FieldType tgtElem = target.getCollectionElementType();
        return srcElem != null
            && tgtElem != null
            && fieldTypeNeedsNestedRowRestamp(srcElem, tgtElem);
      case MAP:
        FieldType srcKey = source.getMapKeyType();
        FieldType tgtKey = target.getMapKeyType();
        FieldType srcVal = source.getMapValueType();
        FieldType tgtVal = target.getMapValueType();
        return (srcKey != null && tgtKey != null && fieldTypeNeedsNestedRowRestamp(srcKey, tgtKey))
            || (srcVal != null && tgtVal != null && fieldTypeNeedsNestedRowRestamp(srcVal, tgtVal));
      case LOGICAL_TYPE:
        FieldType srcBase =
            source.getLogicalType() != null ? source.getLogicalType().getBaseType() : null;
        FieldType tgtBase =
            target.getLogicalType() != null ? target.getLogicalType().getBaseType() : null;
        return srcBase != null
            && tgtBase != null
            && fieldTypeNeedsNestedRowRestamp(srcBase, tgtBase);
      default:
        return false;
    }
  }

  /**
   * Recursively re-stamps nested {@link Row} schemas inside {@code row} to match {@code
   * targetSchema} (including rows nested inside containers or {@link LogicalType} representations
   * such as {@code OneOfType}).
   */
  @VisibleForTesting
  static @Nullable Row restampRow(@Nullable Row row, Schema targetSchema) {
    if (row == null) {
      return null;
    }
    int n = targetSchema.getFieldCount();
    @Nullable Object[] out = new Object[n];
    for (int i = 0; i < n; i++) {
      out[i] = restampValue(row.getValue(i), targetSchema.getField(i).getType());
    }
    return Row.attachValues(targetSchema, out);
  }

  private static @Nullable Object restampValue(@Nullable Object value, FieldType targetType) {
    if (value == null) {
      return null;
    }
    switch (targetType.getTypeName()) {
      case ROW:
        return restampRow((Row) value, checkNotNull(targetType.getRowSchema()));
      case ARRAY:
      case ITERABLE:
        {
          FieldType elemType = checkNotNull(targetType.getCollectionElementType());
          Iterable<?> iter = (Iterable<?>) value;
          List<@Nullable Object> result =
              iter instanceof Collection
                  ? new ArrayList<>(((Collection<?>) iter).size())
                  : new ArrayList<>();
          for (Object elem : iter) {
            result.add(restampValue(elem, elemType));
          }
          return result;
        }
      case MAP:
        {
          FieldType keyType = checkNotNull(targetType.getMapKeyType());
          FieldType valType = checkNotNull(targetType.getMapValueType());
          Map<?, ?> map = (Map<?, ?>) value;
          Map<@Nullable Object, @Nullable Object> result =
              Maps.newHashMapWithExpectedSize(map.size());
          for (Map.Entry<?, ?> entry : map.entrySet()) {
            result.put(
                restampValue(entry.getKey(), keyType), restampValue(entry.getValue(), valType));
          }
          return result;
        }
      case LOGICAL_TYPE:
        {
          @SuppressWarnings("unchecked")
          LogicalType<Object, Object> logicalType =
              (LogicalType<Object, Object>) checkNotNull(targetType.getLogicalType());
          Object base = logicalType.toBaseType(value);
          Object restampedBase = restampValue(base, logicalType.getBaseType());
          return logicalType.toInputType(restampedBase);
        }
      default:
        return value;
    }
  }

  /** Schema helpers for CoGroup output construction. */
  public abstract static class Result {
    private Result() {}

    static Schema getUnexandedOutputSchema(String keyFieldName, JoinInformation joinInformation) {
      Schema.Builder schemaBuilder =
          Schema.builder().addRowField(keyFieldName, joinInformation.keySchema);
      for (Map.Entry<String, Schema> entry : joinInformation.componentSchemas.entrySet()) {
        schemaBuilder.addIterableField(entry.getKey(), FieldType.row(entry.getValue()));
      }
      return schemaBuilder.build();
    }

    static void verifyExpandedArgs(JoinInformation joinInformation, JoinArguments joinArgs) {
      boolean hasSideInput = !joinInformation.sideInputs.isEmpty();
      boolean allMainInputsOptional = true;
      for (int i = 0; i < joinInformation.sortedTags.size(); ++i) {
        if (!joinInformation.sideInputs.containsKey(i)
            && !joinArgs.getOptionalParticipation(joinInformation.sortedTags.get(i))) {
          allMainInputsOptional = false;
        }
      }
      Preconditions.checkArgument(
          !hasSideInput || !allMainInputsOptional,
          "Cannot perform join when all main inputs are optional and there is a side input. "
              + " consider removing the side input.");
    }

    static Schema getExpandedOutputSchema(JoinInformation joinInformation, JoinArguments joinArgs) {
      // Construct the output schema. It contains one field for each input PCollection, of type
      // ROW. If a field has optional participation, then that field will be nullable in the
      // schema.
      Schema.Builder joinedSchemaBuilder = Schema.builder();
      for (Map.Entry<String, Schema> entry : joinInformation.componentSchemas.entrySet()) {
        FieldType fieldType = FieldType.row(entry.getValue());
        if (joinArgs.getOptionalParticipation(entry.getKey())) {
          fieldType = fieldType.withNullable(true);
        }
        joinedSchemaBuilder.addField(entry.getKey(), fieldType);
      }
      return joinedSchemaBuilder.build();
    }
  }

  /**
   * Computes slot probe order prioritizing: required main -> required side -> optional main ->
   * optional side (excluding {@code skipSlot} when {@code >= 0}), so selective misses short-circuit
   * before probing optional inputs or side inputs.
   */
  private static int[] computeProbeOrder(
      int numInputs,
      boolean[] isOptional,
      @Nullable PCollectionView<Map<Row, Iterable<Row>>>[] sideViews,
      int skipSlot) {
    int count = skipSlot >= 0 ? numInputs - 1 : numInputs;
    int[] order = new int[count];
    int pos = 0;
    for (int tier = 0; tier < 4; tier++) {
      boolean wantOptional = tier >= 2;
      boolean wantSide = (tier & 1) == 1;
      for (int i = 0; i < numInputs; i++) {
        if (i == skipSlot) {
          continue;
        }
        if (isOptional[i] == wantOptional && (sideViews[i] != null) == wantSide) {
          order[pos++] = i;
        }
      }
    }
    return order;
  }

  /**
   * Returns an iteration order placing any non-{@link Collection} (lazy/spilled) iterables
   * outermost so they are streamed once rather than re-iterated per parent tuple. Returns {@code
   * baseOrder} directly with zero allocation when all iterables are {@link Collection}s.
   */
  @VisibleForTesting
  static int[] buildIterOrder(int[] baseOrder, Iterable<@Nullable Row>[] iterables) {
    boolean hasLazy = false;
    for (int slot : baseOrder) {
      if (!(iterables[slot] instanceof Collection)) {
        hasLazy = true;
        break;
      }
    }
    if (!hasLazy) {
      return baseOrder;
    }
    int[] reordered = new int[baseOrder.length];
    int pos = 0;
    for (int slot : baseOrder) {
      if (!(iterables[slot] instanceof Collection)) {
        reordered[pos++] = slot;
      }
    }
    for (int slot : baseOrder) {
      if (iterables[slot] instanceof Collection) {
        reordered[pos++] = slot;
      }
    }
    return reordered;
  }

  /**
   * Emits the 2-way Cartesian product of non-empty {@code r0} and {@code r1} with indexed {@link
   * RandomAccess} loops, singleton fast paths, and lazy-outer orientation when one side is a
   * non-{@link Collection} iterable.
   */
  @VisibleForTesting
  static void emit2Way(
      Iterable<@Nullable Row> r0,
      Iterable<@Nullable Row> r1,
      Schema outputSchema,
      OutputReceiver<Row> o) {
    boolean ra0 = r0 instanceof List && r0 instanceof RandomAccess;
    boolean ra1 = r1 instanceof List && r1 instanceof RandomAccess;
    if (ra0 && ra1) {
      List<@Nullable Row> l0 = (List<@Nullable Row>) r0;
      List<@Nullable Row> l1 = (List<@Nullable Row>) r1;
      int n0 = l0.size();
      int n1 = l1.size();
      if (n1 == 1) {
        Row right = l1.get(0);
        for (int i = 0; i < n0; i++) {
          o.output(Row.attachValues(outputSchema, l0.get(i), right));
        }
      } else {
        for (int i = 0; i < n0; i++) {
          Row left = l0.get(i);
          for (int j = 0; j < n1; j++) {
            o.output(Row.attachValues(outputSchema, left, l1.get(j)));
          }
        }
      }
      return;
    }
    if (r0 instanceof Collection && !(r1 instanceof Collection)) {
      // Stream lazy r1 once on the outside and iterate in-memory r0 on the inside.
      if (ra0) {
        List<@Nullable Row> l0 = (List<@Nullable Row>) r0;
        int n0 = l0.size();
        for (Row right : r1) {
          for (int i = 0; i < n0; i++) {
            o.output(Row.attachValues(outputSchema, l0.get(i), right));
          }
        }
      } else {
        for (Row right : r1) {
          for (Row left : r0) {
            o.output(Row.attachValues(outputSchema, left, right));
          }
        }
      }
      return;
    }
    if (r1 instanceof Collection) {
      if (ra1) {
        List<@Nullable Row> l1 = (List<@Nullable Row>) r1;
        int n1 = l1.size();
        for (Row left : r0) {
          for (int j = 0; j < n1; j++) {
            o.output(Row.attachValues(outputSchema, left, l1.get(j)));
          }
        }
      } else {
        for (Row left : r0) {
          for (Row right : r1) {
            o.output(Row.attachValues(outputSchema, left, right));
          }
        }
      }
      return;
    }
    // Both sides are non-Collection (e.g. spilled TagIterable or lazy side-input views). Peel a
    // singleton on r1 or r0 so skewed (N x 1) / (1 x N) keys iterate each side only once.
    Iterator<@Nullable Row> it1 = r1.iterator();
    Row first1 = it1.next();
    if (!it1.hasNext()) {
      for (Row left : r0) {
        o.output(Row.attachValues(outputSchema, left, first1));
      }
      return;
    }
    Iterator<@Nullable Row> it0 = r0.iterator();
    Row first0 = it0.next();
    o.output(Row.attachValues(outputSchema, first0, first1));
    while (it1.hasNext()) {
      o.output(Row.attachValues(outputSchema, first0, it1.next()));
    }
    while (it0.hasNext()) {
      Row left = it0.next();
      for (Row right : r1) {
        o.output(Row.attachValues(outputSchema, left, right));
      }
    }
  }

  /**
   * Recursively emits the Cartesian product over {@code iterOrder[depth..]} into {@code buffer}.
   *
   * <p>Preconditions: {@code iterOrder.length >= 1}; any fixed slot (such as {@code mainIndex} in
   * {@link FusedExpandBroadcastJoin}) is already populated in {@code buffer} and omitted from
   * {@code iterOrder}. {@code buffer.clone()} is required because {@link Row#attachValues} takes
   * ownership of the backing array without copying.
   */
  @VisibleForTesting
  static void emitCrossProduct(
      int depth,
      int[] iterOrder,
      @Nullable Object[] buffer,
      Iterable<@Nullable Row>[] iterables,
      Schema outputSchema,
      OutputReceiver<Row> o) {
    int slot = iterOrder[depth];
    Iterable<@Nullable Row> rows = iterables[slot];
    boolean atBottom = depth == iterOrder.length - 1;
    if (rows instanceof List && rows instanceof RandomAccess) {
      List<@Nullable Row> list = (List<@Nullable Row>) rows;
      for (int i = 0, n = list.size(); i < n; i++) {
        buffer[slot] = list.get(i);
        if (atBottom) {
          o.output(Row.attachValues(outputSchema, buffer.clone()));
        } else {
          emitCrossProduct(depth + 1, iterOrder, buffer, iterables, outputSchema, o);
        }
      }
    } else {
      for (Row row : rows) {
        buffer[slot] = row;
        if (atBottom) {
          o.output(Row.attachValues(outputSchema, buffer.clone()));
        } else {
          emitCrossProduct(depth + 1, iterOrder, buffer, iterables, outputSchema, o);
        }
      }
    }
  }

  /**
   * Per-bundle window-scoped cache of resolved side-input multimaps, shared by {@link
   * ConvertCoGbkResultWithSideInputs} and {@link FusedExpandBroadcastJoin}. Must be {@link
   * #reset()} in {@code @StartBundle} and {@code @FinishBundle}.
   */
  private static final class WindowSideMapCache {
    private @Nullable BoundedWindow cachedWindow;
    private @Nullable Map<Row, Iterable<Row>> cachedSingleMap;
    private @Nullable Map<Row, Iterable<Row>> @Nullable [] cachedSlotMaps;

    void reset() {
      cachedWindow = null;
      cachedSingleMap = null;
      cachedSlotMaps = null;
    }

    Map<Row, Iterable<Row>> getSingle(
        BoundedWindow window,
        PCollectionView<Map<Row, Iterable<Row>>> view,
        DoFn<?, ?>.ProcessContext c) {
      Map<Row, Iterable<Row>> map = cachedSingleMap;
      if (map == null || !sameWindow(cachedWindow, window)) {
        map = c.sideInput(view);
        cachedSingleMap = map;
        cachedWindow = window;
      }
      return map;
    }

    Map<Row, Iterable<Row>> getSlot(
        int slot,
        int numInputs,
        BoundedWindow window,
        PCollectionView<Map<Row, Iterable<Row>>> view,
        DoFn<?, ?>.ProcessContext c) {
      @Nullable Map<Row, Iterable<Row>>[] maps = cachedSlotMaps;
      if (maps == null) {
        @SuppressWarnings({"unchecked", "rawtypes"})
        @Nullable Map<Row, Iterable<Row>>[] allocated = new Map[numInputs];
        cachedSlotMaps = allocated;
        cachedWindow = window;
        maps = allocated;
      } else if (!sameWindow(cachedWindow, window)) {
        Arrays.fill(maps, null);
        cachedWindow = window;
      }
      Map<Row, Iterable<Row>> map = maps[slot];
      if (map == null) {
        map = c.sideInput(view);
        maps[slot] = map;
      }
      return map;
    }
  }

  /**
   * Shared serializable conversion logic for {@link ConvertCoGbkResult} and {@link
   * ConvertCoGbkResultWithSideInputs}. Slot indices match {@link JoinInformation#sortedTags} and
   * {@code outputSchema} field positions (offset {@code +1} for {@link ConvertType#UNEXPANDED}).
   */
  static final class CoGbkConverter implements Serializable {
    final int numInputs;
    private final @Nullable TupleTag<Row>[] mainTags;
    private final @Nullable PCollectionView<Map<Row, Iterable<Row>>>[] sideViews;
    private final boolean[] isOptional;
    private final int[] probeOrder;
    private final Schema outputSchema;
    private final boolean unexpanded;

    enum ConvertType {
      UNEXPANDED,
      EXPANDED
    }

    CoGbkConverter(
        JoinInformation joinInformation,
        JoinArguments joinArgs,
        ConvertType convertType,
        Schema outputSchema) {
      this.numInputs = joinInformation.sortedTags.size();
      this.unexpanded = convertType == ConvertType.UNEXPANDED;
      Preconditions.checkState(
          outputSchema.getFieldCount() == (unexpanded ? numInputs + 1 : numInputs),
          "Output schema field count %s does not match numInputs %s (unexpanded=%s)",
          outputSchema.getFieldCount(),
          numInputs,
          unexpanded);
      Preconditions.checkState(
          unexpanded || numInputs >= 2,
          "Expanded CoGbkConverter requires at least 2 inputs, got %s",
          numInputs);
      @SuppressWarnings({"unchecked", "rawtypes"})
      @Nullable TupleTag<Row>[] tags = new TupleTag[numInputs];
      @SuppressWarnings({"unchecked", "rawtypes"})
      @Nullable PCollectionView<Map<Row, Iterable<Row>>>[] views = new PCollectionView[numInputs];
      this.mainTags = tags;
      this.sideViews = views;
      this.isOptional = unexpanded ? EMPTY_BOOLEANS : new boolean[numInputs];
      for (int i = 0; i < numInputs; i++) {
        PCollectionView<Map<Row, Iterable<Row>>> sideView = joinInformation.sideInputs.get(i);
        TupleTag<Row> mainTag = joinInformation.indexToTupleTag.get(i);
        Preconditions.checkState(
            (sideView != null) ^ (mainTag != null),
            "Slot %s must be backed by exactly one of sideView or mainTag",
            i);
        this.sideViews[i] = sideView;
        this.mainTags[i] = mainTag;
        if (!unexpanded) {
          this.isOptional[i] = joinArgs.getOptionalParticipation(joinInformation.sortedTags.get(i));
        }
      }
      this.probeOrder =
          unexpanded ? EMPTY_INTS : computeProbeOrder(numInputs, isOptional, sideViews, -1);
      this.outputSchema = outputSchema;
    }

    private @Nullable Iterable<@Nullable Row> fetchSlot(
        int slot,
        Row key,
        CoGbkResult coGbk,
        @Nullable WindowSideMapCache sideMapCache,
        @Nullable BoundedWindow window,
        DoFn<KV<Row, CoGbkResult>, Row>.@Nullable ProcessContext c) {
      PCollectionView<Map<Row, Iterable<Row>>> sideView = sideViews[slot];
      if (sideView != null) {
        return checkNotNull(sideMapCache)
            .getSlot(slot, numInputs, checkNotNull(window), sideView, checkNotNull(c))
            .get(key);
      }
      return coGbk.getAll(checkNotNull(mainTags[slot]));
    }

    void process(
        Row key,
        CoGbkResult coGbk,
        @Nullable WindowSideMapCache sideMapCache,
        @Nullable BoundedWindow window,
        DoFn<KV<Row, CoGbkResult>, Row>.@Nullable ProcessContext c,
        OutputReceiver<Row> o) {
      if (unexpanded) {
        processUnexpanded(key, coGbk, sideMapCache, window, c, o);
      } else if (numInputs == 2) {
        processExpanded2Way(key, coGbk, sideMapCache, window, c, o);
      } else {
        processExpandedNWay(key, coGbk, sideMapCache, window, c, o);
      }
    }

    private void processUnexpanded(
        Row key,
        CoGbkResult coGbk,
        @Nullable WindowSideMapCache sideMapCache,
        @Nullable BoundedWindow window,
        DoFn<KV<Row, CoGbkResult>, Row>.@Nullable ProcessContext c,
        OutputReceiver<Row> o) {
      Object[] fields = new Object[numInputs + 1];
      fields[0] = key;
      for (int i = 0; i < numInputs; i++) {
        Iterable<@Nullable Row> rows = fetchSlot(i, key, coGbk, sideMapCache, window, c);
        fields[i + 1] = rows != null ? rows : Collections.emptyList();
      }
      o.output(Row.attachValues(outputSchema, fields));
    }

    private void processExpanded2Way(
        Row key,
        CoGbkResult coGbk,
        @Nullable WindowSideMapCache sideMapCache,
        @Nullable BoundedWindow window,
        DoFn<KV<Row, CoGbkResult>, Row>.@Nullable ProcessContext c,
        OutputReceiver<Row> o) {
      int firstSlot = probeOrder[0];
      int secondSlot = probeOrder[1];
      Iterable<@Nullable Row> rFirst = fetchSlot(firstSlot, key, coGbk, sideMapCache, window, c);
      if (isNullOrEmpty(rFirst)) {
        if (!isOptional[firstSlot]) {
          return;
        }
        rFirst = NULL_LIST;
      }
      Iterable<@Nullable Row> rSecond = fetchSlot(secondSlot, key, coGbk, sideMapCache, window, c);
      if (isNullOrEmpty(rSecond)) {
        if (!isOptional[secondSlot]) {
          return;
        }
        rSecond = NULL_LIST;
      }
      Iterable<@Nullable Row> r0 = firstSlot == 0 ? rFirst : rSecond;
      Iterable<@Nullable Row> r1 = firstSlot == 0 ? rSecond : rFirst;
      emit2Way(r0, r1, outputSchema, o);
    }

    private void processExpandedNWay(
        Row key,
        CoGbkResult coGbk,
        @Nullable WindowSideMapCache sideMapCache,
        @Nullable BoundedWindow window,
        DoFn<KV<Row, CoGbkResult>, Row>.@Nullable ProcessContext c,
        OutputReceiver<Row> o) {
      // Probe the highest-priority (required main/side) slot before allocating iterables[].
      int firstSlot = probeOrder[0];
      Iterable<@Nullable Row> firstRows = fetchSlot(firstSlot, key, coGbk, sideMapCache, window, c);
      if (isNullOrEmpty(firstRows)) {
        if (!isOptional[firstSlot]) {
          return;
        }
        firstRows = NULL_LIST;
      }
      @SuppressWarnings({"unchecked", "rawtypes"})
      Iterable<@Nullable Row>[] iterables = new Iterable[numInputs];
      iterables[firstSlot] = firstRows;
      for (int p = 1; p < probeOrder.length; p++) {
        int slot = probeOrder[p];
        Iterable<@Nullable Row> rows = fetchSlot(slot, key, coGbk, sideMapCache, window, c);
        if (isNullOrEmpty(rows)) {
          if (!isOptional[slot]) {
            return;
          }
          rows = NULL_LIST;
        }
        iterables[slot] = rows;
      }
      int[] iterOrder = buildIterOrder(probeOrder, iterables);
      @Nullable Object[] buffer = new Object[numInputs];
      emitCrossProduct(0, iterOrder, buffer, iterables, outputSchema, o);
    }
  }

  /**
   * {@link CoGbkResult} conversion {@link DoFn} for joins without side inputs. Intentionally omits
   * {@link BoundedWindow} and {@link DoFn.ProcessContext} parameters so runners do not force window
   * explosion on sliding-window joins or wrap per-element contexts.
   */
  static final class ConvertCoGbkResult extends DoFn<KV<Row, CoGbkResult>, Row> {
    private final CoGbkConverter converter;

    ConvertCoGbkResult(CoGbkConverter converter) {
      this.converter = converter;
    }

    @ProcessElement
    public void process(@Element KV<Row, CoGbkResult> element, OutputReceiver<Row> o) {
      converter.process(element.getKey(), element.getValue(), null, null, null, o);
    }
  }

  /**
   * {@link CoGbkResult} conversion {@link DoFn} for mixed main + side-input joins, caching resolved
   * side-input maps per {@link BoundedWindow} for the duration of each bundle.
   */
  static final class ConvertCoGbkResultWithSideInputs extends DoFn<KV<Row, CoGbkResult>, Row> {
    private final CoGbkConverter converter;
    private transient @Nullable WindowSideMapCache sideMapCache;

    ConvertCoGbkResultWithSideInputs(CoGbkConverter converter) {
      this.converter = converter;
    }

    @StartBundle
    public void startBundle() {
      if (sideMapCache != null) {
        sideMapCache.reset();
      }
    }

    @FinishBundle
    public void finishBundle() {
      if (sideMapCache != null) {
        sideMapCache.reset();
      }
    }

    @ProcessElement
    public void process(
        @Element KV<Row, CoGbkResult> element,
        BoundedWindow window,
        ProcessContext c,
        OutputReceiver<Row> o) {
      WindowSideMapCache cache = sideMapCache;
      if (cache == null) {
        cache = new WindowSideMapCache();
        sideMapCache = cache;
      }
      converter.process(element.getKey(), element.getValue(), cache, window, c, o);
    }
  }

  /**
   * Fused single-main-input broadcast join {@link DoFn} that extracts the join key directly from
   * each input element (using {@code @Element T} plus explicit {@code toRowFunction} to avoid
   * {@code DoFnSchemaInformation} overhead) without an extra {@code extractKey} {@code ParDo},
   * {@code KV} allocation, or {@code CoGroupByKey} shuffle.
   *
   * <p>Caches resolved side-input maps per {@link BoundedWindow} across elements in a bundle
   * (cleared in {@code @StartBundle} and {@code @FinishBundle}).
   */
  static final class FusedExpandBroadcastJoin<T> extends DoFn<T, Row> {
    private final int numInputs;
    private final int mainIndex;
    private final Schema keySchema;
    private final boolean restampKey;
    private final RowSelectorContainer keySelectorContainer;
    private final @Nullable SerializableFunction<T, Row> toRowFunction;
    private final @Nullable PCollectionView<Map<Row, Iterable<Row>>>[] sideViews;
    private final boolean[] isOptional;
    private final int[] probeOrder;
    private final Schema outputSchema;
    private transient @Nullable RowSelector keySelector;
    private transient @Nullable WindowSideMapCache sideMapCache;

    FusedExpandBroadcastJoin(
        JoinInformation joinInformation,
        JoinArguments joinArgs,
        Schema mainSchema,
        FieldAccessDescriptor keyFields,
        int mainIndex,
        boolean restampKey,
        @Nullable SerializableFunction<T, Row> toRowFunction,
        Schema outputSchema) {
      this.numInputs = joinInformation.sortedTags.size();
      this.mainIndex = mainIndex;
      Preconditions.checkState(
          numInputs >= 2 && mainIndex >= 0 && mainIndex < numInputs,
          "Invalid FusedExpandBroadcastJoin configuration: numInputs=%s, mainIndex=%s",
          numInputs,
          mainIndex);
      Preconditions.checkState(
          outputSchema.getFieldCount() == numInputs,
          "Output schema field count %s does not match numInputs %s",
          outputSchema.getFieldCount(),
          numInputs);
      this.keySchema = joinInformation.keySchema;
      this.restampKey = restampKey;
      this.keySelectorContainer =
          new RowSelectorContainer(mainSchema, keyFields, this.keySchema, true);
      this.toRowFunction = toRowFunction;
      @SuppressWarnings({"unchecked", "rawtypes"})
      @Nullable PCollectionView<Map<Row, Iterable<Row>>>[] views = new PCollectionView[numInputs];
      this.sideViews = views;
      this.isOptional = new boolean[numInputs];
      for (int i = 0; i < numInputs; i++) {
        String tag = joinInformation.sortedTags.get(i);
        this.isOptional[i] = joinArgs.getOptionalParticipation(tag);
        if (i != mainIndex) {
          PCollectionView<Map<Row, Iterable<Row>>> view = joinInformation.sideInputs.get(i);
          Preconditions.checkState(view != null, "Missing side input view for slot %s", i);
          this.sideViews[i] = view;
        }
      }
      this.probeOrder = computeProbeOrder(numInputs, isOptional, sideViews, mainIndex);
      this.outputSchema = outputSchema;
    }

    @Setup
    public void setup() {
      this.keySelector = keySelectorContainer.getOrCreateSelector();
    }

    @StartBundle
    public void startBundle() {
      if (sideMapCache != null) {
        sideMapCache.reset();
      }
    }

    @FinishBundle
    public void finishBundle() {
      if (sideMapCache != null) {
        sideMapCache.reset();
      }
    }

    private WindowSideMapCache getOrCreateCache() {
      WindowSideMapCache cache = sideMapCache;
      if (cache == null) {
        cache = new WindowSideMapCache();
        sideMapCache = cache;
      }
      return cache;
    }

    @ProcessElement
    public void process(
        @Element T element, BoundedWindow window, ProcessContext c, OutputReceiver<Row> o) {
      Row mainRow = toRowFunction != null ? toRowFunction.apply(element) : (Row) element;
      RowSelector selector = this.keySelector;
      // Defensive lazy fallback if process() is invoked directly outside a runner @Setup lifecycle.
      if (selector == null) {
        selector = keySelectorContainer.getOrCreateSelector();
        this.keySelector = selector;
      }
      Row key = selector.select(mainRow);
      if (restampKey) {
        key = restampRow(key, keySchema);
      }

      if (numInputs == 2) {
        process2Way(mainRow, key, window, c, o);
      } else {
        processNWay(mainRow, key, window, c, o);
      }
    }

    private void process2Way(
        Row mainRow, Row key, BoundedWindow window, ProcessContext c, OutputReceiver<Row> o) {
      int sideIdx = 1 - mainIndex;
      Map<Row, Iterable<Row>> sideMap =
          getOrCreateCache().getSingle(window, checkNotNull(sideViews[sideIdx]), c);
      Iterable<Row> matches = sideMap.get(key);
      if (matches == null) {
        emitOptional2Way(mainRow, sideIdx, o);
        return;
      }
      if (matches instanceof List && matches instanceof RandomAccess) {
        List<Row> list = (List<Row>) matches;
        int n = list.size();
        if (n == 0) {
          emitOptional2Way(mainRow, sideIdx, o);
          return;
        }
        if (mainIndex == 0) {
          for (int i = 0; i < n; i++) {
            o.output(Row.attachValues(outputSchema, mainRow, list.get(i)));
          }
        } else {
          for (int i = 0; i < n; i++) {
            o.output(Row.attachValues(outputSchema, list.get(i), mainRow));
          }
        }
        return;
      }
      // Single iterator pass: avoids redundant isEmpty() iterator creation on lazy side-input
      // views (e.g. MultimapSideInput / IsmMultimapView).
      Iterator<Row> it = matches.iterator();
      if (!it.hasNext()) {
        emitOptional2Way(mainRow, sideIdx, o);
        return;
      }
      if (mainIndex == 0) {
        do {
          o.output(Row.attachValues(outputSchema, mainRow, it.next()));
        } while (it.hasNext());
      } else {
        do {
          o.output(Row.attachValues(outputSchema, it.next(), mainRow));
        } while (it.hasNext());
      }
    }

    private void emitOptional2Way(Row mainRow, int sideIdx, OutputReceiver<Row> o) {
      if (!isOptional[sideIdx]) {
        return;
      }
      if (mainIndex == 0) {
        o.output(Row.attachValues(outputSchema, mainRow, null));
      } else {
        o.output(Row.attachValues(outputSchema, null, mainRow));
      }
    }

    private void processNWay(
        Row mainRow, Row key, BoundedWindow window, ProcessContext c, OutputReceiver<Row> o) {
      WindowSideMapCache cache = getOrCreateCache();
      int firstSlot = probeOrder[0];
      Iterable<@Nullable Row> firstMatches =
          cache
              .getSlot(firstSlot, numInputs, window, checkNotNull(sideViews[firstSlot]), c)
              .get(key);
      if (isNullOrEmpty(firstMatches)) {
        if (!isOptional[firstSlot]) {
          return;
        }
        firstMatches = NULL_LIST;
      }
      @SuppressWarnings({"unchecked", "rawtypes"})
      Iterable<@Nullable Row>[] iterables = new Iterable[numInputs];
      iterables[firstSlot] = firstMatches;
      for (int p = 1; p < probeOrder.length; p++) {
        int slot = probeOrder[p];
        Iterable<@Nullable Row> matches =
            cache.getSlot(slot, numInputs, window, checkNotNull(sideViews[slot]), c).get(key);
        if (isNullOrEmpty(matches)) {
          if (!isOptional[slot]) {
            return;
          }
          matches = NULL_LIST;
        }
        iterables[slot] = matches;
      }
      int[] iterOrder = buildIterOrder(probeOrder, iterables);
      @Nullable Object[] buffer = new Object[numInputs];
      buffer[mainIndex] = mainRow;
      emitCrossProduct(0, iterOrder, buffer, iterables, outputSchema, o);
    }
  }

  private static ParDo.SingleOutput<KV<Row, CoGbkResult>, Row> createCoGbkParDo(
      JoinInformation joinInformation,
      JoinArguments joinArgs,
      ConvertType convertType,
      Schema outputSchema) {
    CoGbkConverter converter =
        new CoGbkConverter(joinInformation, joinArgs, convertType, outputSchema);
    Collection<PCollectionView<Map<Row, Iterable<Row>>>> views =
        joinInformation.sideInputs.values();
    if (views.isEmpty()) {
      return ParDo.of(new ConvertCoGbkResult(converter));
    }
    return ParDo.of(new ConvertCoGbkResultWithSideInputs(converter)).withSideInputs(views);
  }

  /** The implementing PTransform. */
  public static class Impl extends PTransform<PCollectionTuple, PCollection<Row>> {
    private final JoinArguments joinArgs;
    private final String keyFieldName;

    private Impl() {
      this(new JoinArguments(Collections.emptyMap()));
    }

    private Impl(JoinArguments joinArgs) {
      this(joinArgs, "key");
    }

    private Impl(JoinArguments joinArgs, String keyFieldName) {
      this.joinArgs = joinArgs;
      this.keyFieldName = keyFieldName;
    }

    public Impl withKeyField(String keyFieldName) {
      return new Impl(joinArgs, keyFieldName);
    }

    /**
     * Select the following fields for the specified PCollection with the specified join args.
     *
     * <p>Each PCollection in the input must have fields specified for the join key.
     */
    public Impl join(String tag, By clause) {
      if (joinArgs.allInputsJoinArgs != null) {
        throw new IllegalStateException("Cannot set both a global and per-tag fields.");
      }
      return new Impl(joinArgs.with(tag, clause), keyFieldName);
    }

    /** Expand the join into individual rows, similar to SQL joins. */
    public ExpandCrossProduct crossProductJoin() {
      return new ExpandCrossProduct(joinArgs);
    }

    @Override
    public PCollection<Row> expand(PCollectionTuple input) {
      verify(input, joinArgs);

      JoinInformation joinInformation =
          JoinInformation.from(
              input,
              joinArgs::getFieldAccessDescriptor,
              joinArgs::getSideInputSource,
              JoinInformation.BuildMode.CO_GROUP_BY_KEY);

      Schema outputSchema = Result.getUnexandedOutputSchema(keyFieldName, joinInformation);
      return joinInformation
          .keyedPCollectionTuple
          .apply("CoGroupByKey", CoGroupByKey.create())
          .apply(createCoGbkParDo(joinInformation, joinArgs, ConvertType.UNEXPANDED, outputSchema))
          .setRowSchema(outputSchema);
    }
  }

  /** A {@link PTransform} that calculates the cross-product join. */
  public static class ExpandCrossProduct extends PTransform<PCollectionTuple, PCollection<Row>> {
    private final JoinArguments joinArgs;

    ExpandCrossProduct(JoinArguments joinArgs) {
      this.joinArgs = joinArgs;
    }

    /**
     * Select the following fields for the specified PCollection with the specified join args.
     *
     * <p>Each PCollection in the input must have fields specified for the join key.
     */
    public ExpandCrossProduct join(String tag, By clause) {
      if (joinArgs.allInputsJoinArgs != null) {
        throw new IllegalStateException("Cannot set both a global and per-tag fields.");
      }
      return new ExpandCrossProduct(joinArgs.with(tag, clause));
    }

    @Override
    public PCollection<Row> expand(PCollectionTuple input) {
      verify(input, joinArgs);

      JoinInformation joinInformation =
          JoinInformation.from(
              input,
              joinArgs::getFieldAccessDescriptor,
              joinArgs::getSideInputSource,
              JoinInformation.BuildMode.ALLOW_FUSED_BROADCAST);

      Result.verifyExpandedArgs(joinInformation, joinArgs);
      Schema outputSchema = Result.getExpandedOutputSchema(joinInformation, joinArgs);

      PCollection<Row> expanded;
      if (joinInformation.fusedMainInput != null) {
        expanded =
            joinInformation.fusedMainInput.applyExpanded(joinInformation, joinArgs, outputSchema);
      } else {
        expanded =
            joinInformation
                .keyedPCollectionTuple
                .apply("CoGroupByKey", CoGroupByKey.create())
                .apply(
                    createCoGbkParDo(
                        joinInformation, joinArgs, ConvertType.EXPANDED, outputSchema));
      }
      return expanded.setRowSchema(outputSchema);
    }
  }
}
