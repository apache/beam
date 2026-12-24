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
package org.apache.beam.sdk.schemas.utils;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.RandomAccess;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.ListQualifier;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.MapQualifier;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.Qualifier;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Helper methods to select subrows out of rows. */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes"
})
public class SelectHelpers {

  private static Schema union(Iterable<Schema> schemas) {
    Schema.Builder unioned = Schema.builder();
    for (Schema schema : schemas) {
      unioned.addFields(schema.getFields());
    }
    return unioned.build();
  }

  /**
   * Get the output schema resulting from selecting the given {@link FieldAccessDescriptor} from the
   * given schema.
   *
   * <p>Fields are always extracted and then stored in a new Row. For example, consider the
   * following Java POJOs:
   *
   * <pre>{@code
   *  class UserEvent {
   *    String userId;
   *    String eventId;
   *    int eventType;
   *    Location location;
   * }
   * }</pre>
   *
   * <pre>{@code
   * class Location {
   *   double latitude;
   *   double longitude;
   * }
   * }</pre>
   *
   * <p>If selecting just the location field, then the returned schema will wrap that of the
   * singular field being selected; in this case the returned schema will be a Row containing a
   * single Location field. If location.latitude is selected, then the returned Schema will be a Row
   * containing a double latitude field.
   *
   * <p>The same holds true when selecting from lists or maps. For example:
   *
   * <pre>{@code
   * class EventList {
   *   List<UserEvent> events;
   * }
   * }</pre>
   *
   * <p>If selecting events.location.latitude, the returned schema will contain a single array of
   * Row, where that Row contains a single double latitude field; it will not contain an array of
   * double.
   */
  public static Schema getOutputSchema(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor) {
    return getOutputSchemaTrackingNullable(inputSchema, fieldAccessDescriptor, false);
  }

  private static Schema getOutputSchemaTrackingNullable(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor, boolean isNullable) {
    if (fieldAccessDescriptor.getAllFields()
        || (!isNullable
            && !inputSchema.getOptions().hasOptions()
            && isExplicitAllFieldsUnrenamed(inputSchema, fieldAccessDescriptor))) {
      Schema schemaToReturn = inputSchema;
      if (isNullable) {
        // Some parent field in the selector was nullable, so we must mark all of these fields
        // nullable.
        schemaToReturn =
            inputSchema.getFields().stream()
                .map(f -> f.withNullable(true))
                .collect(Schema.toSchema());
      }
      return schemaToReturn;
    }

    List<Schema> schemas = Lists.newArrayList();
    Schema.Builder builder = Schema.builder();
    for (FieldDescriptor fieldDescriptor : fieldAccessDescriptor.getFieldsAccessed()) {
      Field field = inputSchema.getField(fieldDescriptor.getFieldId());
      if (fieldDescriptor.getFieldRename() != null) {
        field = field.withName(fieldDescriptor.getFieldRename());
      }

      // If any parent field is nullable, this one should be as well. So if selecting a.b, the
      // resulting field should
      // be nullable if a is nullable (even if b was not in the original schema).
      if (isNullable) {
        field = field.withNullable(true);
      }
      builder.addField(field);
    }
    schemas.add(builder.build());

    for (Map.Entry<FieldDescriptor, FieldAccessDescriptor> nested :
        fieldAccessDescriptor.getNestedFieldsAccessed().entrySet()) {
      FieldDescriptor fieldDescriptor = nested.getKey();
      FieldAccessDescriptor nestedAccess = nested.getValue();
      Field field = inputSchema.getField(checkNotNull(fieldDescriptor.getFieldId()));
      if (fieldDescriptor.getFieldRename() != null) {
        field = field.withName(fieldDescriptor.getFieldRename());
      }
      Schema outputSchema =
          getOutputSchemaHelper(
              field.getType(),
              nestedAccess,
              fieldDescriptor.getQualifiers(),
              0,
              isNullable || field.getType().getNullable());
      schemas.add(outputSchema);
    }

    return union(schemas);
  }

  private static Schema getOutputSchemaHelper(
      FieldType inputFieldType,
      FieldAccessDescriptor fieldAccessDescriptor,
      List<Qualifier> qualifiers,
      int qualifierPosition,
      boolean isNullable) {
    if (qualifierPosition >= qualifiers.size()) {
      // We have walked through any containers, and are at a row type. Extract the subschema
      // for the row, preserving nullable attributes.
      checkArgument(inputFieldType.getTypeName().isCompositeType());
      return getOutputSchemaTrackingNullable(
          inputFieldType.getRowSchema(), fieldAccessDescriptor, isNullable);
    }

    Qualifier qualifier = qualifiers.get(qualifierPosition);
    Schema.Builder builder = Schema.builder();
    switch (qualifier.getKind()) {
      case LIST:
        checkArgument(qualifier.getList().equals(ListQualifier.ALL));
        FieldType componentType = checkNotNull(inputFieldType.getCollectionElementType());
        Schema outputComponent =
            getOutputSchemaHelper(
                componentType, fieldAccessDescriptor, qualifiers, qualifierPosition + 1, false);
        for (Field field : outputComponent.getFields()) {
          Field newField;
          if (TypeName.ARRAY.equals(inputFieldType.getTypeName())) {
            newField = Field.of(field.getName(), FieldType.array(field.getType()));
          } else {
            checkArgument(TypeName.ITERABLE.equals(inputFieldType.getTypeName()));
            newField = Field.of(field.getName(), FieldType.iterable(field.getType()));
          }
          builder.addField(newField.withNullable(isNullable));
        }
        return builder.build();
      case MAP:
        checkArgument(qualifier.getMap().equals(MapQualifier.ALL));
        FieldType keyType = checkNotNull(inputFieldType.getMapKeyType());
        FieldType valueType = checkNotNull(inputFieldType.getMapValueType());
        Schema outputValueSchema =
            getOutputSchemaHelper(
                valueType, fieldAccessDescriptor, qualifiers, qualifierPosition + 1, false);
        for (Field field : outputValueSchema.getFields()) {
          Field newField = Field.of(field.getName(), FieldType.map(keyType, field.getType()));
          builder.addField(newField.withNullable(isNullable));
        }
        return builder.build();
      default:
        throw new RuntimeException("unexpected");
    }
  }

  public static RowSelector getRowSelectorOptimized(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor) {
    return SelectByteBuddyHelpers.getRowSelector(inputSchema, fieldAccessDescriptor);
  }

  /**
   * Returns an optimized {@link RowSelector} attaching the caller-provided {@code outputSchema}.
   *
   * <p>Precondition: {@code outputSchema} must have the same field count and field types as {@link
   * #getOutputSchema(Schema, FieldAccessDescriptor)} (e.g. from {@code Select.withOutputSchema});
   * values are attached via {@link Row#attachValues} without per-row re-validation.
   */
  @Internal
  public static RowSelector getRowSelectorOptimized(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor, Schema outputSchema) {
    return SelectByteBuddyHelpers.getRowSelector(inputSchema, fieldAccessDescriptor, outputSchema);
  }

  public static RowSelector getRowSelector(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor) {
    Schema outputSchema = getOutputSchema(inputSchema, fieldAccessDescriptor);
    return getRowSelector(inputSchema, fieldAccessDescriptor, outputSchema);
  }

  /**
   * Returns a precompiled loop-based {@link RowSelector} attaching {@code outputSchema}.
   *
   * <p>Precondition: {@code outputSchema} must match the field count and field types of {@link
   * #getOutputSchema(Schema, FieldAccessDescriptor)}.
   */
  @Internal
  public static RowSelector getRowSelector(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor, Schema outputSchema) {
    return RowSelectPlan.compile(inputSchema, fieldAccessDescriptor, outputSchema);
  }

  /**
   * Returns whether two schemas are structurally equal and carry the same UUID (including both
   * {@code null}).
   */
  @SuppressWarnings("ReferenceEquality")
  static boolean schemaAndUuidEquals(Schema a, Schema b) {
    return a == b || (a.equals(b) && Objects.equals(a.getUUID(), b.getUUID()));
  }

  /**
   * Returns whether {@code descriptor} explicitly selects every top-level field of {@code
   * inputSchema} in exact index order {@code 0..N-1} with no nested selections. Direct {@code
   * fieldsAccessed} entries may carry {@code LIST(ALL)}/{@code MAP(ALL)} qualifiers attached by
   * {@link FieldAccessDescriptor#resolve(Schema)} for container-typed fields; those qualifiers do
   * not alter direct field extraction.
   */
  static boolean isExplicitAllFields(Schema inputSchema, FieldAccessDescriptor descriptor) {
    if (descriptor.getAllFields() || !descriptor.getNestedFieldsAccessed().isEmpty()) {
      return false;
    }
    Collection<FieldDescriptor> fields = descriptor.getFieldsAccessed();
    int n = inputSchema.getFieldCount();
    if (fields.size() != n) {
      return false;
    }
    int idx = 0;
    for (FieldDescriptor fd : fields) {
      if (!Integer.valueOf(idx).equals(fd.getFieldId())) {
        return false;
      }
      idx++;
    }
    return true;
  }

  private static boolean isExplicitAllFieldsUnrenamed(
      Schema inputSchema, FieldAccessDescriptor descriptor) {
    if (!isExplicitAllFields(inputSchema, descriptor)) {
      return false;
    }
    int idx = 0;
    for (FieldDescriptor fd : descriptor.getFieldsAccessed()) {
      String rename = fd.getFieldRename();
      if (rename != null && !rename.equals(inputSchema.getField(idx).getName())) {
        return false;
      }
      idx++;
    }
    return true;
  }

  /**
   * Returns {@code row} directly when {@code allowDirectReturn} is enabled and {@code row} is a
   * {@link RowWithStorage} whose runtime schema matches {@code outputSchema}'s UUID; otherwise
   * rewraps/materializes it under {@code outputSchema}.
   */
  @SuppressWarnings("ReferenceEquality")
  static Row returnOrRewrap(Row row, Schema outputSchema, boolean allowDirectReturn) {
    if (allowDirectReturn
        && row instanceof RowWithStorage
        && (row.getSchema() == outputSchema
            || Objects.equals(row.getSchema().getUUID(), outputSchema.getUUID()))) {
      return row;
    }
    return rewrapRow(row, outputSchema);
  }

  public static class RowSelectorContainer implements RowSelector, Serializable {
    // Plain transient cache: every RowSelector implementation holds only final fields (JLS §17.5
    // safe publication), avoiding a per-element volatile barrier on ARM64 / x86-64.
    private transient @Nullable RowSelector rowSelector;
    private final Schema inputSchema;
    private final FieldAccessDescriptor fieldAccessDescriptor;
    private final @Nullable Schema outputSchema;
    private final boolean optimized;

    public RowSelectorContainer(
        Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor, boolean optimized) {
      this(inputSchema, fieldAccessDescriptor, null, optimized);
    }

    /**
     * Creates a serializable selector container with an explicit {@code outputSchema}.
     *
     * <p>Precondition: if non-null, {@code outputSchema} must match the field count and types of
     * {@link #getOutputSchema(Schema, FieldAccessDescriptor)}.
     */
    @Internal
    public RowSelectorContainer(
        Schema inputSchema,
        FieldAccessDescriptor fieldAccessDescriptor,
        @Nullable Schema outputSchema,
        boolean optimized) {
      this.inputSchema = inputSchema;
      this.fieldAccessDescriptor = fieldAccessDescriptor;
      this.outputSchema = outputSchema;
      this.optimized = optimized;
    }

    /** Returns the cached {@link RowSelector}, initializing it lazily if needed. */
    @Internal
    public RowSelector getOrCreateSelector() {
      RowSelector selector = this.rowSelector;
      if (selector == null) {
        if (outputSchema != null) {
          selector =
              optimized
                  ? getRowSelectorOptimized(inputSchema, fieldAccessDescriptor, outputSchema)
                  : getRowSelector(inputSchema, fieldAccessDescriptor, outputSchema);
        } else {
          selector =
              optimized
                  ? getRowSelectorOptimized(inputSchema, fieldAccessDescriptor)
                  : getRowSelector(inputSchema, fieldAccessDescriptor);
        }
        this.rowSelector = selector;
      }
      return selector;
    }

    @Override
    public Row select(Row input) {
      return getOrCreateSelector().select(input);
    }
  }

  /**
   * Rewraps {@code input} under {@code outputSchema}. When {@code input} is a {@link
   * RowWithStorage} with a matching backing array length (excluding empty {@code
   * Row.withSchema(s).build()} rows whose raw array length is 0), reuses the immutable backing
   * array zero-copy. Otherwise materializes values via {@link Row#getValue(int)} so {@code
   * RowWithGetters} returns converted {@link Row}/collection values rather than raw POJOs.
   */
  static Row rewrapRow(Row input, Schema outputSchema) {
    int n = outputSchema.getFieldCount();
    if (input instanceof RowWithStorage) {
      @Nullable Object[] raw = ((RowWithStorage) input).getRawArray();
      if (raw.length == n) {
        return Row.attachValues(outputSchema, raw);
      }
    }
    @Nullable Object[] values = new Object[n];
    for (int i = 0; i < n; i++) {
      values[i] = input.getValue(i);
    }
    return Row.attachValues(outputSchema, values);
  }

  /** Peels all {@code qualifiers} from {@code inputType} starting at {@code qualifierPosition}. */
  static FieldType peelQualifiers(
      FieldType inputType, List<Qualifier> qualifiers, int qualifierPosition) {
    FieldType type = inputType;
    for (int i = qualifierPosition; i < qualifiers.size(); i++) {
      Qualifier q = qualifiers.get(i);
      switch (q.getKind()) {
        case LIST:
          type = checkNotNull(type.getCollectionElementType());
          break;
        case MAP:
          type = checkNotNull(type.getMapValueType());
          break;
        default:
          throw new RuntimeException("Unexpected type " + q.getKind());
      }
    }
    return type;
  }

  /**
   * Precompiled loop-based {@link RowSelector} plan writing directly into a single {@code Object[]}
   * without per-row Stream, {@link ArrayList}, or repeated schema-traversal overhead.
   */
  private static final class RowSelectPlan implements RowSelector {
    private static final class NestedStep {
      final int fieldId;
      final Qualifier.Kind[] qualifiers;
      final int nestedFieldCount;
      final RowSelectPlan childPlan;

      NestedStep(
          int fieldId, Qualifier.Kind[] qualifiers, int nestedFieldCount, RowSelectPlan childPlan) {
        this.fieldId = fieldId;
        this.qualifiers = qualifiers;
        this.nestedFieldCount = nestedFieldCount;
        this.childPlan = childPlan;
      }
    }

    private final @Nullable Schema outputSchema;
    private final @Nullable Row nullRow;
    private final boolean schemaMatches;
    private final boolean allFields;
    private final int inputFieldCount;
    private final int outputFieldCount;
    private final int[] directFieldIds;
    private final NestedStep[] nestedSteps;

    private RowSelectPlan(
        @Nullable Schema outputSchema,
        boolean schemaMatches,
        boolean allFields,
        int inputFieldCount,
        int outputFieldCount,
        int[] directFieldIds,
        NestedStep[] nestedSteps) {
      this.outputSchema = outputSchema;
      this.nullRow =
          outputSchema != null
              ? Row.attachValues(outputSchema, new Object[outputFieldCount])
              : null;
      this.schemaMatches = schemaMatches;
      this.allFields = allFields;
      this.inputFieldCount = inputFieldCount;
      this.outputFieldCount = outputFieldCount;
      this.directFieldIds = directFieldIds;
      this.nestedSteps = nestedSteps;
    }

    static RowSelectPlan compile(
        Schema inputSchema, FieldAccessDescriptor descriptor, Schema outputSchema) {
      boolean allFields = descriptor.getAllFields() || isExplicitAllFields(inputSchema, descriptor);
      boolean schemaMatches = allFields && schemaAndUuidEquals(inputSchema, outputSchema);
      return compileInternal(inputSchema, descriptor, outputSchema, schemaMatches);
    }

    private static RowSelectPlan compileInternal(
        Schema inputSchema,
        FieldAccessDescriptor descriptor,
        @Nullable Schema outputSchema,
        boolean schemaMatches) {
      int inputFieldCount = inputSchema.getFieldCount();
      if (descriptor.getAllFields() || isExplicitAllFields(inputSchema, descriptor)) {
        return new RowSelectPlan(
            outputSchema,
            schemaMatches,
            true,
            inputFieldCount,
            inputFieldCount,
            new int[0],
            new NestedStep[0]);
      }
      Collection<FieldDescriptor> directFields = descriptor.getFieldsAccessed();
      int[] directFieldIds = new int[directFields.size()];
      int idx = 0;
      for (FieldDescriptor fd : directFields) {
        directFieldIds[idx++] = fd.getFieldId();
      }
      Map<FieldDescriptor, FieldAccessDescriptor> nestedMap = descriptor.getNestedFieldsAccessed();
      NestedStep[] nestedSteps = new NestedStep[nestedMap.size()];
      int totalOut = directFieldIds.length;
      int nIdx = 0;
      for (Map.Entry<FieldDescriptor, FieldAccessDescriptor> entry : nestedMap.entrySet()) {
        FieldDescriptor fd = entry.getKey();
        FieldAccessDescriptor childDesc = entry.getValue();
        FieldType fieldType = inputSchema.getField(fd.getFieldId()).getType();
        List<Qualifier> qList = fd.getQualifiers();
        Qualifier.Kind[] qualifiers = new Qualifier.Kind[qList.size()];
        for (int i = 0; i < qList.size(); i++) {
          qualifiers[i] = qList.get(i).getKind();
        }
        FieldType leafType = peelQualifiers(fieldType, qList, 0);
        RowSelectPlan childPlan =
            compileInternal(checkNotNull(leafType.getRowSchema()), childDesc, null, false);
        nestedSteps[nIdx++] =
            new NestedStep(fd.getFieldId(), qualifiers, childPlan.outputFieldCount, childPlan);
        totalOut += childPlan.outputFieldCount;
      }
      return new RowSelectPlan(
          outputSchema,
          schemaMatches,
          false,
          inputFieldCount,
          totalOut,
          directFieldIds,
          nestedSteps);
    }

    @Override
    public Row select(Row input) {
      if (input == null || outputFieldCount == 0) {
        return checkNotNull(nullRow);
      }
      Schema outSchema = checkNotNull(outputSchema);
      if (allFields) {
        return returnOrRewrap(input, outSchema, schemaMatches);
      }
      @Nullable Object[] out = new Object[outputFieldCount];
      selectIntoArray(input, out, 0, false);
      return Row.attachValues(outSchema, out);
    }

    private int selectIntoArray(
        @Nullable Row input, @Nullable Object[] out, int offset, boolean reused) {
      if (input == null) {
        if (reused) {
          Arrays.fill(out, offset, offset + outputFieldCount, null);
        }
        return offset + outputFieldCount;
      }
      if (allFields) {
        if (input instanceof RowWithStorage) {
          @Nullable Object[] raw = ((RowWithStorage) input).getRawArray();
          if (raw.length == inputFieldCount) {
            System.arraycopy(raw, 0, out, offset, inputFieldCount);
            return offset + inputFieldCount;
          }
        }
        // RowWithStorage short array or RowWithGetters: always read via getValue(i) so
        // RowWithGetters converts nested rows/collections rather than returning getRaw() POJOs.
        for (int i = 0; i < inputFieldCount; i++) {
          out[offset + i] = input.getValue(i);
        }
        return offset + inputFieldCount;
      }

      @Nullable Object[] raw = null;
      if (input instanceof RowWithStorage) {
        @Nullable Object[] candidate = ((RowWithStorage) input).getRawArray();
        if (candidate.length == inputFieldCount) {
          raw = candidate;
        }
      }
      for (int id : directFieldIds) {
        out[offset++] = raw != null ? raw[id] : input.getValue(id);
      }
      for (NestedStep step : nestedSteps) {
        Object nestedVal = raw != null ? raw[step.fieldId] : input.getValue(step.fieldId);
        offset = selectWithQualifiers(step, 0, nestedVal, out, offset, reused);
      }
      return offset;
    }

    /**
     * Distributes selected nested fields across container qualifiers: selecting {@code K} fields
     * under a list or map produces {@code K} separate output lists/maps (one per selected leaf
     * field), preserving {@code null} elements and {@code null} map values.
     */
    @SuppressWarnings("unchecked")
    private int selectWithQualifiers(
        NestedStep step,
        int qualifierPos,
        @Nullable Object value,
        @Nullable Object[] out,
        int offset,
        boolean reused) {
      if (qualifierPos >= step.qualifiers.length) {
        return step.childPlan.selectIntoArray((Row) value, out, offset, reused);
      }
      int k = step.nestedFieldCount;
      if (value == null) {
        if (reused) {
          Arrays.fill(out, offset, offset + k, null);
        }
        return offset + k;
      }
      Qualifier.Kind kind = step.qualifiers[qualifierPos];
      switch (kind) {
        case LIST:
          return selectList(step, qualifierPos, (Iterable<Object>) value, out, offset, k);
        case MAP:
          return selectMap(step, qualifierPos, (Map<Object, Object>) value, out, offset, k);
        default:
          throw new RuntimeException("Unexpected type " + kind);
      }
    }

    @SuppressWarnings("unchecked")
    private int selectList(
        NestedStep step,
        int qualifierPos,
        Iterable<Object> iterable,
        @Nullable Object[] out,
        int offset,
        int k) {
      boolean isCollection = iterable instanceof Collection;
      int size = isCollection ? ((Collection<?>) iterable).size() : 0;
      if (isCollection && size == 0) {
        Arrays.fill(out, offset, offset + k, Collections.emptyList());
        return offset + k;
      }
      boolean isRandomAccessList = iterable instanceof List && iterable instanceof RandomAccess;
      if (k == 1) {
        ArrayList<Object> singleList = isCollection ? new ArrayList<>(size) : new ArrayList<>();
        @Nullable Object[] singleScratch = new Object[1];
        if (isRandomAccessList) {
          List<Object> list = (List<Object>) iterable;
          for (int i = 0; i < size; i++) {
            selectWithQualifiers(step, qualifierPos + 1, list.get(i), singleScratch, 0, true);
            singleList.add(singleScratch[0]);
          }
        } else {
          for (Object elem : iterable) {
            selectWithQualifiers(step, qualifierPos + 1, elem, singleScratch, 0, true);
            singleList.add(singleScratch[0]);
          }
        }
        out[offset] = singleList;
        return offset + 1;
      }
      ArrayList<Object>[] selectedLists = new ArrayList[k];
      for (int i = 0; i < k; i++) {
        selectedLists[i] = isCollection ? new ArrayList<>(size) : new ArrayList<>();
      }
      @Nullable Object[] scratch = new Object[k];
      if (isRandomAccessList) {
        List<Object> list = (List<Object>) iterable;
        for (int idx = 0; idx < size; idx++) {
          selectWithQualifiers(step, qualifierPos + 1, list.get(idx), scratch, 0, true);
          for (int i = 0; i < k; i++) {
            selectedLists[i].add(scratch[i]);
          }
        }
      } else {
        for (Object elem : iterable) {
          selectWithQualifiers(step, qualifierPos + 1, elem, scratch, 0, true);
          for (int i = 0; i < k; i++) {
            selectedLists[i].add(scratch[i]);
          }
        }
      }
      System.arraycopy(selectedLists, 0, out, offset, k);
      return offset + k;
    }

    @SuppressWarnings("unchecked")
    private int selectMap(
        NestedStep step,
        int qualifierPos,
        Map<Object, Object> map,
        @Nullable Object[] out,
        int offset,
        int k) {
      if (map.isEmpty()) {
        Arrays.fill(out, offset, offset + k, Collections.emptyMap());
        return offset + k;
      }
      if (k == 1) {
        HashMap<Object, Object> singleMap = Maps.newHashMapWithExpectedSize(map.size());
        @Nullable Object[] singleScratch = new Object[1];
        for (Map.Entry<Object, Object> entry : map.entrySet()) {
          selectWithQualifiers(step, qualifierPos + 1, entry.getValue(), singleScratch, 0, true);
          singleMap.put(entry.getKey(), singleScratch[0]);
        }
        out[offset] = singleMap;
        return offset + 1;
      }
      HashMap<Object, Object>[] selectedMaps = new HashMap[k];
      for (int i = 0; i < k; i++) {
        selectedMaps[i] = Maps.newHashMapWithExpectedSize(map.size());
      }
      @Nullable Object[] scratch = new Object[k];
      for (Map.Entry<Object, Object> entry : map.entrySet()) {
        selectWithQualifiers(step, qualifierPos + 1, entry.getValue(), scratch, 0, true);
        Object key = entry.getKey();
        for (int i = 0; i < k; i++) {
          selectedMaps[i].put(key, scratch[i]);
        }
      }
      System.arraycopy(selectedMaps, 0, out, offset, k);
      return offset + k;
    }
  }

  /**
   * This policy keeps all levels of a name. Every field name in the path to a given field is
   * concated with _ characters.
   */
  public static final SerializableFunction<List<String>, String> CONCAT_FIELD_NAMES =
      l -> {
        return String.join("_", l);
      };

  /**
   * This policy keeps the raw nested field name. If two differently-nested fields have the same
   * name, flattening will fail with this policy.
   */
  public static final SerializableFunction<List<String>, String> KEEP_NESTED_NAME =
      l -> {
        return l.get(l.size() - 1);
      };

  public static FieldAccessDescriptor allLeavesDescriptor(
      Schema schema, SerializableFunction<List<String>, String> nameFn) {
    List<String> nameComponents = Lists.newArrayList();
    Map<String, String> fieldsSelected = Maps.newLinkedHashMap();
    allLeafFields(schema, nameComponents, nameFn, fieldsSelected);
    return FieldAccessDescriptor.withFieldNamesAs(fieldsSelected).resolve(schema);
  }

  private static void allLeafFields(
      Schema schema,
      List<String> nameComponents,
      SerializableFunction<List<String>, String> nameFn,
      Map<String, String> fieldsSelected) {
    for (Field field : schema.getFields()) {
      nameComponents.add(field.getName());

      FieldType fieldType = field.getType();
      FieldType collectionElementType = fieldType.getCollectionElementType();

      if (fieldType.getTypeName().isCompositeType()) {
        allLeafFields(fieldType.getRowSchema(), nameComponents, nameFn, fieldsSelected);
      } else if (collectionElementType != null
          && collectionElementType.getTypeName().isCompositeType()) {
        allLeafFields(collectionElementType.getRowSchema(), nameComponents, nameFn, fieldsSelected);
      } else {
        String newName = nameFn.apply(nameComponents);
        fieldsSelected.put(String.join(".", nameComponents), newName);
      }
      nameComponents.remove(nameComponents.size() - 1);
    }
  }
}
