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

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.beam.sdk.util.ByteBuddyUtils.getClassLoadingStrategy;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.asm.AsmVisitorWrapper;
import net.bytebuddy.description.method.MethodDescription;
import net.bytebuddy.description.modifier.FieldManifestation;
import net.bytebuddy.description.modifier.Visibility;
import net.bytebuddy.description.type.TypeDescription.ForLoadedType;
import net.bytebuddy.description.type.TypeDescription.Generic;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.scaffold.InstrumentedType;
import net.bytebuddy.implementation.Implementation;
import net.bytebuddy.implementation.Implementation.Context;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender;
import net.bytebuddy.implementation.bytecode.Duplication;
import net.bytebuddy.implementation.bytecode.Removal;
import net.bytebuddy.implementation.bytecode.StackManipulation;
import net.bytebuddy.implementation.bytecode.StackSize;
import net.bytebuddy.implementation.bytecode.assign.TypeCasting;
import net.bytebuddy.implementation.bytecode.collection.ArrayAccess;
import net.bytebuddy.implementation.bytecode.constant.IntegerConstant;
import net.bytebuddy.implementation.bytecode.member.FieldAccess;
import net.bytebuddy.implementation.bytecode.member.MethodInvocation;
import net.bytebuddy.implementation.bytecode.member.MethodReturn;
import net.bytebuddy.implementation.bytecode.member.MethodVariableAccess;
import net.bytebuddy.jar.asm.ClassWriter;
import net.bytebuddy.jar.asm.Label;
import net.bytebuddy.jar.asm.MethodVisitor;
import net.bytebuddy.jar.asm.Opcodes;
import net.bytebuddy.matcher.ElementMatchers;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.Qualifier;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaUtils;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.checkerframework.checker.nullness.qual.Nullable;

@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
class SelectByteBuddyHelpers {
  private static final ByteBuddy BYTE_BUDDY = new ByteBuddy();
  private static final String SELECT_SCHEMA_FIELD_NAME = "OUTPUTSCHEMA";

  /**
   * Maximum estimated bytecode size (bytes) of a generated {@code select()} method before falling
   * back to loop-based selection to stay well below HotSpot C2's default 8KB {@code
   * HugeMethodLimit} and JVM 64KB bytecode limit.
   */
  private static final int MAX_ESTIMATED_BYTECODE_BYTES = 6000;

  // Conservative per-construct bytecode size estimates (including wide local index overhead > 255).
  private static final int FIELD_SELECT_BYTES = 24;
  private static final int NESTED_HOP_BYTES = 48;
  private static final int LIST_QUALIFIER_FIXED_BYTES = 120;
  private static final int LIST_QUALIFIER_PER_FIELD_BYTES = 44;
  private static final int MAP_QUALIFIER_FIXED_BYTES = 140;
  private static final int MAP_QUALIFIER_PER_FIELD_BYTES = 52;

  private static final int MAX_GENERATED_SELECTOR_CLASSES = 512;

  private static final ForLoadedType ROW_LOADED_TYPE = new ForLoadedType(Row.class);
  private static final ForLoadedType ARRAY_LIST_TYPE = new ForLoadedType(ArrayList.class);
  private static final ForLoadedType HASH_MAP_TYPE = new ForLoadedType(HashMap.class);
  private static final ForLoadedType MAP_LOADED_TYPE = new ForLoadedType(Map.class);
  private static final ForLoadedType MAPENTRY_LOADED_TYPE = new ForLoadedType(Map.Entry.class);
  private static final ForLoadedType ITERABLE_LOADED_TYPE = new ForLoadedType(Iterable.class);
  private static final ForLoadedType ITERATOR_LOADED_TYPE = new ForLoadedType(Iterator.class);
  private static final ForLoadedType SELF_LOADED_TYPE =
      new ForLoadedType(SelectByteBuddyHelpers.class);

  private static final MethodDescription ROW_GET_VALUE =
      ROW_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("getValue").and(ElementMatchers.takesArguments(int.class)))
          .getOnly();

  private static final MethodDescription ROW_ATTACH_VALUES =
      ROW_LOADED_TYPE
          .getDeclaredMethods()
          .filter(
              ElementMatchers.named("attachValues")
                  .and(ElementMatchers.takesArguments(Schema.class, Object[].class)))
          .getOnly();

  private static final MethodDescription ARRAY_LIST_ADD =
      ARRAY_LIST_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("add").and(ElementMatchers.takesArguments(Object.class)))
          .getOnly();

  private static final MethodDescription HASH_MAP_PUT =
      HASH_MAP_TYPE
          .getDeclaredMethods()
          .filter(
              ElementMatchers.named("put")
                  .and(ElementMatchers.takesArguments(Object.class, Object.class)))
          .getOnly();

  private static final MethodDescription MAP_IS_EMPTY =
      MAP_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("isEmpty").and(ElementMatchers.takesArguments(0)))
          .getOnly();

  private static final MethodDescription MAP_ENTRYSET =
      MAP_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("entrySet")).getOnly();

  private static final MethodDescription ITERABLE_ITERATOR =
      ITERABLE_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("iterator")).getOnly();

  private static final MethodDescription ITERATOR_HASNEXT =
      ITERATOR_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("hasNext")).getOnly();

  private static final MethodDescription ITERATOR_NEXT =
      ITERATOR_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("next")).getOnly();

  private static final MethodDescription MAPENTRY_GETKEY =
      MAPENTRY_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("getKey")).getOnly();

  private static final MethodDescription MAPENTRY_GETVALUE =
      MAPENTRY_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("getValue")).getOnly();

  private static final MethodDescription IS_EMPTY_ITERABLE =
      SELF_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("isEmptyIterable"))
          .getOnly();

  private static final MethodDescription NEW_LIST_FOR_ITERABLE =
      SELF_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("newListForIterable"))
          .getOnly();

  private static final MethodDescription NEW_MAP_FOR_MAP =
      SELF_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("newHashMapForMap"))
          .getOnly();

  private static final MethodDescription CLEAR_RANGE =
      SELF_LOADED_TYPE.getDeclaredMethods().filter(ElementMatchers.named("clearRange")).getOnly();

  private static final MethodDescription FILL_EMPTY_LISTS =
      SELF_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("fillEmptyLists"))
          .getOnly();

  private static final MethodDescription FILL_EMPTY_MAPS =
      SELF_LOADED_TYPE
          .getDeclaredMethods()
          .filter(ElementMatchers.named("fillEmptyMaps"))
          .getOnly();

  /**
   * Bytecode helper: returns {@code true} iff {@code iterable} is an empty {@link Collection}.
   * Non-{@link Collection} iterables return {@code false} so single-pass iterables are never
   * iterated twice.
   */
  static boolean isEmptyIterable(Iterable<?> iterable) {
    return iterable instanceof Collection && ((Collection<?>) iterable).isEmpty();
  }

  /** Bytecode helper: allocates an {@link ArrayList} pre-sized to match the input iterable. */
  static ArrayList<Object> newListForIterable(Iterable<?> iterable) {
    return iterable instanceof Collection
        ? new ArrayList<>(((Collection<?>) iterable).size())
        : new ArrayList<>();
  }

  /** Bytecode helper: allocates a {@link HashMap} pre-sized to match the input map. */
  static HashMap<Object, Object> newHashMapForMap(Map<?, ?> map) {
    return Maps.newHashMapWithExpectedSize(map.size());
  }

  /** Bytecode helper: clears a slice of a reused scratch array when a sub-row/container is null. */
  static void clearRange(Object[] array, int fromIndex, int toIndex) {
    Arrays.fill(array, fromIndex, toIndex, null);
  }

  /** Bytecode helper: fills {@code [fromIndex, toIndex)} with {@link Collections#emptyList()}. */
  static void fillEmptyLists(Object[] array, int fromIndex, int toIndex) {
    Arrays.fill(array, fromIndex, toIndex, Collections.emptyList());
  }

  /** Bytecode helper: fills {@code [fromIndex, toIndex)} with {@link Collections#emptyMap()}. */
  static void fillEmptyMaps(Object[] array, int fromIndex, int toIndex) {
    Arrays.fill(array, fromIndex, toIndex, Collections.emptyMap());
  }

  /**
   * Schema-free structural cache key capturing the exact bytecode shape of a nested/container
   * {@link RowSelector} (field indices, field counts, and qualifier kinds in exact output order).
   * Retains zero {@link Schema}, {@link FieldAccessDescriptor}, or user {@link ClassLoader}
   * references and deduplicates identical shapes across renamed or distinct schemas.
   */
  private static final class SelectorShapeKey {
    private static final int[] EMPTY_INTS = new int[0];
    private static final NestedShape[] EMPTY_NESTED = new NestedShape[0];

    static final class NestedShape {
      final int fieldId;
      final Qualifier.Kind[] qualifiers;
      final SelectorShapeKey child;
      final int hash;

      NestedShape(int fieldId, Qualifier.Kind[] qualifiers, SelectorShapeKey child) {
        this.fieldId = fieldId;
        this.qualifiers = qualifiers;
        this.child = child;
        int h = fieldId;
        h = 31 * h + Arrays.hashCode(qualifiers);
        h = 31 * h + child.hash;
        this.hash = h;
      }

      @Override
      public int hashCode() {
        return hash;
      }

      @Override
      public boolean equals(@Nullable Object o) {
        if (this == o) {
          return true;
        }
        if (!(o instanceof NestedShape)) {
          return false;
        }
        NestedShape that = (NestedShape) o;
        return fieldId == that.fieldId
            && Arrays.equals(qualifiers, that.qualifiers)
            && child.equals(that.child);
      }
    }

    final boolean allFields;
    final int inputFieldCount;
    final int outputFieldCount;
    final int[] directFieldIds;
    final NestedShape[] nestedShapes;
    final int hash;

    private SelectorShapeKey(
        boolean allFields,
        int inputFieldCount,
        int outputFieldCount,
        int[] directFieldIds,
        NestedShape[] nestedShapes) {
      this.allFields = allFields;
      this.inputFieldCount = inputFieldCount;
      this.outputFieldCount = outputFieldCount;
      this.directFieldIds = directFieldIds;
      this.nestedShapes = nestedShapes;
      int h = Boolean.hashCode(allFields);
      h = 31 * h + inputFieldCount;
      h = 31 * h + outputFieldCount;
      h = 31 * h + Arrays.hashCode(directFieldIds);
      h = 31 * h + Arrays.hashCode(nestedShapes);
      this.hash = h;
    }

    static SelectorShapeKey from(Schema inputSchema, FieldAccessDescriptor descriptor) {
      if (descriptor.getAllFields() || SelectHelpers.isExplicitAllFields(inputSchema, descriptor)) {
        int n = inputSchema.getFieldCount();
        return new SelectorShapeKey(true, n, n, EMPTY_INTS, EMPTY_NESTED);
      }
      Collection<FieldDescriptor> directFields = descriptor.getFieldsAccessed();
      int[] directFieldIds = directFields.isEmpty() ? EMPTY_INTS : new int[directFields.size()];
      int idx = 0;
      for (FieldDescriptor fd : directFields) {
        directFieldIds[idx++] = fd.getFieldId();
      }
      Map<FieldDescriptor, FieldAccessDescriptor> nestedMap = descriptor.getNestedFieldsAccessed();
      NestedShape[] nestedShapes =
          nestedMap.isEmpty() ? EMPTY_NESTED : new NestedShape[nestedMap.size()];
      int totalOut = directFieldIds.length;
      int nIdx = 0;
      for (Map.Entry<FieldDescriptor, FieldAccessDescriptor> entry : nestedMap.entrySet()) {
        FieldDescriptor fd = entry.getKey();
        FieldType fieldType = inputSchema.getField(fd.getFieldId()).getType();
        List<Qualifier> qList = fd.getQualifiers();
        Qualifier.Kind[] qualifiers = new Qualifier.Kind[qList.size()];
        for (int i = 0; i < qList.size(); i++) {
          qualifiers[i] = qList.get(i).getKind();
        }
        FieldType leafType = SelectHelpers.peelQualifiers(fieldType, qList, 0);
        SelectorShapeKey child = from(checkNotNull(leafType.getRowSchema()), entry.getValue());
        nestedShapes[nIdx++] = new NestedShape(fd.getFieldId(), qualifiers, child);
        totalOut += child.outputFieldCount;
      }
      // inputFieldCount is normalized to 0 when !allFields (it is only read when allFields is
      // true) so schemas of different widths selecting the same field indices share one class.
      return new SelectorShapeKey(false, 0, totalOut, directFieldIds, nestedShapes);
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SelectorShapeKey)) {
        return false;
      }
      SelectorShapeKey that = (SelectorShapeKey) o;
      return allFields == that.allFields
          && inputFieldCount == that.inputFieldCount
          && outputFieldCount == that.outputFieldCount
          && Arrays.equals(directFieldIds, that.directFieldIds)
          && Arrays.equals(nestedShapes, that.nestedShapes);
    }
  }

  // Non-evicting bounded cache so generated selector classes never thrash Metaspace; shapes past
  // MAX_GENERATED_SELECTOR_CLASSES fall back cleanly to SelectHelpers.RowSelectPlan.
  private static final Map<SelectorShapeKey, Constructor<? extends RowSelector>>
      CACHED_SELECTOR_CONSTRUCTORS = new ConcurrentHashMap<>();
  private static final AtomicInteger GENERATED_SELECTOR_COUNT = new AtomicInteger();

  static RowSelector getRowSelector(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor) {
    Schema outputSchema =
        fieldAccessDescriptor.getAllFields()
            ? inputSchema
            : SelectHelpers.getOutputSchema(inputSchema, fieldAccessDescriptor);
    return createRowSelectorForOutputSchema(inputSchema, fieldAccessDescriptor, outputSchema);
  }

  static RowSelector getRowSelector(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor, Schema outputSchema) {
    return createRowSelectorForOutputSchema(inputSchema, fieldAccessDescriptor, outputSchema);
  }

  private static RowSelector createRowSelectorForOutputSchema(
      Schema inputSchema, FieldAccessDescriptor fieldAccessDescriptor, Schema outputSchema) {
    // 1. Empty selection fast path.
    int outputFieldCount = outputSchema.getFieldCount();
    if (outputFieldCount == 0) {
      return new EmptyRowSelector(outputSchema);
    }

    // 2. Top-level all-fields fast path (both "*" and explicit [0..N-1] selections).
    if (fieldAccessDescriptor.getAllFields()
        || SelectHelpers.isExplicitAllFields(inputSchema, fieldAccessDescriptor)) {
      boolean allowDirectReturn = SelectHelpers.schemaAndUuidEquals(inputSchema, outputSchema);
      return new AllFieldsRowSelector(outputSchema, allowDirectReturn);
    }

    // 3. Flat top-level subset fast path: a single monomorphic FlatRowSelector handles 1-field,
    // contiguous-slice (System.arraycopy), and arbitrary flat subsets without ByteBuddy codegen
    // or megamorphic RowSelector dispatch.
    if (fieldAccessDescriptor.getNestedFieldsAccessed().isEmpty()) {
      Collection<FieldDescriptor> fields = fieldAccessDescriptor.getFieldsAccessed();
      int[] ids = new int[fields.size()];
      int i = 0;
      for (FieldDescriptor fd : fields) {
        ids[i++] = fd.getFieldId();
      }
      return new FlatRowSelector(ids, outputSchema);
    }

    // 4. Single nested wildcard (e.g. "nested.*") fast path (without LIST/MAP qualifiers).
    if (fieldAccessDescriptor.getFieldsAccessed().isEmpty()
        && fieldAccessDescriptor.getNestedFieldsAccessed().size() == 1) {
      Map.Entry<FieldDescriptor, FieldAccessDescriptor> only =
          fieldAccessDescriptor.getNestedFieldsAccessed().entrySet().iterator().next();
      FieldDescriptor fd = only.getKey();
      if (fd.getQualifiers().isEmpty()) {
        int fieldId = fd.getFieldId();
        Schema nestedSchema = checkNotNull(inputSchema.getField(fieldId).getType().getRowSchema());
        if (only.getValue().getAllFields()
            || SelectHelpers.isExplicitAllFields(nestedSchema, only.getValue())) {
          boolean allowDirectReturn = SelectHelpers.schemaAndUuidEquals(nestedSchema, outputSchema);
          return new SingleNestedWildcardSelector(fieldId, outputSchema, allowDirectReturn);
        }
      }
    }

    // 5. Single nested leaf path without qualifiers (e.g. "nested.id", "a.b.c").
    int @Nullable [] singlePath =
        SchemaUtils.tryResolveSingleFieldPath(inputSchema, fieldAccessDescriptor);
    if (singlePath != null) {
      return new SinglePathRowSelector(singlePath, outputSchema);
    }

    // 6. Multi-field nested and/or container selections: compile a bounded, schema-free cached
    // ByteBuddy RowSelector when within bytecode budget, else fall back to RowSelectPlan.
    SelectorShapeKey shapeKey = SelectorShapeKey.from(inputSchema, fieldAccessDescriptor);
    if (exceedsBytecodeBudget(shapeKey)) {
      return SelectHelpers.getRowSelector(inputSchema, fieldAccessDescriptor, outputSchema);
    }

    Constructor<? extends RowSelector> ctor = CACHED_SELECTOR_CONSTRUCTORS.get(shapeKey);
    if (ctor == null) {
      if (GENERATED_SELECTOR_COUNT.get() >= MAX_GENERATED_SELECTOR_CLASSES) {
        return SelectHelpers.getRowSelector(inputSchema, fieldAccessDescriptor, outputSchema);
      }
      ctor =
          CACHED_SELECTOR_CONSTRUCTORS.computeIfAbsent(
              shapeKey,
              k -> {
                if (!tryReserveGeneratedClassSlot()) {
                  return null;
                }
                try {
                  return compileRowSelectorClass(k);
                } catch (Throwable t) {
                  GENERATED_SELECTOR_COUNT.decrementAndGet();
                  throw t;
                }
              });
      if (ctor == null) {
        return SelectHelpers.getRowSelector(inputSchema, fieldAccessDescriptor, outputSchema);
      }
    }
    try {
      return ctor.newInstance(outputSchema);
    } catch (InstantiationException | IllegalAccessException | InvocationTargetException e) {
      throw new RuntimeException("Unable to instantiate generated RowSelector", e);
    }
  }

  private static boolean tryReserveGeneratedClassSlot() {
    while (true) {
      int current = GENERATED_SELECTOR_COUNT.get();
      if (current >= MAX_GENERATED_SELECTOR_CLASSES) {
        return false;
      }
      if (GENERATED_SELECTOR_COUNT.compareAndSet(current, current + 1)) {
        return true;
      }
    }
  }

  private static boolean exceedsBytecodeBudget(SelectorShapeKey shape) {
    return estimateBytecodeBytes(shape) > MAX_ESTIMATED_BYTECODE_BYTES;
  }

  private static long estimateBytecodeBytes(SelectorShapeKey shape) {
    if (shape.allFields) {
      return (long) shape.inputFieldCount * FIELD_SELECT_BYTES;
    }
    long bytes = (long) shape.directFieldIds.length * FIELD_SELECT_BYTES;
    if (bytes > MAX_ESTIMATED_BYTECODE_BYTES) {
      return bytes;
    }
    for (SelectorShapeKey.NestedShape nested : shape.nestedShapes) {
      bytes += NESTED_HOP_BYTES;
      int nestedFieldCount = nested.child.outputFieldCount;
      for (Qualifier.Kind kind : nested.qualifiers) {
        switch (kind) {
          case LIST:
            bytes +=
                LIST_QUALIFIER_FIXED_BYTES
                    + (long) LIST_QUALIFIER_PER_FIELD_BYTES * nestedFieldCount;
            break;
          case MAP:
            bytes +=
                MAP_QUALIFIER_FIXED_BYTES + (long) MAP_QUALIFIER_PER_FIELD_BYTES * nestedFieldCount;
            break;
          default:
            throw new RuntimeException("Unexpected type " + kind);
        }
        if (bytes > MAX_ESTIMATED_BYTECODE_BYTES) {
          return bytes;
        }
      }
      bytes += estimateBytecodeBytes(nested.child);
      if (bytes > MAX_ESTIMATED_BYTECODE_BYTES) {
        return bytes;
      }
    }
    return bytes;
  }

  private static @Nullable Object readField(Row row, int fieldId) {
    if (row instanceof RowWithStorage) {
      @Nullable Object[] raw = ((RowWithStorage) row).getRawArray();
      if (fieldId < raw.length) {
        return raw[fieldId];
      }
    }
    return row.getValue(fieldId);
  }

  private static final class EmptyRowSelector implements RowSelector {
    private final Row emptyRow;

    EmptyRowSelector(Schema outputSchema) {
      this.emptyRow = Row.attachValues(outputSchema, new Object[0]);
    }

    @Override
    public Row select(Row input) {
      return emptyRow;
    }
  }

  private static final class AllFieldsRowSelector implements RowSelector {
    private final Schema outputSchema;
    private final Row nullRow;
    private final boolean allowDirectReturn;

    AllFieldsRowSelector(Schema outputSchema, boolean allowDirectReturn) {
      this.outputSchema = outputSchema;
      this.nullRow = Row.attachValues(outputSchema, new Object[outputSchema.getFieldCount()]);
      this.allowDirectReturn = allowDirectReturn;
    }

    @Override
    public Row select(Row input) {
      if (input == null) {
        return nullRow;
      }
      return SelectHelpers.returnOrRewrap(input, outputSchema, allowDirectReturn);
    }
  }

  private static final class SingleNestedWildcardSelector implements RowSelector {
    private final int fieldId;
    private final Schema outputSchema;
    private final Row nullRow;
    private final boolean allowDirectReturn;

    SingleNestedWildcardSelector(int fieldId, Schema outputSchema, boolean allowDirectReturn) {
      this.fieldId = fieldId;
      this.outputSchema = outputSchema;
      this.nullRow = Row.attachValues(outputSchema, new Object[outputSchema.getFieldCount()]);
      this.allowDirectReturn = allowDirectReturn;
    }

    @Override
    public Row select(Row input) {
      if (input == null) {
        return nullRow;
      }
      Row nested = (Row) readField(input, fieldId);
      if (nested == null) {
        return nullRow;
      }
      return SelectHelpers.returnOrRewrap(nested, outputSchema, allowDirectReturn);
    }
  }

  private static final class SinglePathRowSelector implements RowSelector {
    private final int[] path;
    private final Schema outputSchema;
    private final Row nullRow;

    SinglePathRowSelector(int[] path, Schema outputSchema) {
      this.path = path;
      this.outputSchema = outputSchema;
      this.nullRow = Row.attachValues(outputSchema, new Object[1]);
    }

    @Override
    public Row select(Row input) {
      Row current = input;
      int last = path.length - 1;
      for (int i = 0; i < last; i++) {
        if (current == null) {
          return nullRow;
        }
        current = (Row) readField(current, path[i]);
      }
      if (current == null) {
        return nullRow;
      }
      @Nullable Object val = readField(current, path[last]);
      return val == null ? nullRow : Row.attachValues(outputSchema, new Object[] {val});
    }
  }

  /**
   * Shared monomorphic {@link RowSelector} for all flat top-level projections (single-field,
   * contiguous-slice {@link System#arraycopy}, and arbitrary flat subsets).
   */
  private static final class FlatRowSelector implements RowSelector {
    private final int singleFieldId;
    private final int contiguousStart;
    private final int length;
    private final int @Nullable [] fieldIds;
    private final int maxFieldId;
    private final Schema outputSchema;
    private final Row nullRow;

    FlatRowSelector(int[] fieldIds, Schema outputSchema) {
      this.length = fieldIds.length;
      this.outputSchema = outputSchema;
      this.nullRow = Row.attachValues(outputSchema, new Object[length]);
      if (length == 1 && fieldIds[0] >= 0) {
        this.singleFieldId = fieldIds[0];
        this.contiguousStart = -1;
        this.fieldIds = null;
        this.maxFieldId = fieldIds[0];
        return;
      }
      this.singleFieldId = -1;
      boolean contiguous = length >= 2 && fieldIds[0] >= 0;
      int start = length > 0 ? fieldIds[0] : -1;
      int max = -1;
      for (int i = 0; i < length; i++) {
        int id = fieldIds[i];
        if (id > max) {
          max = id;
        }
        if (contiguous && id != start + i) {
          contiguous = false;
        }
      }
      this.maxFieldId = max;
      if (contiguous) {
        this.contiguousStart = start;
        this.fieldIds = null;
      } else {
        this.contiguousStart = -1;
        this.fieldIds = fieldIds;
      }
    }

    @Override
    public Row select(Row input) {
      if (input == null) {
        return nullRow;
      }
      if (input instanceof RowWithStorage) {
        @Nullable Object[] raw = ((RowWithStorage) input).getRawArray();
        if (singleFieldId >= 0) {
          if (singleFieldId < raw.length) {
            @Nullable Object val = raw[singleFieldId];
            return val == null ? nullRow : Row.attachValues(outputSchema, new Object[] {val});
          }
        } else if (contiguousStart >= 0) {
          if (raw.length >= contiguousStart + length) {
            @Nullable Object[] out = new Object[length];
            System.arraycopy(raw, contiguousStart, out, 0, length);
            return Row.attachValues(outputSchema, out);
          }
        } else if (raw.length > maxFieldId) {
          int[] ids = checkNotNull(fieldIds);
          @Nullable Object[] out = new Object[length];
          for (int i = 0; i < length; i++) {
            out[i] = raw[ids[i]];
          }
          return Row.attachValues(outputSchema, out);
        }
      }
      return selectSlow(input);
    }

    // Cold fallback for RowWithGetters or short RowWithStorage arrays, kept out of select() so
    // select() stays well below HotSpot C2's 325-byte FreqInlineSize threshold.
    private Row selectSlow(Row input) {
      if (singleFieldId >= 0) {
        @Nullable Object val = input.getValue(singleFieldId);
        return val == null ? nullRow : Row.attachValues(outputSchema, new Object[] {val});
      }
      @Nullable Object[] out = new Object[length];
      if (contiguousStart >= 0) {
        for (int i = 0; i < length; i++) {
          out[i] = input.getValue(contiguousStart + i);
        }
      } else {
        int[] ids = checkNotNull(fieldIds);
        for (int i = 0; i < length; i++) {
          out[i] = input.getValue(ids[i]);
        }
      }
      return Row.attachValues(outputSchema, out);
    }
  }

  private static Constructor<? extends RowSelector> compileRowSelectorClass(
      SelectorShapeKey shapeKey) {
    try {
      DynamicType.Builder<RowSelector> builder =
          BYTE_BUDDY
              .subclass(RowSelector.class)
              .method(ElementMatchers.named("select"))
              .intercept(new SelectInstruction(shapeKey))
              .defineField(
                  SELECT_SCHEMA_FIELD_NAME,
                  Schema.class,
                  Visibility.PRIVATE,
                  FieldManifestation.FINAL)
              .defineConstructor(Modifier.PUBLIC)
              .withParameters(Schema.class)
              .intercept(new SelectInstructionConstructor());

      // ClassWriter.COMPUTE_FRAMES computes exact stack map frames, maxStack, and maxLocals.
      return builder
          .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
          .make()
          .load(
              ReflectHelpers.findClassLoader(Row.class.getClassLoader()),
              getClassLoadingStrategy(RowSelector.class))
          .getLoaded()
          .getDeclaredConstructor(Schema.class);
    } catch (NoSuchMethodException e) {
      throw new RuntimeException("Unable to generate RowSelector", e);
    }
  }

  private static class SelectInstructionConstructor implements Implementation {
    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (methodVisitor, implementationContext, instrumentedMethod) -> {
        int numLocals = 1 + instrumentedMethod.getParameters().size();
        StackManipulation stackManipulation =
            new StackManipulation.Compound(
                // Call the base constructor for Object.
                MethodVariableAccess.loadThis(),
                Duplication.SINGLE,
                MethodInvocation.invoke(
                    new ForLoadedType(Object.class)
                        .getDeclaredMethods()
                        .filter(
                            ElementMatchers.isConstructor().and(ElementMatchers.takesArguments(0)))
                        .getOnly()),
                MethodVariableAccess.REFERENCE.loadFrom(1),
                FieldAccess.forField(
                        implementationTarget
                            .getInstrumentedType()
                            .getDeclaredFields()
                            .filter(ElementMatchers.named(SELECT_SCHEMA_FIELD_NAME))
                            .getOnly())
                    .write(),
                MethodReturn.VOID);
        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new ByteCodeAppender.Size(size.getMaximalSize(), numLocals);
      };
    }
  }

  // Manage array creation and appending.
  private static class ArrayManager {
    private final StackManipulation.Size sizeDecreaseArrayStore;
    private final int arraySize;
    private final boolean reused;
    int currentArrayField = 0;

    ArrayManager(int arraySize, boolean reused) {
      // Size decreases by index and array reference (2) and array element (1) after each store.
      this.sizeDecreaseArrayStore =
          StackSize.DOUBLE
              .toDecreasingSize()
              .aggregate(Generic.OBJECT.getStackSize().toDecreasingSize());
      this.arraySize = arraySize;
      this.reused = reused;
    }

    boolean isReused() {
      return reused;
    }

    StackManipulation createArray() {
      return new StackManipulation() {
        @Override
        public boolean isValid() {
          return true;
        }

        @Override
        public Size apply(MethodVisitor methodVisitor, Context context) {
          StackManipulation.Size size =
              IntegerConstant.forValue(arraySize).apply(methodVisitor, context);
          methodVisitor.visitTypeInsn(
              Opcodes.ANEWARRAY, Generic.OBJECT.asErasure().getInternalName());
          size = size.aggregate(StackSize.ZERO.toDecreasingSize());
          return size;
        }
      };
    }

    StackManipulation append(StackManipulation valueToWrite) {
      return store(currentArrayField++, valueToWrite);
    }

    int reserveSlot() {
      return currentArrayField++;
    }

    StackManipulation store(int arrayIndexToWrite, StackManipulation valueToWrite) {
      Preconditions.checkArgument(arrayIndexToWrite < arraySize);
      return new StackManipulation() {
        @Override
        public boolean isValid() {
          return true;
        }

        @Override
        public StackManipulation.Size apply(MethodVisitor methodVisitor, Context context) {
          StackManipulation stackManipulation =
              new StackManipulation.Compound(
                  Duplication.SINGLE, // Duplicate the array reference
                  IntegerConstant.forValue(arrayIndexToWrite),
                  valueToWrite);
          StackManipulation.Size size = stackManipulation.apply(methodVisitor, context);
          methodVisitor.visitInsn(Opcodes.AASTORE);
          size = size.aggregate(sizeDecreaseArrayStore);
          return size;
        }
      };
    }

    StackManipulation.Size emitFillRange(
        int fromIndex, int toIndex, MethodDescription fillMethod, MethodVisitor mv, Context ctx) {
      if (fromIndex >= toIndex) {
        return new StackManipulation.Size(0, 0);
      }
      return new StackManipulation.Compound(
              Duplication.SINGLE,
              IntegerConstant.forValue(fromIndex),
              IntegerConstant.forValue(toIndex),
              MethodInvocation.invoke(fillMethod))
          .apply(mv, ctx);
    }

    StackManipulation.Size emitClearRange(
        int fromIndex, int toIndex, MethodVisitor mv, Context ctx) {
      return emitFillRange(fromIndex, toIndex, CLEAR_RANGE, mv, ctx);
    }
  }

  private static class SelectInstruction implements Implementation {
    private final SelectorShapeKey shapeKey;
    private final ByteBuddyLocalVariableManager localVariables;
    private static final int INPUT_ROW_ARG = 1;
    private final int currentSelectRowArg;

    // Single-use handoff slot for container iteration: each processContainer loop writes the
    // current list element / map value here, and the immediately invoked selectIntoArrayHelper
    // consumes it into a dedicated local (iterableVar, mapVar, or currentSelectRowArg) before any
    // nested container loop can overwrite it, so no backup/restore is needed.
    private final int fieldValueArg;

    private static final int NUM_FUNCTION_ARGS = 2; // Args are this and the row to select.

    SelectInstruction(SelectorShapeKey shapeKey) {
      this.shapeKey = shapeKey;
      this.localVariables = new ByteBuddyLocalVariableManager(NUM_FUNCTION_ARGS);
      this.currentSelectRowArg = localVariables.createVariable();
      this.fieldValueArg = localVariables.createVariable();
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (methodVisitor, implementationContext, instrumentedMethod) -> {
        StackManipulation.Size size = new StackManipulation.Size(0, 0);

        // Push OUTPUTSCHEMA directly for Row.attachValues(Schema, Object[]) (avoids Row.Builder).
        StackManipulation loadOutputSchema =
            new StackManipulation.Compound(
                MethodVariableAccess.loadThis(),
                FieldAccess.forField(
                        implementationTarget
                            .getInstrumentedType()
                            .getDeclaredFields()
                            .filter(ElementMatchers.named(SELECT_SCHEMA_FIELD_NAME))
                            .getOnly())
                    .read());
        size = size.aggregate(loadOutputSchema.apply(methodVisitor, implementationContext));

        ArrayManager arrayManager = new ArrayManager(shapeKey.outputFieldCount, false);
        size =
            size.aggregate(arrayManager.createArray().apply(methodVisitor, implementationContext));

        // Store the current input row into currentSelectRowArg (already statically typed Row).
        size =
            size.aggregate(
                localVariables
                    .copy(INPUT_ROW_ARG, currentSelectRowArg)
                    .apply(methodVisitor, implementationContext));

        size =
            size.aggregate(
                selectIntoArray(shapeKey, arrayManager, methodVisitor, implementationContext));

        StackManipulation attachToRow =
            new StackManipulation.Compound(
                MethodInvocation.invoke(ROW_ATTACH_VALUES), MethodReturn.REFERENCE);
        size = size.aggregate(attachToRow.apply(methodVisitor, implementationContext));
        // ClassWriter.COMPUTE_FRAMES recomputes exact maxStack/maxLocals; return nominal values.
        return new ByteCodeAppender.Size(
            size.getMaximalSize(), localVariables.getTotalNumVariables());
      };
    }

    // Read a field directly from the non-null Row in currentSelectRowArg.
    private StackManipulation getNonNullCurrentRowFieldValue(int fieldId) {
      return new StackManipulation.Compound(
          localVariables.readVariable(currentSelectRowArg),
          IntegerConstant.forValue(fieldId),
          MethodInvocation.invoke(ROW_GET_VALUE));
    }

    /**
     * Emits the null-handling epilogue for a sub-row or container selection. For a reused scratch
     * array, clears {@code [startSlot, endSlot)} on the null path so values from a previous
     * iteration cannot leak; for a freshly allocated output array, slots are already {@code null}.
     */
    private StackManipulation.Size emitNullClearEpilogue(
        ArrayManager arrayManager,
        int startSlot,
        Label onNullLabel,
        MethodVisitor methodVisitor,
        Context implementationContext) {
      int endSlot = arrayManager.currentArrayField;
      if (arrayManager.isReused() && endSlot > startSlot) {
        Label doneLabel = new Label();
        methodVisitor.visitJumpInsn(Opcodes.GOTO, doneLabel);
        methodVisitor.visitLabel(onNullLabel);
        StackManipulation.Size size =
            arrayManager.emitClearRange(startSlot, endSlot, methodVisitor, implementationContext);
        methodVisitor.visitLabel(doneLabel);
        return size;
      }
      methodVisitor.visitLabel(onNullLabel);
      return new StackManipulation.Size(0, 0);
    }

    // Generate bytecode to select all specified fields from the Row in currentSelectRowArg.
    // Performs ONE null check per sub-row instead of per-field null checks and checkcasts.
    StackManipulation.Size selectIntoArray(
        SelectorShapeKey shape,
        ArrayManager arrayManager,
        MethodVisitor methodVisitor,
        Context implementationContext) {
      StackManipulation.Size size = new StackManipulation.Size(0, 0);
      int startSlot = arrayManager.currentArrayField;
      Label nullRowLabel = new Label();

      // Single null check for the entire (sub-)row.
      size =
          size.aggregate(
              localVariables
                  .readVariable(currentSelectRowArg)
                  .apply(methodVisitor, implementationContext));
      methodVisitor.visitJumpInsn(Opcodes.IFNULL, nullRowLabel);

      if (shape.allFields) {
        for (int i = 0; i < shape.inputFieldCount; i++) {
          size =
              size.aggregate(
                  arrayManager
                      .append(getNonNullCurrentRowFieldValue(i))
                      .apply(methodVisitor, implementationContext));
        }
      } else {
        for (int fieldId : shape.directFieldIds) {
          size =
              size.aggregate(
                  arrayManager
                      .append(getNonNullCurrentRowFieldValue(fieldId))
                      .apply(methodVisitor, implementationContext));
        }

        for (SelectorShapeKey.NestedShape nested : shape.nestedShapes) {
          size =
              size.aggregate(
                  selectIntoArrayHelper(
                      nested.qualifiers,
                      0,
                      nested.fieldId,
                      nested.child,
                      arrayManager,
                      methodVisitor,
                      implementationContext));
        }
      }

      return size.aggregate(
          emitNullClearEpilogue(
              arrayManager, startSlot, nullRowLabel, methodVisitor, implementationContext));
    }

    // Load the current field value to process. If fieldId != -1, read from the non-null Row
    // stored in currentSelectRowArg; otherwise consume the single-use handoff in fieldValueArg.
    private StackManipulation loadFieldValue(int fieldId) {
      if (fieldId != -1) {
        return getNonNullCurrentRowFieldValue(fieldId);
      }
      return localVariables.readVariable(fieldValueArg);
    }

    private StackManipulation.Size selectIntoArrayHelper(
        Qualifier.Kind[] qualifiers,
        int qualifierPosition,
        int fieldId,
        SelectorShapeKey childShape,
        ArrayManager arrayManager,
        MethodVisitor methodVisitor,
        Context implementationContext) {
      StackManipulation.Size size = new StackManipulation.Size(0, 0);

      if (qualifierPosition >= qualifiers.length) {
        // Cast to Row ONCE on entering this sub-row, rather than on every field read.
        ByteBuddyLocalVariableManager.BackupLocalVariable backup =
            localVariables.backupVariable(currentSelectRowArg);
        StackManipulation updateLocalVariable =
            new StackManipulation.Compound(
                loadFieldValue(fieldId),
                TypeCasting.to(ROW_LOADED_TYPE),
                backup.backup(),
                localVariables.writeVariable(currentSelectRowArg));
        size = size.aggregate(updateLocalVariable.apply(methodVisitor, implementationContext));

        size =
            size.aggregate(
                selectIntoArray(childShape, arrayManager, methodVisitor, implementationContext));
        size = size.aggregate(backup.restore().apply(methodVisitor, implementationContext));
        return size;
      }

      Qualifier.Kind kind = qualifiers[qualifierPosition];
      switch (kind) {
        case LIST:
          return size.aggregate(
              processContainer(
                  qualifiers,
                  qualifierPosition,
                  fieldId,
                  childShape,
                  arrayManager,
                  methodVisitor,
                  implementationContext,
                  false));
        case MAP:
          return size.aggregate(
              processContainer(
                  qualifiers,
                  qualifierPosition,
                  fieldId,
                  childShape,
                  arrayManager,
                  methodVisitor,
                  implementationContext,
                  true));
        default:
          throw new RuntimeException("Unexpected type " + kind);
      }
    }

    /**
     * Emits bytecode for {@code LIST} or {@code MAP} container selection with distribution
     * semantics: selecting {@code K = childShape.outputFieldCount} fields under a container
     * produces {@code K} separate output {@link ArrayList}s or {@link HashMap}s (one per selected
     * leaf field), preserving {@code null} elements and {@code null} map values.
     */
    private StackManipulation.Size processContainer(
        Qualifier.Kind[] qualifiers,
        int qualifierPosition,
        int fieldId,
        SelectorShapeKey childShape,
        ArrayManager arrayManager,
        MethodVisitor methodVisitor,
        Context implementationContext,
        boolean isMap) {
      StackManipulation.Size size = new StackManipulation.Size(0, 0);
      int nestedFieldCount = childShape.outputFieldCount;

      int startSlot = arrayManager.currentArrayField;
      int[] outputSlots = new int[nestedFieldCount];
      int[] containerVars = new int[nestedFieldCount];
      for (int i = 0; i < nestedFieldCount; i++) {
        outputSlots[i] = arrayManager.reserveSlot();
        containerVars[i] = localVariables.createVariable();
      }

      // Read the container ONCE and cast to Map / Iterable.
      int containerVar = localVariables.createVariable();
      size =
          size.aggregate(
              new StackManipulation.Compound(
                      loadFieldValue(fieldId),
                      TypeCasting.to(isMap ? MAP_LOADED_TYPE : ITERABLE_LOADED_TYPE),
                      Duplication.SINGLE,
                      localVariables.writeVariable(containerVar))
                  .apply(methodVisitor, implementationContext));

      Label onNullLabel = new Label();
      Label onEmptyLabel = new Label();
      methodVisitor.visitJumpInsn(Opcodes.IFNULL, onNullLabel);

      // Short-circuit empty containers BEFORE allocating K containers, scratch array, or iterator.
      size =
          size.aggregate(
              new StackManipulation.Compound(
                      localVariables.readVariable(containerVar),
                      MethodInvocation.invoke(isMap ? MAP_IS_EMPTY : IS_EMPTY_ITERABLE))
                  .apply(methodVisitor, implementationContext));
      methodVisitor.visitJumpInsn(Opcodes.IFNE, onEmptyLabel);

      // Allocate K pre-sized ArrayLists / HashMaps once and store them into output slots + locals.
      MethodDescription allocMethod = isMap ? NEW_MAP_FOR_MAP : NEW_LIST_FOR_ITERABLE;
      for (int i = 0; i < nestedFieldCount; i++) {
        StackManipulation createContainer =
            new StackManipulation.Compound(
                localVariables.readVariable(containerVar),
                MethodInvocation.invoke(allocMethod),
                Duplication.SINGLE,
                localVariables.writeVariable(containerVars[i]));
        size =
            size.aggregate(
                arrayManager
                    .store(outputSlots[i], createContainer)
                    .apply(methodVisitor, implementationContext));
      }

      // Allocate a single reusable scratch Object[nestedFieldCount] outside the loop.
      ArrayManager nestedArrayManager = new ArrayManager(nestedFieldCount, true);
      int scratchArrayVar = localVariables.createVariable();
      size =
          size.aggregate(
              new StackManipulation.Compound(
                      nestedArrayManager.createArray(),
                      localVariables.writeVariable(scratchArrayVar))
                  .apply(methodVisitor, implementationContext));

      // Obtain iterator from containerVar.
      StackManipulation obtainIterator =
          isMap
              ? new StackManipulation.Compound(
                  localVariables.readVariable(containerVar),
                  MethodInvocation.invoke(MAP_ENTRYSET),
                  MethodInvocation.invoke(ITERABLE_ITERATOR))
              : new StackManipulation.Compound(
                  localVariables.readVariable(containerVar),
                  MethodInvocation.invoke(ITERABLE_ITERATOR));
      size = size.aggregate(obtainIterator.apply(methodVisitor, implementationContext));

      Label startLoopLabel = new Label();
      Label exitLoopLabel = new Label();
      methodVisitor.visitLabel(startLoopLabel);

      size =
          size.aggregate(
              new StackManipulation.Compound(
                      Duplication.SINGLE, MethodInvocation.invoke(ITERATOR_HASNEXT))
                  .apply(methodVisitor, implementationContext));
      methodVisitor.visitJumpInsn(Opcodes.IFEQ, exitLoopLabel);

      // Read next element (and map key if MAP) into fieldValueArg for the recursive select.
      int keyVariable = -1;
      if (isMap) {
        keyVariable = localVariables.createVariable();
        size =
            size.aggregate(
                new StackManipulation.Compound(
                        Duplication.SINGLE,
                        MethodInvocation.invoke(ITERATOR_NEXT),
                        TypeCasting.to(MAPENTRY_LOADED_TYPE),
                        Duplication.SINGLE,
                        MethodInvocation.invoke(MAPENTRY_GETKEY),
                        localVariables.writeVariable(keyVariable),
                        MethodInvocation.invoke(MAPENTRY_GETVALUE),
                        localVariables.writeVariable(fieldValueArg))
                    .apply(methodVisitor, implementationContext));
      } else {
        size =
            size.aggregate(
                new StackManipulation.Compound(
                        Duplication.SINGLE,
                        MethodInvocation.invoke(ITERATOR_NEXT),
                        localVariables.writeVariable(fieldValueArg))
                    .apply(methodVisitor, implementationContext));
      }

      // Push scratch array, populate it (with reused-array null clearing), then pop it immediately
      // before distributing slots from scratchArrayVar.
      size =
          size.aggregate(
              localVariables
                  .readVariable(scratchArrayVar)
                  .apply(methodVisitor, implementationContext));
      size =
          size.aggregate(
              selectIntoArrayHelper(
                  qualifiers,
                  qualifierPosition + 1,
                  -1,
                  childShape,
                  nestedArrayManager,
                  methodVisitor,
                  implementationContext));
      size = size.aggregate(Removal.SINGLE.apply(methodVisitor, implementationContext));

      for (int i = 0; i < nestedFieldCount; i++) {
        StackManipulation distribute =
            isMap
                ? new StackManipulation.Compound(
                    localVariables.readVariable(containerVars[i]),
                    localVariables.readVariable(keyVariable),
                    localVariables.readVariable(scratchArrayVar),
                    IntegerConstant.forValue(i),
                    ArrayAccess.REFERENCE.load(),
                    MethodInvocation.invoke(HASH_MAP_PUT),
                    Removal.SINGLE)
                : new StackManipulation.Compound(
                    localVariables.readVariable(containerVars[i]),
                    localVariables.readVariable(scratchArrayVar),
                    IntegerConstant.forValue(i),
                    ArrayAccess.REFERENCE.load(),
                    MethodInvocation.invoke(ARRAY_LIST_ADD),
                    Removal.SINGLE);
        size = size.aggregate(distribute.apply(methodVisitor, implementationContext));
      }

      methodVisitor.visitJumpInsn(Opcodes.GOTO, startLoopLabel);
      methodVisitor.visitLabel(exitLoopLabel);
      // Pop the iterator.
      size = size.aggregate(Removal.SINGLE.apply(methodVisitor, implementationContext));

      int endSlot = arrayManager.currentArrayField;
      if (endSlot > startSlot) {
        Label doneLabel = new Label();
        methodVisitor.visitJumpInsn(Opcodes.GOTO, doneLabel);
        methodVisitor.visitLabel(onEmptyLabel);
        size =
            size.aggregate(
                arrayManager.emitFillRange(
                    startSlot,
                    endSlot,
                    isMap ? FILL_EMPTY_MAPS : FILL_EMPTY_LISTS,
                    methodVisitor,
                    implementationContext));
        if (arrayManager.isReused()) {
          methodVisitor.visitJumpInsn(Opcodes.GOTO, doneLabel);
          methodVisitor.visitLabel(onNullLabel);
          size =
              size.aggregate(
                  arrayManager.emitClearRange(
                      startSlot, endSlot, methodVisitor, implementationContext));
        } else {
          methodVisitor.visitLabel(onNullLabel);
        }
        methodVisitor.visitLabel(doneLabel);
      } else {
        methodVisitor.visitLabel(onEmptyLabel);
        methodVisitor.visitLabel(onNullLabel);
      }
      return size;
    }
  }
}
