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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableMap;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.EnumerationType.Value;
import org.checkerframework.checker.nullness.qual.Nullable;

/** This {@link LogicalType} represent an enumeration over a fixed set of values. */
public class EnumerationType implements LogicalType<Value, Integer> {
  // Preserves Java serialization compatibility with instances serialized before this class had a
  // static initializer.
  private static final long serialVersionUID = -3257607844867503300L;

  public static final String IDENTIFIER = "Enum";
  private static final int MAX_DENSE_ENUM_VALUE = 256;
  private static final FieldType ARGUMENT_TYPE = FieldType.map(FieldType.STRING, FieldType.INT32);

  final BiMap<String, Integer> enumValues;
  final List<String> values;

  @SuppressFBWarnings("SE_TRANSIENT_FIELD_NOT_RESTORED")
  private transient volatile @Nullable LookupCache lookupCache;

  private static final class LookupCache {
    final @Nullable ImmutableMap<String, Value> nameToValue;
    final @Nullable Value @Nullable [] denseValues;
    final @Nullable String @Nullable [] denseNames;
    final int @Nullable [] sparseIds;
    final Value @Nullable [] sparseValues;

    LookupCache(BiMap<String, Integer> enumValues, List<String> sortedNames) {
      int min = Integer.MAX_VALUE;
      int max = Integer.MIN_VALUE;
      for (Integer v : enumValues.values()) {
        int iv = v;
        if (iv < min) {
          min = iv;
        }
        if (iv > max) {
          max = iv;
        }
      }
      boolean useDense =
          !enumValues.isEmpty()
              && min >= 0
              && max <= MAX_DENSE_ENUM_VALUE
              && max <= Math.max(enumValues.size() * 2, 64);
      if (useDense) {
        @Nullable Value[] dVals = new @Nullable Value[max + 1];
        @Nullable String[] dNames = new @Nullable String[max + 1];
        for (Entry<String, Integer> entry : enumValues.entrySet()) {
          int id = entry.getValue();
          dVals[id] = new Value(id);
          dNames[id] = entry.getKey();
        }
        this.nameToValue = null;
        this.denseValues = dVals;
        this.denseNames = dNames;
        this.sparseIds = null;
        this.sparseValues = null;
      } else {
        int size = sortedNames.size();
        int[] sIds = new int[size];
        Value[] sVals = new Value[size];
        ImmutableMap.Builder<String, Value> byName = ImmutableMap.builderWithExpectedSize(size);
        for (int i = 0; i < size; i++) {
          String name = sortedNames.get(i);
          int id = checkStateNotNull(enumValues.get(name));
          Value cached = new Value(id);
          byName.put(name, cached);
          sIds[i] = id;
          sVals[i] = cached;
        }
        this.nameToValue = byName.build();
        this.denseValues = null;
        this.denseNames = null;
        this.sparseIds = sIds;
        this.sparseValues = sVals;
      }
    }
  }

  private LookupCache getLookupCache() {
    LookupCache cache = lookupCache;
    if (cache == null) {
      cache = new LookupCache(enumValues, values);
      lookupCache = cache;
    }
    return cache;
  }

  private EnumerationType(Map<String, Integer> enumValues) {
    this.enumValues = ImmutableBiMap.copyOf(enumValues);
    List<Entry<String, Integer>> sorted = new ArrayList<>(this.enumValues.entrySet());
    sorted.sort(Comparator.comparingInt(Entry::getValue));
    List<String> sortedNames = new ArrayList<>(sorted.size());
    for (int i = 0, n = sorted.size(); i < n; i++) {
      sortedNames.add(sorted.get(i).getKey());
    }
    this.values = sortedNames;
  }

  /** Create an enumeration type over a set of String->Integer values. */
  public static EnumerationType create(Map<String, Integer> enumValues) {
    return new EnumerationType(enumValues);
  }

  /**
   * Create an enumeration type from a fixed set of String values; integer values will be
   * automatically chosen.
   */
  public static EnumerationType create(List<String> enumValues) {
    ImmutableBiMap.Builder<String, Integer> builder =
        ImmutableBiMap.builderWithExpectedSize(enumValues.size());
    for (int i = 0, n = enumValues.size(); i < n; i++) {
      builder.put(enumValues.get(i), i);
    }
    return new EnumerationType(builder.build());
  }

  /**
   * Create an enumeration type from a fixed set of String values; integer values will be
   * automatically chosen.
   */
  public static EnumerationType create(String... enumValues) {
    return create(Arrays.asList(enumValues));
  }

  /** Return an {@link Value} corresponding to one of the enumeration strings. */
  public Value valueOf(String stringValue) {
    LookupCache cache = getLookupCache();
    @Nullable Value @Nullable [] dense = cache.denseValues;
    if (dense != null) {
      Integer id = enumValues.get(stringValue);
      if (id != null) {
        Value cached = dense[id];
        if (cached != null) {
          return cached;
        }
      }
      throw unknownEnumValue(stringValue);
    }
    Value value = checkStateNotNull(cache.nameToValue).get(stringValue);
    if (value == null) {
      throw unknownEnumValue(stringValue);
    }
    return value;
  }

  private static IllegalArgumentException unknownEnumValue(@Nullable Object value) {
    return new IllegalArgumentException(String.format("Unknown enumeration value %s", value));
  }

  /** Return an {@link Value} corresponding to one of the enumeration integer values. */
  public Value valueOf(int value) {
    LookupCache cache = getLookupCache();
    @Nullable Value @Nullable [] dense = cache.denseValues;
    if (dense != null) {
      if (value >= 0 && value < dense.length) {
        Value cached = dense[value];
        if (cached != null) {
          return cached;
        }
      }
    } else {
      int idx = Arrays.binarySearch(checkStateNotNull(cache.sparseIds), value);
      if (idx >= 0) {
        return checkStateNotNull(cache.sparseValues)[idx];
      }
    }
    return new Value(value);
  }

  @Override
  public String getIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public FieldType getArgumentType() {
    return ARGUMENT_TYPE;
  }

  @Override
  public Map<String, Integer> getArgument() {
    return enumValues;
  }

  @Override
  public FieldType getBaseType() {
    return FieldType.INT32;
  }

  @Override
  public Integer toBaseType(Value input) {
    return input.getValue();
  }

  @Override
  public Value toInputType(Integer base) {
    return valueOf(base);
  }

  public BiMap<String, Integer> getValuesMap() {
    return enumValues;
  }

  public @Nullable String getEnumName(int number) {
    LookupCache cache = getLookupCache();
    @Nullable String @Nullable [] dense = cache.denseNames;
    if (dense != null) {
      return (number >= 0 && number < dense.length) ? dense[number] : null;
    }
    int idx = Arrays.binarySearch(checkStateNotNull(cache.sparseIds), number);
    return idx >= 0 ? values.get(idx) : null;
  }

  public @Nullable Integer getEnumValue(String enumName) {
    return enumValues.get(enumName);
  }

  public List<String> getValues() {
    return values;
  }

  public String toString(EnumerationType.Value value) {
    String name = getEnumName(value.getValue());
    if (name == null) {
      throw unknownEnumValue(value.getValue());
    }
    return name;
  }

  @Override
  public String toString() {
    return "Enumeration: " + enumValues;
  }

  /**
   * This class represents a single enum value. It can be referenced as a String or as an integer.
   */
  public static class Value implements Serializable {
    private final int value;

    public Value(int value) {
      this.value = value;
    }

    /** Return the integer enum value. */
    public int getValue() {
      return value;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Value)) {
        return false;
      }
      Value enumValue = (Value) o;
      return value == enumValue.value;
    }

    @Override
    public int hashCode() {
      return 31 + value;
    }

    @Override
    public String toString() {
      return "enum value: " + value;
    }
  }
}
