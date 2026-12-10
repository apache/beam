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
package org.apache.beam.sdk.values;

import java.util.Arrays;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Immutable, precomputed slot layout used by {@link RowWithGetters} to cache container-typed field
 * values ({@link TypeName#ARRAY}, {@link TypeName#ITERABLE}, {@link TypeName#MAP}).
 *
 * <p>{@link RowWithGetters} delegates field reads to {@link
 * org.apache.beam.sdk.schemas.FieldValueGetter}s. For container fields, getters often convert,
 * wrap, or copy the underlying collection/map on every invocation, so {@link RowWithGetters} caches
 * the first result per field in a lazily allocated, densely packed {@link
 * java.util.concurrent.atomic.AtomicReferenceArray}.
 *
 * <p>Instances are derived solely from an immutable {@link Schema} and lazily cached on {@link
 * Schema#getRowWithGettersCachePlan()} so all {@link RowWithGetters} sharing a schema reuse one
 * plan without per-row map overhead or per-read field-type inspection.
 *
 * <p>Slot lookup uses a two-tier representation:
 *
 * <ul>
 *   <li>For field indices {@code < 64}, a 64-bit bitmask tracks cacheable fields and computes the
 *       compact slot in O(1) via {@link Long#bitCount} with zero heap array allocation.
 *   <li>For field indices {@code >= 64}, a compact {@code int[]} lookup table is allocated only
 *       when at least one cacheable container field exists at index {@code >= 64}.
 * </ul>
 */
@Internal
public final class RowWithGettersCachePlan {
  private final int fieldCount;
  // Bit i is set iff field i (0 <= i < 64) is a cacheable container type.
  private final long lowCacheableFieldMask;
  // Total number of cacheable container fields across the entire schema (sizes the cache array).
  private final int cacheSlotCount;
  // Compact cache slot for field indices >= 64 (-1 if not cacheable); null when no cacheable
  // container field exists at index >= 64.
  private final int @Nullable [] highFieldCacheSlots;

  private RowWithGettersCachePlan(
      int fieldCount,
      long lowCacheableFieldMask,
      int cacheSlotCount,
      int @Nullable [] highFieldCacheSlots) {
    this.fieldCount = fieldCount;
    this.lowCacheableFieldMask = lowCacheableFieldMask;
    this.cacheSlotCount = cacheSlotCount;
    this.highFieldCacheSlots = highFieldCacheSlots;
  }

  /**
   * Returns whether {@link RowWithGetters} caches values for fields of the given {@link TypeName}.
   *
   * <p>Only container types ({@code ARRAY}, {@code ITERABLE}, {@code MAP}) are cached; scalar and
   * nested-row getters are evaluated directly on each read.
   */
  public static boolean isCacheableFieldType(TypeName typeName) {
    return typeName == TypeName.MAP || typeName == TypeName.ARRAY || typeName == TypeName.ITERABLE;
  }

  /** Computes the {@link RowWithGettersCachePlan} for {@code schema}. */
  public static RowWithGettersCachePlan forSchema(Schema schema) {
    int fieldCount = schema.getFieldCount();
    long lowMask = 0L;
    int slotCount = 0;
    int @Nullable [] highSlots = null;
    for (int i = 0; i < fieldCount; i++) {
      if (isCacheableFieldType(schema.getField(i).getType().getTypeName())) {
        if (i < 64) {
          lowMask |= (1L << i);
        } else {
          if (highSlots == null) {
            highSlots = new int[fieldCount - 64];
            Arrays.fill(highSlots, -1);
          }
          highSlots[i - 64] = slotCount;
        }
        slotCount++;
      }
    }
    return new RowWithGettersCachePlan(fieldCount, lowMask, slotCount, highSlots);
  }

  /**
   * Returns the compact cache slot index in {@code [0, getCacheSlotCount())} if field {@code
   * fieldIdx} should be cached by {@link RowWithGetters}, or {@code -1} if it should not be cached.
   */
  public int getCacheSlot(int fieldIdx) {
    if (fieldIdx < 0 || fieldIdx >= fieldCount) {
      throw new IndexOutOfBoundsException("Index: " + fieldIdx + ", Size: " + fieldCount);
    }
    if (fieldIdx < 64) {
      long bit = 1L << fieldIdx;
      if ((lowCacheableFieldMask & bit) == 0L) {
        return -1;
      }
      // Slot index equals the number of cacheable container fields strictly before fieldIdx.
      return Long.bitCount(lowCacheableFieldMask & (bit - 1L));
    }
    return highFieldCacheSlots == null ? -1 : highFieldCacheSlots[fieldIdx - 64];
  }

  /** Returns the total number of cacheable container fields in the schema. */
  public int getCacheSlotCount() {
    return cacheSlotCount;
  }

  /** Returns whether the schema contains at least one cacheable container field. */
  public boolean hasCacheableFields() {
    return cacheSlotCount > 0;
  }
}
