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
package org.apache.beam.runners.dataflow.worker.windmill.state;

import com.google.common.base.Optional;
import java.util.Collection;
import java.util.ConcurrentModificationException;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.sdk.state.State;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * Bounded, reflection-free sampled estimator comparing estimated retained 64-bit compressed-OOPs
 * heap bytes against reported {@code Weighted} bytes in {@link WindmillStateCache}.
 *
 * <p>Intentionally avoids {@code org.github.jamm.MemoryMeter#measureDeep}: {@link
 * WindmillStateCache.ForKey} is a non-static inner class holding a synthetic {@code this$0}
 * reference to the enclosing {@link WindmillStateCache} (plus shared {@code Coder}/{@code
 * CombineFn} references and transient in-flight {@code reader} handles on {@link WindmillState}),
 * so an unbounded reflective walk escapes into the entire cache graph per sampled entry and stalls
 * {@code /cachez}, {@code /statusz}, and {@code DebugCapture} callers.
 *
 * <p>For opaque user objects and non-{@link Collection} iterables (such as {@link PagingIterable},
 * which is never iterated to avoid triggering backend reads), the payload estimate falls back to
 * the cell's reported encoded weight.
 */
final class CacheHeapSampler {

  private static final int OBJECT_HEADER_BYTES = 16;
  private static final int ARRAY_HEADER_BYTES = 16;
  private static final int REF_BYTES = 4;
  private static final int MAX_DEPTH = 8;
  private static final int MAX_VISITED_OBJECTS = 2048;
  private static final int MAX_COLLECTION_ITEMS = 256;
  private static final int MAX_ALLOWED_SAMPLES = 1024;
  private static final long MAX_SAMPLE_NANOS = TimeUnit.MILLISECONDS.toNanos(50L);

  private static final long CACHE_MAP_NODE_BYTES = 48L;
  private static final long STATE_ID_SHELL_BYTES = 32L;
  private static final long FOR_KEY_SHELL_BYTES = 40L;
  private static final long STATE_CACHE_ENTRY_SHELL_BYTES = 48L;
  private static final long HASH_MAP_SHELL_BYTES = 48L;
  private static final long HASH_MAP_BASE_TABLE_BYTES = 32L;
  private static final long HASH_MAP_CELL_ENTRY_BYTES =
      64L; // Node + WeightedValue + key ref + slot
  private static final long WINDMILL_STATE_SHELL_BYTES = 48L;
  private static final long CONCAT_ITERABLES_SHELL_BYTES = 40L;

  private CacheHeapSampler() {}

  @FunctionalInterface
  interface CellVisitor {
    /** Visits a cached cell; returns {@code false} to abort sampling the enclosing entry. */
    boolean visit(@Nullable State state, long reportedWeight);
  }

  static final class Sample {
    final String method;
    final int sampledEntries;
    final long totalWeightBytes;
    final long totalHeapBytes;

    Sample(String method, int sampledEntries, long totalWeightBytes, long totalHeapBytes) {
      this.method = method;
      this.sampledEntries = sampledEntries;
      this.totalWeightBytes = totalWeightBytes;
      this.totalHeapBytes = totalHeapBytes;
    }

    double ratio() {
      return totalWeightBytes <= 0L ? 0.0 : (double) totalHeapBytes / totalWeightBytes;
    }

    String formatSummary() {
      return String.format(
          Locale.ROOT,
          "%.2fx (%d heap bytes / %d weight bytes across %d sampled entries via %s)",
          ratio(),
          totalHeapBytes,
          totalWeightBytes,
          sampledEntries,
          method);
    }
  }

  /** Bounded accumulator shared across cache backends. */
  static final class Accumulator {
    private final int maxSamples;
    private final int maxScanned;
    private final long deadlineNanos;
    private final IdentityHashMap<Object, Boolean> visited = new IdentityHashMap<>(64);
    private int scanned;
    private int sampled;
    private long totalWeight;
    private long totalHeap;

    Accumulator(int requestedMaxSamples) {
      this.maxSamples = Math.max(0, Math.min(requestedMaxSamples, MAX_ALLOWED_SAMPLES));
      this.maxScanned = Math.min(this.maxSamples * 4, MAX_ALLOWED_SAMPLES * 4);
      this.deadlineNanos = System.nanoTime() + MAX_SAMPLE_NANOS;
    }

    boolean isDone() {
      return maxSamples == 0
          || sampled >= maxSamples
          || scanned >= maxScanned
          || System.nanoTime() >= deadlineNanos;
    }

    void recordScanned() {
      scanned++;
    }

    void add(long weightBytes, long heapBytes) {
      totalWeight += Math.max(0L, weightBytes);
      totalHeap += Math.max(0L, heapBytes);
      sampled++;
    }

    IdentityHashMap<Object, Boolean> resetVisited() {
      visited.clear();
      return visited;
    }

    Sample build() {
      return new Sample(sampled > 0 ? "structural" : "none", sampled, totalWeight, totalHeap);
    }
  }

  static Sample sample(
      Map<WindmillStateCache.StateId, WindmillStateCache.StateCacheEntry> entries, int maxSamples) {
    Accumulator acc = new Accumulator(maxSamples);
    if (acc.isDone()) {
      return acc.build();
    }
    for (Map.Entry<WindmillStateCache.StateId, WindmillStateCache.StateCacheEntry> entry :
        entries.entrySet()) {
      if (acc.isDone()) {
        break;
      }
      WindmillStateCache.StateId key = entry.getKey();
      WindmillStateCache.StateCacheEntry value = entry.getValue();
      if (key == null || value == null) {
        continue;
      }
      acc.recordScanned();
      IdentityHashMap<Object, Boolean> visited = acc.resetVisited();
      long keyWeight = key.getWeight();
      long valueWeight = value.getWeight();
      long keyHeap = estimateStateId(key, visited);
      long valueHeap = estimateStateCacheEntry(value, visited);
      if (valueHeap < 0L) {
        // Skip entries currently being mutated or owned by an in-flight work item.
        continue;
      }
      acc.add(keyWeight + valueWeight, CACHE_MAP_NODE_BYTES + keyHeap + valueHeap);
    }
    return acc.build();
  }

  private static long estimateStateId(
      WindmillStateCache.StateId id, IdentityHashMap<Object, Boolean> visited) {
    // Do NOT traverse id.forKey directly (its synthetic this$0 points to WindmillStateCache).
    long heap =
        STATE_ID_SHELL_BYTES
            + FOR_KEY_SHELL_BYTES
            + align8(OBJECT_HEADER_BYTES + 8L)
            + align8(ARRAY_HEADER_BYTES + (long) id.keyByteSize())
            + estimateObject(id.stateFamily(), 0, visited)
            + estimateObject(id.namespaceKey(), 0, visited);
    return Math.max(heap, id.getWeight());
  }

  private static long estimateStateCacheEntry(
      WindmillStateCache.StateCacheEntry entry, IdentityHashMap<Object, Boolean> visited) {
    long[] cellsHeap = new long[1];
    int[] cellCount = new int[1];
    boolean completed =
        entry.forEachCellForSizing(
            (state, reportedWeight) -> {
              long cellHeap = estimateCell(state, reportedWeight, visited);
              if (cellHeap < 0L) {
                return false;
              }
              cellsHeap[0] += cellHeap;
              cellCount[0]++;
              return true;
            });
    if (!completed) {
      return -1L;
    }
    return STATE_CACHE_ENTRY_SHELL_BYTES
        + HASH_MAP_SHELL_BYTES
        + HASH_MAP_BASE_TABLE_BYTES
        + (long) cellCount[0] * HASH_MAP_CELL_ENTRY_BYTES
        + cellsHeap[0];
  }

  /**
   * Estimates the retained heap of a single cached {@link State} wrapper and its owned in-memory
   * payload, excluding shared {@code Coder}/{@code CombineFn} references and never iterating lazy
   * {@link PagingIterable}s. Returns {@code -1} if the cell appears attached to an in-flight work
   * item or is concurrently modified during inspection.
   */
  static long estimateCell(
      @Nullable State state, long reportedWeight, IdentityHashMap<Object, Boolean> visited) {
    if (state == null) {
      return 0L;
    }
    if (state instanceof WindmillState && ((WindmillState) state).reader != null) {
      return -1L;
    }
    long safeWeight = Math.max(0L, reportedWeight);
    try {
      if (state instanceof WindmillValue) {
        @Nullable Object payload = ((WindmillValue<?>) state).getCachedValueForSizing();
        long payloadBytes = estimateObject(payload, 0, visited);
        return WINDMILL_STATE_SHELL_BYTES + Math.max(safeWeight, payloadBytes);
      }
      if (state instanceof WindmillWatermarkHold) {
        return WINDMILL_STATE_SHELL_BYTES + Math.max(safeWeight, 24L);
      }
      if (state instanceof WindmillCombiningState) {
        @Nullable WindmillBag<?> bag = ((WindmillCombiningState<?, ?, ?>) state).getBagForSizing();
        long bagBytes = estimateCell(bag, safeWeight, visited);
        return bagBytes < 0L ? -1L : 40L + bagBytes;
      }
      if (state instanceof WindmillBag) {
        @Nullable ConcatIterables<?> cached = ((WindmillBag<?>) state).getCachedValuesForSizing();
        if (cached == null) {
          return WINDMILL_STATE_SHELL_BYTES + safeWeight;
        }
        long[] payloadBytes = new long[] {CONCAT_ITERABLES_SHELL_BYTES};
        cached.forEachComponentForSizing(
            component -> {
              // Only traverse already-materialized Collections; never iterate PagingIterable or
              // arbitrary Iterables (which may trigger backend RPCs).
              if (component instanceof Collection) {
                payloadBytes[0] += estimateObject(component, 0, visited);
              }
            });
        return WINDMILL_STATE_SHELL_BYTES + Math.max(safeWeight, payloadBytes[0]);
      }
    } catch (ConcurrentModificationException e) {
      return -1L;
    }
    return WINDMILL_STATE_SHELL_BYTES + safeWeight;
  }

  private static long align8(long bytes) {
    return (bytes + 7L) & ~7L;
  }

  static long estimateObject(
      @Nullable Object obj, int depth, IdentityHashMap<Object, Boolean> visited) {
    if (obj == null || depth > MAX_DEPTH || visited.size() >= MAX_VISITED_OBJECTS) {
      return 0L;
    }
    if (visited.put(obj, Boolean.TRUE) != null) {
      return 0L;
    }
    if (obj instanceof String) {
      String s = (String) obj;
      return align8(OBJECT_HEADER_BYTES + 8L) + align8(ARRAY_HEADER_BYTES + (long) s.length());
    }
    if (obj instanceof ByteString) {
      return align8(OBJECT_HEADER_BYTES + 8L)
          + align8(ARRAY_HEADER_BYTES + (long) ((ByteString) obj).size());
    }
    if (obj instanceof InternedByteString) {
      // Shared interned key; only count reference overhead.
      return REF_BYTES;
    }
    if (obj instanceof Instant || obj instanceof Number || obj instanceof Boolean) {
      return 24L;
    }
    if (obj instanceof Optional) {
      Optional<?> opt = (Optional<?>) obj;
      return opt.isPresent() ? 16L + estimateObject(opt.get(), depth + 1, visited) : 0L;
    }
    if (obj instanceof byte[] || obj instanceof boolean[]) {
      int len = obj instanceof byte[] ? ((byte[]) obj).length : ((boolean[]) obj).length;
      return align8(ARRAY_HEADER_BYTES + (long) len);
    }
    if (obj instanceof char[] || obj instanceof short[]) {
      int len = obj instanceof char[] ? ((char[]) obj).length : ((short[]) obj).length;
      return align8(ARRAY_HEADER_BYTES + (long) len * 2L);
    }
    if (obj instanceof int[] || obj instanceof float[]) {
      int len = obj instanceof int[] ? ((int[]) obj).length : ((float[]) obj).length;
      return align8(ARRAY_HEADER_BYTES + (long) len * 4L);
    }
    if (obj instanceof long[] || obj instanceof double[]) {
      int len = obj instanceof long[] ? ((long[]) obj).length : ((double[]) obj).length;
      return align8(ARRAY_HEADER_BYTES + (long) len * 8L);
    }
    if (obj instanceof Object[]) {
      Object[] arr = (Object[]) obj;
      long bytes = align8(ARRAY_HEADER_BYTES + (long) arr.length * REF_BYTES);
      int limit = Math.min(arr.length, MAX_COLLECTION_ITEMS);
      long itemBytes = 0L;
      for (int i = 0; i < limit; i++) {
        itemBytes += estimateObject(arr[i], depth + 1, visited);
      }
      if (limit > 0 && arr.length > limit) {
        itemBytes += (itemBytes * (arr.length - limit)) / limit;
      }
      return bytes + itemBytes;
    }
    if (obj instanceof Map) {
      Map<?, ?> map = (Map<?, ?>) obj;
      int size = map.size();
      long bytes = 64L + align8((long) size * 32L);
      int sampled = 0;
      long itemBytes = 0L;
      for (Map.Entry<?, ?> e : map.entrySet()) {
        if (sampled >= MAX_COLLECTION_ITEMS) {
          break;
        }
        itemBytes += estimateObject(e.getKey(), depth + 1, visited);
        itemBytes += estimateObject(e.getValue(), depth + 1, visited);
        sampled++;
      }
      if (sampled > 0 && size > sampled) {
        itemBytes += (itemBytes * (size - sampled)) / sampled;
      }
      return bytes + itemBytes;
    }
    if (obj instanceof Collection) {
      Collection<?> col = (Collection<?>) obj;
      int size = col.size();
      long bytes = 40L + align8((long) size * REF_BYTES);
      int sampled = 0;
      long itemBytes = 0L;
      for (Object item : col) {
        if (sampled >= MAX_COLLECTION_ITEMS) {
          break;
        }
        itemBytes += estimateObject(item, depth + 1, visited);
        sampled++;
      }
      if (sampled > 0 && size > sampled) {
        itemBytes += (itemBytes * (size - sampled)) / sampled;
      }
      return bytes + itemBytes;
    }
    return 32L;
  }
}
