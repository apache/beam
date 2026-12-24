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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.CacheStats;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.math.LongMath;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.sdk.state.State;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Custom key-owned, size-tiered global LRU store for {@link WindmillStateCache}.
 *
 * <p>Layout:
 *
 * <ul>
 *   <li>{@code keyIndex} maps {@link WindmillComputationKey} strongly to {@link KeyEntry}. Empty
 *       keys are never inserted on {@link #forKey} (preventing unbounded retention on stateless
 *       stages that never call {@link #openFamily}/{@link FamilySession#persist}); a key is only
 *       published when {@code persist()} retains at least one window, and invalidation or {@code
 *       cacheToken} flips reclaim weight eagerly without weak-value orphans. A striped invalidation
 *       epoch array guards against an unindexed in-flight session publishing after a concurrent
 *       {@link #invalidate}.
 *   <li>Each {@link KeyEntry} inlines the single-{@code (stateFamily, window)} case, promotes to a
 *       {@link HashMap} for 2+ windows, and demotes back to the inline slot when drained to 1.
 *   <li>Each {@link WindowEntry} groups small cells ({@code weight <= largeCellThresholdBytes})
 *       into a single compact flat-array {@link SmallCellGroup} eviction node (so sibling tiny tags
 *       live and die together at 0 RTT; backing arrays shrink at {@code <= 25%} occupancy and add
 *       an auxiliary index map above {@code 32} tags), and detaches large cells into independent
 *       {@link LargeNode}s.
 *   <li>A single global weight budget (no Guava per-segment cap) drives 3 intrusive LRU lists with
 *       a soft floor for small cells: {@code largeWriteOnly}, {@code largeRead}, and {@code
 *       smallCells}. Large shrinkable cells ({@link WindmillMultimap}) are trimmed in place before
 *       being dropped.
 * </ul>
 *
 * <p>Locking &amp; staging: strict lock order {@code evictionLock -> synchronized(keyEntry)}. Never
 * acquire {@code evictionLock} while holding a {@link KeyEntry} monitor. During a work item, {@link
 * FamilySession#get} and {@link FamilySession#put} run without acquiring locks (relying on
 * single-threaded per-key execution) and stage mutations privately inside {@link FamilySession};
 * session-staged cell mutations are applied to shared {@link KeyEntry}/{@link WindowEntry}/{@link
 * SmallCellGroup}/{@link LargeNode} structures only inside {@link FamilySession#persist} under
 * {@code evictionLock} and {@code synchronized(keyEntry)} (lifecycle and eviction transitions also
 * mutate shared structures under those locks in {@link #forKey}, {@link #openFamily}, {@link
 * #invalidate}, and eviction/shrinking). Abandoning a session before {@code persist()} therefore
 * leaves shared state and LRU lists untouched.
 */
final class TieredWindmillStateCache {

  private static final Logger LOG = LoggerFactory.getLogger(TieredWindmillStateCache.class);

  private static final long MIN_LARGE_CELL_THRESHOLD_BYTES = 64L;
  private static final int MIN_SMALL_TIER_PERCENT = 10;
  private static final int MAX_SMALL_TIER_PERCENT = 90;

  // Approximate 64-bit HotSpot (compressed OOPs) container overheads in bytes.
  // KeyEntry (72) + CHM.Node (32) + slot (~8) + WindmillComputationKey (24) + ByteString/byte[]
  // (40).
  @VisibleForTesting static final long KEY_ENTRY_OVERHEAD = 176L;
  // HashMap (48) + Node[] header (16) when KeyEntry.windows or SmallCellGroup.tagIndex is
  // allocated.
  @VisibleForTesting static final long MULTI_WINDOW_MAP_BASE_OVERHEAD = 64L;
  // WindowKey (24) + HashMap.Node (32) + slot (~8) per window in KeyEntry.windows.
  @VisibleForTesting static final long MULTI_WINDOW_ENTRY_OVERHEAD = 64L;
  // SmallCellGroup (64) + 3 array headers (48) + WindowEntry (32).
  @VisibleForTesting static final long SMALL_CELL_GROUP_OVERHEAD = 144L;
  // Per backing-array capacity slot: tags[i] (4) + states[i] (4) + weights[i] (8).
  @VisibleForTesting static final long SMALL_CELL_SLOT_OVERHEAD = 16L;
  // HashMap.Node (32) + slot (~8) when SmallCellGroup.tagIndex is allocated (> 32 tags).
  @VisibleForTesting static final long SMALL_CELL_INDEX_ENTRY_OVERHEAD = 40L;
  // LargeNode (56) + HashMap.Node (32) + slot (8) + amortized HashMap/WindowEntry (32).
  @VisibleForTesting static final long LARGE_CELL_OVERHEAD = 128L;

  private static final int KEY_WINDOW_MAP_MIN_REHASH_PEAK = 32;

  private static final int SMALL_CELL_INITIAL_CAPACITY = 2;
  private static final int SMALL_CELL_MIN_SHRINK_CAPACITY = 8;
  private static final int SMALL_CELL_MAP_PROMOTE_THRESHOLD = 32;
  private static final int SMALL_CELL_MAP_DEMOTE_THRESHOLD = 16;
  private static final int PENDING_MAP_PROMOTE_THRESHOLD = 16;
  @VisibleForTesting static final int MAX_PINNED_SKIP = 256;
  private static final int INVALIDATION_EPOCH_STRIPES = 4096;
  private static final int TIER_COUNT = 3;

  @VisibleForTesting
  enum Tier {
    LARGE_WRITE_ONLY,
    LARGE_READ,
    SMALL_CELLS
  }

  private static final class WindowKey {
    final String stateFamily;
    final Object namespaceKey;
    final int hashCode;

    WindowKey(String stateFamily, Object namespaceKey) {
      this.stateFamily = stateFamily;
      this.namespaceKey = namespaceKey;
      this.hashCode = 31 * stateFamily.hashCode() + namespaceKey.hashCode();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof WindowKey)) {
        return false;
      }
      WindowKey o = (WindowKey) other;
      return hashCode == o.hashCode
          && stateFamily.equals(o.stateFamily)
          && namespaceKey.equals(o.namespaceKey);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }
  }

  // InternedByteString has a private constructor and only exposes canonical instances from Guava's
  // Interner, so reference equality matches equals() without dereferencing mismatched entries.
  @SuppressWarnings("ReferenceEquality")
  private static boolean sameTag(@Nullable InternedByteString a, InternedByteString b) {
    return a == b;
  }

  private static final class PendingKey {
    final Object namespaceKey;
    final InternedByteString tag;
    final int hashCode;

    PendingKey(Object namespaceKey, InternedByteString tag) {
      this.namespaceKey = namespaceKey;
      this.tag = tag;
      this.hashCode = 31 * namespaceKey.hashCode() + tag.hashCode();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof PendingKey)) {
        return false;
      }
      PendingKey o = (PendingKey) other;
      return sameTag(tag, o.tag) && hashCode == o.hashCode && namespaceKey.equals(o.namespaceKey);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }
  }

  private static final class PendingPut {
    final Object namespaceKey;
    final InternedByteString tag;
    State value;
    long weight;

    PendingPut(Object namespaceKey, InternedByteString tag, State value, long weight) {
      this.namespaceKey = namespaceKey;
      this.tag = tag;
      this.value = value;
      this.weight = weight;
    }
  }

  private abstract static class LruNode {
    final @Nullable WindowEntry windowEntry;
    @Nullable LruNode prev;
    @Nullable LruNode next;
    @Nullable Tier linkedTier;
    long linkedWeight;

    LruNode(@Nullable WindowEntry windowEntry) {
      this.windowEntry = windowEntry;
    }

    abstract long computedWeight();
  }

  private static final class LruSentinel extends LruNode {
    LruSentinel() {
      super(null);
    }

    @Override
    long computedWeight() {
      return 0L;
    }
  }

  private static final class LruList {
    final Tier tier;
    final LruNode head = new LruSentinel();
    final LruNode tail = new LruSentinel();
    // Exact unsigned 128-bit weight sum so large maxWeight values near Long.MAX_VALUE cannot wrap
    // negative before eviction runs.
    long totalWeightHigh;
    long totalWeightLow;
    long count;

    LruList(Tier tier) {
      this.tier = tier;
      head.next = tail;
      tail.prev = head;
    }

    private void addWeight(long delta) {
      long prev = totalWeightLow;
      totalWeightLow = prev + delta;
      if (Long.compareUnsigned(totalWeightLow, prev) < 0) {
        totalWeightHigh++;
      }
    }

    private void subtractWeight(long delta) {
      long prev = totalWeightLow;
      totalWeightLow = prev - delta;
      if (Long.compareUnsigned(totalWeightLow, prev) > 0) {
        totalWeightHigh--;
      }
    }

    long totalWeight() {
      return (totalWeightHigh > 0L || totalWeightLow < 0L) ? Long.MAX_VALUE : totalWeightLow;
    }

    void addFirst(LruNode node, long weight) {
      Preconditions.checkState(
          node.linkedTier == null && node.prev == null && node.next == null,
          "Node is already linked in tier %s",
          node.linkedTier);
      LruNode first = checkStateNotNull(head.next);
      node.prev = head;
      node.next = first;
      first.prev = node;
      head.next = node;
      node.linkedTier = tier;
      node.linkedWeight = weight;
      addWeight(weight);
      count++;
    }

    void remove(LruNode node) {
      Preconditions.checkState(
          node.linkedTier == tier, "Expected node in tier %s, found %s", tier, node.linkedTier);
      LruNode p = checkStateNotNull(node.prev);
      LruNode n = checkStateNotNull(node.next);
      p.next = n;
      n.prev = p;
      node.prev = null;
      node.next = null;
      node.linkedTier = null;
      subtractWeight(node.linkedWeight);
      node.linkedWeight = 0L;
      count--;
    }

    void moveToFirst(LruNode node) {
      Preconditions.checkState(
          node.linkedTier == tier, "Expected node in tier %s, found %s", tier, node.linkedTier);
      if (node.prev == head) {
        return;
      }
      LruNode p = checkStateNotNull(node.prev);
      LruNode n = checkStateNotNull(node.next);
      p.next = n;
      n.prev = p;
      LruNode first = checkStateNotNull(head.next);
      node.prev = head;
      node.next = first;
      first.prev = node;
      head.next = node;
    }

    void updateWeight(LruNode node, long newWeight) {
      Preconditions.checkState(
          node.linkedTier == tier, "Expected node in tier %s, found %s", tier, node.linkedTier);
      long oldWeight = node.linkedWeight;
      if (newWeight > oldWeight) {
        addWeight(newWeight - oldWeight);
      } else if (newWeight < oldWeight) {
        subtractWeight(oldWeight - newWeight);
      }
      node.linkedWeight = newWeight;
    }
  }

  static final class KeyEntry {
    final WindmillComputationKey computationKey;
    final long cacheToken;
    long workToken;
    final long birthEpoch;
    // Mutated under synchronized(this); volatile so evictOneFromLocked can pre-check without
    // locking.
    volatile int inFlight;
    // Set on LRU eviction or empty-key pruning (allows openFamily to replace with a fresh entry).
    volatile boolean evicted;
    // Set on explicit invalidate() or token mismatch (permanently blocks resurrection/publishing).
    volatile boolean invalidated;
    // True while stored in keyIndex; mutated under evictionLock + synchronized(this) (or in
    // unpinAfterFinish / eagerlyInvalidateKey fast paths when no LRU nodes exist).
    boolean indexed;
    // True while accountedKeyOverhead is charged to smallKeyOverheadWeight rather than
    // largeKeyOverheadWeight; guarded by evictionLock + synchronized(this).
    boolean accountedInSmallTier;
    // Number of attached WindowEntrys that currently hold a non-null smallCells group.
    int smallWindowCount;
    // Peak size of the promoted windows HashMap, used to rehash bloated tables after bursts.
    int peakWindowCount;
    @Nullable WindowEntry singleWindow;
    @Nullable HashMap<WindowKey, WindowEntry> windows;
    // Exact overhead currently contributed to smallKeyOverheadWeight or largeKeyOverheadWeight.
    long accountedKeyOverhead;

    KeyEntry(
        WindmillComputationKey computationKey, long cacheToken, long workToken, long birthEpoch) {
      this.computationKey = computationKey;
      this.cacheToken = cacheToken;
      this.workToken = workToken;
      this.birthEpoch = birthEpoch;
    }

    long keyOverhead() {
      return KEY_ENTRY_OVERHEAD + computationKey.key().size();
    }

    long keyAndMapOverhead() {
      if (!hasWindows()) {
        return 0L;
      }
      HashMap<WindowKey, WindowEntry> map = windows;
      if (map == null) {
        return keyOverhead();
      }
      return keyOverhead()
          + MULTI_WINDOW_MAP_BASE_OVERHEAD
          + (long) map.size() * MULTI_WINDOW_ENTRY_OVERHEAD;
    }

    boolean hasWindows() {
      return singleWindow != null || (windows != null && !windows.isEmpty());
    }

    @VisibleForTesting
    int windowCount() {
      if (windows != null) {
        return windows.size();
      }
      return singleWindow != null ? 1 : 0;
    }

    @Nullable WindowEntry getWindow(String stateFamily, Object namespaceKey) {
      WindowEntry single = singleWindow;
      if (single != null) {
        return (single.stateFamily.equals(stateFamily) && single.namespaceKey.equals(namespaceKey))
            ? single
            : null;
      }
      HashMap<WindowKey, WindowEntry> map = windows;
      return map == null ? null : map.get(new WindowKey(stateFamily, namespaceKey));
    }

    void putWindow(WindowEntry entry) {
      HashMap<WindowKey, WindowEntry> map = windows;
      if (map != null) {
        map.put(new WindowKey(entry.stateFamily, entry.namespaceKey), entry);
        peakWindowCount = Math.max(peakWindowCount, map.size());
        return;
      }
      WindowEntry single = singleWindow;
      if (single == null) {
        singleWindow = entry;
        return;
      }
      if (single.stateFamily.equals(entry.stateFamily)
          && single.namespaceKey.equals(entry.namespaceKey)) {
        singleWindow = entry;
        return;
      }
      HashMap<WindowKey, WindowEntry> promoted = Maps.newHashMapWithExpectedSize(2);
      promoted.put(new WindowKey(single.stateFamily, single.namespaceKey), single);
      promoted.put(new WindowKey(entry.stateFamily, entry.namespaceKey), entry);
      singleWindow = null;
      windows = promoted;
      peakWindowCount = 2;
    }

    void removeWindow(WindowEntry entry) {
      if (singleWindow == entry) {
        singleWindow = null;
        return;
      }
      HashMap<WindowKey, WindowEntry> map = windows;
      if (map != null) {
        if (!map.remove(new WindowKey(entry.stateFamily, entry.namespaceKey), entry)) {
          return;
        }
        int remaining = map.size();
        if (remaining == 0) {
          windows = null;
          peakWindowCount = 0;
        } else if (remaining == 1) {
          // Demote back to the inline slot so a prior multi-window burst does not retain its table.
          singleWindow = map.values().iterator().next();
          windows = null;
          peakWindowCount = 0;
        } else if (peakWindowCount >= KEY_WINDOW_MAP_MIN_REHASH_PEAK
            && remaining <= (peakWindowCount >>> 2)) {
          // Rehash so a persistent multi-window key drops a bloated HashMap table after a burst.
          try {
            HashMap<WindowKey, WindowEntry> compacted = Maps.newHashMapWithExpectedSize(remaining);
            compacted.putAll(map);
            windows = compacted;
            peakWindowCount = remaining;
          } catch (OutOfMemoryError ignored) {
            // Keep the already-updated map when optional compaction cannot allocate.
          }
        }
      }
    }

    boolean updateTokens(long cacheToken, long workToken) {
      if (this.cacheToken != cacheToken || workToken <= this.workToken) {
        return false;
      }
      this.workToken = workToken;
      return true;
    }
  }

  @VisibleForTesting
  static final class WindowEntry {
    final KeyEntry keyEntry;
    final String stateFamily;
    final Object namespaceKey;
    @Nullable SmallCellGroup smallCells;
    @Nullable HashMap<InternedByteString, LargeNode> largeCells;

    WindowEntry(KeyEntry keyEntry, String stateFamily, Object namespaceKey) {
      this.keyEntry = keyEntry;
      this.stateFamily = stateFamily;
      this.namespaceKey = namespaceKey;
    }

    void setSmallCells(@Nullable SmallCellGroup group) {
      boolean had = this.smallCells != null;
      boolean has = group != null;
      this.smallCells = group;
      if (!had && has) {
        keyEntry.smallWindowCount++;
      } else if (had && !has) {
        keyEntry.smallWindowCount--;
      }
    }

    boolean isEmpty() {
      return (smallCells == null || smallCells.size == 0)
          && (largeCells == null || largeCells.isEmpty());
    }
  }

  @VisibleForTesting
  static final class SmallCellGroup extends LruNode {
    @Nullable InternedByteString[] tags = new InternedByteString[SMALL_CELL_INITIAL_CAPACITY];
    @Nullable State[] states = new State[SMALL_CELL_INITIAL_CAPACITY];
    long[] weights = new long[SMALL_CELL_INITIAL_CAPACITY];
    int size;
    long payloadWeight;
    // Auxiliary tag -> array-index map built only when size exceeds
    // SMALL_CELL_MAP_PROMOTE_THRESHOLD
    // so windows with many small tags remain O(1) per lookup/update.
    @Nullable HashMap<InternedByteString, Integer> tagIndex;

    SmallCellGroup(WindowEntry windowEntry) {
      super(windowEntry);
    }

    private int indexOf(InternedByteString tag) {
      HashMap<InternedByteString, Integer> index = tagIndex;
      if (index != null) {
        Integer idx = index.get(tag);
        return idx == null ? -1 : idx;
      }
      for (int i = 0; i < size; i++) {
        if (sameTag(tags[i], tag)) {
          return i;
        }
      }
      return -1;
    }

    private void rebuildTagIndex() {
      HashMap<InternedByteString, Integer> index = Maps.newHashMapWithExpectedSize(size);
      for (int i = 0; i < size; i++) {
        InternedByteString t = checkStateNotNull(tags[i]);
        index.put(t, i);
      }
      tagIndex = index;
    }

    @Nullable State get(InternedByteString tag) {
      int i = indexOf(tag);
      return i >= 0 ? states[i] : null;
    }

    boolean matches(InternedByteString tag, State state, long weight) {
      int i = indexOf(tag);
      return i >= 0 && states[i] == state && weights[i] == weight;
    }

    @SuppressWarnings("nullness") // Arrays.copyOf preserves nullable element type at runtime.
    boolean put(InternedByteString tag, State state, long weight) {
      int i = indexOf(tag);
      if (i >= 0) {
        boolean changed = states[i] != state || weights[i] != weight;
        if (changed) {
          payloadWeight = LongMath.saturatedAdd(payloadWeight - weights[i], weight);
          states[i] = state;
          weights[i] = weight;
        }
        return changed;
      }
      if (size == tags.length) {
        int nextCap = tags.length * 2;
        @Nullable InternedByteString[] nextTags = Arrays.copyOf(tags, nextCap);
        @Nullable State[] nextStates = Arrays.copyOf(states, nextCap);
        long[] nextWeights = Arrays.copyOf(weights, nextCap);
        tags = nextTags;
        states = nextStates;
        weights = nextWeights;
      }
      HashMap<InternedByteString, Integer> index = tagIndex;
      if (index != null) {
        try {
          index.put(tag, size);
        } catch (OutOfMemoryError ignored) {
          // Drop the auxiliary index and fall back to linear scan under memory pressure.
          tagIndex = null;
        }
      }
      tags[size] = tag;
      states[size] = state;
      weights[size] = weight;
      payloadWeight = LongMath.saturatedAdd(payloadWeight, weight);
      size++;
      if (tagIndex == null && size > SMALL_CELL_MAP_PROMOTE_THRESHOLD) {
        try {
          rebuildTagIndex();
        } catch (OutOfMemoryError ignored) {
          // Defer auxiliary index promotion until allocation succeeds.
          tagIndex = null;
        }
      }
      return true;
    }

    @SuppressWarnings("nullness") // Arrays.copyOf preserves nullable element type at runtime.
    boolean remove(InternedByteString tag) {
      int i = indexOf(tag);
      if (i < 0) {
        return false;
      }
      payloadWeight -= weights[i];
      int last = size - 1;
      HashMap<InternedByteString, Integer> index = tagIndex;
      if (i != last) {
        InternedByteString movedTag = checkStateNotNull(tags[last]);
        tags[i] = movedTag;
        states[i] = states[last];
        weights[i] = weights[last];
        if (index != null) {
          try {
            index.put(movedTag, i);
          } catch (OutOfMemoryError ignored) {
            // Drop the auxiliary index if boxing i or resizing fails under memory pressure.
            tagIndex = null;
            index = null;
          }
        }
      }
      if (index != null) {
        index.remove(tag);
      }
      tags[last] = null;
      states[last] = null;
      weights[last] = 0L;
      size = last;
      if (tagIndex != null && size <= SMALL_CELL_MAP_DEMOTE_THRESHOLD) {
        tagIndex = null;
      }
      // Halve backing arrays at <= 25% occupancy (keeping hysteresis to avoid thrashing).
      // Skip when size == 0 because callers immediately discard an empty SmallCellGroup.
      int cap = tags.length;
      if (size > 0 && cap >= SMALL_CELL_MIN_SHRINK_CAPACITY && size <= (cap >>> 2)) {
        int nextCap = cap >>> 1;
        try {
          @Nullable InternedByteString[] nextTags = Arrays.copyOf(tags, nextCap);
          @Nullable State[] nextStates = Arrays.copyOf(states, nextCap);
          long[] nextWeights = Arrays.copyOf(weights, nextCap);
          tags = nextTags;
          states = nextStates;
          weights = nextWeights;
        } catch (OutOfMemoryError ignored) {
          // Retain the existing backing arrays when optional shrinking cannot allocate.
        }
      }
      return true;
    }

    @Override
    long computedWeight() {
      long indexOverhead =
          tagIndex == null
              ? 0L
              : MULTI_WINDOW_MAP_BASE_OVERHEAD + (long) size * SMALL_CELL_INDEX_ENTRY_OVERHEAD;
      long overhead =
          SMALL_CELL_GROUP_OVERHEAD + (long) tags.length * SMALL_CELL_SLOT_OVERHEAD + indexOverhead;
      return LongMath.saturatedAdd(overhead, payloadWeight);
    }
  }

  @VisibleForTesting
  static final class LargeNode extends LruNode {
    final InternedByteString tag;
    State state;
    long cellWeight;

    LargeNode(WindowEntry windowEntry, InternedByteString tag, State state, long cellWeight) {
      super(windowEntry);
      this.tag = tag;
      this.state = state;
      this.cellWeight = cellWeight;
    }

    @Override
    long computedWeight() {
      return LongMath.saturatedAdd(LARGE_CELL_OVERHEAD, cellWeight);
    }

    Tier desiredTier() {
      return desiredTier(state);
    }

    static Tier desiredTier(State state) {
      if (state instanceof WindmillState && !((WindmillState) state).isReadActive()) {
        return Tier.LARGE_WRITE_ONLY;
      }
      return Tier.LARGE_READ;
    }
  }

  private static final class Snapshot {
    final long totalWeight;
    final long smallBytes;
    final long largeWriteBytes;
    final long largeReadBytes;
    final long keyOverheadBytes;
    final long smallCount;
    final long largeWriteCount;
    final long largeReadCount;
    final long evictionsSmall;
    final long evictionsLargeWrite;
    final long evictionsLargeRead;
    final long shrinkCalls;
    final long shrinkBytes;
    final long eagerInvalidations;

    Snapshot(TieredWindmillStateCache cache) {
      this.totalWeight = cache.totalWeightLocked();
      this.smallBytes = cache.smallCells.totalWeight();
      this.largeWriteBytes = cache.largeWriteOnly.totalWeight();
      this.largeReadBytes = cache.largeRead.totalWeight();
      this.keyOverheadBytes = cache.smallKeyOverheadWeight + cache.largeKeyOverheadWeight;
      this.smallCount = cache.smallCells.count;
      this.largeWriteCount = cache.largeWriteOnly.count;
      this.largeReadCount = cache.largeRead.count;
      this.evictionsSmall = cache.evictionsSmall;
      this.evictionsLargeWrite = cache.evictionsLargeWrite;
      this.evictionsLargeRead = cache.evictionsLargeRead;
      this.shrinkCalls = cache.shrinkCalls;
      this.shrinkBytes = cache.shrinkBytes;
      this.eagerInvalidations = cache.eagerInvalidations;
    }

    long totalEvictions() {
      return evictionsSmall + evictionsLargeWrite + evictionsLargeRead;
    }
  }

  private final ConcurrentHashMap<WindmillComputationKey, KeyEntry> keyIndex;
  private final AtomicLongArray invalidationEpochs =
      new AtomicLongArray(INVALIDATION_EPOCH_STRIPES);
  private final long maxWeight;
  private final long largeCellThresholdBytes;
  private final int smallTierFloorPercent;
  private final long smallTierFloorBytes;
  private final ReentrantLock evictionLock = new ReentrantLock();

  // Guarded by evictionLock.
  private final LruList largeWriteOnly = new LruList(Tier.LARGE_WRITE_ONLY);
  private final LruList largeRead = new LruList(Tier.LARGE_READ);
  private final LruList smallCells = new LruList(Tier.SMALL_CELLS);
  private final LruList[] tierLists = new LruList[] {largeWriteOnly, largeRead, smallCells};
  private final @Nullable LruNode[] evictCursors = new LruNode[TIER_COUNT];
  private @Nullable ArrayList<KeyEntry> pendingIndexRemovals;
  // Overhead of indexed keys with at least one SmallCellGroup vs large-only keys, so large-only
  // keys cannot consume the small-tier floor.
  private long smallKeyOverheadWeight;
  private long largeKeyOverheadWeight;
  private long evictionsSmall;
  private long evictionsLargeWrite;
  private long evictionsLargeRead;
  private long shrinkCalls;
  private long shrinkBytes;
  private long eagerInvalidations;
  // Set only when eviction cannot satisfy maxWeight because remaining nodes are pinned, allowing
  // unpinAfterFinish() to trigger deferred eviction without a volatile write on normal evictions.
  private volatile boolean overBudget;

  private final LongAdder hits = new LongAdder();
  private final LongAdder misses = new LongAdder();
  private final LongAdder tryLockSkips = new LongAdder();

  TieredWindmillStateCache(
      long maxWeightBytes,
      long largeCellThresholdBytes,
      int smallTierFloorPercent,
      int concurrencyLevel) {
    Preconditions.checkArgument(
        maxWeightBytes >= 0L, "maxWeightBytes must be non-negative, got %s", maxWeightBytes);
    this.maxWeight = maxWeightBytes;
    if (largeCellThresholdBytes < MIN_LARGE_CELL_THRESHOLD_BYTES) {
      LOG.warn(
          "Clamping largeCellThresholdBytes from {} to minimum {}.",
          largeCellThresholdBytes,
          MIN_LARGE_CELL_THRESHOLD_BYTES);
      this.largeCellThresholdBytes = MIN_LARGE_CELL_THRESHOLD_BYTES;
    } else {
      this.largeCellThresholdBytes = largeCellThresholdBytes;
    }
    int clampedSmall =
        Math.max(MIN_SMALL_TIER_PERCENT, Math.min(MAX_SMALL_TIER_PERCENT, smallTierFloorPercent));
    if (clampedSmall != smallTierFloorPercent) {
      LOG.warn(
          "Clamping smallTierFloorPercent from {}% to {}% (valid range [{}, {}]).",
          smallTierFloorPercent, clampedSmall, MIN_SMALL_TIER_PERCENT, MAX_SMALL_TIER_PERCENT);
    }
    this.smallTierFloorPercent = clampedSmall;
    this.smallTierFloorBytes =
        (this.maxWeight / 100L) * clampedSmall + ((this.maxWeight % 100L) * clampedSmall) / 100L;
    this.keyIndex = new ConcurrentHashMap<>(1024, 0.75f, Math.max(4, concurrencyLevel));
  }

  private static int stripe(WindmillComputationKey key) {
    long shardingKey = key.shardingKey();
    int h = (int) (shardingKey ^ (shardingKey >>> 32)) ^ key.computationId().hashCode();
    h ^= (h >>> 16);
    return h & (INVALIDATION_EPOCH_STRIPES - 1);
  }

  private LruList listFor(Tier tier) {
    return tierLists[tier.ordinal()];
  }

  private LruList listForOrdinal(int ordinal) {
    return tierLists[ordinal];
  }

  private void unlinkNodeIfLinked(LruNode node) {
    Tier tier = node.linkedTier;
    if (tier != null) {
      listFor(tier).remove(node);
    }
  }

  private void upsertNodeLocked(LruNode node, Tier desired, long weight) {
    Tier current = node.linkedTier;
    if (current == desired) {
      LruList list = listFor(desired);
      list.updateWeight(node, weight);
      list.moveToFirst(node);
    } else {
      unlinkNodeIfLinked(node);
      listFor(desired).addFirst(node, weight);
    }
  }

  private void promoteTouchedNodeLocked(LruNode node) {
    Tier tier = node.linkedTier;
    if (tier == null) {
      return;
    }
    if (node instanceof LargeNode) {
      Tier desired = ((LargeNode) node).desiredTier();
      if (desired != tier) {
        long w = node.linkedWeight;
        listFor(tier).remove(node);
        listFor(desired).addFirst(node, w);
        return;
      }
    }
    listFor(tier).moveToFirst(node);
  }

  private long totalWeightLocked() {
    long total = LongMath.saturatedAdd(largeWriteOnly.totalWeight(), largeRead.totalWeight());
    total = LongMath.saturatedAdd(total, smallCells.totalWeight());
    total = LongMath.saturatedAdd(total, smallKeyOverheadWeight);
    return LongMath.saturatedAdd(total, largeKeyOverheadWeight);
  }

  /**
   * Returns {@code max(0, exactTotalWeight - maxWeight)} using exact unsigned 128-bit arithmetic,
   * saturated to {@link Long#MAX_VALUE}, so eviction remains accurate even when {@code maxWeight}
   * is at or near {@link Long#MAX_VALUE}.
   */
  private long excessWeightLocked() {
    long low = largeWriteOnly.totalWeightLow;
    long high = largeWriteOnly.totalWeightHigh;

    long next = low + largeRead.totalWeightLow;
    high += largeRead.totalWeightHigh + (Long.compareUnsigned(next, low) < 0 ? 1L : 0L);
    low = next;

    next = low + smallCells.totalWeightLow;
    high += smallCells.totalWeightHigh + (Long.compareUnsigned(next, low) < 0 ? 1L : 0L);
    low = next;

    next = low + smallKeyOverheadWeight;
    if (Long.compareUnsigned(next, low) < 0) {
      high++;
    }
    low = next;

    next = low + largeKeyOverheadWeight;
    if (Long.compareUnsigned(next, low) < 0) {
      high++;
    }
    low = next;

    if (high == 0L && Long.compareUnsigned(low, maxWeight) <= 0) {
      return 0L;
    }
    long diffLow = low - maxWeight;
    long diffHigh = high - (Long.compareUnsigned(low, maxWeight) < 0 ? 1L : 0L);
    return (diffHigh > 0L || diffLow < 0L) ? Long.MAX_VALUE : diffLow;
  }

  private void updateKeyOverheadLocked(KeyEntry keyEntry, long desiredOverhead, boolean inSmall) {
    if (desiredOverhead == keyEntry.accountedKeyOverhead
        && (desiredOverhead == 0L || inSmall == keyEntry.accountedInSmallTier)) {
      return;
    }
    if (keyEntry.accountedKeyOverhead > 0L) {
      if (keyEntry.accountedInSmallTier) {
        smallKeyOverheadWeight -= keyEntry.accountedKeyOverhead;
      } else {
        largeKeyOverheadWeight -= keyEntry.accountedKeyOverhead;
      }
    }
    if (desiredOverhead > 0L) {
      if (inSmall) {
        smallKeyOverheadWeight += desiredOverhead;
      } else {
        largeKeyOverheadWeight += desiredOverhead;
      }
    }
    keyEntry.accountedKeyOverhead = desiredOverhead;
    keyEntry.accountedInSmallTier = inSmall;
  }

  private void queuePendingIndexRemovalLocked(KeyEntry keyEntry) {
    ArrayList<KeyEntry> list = pendingIndexRemovals;
    if (list == null) {
      list = new ArrayList<>(4);
      pendingIndexRemovals = list;
    }
    list.add(keyEntry);
  }

  private void flushDeferredKeyRemovals(@Nullable ArrayList<KeyEntry> keys) {
    if (keys == null) {
      return;
    }
    for (int i = 0; i < keys.size(); i++) {
      KeyEntry ke = keys.get(i);
      keyIndex.remove(ke.computationKey, ke);
    }
  }

  private @Nullable ArrayList<KeyEntry> drainPendingIndexRemovalsLocked() {
    ArrayList<KeyEntry> drained = pendingIndexRemovals;
    pendingIndexRemovals = null;
    return drained;
  }

  KeyEntry forKey(WindmillComputationKey computationKey, long cacheToken, long workToken) {
    if (maxWeight <= 0L) {
      return new KeyEntry(computationKey, cacheToken, workToken, 0L);
    }
    KeyEntry existing = keyIndex.get(computationKey);
    if (existing != null) {
      synchronized (existing) {
        if (!existing.invalidated
            && !existing.evicted
            && existing.inFlight == 0
            && existing.updateTokens(cacheToken, workToken)) {
          // Retain existing.birthEpoch rather than refreshing it; refreshing between a concurrent
          // invalidate()'s epoch increment and keyIndex.remove() could allow a later openFamily()
          // to publish after invalidate() returned.
          return existing;
        }
      }
      // Stale token, already evicted/invalidated, or abandoned in-flight entry: detach and
      // invalidate rather than reusing or resetting inFlight.
      keyIndex.remove(computationKey, existing);
      eagerlyInvalidateKey(existing);
    }
    // Leave empty keys unindexed until persist() retains at least one window, preventing unbounded
    // keyIndex retention on stateless stages that call forKey() without forFamily()/persist().
    return new KeyEntry(
        computationKey, cacheToken, workToken, invalidationEpochs.get(stripe(computationKey)));
  }

  void invalidate(WindmillComputationKey computationKey) {
    invalidationEpochs.incrementAndGet(stripe(computationKey));
    KeyEntry removed = keyIndex.remove(computationKey);
    if (removed != null) {
      eagerlyInvalidateKey(removed);
    }
  }

  private void eagerlyInvalidateKey(KeyEntry keyEntry) {
    synchronized (keyEntry) {
      keyEntry.invalidated = true;
      if (keyEntry.evicted) {
        keyEntry.indexed = false;
        return;
      }
      if (!keyEntry.hasWindows() && keyEntry.accountedKeyOverhead == 0L) {
        keyEntry.evicted = true;
        keyEntry.indexed = false;
        return;
      }
    }
    evictionLock.lock();
    try {
      boolean counted = false;
      synchronized (keyEntry) {
        if (keyEntry.evicted) {
          keyEntry.indexed = false;
          return;
        }
        updateKeyOverheadLocked(keyEntry, 0L, false);
        counted = unlinkAllWindowsLocked(keyEntry);
        keyEntry.evicted = true;
        keyEntry.indexed = false;
        if (keyEntry.inFlight == 0) {
          keyEntry.singleWindow = null;
          keyEntry.windows = null;
          keyEntry.peakWindowCount = 0;
          keyEntry.smallWindowCount = 0;
        }
      }
      if (counted) {
        eagerInvalidations++;
      }
      if (overBudget && excessWeightLocked() == 0L) {
        overBudget = false;
      }
    } finally {
      evictionLock.unlock();
    }
  }

  private boolean unlinkAllWindowsLocked(KeyEntry keyEntry) {
    WindowEntry single = keyEntry.singleWindow;
    if (single != null) {
      unlinkWindowLocked(single);
      return true;
    }
    HashMap<WindowKey, WindowEntry> map = keyEntry.windows;
    if (map != null && !map.isEmpty()) {
      for (WindowEntry w : map.values()) {
        unlinkWindowLocked(w);
      }
      return true;
    }
    return false;
  }

  private void unlinkWindowLocked(WindowEntry w) {
    SmallCellGroup group = w.smallCells;
    if (group != null) {
      unlinkNodeIfLinked(group);
    }
    HashMap<InternedByteString, LargeNode> large = w.largeCells;
    if (large != null) {
      for (LargeNode ln : large.values()) {
        unlinkNodeIfLinked(ln);
      }
    }
  }

  private boolean publishIfNeededLocked(KeyEntry keyEntry) {
    if (keyEntry.indexed) {
      return true;
    }
    int s = stripe(keyEntry.computationKey);
    if (invalidationEpochs.get(s) != keyEntry.birthEpoch) {
      return false;
    }
    WindmillComputationKey k = keyEntry.computationKey;
    while (true) {
      KeyEntry raced = keyIndex.putIfAbsent(k, keyEntry);
      if (raced != null) {
        if (raced.evicted || raced.invalidated) {
          // Deferred removal from a prior eviction/invalidation has not completed yet.
          if (!keyIndex.replace(k, raced, keyEntry)) {
            continue;
          }
        } else {
          return false;
        }
      }
      break;
    }
    // Re-check epoch after publishing into keyIndex (StoreLoad fence via CHM write + volatile read)
    // so a concurrent invalidate() that missed keyIndex is never bypassed.
    if (invalidationEpochs.get(s) != keyEntry.birthEpoch) {
      keyIndex.remove(k, keyEntry);
      return false;
    }
    keyEntry.indexed = true;
    return true;
  }

  private void syncKeyEntryLifecycleLocked(KeyEntry keyEntry) {
    // Caller holds evictionLock and synchronized(keyEntry).
    if (keyEntry.evicted || keyEntry.invalidated) {
      return;
    }
    updateKeyOverheadLocked(keyEntry, keyEntry.keyAndMapOverhead(), keyEntry.smallWindowCount > 0);
    // Only mark evicted and queue keyIndex removal once no sibling FamilySession remains in flight.
    if (!keyEntry.hasWindows() && keyEntry.inFlight == 0) {
      keyEntry.evicted = true;
      if (keyEntry.indexed) {
        keyEntry.indexed = false;
        queuePendingIndexRemovalLocked(keyEntry);
      }
    }
  }

  private void evictIfNeededLocked() {
    if (excessWeightLocked() == 0L) {
      if (overBudget) {
        overBudget = false;
      }
      return;
    }
    evictCursors[Tier.LARGE_WRITE_ONLY.ordinal()] = largeWriteOnly.tail.prev;
    evictCursors[Tier.LARGE_READ.ordinal()] = largeRead.tail.prev;
    evictCursors[Tier.SMALL_CELLS.ordinal()] = smallCells.tail.prev;
    int maxSkips = MAX_PINNED_SKIP;
    int exhaustedMask = 0;
    boolean unbounded = false;
    boolean recheckedAfterOverBudget = false;
    try {
      while (true) {
        long needed = excessWeightLocked();
        if (needed == 0L) {
          if (overBudget) {
            overBudget = false;
          }
          break;
        }
        long smallTotal = LongMath.saturatedAdd(smallCells.totalWeight(), smallKeyOverheadWeight);
        long largeTotal =
            LongMath.saturatedAdd(
                LongMath.saturatedAdd(largeWriteOnly.totalWeight(), largeRead.totalWeight()),
                largeKeyOverheadWeight);
        boolean preferLarge =
            smallTotal <= smallTierFloorBytes || largeTotal > (maxWeight - smallTierFloorBytes);

        int first = preferLarge ? Tier.LARGE_WRITE_ONLY.ordinal() : Tier.SMALL_CELLS.ordinal();
        int second = preferLarge ? Tier.LARGE_READ.ordinal() : Tier.LARGE_WRITE_ONLY.ordinal();
        int third = preferLarge ? Tier.SMALL_CELLS.ordinal() : Tier.LARGE_READ.ordinal();

        boolean evicted = false;
        for (int pass = 0; pass < TIER_COUNT; pass++) {
          int tierIdx = (pass == 0) ? first : (pass == 1 ? second : third);
          int bit = 1 << tierIdx;
          if ((exhaustedMask & bit) != 0) {
            continue;
          }
          if (evictOneFromLocked(tierIdx, listForOrdinal(tierIdx), needed, maxSkips)) {
            evicted = true;
            break;
          }
          exhaustedMask |= bit;
        }
        if (!evicted) {
          if (!unbounded) {
            // All three tiers paused at MAX_PINNED_SKIP (or reached head). Resume from each saved
            // cursor without a skip cap so eviction cannot stall behind a run of pinned nodes.
            unbounded = true;
            maxSkips = Integer.MAX_VALUE;
            exhaustedMask = 0;
            boolean anyRemaining = false;
            for (int t = 0; t < TIER_COUNT; t++) {
              LruNode c = evictCursors[t];
              if (c == null || c == listForOrdinal(t).head) {
                exhaustedMask |= (1 << t);
              } else {
                anyRemaining = true;
              }
            }
            if (anyRemaining) {
              continue;
            }
          }
          if (!recheckedAfterOverBudget) {
            // Publish overBudget = true BEFORE one full Dekker re-scan of inFlight so a concurrent
            // unpinAfterFinish() cannot drop inFlight to 0 and miss overBudget.
            recheckedAfterOverBudget = true;
            overBudget = true;
            evictCursors[Tier.LARGE_WRITE_ONLY.ordinal()] = largeWriteOnly.tail.prev;
            evictCursors[Tier.LARGE_READ.ordinal()] = largeRead.tail.prev;
            evictCursors[Tier.SMALL_CELLS.ordinal()] = smallCells.tail.prev;
            exhaustedMask = 0;
            continue;
          }
          break;
        }
      }
    } finally {
      Arrays.fill(evictCursors, null);
      if (!overBudget && excessWeightLocked() > 0L) {
        overBudget = true;
      }
    }
  }

  private boolean evictOneFromLocked(int tierIdx, LruList list, long needed, int maxSkips) {
    int skipped = 0;
    LruNode cursor = evictCursors[tierIdx];
    while (cursor != null && cursor != list.head && skipped < maxSkips) {
      LruNode prev = cursor.prev;
      WindowEntry we = cursor.windowEntry;
      if (we == null) {
        cursor = prev;
        continue;
      }
      KeyEntry ke = we.keyEntry;
      if (ke.invalidated || ke.evicted) {
        unlinkNodeIfLinked(cursor);
        evictCursors[tierIdx] = prev;
        return true;
      }
      if (ke.inFlight > 0) {
        skipped++;
        cursor = prev;
        continue;
      }
      boolean handled = false;
      synchronized (ke) {
        if (ke.invalidated || ke.evicted) {
          unlinkNodeIfLinked(cursor);
          evictCursors[tierIdx] = prev;
          return true;
        }
        if (ke.inFlight > 0) {
          skipped++;
          cursor = prev;
          continue;
        }
        if (cursor instanceof LargeNode
            && tryShrinkLargeNodeLocked((LargeNode) cursor, list, needed)) {
          // Advance past cursor so a single eviction pass never invokes shrinkBy twice on one node.
          evictCursors[tierIdx] = prev;
          return true;
        }
        if (cursor instanceof SmallCellGroup || cursor instanceof LargeNode) {
          try {
            unlinkAndDetachNodeLocked(ke, cursor);
          } finally {
            syncKeyEntryLifecycleLocked(ke);
          }
          handled = true;
        }
      }
      if (handled) {
        if (list.tier == Tier.SMALL_CELLS) {
          evictionsSmall++;
        } else if (list.tier == Tier.LARGE_WRITE_ONLY) {
          evictionsLargeWrite++;
        } else {
          evictionsLargeRead++;
        }
        evictCursors[tierIdx] = prev;
        return true;
      }
      cursor = prev;
    }
    evictCursors[tierIdx] = cursor;
    return false;
  }

  private void unlinkAndDetachNodeLocked(KeyEntry ke, LruNode node) {
    unlinkNodeIfLinked(node);
    WindowEntry we = node.windowEntry;
    if (we != null) {
      if (we.smallCells == node) {
        we.setSmallCells(null);
      } else if (node instanceof LargeNode) {
        removeLargeNodeFromWindow(we, (LargeNode) node);
      }
      if (we.isEmpty()) {
        ke.removeWindow(we);
      }
    }
  }

  private boolean tryShrinkLargeNodeLocked(LargeNode ln, LruList list, long needed) {
    if (!(ln.state instanceof WindmillState)) {
      return false;
    }
    long targetFree = Math.max(needed, ln.cellWeight / 4L);
    // Drop the whole node in O(1) if shrinking cannot leave a viable large cell (also covers
    // ln.cellWeight <= largeCellThresholdBytes and needed >= ln.cellWeight since needed >= 1).
    if (ln.cellWeight - targetFree <= largeCellThresholdBytes) {
      return false;
    }
    WindmillState ws = (WindmillState) ln.state;
    long freed = ws.shrinkBy(targetFree);
    // Require a full targetFree reduction in one capped call so eviction never loops repeatedly
    // on a single huge HashMap-backed node (e.g., when WindmillMultimap hits MAX_SHRINK_REMOVALS).
    if (freed < targetFree || !ws.shouldRetainInCache() || freed >= ln.cellWeight) {
      return false;
    }
    ln.cellWeight -= freed;
    list.updateWeight(ln, ln.computedWeight());
    shrinkCalls++;
    shrinkBytes += freed;
    return true;
  }

  private static void removeLargeNodeFromWindow(WindowEntry we, LargeNode ln) {
    HashMap<InternedByteString, LargeNode> large = we.largeCells;
    if (large != null) {
      large.remove(ln.tag, ln);
      if (large.isEmpty()) {
        we.largeCells = null;
      }
    }
  }

  FamilySession openFamily(KeyEntry keyEntry, String stateFamily) {
    if (maxWeight <= 0L) {
      return new FamilySession(keyEntry, stateFamily, false);
    }
    synchronized (keyEntry) {
      if (!keyEntry.invalidated && !keyEntry.evicted) {
        keyEntry.inFlight++;
        return new FamilySession(keyEntry, stateFamily, true);
      }
      if (keyEntry.invalidated) {
        return new FamilySession(keyEntry, stateFamily, false);
      }
    }
    // Evicted (e.g., LRU eviction between forKey() and forFamily()), not explicitly invalidated.
    // Refuse to attach if an invalidation occurred on this stripe since forKey().
    if (invalidationEpochs.get(stripe(keyEntry.computationKey)) != keyEntry.birthEpoch) {
      return new FamilySession(keyEntry, stateFamily, false);
    }
    // Return a fresh unindexed KeyEntry carrying the original birthEpoch; WindmillStateCache.ForKey
    // updates its reference so sibling forFamily() calls in the same work item share this entry.
    KeyEntry fresh =
        new KeyEntry(
            keyEntry.computationKey, keyEntry.cacheToken, keyEntry.workToken, keyEntry.birthEpoch);
    fresh.inFlight = 1;
    return new FamilySession(fresh, stateFamily, true);
  }

  final class FamilySession {
    final KeyEntry keyEntry;
    private final String stateFamily;
    final boolean attached;
    private boolean finished;

    // 1-slot lookup cache to avoid allocating WindowKey on repeated accesses in the same window.
    private @Nullable Object lastNsKey;
    private @Nullable WindowEntry lastWindow;

    // Inline 1-slot + overflow list (plus lazy dedup set above 16) for read-touched nodes.
    private @Nullable LruNode singleTouchedNode;
    private @Nullable ArrayList<LruNode> touchedReadNodes;
    private @Nullable HashSet<LruNode> touchedReadSet;

    // Inline 1-slot + lazy overflow staging for pending puts (applied only inside persistDirty).
    private @Nullable Object pendingNs0;
    private @Nullable InternedByteString pendingTag0;
    private @Nullable State pendingVal0;
    private long pendingWeight0;
    private @Nullable ArrayList<PendingPut> pendingList;
    private @Nullable HashMap<PendingKey, PendingPut> pendingMap;

    FamilySession(KeyEntry keyEntry, String stateFamily, boolean attached) {
      this.keyEntry = keyEntry;
      this.stateFamily = stateFamily;
      this.attached = attached;
    }

    private void clearReferences() {
      lastNsKey = null;
      lastWindow = null;
      singleTouchedNode = null;
      touchedReadNodes = null;
      touchedReadSet = null;
      pendingNs0 = null;
      pendingTag0 = null;
      pendingVal0 = null;
      pendingList = null;
      pendingMap = null;
    }

    @VisibleForTesting
    boolean hasRetainedReferencesForTesting() {
      return lastNsKey != null
          || lastWindow != null
          || singleTouchedNode != null
          || touchedReadNodes != null
          || touchedReadSet != null
          || pendingNs0 != null
          || pendingTag0 != null
          || pendingVal0 != null
          || pendingList != null
          || pendingMap != null;
    }

    @VisibleForTesting
    int touchedNodeCountForTesting() {
      if (singleTouchedNode == null) {
        return 0;
      }
      return 1 + (touchedReadNodes == null ? 0 : touchedReadNodes.size());
    }

    private @Nullable WindowEntry findWindow(Object namespaceKey) {
      if (lastNsKey != null && lastNsKey.equals(namespaceKey)) {
        return lastWindow;
      }
      WindowEntry w = keyEntry.getWindow(stateFamily, namespaceKey);
      lastNsKey = namespaceKey;
      lastWindow = w;
      return w;
    }

    private void recordTouch(LruNode node) {
      LruNode single = singleTouchedNode;
      if (single == node) {
        return;
      }
      if (single == null) {
        singleTouchedNode = node;
        return;
      }
      HashSet<LruNode> set = touchedReadSet;
      if (set != null) {
        if (set.add(node)) {
          checkStateNotNull(touchedReadNodes).add(node);
        }
        return;
      }
      ArrayList<LruNode> list = touchedReadNodes;
      if (list == null) {
        list = new ArrayList<>(4);
        touchedReadNodes = list;
      } else {
        for (int i = 0; i < list.size(); i++) {
          if (list.get(i) == node) {
            return;
          }
        }
      }
      list.add(node);
      if (list.size() > PENDING_MAP_PROMOTE_THRESHOLD) {
        HashSet<LruNode> promoted = Sets.newHashSetWithExpectedSize(list.size());
        promoted.addAll(list);
        touchedReadSet = promoted;
      }
    }

    private @Nullable State findPending(Object nsKey, InternedByteString tag) {
      if (sameTag(pendingTag0, tag) && pendingNs0 != null && pendingNs0.equals(nsKey)) {
        return pendingVal0;
      }
      HashMap<PendingKey, PendingPut> map = pendingMap;
      if (map != null) {
        PendingPut p = map.get(new PendingKey(nsKey, tag));
        return p == null ? null : p.value;
      }
      ArrayList<PendingPut> list = pendingList;
      if (list != null) {
        for (int i = 0; i < list.size(); i++) {
          PendingPut p = list.get(i);
          if (sameTag(p.tag, tag) && p.namespaceKey.equals(nsKey)) {
            return p.value;
          }
        }
      }
      return null;
    }

    private void insertNewPending(
        Object nsKey,
        InternedByteString tag,
        State value,
        long weight,
        @Nullable PendingKey prebuiltKey) {
      if (pendingTag0 == null) {
        pendingNs0 = nsKey;
        pendingTag0 = tag;
        pendingVal0 = value;
        pendingWeight0 = weight;
        return;
      }
      PendingPut added = new PendingPut(nsKey, tag, value, weight);
      HashMap<PendingKey, PendingPut> map = pendingMap;
      if (map != null) {
        map.put(prebuiltKey != null ? prebuiltKey : new PendingKey(nsKey, tag), added);
        checkStateNotNull(pendingList).add(added);
        return;
      }
      ArrayList<PendingPut> list = pendingList;
      if (list == null) {
        list = new ArrayList<>(4);
        pendingList = list;
      }
      list.add(added);
      if (list.size() > PENDING_MAP_PROMOTE_THRESHOLD) {
        HashMap<PendingKey, PendingPut> promoted = Maps.newHashMapWithExpectedSize(list.size());
        for (int i = 0; i < list.size(); i++) {
          PendingPut p = list.get(i);
          promoted.put(new PendingKey(p.namespaceKey, p.tag), p);
        }
        pendingMap = promoted;
      }
    }

    @Nullable State get(StateNamespace namespace, InternedByteString encodedAddress) {
      Preconditions.checkState(!finished, "FamilySession has already been persisted.");
      if (!attached) {
        misses.increment();
        return null;
      }
      Object nsKey = namespace.getCacheKey();
      if (pendingTag0 != null) {
        State staged = findPending(nsKey, encodedAddress);
        if (staged != null) {
          hits.increment();
          return staged;
        }
      }
      WindowEntry w = findWindow(nsKey);
      if (w != null) {
        SmallCellGroup group = w.smallCells;
        if (group != null) {
          State s = group.get(encodedAddress);
          if (s != null) {
            hits.increment();
            recordTouch(group);
            return s;
          }
        }
        HashMap<InternedByteString, LargeNode> large = w.largeCells;
        if (large != null) {
          LargeNode ln = large.get(encodedAddress);
          if (ln != null) {
            hits.increment();
            recordTouch(ln);
            return ln.state;
          }
        }
      }
      misses.increment();
      return null;
    }

    void put(
        StateNamespace namespace, InternedByteString encodedAddress, State value, long weight) {
      Preconditions.checkState(!finished, "FamilySession has already been persisted.");
      Preconditions.checkArgument(weight >= 0L, "weight must be non-negative, got %s", weight);
      if (!attached || maxWeight <= 0L) {
        return;
      }
      Object nsKey = namespace.getCacheKey();
      // Single pending lookup: update in place if already staged, else reuse prebuiltKey on insert.
      @Nullable PendingKey prebuiltKey = null;
      if (pendingTag0 != null) {
        if (sameTag(pendingTag0, encodedAddress)
            && pendingNs0 != null
            && pendingNs0.equals(nsKey)) {
          pendingVal0 = value;
          pendingWeight0 = weight;
          return;
        }
        HashMap<PendingKey, PendingPut> map = pendingMap;
        if (map != null) {
          prebuiltKey = new PendingKey(nsKey, encodedAddress);
          PendingPut existing = map.get(prebuiltKey);
          if (existing != null) {
            existing.value = value;
            existing.weight = weight;
            return;
          }
        } else {
          ArrayList<PendingPut> list = pendingList;
          if (list != null) {
            for (int i = 0; i < list.size(); i++) {
              PendingPut p = list.get(i);
              if (sameTag(p.tag, encodedAddress) && p.namespaceKey.equals(nsKey)) {
                p.value = value;
                p.weight = weight;
                return;
              }
            }
          }
        }
      }
      // Fast path for unchanged cells (known not to be shadowed by any pending put above).
      WindowEntry w = findWindow(nsKey);
      if (w != null) {
        if (weight <= largeCellThresholdBytes) {
          SmallCellGroup group = w.smallCells;
          if (group != null && group.matches(encodedAddress, value, weight)) {
            recordTouch(group);
            return;
          }
        } else {
          HashMap<InternedByteString, LargeNode> large = w.largeCells;
          LargeNode ln = large == null ? null : large.get(encodedAddress);
          if (ln != null && ln.state == value && ln.cellWeight == weight) {
            recordTouch(ln);
            return;
          }
        }
      }
      insertNewPending(nsKey, encodedAddress, value, weight, prebuiltKey);
    }

    private boolean hasOversizedTouchedNode(long maxEntryBytesLimit) {
      if (maxEntryBytesLimit == Long.MAX_VALUE) {
        return false;
      }
      LruNode single = singleTouchedNode;
      if (single != null && single.computedWeight() > maxEntryBytesLimit) {
        return true;
      }
      ArrayList<LruNode> list = touchedReadNodes;
      if (list != null) {
        for (int i = 0; i < list.size(); i++) {
          if (list.get(i).computedWeight() > maxEntryBytesLimit) {
            return true;
          }
        }
      }
      return false;
    }

    void persist(long maxEntryBytesLimit) {
      if (finished) {
        return;
      }
      finished = true;
      try {
        if (!attached || maxWeight <= 0L) {
          return;
        }
        if (pendingTag0 == null && !hasOversizedTouchedNode(maxEntryBytesLimit)) {
          try {
            promoteTouchedReadOnly();
          } finally {
            unpinAfterFinish();
          }
          return;
        }
        persistDirty(maxEntryBytesLimit);
      } finally {
        // Release staged/touched/window references so pooled execution contexts holding a finished
        // ForKeyAndFamily do not retain evicted windows or rejected oversized State instances.
        clearReferences();
      }
    }

    private void promoteTouchedReadOnly() {
      LruNode single = singleTouchedNode;
      if (single == null) {
        return;
      }
      if (evictionLock.tryLock()) {
        try {
          if (!keyEntry.invalidated && !keyEntry.evicted) {
            promoteTouchedNodeLocked(single);
            ArrayList<LruNode> list = touchedReadNodes;
            if (list != null) {
              for (int i = 0; i < list.size(); i++) {
                promoteTouchedNodeLocked(list.get(i));
              }
            }
          }
        } finally {
          evictionLock.unlock();
        }
      } else {
        tryLockSkips.increment();
      }
    }

    private void persistDirty(long maxEntryBytesLimit) {
      long maxSingleNodeWeight =
          Math.min(maxEntryBytesLimit, Math.max(0L, maxWeight - keyEntry.keyOverhead()));
      boolean unpinned = false;
      @Nullable ArrayList<KeyEntry> keysToRemove = null;
      evictionLock.lock();
      try {
        synchronized (keyEntry) {
          try {
            boolean skip = keyEntry.invalidated || keyEntry.evicted;
            if (!skip
                && !keyEntry.indexed
                && invalidationEpochs.get(stripe(keyEntry.computationKey)) != keyEntry.birthEpoch) {
              keyEntry.invalidated = true;
              keyEntry.evicted = true;
              skip = true;
            }
            if (skip) {
              decrementInFlightLocked();
              unpinned = true;
              return;
            }
            // Reset 1-slot window cache and reuse it across pending puts to avoid repeated
            // WindowKey allocations under evictionLock.
            lastNsKey = null;
            lastWindow = null;
            InternedByteString tag0 = pendingTag0;
            if (tag0 != null) {
              applyPendingPutLocked(
                  checkStateNotNull(pendingNs0),
                  tag0,
                  checkStateNotNull(pendingVal0),
                  pendingWeight0,
                  maxSingleNodeWeight);
              ArrayList<PendingPut> list = pendingList;
              if (list != null) {
                for (int i = 0; i < list.size(); i++) {
                  PendingPut p = list.get(i);
                  applyPendingPutLocked(
                      p.namespaceKey, p.tag, p.value, p.weight, maxSingleNodeWeight);
                }
              }
            }
            LruNode single = singleTouchedNode;
            if (single != null) {
              processTouchedNodeLocked(single, maxEntryBytesLimit);
              ArrayList<LruNode> list = touchedReadNodes;
              if (list != null) {
                for (int i = 0; i < list.size(); i++) {
                  processTouchedNodeLocked(list.get(i), maxEntryBytesLimit);
                }
              }
            }
            decrementInFlightLocked();
            unpinned = true;
            if (!keyEntry.indexed && keyEntry.hasWindows()) {
              if (!publishIfNeededLocked(keyEntry)) {
                rollbackUnindexedLocked();
                return;
              }
            }
            if (keyEntry.indexed) {
              syncKeyEntryLifecycleLocked(keyEntry);
            }
          } catch (Throwable t) {
            if (!unpinned) {
              decrementInFlightLocked();
              unpinned = true;
            }
            if (!keyEntry.indexed) {
              rollbackUnindexedLocked();
            } else {
              syncKeyEntryLifecycleLocked(keyEntry);
            }
            if (excessWeightLocked() > 0L) {
              overBudget = true;
            }
            throw t;
          }
        }
        evictIfNeededLocked();
      } finally {
        keysToRemove = drainPendingIndexRemovalsLocked();
        evictionLock.unlock();
        if (!unpinned) {
          unpinAfterFinish();
        }
        flushDeferredKeyRemovals(keysToRemove);
      }
    }

    private void rollbackUnindexedLocked() {
      unlinkAllWindowsLocked(keyEntry);
      keyEntry.invalidated = true;
      keyEntry.evicted = true;
      if (keyEntry.inFlight == 0) {
        keyEntry.singleWindow = null;
        keyEntry.windows = null;
        keyEntry.peakWindowCount = 0;
        keyEntry.smallWindowCount = 0;
      }
    }

    @SuppressWarnings("NonAtomicVolatileUpdate") // Caller holds synchronized(keyEntry).
    private void decrementInFlightLocked() {
      Preconditions.checkState(
          keyEntry.inFlight > 0, "Expected inFlight > 0, got %s", keyEntry.inFlight);
      keyEntry.inFlight--;
      // Only clear window references once evicted is true (meaning all LRU nodes have already been
      // unlinked); invalidated alone can be observed before eagerlyInvalidateKey acquires
      // evictionLock.
      if (keyEntry.inFlight == 0 && keyEntry.evicted) {
        keyEntry.singleWindow = null;
        keyEntry.windows = null;
        keyEntry.peakWindowCount = 0;
        keyEntry.smallWindowCount = 0;
      }
    }

    private void cacheWindowSlot(Object nsKey, @Nullable WindowEntry w) {
      lastNsKey = nsKey;
      lastWindow = w;
    }

    private void applyPendingPutLocked(
        Object nsKey, InternedByteString tag, State value, long weight, long maxSingleNodeWeight) {
      if (weight > largeCellThresholdBytes) {
        applyLargePutLocked(nsKey, tag, value, weight, maxSingleNodeWeight);
      } else {
        applySmallPutLocked(nsKey, tag, value, weight, maxSingleNodeWeight);
      }
    }

    private void applyLargePutLocked(
        Object nsKey, InternedByteString tag, State value, long weight, long maxSingleNodeWeight) {
      long largeWeight = LongMath.saturatedAdd(LARGE_CELL_OVERHEAD, weight);
      WindowEntry w = findWindow(nsKey);
      if (w == null) {
        if (largeWeight > maxSingleNodeWeight) {
          return;
        }
        Tier desired = LargeNode.desiredTier(value);
        w = new WindowEntry(keyEntry, stateFamily, nsKey);
        LargeNode ln = new LargeNode(w, tag, value, weight);
        HashMap<InternedByteString, LargeNode> large = new HashMap<>(2);
        large.put(tag, ln);
        w.largeCells = large;
        keyEntry.putWindow(w);
        cacheWindowSlot(nsKey, w);
        upsertNodeLocked(ln, desired, largeWeight);
        return;
      }
      if (largeWeight > maxSingleNodeWeight) {
        removeSmallCellLocked(w, tag, maxSingleNodeWeight);
        removeLargeTagLocked(w, tag);
        if (w.isEmpty()) {
          keyEntry.removeWindow(w);
          cacheWindowSlot(nsKey, null);
        }
        return;
      }
      // Compute tier and perform all potentially throwing allocations before removing any replaced
      // small cell or mutating an existing LargeNode so an exception never leaves w empty/unlinked.
      Tier desired = LargeNode.desiredTier(value);
      HashMap<InternedByteString, LargeNode> large = w.largeCells;
      LargeNode ln = large == null ? null : large.get(tag);
      if (ln == null) {
        if (large == null) {
          large = new HashMap<>(2);
          ln = new LargeNode(w, tag, value, weight);
          large.put(tag, ln);
          w.largeCells = large;
        } else {
          ln = new LargeNode(w, tag, value, weight);
          large.put(tag, ln);
        }
      } else {
        ln.state = value;
        ln.cellWeight = weight;
      }
      removeSmallCellLocked(w, tag, maxSingleNodeWeight);
      upsertNodeLocked(ln, desired, largeWeight);
    }

    private void applySmallPutLocked(
        Object nsKey, InternedByteString tag, State value, long weight, long maxSingleNodeWeight) {
      WindowEntry w = findWindow(nsKey);
      boolean created = false;
      if (w == null) {
        w = new WindowEntry(keyEntry, stateFamily, nsKey);
        created = true;
      }
      SmallCellGroup group = w.smallCells;
      boolean createdGroup = false;
      if (group == null) {
        group = new SmallCellGroup(w);
        createdGroup = true;
      }
      group.put(tag, value, weight);
      // Defer removing a replaced large cell until group.put succeeds (cannot throw).
      if (!created) {
        removeLargeTagLocked(w, tag);
      }
      long gw = group.computedWeight();
      if (gw > maxSingleNodeWeight) {
        if (!createdGroup) {
          unlinkNodeIfLinked(group);
          w.setSmallCells(null);
        }
        if (!created && w.isEmpty()) {
          keyEntry.removeWindow(w);
          cacheWindowSlot(nsKey, null);
        }
        return;
      }
      if (created) {
        keyEntry.putWindow(w);
        cacheWindowSlot(nsKey, w);
      }
      if (createdGroup) {
        w.setSmallCells(group);
      }
      upsertNodeLocked(group, Tier.SMALL_CELLS, gw);
    }

    private void removeLargeTagLocked(WindowEntry w, InternedByteString tag) {
      HashMap<InternedByteString, LargeNode> large = w.largeCells;
      if (large != null) {
        LargeNode old = large.remove(tag);
        if (old != null) {
          unlinkNodeIfLinked(old);
        }
        if (large.isEmpty()) {
          w.largeCells = null;
        }
      }
    }

    private void removeSmallCellLocked(
        WindowEntry w, InternedByteString tag, long maxSingleNodeWeight) {
      SmallCellGroup group = w.smallCells;
      if (group == null || !group.remove(tag)) {
        return;
      }
      if (group.size == 0) {
        unlinkNodeIfLinked(group);
        w.setSmallCells(null);
        return;
      }
      long gw = group.computedWeight();
      if (gw > maxSingleNodeWeight) {
        unlinkNodeIfLinked(group);
        w.setSmallCells(null);
      } else if (group.linkedTier == Tier.SMALL_CELLS) {
        // Update weight without promoting untouched remaining small siblings to MRU head.
        smallCells.updateWeight(group, gw);
      } else {
        upsertNodeLocked(group, Tier.SMALL_CELLS, gw);
      }
    }

    private void processTouchedNodeLocked(LruNode node, long maxEntryBytesLimit) {
      if (node.linkedTier == null) {
        return;
      }
      if (maxEntryBytesLimit < Long.MAX_VALUE && node.computedWeight() > maxEntryBytesLimit) {
        unlinkAndDetachNodeLocked(keyEntry, node);
        return;
      }
      promoteTouchedNodeLocked(node);
    }

    private void unpinAfterFinish() {
      boolean removeFromIndex = false;
      boolean droppedToZero;
      synchronized (keyEntry) {
        decrementInFlightLocked();
        droppedToZero = keyEntry.inFlight == 0;
        if (droppedToZero
            && !keyEntry.invalidated
            && !keyEntry.evicted
            && keyEntry.indexed
            && !keyEntry.hasWindows()
            && keyEntry.accountedKeyOverhead == 0L) {
          keyEntry.evicted = true;
          keyEntry.indexed = false;
          removeFromIndex = true;
        }
      }
      if (removeFromIndex) {
        keyIndex.remove(keyEntry.computationKey, keyEntry);
      }
      if (droppedToZero && overBudget) {
        @Nullable ArrayList<KeyEntry> keysToRemove = null;
        evictionLock.lock();
        try {
          if (overBudget) {
            evictIfNeededLocked();
          }
        } finally {
          keysToRemove = drainPendingIndexRemovalsLocked();
          evictionLock.unlock();
          flushDeferredKeyRemovals(keysToRemove);
        }
      }
    }
  }

  long getWeight() {
    evictionLock.lock();
    try {
      return totalWeightLocked();
    } finally {
      evictionLock.unlock();
    }
  }

  @VisibleForTesting
  long getKeyCount() {
    return keyIndex.size();
  }

  CacheStats getStats() {
    long totalEvict;
    evictionLock.lock();
    try {
      totalEvict = evictionsSmall + evictionsLargeWrite + evictionsLargeRead;
    } finally {
      evictionLock.unlock();
    }
    return new CacheStats(hits.sum(), misses.sum(), 0L, 0L, 0L, totalEvict);
  }

  @VisibleForTesting
  long getShrinkCalls() {
    evictionLock.lock();
    try {
      return shrinkCalls;
    } finally {
      evictionLock.unlock();
    }
  }

  @VisibleForTesting
  long getShrinkBytes() {
    evictionLock.lock();
    try {
      return shrinkBytes;
    } finally {
      evictionLock.unlock();
    }
  }

  @VisibleForTesting
  long getEagerInvalidations() {
    evictionLock.lock();
    try {
      return eagerInvalidations;
    } finally {
      evictionLock.unlock();
    }
  }

  private Snapshot snapshot() {
    evictionLock.lock();
    try {
      return new Snapshot(this);
    } finally {
      evictionLock.unlock();
    }
  }

  void appendSummaryHtml(PrintWriter response, long maxCachedEntryBytes) {
    Snapshot snap = snapshot();
    long megabytes = WindmillStateCache.MEGABYTES;
    CacheStats stats = new CacheStats(hits.sum(), misses.sum(), 0L, 0L, 0L, snap.totalEvictions());
    WindmillStateCache.appendSummaryHeaderHtml(response, "Tiered", stats.hitRate());
    response.println(
        "<tr><th>Evictions</th><td>"
            + snap.totalEvictions()
            + " (small="
            + snap.evictionsSmall
            + ", largeWrite="
            + snap.evictionsLargeWrite
            + ", largeRead="
            + snap.evictionsLargeRead
            + ")</td></tr>");
    response.println(
        "<tr><th>Entries</th><td>smallCells="
            + snap.smallCount
            + ", largeWrite="
            + snap.largeWriteCount
            + ", largeRead="
            + snap.largeReadCount
            + "</td></tr>");
    response.println("<tr><th>Weight</th><td>" + snap.totalWeight / megabytes + "MB</td></tr>");
    response.println(
        "<tr><th>Tier Weights</th><td>small="
            + snap.smallBytes / megabytes
            + "MB, largeWrite="
            + snap.largeWriteBytes / megabytes
            + "MB, largeRead="
            + snap.largeReadBytes / megabytes
            + "MB, keyOverhead="
            + snap.keyOverheadBytes / megabytes
            + "MB</td></tr>");
    response.println(
        "<tr><th>Shrinks</th><td>"
            + snap.shrinkCalls
            + " ("
            + snap.shrinkBytes
            + " bytes freed)</td></tr>");
    response.println(
        "<tr><th>Eager Invalidations</th><td>" + snap.eagerInvalidations + "</td></tr>");
    response.println(
        "<tr><th>Read-Only tryLock Skips</th><td>" + tryLockSkips.sum() + "</td></tr>");
    response.println(
        "<tr><th>Tier Config</th><td>largeCellThreshold="
            + largeCellThresholdBytes
            + "B, smallTierFloor="
            + smallTierFloorPercent
            + "%</td></tr>");
    WindmillStateCache.appendSummaryFooterHtml(
        response, maxWeight, keyIndex.size(), maxCachedEntryBytes);
    response.println("</table><br>");
  }
}
