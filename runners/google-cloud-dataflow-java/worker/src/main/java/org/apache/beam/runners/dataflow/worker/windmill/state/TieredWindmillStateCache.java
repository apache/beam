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
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillState.ReadIndication;
import org.apache.beam.sdk.state.State;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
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
 *   <li>A single global weight budget (no Guava per-segment cap) drives intrusive LRU lists that
 *       together behave as one global LRU: every node records when it was last touched and the
 *       victim is the oldest list tail (see {@link TieredCachePolicy}). Two bounded deviations
 *       apply: small-cell groups are not evicted while they total at most a few percent of the
 *       budget; and small-cell groups that have shown re-reference (a cell was read in a later work
 *       item than the one that cached the group, or a read had to fetch existing contents back from
 *       Windmill) may be retained longer by a bonus that {@link TieredCacheBonusTuner} chooses
 *       online against the plain-LRU baseline. Large shrinkable cells ({@link WindmillMultimap},
 *       {@link WindmillOrderedList}) are trimmed in place before being dropped.
 *   <li>Weights mirror the Guava-backed cache (per-window {@code StateId} and {@code
 *       StateCacheEntry} overhead, per-cell hash-map entry overhead) so that a given cache size
 *       holds the same entries on either backend.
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
  private static final int MAX_SMALL_PROTECT_PERCENT = 50;
  private static final int MIN_TRACKED_ONLY_CAP_PERCENT = 1;
  private static final int MAX_TRACKED_ONLY_CAP_PERCENT = 50;

  // Weights mirror the Guava-backed WindmillStateCache so that a given cache size holds the same
  // entries on either backend. Each (key, stateFamily, window) is charged what Guava charges for
  // its StateId and StateCacheEntry (the short stateFamily name is not counted), and each cell its
  // weight plus one hash-map entry.
  @VisibleForTesting
  static final long WINDOW_OVERHEAD =
      WindmillStateCache.PER_STATE_ID_OVERHEAD + WindmillStateCache.PER_CACHE_ENTRY_OVERHEAD;

  @VisibleForTesting static final long CELL_OVERHEAD = WindmillStateCache.HASH_MAP_ENTRY_OVERHEAD;

  private static final long TRACKED_META_OVERHEAD = 64L;
  private static final long TRACKED_NON_EMPTY_ENTRY_OVERHEAD = 64L;
  @VisibleForTesting static final int MAX_TRACKED_NON_EMPTY_ENTRIES = 1024;

  // Approximate 64-bit HotSpot (compressed OOPs) container overheads used by structural heap
  // sampling in sampleHeapToWeight().
  private static final long HEAP_KEY_ENTRY_OVERHEAD = 160L;
  private static final long HEAP_SMALL_CELL_GROUP_OVERHEAD = 128L;
  private static final long HEAP_SMALL_CELL_SLOT_OVERHEAD = 16L;
  private static final long HEAP_LARGE_CELL_OVERHEAD = 128L;

  // Sentinel stored in FamilySession pending staging slots for remove() calls.
  private static final State PENDING_REMOVE =
      new State() {
        @Override
        public void clear() {}
      };

  // Budgets above this are never under pressure in practice; the bonus tuner is not created for
  // them so that its scaled sums cannot overflow.
  private static final long MAX_TUNED_WEIGHT_BYTES = 1L << 50;

  private static final int KEY_WINDOW_MAP_MIN_REHASH_PEAK = 32;

  private static final int SMALL_CELL_INITIAL_CAPACITY = 2;
  private static final int SMALL_CELL_MIN_SHRINK_CAPACITY = 8;
  private static final int SMALL_CELL_MAP_PROMOTE_THRESHOLD = 32;
  private static final int SMALL_CELL_MAP_DEMOTE_THRESHOLD = 16;
  private static final int PENDING_MAP_PROMOTE_THRESHOLD = 16;
  @VisibleForTesting static final int MAX_PINNED_SKIP = 256;
  private static final int INVALIDATION_EPOCH_STRIPES = 4096;
  private static final int POLICY_TIER_COUNT = TieredCachePolicy.LIST_COUNT;

  /**
   * Eviction lists: indices {@code 0 .. TieredCachePolicy.LIST_COUNT - 1} match {@link
   * TieredCachePolicy}, followed by {@link #TRACKED_ONLY} for empty {@code is_new_key}-tracked
   * keys.
   */
  @VisibleForTesting
  enum Tier {
    LARGE,
    SMALL_NEW,
    SMALL_PROVEN_0,
    SMALL_PROVEN_1,
    SMALL_PROVEN_2,
    SMALL_PROVEN_3,
    SMALL_PROVEN_4,
    TRACKED_ONLY;

    boolean isSmall() {
      return ordinal() >= TieredCachePolicy.SMALL_NEW && ordinal() < POLICY_TIER_COUNT;
    }
  }

  private static final Tier[] TIERS = Tier.values();
  private static final int TIER_COUNT = TIERS.length;
  private static final int TRACKED_ONLY_ORDINAL = Tier.TRACKED_ONLY.ordinal();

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
    // Strongest read indication the cell reported in this work item.
    ReadIndication read;

    PendingPut(
        Object namespaceKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read) {
      this.namespaceKey = namespaceKey;
      this.tag = tag;
      this.value = value;
      this.weight = weight;
      this.read = read;
    }
  }

  private abstract static class LruNode {
    final @Nullable WindowEntry windowEntry;
    @Nullable LruNode prev;
    @Nullable LruNode next;
    @Nullable Tier linkedTier;
    long linkedWeight;
    // Logical time of the last promotion; guarded by evictionLock.
    long lastTouch;
    // Strongest read indication reported by this node's unchanged cells in the owning work item;
    // consumed when that work item persists. Only accessed by the thread processing the owning key.
    ReadIndication sessionRead = ReadIndication.NOT_READ;
    // Bytes of the unchanged cells that reported being read in the owning work item.
    long sessionReadBytes;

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

  static final class KeyEntry extends LruNode {
    final WindmillComputationKey computationKey;
    final long cacheToken;
    long workToken;
    final long birthEpoch;
    // Well-mixed identity from which the identities of this key's windows are derived.
    final long keyHash;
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
    // True while is_new_key emptiness tracking remains valid for this key.
    boolean tracked;
    // True while this KeyEntry node is linked in trackedOnly; guarded by evictionLock +
    // synchronized(this) on writes and synchronized(this) on reads.
    boolean inTrackedOnly;
    @Nullable Set<WindowKey> nonEmptyEntries;
    // Number of attached WindowEntrys that currently hold a non-null smallCells group.
    int smallWindowCount;
    // Peak size of the promoted windows HashMap, used to rehash bloated tables after bursts.
    int peakWindowCount;
    @Nullable WindowEntry singleWindow;
    @Nullable HashMap<WindowKey, WindowEntry> windows;
    // Exact overhead currently contributed to smallKeyOverheadWeight or largeKeyOverheadWeight.
    long accountedKeyOverhead;

    KeyEntry(
        WindmillComputationKey computationKey,
        long cacheToken,
        long workToken,
        long birthEpoch,
        boolean tracked) {
      super(null);
      this.computationKey = computationKey;
      this.cacheToken = cacheToken;
      this.workToken = workToken;
      this.birthEpoch = birthEpoch;
      this.tracked = tracked;
      this.keyHash =
          TieredCachePolicy.mix64(
              computationKey.shardingKey() * 0x9E3779B97F4A7C15L
                  + 31L * computationKey.computationId().hashCode()
                  + computationKey.key().hashCode());
    }

    @Override
    long computedWeight() {
      return trackedOnlyWeight();
    }

    /** Overhead charged for each of this key's windows. */
    long keyOverhead() {
      return WINDOW_OVERHEAD + computationKey.key().size();
    }

    long trackedOnlyWeight() {
      int nonEmpty = nonEmptyEntries == null ? 0 : nonEmptyEntries.size();
      return keyOverhead()
          + TRACKED_META_OVERHEAD
          + (long) nonEmpty * TRACKED_NON_EMPTY_ENTRY_OVERHEAD;
    }

    long keyAndMapOverhead() {
      return (long) windowCount() * keyOverhead();
    }

    boolean hasWindows() {
      return singleWindow != null || (windows != null && !windows.isEmpty());
    }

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

    boolean isNonEmptyEntry(String stateFamily, Object namespaceKey) {
      return nonEmptyEntries != null
          && nonEmptyEntries.contains(new WindowKey(stateFamily, namespaceKey));
    }

    void markNonEmptyEntry(String stateFamily, Object namespaceKey) {
      if (!tracked) {
        return;
      }
      Set<WindowKey> entries = nonEmptyEntries;
      if (entries == null) {
        entries = new HashSet<>(4);
        nonEmptyEntries = entries;
      }
      entries.add(new WindowKey(stateFamily, namespaceKey));
      if (entries.size() > MAX_TRACKED_NON_EMPTY_ENTRIES) {
        tracked = false;
        entries.clear();
        nonEmptyEntries = null;
      }
    }

    void removeNonEmptyEntry(String stateFamily, Object namespaceKey) {
      if (nonEmptyEntries != null) {
        nonEmptyEntries.remove(new WindowKey(stateFamily, namespaceKey));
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
    // Stable identity of this (key, stateFamily, window).
    final long hash;
    boolean complete;
    @Nullable SmallCellGroup smallCells;
    @Nullable HashMap<InternedByteString, LargeNode> largeCells;

    WindowEntry(KeyEntry keyEntry, String stateFamily, Object namespaceKey, boolean complete) {
      this.keyEntry = keyEntry;
      this.stateFamily = stateFamily;
      this.namespaceKey = namespaceKey;
      this.hash = TieredCachePolicy.windowHash(keyEntry.keyHash, stateFamily, namespaceKey);
      this.complete = complete;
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

    boolean allCellsKnownEmpty() {
      boolean hasAny = false;
      if (smallCells != null && smallCells.size > 0) {
        hasAny = true;
        if (!smallCells.allKnownEmpty) {
          return false;
        }
      }
      if (largeCells != null && !largeCells.isEmpty()) {
        hasAny = true;
        for (LargeNode ln : largeCells.values()) {
          if (!isKnownEmpty(ln.state)) {
            return false;
          }
        }
      }
      return hasAny;
    }
  }

  @VisibleForTesting
  static final class SmallCellGroup extends LruNode {
    @Nullable InternedByteString[] tags = new InternedByteString[SMALL_CELL_INITIAL_CAPACITY];
    @Nullable State[] states = new State[SMALL_CELL_INITIAL_CAPACITY];
    long[] weights = new long[SMALL_CELL_INITIAL_CAPACITY];
    int size;
    long payloadWeight;
    // Number of cells whose weight exceeds their tag, i.e. that hold a non-empty value.
    int nonEmptyCells;
    boolean allKnownEmpty = true;
    // Whether this group has shown re-reference: one of its cells was read in a work item after
    // the one that created the group, or a read had to fetch existing contents from Windmill.
    // Guarded by evictionLock.
    boolean proven;
    // Logical time at which this group was created. Guarded by evictionLock.
    long birthClock;
    // Auxiliary tag -> array-index map built only when size exceeds
    // SMALL_CELL_MAP_PROMOTE_THRESHOLD
    // so windows with many small tags remain O(1) per lookup/update.
    @Nullable HashMap<InternedByteString, Integer> tagIndex;

    SmallCellGroup(WindowEntry windowEntry) {
      super(windowEntry);
    }

    private static boolean isNonEmpty(InternedByteString tag, long weight) {
      return weight > tag.byteString().size();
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
          if (isNonEmpty(tag, weights[i])) {
            nonEmptyCells--;
          }
          if (isNonEmpty(tag, weight)) {
            nonEmptyCells++;
          }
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
      if (isNonEmpty(tag, weight)) {
        nonEmptyCells++;
      }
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
      if (isNonEmpty(tag, weights[i])) {
        nonEmptyCells--;
      }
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

    boolean recomputeAllKnownEmpty() {
      for (int i = 0; i < size; i++) {
        if (!isKnownEmpty(checkStateNotNull(states[i]))) {
          allKnownEmpty = false;
          return false;
        }
      }
      allKnownEmpty = size > 0;
      return allKnownEmpty;
    }

    @Override
    long computedWeight() {
      return LongMath.saturatedAdd((long) size * CELL_OVERHEAD, payloadWeight);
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
      return LongMath.saturatedAdd(CELL_OVERHEAD, cellWeight);
    }
  }

  private static boolean isKnownEmpty(State state) {
    return state instanceof WindmillState && ((WindmillState) state).isKnownEmptyInBackend();
  }

  private static final class Snapshot {
    final long totalWeight;
    final long smallBytes;
    final long largeBytes;
    final long trackedOnlyBytes;
    final long keyOverheadBytes;
    final long smallCount;
    final long smallProvenCount;
    final long largeCount;
    final long trackedOnlyCount;
    final long evictionsSmall;
    final long evictionsLarge;
    final long evictionsTrackedOnly;
    final long shrinkCalls;
    final long shrinkBytes;
    final long eagerInvalidations;
    final String bonusDescription;

    Snapshot(TieredWindmillStateCache cache) {
      this.totalWeight = cache.totalWeightLocked();
      long small = 0L;
      long smallNodes = 0L;
      long provenNodes = 0L;
      for (int t = TieredCachePolicy.SMALL_NEW; t < POLICY_TIER_COUNT; t++) {
        small = LongMath.saturatedAdd(small, cache.tierLists[t].totalWeight());
        smallNodes += cache.tierLists[t].count;
        if (t >= TieredCachePolicy.SMALL_PROVEN_BASE) {
          provenNodes += cache.tierLists[t].count;
        }
      }
      this.smallBytes = small;
      this.smallCount = smallNodes;
      this.smallProvenCount = provenNodes;
      this.largeBytes = cache.tierLists[TieredCachePolicy.LARGE].totalWeight();
      this.largeCount = cache.tierLists[TieredCachePolicy.LARGE].count;
      this.trackedOnlyBytes = cache.trackedOnly.totalWeight();
      this.trackedOnlyCount = cache.trackedOnly.count;
      this.keyOverheadBytes = cache.smallKeyOverheadWeight + cache.largeKeyOverheadWeight;
      this.evictionsSmall = cache.evictionsSmall;
      this.evictionsLarge = cache.evictionsLarge;
      this.evictionsTrackedOnly = cache.evictionsTrackedOnly;
      this.shrinkCalls = cache.shrinkCalls;
      this.shrinkBytes = cache.shrinkBytes;
      this.eagerInvalidations = cache.eagerInvalidations;
      TieredCacheBonusTuner t = cache.tuner;
      this.bonusDescription =
          t == null ? "fixed bonusBytes=" + cache.currentBonusBytes() : "adaptive " + t.describe();
    }

    long totalEvictions() {
      return evictionsSmall + evictionsLarge + evictionsTrackedOnly;
    }
  }

  private final ConcurrentHashMap<WindmillComputationKey, KeyEntry> keyIndex;
  private final AtomicLongArray invalidationEpochs =
      new AtomicLongArray(INVALIDATION_EPOCH_STRIPES);
  private final long maxWeight;
  private final long largeCellThresholdBytes;
  private final int smallProtectPercent;
  private final long smallProtectBytes;
  // Bonus applied when the tuner is disabled; negative when the tuner chooses it.
  private final long fixedBonusBytes;
  private final int trackedOnlyCapPercent;
  private final long trackedOnlyCapBytes;
  private final boolean enableCacheHygiene;
  private final boolean enableTrackedNewKeys;
  private final @Nullable TieredCacheBonusTuner tuner;
  private final ReentrantLock evictionLock = new ReentrantLock();

  // Guarded by evictionLock.
  private final LruList[] tierLists = new LruList[TIER_COUNT];
  private final LruList trackedOnly;
  private final @Nullable LruNode[] evictCursors = new LruNode[TIER_COUNT];
  private final long[] victimAges = new long[POLICY_TIER_COUNT];
  private final double[] victimMultipliers = new double[POLICY_TIER_COUNT];
  // Logical time, advanced once per persisting work item.
  private long clock;
  private @Nullable ArrayList<KeyEntry> pendingIndexRemovals;
  // Overhead of indexed keys with at least one SmallCellGroup vs large-only keys, so that the
  // overhead of large-only keys does not count toward protected small state.
  private long smallKeyOverheadWeight;
  private long largeKeyOverheadWeight;
  private long evictionsSmall;
  private long evictionsLarge;
  private long evictionsTrackedOnly;
  private long shrinkCalls;
  private long shrinkBytes;
  private long eagerInvalidations;
  // Set only when eviction cannot satisfy maxWeight/trackedOnlyCapBytes because remaining nodes are
  // pinned, allowing unpinAfterFinish() to trigger deferred eviction without a volatile write on
  // normal evictions.
  private volatile boolean overBudget;

  private final LongAdder hits = new LongAdder();
  private final LongAdder misses = new LongAdder();
  private final LongAdder tryLockSkips = new LongAdder();

  /**
   * @param smallProtectPercent share of the budget below which small-cell groups are not evicted
   *     while a large cell can be evicted instead (clamped to {@code [0, 50]})
   * @param fixedBonusBytes retention bonus for re-referenced small-cell groups, or a negative value
   *     to let {@link TieredCacheBonusTuner} choose it online
   * @param trackedOnlyCapPercent share of the budget capping empty {@code is_new_key}-tracked keys
   *     (clamped to {@code [1, 50]})
   */
  TieredWindmillStateCache(
      long maxWeightBytes,
      long largeCellThresholdBytes,
      int smallProtectPercent,
      long fixedBonusBytes,
      int trackedOnlyCapPercent,
      boolean enableCacheHygiene,
      boolean enableTrackedNewKeys,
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
    int clampedProtect = Math.max(0, Math.min(MAX_SMALL_PROTECT_PERCENT, smallProtectPercent));
    if (clampedProtect != smallProtectPercent) {
      LOG.warn(
          "Clamping smallProtectPercent from {}% to {}% (valid range [0, {}]).",
          smallProtectPercent, clampedProtect, MAX_SMALL_PROTECT_PERCENT);
    }
    int clampedTracked =
        Math.max(
            MIN_TRACKED_ONLY_CAP_PERCENT,
            Math.min(MAX_TRACKED_ONLY_CAP_PERCENT, trackedOnlyCapPercent));
    if (clampedTracked != trackedOnlyCapPercent) {
      LOG.warn(
          "Clamping trackedOnlyCapPercent from {}% to {}% (valid range [{}, {}]).",
          trackedOnlyCapPercent,
          clampedTracked,
          MIN_TRACKED_ONLY_CAP_PERCENT,
          MAX_TRACKED_ONLY_CAP_PERCENT);
    }
    this.smallProtectPercent = clampedProtect;
    this.smallProtectBytes = percentOf(this.maxWeight, clampedProtect);
    this.trackedOnlyCapPercent = clampedTracked;
    this.trackedOnlyCapBytes = percentOf(this.maxWeight, clampedTracked);
    this.enableCacheHygiene = enableCacheHygiene;
    this.enableTrackedNewKeys = enableTrackedNewKeys;
    for (int t = 0; t < POLICY_TIER_COUNT; t++) {
      tierLists[t] = new LruList(TIERS[t]);
    }
    LruList trackedList = new LruList(Tier.TRACKED_ONLY);
    tierLists[TRACKED_ONLY_ORDINAL] = trackedList;
    this.trackedOnly = trackedList;
    this.fixedBonusBytes = fixedBonusBytes;
    this.tuner =
        (fixedBonusBytes < 0L && this.maxWeight > 0L && this.maxWeight <= MAX_TUNED_WEIGHT_BYTES)
            ? new TieredCacheBonusTuner(this.maxWeight, this.smallProtectBytes)
            : null;
    this.keyIndex = new ConcurrentHashMap<>(1024, 0.75f, Math.max(4, concurrencyLevel));
  }

  private static long percentOf(long total, int percent) {
    return (total / 100L) * percent + ((total % 100L) * percent) / 100L;
  }

  /** Returns the retention bonus currently applied to re-referenced small-cell groups. */
  long currentBonusBytes() {
    TieredCacheBonusTuner t = tuner;
    return t != null ? t.bonusBytes() : Math.max(0L, fixedBonusBytes);
  }

  /** Bytes a small-cell group of the given weight holds, including its window's overhead. */
  private static long groupHeldBytes(SmallCellGroup group, long weight) {
    WindowEntry we = group.windowEntry;
    return LongMath.saturatedAdd(weight, we == null ? WINDOW_OVERHEAD : we.keyEntry.keyOverhead());
  }

  private static Tier smallTierFor(SmallCellGroup group, long weight) {
    return TIERS[
        TieredCachePolicy.smallList(
            groupHeldBytes(group, weight), group.proven, group.nonEmptyCells == 0)];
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

  private static void clearSessionRead(LruNode node) {
    node.sessionRead = ReadIndication.NOT_READ;
    node.sessionReadBytes = 0L;
  }

  private void upsertNodeLocked(LruNode node, Tier desired, long weight) {
    node.lastTouch = clock;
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
    Tier desired = tier;
    if (node instanceof SmallCellGroup) {
      desired = smallTierFor((SmallCellGroup) node, node.linkedWeight);
    }
    node.lastTouch = clock;
    if (desired != tier) {
      long w = node.linkedWeight;
      listFor(tier).remove(node);
      listFor(desired).addFirst(node, w);
      return;
    }
    listFor(tier).moveToFirst(node);
  }

  private long totalWeightLocked() {
    long total = LongMath.saturatedAdd(smallKeyOverheadWeight, largeKeyOverheadWeight);
    for (LruList list : tierLists) {
      total = LongMath.saturatedAdd(total, list.totalWeight());
    }
    return total;
  }

  private static long unsignedExcess(long high, long low, long limit) {
    if (high == 0L && Long.compareUnsigned(low, limit) <= 0) {
      return 0L;
    }
    long diffLow = low - limit;
    long diffHigh = high - (Long.compareUnsigned(low, limit) < 0 ? 1L : 0L);
    return (diffHigh > 0L || diffLow < 0L) ? Long.MAX_VALUE : diffLow;
  }

  private long trackedOnlyExcessLocked() {
    return unsignedExcess(
        trackedOnly.totalWeightHigh, trackedOnly.totalWeightLow, trackedOnlyCapBytes);
  }

  /**
   * Returns {@code max(0, exactTotalWeight - maxWeight)} using exact unsigned 128-bit arithmetic,
   * saturated to {@link Long#MAX_VALUE}, so eviction remains accurate even when {@code maxWeight}
   * is at or near {@link Long#MAX_VALUE}.
   */
  private long excessWeightLocked() {
    long low = 0L;
    long high = 0L;
    long next;
    for (LruList list : tierLists) {
      next = low + list.totalWeightLow;
      high += list.totalWeightHigh + (Long.compareUnsigned(next, low) < 0 ? 1L : 0L);
      low = next;
    }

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

    return unsignedExcess(high, low, maxWeight);
  }

  private boolean isOverBudgetLocked() {
    return excessWeightLocked() > 0L || trackedOnlyExcessLocked() > 0L;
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

  KeyEntry forKey(
      WindmillComputationKey computationKey, long cacheToken, long workToken, boolean isNewKey) {
    if (maxWeight <= 0L) {
      return new KeyEntry(computationKey, cacheToken, workToken, 0L, false);
    }
    KeyEntry existing = keyIndex.get(computationKey);
    if (existing != null) {
      if (!isNewKey) {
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
      }
      // is_new_key, stale token, already evicted/invalidated, or abandoned in-flight entry: detach
      // and invalidate rather than reusing or resetting inFlight.
      keyIndex.remove(computationKey, existing);
      eagerlyInvalidateKey(existing);
    }
    boolean track = isNewKey && enableTrackedNewKeys;
    long epoch = invalidationEpochs.get(stripe(computationKey));
    KeyEntry fresh = new KeyEntry(computationKey, cacheToken, workToken, epoch, track);
    if (track && fresh.trackedOnlyWeight() <= trackedOnlyCapBytes) {
      @Nullable ArrayList<KeyEntry> keysToRemove = null;
      evictionLock.lock();
      try {
        synchronized (fresh) {
          if (publishIfNeededLocked(fresh)) {
            fresh.lastTouch = clock;
            trackedOnly.addFirst(fresh, fresh.trackedOnlyWeight());
            fresh.inTrackedOnly = true;
          } else {
            fresh.invalidated = true;
            fresh.evicted = true;
          }
        }
        evictIfNeededLocked();
      } finally {
        keysToRemove = drainPendingIndexRemovalsLocked();
        evictionLock.unlock();
        flushDeferredKeyRemovals(keysToRemove);
      }
    }
    // Untracked empty keys stay unindexed until persist() retains at least one window, preventing
    // unbounded keyIndex retention on stateless stages.
    return fresh;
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
      if (!keyEntry.hasWindows()
          && keyEntry.accountedKeyOverhead == 0L
          && !keyEntry.inTrackedOnly) {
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
        if (keyEntry.linkedTier != null) {
          unlinkNodeIfLinked(keyEntry);
          keyEntry.inTrackedOnly = false;
          counted = true;
        }
        if (unlinkAllWindowsLocked(keyEntry)) {
          counted = true;
        }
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
      if (overBudget && !isOverBudgetLocked()) {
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
    if (keyEntry.hasWindows()) {
      unlinkNodeIfLinked(keyEntry);
      keyEntry.inTrackedOnly = false;
      updateKeyOverheadLocked(
          keyEntry, keyEntry.keyAndMapOverhead(), keyEntry.smallWindowCount > 0);
      return;
    }
    updateKeyOverheadLocked(keyEntry, 0L, false);
    if (keyEntry.tracked) {
      long tw = keyEntry.trackedOnlyWeight();
      if (tw <= trackedOnlyCapBytes && tw <= maxWeight) {
        upsertNodeLocked(keyEntry, Tier.TRACKED_ONLY, tw);
        keyEntry.inTrackedOnly = true;
        return;
      }
    }
    unlinkNodeIfLinked(keyEntry);
    keyEntry.inTrackedOnly = false;
    // Only mark evicted and queue keyIndex removal once no sibling FamilySession remains in flight.
    if (keyEntry.inFlight == 0) {
      keyEntry.evicted = true;
      if (keyEntry.indexed) {
        keyEntry.indexed = false;
        queuePendingIndexRemovalLocked(keyEntry);
      }
    }
  }

  private void resetEvictCursorsLocked() {
    for (int t = 0; t < TIER_COUNT; t++) {
      evictCursors[t] = tierLists[t].tail.prev;
    }
  }

  /**
   * Returns the tier to evict from next per {@link TieredCachePolicy} (extended with {@link
   * Tier#TRACKED_ONLY}), or -1 if none remains.
   *
   * <p>A tier is ranked by the age of the node at its cursor even if that node turns out to be
   * pinned by an in-flight work item, in which case the next unpinned node of that tier is evicted
   * instead. That node can be younger than another tier's tail, so eviction order may deviate from
   * strict age order by at most one node per pinned node per pass.
   */
  private int pickVictimTierLocked(int exhaustedMask) {
    long small = smallKeyOverheadWeight;
    for (int t = 0; t < POLICY_TIER_COUNT; t++) {
      LruList list = tierLists[t];
      LruNode cursor = evictCursors[t];
      long age = -1L;
      if ((exhaustedMask & (1 << t)) == 0 && cursor != null && cursor != list.head) {
        age = Math.max(0L, clock - cursor.lastTouch);
      }
      victimAges[t] = age;
      if (t >= TieredCachePolicy.SMALL_NEW) {
        small = LongMath.saturatedAdd(small, list.totalWeight());
      }
    }
    int policyIdx =
        TieredCachePolicy.pickVictim(victimAges, victimMultipliers, small <= smallProtectBytes);
    LruNode trackedCursor = evictCursors[TRACKED_ONLY_ORDINAL];
    if ((exhaustedMask & (1 << TRACKED_ONLY_ORDINAL)) == 0
        && trackedCursor != null
        && trackedCursor != trackedOnly.head) {
      long trackedAge = Math.max(0L, clock - trackedCursor.lastTouch);
      if (policyIdx < 0
          || (double) trackedAge * victimMultipliers[policyIdx] >= (double) victimAges[policyIdx]) {
        return TRACKED_ONLY_ORDINAL;
      }
    }
    return policyIdx;
  }

  private void evictIfNeededLocked() {
    if (!isOverBudgetLocked()) {
      if (overBudget) {
        overBudget = false;
      }
      return;
    }
    resetEvictCursorsLocked();
    TieredCachePolicy.fillMultipliers(currentBonusBytes(), victimMultipliers);
    int maxSkips = MAX_PINNED_SKIP;
    int exhaustedMask = 0;
    boolean unbounded = false;
    boolean recheckedAfterOverBudget = false;
    try {
      while (true) {
        long trackedNeeded = trackedOnlyExcessLocked();
        long needed = excessWeightLocked();
        if (trackedNeeded == 0L && needed == 0L) {
          if (overBudget) {
            overBudget = false;
          }
          break;
        }
        if (trackedNeeded > 0L && (exhaustedMask & (1 << TRACKED_ONLY_ORDINAL)) == 0) {
          if (evictOneFromLocked(TRACKED_ONLY_ORDINAL, trackedOnly, trackedNeeded, maxSkips)) {
            continue;
          }
          exhaustedMask |= 1 << TRACKED_ONLY_ORDINAL;
        }
        boolean evicted = false;
        if (needed > 0L) {
          int tierIdx;
          while ((tierIdx = pickVictimTierLocked(exhaustedMask)) >= 0) {
            long prevTrackedCount = trackedOnly.count;
            if (evictOneFromLocked(tierIdx, listForOrdinal(tierIdx), needed, maxSkips)) {
              if (trackedOnly.count > prevTrackedCount
                  && evictCursors[TRACKED_ONLY_ORDINAL] == trackedOnly.head) {
                evictCursors[TRACKED_ONLY_ORDINAL] = trackedOnly.head.next;
                exhaustedMask &= ~(1 << TRACKED_ONLY_ORDINAL);
              }
              evicted = true;
              break;
            }
            exhaustedMask |= 1 << tierIdx;
          }
        }
        if (!evicted) {
          if (!unbounded) {
            // All relevant tiers paused at MAX_PINNED_SKIP (or reached head). Resume from each
            // saved cursor without a skip cap so eviction cannot stall behind pinned nodes.
            unbounded = true;
            maxSkips = Integer.MAX_VALUE;
            exhaustedMask = 0;
            boolean anyRemaining = false;
            for (int t = 0; t < TIER_COUNT; t++) {
              LruNode c = evictCursors[t];
              if (c == null || c == listForOrdinal(t).head) {
                exhaustedMask |= (1 << t);
              } else if (needed > 0L || t == TRACKED_ONLY_ORDINAL) {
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
            resetEvictCursorsLocked();
            exhaustedMask = 0;
            continue;
          }
          break;
        }
      }
    } finally {
      Arrays.fill(evictCursors, null);
      if (!overBudget && isOverBudgetLocked()) {
        overBudget = true;
      }
    }
  }

  private boolean evictOneFromLocked(int tierIdx, LruList list, long needed, int maxSkips) {
    int skipped = 0;
    LruNode cursor = evictCursors[tierIdx];
    while (cursor != null && cursor != list.head && skipped < maxSkips) {
      LruNode prev = cursor.prev;
      if (cursor instanceof KeyEntry) {
        KeyEntry ke = (KeyEntry) cursor;
        if (ke.invalidated || ke.evicted) {
          unlinkNodeIfLinked(ke);
          evictCursors[tierIdx] = prev;
          return true;
        }
        if (ke.inFlight > 0) {
          skipped++;
          cursor = prev;
          continue;
        }
        synchronized (ke) {
          if (ke.invalidated || ke.evicted) {
            unlinkNodeIfLinked(ke);
            ke.inTrackedOnly = false;
            evictCursors[tierIdx] = prev;
            return true;
          }
          if (ke.inFlight > 0) {
            skipped++;
            cursor = prev;
            continue;
          }
          unlinkNodeIfLinked(ke);
          ke.inTrackedOnly = false;
          ke.evicted = true;
          updateKeyOverheadLocked(ke, 0L, false);
          if (ke.indexed) {
            ke.indexed = false;
            queuePendingIndexRemovalLocked(ke);
          }
        }
        evictionsTrackedOnly++;
        evictCursors[tierIdx] = prev;
        return true;
      }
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
          if (ke.tracked) {
            ke.markNonEmptyEntry(we.stateFamily, we.namespaceKey);
          }
          // Advance past cursor so a single eviction pass never invokes shrinkBy twice on one node.
          evictCursors[tierIdx] = prev;
          return true;
        }
        if (cursor instanceof SmallCellGroup || cursor instanceof LargeNode) {
          if (ke.tracked) {
            boolean allEmpty =
                (cursor instanceof SmallCellGroup)
                    ? ((SmallCellGroup) cursor).recomputeAllKnownEmpty()
                    : isKnownEmpty(((LargeNode) cursor).state);
            if (!allEmpty) {
              we.complete = false;
              ke.markNonEmptyEntry(we.stateFamily, we.namespaceKey);
            }
          }
          TieredCacheBonusTuner t = tuner;
          if (t != null) {
            if (cursor instanceof SmallCellGroup) {
              t.evictedGroup(we.hash);
            } else {
              t.evictedLarge(we.hash, ((LargeNode) cursor).tag.hashCode());
            }
          }
          try {
            unlinkAndDetachNodeLocked(ke, cursor);
          } finally {
            syncKeyEntryLifecycleLocked(ke);
          }
          handled = true;
        }
      }
      if (handled) {
        if (list.tier.isSmall()) {
          evictionsSmall++;
        } else if (list.tier == Tier.TRACKED_ONLY) {
          evictionsTrackedOnly++;
        } else {
          evictionsLarge++;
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

  FamilySession openFamily(
      KeyEntry keyEntry, String stateFamily, @Nullable Instant expiredWindowCutoff) {
    if (maxWeight <= 0L) {
      return new FamilySession(keyEntry, stateFamily, expiredWindowCutoff, false);
    }
    synchronized (keyEntry) {
      if (!keyEntry.invalidated && !keyEntry.evicted) {
        keyEntry.inFlight++;
        return new FamilySession(keyEntry, stateFamily, expiredWindowCutoff, true);
      }
      if (keyEntry.invalidated) {
        return new FamilySession(keyEntry, stateFamily, expiredWindowCutoff, false);
      }
    }
    // Evicted (e.g., LRU eviction between forKey() and forFamily()), not explicitly invalidated.
    // Refuse to attach if an invalidation occurred on this stripe since forKey().
    if (invalidationEpochs.get(stripe(keyEntry.computationKey)) != keyEntry.birthEpoch) {
      return new FamilySession(keyEntry, stateFamily, expiredWindowCutoff, false);
    }
    // Return a fresh unindexed untracked KeyEntry carrying the original birthEpoch;
    // WindmillStateCache.ForKey updates its reference so sibling forFamily() calls share it.
    KeyEntry fresh =
        new KeyEntry(
            keyEntry.computationKey,
            keyEntry.cacheToken,
            keyEntry.workToken,
            keyEntry.birthEpoch,
            false);
    fresh.inFlight = 1;
    return new FamilySession(fresh, stateFamily, expiredWindowCutoff, true);
  }

  final class FamilySession {
    final KeyEntry keyEntry;
    private final String stateFamily;
    private final @Nullable Instant expiredWindowCutoff;
    final boolean attached;
    private boolean finished;

    // 1-slot lookup cache to avoid allocating WindowKey on repeated accesses in the same window.
    private @Nullable Object lastNsKey;
    private @Nullable WindowEntry lastWindow;

    // Inline 1-slot + overflow list (plus lazy dedup set above 16) for read-touched nodes.
    private @Nullable LruNode singleTouchedNode;
    private @Nullable ArrayList<LruNode> touchedReadNodes;
    private @Nullable HashSet<LruNode> touchedReadSet;

    // Inline 1-slot + lazy overflow staging for pending puts/removes (applied only in
    // persistDirty).
    private @Nullable Object pendingNs0;
    private @Nullable InternedByteString pendingTag0;
    private @Nullable State pendingVal0;
    private long pendingWeight0;
    private ReadIndication pendingRead0 = ReadIndication.NOT_READ;
    private @Nullable ArrayList<PendingPut> pendingList;
    private @Nullable HashMap<PendingKey, PendingPut> pendingMap;
    private @Nullable HashSet<Object> forcedNonEmptyNamespaces;

    FamilySession(
        KeyEntry keyEntry,
        String stateFamily,
        @Nullable Instant expiredWindowCutoff,
        boolean attached) {
      this.keyEntry = keyEntry;
      this.stateFamily = stateFamily;
      this.expiredWindowCutoff = expiredWindowCutoff;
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
      forcedNonEmptyNamespaces = null;
    }

    private void clearSessionReadsOnTouched() {
      LruNode single = singleTouchedNode;
      if (single != null) {
        clearSessionRead(single);
        ArrayList<LruNode> list = touchedReadNodes;
        if (list != null) {
          for (int i = 0; i < list.size(); i++) {
            clearSessionRead(list.get(i));
          }
        }
      }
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
          || pendingMap != null
          || forcedNonEmptyNamespaces != null;
    }

    private void markForcedNonEmpty(Object namespaceKey) {
      if (forcedNonEmptyNamespaces == null) {
        forcedNonEmptyNamespaces = new HashSet<>(4);
      }
      forcedNonEmptyNamespaces.add(namespaceKey);
    }

    private boolean isForcedNonEmpty(Object namespaceKey) {
      return forcedNonEmptyNamespaces != null && forcedNonEmptyNamespaces.contains(namespaceKey);
    }

    boolean isTrackedKey() {
      return attached && !finished && keyEntry.tracked;
    }

    long getMaxCellCacheBytes(InternedByteString encodedAddress, long configuredLimit) {
      if (configuredLimit <= 0L || maxWeight <= 0L) {
        return 0L;
      }
      // Single global pool (no per-segment cap); cap a single cell at half of total cache.
      long keySize = encodedAddress.byteString().size();
      long globalCap = Math.max(0L, maxWeight / 2L - keySize);
      long limitCap = Math.max(0L, configuredLimit - keySize);
      return Math.min(limitCap, globalCap);
    }

    boolean isMissingCellKnownEmpty(StateNamespace namespace) {
      if (!attached || finished || !keyEntry.tracked) {
        return false;
      }
      Object nsKey = namespace.getCacheKey();
      if (isForcedNonEmpty(nsKey)) {
        return false;
      }
      WindowEntry w = findWindow(nsKey);
      if (w != null) {
        return w.complete;
      }
      return !keyEntry.isNonEmptyEntry(stateFamily, nsKey);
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
        ReadIndication read,
        @Nullable PendingKey prebuiltKey) {
      if (pendingTag0 == null) {
        pendingNs0 = nsKey;
        pendingTag0 = tag;
        pendingVal0 = value;
        pendingWeight0 = weight;
        pendingRead0 = read;
        return;
      }
      PendingPut added = new PendingPut(nsKey, tag, value, weight, read);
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
          if (staged == PENDING_REMOVE) {
            misses.increment();
            return null;
          }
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
      // Always consume the indication so that it never carries over into a later work item.
      ReadIndication read =
          value instanceof WindmillState
              ? ((WindmillState) value).consumeReadIndication()
              : ReadIndication.UNTRACKED;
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
          pendingRead0 = pendingRead0.strongest(read);
          return;
        }
        HashMap<PendingKey, PendingPut> map = pendingMap;
        if (map != null) {
          prebuiltKey = new PendingKey(nsKey, encodedAddress);
          PendingPut existing = map.get(prebuiltKey);
          if (existing != null) {
            existing.value = value;
            existing.weight = weight;
            existing.read = existing.read.strongest(read);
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
                p.read = p.read.strongest(read);
                return;
              }
            }
          }
        }
      }
      // Fast path for unchanged cells (known not to be shadowed by any pending put/remove above).
      // Skip when tracked or when emptiness/hygiene could flip so persistDirty() recomputes
      // SmallCellGroup.allKnownEmpty, nonEmptyEntries, and expired-window eviction accurately.
      if (!keyEntry.tracked) {
        boolean knownEmpty = enableCacheHygiene && isKnownEmpty(value);
        if (!knownEmpty) {
          WindowEntry w = findWindow(nsKey);
          if (w != null) {
            if (weight <= largeCellThresholdBytes) {
              SmallCellGroup group = w.smallCells;
              if (group != null
                  && (!enableCacheHygiene || !group.allKnownEmpty)
                  && group.matches(encodedAddress, value, weight)) {
                recordTouch(group);
                group.sessionRead = group.sessionRead.strongest(read);
                if (read == ReadIndication.READ || read == ReadIndication.READ_FETCHED) {
                  group.sessionReadBytes += weight;
                }
                return;
              }
            } else {
              HashMap<InternedByteString, LargeNode> large = w.largeCells;
              LargeNode ln = large == null ? null : large.get(encodedAddress);
              if (ln != null && ln.state == value && ln.cellWeight == weight) {
                recordTouch(ln);
                ln.sessionRead = ln.sessionRead.strongest(read);
                return;
              }
            }
          }
        }
      }
      insertNewPending(nsKey, encodedAddress, value, weight, read, prebuiltKey);
    }

    void remove(
        StateNamespace namespace,
        InternedByteString encodedAddress,
        boolean isKnownEmptyInBackend) {
      Preconditions.checkState(!finished, "FamilySession has already been persisted.");
      if (!attached || maxWeight <= 0L) {
        return;
      }
      Object nsKey = namespace.getCacheKey();
      if (!isKnownEmptyInBackend && keyEntry.tracked) {
        markForcedNonEmpty(nsKey);
      }
      @Nullable PendingKey prebuiltKey = null;
      if (pendingTag0 != null) {
        if (sameTag(pendingTag0, encodedAddress)
            && pendingNs0 != null
            && pendingNs0.equals(nsKey)) {
          pendingVal0 = PENDING_REMOVE;
          pendingWeight0 = 0L;
          return;
        }
        HashMap<PendingKey, PendingPut> map = pendingMap;
        if (map != null) {
          prebuiltKey = new PendingKey(nsKey, encodedAddress);
          PendingPut existing = map.get(prebuiltKey);
          if (existing != null) {
            existing.value = PENDING_REMOVE;
            existing.weight = 0L;
            return;
          }
        } else {
          ArrayList<PendingPut> list = pendingList;
          if (list != null) {
            for (int i = 0; i < list.size(); i++) {
              PendingPut p = list.get(i);
              if (sameTag(p.tag, encodedAddress) && p.namespaceKey.equals(nsKey)) {
                p.value = PENDING_REMOVE;
                p.weight = 0L;
                return;
              }
            }
          }
        }
      }
      insertNewPending(
          nsKey, encodedAddress, PENDING_REMOVE, 0L, ReadIndication.NOT_READ, prebuiltKey);
    }

    void abort() {
      if (finished) {
        return;
      }
      finished = true;
      try {
        clearSessionReadsOnTouched();
        if (attached && maxWeight > 0L) {
          unpinAfterFinish();
        }
      } finally {
        clearReferences();
      }
    }

    private boolean shouldEvictEmptyWindow(
        WindowEntry w, boolean allEmpty, boolean forcedNonEmpty) {
      return WindmillStateCache.shouldEvictEmptyWindow(
          w.namespaceKey,
          allEmpty,
          keyEntry.tracked && w.complete,
          forcedNonEmpty,
          expiredWindowCutoff);
    }

    private boolean isHygieneEvictableNode(@Nullable LruNode node) {
      if (!(node instanceof SmallCellGroup)) {
        return false;
      }
      SmallCellGroup group = (SmallCellGroup) node;
      WindowEntry we = group.windowEntry;
      return we != null
          && group.allKnownEmpty
          && shouldEvictEmptyWindow(we, we.allCellsKnownEmpty(), false);
    }

    private boolean hasHygieneEvictableTouchedNode() {
      if (!enableCacheHygiene) {
        return false;
      }
      if (isHygieneEvictableNode(singleTouchedNode)) {
        return true;
      }
      ArrayList<LruNode> list = touchedReadNodes;
      if (list != null) {
        for (int i = 0; i < list.size(); i++) {
          if (isHygieneEvictableNode(list.get(i))) {
            return true;
          }
        }
      }
      return false;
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
        if (pendingTag0 == null
            && forcedNonEmptyNamespaces == null
            && !hasOversizedTouchedNode(maxEntryBytesLimit)
            && !hasHygieneEvictableTouchedNode()) {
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
      ArrayList<LruNode> list = touchedReadNodes;
      if (evictionLock.tryLock()) {
        try {
          if (!keyEntry.invalidated && !keyEntry.evicted) {
            beginPersistLocked();
            touchNodeLocked(single);
            if (list != null) {
              for (int i = 0; i < list.size(); i++) {
                touchNodeLocked(list.get(i));
              }
            }
          }
        } finally {
          evictionLock.unlock();
        }
      } else {
        tryLockSkips.increment();
        // The promotion is skipped; drop this work item's read indications along with it.
        clearSessionReadsOnTouched();
      }
    }

    /** Advances logical time and starts a tuner work item. */
    private void beginPersistLocked() {
      clock++;
      TieredCacheBonusTuner t = tuner;
      if (t != null) {
        t.beginWorkItem();
      }
    }

    /** Records re-reference, promotes, and reports to the tuner a node this work item touched. */
    private void touchNodeLocked(LruNode node) {
      ReadIndication read = node.sessionRead;
      long readBytes = node.sessionReadBytes;
      clearSessionRead(node);
      if (node.linkedTier == null) {
        return;
      }
      if (node instanceof SmallCellGroup) {
        SmallCellGroup group = (SmallCellGroup) node;
        noteGroupReadLocked(group, read);
        promoteTouchedNodeLocked(group);
        reportGroupAccessLocked(group, read, readBytes);
      } else if (node instanceof LargeNode) {
        promoteTouchedNodeLocked(node);
        reportLargeAccessLocked((LargeNode) node, read);
      }
    }

    /**
     * Marks a group as re-referenced if one of its cells was read in a later work item than the one
     * that created the group, or if a read had to fetch existing contents from Windmill.
     */
    private void noteGroupReadLocked(SmallCellGroup group, ReadIndication read) {
      if (read == ReadIndication.READ_FETCHED
          || (read == ReadIndication.READ && group.birthClock != clock)) {
        group.proven = true;
      }
    }

    /**
     * Reports a touch of a group to the tuner.
     *
     * @param readBytes bytes of the touched cells that reported being read
     */
    private void reportGroupAccessLocked(
        SmallCellGroup group, ReadIndication read, long readBytes) {
      TieredCacheBonusTuner t = tuner;
      WindowEntry we = group.windowEntry;
      if (t == null || we == null || group.linkedTier == null) {
        return;
      }
      t.accessGroup(
          we.hash,
          groupHeldBytes(group, group.linkedWeight),
          readBytes,
          read,
          group.nonEmptyCells == 0);
    }

    private void reportLargeAccessLocked(LargeNode ln, ReadIndication read) {
      TieredCacheBonusTuner t = tuner;
      WindowEntry we = ln.windowEntry;
      if (t == null || we == null || ln.linkedTier == null) {
        return;
      }
      // A large cell in a window without small cells is what keeps the window's overhead alive.
      long held =
          we.smallCells == null
              ? LongMath.saturatedAdd(ln.linkedWeight, keyEntry.keyOverhead())
              : ln.linkedWeight;
      t.accessLarge(
          we.hash,
          ln.tag.hashCode(),
          held,
          read,
          read == ReadIndication.NOT_READ && ln.state instanceof WindmillBag);
    }

    private void reportGroupRemovalLocked(long windowHash) {
      TieredCacheBonusTuner t = tuner;
      if (t != null) {
        t.removeGroup(windowHash);
      }
    }

    /** Tells the tuner that {@code tag} is not, or is no longer, a large cell of its window. */
    private void reportNotLargeLocked(
        long windowHash, InternedByteString tag, ReadIndication read) {
      TieredCacheBonusTuner t = tuner;
      if (t != null) {
        t.removeLarge(windowHash, tag.hashCode(), read);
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
              clearSessionReadsOnTouched();
              decrementInFlightLocked();
              unpinned = true;
              return;
            }
            // Reset 1-slot window cache and reuse it across pending ops to avoid repeated
            // WindowKey allocations under evictionLock.
            lastNsKey = null;
            lastWindow = null;
            beginPersistLocked();
            if (forcedNonEmptyNamespaces != null && keyEntry.tracked) {
              for (Object nsKey : forcedNonEmptyNamespaces) {
                keyEntry.markNonEmptyEntry(stateFamily, nsKey);
                WindowEntry fw = findWindow(nsKey);
                if (fw != null) {
                  fw.complete = false;
                }
              }
            }
            @Nullable Object dirtyNs0 = null;
            @Nullable HashSet<Object> dirtyNsSet = null;
            InternedByteString tag0 = pendingTag0;
            if (tag0 != null) {
              Object ns0 = checkStateNotNull(pendingNs0);
              applyPendingOpLocked(
                  ns0,
                  tag0,
                  checkStateNotNull(pendingVal0),
                  pendingWeight0,
                  pendingRead0,
                  maxSingleNodeWeight);
              dirtyNs0 = ns0;
              ArrayList<PendingPut> list = pendingList;
              if (list != null) {
                for (int i = 0; i < list.size(); i++) {
                  PendingPut p = list.get(i);
                  applyPendingOpLocked(
                      p.namespaceKey, p.tag, p.value, p.weight, p.read, maxSingleNodeWeight);
                  if (!dirtyNs0.equals(p.namespaceKey)) {
                    if (dirtyNsSet == null) {
                      dirtyNsSet = new HashSet<>(4);
                    }
                    dirtyNsSet.add(p.namespaceKey);
                  }
                }
              }
            }
            if (dirtyNs0 != null) {
              finalizeDirtyWindowLocked(dirtyNs0);
              if (dirtyNsSet != null) {
                for (Object nsKey : dirtyNsSet) {
                  finalizeDirtyWindowLocked(nsKey);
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
            clearSessionReadsOnTouched();
            if (!unpinned) {
              decrementInFlightLocked();
              unpinned = true;
            }
            if (!keyEntry.indexed) {
              rollbackUnindexedLocked();
            } else {
              syncKeyEntryLifecycleLocked(keyEntry);
            }
            if (isOverBudgetLocked()) {
              overBudget = true;
            }
            throw t;
          }
        }
        TieredCacheBonusTuner bonusTuner = tuner;
        if (bonusTuner != null && bonusTuner.dueForClockCheck()) {
          bonusTuner.maybeStep(System.nanoTime());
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
      unlinkNodeIfLinked(keyEntry);
      keyEntry.inTrackedOnly = false;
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

    private WindowEntry newWindowEntry(Object nsKey) {
      boolean complete =
          keyEntry.tracked
              && !keyEntry.isNonEmptyEntry(stateFamily, nsKey)
              && !isForcedNonEmpty(nsKey);
      return new WindowEntry(keyEntry, stateFamily, nsKey, complete);
    }

    private void recordDroppedNonEmptyLocked(Object nsKey, @Nullable WindowEntry w) {
      if (keyEntry.tracked) {
        markForcedNonEmpty(nsKey);
        keyEntry.markNonEmptyEntry(stateFamily, nsKey);
        if (w != null) {
          w.complete = false;
        }
      }
    }

    private void removeEmptyWindowLocked(Object nsKey, WindowEntry w) {
      if (keyEntry.tracked) {
        if (w.complete && !isForcedNonEmpty(nsKey)) {
          keyEntry.removeNonEmptyEntry(stateFamily, nsKey);
        } else {
          markForcedNonEmpty(nsKey);
          keyEntry.markNonEmptyEntry(stateFamily, nsKey);
        }
      }
      keyEntry.removeWindow(w);
      cacheWindowSlot(nsKey, null);
    }

    private void evictWindowForHygieneLocked(WindowEntry w) {
      SmallCellGroup group = w.smallCells;
      if (group != null) {
        clearSessionRead(group);
        reportGroupRemovalLocked(w.hash);
      }
      HashMap<InternedByteString, LargeNode> large = w.largeCells;
      if (large != null) {
        for (LargeNode ln : large.values()) {
          clearSessionRead(ln);
          reportNotLargeLocked(w.hash, ln.tag, ReadIndication.NOT_READ);
        }
      }
      unlinkWindowLocked(w);
      w.setSmallCells(null);
      w.largeCells = null;
    }

    private void applyPendingOpLocked(
        Object nsKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read,
        long maxSingleNodeWeight) {
      if (value == PENDING_REMOVE) {
        applyRemoveLocked(nsKey, tag, read, maxSingleNodeWeight);
      } else if (weight > largeCellThresholdBytes) {
        applyLargePutLocked(nsKey, tag, value, weight, read, maxSingleNodeWeight);
      } else {
        applySmallPutLocked(nsKey, tag, value, weight, read, maxSingleNodeWeight);
      }
    }

    private void applyRemoveLocked(
        Object nsKey, InternedByteString tag, ReadIndication read, long maxSingleNodeWeight) {
      WindowEntry w = findWindow(nsKey);
      if (w == null) {
        reportNotLargeLocked(
            TieredCachePolicy.windowHash(keyEntry.keyHash, stateFamily, nsKey), tag, read);
        return;
      }
      removeSmallCellLocked(w, tag, maxSingleNodeWeight);
      removeLargeTagLocked(w, tag);
      reportNotLargeLocked(w.hash, tag, read);
      if (w.isEmpty()) {
        removeEmptyWindowLocked(nsKey, w);
      }
    }

    private void finalizeDirtyWindowLocked(Object nsKey) {
      WindowEntry w = findWindow(nsKey);
      if (w == null) {
        if (keyEntry.tracked && isForcedNonEmpty(nsKey)) {
          keyEntry.markNonEmptyEntry(stateFamily, nsKey);
        }
        return;
      }
      if (w.isEmpty()) {
        removeEmptyWindowLocked(nsKey, w);
        return;
      }
      boolean forcedNonEmpty = isForcedNonEmpty(nsKey);
      if (forcedNonEmpty && w.complete) {
        w.complete = false;
      }
      if (w.smallCells != null) {
        w.smallCells.recomputeAllKnownEmpty();
      }
      boolean allEmpty = w.allCellsKnownEmpty();
      if (keyEntry.tracked) {
        if (w.complete && allEmpty && !forcedNonEmpty) {
          keyEntry.removeNonEmptyEntry(stateFamily, nsKey);
        } else {
          keyEntry.markNonEmptyEntry(stateFamily, nsKey);
        }
      }
      if (enableCacheHygiene && shouldEvictEmptyWindow(w, allEmpty, forcedNonEmpty)) {
        evictWindowForHygieneLocked(w);
        keyEntry.removeWindow(w);
        cacheWindowSlot(nsKey, null);
      }
    }

    private void applyLargePutLocked(
        Object nsKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read,
        long maxSingleNodeWeight) {
      long largeWeight = LongMath.saturatedAdd(CELL_OVERHEAD, weight);
      WindowEntry w = findWindow(nsKey);
      if (w == null) {
        if (largeWeight > maxSingleNodeWeight) {
          if (!isKnownEmpty(value)) {
            recordDroppedNonEmptyLocked(nsKey, null);
          }
          reportNotLargeLocked(
              TieredCachePolicy.windowHash(keyEntry.keyHash, stateFamily, nsKey), tag, read);
          return;
        }
        w = newWindowEntry(nsKey);
        LargeNode ln = new LargeNode(w, tag, value, weight);
        HashMap<InternedByteString, LargeNode> large = new HashMap<>(2);
        large.put(tag, ln);
        w.largeCells = large;
        keyEntry.putWindow(w);
        cacheWindowSlot(nsKey, w);
        upsertNodeLocked(ln, Tier.LARGE, largeWeight);
        reportLargeAccessLocked(ln, read);
        return;
      }
      if (largeWeight > maxSingleNodeWeight) {
        if (!isKnownEmpty(value)) {
          recordDroppedNonEmptyLocked(nsKey, w);
        }
        removeSmallCellLocked(w, tag, maxSingleNodeWeight);
        removeLargeTagLocked(w, tag);
        reportNotLargeLocked(w.hash, tag, read);
        if (w.isEmpty()) {
          removeEmptyWindowLocked(nsKey, w);
        }
        return;
      }
      // Perform all potentially throwing allocations before removing any replaced small cell or
      // mutating an existing LargeNode so an exception never leaves w empty/unlinked.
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
      upsertNodeLocked(ln, Tier.LARGE, largeWeight);
      reportLargeAccessLocked(ln, read);
    }

    private void applySmallPutLocked(
        Object nsKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read,
        long maxSingleNodeWeight) {
      WindowEntry w = findWindow(nsKey);
      boolean created = false;
      if (w == null) {
        w = newWindowEntry(nsKey);
        created = true;
      }
      SmallCellGroup group = w.smallCells;
      boolean createdGroup = false;
      if (group == null) {
        group = new SmallCellGroup(w);
        group.birthClock = clock;
        createdGroup = true;
      }
      group.put(tag, value, weight);
      // Defer removing a replaced large cell until group.put succeeds (cannot throw).
      if (!created) {
        removeLargeTagLocked(w, tag);
      }
      // Reported even if this cache held no large cell for the tag: a cache with another bonus
      // might, and has to learn that the cell is now small.
      reportNotLargeLocked(w.hash, tag, read);
      noteGroupReadLocked(group, read);
      long gw = group.computedWeight();
      if (gw > maxSingleNodeWeight) {
        if (keyEntry.tracked && !group.recomputeAllKnownEmpty()) {
          recordDroppedNonEmptyLocked(nsKey, w);
        }
        reportGroupRemovalLocked(w.hash);
        if (!createdGroup) {
          unlinkNodeIfLinked(group);
          w.setSmallCells(null);
        }
        if (!created && w.isEmpty()) {
          removeEmptyWindowLocked(nsKey, w);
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
      upsertNodeLocked(group, smallTierFor(group, gw), gw);
      reportGroupAccessLocked(group, read, weight);
    }

    /** Removes the large cell for {@code tag}, if the window has one. */
    private void removeLargeTagLocked(WindowEntry w, InternedByteString tag) {
      HashMap<InternedByteString, LargeNode> large = w.largeCells;
      if (large == null) {
        return;
      }
      LargeNode old = large.remove(tag);
      if (old != null) {
        unlinkNodeIfLinked(old);
      }
      if (large.isEmpty()) {
        w.largeCells = null;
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
        reportGroupRemovalLocked(w.hash);
        return;
      }
      long gw = group.computedWeight();
      if (gw > maxSingleNodeWeight) {
        if (keyEntry.tracked && !group.recomputeAllKnownEmpty()) {
          recordDroppedNonEmptyLocked(w.namespaceKey, w);
        }
        unlinkNodeIfLinked(group);
        w.setSmallCells(null);
        reportGroupRemovalLocked(w.hash);
      } else {
        Tier tier = group.linkedTier;
        if (tier != null) {
          // Update weight without promoting untouched remaining small siblings to MRU head.
          listFor(tier).updateWeight(group, gw);
        } else {
          upsertNodeLocked(group, smallTierFor(group, gw), gw);
        }
      }
    }

    private void processTouchedNodeLocked(LruNode node, long maxEntryBytesLimit) {
      if (node.linkedTier == null) {
        clearSessionRead(node);
        return;
      }
      WindowEntry we = node.windowEntry;
      if (maxEntryBytesLimit < Long.MAX_VALUE && node.computedWeight() > maxEntryBytesLimit) {
        ReadIndication read = node.sessionRead;
        clearSessionRead(node);
        if (we != null) {
          if (keyEntry.tracked) {
            boolean allEmpty =
                (node instanceof SmallCellGroup)
                    ? ((SmallCellGroup) node).recomputeAllKnownEmpty()
                    : (node instanceof LargeNode && isKnownEmpty(((LargeNode) node).state));
            if (!allEmpty) {
              recordDroppedNonEmptyLocked(we.namespaceKey, we);
            }
          }
          if (node instanceof LargeNode) {
            reportNotLargeLocked(we.hash, ((LargeNode) node).tag, read);
          } else {
            reportGroupRemovalLocked(we.hash);
          }
        }
        unlinkAndDetachNodeLocked(keyEntry, node);
        return;
      }
      if (enableCacheHygiene && we != null) {
        if (we.smallCells != null) {
          we.smallCells.recomputeAllKnownEmpty();
        }
        if (shouldEvictEmptyWindow(
            we, we.allCellsKnownEmpty(), isForcedNonEmpty(we.namespaceKey))) {
          evictWindowForHygieneLocked(we);
          removeEmptyWindowLocked(we.namespaceKey, we);
          return;
        }
      }
      touchNodeLocked(node);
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
            && !keyEntry.inTrackedOnly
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
      totalEvict = evictionsSmall + evictionsLarge + evictionsTrackedOnly;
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

  private static long collectWindowForSampling(
      WindowEntry w,
      List<Object> namespaces,
      List<State> states,
      List<Long> weights,
      int[] counts) {
    long weight = 0L;
    namespaces.add(w.namespaceKey);
    SmallCellGroup group = w.smallCells;
    if (group != null && group.size > 0) {
      counts[0]++;
      weight += group.computedWeight();
      for (int i = 0; i < group.size; i++) {
        states.add(checkStateNotNull(group.states[i]));
        weights.add(group.weights[i]);
      }
    }
    HashMap<InternedByteString, LargeNode> large = w.largeCells;
    if (large != null) {
      for (LargeNode ln : large.values()) {
        counts[1]++;
        weight += ln.computedWeight();
        states.add(ln.state);
        weights.add(ln.cellWeight);
      }
    }
    return weight;
  }

  CacheHeapSampler.Sample sampleHeapToWeight(int maxSamples) {
    CacheHeapSampler.Accumulator acc = new CacheHeapSampler.Accumulator(maxSamples);
    if (acc.isDone()) {
      return acc.build();
    }
    List<State> states = new ArrayList<>(8);
    List<Long> weights = new ArrayList<>(8);
    List<Object> namespaces = new ArrayList<>(4);
    int[] counts = new int[2]; // [0] = smallGroups, [1] = largeCells
    for (KeyEntry keyEntry : keyIndex.values()) {
      if (acc.isDone()) {
        break;
      }
      acc.recordScanned();
      states.clear();
      weights.clear();
      namespaces.clear();
      counts[0] = 0;
      counts[1] = 0;
      long reportedWeight;
      int keySize;
      int windowCount;
      // Only acquire keyEntry (never evictionLock) to preserve lock order and keep lock holds tiny.
      synchronized (keyEntry) {
        if (keyEntry.inFlight > 0
            || keyEntry.invalidated
            || keyEntry.evicted
            || !keyEntry.hasWindows()) {
          continue;
        }
        keySize = keyEntry.computationKey.key().size();
        reportedWeight = keyEntry.keyAndMapOverhead();
        windowCount = keyEntry.windowCount();
        WindowEntry single = keyEntry.singleWindow;
        HashMap<WindowKey, WindowEntry> map = keyEntry.windows;
        if (single != null) {
          reportedWeight += collectWindowForSampling(single, namespaces, states, weights, counts);
        } else if (map != null) {
          for (WindowEntry w : map.values()) {
            reportedWeight += collectWindowForSampling(w, namespaces, states, weights, counts);
          }
        }
      }
      IdentityHashMap<Object, Boolean> visited = acc.resetVisited();
      long heap =
          HEAP_KEY_ENTRY_OVERHEAD
              + 40L
              + ((keySize + 7L) & ~7L)
              + (long) windowCount * 48L
              + (long) counts[0] * HEAP_SMALL_CELL_GROUP_OVERHEAD
              + (long) counts[1] * HEAP_LARGE_CELL_OVERHEAD
              + (long) states.size() * HEAP_SMALL_CELL_SLOT_OVERHEAD;
      for (int i = 0; i < namespaces.size(); i++) {
        heap += CacheHeapSampler.estimateObject(namespaces.get(i), 0, visited);
      }
      boolean skip = false;
      for (int i = 0; i < states.size(); i++) {
        long cellHeap = CacheHeapSampler.estimateCell(states.get(i), weights.get(i), visited);
        if (cellHeap < 0L) {
          skip = true;
          break;
        }
        heap += cellHeap;
      }
      if (!skip) {
        acc.add(reportedWeight, Math.max(reportedWeight, heap));
      }
    }
    return acc.build();
  }

  void appendSummaryHtml(
      PrintWriter response,
      long cellHits,
      long cellMisses,
      long maxCachedEntryBytes,
      CacheHeapSampler.Sample heapSample) {
    Snapshot snap = snapshot();
    long megabytes = WindmillStateCache.MEGABYTES;
    CacheStats stats = new CacheStats(hits.sum(), misses.sum(), 0L, 0L, 0L, snap.totalEvictions());
    WindmillStateCache.appendSummaryHeaderHtml(
        response, "Tiered", stats.hitRate(), cellHits, cellMisses);
    response.println(
        "<tr><th>Evictions</th><td>"
            + snap.totalEvictions()
            + " (small="
            + snap.evictionsSmall
            + ", large="
            + snap.evictionsLarge
            + ", trackedOnly="
            + snap.evictionsTrackedOnly
            + ")</td></tr>");
    response.println(
        "<tr><th>Entries</th><td>smallCells="
            + snap.smallCount
            + " (reReferenced="
            + snap.smallProvenCount
            + "), large="
            + snap.largeCount
            + ", trackedOnly="
            + snap.trackedOnlyCount
            + "</td></tr>");
    response.println("<tr><th>Weight</th><td>" + snap.totalWeight / megabytes + "MB</td></tr>");
    response.println(
        "<tr><th>Tier Weights</th><td>small="
            + snap.smallBytes / megabytes
            + "MB, large="
            + snap.largeBytes / megabytes
            + "MB, trackedOnly="
            + snap.trackedOnlyBytes / megabytes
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
            + "B, smallProtect="
            + smallProtectPercent
            + "%, trackedOnlyCap="
            + trackedOnlyCapPercent
            + "%</td></tr>");
    response.println("<tr><th>Small-State Bonus</th><td>" + snap.bonusDescription + "</td></tr>");
    WindmillStateCache.appendSummaryFooterHtml(
        response, maxWeight, keyIndex.size(), maxCachedEntryBytes, heapSample);
    response.println("</table><br>");
  }
}
