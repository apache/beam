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
import com.google.common.math.LongMath;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillState.ReadIndication;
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
 *   <li>A single global weight budget (no Guava per-segment cap) drives intrusive LRU lists that
 *       together behave as one global LRU: every node records when it was last touched and the
 *       victim is the oldest list tail (see {@link TieredCachePolicy}). Two bounded deviations
 *       apply: small-cell groups are not evicted while they total at most a few percent of the
 *       budget; and small-cell groups that have shown re-reference (a cell was read in a later work
 *       item than the one that cached the group, or a read had to fetch existing contents back from
 *       Windmill) may be retained longer by a bonus that {@link TieredCacheBonusTuner} chooses
 *       online against the plain-LRU baseline. Large shrinkable cells ({@link WindmillMultimap})
 *       are trimmed in place before being dropped.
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
 * leaves shared cell contents and LRU lists untouched (the caller still calls {@link #invalidate}
 * on failed work items, or a later {@link #forKey} replaces any abandoned pinned {@link KeyEntry}).
 */
final class TieredWindmillStateCache {

  private static final Logger LOG = LoggerFactory.getLogger(TieredWindmillStateCache.class);

  private static final long MIN_LARGE_CELL_THRESHOLD_BYTES = 64L;
  private static final int MAX_SMALL_PROTECT_PERCENT = 50;

  // Weights mirror the Guava-backed WindmillStateCache so that a given cache size holds the same
  // entries on either backend. Each (key, stateFamily, window) is charged what Guava charges for
  // its StateId and StateCacheEntry (the short stateFamily name is not counted), and each cell its
  // weight plus one hash-map entry.
  @VisibleForTesting
  static final long WINDOW_OVERHEAD =
      WindmillStateCache.PER_STATE_ID_OVERHEAD + WindmillStateCache.PER_CACHE_ENTRY_OVERHEAD;

  @VisibleForTesting static final long CELL_OVERHEAD = WindmillStateCache.HASH_MAP_ENTRY_OVERHEAD;

  // Budgets above this are never under pressure in practice; the bonus tuner is not created for
  // them so that its scaled sums cannot overflow.
  private static final long MAX_TUNED_WEIGHT_BYTES = 1L << 50;

  private static final int KEY_WINDOW_MAP_MIN_REHASH_PEAK = 32;

  private static final int SMALL_CELL_INITIAL_CAPACITY = 2;
  private static final int SMALL_CELL_MIN_SHRINK_CAPACITY = 8;
  private static final int SMALL_CELL_MAP_PROMOTE_THRESHOLD = 32;
  private static final int SMALL_CELL_MAP_DEMOTE_THRESHOLD = 16;
  private static final int PENDING_MAP_PROMOTE_THRESHOLD = 16;
  // Bound re-tiering scan steps so LruList.insertByLastTouch stays O(1) under evictionLock.
  private static final int MAX_RETIER_SCAN = 64;
  @VisibleForTesting static final int MAX_PINNED_SKIP = 256;
  private static final int INVALIDATION_EPOCH_STRIPES = 4096;
  private static final int TIER_COUNT = TieredCachePolicy.LIST_COUNT;

  /** Eviction lists, in {@link TieredCachePolicy} list-index order. */
  @VisibleForTesting
  enum Tier {
    LARGE,
    SMALL_NEW,
    SMALL_PROVEN_0,
    SMALL_PROVEN_1,
    SMALL_PROVEN_2,
    SMALL_PROVEN_3,
    SMALL_PROVEN_4;

    boolean isSmall() {
      return ordinal() >= TieredCachePolicy.SMALL_NEW;
    }
  }

  private static final Tier[] TIERS = Tier.values();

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
    // Whether every staged put for this tag was a blind WindmillBag append (not read, not cleared).
    boolean appendOnly;

    PendingPut(
        Object namespaceKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read,
        boolean appendOnly) {
      this.namespaceKey = namespaceKey;
      this.tag = tag;
      this.value = value;
      this.weight = weight;
      this.read = read;
      this.appendOnly = appendOnly;
    }
  }

  private static final class UnchangedSmallPut {
    final InternedByteString tag;
    ReadIndication read;
    long readBytes;
    boolean appendOnly;

    UnchangedSmallPut(
        InternedByteString tag, ReadIndication read, long readBytes, boolean appendOnly) {
      this.tag = tag;
      this.read = read;
      this.readBytes = readBytes;
      this.appendOnly = appendOnly;
    }
  }

  private static final class TouchedNode {
    final LruNode node;
    // Null if the node was only hit via get() (no put() in this session).
    @Nullable ReadIndication read;
    long readBytes;
    // Portion of read / readBytes contributed by cells that are definitely not demoted large cells.
    @Nullable ReadIndication nonDemotedRead;
    long nonDemotedReadBytes;
    boolean appendOnly;
    // Non-null when only a single tag in this SmallCellGroup has been get/unchanged-put touched.
    @Nullable InternedByteString onlyTag;
    boolean multiTag;
    // Non-null when only a single tag in this SmallCellGroup contributed unchanged put() reads.
    @Nullable InternedByteString onlyPutTag;
    // Lazily allocated once a second distinct tag takes the unchanged put() fast path on this
    // SmallCellGroup, so later modifying puts on any tag reconcile cleanly without leaking reads.
    @Nullable ArrayList<UnchangedSmallPut> unchangedSmallPuts;
    boolean dirtyGroup;
    boolean shrunkGroup;
    boolean suppressed;

    TouchedNode(LruNode node) {
      this.node = node;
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

    /**
     * Inserts {@code node} near its {@code lastTouch} position in O(1) bounded steps from the
     * nearer list end.
     */
    void insertByLastTouch(LruNode node, long weight) {
      Preconditions.checkState(
          node.linkedTier == null && node.prev == null && node.next == null,
          "Node is already linked in tier %s",
          node.linkedTier);
      if (count == 0) {
        addFirst(node, weight);
        return;
      }
      LruNode first = checkStateNotNull(head.next);
      if (node.lastTouch >= first.lastTouch) {
        addFirst(node, weight);
        return;
      }
      LruNode last = checkStateNotNull(tail.prev);
      if (node.lastTouch <= last.lastTouch) {
        node.prev = last;
        node.next = tail;
        last.next = node;
        tail.prev = node;
        node.linkedTier = tier;
        node.linkedWeight = weight;
        addWeight(weight);
        count++;
        return;
      }
      if (first.lastTouch - node.lastTouch <= node.lastTouch - last.lastTouch) {
        LruNode cur = first;
        int steps = 0;
        while (cur != tail && cur.lastTouch > node.lastTouch && steps < MAX_RETIER_SCAN) {
          cur = checkStateNotNull(cur.next);
          steps++;
        }
        LruNode before = checkStateNotNull(cur.prev);
        node.prev = before;
        node.next = cur;
        before.next = node;
        cur.prev = node;
      } else {
        LruNode cur = last;
        int steps = 0;
        while (cur != head && cur.lastTouch < node.lastTouch && steps < MAX_RETIER_SCAN) {
          cur = checkStateNotNull(cur.prev);
          steps++;
        }
        LruNode after = checkStateNotNull(cur.next);
        node.prev = cur;
        node.next = after;
        cur.next = node;
        after.prev = node;
      }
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
    // Number of attached WindowEntrys that currently hold a non-null smallCells group.
    int smallWindowCount;
    // Peak size of the promoted windows HashMap, used to rehash bloated tables after bursts.
    int peakWindowCount;
    @Nullable WindowEntry singleWindow;
    @Nullable HashMap<WindowKey, WindowEntry> windows;
    // Exact overhead currently contributed to smallKeyOverheadWeight and largeKeyOverheadWeight;
    // guarded by evictionLock + synchronized(this).
    long accountedSmallOverhead;
    long accountedLargeOverhead;

    KeyEntry(
        WindmillComputationKey computationKey, long cacheToken, long workToken, long birthEpoch) {
      this.computationKey = computationKey;
      this.cacheToken = cacheToken;
      this.workToken = workToken;
      this.birthEpoch = birthEpoch;
      this.keyHash =
          TieredCachePolicy.mix64(
              computationKey.shardingKey() * 0x9E3779B97F4A7C15L
                  + 31L * computationKey.computationId().hashCode()
                  + computationKey.key().hashCode());
    }

    /** Overhead charged for each of this key's windows. */
    long keyOverhead() {
      return WINDOW_OVERHEAD + computationKey.key().size();
    }

    long accountedKeyOverhead() {
      return accountedSmallOverhead + accountedLargeOverhead;
    }

    @VisibleForTesting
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
    @Nullable SmallCellGroup smallCells;
    @Nullable HashMap<InternedByteString, LargeNode> largeCells;

    WindowEntry(KeyEntry keyEntry, String stateFamily, Object namespaceKey) {
      this.keyEntry = keyEntry;
      this.stateFamily = stateFamily;
      this.namespaceKey = namespaceKey;
      this.hash = TieredCachePolicy.windowHash(keyEntry.keyHash, stateFamily, namespaceKey);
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
    // Number of cells whose weight exceeds their tag, i.e. that hold a non-empty value.
    int nonEmptyCells;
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

  private static final class Snapshot {
    final long totalWeight;
    final long smallBytes;
    final long largeBytes;
    final long keyOverheadBytes;
    final long smallCount;
    final long smallProvenCount;
    final long largeCount;
    final long evictionsSmall;
    final long evictionsLarge;
    final long shrinkCalls;
    final long shrinkBytes;
    final long eagerInvalidations;
    final String bonusDescription;

    Snapshot(TieredWindmillStateCache cache) {
      this.totalWeight = cache.totalWeightLocked();
      long small = 0L;
      long smallNodes = 0L;
      long provenNodes = 0L;
      for (int t = TieredCachePolicy.SMALL_NEW; t < TIER_COUNT; t++) {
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
      this.keyOverheadBytes = cache.smallKeyOverheadWeight + cache.largeKeyOverheadWeight;
      this.evictionsSmall = cache.evictionsSmall;
      this.evictionsLarge = cache.evictionsLarge;
      this.shrinkCalls = cache.shrinkCalls;
      this.shrinkBytes = cache.shrinkBytes;
      this.eagerInvalidations = cache.eagerInvalidations;
      TieredCacheBonusTuner t = cache.tuner;
      this.bonusDescription =
          t != null
              ? "adaptive " + t.describe()
              : (cache.fixedBonusBytes < 0L
                  ? "adaptive disabled (bonusBytes=0)"
                  : "fixed bonusBytes=" + cache.currentBonusBytes());
    }

    long totalEvictions() {
      return evictionsSmall + evictionsLarge;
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
  private final @Nullable TieredCacheBonusTuner tuner;
  private final LongSupplier nanoClock;
  private final ReentrantLock evictionLock = new ReentrantLock();

  // Guarded by evictionLock.
  private final LruList[] tierLists = new LruList[TIER_COUNT];
  private final @Nullable LruNode[] evictCursors = new LruNode[TIER_COUNT];
  private final long[] victimAges = new long[TIER_COUNT];
  private final double[] victimMultipliers = new double[TIER_COUNT];
  // Logical time, advanced once per persisting work item.
  private long clock;
  private @Nullable ArrayList<KeyEntry> pendingIndexRemovals;
  // Overhead of indexed keys with at least one SmallCellGroup vs large-only keys, so that the
  // overhead of large-only keys does not count toward protected small state.
  private long smallKeyOverheadWeight;
  private long largeKeyOverheadWeight;
  private long evictionsSmall;
  private long evictionsLarge;
  private long shrinkCalls;
  private long shrinkBytes;
  private long eagerInvalidations;
  // Set only when eviction cannot satisfy maxWeight because remaining nodes are pinned, allowing
  // unpinAfterFinish() to trigger deferred eviction without a volatile write on normal evictions.
  private volatile boolean overBudget;

  private final LongAdder hits = new LongAdder();
  private final LongAdder misses = new LongAdder();
  private final LongAdder tryLockSkips = new LongAdder();

  /**
   * @param smallProtectPercent share of the budget below which small-cell groups are not evicted
   *     while a large cell can be evicted instead (clamped to {@code [0, 50]})
   * @param fixedBonusBytes retention bonus for re-referenced small-cell groups, or a negative value
   *     to let {@link TieredCacheBonusTuner} choose it online
   */
  TieredWindmillStateCache(
      long maxWeightBytes,
      long largeCellThresholdBytes,
      int smallProtectPercent,
      long fixedBonusBytes,
      int concurrencyLevel) {
    this(
        maxWeightBytes,
        largeCellThresholdBytes,
        smallProtectPercent,
        fixedBonusBytes,
        concurrencyLevel,
        System::nanoTime);
  }

  @VisibleForTesting
  TieredWindmillStateCache(
      long maxWeightBytes,
      long largeCellThresholdBytes,
      int smallProtectPercent,
      long fixedBonusBytes,
      int concurrencyLevel,
      LongSupplier nanoClock) {
    Preconditions.checkArgument(
        maxWeightBytes >= 0L, "maxWeightBytes must be non-negative, got %s", maxWeightBytes);
    this.maxWeight = maxWeightBytes;
    this.nanoClock = nanoClock;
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
    this.smallProtectPercent = clampedProtect;
    this.smallProtectBytes =
        (this.maxWeight / 100L) * clampedProtect
            + ((this.maxWeight % 100L) * clampedProtect) / 100L;
    for (int t = 0; t < TIER_COUNT; t++) {
      tierLists[t] = new LruList(TIERS[t]);
    }
    this.fixedBonusBytes = fixedBonusBytes;
    this.tuner =
        (fixedBonusBytes < 0L && this.maxWeight > 0L && this.maxWeight <= MAX_TUNED_WEIGHT_BYTES)
            ? new TieredCacheBonusTuner(this.maxWeight, this.smallProtectBytes)
            : null;
    this.keyIndex = new ConcurrentHashMap<>(1024, 0.75f, Math.max(4, concurrencyLevel));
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

    if (high == 0L && Long.compareUnsigned(low, maxWeight) <= 0) {
      return 0L;
    }
    long diffLow = low - maxWeight;
    long diffHigh = high - (Long.compareUnsigned(low, maxWeight) < 0 ? 1L : 0L);
    return (diffHigh > 0L || diffLow < 0L) ? Long.MAX_VALUE : diffLow;
  }

  private void updateKeyOverheadLocked(
      KeyEntry keyEntry, long desiredSmallOverhead, long desiredLargeOverhead) {
    if (desiredSmallOverhead != keyEntry.accountedSmallOverhead) {
      smallKeyOverheadWeight += desiredSmallOverhead - keyEntry.accountedSmallOverhead;
      keyEntry.accountedSmallOverhead = desiredSmallOverhead;
    }
    if (desiredLargeOverhead != keyEntry.accountedLargeOverhead) {
      largeKeyOverheadWeight += desiredLargeOverhead - keyEntry.accountedLargeOverhead;
      keyEntry.accountedLargeOverhead = desiredLargeOverhead;
    }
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
      if (!keyEntry.hasWindows() && keyEntry.accountedKeyOverhead() == 0L) {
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
        updateKeyOverheadLocked(keyEntry, 0L, 0L);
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
    TieredCacheBonusTuner t = tuner;
    SmallCellGroup group = w.smallCells;
    if (group != null) {
      unlinkNodeIfLinked(group);
      if (t != null) {
        t.dropGroup(w.hash);
      }
    }
    HashMap<InternedByteString, LargeNode> large = w.largeCells;
    if (large != null) {
      for (LargeNode ln : large.values()) {
        unlinkNodeIfLinked(ln);
        if (t != null) {
          t.dropLarge(w.hash, ln.tag.hashCode());
        }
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
    long perWindow = keyEntry.keyOverhead();
    int smallWindows = keyEntry.smallWindowCount;
    int largeOnlyWindows = Math.max(0, keyEntry.windowCount() - smallWindows);
    updateKeyOverheadLocked(
        keyEntry, (long) smallWindows * perWindow, (long) largeOnlyWindows * perWindow);
    // Only mark evicted and queue keyIndex removal once no sibling FamilySession remains in flight.
    if (!keyEntry.hasWindows() && keyEntry.inFlight == 0) {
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
   * Returns the tier to evict from next per {@link TieredCachePolicy}, or -1 if none remains.
   *
   * <p>A tier is ranked by the age of the node at its cursor even if that node turns out to be
   * pinned by an in-flight work item, in which case the next unpinned node of that tier is evicted
   * instead. That node can be younger than another tier's tail, so eviction order may deviate from
   * strict age order by at most one node per pinned node per pass.
   */
  private int pickVictimTierLocked(int exhaustedMask) {
    long small = smallKeyOverheadWeight;
    for (int t = 0; t < TIER_COUNT; t++) {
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
    return TieredCachePolicy.pickVictim(victimAges, victimMultipliers, small <= smallProtectBytes);
  }

  private void evictIfNeededLocked() {
    if (excessWeightLocked() == 0L) {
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
        long needed = excessWeightLocked();
        if (needed == 0L) {
          if (overBudget) {
            overBudget = false;
          }
          break;
        }
        boolean evicted = false;
        int tierIdx;
        while ((tierIdx = pickVictimTierLocked(exhaustedMask)) >= 0) {
          if (evictOneFromLocked(tierIdx, listForOrdinal(tierIdx), needed, maxSkips)) {
            evicted = true;
            break;
          }
          exhaustedMask |= 1 << tierIdx;
        }
        if (!evicted) {
          if (!unbounded) {
            // Every tier paused at MAX_PINNED_SKIP (or reached head). Resume from each saved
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
            resetEvictCursorsLocked();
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
        synchronized (ke) {
          updateKeyOverheadLocked(ke, 0L, 0L);
        }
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
          updateKeyOverheadLocked(ke, 0L, 0L);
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
    if (freed < targetFree
        || !ws.shouldRetainInCache()
        || freed >= ln.cellWeight
        || ln.cellWeight - freed <= largeCellThresholdBytes) {
      return false;
    }
    ln.cellWeight -= freed;
    list.updateWeight(ln, ln.computedWeight());
    shrinkCalls++;
    shrinkBytes += freed;
    TieredCacheBonusTuner t = tuner;
    WindowEntry we = ln.windowEntry;
    if (t != null && we != null) {
      t.updateLargeWeight(we.hash, ln.tag.hashCode(), largeHeldBytes(ln));
    }
    return true;
  }

  /**
   * Bytes a {@link LargeNode} keeps alive in the cache. In a large-only window with {@code k} large
   * cells, the window's single {@code keyOverhead()} is split across the {@code k} cells so shadow
   * weights stay aligned with {@link #totalWeightLocked()}.
   */
  private static long largeHeldBytes(LargeNode ln) {
    WindowEntry we = ln.windowEntry;
    if (we == null || we.smallCells != null) {
      return ln.linkedWeight;
    }
    HashMap<InternedByteString, LargeNode> large = we.largeCells;
    int largeCount = large == null ? 1 : Math.max(1, large.size());
    return LongMath.saturatedAdd(ln.linkedWeight, we.keyEntry.keyOverhead() / largeCount);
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

    // Inline 1-slot + overflow list (plus lazy dedup map above 16) for touched nodes.
    // All per-session read indications live here (never on shared LruNode) so abandoning a session
    // or throwing mid-persist never leaks stale read state onto cached nodes.
    private @Nullable LruNode singleTouchedNode;
    private @Nullable ReadIndication singleTouchedRead;
    private long singleTouchedReadBytes;
    private @Nullable ReadIndication singleTouchedNonDemotedRead;
    private long singleTouchedNonDemotedReadBytes;
    private boolean singleTouchedAppendOnly;
    private @Nullable InternedByteString singleTouchedOnlyTag;
    private boolean singleTouchedMultiTag;
    private @Nullable InternedByteString singleTouchedOnlyPutTag;
    private @Nullable ArrayList<UnchangedSmallPut> singleTouchedUnchangedPuts;
    private boolean singleTouchedDirtyGroup;
    private boolean singleTouchedShrunkGroup;
    private boolean singleTouchedSuppressed;
    private @Nullable ArrayList<TouchedNode> touchedReadNodes;
    private @Nullable HashMap<LruNode, TouchedNode> touchedReadMap;

    // Inline 1-slot + lazy overflow staging for pending puts (applied only inside persistDirty).
    private @Nullable Object pendingNs0;
    private @Nullable InternedByteString pendingTag0;
    private @Nullable State pendingVal0;
    private long pendingWeight0;
    private ReadIndication pendingRead0 = ReadIndication.NOT_READ;
    private boolean pendingAppendOnly0;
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
      singleTouchedRead = null;
      singleTouchedReadBytes = 0L;
      singleTouchedNonDemotedRead = null;
      singleTouchedNonDemotedReadBytes = 0L;
      singleTouchedAppendOnly = false;
      singleTouchedOnlyTag = null;
      singleTouchedMultiTag = false;
      singleTouchedOnlyPutTag = null;
      singleTouchedUnchangedPuts = null;
      singleTouchedDirtyGroup = false;
      singleTouchedShrunkGroup = false;
      singleTouchedSuppressed = false;
      touchedReadNodes = null;
      touchedReadMap = null;
      pendingNs0 = null;
      pendingTag0 = null;
      pendingVal0 = null;
      pendingRead0 = ReadIndication.NOT_READ;
      pendingAppendOnly0 = false;
      pendingList = null;
      pendingMap = null;
    }

    @VisibleForTesting
    boolean hasRetainedReferencesForTesting() {
      return lastNsKey != null
          || lastWindow != null
          || singleTouchedNode != null
          || singleTouchedOnlyTag != null
          || singleTouchedOnlyPutTag != null
          || singleTouchedUnchangedPuts != null
          || touchedReadNodes != null
          || touchedReadMap != null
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

    /** Returns an existing overflow {@link TouchedNode} for {@code node}, or {@code null}. */
    private @Nullable TouchedNode findOverflowTouched(LruNode node) {
      HashMap<LruNode, TouchedNode> map = touchedReadMap;
      if (map != null) {
        return map.get(node);
      }
      ArrayList<TouchedNode> list = touchedReadNodes;
      if (list != null) {
        for (int i = 0; i < list.size(); i++) {
          TouchedNode tn = list.get(i);
          if (tn.node == node) {
            return tn;
          }
        }
      }
      return null;
    }

    /** Returns or creates an overflow {@link TouchedNode} for {@code node} (not slot 0). */
    private TouchedNode getOrCreateOverflowTouched(LruNode node) {
      TouchedNode existing = findOverflowTouched(node);
      if (existing != null) {
        return existing;
      }
      TouchedNode added = new TouchedNode(node);
      HashMap<LruNode, TouchedNode> map = touchedReadMap;
      if (map != null) {
        map.put(node, added);
        checkStateNotNull(touchedReadNodes).add(added);
        return added;
      }
      ArrayList<TouchedNode> list = touchedReadNodes;
      if (list == null) {
        list = new ArrayList<>(4);
        touchedReadNodes = list;
      }
      list.add(added);
      if (list.size() > PENDING_MAP_PROMOTE_THRESHOLD) {
        HashMap<LruNode, TouchedNode> promoted = Maps.newHashMapWithExpectedSize(list.size());
        for (int i = 0; i < list.size(); i++) {
          TouchedNode tn = list.get(i);
          promoted.put(tn.node, tn);
        }
        touchedReadMap = promoted;
      }
      return added;
    }

    private void recordGetTouch(LruNode node, @Nullable InternedByteString tag) {
      LruNode single = singleTouchedNode;
      if (single == null) {
        singleTouchedNode = node;
        singleTouchedOnlyTag = tag;
        return;
      }
      if (single == node) {
        if (!singleTouchedMultiTag && tag != null) {
          if (singleTouchedOnlyTag == null) {
            singleTouchedOnlyTag = tag;
          } else if (!sameTag(singleTouchedOnlyTag, tag)) {
            singleTouchedMultiTag = true;
            singleTouchedOnlyTag = null;
          }
        }
        return;
      }
      TouchedNode tn = getOrCreateOverflowTouched(node);
      if (!tn.multiTag && tag != null) {
        if (tn.onlyTag == null) {
          tn.onlyTag = tag;
        } else if (!sameTag(tn.onlyTag, tag)) {
          tn.multiTag = true;
          tn.onlyTag = null;
        }
      }
    }

    private void recomputeSingleFromUnchangedPuts() {
      ArrayList<UnchangedSmallPut> puts = singleTouchedUnchangedPuts;
      if (puts == null || puts.isEmpty()) {
        singleTouchedRead = null;
        singleTouchedReadBytes = 0L;
        singleTouchedNonDemotedRead = null;
        singleTouchedNonDemotedReadBytes = 0L;
        singleTouchedAppendOnly = false;
        return;
      }
      ReadIndication merged = puts.get(0).read;
      long bytes = puts.get(0).readBytes;
      boolean app = puts.get(0).appendOnly;
      for (int i = 1; i < puts.size(); i++) {
        UnchangedSmallPut u = puts.get(i);
        merged = merged.strongest(u.read);
        bytes += u.readBytes;
        app &= u.appendOnly;
      }
      singleTouchedRead = merged;
      singleTouchedReadBytes = bytes;
      singleTouchedNonDemotedRead = merged;
      singleTouchedNonDemotedReadBytes = bytes;
      singleTouchedAppendOnly = app;
    }

    private void recomputeOverflowFromUnchangedPuts(TouchedNode tn) {
      ArrayList<UnchangedSmallPut> puts = tn.unchangedSmallPuts;
      if (puts == null || puts.isEmpty()) {
        tn.read = null;
        tn.readBytes = 0L;
        tn.nonDemotedRead = null;
        tn.nonDemotedReadBytes = 0L;
        tn.appendOnly = false;
        return;
      }
      ReadIndication merged = puts.get(0).read;
      long bytes = puts.get(0).readBytes;
      boolean app = puts.get(0).appendOnly;
      for (int i = 1; i < puts.size(); i++) {
        UnchangedSmallPut u = puts.get(i);
        merged = merged.strongest(u.read);
        bytes += u.readBytes;
        app &= u.appendOnly;
      }
      tn.read = merged;
      tn.readBytes = bytes;
      tn.nonDemotedRead = merged;
      tn.nonDemotedReadBytes = bytes;
      tn.appendOnly = app;
    }

    private void recordUnchangedPutTouch(
        LruNode node,
        @Nullable InternedByteString tag,
        ReadIndication read,
        long readBytes,
        boolean appendOnly) {
      LruNode single = singleTouchedNode;
      if (single == null) {
        singleTouchedNode = node;
        singleTouchedRead = read;
        singleTouchedReadBytes = readBytes;
        singleTouchedNonDemotedRead = read;
        singleTouchedNonDemotedReadBytes = readBytes;
        singleTouchedAppendOnly = appendOnly;
        singleTouchedOnlyTag = tag;
        singleTouchedOnlyPutTag = tag;
        return;
      }
      if (single == node) {
        if (tag == null) {
          // LargeNode: one tag per node.
          ReadIndication prevRead = singleTouchedRead;
          singleTouchedAppendOnly =
              prevRead == null ? appendOnly : (singleTouchedAppendOnly && appendOnly);
          singleTouchedRead = prevRead == null ? read : prevRead.strongest(read);
          singleTouchedNonDemotedRead = singleTouchedRead;
        } else {
          ArrayList<UnchangedSmallPut> puts = singleTouchedUnchangedPuts;
          if (puts != null) {
            boolean updated = false;
            for (int i = 0; i < puts.size(); i++) {
              UnchangedSmallPut u = puts.get(i);
              if (sameTag(u.tag, tag)) {
                u.read = u.read.strongest(read);
                u.readBytes = Math.max(u.readBytes, readBytes);
                u.appendOnly &= appendOnly;
                updated = true;
                break;
              }
            }
            if (!updated) {
              puts.add(new UnchangedSmallPut(tag, read, readBytes, appendOnly));
            }
            recomputeSingleFromUnchangedPuts();
          } else {
            InternedByteString onlyPut = singleTouchedOnlyPutTag;
            if (onlyPut == null) {
              singleTouchedOnlyPutTag = tag;
              singleTouchedRead = read;
              singleTouchedReadBytes = readBytes;
              singleTouchedNonDemotedRead = read;
              singleTouchedNonDemotedReadBytes = readBytes;
              singleTouchedAppendOnly = appendOnly;
            } else if (sameTag(onlyPut, tag)) {
              ReadIndication prevRead = singleTouchedRead;
              singleTouchedAppendOnly =
                  prevRead == null ? appendOnly : (singleTouchedAppendOnly && appendOnly);
              singleTouchedRead = prevRead == null ? read : prevRead.strongest(read);
              singleTouchedReadBytes = Math.max(singleTouchedReadBytes, readBytes);
              singleTouchedNonDemotedRead = singleTouchedRead;
              singleTouchedNonDemotedReadBytes = singleTouchedReadBytes;
            } else {
              // Second distinct unchanged put tag on this SmallCellGroup: promote to per-tag list
              // so any later modifying put reconciles cleanly.
              puts = new ArrayList<>(4);
              ReadIndication prevRead =
                  singleTouchedRead != null ? singleTouchedRead : ReadIndication.NOT_READ;
              puts.add(
                  new UnchangedSmallPut(
                      onlyPut, prevRead, singleTouchedReadBytes, singleTouchedAppendOnly));
              puts.add(new UnchangedSmallPut(tag, read, readBytes, appendOnly));
              singleTouchedUnchangedPuts = puts;
              singleTouchedOnlyPutTag = null;
              recomputeSingleFromUnchangedPuts();
            }
          }
          if (!singleTouchedMultiTag) {
            if (singleTouchedOnlyTag == null) {
              singleTouchedOnlyTag = tag;
            } else if (!sameTag(singleTouchedOnlyTag, tag)) {
              singleTouchedMultiTag = true;
              singleTouchedOnlyTag = null;
            }
          }
        }
        singleTouchedSuppressed = false;
        return;
      }
      TouchedNode tn = getOrCreateOverflowTouched(node);
      if (tag == null) {
        ReadIndication prevRead = tn.read;
        tn.appendOnly = prevRead == null ? appendOnly : (tn.appendOnly && appendOnly);
        tn.read = prevRead == null ? read : prevRead.strongest(read);
        tn.nonDemotedRead = tn.read;
      } else {
        ArrayList<UnchangedSmallPut> puts = tn.unchangedSmallPuts;
        if (puts != null) {
          boolean updated = false;
          for (int i = 0; i < puts.size(); i++) {
            UnchangedSmallPut u = puts.get(i);
            if (sameTag(u.tag, tag)) {
              u.read = u.read.strongest(read);
              u.readBytes = Math.max(u.readBytes, readBytes);
              u.appendOnly &= appendOnly;
              updated = true;
              break;
            }
          }
          if (!updated) {
            puts.add(new UnchangedSmallPut(tag, read, readBytes, appendOnly));
          }
          recomputeOverflowFromUnchangedPuts(tn);
        } else {
          InternedByteString onlyPut = tn.onlyPutTag;
          if (onlyPut == null) {
            tn.onlyPutTag = tag;
            tn.read = read;
            tn.readBytes = readBytes;
            tn.nonDemotedRead = read;
            tn.nonDemotedReadBytes = readBytes;
            tn.appendOnly = appendOnly;
          } else if (sameTag(onlyPut, tag)) {
            ReadIndication prevRead = tn.read;
            tn.appendOnly = prevRead == null ? appendOnly : (tn.appendOnly && appendOnly);
            tn.read = prevRead == null ? read : prevRead.strongest(read);
            tn.readBytes = Math.max(tn.readBytes, readBytes);
            tn.nonDemotedRead = tn.read;
            tn.nonDemotedReadBytes = tn.readBytes;
          } else {
            puts = new ArrayList<>(4);
            ReadIndication prevRead = tn.read != null ? tn.read : ReadIndication.NOT_READ;
            puts.add(new UnchangedSmallPut(onlyPut, prevRead, tn.readBytes, tn.appendOnly));
            puts.add(new UnchangedSmallPut(tag, read, readBytes, appendOnly));
            tn.unchangedSmallPuts = puts;
            tn.onlyPutTag = null;
            recomputeOverflowFromUnchangedPuts(tn);
          }
        }
        if (!tn.multiTag) {
          if (tn.onlyTag == null) {
            tn.onlyTag = tag;
          } else if (!sameTag(tn.onlyTag, tag)) {
            tn.multiTag = true;
            tn.onlyTag = null;
          }
        }
      }
      tn.suppressed = false;
    }

    private void recordDirtyGroupTouch(
        SmallCellGroup group, ReadIndication read, long readBytes, boolean fromDemotedCandidate) {
      LruNode single = singleTouchedNode;
      if (single == null) {
        singleTouchedNode = group;
        singleTouchedRead = read;
        singleTouchedReadBytes = readBytes;
        if (!fromDemotedCandidate) {
          singleTouchedNonDemotedRead = read;
          singleTouchedNonDemotedReadBytes = readBytes;
        }
        singleTouchedMultiTag = true;
        singleTouchedOnlyTag = null;
        singleTouchedOnlyPutTag = null;
        singleTouchedUnchangedPuts = null;
        singleTouchedDirtyGroup = true;
        return;
      }
      if (single == group) {
        singleTouchedRead = singleTouchedRead == null ? read : singleTouchedRead.strongest(read);
        singleTouchedReadBytes += readBytes;
        if (!fromDemotedCandidate) {
          singleTouchedNonDemotedRead =
              singleTouchedNonDemotedRead == null
                  ? read
                  : singleTouchedNonDemotedRead.strongest(read);
          singleTouchedNonDemotedReadBytes += readBytes;
        }
        singleTouchedMultiTag = true;
        singleTouchedOnlyTag = null;
        singleTouchedOnlyPutTag = null;
        singleTouchedUnchangedPuts = null;
        singleTouchedDirtyGroup = true;
        singleTouchedSuppressed = false;
        return;
      }
      TouchedNode tn = getOrCreateOverflowTouched(group);
      tn.read = tn.read == null ? read : tn.read.strongest(read);
      tn.readBytes += readBytes;
      if (!fromDemotedCandidate) {
        tn.nonDemotedRead = tn.nonDemotedRead == null ? read : tn.nonDemotedRead.strongest(read);
        tn.nonDemotedReadBytes += readBytes;
      }
      tn.multiTag = true;
      tn.onlyTag = null;
      tn.onlyPutTag = null;
      tn.unchangedSmallPuts = null;
      tn.dirtyGroup = true;
      tn.suppressed = false;
    }

    /**
     * Marks a {@link SmallCellGroup} that lost a cell during {@code persistDirty} so final
     * re-tiering and {@code tuner.updateGroupWeight} run once after all pending puts finish.
     */
    private void recordShrunkGroup(SmallCellGroup group) {
      LruNode single = singleTouchedNode;
      if (single == null) {
        singleTouchedNode = group;
        singleTouchedShrunkGroup = true;
        singleTouchedSuppressed = true;
        return;
      }
      if (single == group) {
        singleTouchedShrunkGroup = true;
        return;
      }
      TouchedNode tn = findOverflowTouched(group);
      if (tn != null) {
        tn.shrunkGroup = true;
      } else {
        TouchedNode added = getOrCreateOverflowTouched(group);
        added.shrunkGroup = true;
        added.suppressed = true;
      }
    }

    /**
     * Suppresses a previously recorded touch for a node already processed in {@code persistDirty}.
     */
    private void suppressTouch(LruNode node) {
      if (singleTouchedNode == node) {
        singleTouchedSuppressed = true;
        return;
      }
      TouchedNode tn = findOverflowTouched(node);
      if (tn != null) {
        tn.suppressed = true;
      }
    }

    /**
     * If {@code group} was only touched in this session via {@code migratedTag} (and had no other
     * small-cell writes), suppress its promotion so untouched siblings are not promoted when {@code
     * migratedTag} moves to {@link LargeNode}.
     */
    private void suppressIfOnlyTagTouch(SmallCellGroup group, InternedByteString migratedTag) {
      if (singleTouchedNode == group) {
        if (!singleTouchedDirtyGroup
            && !singleTouchedMultiTag
            && sameTag(singleTouchedOnlyTag, migratedTag)) {
          singleTouchedSuppressed = true;
          singleTouchedRead = null;
          singleTouchedReadBytes = 0L;
          singleTouchedNonDemotedRead = null;
          singleTouchedNonDemotedReadBytes = 0L;
          singleTouchedOnlyPutTag = null;
          singleTouchedUnchangedPuts = null;
        }
        return;
      }
      TouchedNode tn = findOverflowTouched(group);
      if (tn != null && !tn.dirtyGroup && !tn.multiTag && sameTag(tn.onlyTag, migratedTag)) {
        tn.suppressed = true;
        tn.read = null;
        tn.readBytes = 0L;
        tn.nonDemotedRead = null;
        tn.nonDemotedReadBytes = 0L;
        tn.onlyPutTag = null;
        tn.unchangedSmallPuts = null;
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
        boolean appendOnly,
        @Nullable PendingKey prebuiltKey) {
      if (pendingTag0 == null) {
        pendingNs0 = nsKey;
        pendingTag0 = tag;
        pendingVal0 = value;
        pendingWeight0 = weight;
        pendingRead0 = read;
        pendingAppendOnly0 = appendOnly;
        return;
      }
      PendingPut added = new PendingPut(nsKey, tag, value, weight, read, appendOnly);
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
            recordGetTouch(group, encodedAddress);
            return s;
          }
        }
        HashMap<InternedByteString, LargeNode> large = w.largeCells;
        if (large != null) {
          LargeNode ln = large.get(encodedAddress);
          if (ln != null) {
            hits.increment();
            recordGetTouch(ln, null);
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
      boolean clearedByUser =
          value instanceof WindmillBag && ((WindmillBag<?>) value).consumeClearedByUser();
      boolean appendOnly =
          read == ReadIndication.NOT_READ && value instanceof WindmillBag && !clearedByUser;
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
          pendingAppendOnly0 &= appendOnly;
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
            existing.appendOnly &= appendOnly;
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
                p.appendOnly &= appendOnly;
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
            long readBytes =
                (read == ReadIndication.READ || read == ReadIndication.READ_FETCHED) ? weight : 0L;
            recordUnchangedPutTouch(group, encodedAddress, read, readBytes, appendOnly);
            return;
          }
        } else {
          HashMap<InternedByteString, LargeNode> large = w.largeCells;
          LargeNode ln = large == null ? null : large.get(encodedAddress);
          if (ln != null && ln.state == value && ln.cellWeight == weight) {
            recordUnchangedPutTouch(ln, null, read, 0L, appendOnly);
            return;
          }
        }
        // Reconcile any prior unchanged-fast-path put() for this same tag in this session so its
        // read indication / appendOnly flag transfers to the new PendingPut rather than being lost
        // or leaking onto untouched siblings.
        HashMap<InternedByteString, LargeNode> large = w.largeCells;
        LargeNode priorLn = large == null ? null : large.get(encodedAddress);
        if (priorLn != null) {
          if (singleTouchedNode == priorLn && singleTouchedRead != null) {
            read = singleTouchedRead.strongest(read);
            appendOnly &= singleTouchedAppendOnly;
            singleTouchedRead = null;
            singleTouchedAppendOnly = false;
            singleTouchedSuppressed = true;
          } else {
            TouchedNode tn = findOverflowTouched(priorLn);
            if (tn != null && tn.read != null) {
              read = tn.read.strongest(read);
              appendOnly &= tn.appendOnly;
              tn.read = null;
              tn.appendOnly = false;
              tn.suppressed = true;
            }
          }
        }
        SmallCellGroup priorGroup = w.smallCells;
        if (priorGroup != null && priorGroup.get(encodedAddress) != null) {
          if (singleTouchedNode == priorGroup) {
            ArrayList<UnchangedSmallPut> puts = singleTouchedUnchangedPuts;
            if (puts != null) {
              for (int i = 0; i < puts.size(); i++) {
                UnchangedSmallPut u = puts.get(i);
                if (sameTag(u.tag, encodedAddress)) {
                  read = u.read.strongest(read);
                  appendOnly &= u.appendOnly;
                  puts.remove(i);
                  recomputeSingleFromUnchangedPuts();
                  break;
                }
              }
            } else if (sameTag(singleTouchedOnlyPutTag, encodedAddress)
                && singleTouchedRead != null) {
              read = singleTouchedRead.strongest(read);
              appendOnly &= singleTouchedAppendOnly;
              singleTouchedRead = null;
              singleTouchedReadBytes = 0L;
              singleTouchedNonDemotedRead = null;
              singleTouchedNonDemotedReadBytes = 0L;
              singleTouchedAppendOnly = false;
              singleTouchedOnlyPutTag = null;
            }
          } else {
            TouchedNode tn = findOverflowTouched(priorGroup);
            if (tn != null) {
              ArrayList<UnchangedSmallPut> puts = tn.unchangedSmallPuts;
              if (puts != null) {
                for (int i = 0; i < puts.size(); i++) {
                  UnchangedSmallPut u = puts.get(i);
                  if (sameTag(u.tag, encodedAddress)) {
                    read = u.read.strongest(read);
                    appendOnly &= u.appendOnly;
                    puts.remove(i);
                    recomputeOverflowFromUnchangedPuts(tn);
                    break;
                  }
                }
              } else if (sameTag(tn.onlyPutTag, encodedAddress) && tn.read != null) {
                read = tn.read.strongest(read);
                appendOnly &= tn.appendOnly;
                tn.read = null;
                tn.readBytes = 0L;
                tn.nonDemotedRead = null;
                tn.nonDemotedReadBytes = 0L;
                tn.appendOnly = false;
                tn.onlyPutTag = null;
              }
            }
          }
        }
      }
      insertNewPending(nsKey, encodedAddress, value, weight, read, appendOnly, prebuiltKey);
    }

    private boolean hasOversizedTouchedNode(long maxEntryBytesLimit) {
      if (maxEntryBytesLimit == Long.MAX_VALUE) {
        return false;
      }
      LruNode single = singleTouchedNode;
      if (single != null && single.computedWeight() > maxEntryBytesLimit) {
        return true;
      }
      ArrayList<TouchedNode> list = touchedReadNodes;
      if (list != null) {
        for (int i = 0; i < list.size(); i++) {
          if (list.get(i).node.computedWeight() > maxEntryBytesLimit) {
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

    private void maybeStepTunerLocked() {
      TieredCacheBonusTuner bonusTuner = tuner;
      if (bonusTuner != null && bonusTuner.dueForClockCheck()) {
        bonusTuner.maybeStep(nanoClock.getAsLong());
      }
    }

    private void promoteTouchedReadOnly() {
      LruNode single = singleTouchedNode;
      if (single == null) {
        return;
      }
      ArrayList<TouchedNode> list = touchedReadNodes;
      if (evictionLock.tryLock()) {
        try {
          if (!keyEntry.invalidated && !keyEntry.evicted) {
            beginPersistLocked();
            if (!singleTouchedSuppressed) {
              touchReadOnlySlotLocked(
                  single, singleTouchedRead, singleTouchedReadBytes, singleTouchedAppendOnly);
            }
            if (list != null) {
              for (int i = 0; i < list.size(); i++) {
                TouchedNode tn = list.get(i);
                if (!tn.suppressed) {
                  touchReadOnlySlotLocked(tn.node, tn.read, tn.readBytes, tn.appendOnly);
                }
              }
            }
            maybeStepTunerLocked();
          }
        } finally {
          evictionLock.unlock();
        }
      } else {
        tryLockSkips.increment();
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

    /**
     * Records re-reference, promotes, and reports to the tuner an unchanged node this work item
     * touched. A {@code null} {@code read} denotes a get-only touch (no {@code put} in this
     * session).
     */
    private void touchReadOnlySlotLocked(
        LruNode node, @Nullable ReadIndication read, long readBytes, boolean appendOnly) {
      if (node.linkedTier == null) {
        return;
      }
      if (node instanceof SmallCellGroup) {
        SmallCellGroup group = (SmallCellGroup) node;
        if (read == null) {
          promoteTouchedNodeLocked(group);
          TieredCacheBonusTuner t = tuner;
          WindowEntry we = group.windowEntry;
          if (t != null && we != null && group.linkedTier != null) {
            t.touchLiveGroup(
                we.hash, groupHeldBytes(group, group.linkedWeight), group.nonEmptyCells == 0);
          }
        } else {
          noteGroupReadLocked(group, read);
          promoteTouchedNodeLocked(group);
          reportGroupAccessLocked(group, read, readBytes, read, readBytes);
        }
      } else if (node instanceof LargeNode) {
        promoteTouchedNodeLocked(node);
        ReadIndication largeRead = read != null ? read : ReadIndication.UNTRACKED;
        reportLargeAccessLocked((LargeNode) node, largeRead, read != null && appendOnly);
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
        SmallCellGroup group,
        ReadIndication read,
        long readBytes,
        ReadIndication nonDemotedRead,
        long nonDemotedReadBytes) {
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
          group.nonEmptyCells == 0,
          nonDemotedRead,
          nonDemotedReadBytes);
    }

    private void reportLargeAccessLocked(LargeNode ln, ReadIndication read, boolean appendOnly) {
      TieredCacheBonusTuner t = tuner;
      WindowEntry we = ln.windowEntry;
      if (t == null || we == null || ln.linkedTier == null) {
        return;
      }
      t.accessLarge(we.hash, ln.tag.hashCode(), largeHeldBytes(ln), read, appendOnly);
    }

    private void reportGroupRemovalLocked(long windowHash) {
      TieredCacheBonusTuner t = tuner;
      if (t != null) {
        t.removeGroup(windowHash);
      }
    }

    /**
     * Tells the tuner that {@code tag} is not, or is no longer, a large cell of its window, and
     * returns whether any shadow tracked it as a large cell.
     */
    private boolean reportNotLargeLocked(
        long windowHash, InternedByteString tag, ReadIndication read, boolean demotedToGroup) {
      TieredCacheBonusTuner t = tuner;
      return t != null && t.removeLarge(windowHash, tag.hashCode(), read, demotedToGroup);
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
            beginPersistLocked();
            InternedByteString tag0 = pendingTag0;
            if (tag0 != null) {
              applyPendingPutLocked(
                  checkStateNotNull(pendingNs0),
                  tag0,
                  checkStateNotNull(pendingVal0),
                  pendingWeight0,
                  pendingRead0,
                  pendingAppendOnly0,
                  maxSingleNodeWeight);
              ArrayList<PendingPut> list = pendingList;
              if (list != null) {
                for (int i = 0; i < list.size(); i++) {
                  PendingPut p = list.get(i);
                  applyPendingPutLocked(
                      p.namespaceKey,
                      p.tag,
                      p.value,
                      p.weight,
                      p.read,
                      p.appendOnly,
                      maxSingleNodeWeight);
                }
              }
            }
            LruNode single = singleTouchedNode;
            if (single != null) {
              processTouchedSlotLocked(
                  single,
                  singleTouchedRead,
                  singleTouchedReadBytes,
                  singleTouchedNonDemotedRead,
                  singleTouchedNonDemotedReadBytes,
                  singleTouchedAppendOnly,
                  singleTouchedDirtyGroup,
                  singleTouchedShrunkGroup,
                  singleTouchedSuppressed,
                  maxSingleNodeWeight,
                  maxEntryBytesLimit);
              ArrayList<TouchedNode> list = touchedReadNodes;
              if (list != null) {
                for (int i = 0; i < list.size(); i++) {
                  TouchedNode tn = list.get(i);
                  processTouchedSlotLocked(
                      tn.node,
                      tn.read,
                      tn.readBytes,
                      tn.nonDemotedRead,
                      tn.nonDemotedReadBytes,
                      tn.appendOnly,
                      tn.dirtyGroup,
                      tn.shrunkGroup,
                      tn.suppressed,
                      maxSingleNodeWeight,
                      maxEntryBytesLimit);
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
        maybeStepTunerLocked();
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
        Object nsKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read,
        boolean appendOnly,
        long maxSingleNodeWeight) {
      if (weight > largeCellThresholdBytes) {
        applyLargePutLocked(nsKey, tag, value, weight, read, appendOnly, maxSingleNodeWeight);
      } else {
        applySmallPutLocked(nsKey, tag, value, weight, read);
      }
    }

    private void applyLargePutLocked(
        Object nsKey,
        InternedByteString tag,
        State value,
        long weight,
        ReadIndication read,
        boolean appendOnly,
        long maxSingleNodeWeight) {
      long largeWeight = LongMath.saturatedAdd(CELL_OVERHEAD, weight);
      WindowEntry w = findWindow(nsKey);
      if (w == null) {
        if (largeWeight > maxSingleNodeWeight) {
          reportNotLargeLocked(
              TieredCachePolicy.windowHash(keyEntry.keyHash, stateFamily, nsKey), tag, read, false);
          return;
        }
        w = new WindowEntry(keyEntry, stateFamily, nsKey);
        LargeNode ln = new LargeNode(w, tag, value, weight);
        HashMap<InternedByteString, LargeNode> large = new HashMap<>(2);
        large.put(tag, ln);
        w.largeCells = large;
        keyEntry.putWindow(w);
        cacheWindowSlot(nsKey, w);
        upsertNodeLocked(ln, Tier.LARGE, largeWeight);
        reportLargeAccessLocked(ln, read, appendOnly);
        suppressTouch(ln);
        return;
      }
      if (largeWeight > maxSingleNodeWeight) {
        removeSmallCellLocked(w, tag, maxSingleNodeWeight);
        removeLargeTagLocked(w, tag);
        reportNotLargeLocked(w.hash, tag, read, false);
        if (w.isEmpty()) {
          keyEntry.removeWindow(w);
          cacheWindowSlot(nsKey, null);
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
      reportLargeAccessLocked(ln, read, appendOnly);
      suppressTouch(ln);
    }

    private void applySmallPutLocked(
        Object nsKey, InternedByteString tag, State value, long weight, ReadIndication read) {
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
        group.birthClock = clock;
        createdGroup = true;
      }
      group.put(tag, value, weight);
      // Defer removing a replaced large cell until group.put succeeds (cannot throw).
      boolean wasLarge = !created && removeLargeTagLocked(w, tag);
      // Reported even if this cache held no large cell for the tag: a cache with another bonus
      // might, and has to learn that the cell is now small. When wasLarge is true, this cache
      // already excludes the demoted tag's read from groupRead below, so any remaining group read
      // belongs to a co-located small sibling and must not be suppressed in the tuner.
      boolean anyShadowHadLarge = reportNotLargeLocked(w.hash, tag, read, !wasLarge);
      if (created) {
        keyEntry.putWindow(w);
        cacheWindowSlot(nsKey, w);
      }
      if (createdGroup) {
        w.setSmallCells(group);
      }
      // Keep the group linked with its exact weight immediately so an exception in a later pending
      // put never leaves w.smallCells unlinked; final tiering, size-limit eviction, and a single
      // coalesced tuner report happen in processTouchedSlotLocked.
      long gw = group.computedWeight();
      Tier currentTier = group.linkedTier;
      if (currentTier == null) {
        group.lastTouch = clock;
        listFor(Tier.SMALL_NEW).addFirst(group, gw);
      } else {
        listFor(currentTier).updateWeight(group, gw);
      }
      // If this tag was demoted from a LargeNode in this cache, its read belonged to the large
      // cell rather than the small-cell group.
      ReadIndication groupRead = wasLarge ? ReadIndication.NOT_READ : read;
      long groupReadBytes =
          (groupRead == ReadIndication.READ || groupRead == ReadIndication.READ_FETCHED)
              ? weight
              : 0L;
      recordDirtyGroupTouch(group, groupRead, groupReadBytes, !wasLarge && anyShadowHadLarge);
    }

    /** Removes the large cell for {@code tag}, if the window has one. */
    private boolean removeLargeTagLocked(WindowEntry w, InternedByteString tag) {
      HashMap<InternedByteString, LargeNode> large = w.largeCells;
      if (large == null) {
        return false;
      }
      LargeNode old = large.remove(tag);
      if (old != null) {
        unlinkNodeIfLinked(old);
      }
      if (large.isEmpty()) {
        w.largeCells = null;
      }
      return old != null;
    }

    private void removeSmallCellLocked(
        WindowEntry w, InternedByteString tag, long maxSingleNodeWeight) {
      SmallCellGroup group = w.smallCells;
      if (group == null || !group.remove(tag)) {
        return;
      }
      suppressIfOnlyTagTouch(group, tag);
      if (group.size == 0) {
        unlinkNodeIfLinked(group);
        w.setSmallCells(null);
        reportGroupRemovalLocked(w.hash);
        return;
      }
      long gw = group.computedWeight();
      if (gw > maxSingleNodeWeight) {
        unlinkNodeIfLinked(group);
        w.setSmallCells(null);
        reportGroupRemovalLocked(w.hash);
      } else {
        // Update weight in O(1) immediately for consistency; defer re-tiering and
        // tuner.updateGroupWeight until processTouchedSlotLocked so a sibling small put in the
        // same work item sees the final group weight without dropping a proven shadow node.
        Tier tier = group.linkedTier;
        if (tier != null) {
          listFor(tier).updateWeight(group, gw);
        } else {
          group.lastTouch = clock;
          listFor(Tier.SMALL_NEW).addFirst(group, gw);
        }
        recordShrunkGroup(group);
      }
    }

    private void processTouchedSlotLocked(
        LruNode node,
        @Nullable ReadIndication read,
        long readBytes,
        @Nullable ReadIndication nonDemotedRead,
        long nonDemotedReadBytes,
        boolean appendOnly,
        boolean dirtyGroup,
        boolean shrunkGroup,
        boolean suppressed,
        long maxSingleNodeWeight,
        long maxEntryBytesLimit) {
      if (dirtyGroup) {
        SmallCellGroup group = (SmallCellGroup) node;
        WindowEntry we = group.windowEntry;
        if (we == null || we.smallCells != group || group.size == 0) {
          return;
        }
        long gw = group.computedWeight();
        if (gw > maxSingleNodeWeight) {
          unlinkNodeIfLinked(group);
          we.setSmallCells(null);
          if (we.isEmpty()) {
            keyEntry.removeWindow(we);
            cacheWindowSlot(we.namespaceKey, null);
          }
          reportGroupRemovalLocked(we.hash);
          return;
        }
        ReadIndication mergedRead = read != null ? read : ReadIndication.NOT_READ;
        ReadIndication mergedNonDemoted =
            nonDemotedRead != null ? nonDemotedRead : ReadIndication.NOT_READ;
        noteGroupReadLocked(group, mergedRead);
        upsertNodeLocked(group, smallTierFor(group, gw), gw);
        reportGroupAccessLocked(
            group, mergedRead, readBytes, mergedNonDemoted, nonDemotedReadBytes);
        return;
      }
      if (suppressed) {
        if (shrunkGroup) {
          SmallCellGroup group = (SmallCellGroup) node;
          WindowEntry we = group.windowEntry;
          Tier tier = group.linkedTier;
          if (we != null && we.smallCells == group && group.size > 0 && tier != null) {
            long gw = group.computedWeight();
            Tier desired = smallTierFor(group, gw);
            if (desired != tier) {
              listFor(tier).remove(group);
              listFor(desired).insertByLastTouch(group, gw);
            }
            TieredCacheBonusTuner t = tuner;
            if (t != null) {
              t.updateGroupWeight(we.hash, groupHeldBytes(group, gw), group.nonEmptyCells == 0);
            }
          }
        }
        return;
      }
      if (node.linkedTier == null) {
        return;
      }
      if (maxEntryBytesLimit < Long.MAX_VALUE && node.computedWeight() > maxEntryBytesLimit) {
        WindowEntry we = node.windowEntry;
        if (we != null) {
          if (node instanceof LargeNode) {
            reportNotLargeLocked(
                we.hash,
                ((LargeNode) node).tag,
                read != null ? read : ReadIndication.UNTRACKED,
                false);
          } else {
            reportGroupRemovalLocked(we.hash);
          }
        }
        unlinkAndDetachNodeLocked(keyEntry, node);
        return;
      }
      touchReadOnlySlotLocked(node, read, readBytes, appendOnly);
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
            && keyEntry.accountedKeyOverhead() == 0L) {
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
      totalEvict = evictionsSmall + evictionsLarge;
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
            + ", large="
            + snap.evictionsLarge
            + ")</td></tr>");
    response.println(
        "<tr><th>Entries</th><td>smallCells="
            + snap.smallCount
            + " (reReferenced="
            + snap.smallProvenCount
            + "), large="
            + snap.largeCount
            + "</td></tr>");
    response.println("<tr><th>Weight</th><td>" + snap.totalWeight / megabytes + "MB</td></tr>");
    response.println(
        "<tr><th>Tier Weights</th><td>small="
            + snap.smallBytes / megabytes
            + "MB, large="
            + snap.largeBytes / megabytes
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
            + "%</td></tr>");
    response.println("<tr><th>Small-State Bonus</th><td>" + snap.bonusDescription + "</td></tr>");
    WindmillStateCache.appendSummaryFooterHtml(
        response, maxWeight, keyIndex.size(), maxCachedEntryBytes);
    response.println("</table><br>");
  }
}
