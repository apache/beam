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
package org.apache.beam.fn.harness;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.math.LongMath;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.beam.fn.harness.Cache.Shrinkable;
import org.apache.beam.fn.harness.Caches.BackingCache;
import org.apache.beam.fn.harness.Caches.CompositeKey;
import org.apache.beam.fn.harness.Caches.KeyTracker;
import org.apache.beam.runners.core.cache.ReadIndication;
import org.apache.beam.runners.core.cache.TieredCacheBonusTuner;
import org.apache.beam.runners.core.cache.TieredCachePolicy;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.util.WeightedValue;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Non-segmented, size-tiered global LRU backend for {@link Caches}, sharing {@link
 * TieredCachePolicy} and {@link TieredCacheBonusTuner} with the Dataflow Windmill state cache.
 *
 * <p>Key properties:
 *
 * <ul>
 *   <li>Single global byte budget (no Guava per-segment weight cap), removing the need for {@code
 *       concurrencyLevel(1)} serialization across concurrent bundles.
 *   <li>Lock-free reads via {@link ConcurrentHashMap} with non-blocking {@code
 *       evictionLock.tryLock()} recency updates so hot side inputs and state entries do not block
 *       concurrent bundle threads.
 *   <li>Lock-free {@link #computeIfAbsent} loading: user loading functions run outside all cache
 *       locks, safely supporting recursive {@code computeIfAbsent} calls without deadlock.
 *   <li>In-place {@link Shrinkable#shrink()} handling outside {@code evictionLock} with Dekker
 *       {@link KeyTracker} epoch checks so shrinking never deadlocks, re-enters eviction, clobbers
 *       concurrent puts, or resurrects entries cleared by {@link Caches.ClearableCache#clear()}.
 *   <li>Eviction uses {@link TieredCachePolicy} (plain global LRU core + small-state floor +
 *       re-referenced {@code SMALL_PROVEN} size classes) with optional online adaptation via {@link
 *       TieredCacheBonusTuner}.
 * </ul>
 */
@ThreadSafe
final class TieredHarnessCache implements BackingCache {

  static final long DEFAULT_LARGE_ENTRY_THRESHOLD_BYTES = 4096L;
  static final int DEFAULT_SMALL_PROTECT_PERCENT = 5;
  static final long ADAPTIVE_BONUS = -1L;

  private static final long MIN_LARGE_ENTRY_THRESHOLD_BYTES = 64L;
  private static final int MAX_SMALL_PROTECT_PERCENT = 50;

  // Per-entry internal overhead matching Guava's Weigher in Caches.forMaximumBytes (15 * 8 = 120
  // B).
  static final long ENTRY_OVERHEAD_BYTES = Caches.REFERENCE_SIZE * 15;

  // Budgets above this are never under pressure in practice (e.g. Caches.eternal()); the bonus
  // tuner is not created for them so its scaled sums cannot overflow.
  private static final long MAX_TUNED_WEIGHT_BYTES = 1L << 50;

  // Fixed tag hash used when reporting single-entry large nodes to TieredCacheBonusTuner so their
  // shadow-node hash is distinct from the small-group hash for the same CompositeKey.
  private static final int LARGE_TAG_HASH = 1;

  // Upper bound on Shrinkable.shrink() calls per eviction pass to guard against pathological
  // shrinkers.
  private static final int MAX_SHRINK_ATTEMPTS_PER_EVICT = 64;
  // Upper bound on shrinks when inserting a single entry that already exceeds maxWeightInBytes.
  private static final int MAX_OVERSIZED_SHRINK_ATTEMPTS = 16;

  // Fixed-size lock-free table (256 longs = 2 KB) recording recent peek() miss hashes so a
  // subsequent put() for the same key (the StateFetchingIterators / MultimapSideInput read-miss
  // pattern) is classified as READ_FETCHED without ThreadLocal overhead or ClassLoader retention.
  private static final int RECENT_MISS_SLOTS = 256;
  private static final int RECENT_MISS_MASK = RECENT_MISS_SLOTS - 1;

  private static final class Entry {
    final CompositeKey key;
    final @Nullable Object value;
    final long keyHash;
    // Eviction weight charged against maxWeightInBytes (key + value + ENTRY_OVERHEAD_BYTES).
    final long weight;
    // Exact byte delta tracked in weightInBytes (matches Caches.addWeightedValue).
    final long trackedBytes;
    final @Nullable KeyTracker tracker;
    final long trackerEpoch;
    final boolean large;

    // Guarded by evictionLock.
    int listIdx = -1;
    long lastTouch;
    long birthClock;
    boolean proven;
    boolean retired;
    @Nullable Entry prev;
    @Nullable Entry next;

    Entry(
        CompositeKey key,
        @Nullable Object value,
        long keyHash,
        long weight,
        long trackedBytes,
        @Nullable KeyTracker tracker,
        long trackerEpoch,
        boolean large) {
      this.key = key;
      this.value = value;
      this.keyHash = keyHash;
      this.weight = weight;
      this.trackedBytes = trackedBytes;
      this.tracker = tracker;
      this.trackerEpoch = trackerEpoch;
      this.large = large;
    }

    /** Sentinel constructor for LruList head/tail. */
    @SuppressWarnings("nullness")
    Entry() {
      this.key = null;
      this.value = null;
      this.keyHash = 0L;
      this.weight = 0L;
      this.trackedBytes = 0L;
      this.tracker = null;
      this.trackerEpoch = 0L;
      this.large = false;
    }
  }

  /** Intrusive doubly-linked LRU list with unsigned 128-bit weight sum to prevent overflow. */
  private static final class LruList {
    final int listIdx;
    final Entry head = new Entry();
    final Entry tail = new Entry();
    long weightHi;
    long weightLo;
    int count;

    LruList(int listIdx) {
      this.listIdx = listIdx;
      head.next = tail;
      tail.prev = head;
    }

    void addFirst(Entry e) {
      Entry first = head.next;
      e.prev = head;
      e.next = first;
      if (first != null) {
        first.prev = e;
      }
      head.next = e;
      e.listIdx = listIdx;
      addWeight(e.weight);
      count++;
    }

    void remove(Entry e) {
      Entry p = e.prev;
      Entry n = e.next;
      if (p != null) {
        p.next = n;
      }
      if (n != null) {
        n.prev = p;
      }
      e.prev = null;
      e.next = null;
      e.listIdx = -1;
      subWeight(e.weight);
      count--;
    }

    void moveToFirst(Entry e) {
      if (head.next == e) {
        return;
      }
      Entry p = e.prev;
      Entry n = e.next;
      if (p != null) {
        p.next = n;
      }
      if (n != null) {
        n.prev = p;
      }
      Entry first = head.next;
      e.prev = head;
      e.next = first;
      if (first != null) {
        first.prev = e;
      }
      head.next = e;
    }

    @Nullable Entry last() {
      Entry l = tail.prev;
      return l == head ? null : l;
    }

    long saturatedWeight() {
      return (weightHi != 0L || weightLo < 0L) ? Long.MAX_VALUE : weightLo;
    }

    private void addWeight(long delta) {
      long prevLo = weightLo;
      long nextLo = prevLo + delta;
      weightLo = nextLo;
      if (Long.compareUnsigned(nextLo, prevLo) < 0) {
        weightHi++;
      }
    }

    private void subWeight(long delta) {
      long prevLo = weightLo;
      long nextLo = prevLo - delta;
      weightLo = nextLo;
      if (Long.compareUnsigned(prevLo, delta) < 0) {
        weightHi--;
      }
    }
  }

  private final long maxWeightInBytes;
  private final long largeEntryThresholdBytes;
  private final int smallProtectPercent;
  private final long smallProtectBytes;
  private final long fixedBonusBytes;
  private final LongSupplier nanoClock;
  private final @Nullable AtomicLongArray recentMissHashes;
  private final @Nullable TieredCacheBonusTuner tuner;
  private final ConcurrentHashMap<CompositeKey, Entry> map = new ConcurrentHashMap<>();
  private final ReentrantLock evictionLock = new ReentrantLock();

  // Guarded by evictionLock.
  private final LruList[] lruLists = new LruList[TieredCachePolicy.LIST_COUNT];
  private final long[] victimAges = new long[TieredCachePolicy.LIST_COUNT];
  private final double[] victimMultipliers = new double[TieredCachePolicy.LIST_COUNT];
  private long totalWeightHi;
  private long totalWeightLo;
  private long clock;

  // Lock-free statistics.
  private final LongAdder weightInBytes = new LongAdder();
  private final LongAdder hits = new LongAdder();
  private final LongAdder misses = new LongAdder();
  private final LongAdder loads = new LongAdder();
  private final LongAdder totalLoadNanos = new LongAdder();
  private final LongAdder evictions = new LongAdder();
  private final LongAdder shrinks = new LongAdder();
  private final LongAdder tryLockSkips = new LongAdder();

  TieredHarnessCache(
      long maxWeightInBytes,
      long largeEntryThresholdBytes,
      int smallProtectPercent,
      long fixedBonusBytes) {
    this(
        maxWeightInBytes,
        largeEntryThresholdBytes,
        smallProtectPercent,
        fixedBonusBytes,
        System::nanoTime);
  }

  TieredHarnessCache(
      long maxWeightInBytes,
      long largeEntryThresholdBytes,
      int smallProtectPercent,
      long fixedBonusBytes,
      LongSupplier nanoClock) {
    checkArgument(
        maxWeightInBytes >= 0, "maxWeightInBytes must be non-negative, got %s", maxWeightInBytes);
    this.maxWeightInBytes = maxWeightInBytes;
    this.largeEntryThresholdBytes =
        Math.max(MIN_LARGE_ENTRY_THRESHOLD_BYTES, largeEntryThresholdBytes);
    this.smallProtectPercent =
        Math.max(0, Math.min(MAX_SMALL_PROTECT_PERCENT, smallProtectPercent));
    this.smallProtectBytes = (maxWeightInBytes / 100L) * this.smallProtectPercent;
    this.fixedBonusBytes = fixedBonusBytes < 0L ? ADAPTIVE_BONUS : fixedBonusBytes;
    this.nanoClock = checkNotNull(nanoClock);
    this.recentMissHashes =
        maxWeightInBytes >= ENTRY_OVERHEAD_BYTES ? new AtomicLongArray(RECENT_MISS_SLOTS) : null;
    this.tuner =
        (this.fixedBonusBytes < 0L
                && maxWeightInBytes >= ENTRY_OVERHEAD_BYTES
                && maxWeightInBytes <= MAX_TUNED_WEIGHT_BYTES)
            ? new TieredCacheBonusTuner(maxWeightInBytes, this.smallProtectBytes)
            : null;
    for (int i = 0; i < lruLists.length; i++) {
      lruLists[i] = new LruList(i);
    }
  }

  @Override
  public boolean canStoreEntries() {
    return maxWeightInBytes >= ENTRY_OVERHEAD_BYTES;
  }

  @Override
  public long maxWeightInBytes() {
    return maxWeightInBytes;
  }

  @Override
  public long estimatedWeightInBytes() {
    return Math.max(0L, weightInBytes.sum());
  }

  @Override
  public @Nullable Object peek(CompositeKey key) {
    Entry entry = map.get(key);
    if (entry == null) {
      misses.increment();
      recordRecentMiss(key.sixtyFourBitHash());
      return null;
    }
    hits.increment();
    clearRecentMiss(entry.keyHash);
    touchReadHit(entry);
    return entry.value;
  }

  @Override
  public @Nullable Object computeIfAbsent(
      CompositeKey key, Supplier<Object> loader, @Nullable KeyTracker tracker) {
    Entry existing = map.get(key);
    if (existing != null) {
      hits.increment();
      clearRecentMiss(existing.keyHash);
      touchReadHit(existing);
      return existing.value;
    }
    misses.increment();
    long keyHash = key.sixtyFourBitHash();
    clearRecentMiss(keyHash);
    long startNanos = System.nanoTime();
    Object loaded = checkNotNull(loader.get());
    long loadNanos = Math.max(0L, System.nanoTime() - startNanos);
    loads.increment();
    totalLoadNanos.add(loadNanos);

    long epoch = tracker == null ? 0L : tracker.currentEpoch();
    Entry candidate = createEntry(key, keyHash, loaded, tracker, epoch);
    if (!canStoreEntries() || candidate.weight > maxWeightInBytes) {
      // Do not cache entries that cannot fit in the cache budget.
      if (canStoreEntries() && candidate.weight > maxWeightInBytes) {
        evictions.increment();
      }
      return candidate.value;
    }

    Entry winner = publishIfAbsentAndGetWinner(candidate);
    if (winner != null) {
      touchReadHit(winner);
      return winner.value;
    }
    linkAndEvict(candidate, null, ReadIndication.READ_FETCHED, false);
    return candidate.value;
  }

  @Override
  public void put(CompositeKey key, Object value, @Nullable KeyTracker tracker) {
    Object nonNullValue = checkNotNull(value);
    if (!canStoreEntries()) {
      return;
    }
    long keyHash = key.sixtyFourBitHash();
    ReadIndication read = consumeRecentMiss(keyHash);
    long epoch = tracker == null ? 0L : tracker.currentEpoch();
    Entry entry = createEntry(key, keyHash, nonNullValue, tracker, epoch);
    if (entry.weight > maxWeightInBytes) {
      // Replace any previous mapping so callers never observe a stale value after an oversized put.
      remove(key);
      evictions.increment();
      Entry shrunk = shrinkOversizedEntry(entry);
      if (shrunk == null) {
        return;
      }
      Entry winner = publishIfAbsentAndGetWinner(shrunk);
      if (winner != null) {
        return;
      }
      if (shrunk.tracker != null && shrunk.tracker.currentEpoch() != shrunk.trackerEpoch) {
        if (map.remove(shrunk.key, shrunk)) {
          releaseOwnedAccounting(shrunk);
          evictionLock.lock();
          try {
            retireLocked(shrunk, false);
          } finally {
            evictionLock.unlock();
          }
        }
        return;
      }
      linkAndEvict(shrunk, null, read, false);
      return;
    }

    Entry replaced = publishPut(entry);
    if (replaced != null) {
      releaseOwnedAccounting(replaced);
    }
    linkAndEvict(entry, replaced, read, true);
  }

  @Override
  public void remove(CompositeKey key) {
    clearRecentMiss(key.sixtyFourBitHash());
    Entry removed = map.remove(key);
    if (removed == null) {
      return;
    }
    releaseOwnedAccounting(removed);
    evictionLock.lock();
    try {
      retireLocked(removed, false);
    } finally {
      evictionLock.unlock();
    }
  }

  @Override
  public void invalidateAll(Iterable<CompositeKey> keys) {
    ArrayList<Entry> batch = null;
    for (CompositeKey key : keys) {
      clearRecentMiss(key.sixtyFourBitHash());
      Entry removed = map.remove(key);
      if (removed != null) {
        releaseOwnedAccounting(removed);
        if (batch == null) {
          batch = new ArrayList<>(16);
        }
        batch.add(removed);
        if (batch.size() >= 64) {
          retireBatch(batch);
          batch.clear();
        }
      }
    }
    if (batch != null && !batch.isEmpty()) {
      retireBatch(batch);
    }
  }

  private void retireBatch(ArrayList<Entry> batch) {
    evictionLock.lock();
    try {
      for (int i = 0; i < batch.size(); i++) {
        retireLocked(batch.get(i), false);
      }
    } finally {
      evictionLock.unlock();
    }
  }

  private void recordRecentMiss(long keyHash) {
    @Nullable AtomicLongArray table = recentMissHashes;
    if (table != null) {
      table.set((int) keyHash & RECENT_MISS_MASK, keyHash);
    }
  }

  private void clearRecentMiss(long keyHash) {
    @Nullable AtomicLongArray table = recentMissHashes;
    if (table != null) {
      int slot = (int) keyHash & RECENT_MISS_MASK;
      // Read before CAS so shared hot read hits never dirty the cache line.
      if (table.get(slot) == keyHash) {
        table.compareAndSet(slot, keyHash, 0L);
      }
    }
  }

  private ReadIndication consumeRecentMiss(long keyHash) {
    @Nullable AtomicLongArray table = recentMissHashes;
    if (table != null) {
      int slot = (int) keyHash & RECENT_MISS_MASK;
      if (table.get(slot) == keyHash && table.compareAndSet(slot, keyHash, 0L)) {
        return ReadIndication.READ_FETCHED;
      }
    }
    return ReadIndication.NOT_READ;
  }

  private Entry createEntry(
      CompositeKey key,
      long keyHash,
      Object rawValue,
      @Nullable KeyTracker tracker,
      long trackerEpoch) {
    @Nullable Object actualValue;
    long valueWeight;
    long additionalBytes;
    if (rawValue instanceof WeightedValue) {
      WeightedValue<?> wv = (WeightedValue<?>) rawValue;
      actualValue = wv.getValue();
      valueWeight = Math.max(0L, wv.getWeight());
      additionalBytes = 0L;
    } else if (rawValue instanceof Weighted) {
      actualValue = rawValue;
      valueWeight = Math.max(0L, ((Weighted) rawValue).getWeight());
      additionalBytes = Caches.REFERENCE_SIZE * 2;
    } else {
      actualValue = rawValue;
      valueWeight = Math.max(0L, Caches.weigh(rawValue));
      additionalBytes = Caches.REFERENCE_SIZE * 2;
    }
    long keyWeight = Math.max(0L, key.getWeight());
    long baseWeight = LongMath.saturatedAdd(keyWeight, valueWeight);
    long trackedBytes = LongMath.saturatedAdd(baseWeight, additionalBytes);
    long entryWeight = LongMath.saturatedAdd(baseWeight, ENTRY_OVERHEAD_BYTES);
    boolean large = entryWeight > largeEntryThresholdBytes;
    return new Entry(
        key, actualValue, keyHash, entryWeight, trackedBytes, tracker, trackerEpoch, large);
  }

  /**
   * Inserts {@code entry} into {@code map}, incrementing tracker and {@code weightInBytes} first so
   * concurrent {@link KeyTracker#clear} cannot miss a newly published entry. Rolls back both on any
   * exception from {@code map.put}.
   */
  private @Nullable Entry publishPut(Entry entry) {
    boolean tracked = false;
    KeyTracker tracker = entry.tracker;
    weightInBytes.add(entry.trackedBytes);
    try {
      if (tracker != null) {
        tracker.increment(entry.key);
        tracked = true;
      }
      return map.put(entry.key, entry);
    } catch (Throwable t) {
      weightInBytes.add(-entry.trackedBytes);
      if (tracked && tracker != null) {
        try {
          tracker.decrement(entry.key);
        } catch (Throwable suppressed) {
          t.addSuppressed(suppressed);
        }
      }
      throw t;
    }
  }

  /**
   * Publishes {@code entry} via {@code map.putIfAbsent}. Returns {@code null} if {@code entry} was
   * installed, or the existing winning {@link Entry} (rolling back {@code entry}'s accounting) if
   * another entry was already present.
   */
  private @Nullable Entry publishIfAbsentAndGetWinner(Entry entry) {
    boolean tracked = false;
    KeyTracker tracker = entry.tracker;
    weightInBytes.add(entry.trackedBytes);
    @Nullable Entry existing;
    try {
      if (tracker != null) {
        tracker.increment(entry.key);
        tracked = true;
      }
      existing = map.putIfAbsent(entry.key, entry);
    } catch (Throwable t) {
      weightInBytes.add(-entry.trackedBytes);
      if (tracked && tracker != null) {
        try {
          tracker.decrement(entry.key);
        } catch (Throwable suppressed) {
          t.addSuppressed(suppressed);
        }
      }
      throw t;
    }
    if (existing != null) {
      weightInBytes.add(-entry.trackedBytes);
      if (tracked && tracker != null) {
        tracker.decrement(entry.key);
      }
      return existing;
    }
    return null;
  }

  private void releaseOwnedAccounting(Entry entry) {
    weightInBytes.add(-entry.trackedBytes);
    if (entry.tracker != null) {
      entry.tracker.decrement(entry.key);
    }
  }

  private void touchReadHit(Entry entry) {
    if (!evictionLock.tryLock()) {
      tryLockSkips.increment();
      return;
    }
    try {
      if (entry.retired || entry.listIdx < 0) {
        return;
      }
      advanceClockLocked();
      if (!entry.large && entry.birthClock != clock) {
        entry.proven = true;
      }
      int desired = desiredListIdx(entry);
      entry.lastTouch = clock;
      if (desired != entry.listIdx) {
        lruLists[entry.listIdx].remove(entry);
        lruLists[desired].addFirst(entry);
      } else {
        lruLists[desired].moveToFirst(entry);
      }
      reportAccessLocked(entry, null, ReadIndication.READ);
      maybeStepTunerLocked();
    } finally {
      evictionLock.unlock();
    }
  }

  private void linkAndEvict(
      Entry entry, @Nullable Entry replaced, ReadIndication read, boolean carryProvenFromReplaced) {
    @Nullable Entry shrinkCandidate = null;
    int remainingShrinks = MAX_SHRINK_ATTEMPTS_PER_EVICT;
    evictionLock.lock();
    try {
      if (replaced != null) {
        retireLocked(replaced, true);
      }
      if (!entry.retired) {
        advanceClockLocked();
        entry.birthClock = clock;
        if (carryProvenFromReplaced && replaced != null && !entry.large && !replaced.large) {
          entry.proven = replaced.proven;
        }
        if (!entry.large && read == ReadIndication.READ_FETCHED) {
          entry.proven = true;
        }
        linkEntryLocked(entry);
        reportAccessLocked(entry, replaced, read);
        maybeStepTunerLocked();
      }
      shrinkCandidate = evictUntilBudgetOrShrinkLocked(remainingShrinks);
    } finally {
      evictionLock.unlock();
    }
    if (shrinkCandidate != null) {
      finishShrinkEvictionLoop(shrinkCandidate, remainingShrinks - 1);
    }
  }

  /**
   * Evicts non-{@link Shrinkable} victims while holding {@code evictionLock} until the cache is
   * within budget, returning a {@link Shrinkable} victim if one must be shrunk outside the lock.
   */
  private @Nullable Entry evictUntilBudgetOrShrinkLocked(int remainingShrinks) {
    if (!isOverBudgetLocked()) {
      return null;
    }
    TieredCachePolicy.fillMultipliers(currentBonusBytes(), victimMultipliers);
    while (isOverBudgetLocked()) {
      Entry victim = pickVictimLocked();
      if (victim == null) {
        return null;
      }
      unlinkEntryLocked(victim);
      victim.retired = true;
      boolean owned = map.remove(victim.key, victim);
      if (!owned) {
        // Replaced or explicitly removed concurrently; that caller owns weight/tracker cleanup.
        continue;
      }
      releaseOwnedAccounting(victim);
      evictions.increment();
      if (victim.value instanceof Shrinkable
          && remainingShrinks > 0
          && (victim.tracker == null || victim.tracker.currentEpoch() == victim.trackerEpoch)) {
        return victim;
      }
      reportEvictionLocked(victim);
    }
    return null;
  }

  private void finishShrinkEvictionLoop(Entry initialShrinkCandidate, int remainingShrinks) {
    @Nullable Entry shrinkCandidate = initialShrinkCandidate;
    while (shrinkCandidate != null) {
      @Nullable Entry shrunk = null;
      boolean completedNormally = false;
      try {
        shrunk = prepareAndPublishShrunk(shrinkCandidate);
        completedNormally = true;
      } finally {
        if (!completedNormally) {
          evictionLock.lock();
          try {
            reportEvictionLocked(shrinkCandidate);
          } finally {
            evictionLock.unlock();
          }
        }
      }

      @Nullable Entry nextShrink;
      evictionLock.lock();
      try {
        if (shrunk != null) {
          if (!shrunk.retired) {
            advanceClockLocked();
            shrunk.birthClock = shrinkCandidate.birthClock;
            shrunk.proven = !shrunk.large && shrinkCandidate.proven;
            linkEntryLocked(shrunk);
            reportAccessLocked(shrunk, shrinkCandidate, ReadIndication.NOT_READ);
          }
        } else {
          reportEvictionLocked(shrinkCandidate);
        }
        nextShrink = evictUntilBudgetOrShrinkLocked(remainingShrinks);
      } finally {
        evictionLock.unlock();
      }
      shrinkCandidate = nextShrink;
      if (shrinkCandidate != null) {
        remainingShrinks--;
      }
    }
  }

  private @Nullable Entry prepareAndPublishShrunk(Entry victim) {
    if (victim.tracker != null && victim.tracker.currentEpoch() != victim.trackerEpoch) {
      return null;
    }
    @Nullable Object updated = ((Shrinkable<?>) checkNotNull(victim.value)).shrink();
    if (updated == null) {
      return null;
    }
    if (victim.tracker != null && victim.tracker.currentEpoch() != victim.trackerEpoch) {
      return null;
    }
    Entry shrunk =
        createEntry(victim.key, victim.keyHash, updated, victim.tracker, victim.trackerEpoch);
    if (shrunk.weight >= victim.weight || shrunk.weight > maxWeightInBytes) {
      return null;
    }
    if (victim.tracker != null && victim.tracker.currentEpoch() != victim.trackerEpoch) {
      return null;
    }
    Entry winner = publishIfAbsentAndGetWinner(shrunk);
    if (winner != null) {
      // A fresh entry was concurrently inserted for this key; do not clobber it.
      return null;
    }
    // Dekker post-check with KeyTracker.clear(): clear() increments clearEpoch before reading
    // counts.keySet(); publishIfAbsentAndGetWinner() incremented counts before map.putIfAbsent().
    if (shrunk.tracker != null && shrunk.tracker.currentEpoch() != shrunk.trackerEpoch) {
      if (map.remove(shrunk.key, shrunk)) {
        releaseOwnedAccounting(shrunk);
      }
      return null;
    }
    shrinks.increment();
    return shrunk;
  }

  private @Nullable Entry shrinkOversizedEntry(Entry entry) {
    Entry cur = entry;
    for (int i = 0; i < MAX_OVERSIZED_SHRINK_ATTEMPTS; i++) {
      if (!(cur.value instanceof Shrinkable)) {
        return null;
      }
      if (cur.tracker != null && cur.tracker.currentEpoch() != cur.trackerEpoch) {
        return null;
      }
      @Nullable Object updated = ((Shrinkable<?>) cur.value).shrink();
      if (updated == null) {
        return null;
      }
      if (cur.tracker != null && cur.tracker.currentEpoch() != cur.trackerEpoch) {
        return null;
      }
      Entry next = createEntry(cur.key, cur.keyHash, updated, cur.tracker, cur.trackerEpoch);
      if (next.weight >= cur.weight) {
        return null;
      }
      shrinks.increment();
      if (next.weight <= maxWeightInBytes) {
        return next;
      }
      cur = next;
    }
    return null;
  }

  private int desiredListIdx(Entry entry) {
    return entry.large
        ? TieredCachePolicy.LARGE
        : TieredCachePolicy.smallList(entry.weight, entry.proven, false);
  }

  private void linkEntryLocked(Entry entry) {
    int listIdx = desiredListIdx(entry);
    entry.lastTouch = clock;
    lruLists[listIdx].addFirst(entry);
    addTotalWeightLocked(entry.weight);
  }

  private void unlinkEntryLocked(Entry entry) {
    int idx = entry.listIdx;
    if (idx >= 0) {
      lruLists[idx].remove(entry);
      subTotalWeightLocked(entry.weight);
    }
  }

  private void retireLocked(Entry entry, boolean replacedBySameKey) {
    entry.retired = true;
    unlinkEntryLocked(entry);
    if (!replacedBySameKey && tuner != null) {
      if (entry.large) {
        tuner.removeLarge(entry.keyHash, LARGE_TAG_HASH, ReadIndication.NOT_READ);
      } else {
        tuner.removeGroup(entry.keyHash);
      }
    }
  }

  private @Nullable Entry pickVictimLocked() {
    long smallWeight = 0L;
    for (int i = 0; i < lruLists.length; i++) {
      Entry tail = lruLists[i].last();
      victimAges[i] = tail == null ? -1L : Math.max(0L, clock - tail.lastTouch);
      if (i >= TieredCachePolicy.SMALL_NEW) {
        smallWeight = LongMath.saturatedAdd(smallWeight, lruLists[i].saturatedWeight());
      }
    }
    int victimIdx =
        TieredCachePolicy.pickVictim(
            victimAges, victimMultipliers, smallWeight <= smallProtectBytes);
    return victimIdx < 0 ? null : lruLists[victimIdx].last();
  }

  private void advanceClockLocked() {
    clock++;
    if (tuner != null) {
      tuner.beginWorkItem();
    }
  }

  private void reportAccessLocked(Entry entry, @Nullable Entry replaced, ReadIndication read) {
    if (tuner == null) {
      return;
    }
    if (replaced != null && replaced.large != entry.large) {
      if (replaced.large) {
        tuner.removeLarge(replaced.keyHash, LARGE_TAG_HASH, ReadIndication.NOT_READ);
      } else {
        tuner.removeGroup(replaced.keyHash);
      }
    }
    if (entry.large) {
      tuner.accessLarge(entry.keyHash, LARGE_TAG_HASH, entry.weight, read, false);
    } else {
      tuner.accessGroup(entry.keyHash, entry.weight, entry.weight, read, false);
    }
  }

  private void reportEvictionLocked(Entry victim) {
    if (tuner == null) {
      return;
    }
    if (victim.large) {
      tuner.evictedLarge(victim.keyHash, LARGE_TAG_HASH);
    } else {
      tuner.evictedGroup(victim.keyHash);
    }
  }

  private void maybeStepTunerLocked() {
    if (tuner != null && tuner.dueForClockCheck()) {
      tuner.maybeStep(nanoClock.getAsLong());
    }
  }

  private boolean isOverBudgetLocked() {
    return totalWeightHi != 0L || Long.compareUnsigned(totalWeightLo, maxWeightInBytes) > 0;
  }

  private void addTotalWeightLocked(long delta) {
    long prevLo = totalWeightLo;
    long nextLo = prevLo + delta;
    totalWeightLo = nextLo;
    if (Long.compareUnsigned(nextLo, prevLo) < 0) {
      totalWeightHi++;
    }
  }

  private void subTotalWeightLocked(long delta) {
    long prevLo = totalWeightLo;
    long nextLo = prevLo - delta;
    totalWeightLo = nextLo;
    if (Long.compareUnsigned(prevLo, delta) < 0) {
      totalWeightHi--;
    }
  }

  @VisibleForTesting
  long currentBonusBytes() {
    return tuner != null ? tuner.bonusBytes() : Math.max(0L, fixedBonusBytes);
  }

  @VisibleForTesting
  long largeEntryThresholdBytes() {
    return largeEntryThresholdBytes;
  }

  @VisibleForTesting
  int smallProtectPercent() {
    return smallProtectPercent;
  }

  @VisibleForTesting
  long fixedBonusBytes() {
    return fixedBonusBytes;
  }

  @VisibleForTesting
  int entryListIndexForTesting(CompositeKey key) {
    evictionLock.lock();
    try {
      Entry e = map.get(key);
      return e == null ? -1 : e.listIdx;
    } finally {
      evictionLock.unlock();
    }
  }

  @VisibleForTesting
  void stepTunerForTesting(long nowNanos) {
    if (tuner == null) {
      return;
    }
    evictionLock.lock();
    try {
      tuner.maybeStep(nowNanos);
    } finally {
      evictionLock.unlock();
    }
  }

  @Override
  public String describeStats() {
    long hitCount = hits.sum();
    long missCount = misses.sum();
    long lookupCount = hitCount + missCount;
    double hitRatePct = lookupCount == 0L ? 100.0 : (hitCount * 100.0) / lookupCount;
    long loadCount = loads.sum();
    double avgLoadNanos = loadCount == 0L ? 0.0 : (double) totalLoadNanos.sum() / loadCount;
    long evictionCount = evictions.sum();
    long shrinkCount = shrinks.sum();
    long skipCount = tryLockSkips.sum();

    long smallCount = 0L;
    long provenCount = 0L;
    long largeCount;
    String bonusDesc;
    evictionLock.lock();
    try {
      largeCount = lruLists[TieredCachePolicy.LARGE].count;
      for (int i = TieredCachePolicy.SMALL_NEW; i < lruLists.length; i++) {
        smallCount += lruLists[i].count;
        if (i >= TieredCachePolicy.SMALL_PROVEN_BASE) {
          provenCount += lruLists[i].count;
        }
      }
      bonusDesc =
          tuner == null
              ? "fixed bonusBytes=" + currentBonusBytes()
              : "adaptive " + tuner.describe();
    } finally {
      evictionLock.unlock();
    }

    return String.format(
        "used/max %d/%d MB, hit %.2f%%, lookups %d, avg load time %.0f ns, loads %d, evictions %d,"
            + " tiered(small=%d [proven=%d], large=%d, shrinks=%d, tryLockSkips=%d, %s)",
        estimatedWeightInBytes() >> 20,
        maxWeightInBytes >> 20,
        hitRatePct,
        lookupCount,
        avgLoadNanos,
        loadCount,
        evictionCount,
        smallCount,
        provenCount,
        largeCount,
        shrinkCount,
        skipCount,
        bonusDesc);
  }
}
