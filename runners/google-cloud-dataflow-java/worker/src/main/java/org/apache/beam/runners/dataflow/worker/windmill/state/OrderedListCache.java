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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.beam.runners.dataflow.worker.WindmillTimeUtils;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.values.TimestampedValue;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * Bounded Interval-Coverage cache for persisted {@link WindmillOrderedList} entries.
 *
 * <p>Tracks a coalesced {@link RangeSet} of half-open Windmill microsecond intervals {@code [start,
 * limit)} for which {@link #cachedEntries} holds the exact, complete persisted contents (providing
 * unified positive and negative caching). Enforces bounded memory and interval count via
 * direction-aware edge trimming that always evicts whole timestamp buckets to preserve duplicate
 * timestamp completeness.
 */
@NotThreadSafe
final class OrderedListCache<T> {
  static final Range<Long> FULL_RANGE =
      Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS);

  static final long DEFAULT_MAX_CACHED_BYTES = 4L << 20; // 4 MB
  static final int DEFAULT_MAX_DISJOINT_INTERVALS = 8;
  static final int MAX_MULTI_RANGE_GAPS = 4;
  static final long DEFAULT_MIN_CACHED_MIDDLE_BYTES_FOR_MULTI_RANGE = 64L << 10; // 64 KB

  // Per-object overhead estimates for cache weight accounting.
  static final long BUCKET_OVERHEAD_BYTES = 64;
  static final long ELEMENT_OVERHEAD_BYTES = 16;
  static final long INTERVAL_OVERHEAD_BYTES = 64;

  private static final int INITIAL_FRONTIER_PROBE_BACKOFF = 8;
  private static final int MAX_FRONTIER_PROBE_BACKOFF = 1024;

  /**
   * Append-only per-timestamp bucket. Buckets are never mutated by in-place removals (deletes and
   * trims remove the entire bucket from {@link #cachedEntries}), so capturing {@code (timestamp,
   * values, values.size())} yields a cheap, mutation-safe snapshot.
   */
  static final class TimestampBucket<T> {
    final Instant timestamp;
    final ArrayList<T> values;
    long encodedBytes;

    TimestampBucket(Instant timestamp) {
      this.timestamp = timestamp;
      this.values = new ArrayList<>(1);
      this.encodedBytes = 0;
    }

    void add(T value, long elementWeight) {
      values.add(value);
      encodedBytes += elementWeight;
    }
  }

  /** Immutable point-in-time snapshot of a single {@link TimestampBucket}. */
  static final class BucketSnapshot<T> {
    final Instant timestamp;
    final List<T> values;
    final int size;

    BucketSnapshot(Instant timestamp, List<T> values, int size) {
      this.timestamp = timestamp;
      this.values = values;
      this.size = size;
    }
  }

  /** Planned backend fetch ranges for a single {@code readRange} / {@code readRangeLater} call. */
  static final class FetchPlan {
    static final FetchPlan EMPTY = new FetchPlan(ImmutableList.of(), false);

    final ImmutableList<Range<Long>> fetchRanges;
    final boolean frontierExtended;

    FetchPlan(ImmutableList<Range<Long>> fetchRanges, boolean frontierExtended) {
      this.fetchRanges = fetchRanges;
      this.frontierExtended = frontierExtended;
    }

    boolean isEmpty() {
      return fetchRanges.isEmpty();
    }
  }

  private final RangeSet<Long> cachedRanges = TreeRangeSet.create();
  private final NavigableMap<Long, TimestampBucket<T>> cachedEntries = new TreeMap<>();
  private final Map<Range<Long>, Long> intervalLastAccess = new HashMap<>();

  private final long maxCachedBytes;
  private final int maxDisjointIntervals;
  private final long minCachedMiddleBytesForMultiRange;

  private long accessSeq = 0;
  private long totalEncodedBytes = 0;
  private int totalElementCount = 0;
  private long lastAccessAnchorTs = WindmillOrderedList.MAX_TS_MICROS;

  private boolean sawUncachedAddSinceLastRead = false;
  private int frontierProbeBackoff = 0;
  private int frontierProbeSkipCount = 0;

  OrderedListCache(boolean isNewKey) {
    this(
        isNewKey,
        DEFAULT_MAX_CACHED_BYTES,
        DEFAULT_MAX_DISJOINT_INTERVALS,
        DEFAULT_MIN_CACHED_MIDDLE_BYTES_FOR_MULTI_RANGE);
  }

  @VisibleForTesting
  OrderedListCache(
      boolean isNewKey,
      long maxCachedBytes,
      int maxDisjointIntervals,
      long minCachedMiddleBytesForMultiRange) {
    this.maxCachedBytes = maxCachedBytes;
    this.maxDisjointIntervals = Math.max(1, maxDisjointIntervals);
    this.minCachedMiddleBytesForMultiRange = minCachedMiddleBytesForMultiRange;
    if (isNewKey) {
      addCachedRange(FULL_RANGE);
    }
  }

  long getMaxCachedBytes() {
    return maxCachedBytes;
  }

  long getWeight() {
    return totalEncodedBytes
        + (long) cachedEntries.size() * BUCKET_OVERHEAD_BYTES
        + (long) totalElementCount * ELEMENT_OVERHEAD_BYTES
        + (long) cachedRanges.asRanges().size() * INTERVAL_OVERHEAD_BYTES;
  }

  boolean hasCachedState() {
    return !cachedRanges.isEmpty() || sawUncachedAddSinceLastRead;
  }

  @VisibleForTesting
  RangeSet<Long> getCachedRangesView() {
    return cachedRanges;
  }

  @VisibleForTesting
  int getCachedElementCount() {
    return totalElementCount;
  }

  @VisibleForTesting
  boolean isSawUncachedAddSinceLastRead() {
    return sawUncachedAddSinceLastRead;
  }

  /**
   * Attempts to answer {@code isEmpty()} without a backend read, assuming {@code pendingAdds} is
   * already known to be empty. Returns {@code null} if emptiness cannot be determined from cache.
   */
  @Nullable Boolean checkIsEmpty(boolean cleared, RangeSet<Long> pendingDeletes) {
    if (cleared) {
      return Boolean.TRUE;
    }
    if (!cachedEntries.isEmpty()) {
      if (pendingDeletes.isEmpty()) {
        return Boolean.FALSE;
      }
      for (Long tsMicros : cachedEntries.keySet()) {
        if (!pendingDeletes.contains(tsMicros)) {
          return Boolean.FALSE;
        }
      }
    }
    if (cachedRanges.encloses(FULL_RANGE)) {
      return Boolean.TRUE;
    }
    if (!pendingDeletes.isEmpty()) {
      RangeSet<Long> uncovered = TreeRangeSet.create();
      uncovered.add(FULL_RANGE);
      uncovered.removeAll(cachedRanges);
      uncovered.removeAll(pendingDeletes);
      if (uncovered.isEmpty()) {
        return Boolean.TRUE;
      }
    }
    return null;
  }

  /**
   * Computes which backend range(s) must be fetched for {@code [startMicros, limitMicros)}.
   *
   * <p>Deterministic with respect to {@code (cachedRanges, pendingDeletes, cleared,
   * frontierProbeState)} so calling {@code readRangeLater(a, b)} followed by {@code readRange(a,
   * b)} produces the exact same fetch plan and piggy-backs on the prefetched future.
   */
  FetchPlan planFetch(
      long startMicros, long limitMicros, boolean cleared, RangeSet<Long> pendingDeletes) {
    if (cleared || startMicros >= limitMicros) {
      return FetchPlan.EMPTY;
    }
    Range<Long> requested = Range.closedOpen(startMicros, limitMicros);
    RangeSet<Long> missing = TreeRangeSet.create();
    missing.add(requested);
    if (!cachedRanges.isEmpty()) {
      missing.removeAll(cachedRanges.subRangeSet(requested));
    }
    if (!pendingDeletes.isEmpty()) {
      missing.removeAll(pendingDeletes.subRangeSet(requested));
    }

    if (missing.isEmpty()) {
      return FetchPlan.EMPTY;
    }

    List<Range<Long>> gaps = new ArrayList<>(missing.asRanges());
    if (gaps.size() >= 2) {
      long hullStart = gaps.get(0).lowerEndpoint();
      long hullLimit = gaps.get(gaps.size() - 1).upperEndpoint();
      boolean useMultiRange =
          gaps.size() <= MAX_MULTI_RANGE_GAPS
              && cachedBytesInSpan(hullStart, hullLimit) >= minCachedMiddleBytesForMultiRange;
      if (!useMultiRange) {
        gaps = new ArrayList<>(1);
        gaps.add(Range.closedOpen(hullStart, hullLimit));
      }
    }

    boolean frontierExtended = false;
    Range<Long> lastGap = gaps.get(gaps.size() - 1);
    if (sawUncachedAddSinceLastRead
        && frontierProbeSkipCount == 0
        && lastGap.upperEndpoint() < WindmillOrderedList.MAX_TS_MICROS
        && !hasCachedRangeAtOrAfter(lastGap.upperEndpoint())) {
      gaps.set(
          gaps.size() - 1,
          Range.closedOpen(lastGap.lowerEndpoint(), WindmillOrderedList.MAX_TS_MICROS));
      frontierExtended = true;
    }

    return new FetchPlan(ImmutableList.copyOf(gaps), frontierExtended);
  }

  void recordReadAccess(long startMicros, long limitMicros) {
    if (startMicros < limitMicros) {
      lastAccessAnchorTs = midpoint(startMicros, limitMicros);
      Range<Long> requested = Range.closedOpen(startMicros, limitMicros);
      long seq = ++accessSeq;
      for (Range<Long> overlapping : cachedRanges.subRangeSet(requested).asRanges()) {
        Range<Long> enclosing = cachedRanges.rangeContaining(overlapping.lowerEndpoint());
        if (enclosing != null) {
          intervalLastAccess.put(enclosing, seq);
        }
      }
    }
  }

  void recordFrontierProbeResult(boolean succeededAndRetained) {
    if (succeededAndRetained) {
      sawUncachedAddSinceLastRead = false;
      frontierProbeBackoff = 0;
      frontierProbeSkipCount = 0;
    } else {
      frontierProbeBackoff =
          frontierProbeBackoff == 0
              ? INITIAL_FRONTIER_PROBE_BACKOFF
              : Math.min(frontierProbeBackoff * 2, MAX_FRONTIER_PROBE_BACKOFF);
      frontierProbeSkipCount = frontierProbeBackoff;
    }
  }

  void recordNormalMiss() {
    if (frontierProbeSkipCount > 0) {
      frontierProbeSkipCount--;
    }
  }

  /**
   * Inserts a complete single-page {@link Weighted} backend response covering {@code fetchedRanges}
   * into the cache, replacing any overlapping previously-cached entries to prevent duplicates, then
   * trims to {@code effectiveMaxBytes}.
   *
   * @return {@code true} if all fetched ranges were retained without trimming.
   */
  boolean putCompleteRanges(
      List<Range<Long>> fetchedRanges,
      Iterable<TimestampedValue<T>> weightedData,
      long effectiveMaxBytes) {
    if (effectiveMaxBytes <= 0 || fetchedRanges.isEmpty()) {
      return false;
    }

    // Remove any previously cached entries overlapping fetchedRanges so coalesced fetches never
    // duplicate already-cached elements.
    for (Range<Long> range : fetchedRanges) {
      removeEntriesInRange(range.lowerEndpoint(), range.upperEndpoint());
    }

    if (weightedData instanceof WeightedList
        && ((WeightedList<?>) weightedData).hasElementWeights()) {
      WeightedList<TimestampedValue<T>> wl = (WeightedList<TimestampedValue<T>>) weightedData;
      int size = wl.size();
      for (int i = 0; i < size; i++) {
        TimestampedValue<T> tv = wl.get(i);
        long tsMicros = WindmillTimeUtils.harnessToWindmillTimestamp(tv.getTimestamp());
        if (containedInSortedRanges(fetchedRanges, tsMicros)) {
          insertCachedEntry(tsMicros, tv.getTimestamp(), tv.getValue(), wl.getElementWeight(i));
        }
      }
    } else {
      List<TimestampedValue<T>> materialized;
      if (weightedData instanceof List) {
        materialized = (List<TimestampedValue<T>>) weightedData;
      } else {
        materialized = new ArrayList<>();
        for (TimestampedValue<T> tv : weightedData) {
          materialized.add(tv);
        }
      }
      int count = materialized.size();
      if (count > 0) {
        long totalWeight = Math.max(0L, ((Weighted) weightedData).getWeight());
        long baseWeight = totalWeight / count;
        long remainder = totalWeight % count;
        for (int i = 0; i < count; i++) {
          TimestampedValue<T> tv = materialized.get(i);
          long tsMicros = WindmillTimeUtils.harnessToWindmillTimestamp(tv.getTimestamp());
          if (containedInSortedRanges(fetchedRanges, tsMicros)) {
            long elemWeight = baseWeight + (i < remainder ? 1 : 0);
            insertCachedEntry(tsMicros, tv.getTimestamp(), tv.getValue(), elemWeight);
          }
        }
      }
    }

    for (Range<Long> range : fetchedRanges) {
      addCachedRange(range);
    }

    boolean trimmed = trimToBudget(effectiveMaxBytes);
    return !trimmed;
  }

  void applyClear() {
    cachedEntries.clear();
    totalEncodedBytes = 0;
    totalElementCount = 0;
    cachedRanges.clear();
    intervalLastAccess.clear();
    addCachedRange(FULL_RANGE);
    sawUncachedAddSinceLastRead = false;
    frontierProbeBackoff = 0;
    frontierProbeSkipCount = 0;
  }

  void applyClearRange(long startMicros, long limitMicros) {
    if (startMicros >= limitMicros) {
      return;
    }
    removeEntriesInRange(startMicros, limitMicros);
    addCachedRange(Range.closedOpen(startMicros, limitMicros));
    if (cachedRanges.encloses(FULL_RANGE)) {
      sawUncachedAddSinceLastRead = false;
    }
  }

  /**
   * Records a persisted addition. Writes through to cache if {@code tsMicros} lies inside a cached
   * range; otherwise marks that an uncached write occurred so frontier read-ahead can recover.
   */
  boolean applyPersistedAdd(long tsMicros, TimestampedValue<T> tv, long elemWeight) {
    if (cachedRanges.contains(tsMicros)) {
      insertCachedEntry(tsMicros, tv.getTimestamp(), tv.getValue(), elemWeight);
      return true;
    }
    sawUncachedAddSinceLastRead = true;
    return false;
  }

  /**
   * Enforces {@link #maxDisjointIntervals} and {@code effectiveMaxBytes} using LRU whole-interval
   * eviction followed by direction-aware edge trimming of whole timestamp buckets.
   *
   * @return {@code true} if any interval or bucket was evicted.
   */
  boolean trimToBudget(long effectiveMaxBytes) {
    boolean trimmed = false;
    if (effectiveMaxBytes <= 0) {
      if (!cachedRanges.isEmpty() || !cachedEntries.isEmpty()) {
        cachedEntries.clear();
        totalEncodedBytes = 0;
        totalElementCount = 0;
        cachedRanges.clear();
        intervalLastAccess.clear();
        return true;
      }
      return false;
    }

    while (cachedRanges.asRanges().size() > maxDisjointIntervals) {
      Range<Long> victim = selectVictimInterval();
      if (victim == null) {
        break;
      }
      evictInterval(victim);
      trimmed = true;
    }

    if (getWeight() <= effectiveMaxBytes) {
      return trimmed;
    }

    long targetBytes = (effectiveMaxBytes * 3L) / 4L;
    while (getWeight() > targetBytes && !cachedRanges.isEmpty()) {
      if (cachedRanges.asRanges().size() > 1) {
        Range<Long> victim = selectVictimInterval();
        if (victim == null) {
          break;
        }
        evictInterval(victim);
        trimmed = true;
      } else {
        Range<Long> onlyRange = cachedRanges.asRanges().iterator().next();
        if (cachedEntries.isEmpty()) {
          if (getWeight() > effectiveMaxBytes) {
            evictInterval(onlyRange);
            trimmed = true;
          }
          break;
        }

        long firstTs = cachedEntries.firstKey();
        long lastTs = cachedEntries.lastKey();
        long mid = midpoint(firstTs, lastTs);
        // Evict the edge farthest from the active read anchor; ties break by trimming the left
        // (oldest) edge to preserve the open-ended write frontier [T_cut, MAX).
        boolean trimRight = lastAccessAnchorTs < mid;
        if (!trimRight) {
          long lastEvictedTs = firstTs;
          while (getWeight() > targetBytes && !cachedEntries.isEmpty()) {
            Map.Entry<Long, TimestampBucket<T>> first = cachedEntries.pollFirstEntry();
            if (first == null) {
              break;
            }
            TimestampBucket<T> bucket = first.getValue();
            totalEncodedBytes -= bucket.encodedBytes;
            totalElementCount -= bucket.values.size();
            lastEvictedTs = first.getKey();
            trimmed = true;
          }
          if (lastEvictedTs == WindmillOrderedList.MAX_TS_MICROS) {
            removeCachedRange(onlyRange);
          } else {
            long cutTs = lastEvictedTs + 1;
            if (cutTs >= onlyRange.upperEndpoint()) {
              removeCachedRange(onlyRange);
            } else if (cutTs > onlyRange.lowerEndpoint()) {
              removeCachedRange(Range.closedOpen(onlyRange.lowerEndpoint(), cutTs));
            }
          }
        } else {
          long firstEvictedTs = lastTs;
          while (getWeight() > targetBytes && !cachedEntries.isEmpty()) {
            Map.Entry<Long, TimestampBucket<T>> last = cachedEntries.pollLastEntry();
            if (last == null) {
              break;
            }
            TimestampBucket<T> bucket = last.getValue();
            totalEncodedBytes -= bucket.encodedBytes;
            totalElementCount -= bucket.values.size();
            firstEvictedTs = last.getKey();
            trimmed = true;
          }
          if (firstEvictedTs <= onlyRange.lowerEndpoint()) {
            removeCachedRange(onlyRange);
          } else if (firstEvictedTs < onlyRange.upperEndpoint()) {
            removeCachedRange(Range.closedOpen(firstEvictedTs, onlyRange.upperEndpoint()));
          }
        }
      }
    }
    return trimmed;
  }

  /**
   * Returns a mutation-safe snapshot iterable of cached entries in {@code [startMicros,
   * limitMicros)}, excluding timestamps covered by {@code pendingDeletes} and {@code
   * excludedRanges} (the ranges about to be fetched from backend storage).
   */
  Iterable<TimestampedValue<T>> snapshotRange(
      long startMicros,
      long limitMicros,
      RangeSet<Long> pendingDeletes,
      List<Range<Long>> excludedRanges) {
    if (startMicros >= limitMicros || cachedEntries.isEmpty()) {
      return Collections.emptyList();
    }
    NavigableMap<Long, TimestampBucket<T>> sub =
        cachedEntries.subMap(startMicros, true, limitMicros, false);
    if (sub.isEmpty()) {
      return Collections.emptyList();
    }
    List<BucketSnapshot<T>> snapshots = new ArrayList<>();
    for (Map.Entry<Long, TimestampBucket<T>> entry : sub.entrySet()) {
      long tsMicros = entry.getKey();
      if (!pendingDeletes.isEmpty() && pendingDeletes.contains(tsMicros)) {
        continue;
      }
      if (!excludedRanges.isEmpty() && containedInSortedRanges(excludedRanges, tsMicros)) {
        continue;
      }
      TimestampBucket<T> bucket = entry.getValue();
      if (!bucket.values.isEmpty()) {
        snapshots.add(new BucketSnapshot<>(bucket.timestamp, bucket.values, bucket.values.size()));
      }
    }
    return snapshots.isEmpty() ? Collections.emptyList() : new BucketSnapshotIterable<>(snapshots);
  }

  private void insertCachedEntry(long tsMicros, Instant timestamp, T value, long elemWeight) {
    TimestampBucket<T> bucket =
        cachedEntries.computeIfAbsent(tsMicros, k -> new TimestampBucket<>(timestamp));
    bucket.add(value, elemWeight);
    totalEncodedBytes += elemWeight;
    totalElementCount++;
  }

  private void removeEntriesInRange(long startMicros, long limitMicros) {
    if (startMicros >= limitMicros || cachedEntries.isEmpty()) {
      return;
    }
    Iterator<Map.Entry<Long, TimestampBucket<T>>> iter =
        cachedEntries.subMap(startMicros, true, limitMicros, false).entrySet().iterator();
    while (iter.hasNext()) {
      TimestampBucket<T> bucket = iter.next().getValue();
      totalEncodedBytes -= bucket.encodedBytes;
      totalElementCount -= bucket.values.size();
      iter.remove();
    }
  }

  private void addCachedRange(Range<Long> range) {
    if (range.isEmpty()) {
      return;
    }
    cachedRanges.add(range);
    Range<Long> merged = cachedRanges.rangeContaining(range.lowerEndpoint());
    syncIntervalRecency(merged, ++accessSeq);
  }

  private void removeCachedRange(Range<Long> range) {
    if (range.isEmpty()) {
      return;
    }
    cachedRanges.remove(range);
    syncIntervalRecency(null, accessSeq);
  }

  private void syncIntervalRecency(@Nullable Range<Long> touchedRange, long seq) {
    intervalLastAccess.keySet().retainAll(cachedRanges.asRanges());
    for (Range<Long> current : cachedRanges.asRanges()) {
      intervalLastAccess.putIfAbsent(current, seq);
    }
    if (touchedRange != null) {
      intervalLastAccess.put(touchedRange, seq);
    }
  }

  private @Nullable Range<Long> selectVictimInterval() {
    Range<Long> bestNonFrontier = null;
    long bestNonFrontierSeq = Long.MAX_VALUE;
    Range<Long> bestAny = null;
    long bestAnySeq = Long.MAX_VALUE;

    for (Range<Long> r : cachedRanges.asRanges()) {
      long seq = intervalLastAccess.getOrDefault(r, 0L);
      boolean isFrontier = r.upperEndpoint() == WindmillOrderedList.MAX_TS_MICROS;
      if (!isFrontier && seq < bestNonFrontierSeq) {
        bestNonFrontierSeq = seq;
        bestNonFrontier = r;
      }
      if (seq < bestAnySeq) {
        bestAnySeq = seq;
        bestAny = r;
      }
    }
    return bestNonFrontier != null ? bestNonFrontier : bestAny;
  }

  private void evictInterval(Range<Long> interval) {
    removeEntriesInRange(interval.lowerEndpoint(), interval.upperEndpoint());
    removeCachedRange(interval);
  }

  private long cachedBytesInSpan(long startMicros, long limitMicros) {
    if (startMicros >= limitMicros || cachedEntries.isEmpty()) {
      return 0L;
    }
    long bytes = 0L;
    for (TimestampBucket<T> bucket :
        cachedEntries.subMap(startMicros, true, limitMicros, false).values()) {
      bytes += bucket.encodedBytes;
    }
    return bytes;
  }

  private boolean hasCachedRangeAtOrAfter(long tsMicros) {
    if (cachedRanges.isEmpty() || tsMicros >= WindmillOrderedList.MAX_TS_MICROS) {
      return false;
    }
    return !cachedRanges
        .subRangeSet(Range.closedOpen(tsMicros, WindmillOrderedList.MAX_TS_MICROS))
        .isEmpty();
  }

  private static long midpoint(long a, long b) {
    return a + ((b - a) >>> 1);
  }

  static boolean containedInSortedRanges(List<Range<Long>> sortedRanges, long tsMicros) {
    for (int i = 0; i < sortedRanges.size(); i++) {
      Range<Long> r = sortedRanges.get(i);
      if (tsMicros < r.lowerEndpoint()) {
        return false;
      }
      if (tsMicros < r.upperEndpoint()) {
        return true;
      }
    }
    return false;
  }

  /** Lightweight iterable over {@link BucketSnapshot}s that yields {@link TimestampedValue}s. */
  static final class BucketSnapshotIterable<T> implements Iterable<TimestampedValue<T>> {
    private final List<BucketSnapshot<T>> snapshots;

    BucketSnapshotIterable(List<BucketSnapshot<T>> snapshots) {
      this.snapshots = snapshots;
    }

    @Override
    public Iterator<TimestampedValue<T>> iterator() {
      return new Iterator<TimestampedValue<T>>() {
        private int bucketIdx = 0;
        private int valueIdx = 0;

        @Override
        public boolean hasNext() {
          while (bucketIdx < snapshots.size()) {
            if (valueIdx < snapshots.get(bucketIdx).size) {
              return true;
            }
            bucketIdx++;
            valueIdx = 0;
          }
          return false;
        }

        @Override
        public TimestampedValue<T> next() {
          if (!hasNext()) {
            throw new NoSuchElementException();
          }
          BucketSnapshot<T> snapshot = snapshots.get(bucketIdx);
          return TimestampedValue.of(snapshot.values.get(valueIdx++), snapshot.timestamp);
        }
      };
    }
  }
}
