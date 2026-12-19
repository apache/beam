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
import com.google.common.base.Preconditions;
import com.google.common.collect.BoundType;
import com.google.common.collect.DiscreteDomain;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.ArrayList;
import java.util.Arrays;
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
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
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

  static final long MIN_HARNESS_TS_MICROS =
      WindmillTimeUtils.harnessToWindmillTimestamp(BoundedWindow.TIMESTAMP_MIN_VALUE);

  static final long DEFAULT_MAX_CACHED_BYTES = 4L << 20; // 4 MB
  static final int DEFAULT_MAX_DISJOINT_INTERVALS = 8;
  static final int MAX_MULTI_RANGE_GAPS = 4;
  static final long DEFAULT_MIN_CACHED_MIDDLE_BYTES_FOR_MULTI_RANGE = 64L << 10; // 64 KB

  // Realistic 64-bit HotSpot (CompressedOops) per-object overhead estimates for cache accounting:
  // - BASE: WindmillOrderedList + OrderedListCache + TreeRangeSet + TreeMap + HashMap skeleton.
  // - BUCKET: TreeMap.Entry (40) + boxed Long (24) + TimestampBucket (32) + TimestampedValue (24).
  // - EXTRA_ELEMENT: TimestampedValue (24) + ArrayList slot/growth slack for duplicate timestamps.
  // - INTERVAL: TreeRangeSet Entry (40) + Range (24) + 2 Cuts (48) + 2 Longs (48) + recency map.
  static final long BASE_CACHE_OVERHEAD_BYTES = 256;
  static final long BUCKET_OVERHEAD_BYTES = 120;
  static final long EXTRA_ELEMENT_OVERHEAD_BYTES = 24;
  static final long INTERVAL_OVERHEAD_BYTES = 200;
  static final long MIN_USABLE_CACHE_BYTES = BASE_CACHE_OVERHEAD_BYTES + INTERVAL_OVERHEAD_BYTES;

  static final int INITIAL_FRONTIER_PROBE_BACKOFF = 8;
  private static final int MAX_FRONTIER_PROBE_BACKOFF = 1024;

  /**
   * Append-only per-timestamp bucket optimized for the common single-element case (no {@link
   * ArrayList} allocated unless duplicate timestamps occur). Buckets are never mutated by in-place
   * removals (deletes and trims remove the entire bucket from the map), so capturing {@code
   * (bucket, bucket.size())} yields a mutation-safe, zero-reboxing snapshot.
   */
  static final class TimestampBucket<T> {
    private final TimestampedValue<T> firstElement;
    private @Nullable ArrayList<TimestampedValue<T>> extraElements;
    private long encodedBytes;

    TimestampBucket(TimestampedValue<T> firstElement, long firstWeight) {
      this.firstElement = firstElement;
      this.encodedBytes = firstWeight;
    }

    Instant timestamp() {
      return firstElement.getTimestamp();
    }

    int size() {
      return 1 + (extraElements == null ? 0 : extraElements.size());
    }

    long encodedBytes() {
      return encodedBytes;
    }

    TimestampedValue<T> get(int index) {
      if (index == 0) {
        return firstElement;
      }
      if (extraElements == null) {
        throw new IndexOutOfBoundsException("Index " + index + " out of bounds for size 1");
      }
      return extraElements.get(index - 1);
    }

    void add(TimestampedValue<T> element, long elementWeight) {
      if (extraElements == null) {
        extraElements = new ArrayList<>(2);
      }
      extraElements.add(element);
      encodedBytes += elementWeight;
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
  private @Nullable Map<Range<Long>, Long> intervalLastAccess;

  // Fast-path mirror when cachedRanges holds exactly 1 interval (avoids TreeRangeSet/Range
  // allocations on the hot single-interval cache-hit path across 300+ concurrent worker threads).
  private boolean hasSingleCachedRange = false;
  private long singleRangeStart = 0L;
  private long singleRangeLimit = 0L;

  private final long maxCachedBytes;
  private final int maxDisjointIntervals;
  private final long minCachedMiddleBytesForMultiRange;

  private long accessSeq = 0;
  private long totalEncodedBytes = 0;
  private int totalElementCount = 0;
  private long lastReadStartMicros = WindmillOrderedList.MIN_TS_MICROS;
  private long lastReadLimitMicros = WindmillOrderedList.MAX_TS_MICROS;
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
    this.maxCachedBytes = Math.max(0L, maxCachedBytes);
    this.maxDisjointIntervals = Math.max(1, maxDisjointIntervals);
    this.minCachedMiddleBytesForMultiRange = minCachedMiddleBytesForMultiRange;
    if (isNewKey) {
      addCachedRange(FULL_RANGE);
    }
  }

  long getMaxCachedBytes() {
    return maxCachedBytes;
  }

  private boolean coversFullRange() {
    return hasSingleCachedRange
        && singleRangeStart == WindmillOrderedList.MIN_TS_MICROS
        && singleRangeLimit == WindmillOrderedList.MAX_TS_MICROS;
  }

  long getWeight() {
    if (!shouldRetainInCache()) {
      return 0L;
    }
    int extraElements = Math.max(0, totalElementCount - cachedEntries.size());
    return BASE_CACHE_OVERHEAD_BYTES
        + totalEncodedBytes
        + (long) cachedEntries.size() * BUCKET_OVERHEAD_BYTES
        + (long) extraElements * EXTRA_ELEMENT_OVERHEAD_BYTES
        + (long) cachedRanges.asRanges().size() * INTERVAL_OVERHEAD_BYTES;
  }

  /**
   * Returns {@code true} when this instance should be stored in {@link WindmillStateCache} — either
   * because at least one coverage interval is cached, or because uncached-add metadata must be
   * retained across work items to trigger adaptive frontier read-ahead on the next drain.
   */
  boolean shouldRetainInCache() {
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
  @Nullable Boolean checkIsEmpty(boolean cleared, @Nullable RangeSet<Long> pendingDeletes) {
    if (cleared) {
      return Boolean.TRUE;
    }
    if (!cachedEntries.isEmpty()) {
      if (pendingDeletes == null || pendingDeletes.isEmpty()) {
        return Boolean.FALSE;
      }
      // Jump over deleted ranges in O(D log N) instead of linearly scanning all cached buckets.
      Long tsMicros = cachedEntries.firstKey();
      while (tsMicros != null) {
        Range<Long> coveringDelete = pendingDeletes.rangeContaining(tsMicros);
        if (coveringDelete == null) {
          return Boolean.FALSE;
        }
        if (!coveringDelete.hasUpperBound()) {
          break;
        }
        long nextTs = coveringDelete.upperEndpoint();
        tsMicros =
            coveringDelete.upperBoundType() == BoundType.CLOSED
                ? cachedEntries.higherKey(nextTs)
                : cachedEntries.ceilingKey(nextTs);
      }
    }
    if (coversFullRange()) {
      return Boolean.TRUE;
    }
    if (pendingDeletes != null && !pendingDeletes.isEmpty()) {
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
   * frontierProbeState, effectiveMaxBytes)} so calling {@code readRangeLater(a, b)} followed by
   * {@code readRange(a, b)} produces the exact same fetch plan and piggy-backs on the prefetched
   * future.
   */
  FetchPlan planFetch(
      long startMicros,
      long limitMicros,
      boolean cleared,
      @Nullable RangeSet<Long> pendingDeletes,
      long effectiveMaxBytes) {
    long cap = Math.min(maxCachedBytes, effectiveMaxBytes);
    if (cleared || startMicros >= limitMicros) {
      return FetchPlan.EMPTY;
    }
    // Zero-allocation fast path for the dominant single-interval cache hit.
    if (hasSingleCachedRange
        && startMicros >= singleRangeStart
        && limitMicros <= singleRangeLimit) {
      return FetchPlan.EMPTY;
    }
    if (!hasSingleCachedRange && !cachedRanges.isEmpty()) {
      Range<Long> covering = cachedRanges.rangeContaining(startMicros);
      if (covering != null && covering.upperEndpoint() >= limitMicros) {
        return FetchPlan.EMPTY;
      }
    }

    Range<Long> requested = Range.closedOpen(startMicros, limitMicros);
    RangeSet<Long> missing = TreeRangeSet.create();
    missing.add(requested);
    if (!cachedRanges.isEmpty()) {
      missing.removeAll(cachedRanges.subRangeSet(requested));
    }
    if (pendingDeletes != null && !pendingDeletes.isEmpty()) {
      missing.removeAll(pendingDeletes.subRangeSet(requested));
    }

    if (missing.isEmpty()) {
      return FetchPlan.EMPTY;
    }

    // Canonicalize discrete long ranges to non-empty half-open [start, limit) intervals and merge
    // any ranges that become adjacent in DiscreteDomain.longs() (e.g. after subtracting closed or
    // singleton pendingDeletes).
    List<Range<Long>> gaps = new ArrayList<>();
    for (Range<Long> r : missing.asRanges()) {
      Range<Long> canonical = r.canonical(DiscreteDomain.longs());
      if (canonical.isEmpty()) {
        continue;
      }
      if (!gaps.isEmpty()
          && gaps.get(gaps.size() - 1).upperEndpoint().equals(canonical.lowerEndpoint())) {
        Range<Long> prev = gaps.get(gaps.size() - 1);
        gaps.set(
            gaps.size() - 1, Range.closedOpen(prev.lowerEndpoint(), canonical.upperEndpoint()));
      } else {
        gaps.add(canonical);
      }
    }
    if (gaps.isEmpty()) {
      return FetchPlan.EMPTY;
    }
    if (gaps.size() >= 2) {
      long hullStart = gaps.get(0).lowerEndpoint();
      long hullLimit = gaps.get(gaps.size() - 1).upperEndpoint();
      boolean useMultiRange =
          gaps.size() <= MAX_MULTI_RANGE_GAPS
              && hasEnoughCachedBytesInSpan(
                  hullStart, hullLimit, minCachedMiddleBytesForMultiRange);
      if (!useMultiRange) {
        gaps = new ArrayList<>(1);
        gaps.add(Range.closedOpen(hullStart, hullLimit));
      }
    }

    boolean frontierExtended = false;
    Range<Long> lastGap = gaps.get(gaps.size() - 1);
    if (cap >= MIN_USABLE_CACHE_BYTES
        && sawUncachedAddSinceLastRead
        && frontierProbeSkipCount == 0
        && lastGap.upperEndpoint() < WindmillOrderedList.MAX_TS_MICROS
        && !hasCachedRangeAtOrAfter(lastGap.upperEndpoint())
        && (pendingDeletes == null
            || pendingDeletes.isEmpty()
            || !pendingDeletes.encloses(
                Range.closedOpen(lastGap.upperEndpoint(), WindmillOrderedList.MAX_TS_MICROS)))) {
      gaps.set(
          gaps.size() - 1,
          Range.closedOpen(lastGap.lowerEndpoint(), WindmillOrderedList.MAX_TS_MICROS));
      frontierExtended = true;
    }

    return new FetchPlan(ImmutableList.copyOf(gaps), frontierExtended);
  }

  void recordReadAccess(long startMicros, long limitMicros) {
    if (startMicros >= limitMicros) {
      return;
    }
    lastReadStartMicros = startMicros;
    lastReadLimitMicros = limitMicros;
    lastAccessAnchorTs = computeReadAnchor(startMicros, limitMicros);
    if (cachedRanges.asRanges().size() > 1) {
      Range<Long> requested = Range.closedOpen(startMicros, limitMicros);
      long seq = ++accessSeq;
      Map<Range<Long>, Long> recency = getOrCreateIntervalLastAccess();
      for (Range<Long> overlapping : cachedRanges.subRangeSet(requested).asRanges()) {
        Range<Long> enclosing = cachedRanges.rangeContaining(overlapping.lowerEndpoint());
        if (enclosing != null) {
          recency.put(enclosing, seq);
        }
      }
    }
  }

  /**
   * Computes a direction-trimming anchor for {@code [startMicros, limitMicros)} without letting
   * sentinel infinity bounds ({@code Long.MIN_VALUE} / {@code Long.MAX_VALUE}) distort the anchor
   * into negative millennia and invert edge trimming on FIFO watermark drains or full {@code
   * read()} calls.
   */
  private long computeReadAnchor(long startMicros, long limitMicros) {
    if (!cachedEntries.isEmpty()) {
      return computeReadAnchorForBounds(
          startMicros, limitMicros, cachedEntries.firstKey(), cachedEntries.lastKey());
    }
    if (limitMicros == WindmillOrderedList.MAX_TS_MICROS) {
      return WindmillOrderedList.MAX_TS_MICROS;
    }
    if (startMicros <= MIN_HARNESS_TS_MICROS) {
      return limitMicros;
    }
    return midpoint(startMicros, limitMicros);
  }

  private static long computeReadAnchorForBounds(
      long startMicros, long limitMicros, long firstKey, long lastKey) {
    if (limitMicros == WindmillOrderedList.MAX_TS_MICROS) {
      // Full scans read() and open-suffix scans [t, MAX) should preserve the write frontier.
      return WindmillOrderedList.MAX_TS_MICROS;
    }
    if (startMicros <= MIN_HARNESS_TS_MICROS) {
      // Unbounded-left prefix drains [MIN, watermark) advance along limitMicros.
      return limitMicros;
    }
    long clampedStart = Math.max(startMicros, firstKey);
    long clampedEnd = Math.min(limitMicros, lastKey);
    if (clampedStart <= clampedEnd) {
      return midpoint(clampedStart, clampedEnd);
    }
    return midpoint(startMicros, limitMicros);
  }

  /**
   * Cohesively processes a completed backend fetch: updates read-access anchor, inserts single-page
   * {@link Weighted} results into cache under {@code effectiveMaxBytes}, and updates adaptive
   * frontier-probe / backoff state.
   */
  void recordFetchResult(
      FetchPlan plan,
      long queryStartMicros,
      long queryLimitMicros,
      Iterable<TimestampedValue<T>> rawFetched,
      long effectiveMaxBytes) {
    long cap = Math.min(maxCachedBytes, effectiveMaxBytes);
    recordReadAccess(queryStartMicros, queryLimitMicros);

    boolean allFetchedRetained = false;
    if (rawFetched instanceof Weighted) {
      allFetchedRetained = putCompleteRanges(plan.fetchRanges, rawFetched, cap);
    }
    if (queryStartMicros < queryLimitMicros && !cachedEntries.isEmpty()) {
      lastAccessAnchorTs = computeReadAnchor(queryStartMicros, queryLimitMicros);
    }

    boolean fetchedToFrontier =
        !plan.fetchRanges.isEmpty()
            && plan.fetchRanges.get(plan.fetchRanges.size() - 1).upperEndpoint()
                == WindmillOrderedList.MAX_TS_MICROS;
    if (allFetchedRetained && (plan.frontierExtended || fetchedToFrontier || coversFullRange())) {
      recordFrontierProbeResult(true);
    } else if (plan.frontierExtended) {
      recordFrontierProbeResult(false);
    } else {
      recordNormalMiss();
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
   * Inserts a complete single-page {@link Weighted} backend response covering sorted, disjoint
   * {@code fetchedRanges} into the cache, replacing any overlapping previously-cached entries to
   * prevent duplicates, then trims to {@code effectiveMaxBytes}.
   *
   * <p>Precondition: {@code fetchedRanges} must be sorted and disjoint half-open {@code [start,
   * limit)} ranges, and {@code weightedData} must implement {@link Weighted}.
   *
   * @return {@code true} if every range in {@code fetchedRanges} remains enclosed by {@link
   *     #cachedRanges} after trimming.
   */
  boolean putCompleteRanges(
      List<Range<Long>> fetchedRanges,
      Iterable<TimestampedValue<T>> weightedData,
      long effectiveMaxBytes) {
    Preconditions.checkArgument(
        weightedData instanceof Weighted, "weightedData must implement Weighted");
    if (fetchedRanges.isEmpty()) {
      return false;
    }
    long cap = Math.min(maxCachedBytes, effectiveMaxBytes);
    if (cap < MIN_USABLE_CACHE_BYTES) {
      if (weightedData instanceof WeightedList) {
        ((WeightedList<?>) weightedData).clearElementWeights();
      }
      clearAll(/* resetFrontierMetadata= */ true);
      return false;
    }

    boolean usePerElementWeights =
        weightedData instanceof WeightedList
            && ((WeightedList<?>) weightedData).hasElementWeights();

    // Fast path for an oversized single-range cold load: insert only the buckets that survive
    // edge-trimming instead of building and immediately discarding a multi-MB TreeMap.
    if (cachedRanges.isEmpty() && fetchedRanges.size() == 1 && usePerElementWeights) {
      WeightedList<TimestampedValue<T>> wl = (WeightedList<TimestampedValue<T>>) weightedData;
      if (wl.getWeight() + BASE_CACHE_OVERHEAD_BYTES + INTERVAL_OVERHEAD_BYTES > cap) {
        @Nullable Boolean fastResult;
        try {
          fastResult = tryPutOversizedColdSingleRange(fetchedRanges.get(0), wl, cap);
        } catch (Throwable t) {
          clearAll(/* resetFrontierMetadata= */ false);
          wl.clearElementWeights();
          throw t;
        }
        if (fastResult != null) {
          wl.clearElementWeights();
          return fastResult;
        }
      }
    }

    // Materialize non-List iterables before mutating cache state so an iteration failure cannot
    // disturb previously cached ranges or entries.
    @Nullable List<TimestampedValue<T>> materialized = null;
    if (!usePerElementWeights) {
      if (weightedData instanceof List) {
        materialized = (List<TimestampedValue<T>>) weightedData;
      } else {
        materialized = new ArrayList<>();
        for (TimestampedValue<T> tv : weightedData) {
          materialized.add(tv);
        }
      }
    }

    // Remove any previously cached coverage and entries overlapping fetchedRanges so coalesced
    // fetches never duplicate already-cached elements or leave stale coverage on exception.
    for (Range<Long> range : fetchedRanges) {
      removeCachedRange(range);
      removeEntriesInRange(range.lowerEndpoint(), range.upperEndpoint());
    }

    try {
      if (usePerElementWeights) {
        WeightedList<TimestampedValue<T>> wl = (WeightedList<TimestampedValue<T>>) weightedData;
        try {
          int size = wl.size();
          for (int i = 0; i < size; i++) {
            TimestampedValue<T> tv = wl.get(i);
            long tsMicros = WindmillTimeUtils.harnessToWindmillTimestamp(tv.getTimestamp());
            if (containedInSortedRanges(fetchedRanges, tsMicros)) {
              insertCachedEntry(tsMicros, tv, wl.getElementWeight(i));
            }
          }
        } finally {
          wl.clearElementWeights();
        }
      } else if (materialized != null) {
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
              insertCachedEntry(tsMicros, tv, elemWeight);
            }
          }
        }
      }
    } catch (Throwable t) {
      for (Range<Long> range : fetchedRanges) {
        removeEntriesInRange(range.lowerEndpoint(), range.upperEndpoint());
      }
      throw t;
    }

    for (Range<Long> range : fetchedRanges) {
      addCachedRange(range);
    }

    if (!cachedEntries.isEmpty()) {
      lastAccessAnchorTs = computeReadAnchor(lastReadStartMicros, lastReadLimitMicros);
    }
    trimToBudget(cap);
    for (Range<Long> range : fetchedRanges) {
      if (!cachedRanges.encloses(range)) {
        return false;
      }
    }
    return true;
  }

  /**
   * Inserts only the surviving edge of a single-range cold {@link WeightedList} whose total weight
   * exceeds {@code effectiveMaxBytes}, preserving whole timestamp buckets and exact trimming
   * semantics while avoiding throwaway {@link TreeMap} allocations.
   */
  private @Nullable Boolean tryPutOversizedColdSingleRange(
      Range<Long> range, WeightedList<TimestampedValue<T>> wl, long effectiveMaxBytes) {
    int size = wl.size();
    if (size == 0) {
      addCachedRange(range);
      trimToBudget(effectiveMaxBytes);
      return cachedRanges.encloses(range);
    }

    long targetBytes = computeHysteresisTarget(effectiveMaxBytes);
    long start = range.lowerEndpoint();
    long limit = range.upperEndpoint();

    // Find first and last timestamps within [start, limit), verify non-decreasing order, and
    // compute exact in-range weight so out-of-range elements cannot cause premature trimming.
    int firstInRange = -1;
    int lastInRange = -1;
    long firstTs = 0L;
    long lastTs = 0L;
    long prevTs = Long.MIN_VALUE;
    long prevInRangeTs = Long.MIN_VALUE;
    long inRangeWeight = BASE_CACHE_OVERHEAD_BYTES + INTERVAL_OVERHEAD_BYTES;
    for (int i = 0; i < size; i++) {
      long ts = WindmillTimeUtils.harnessToWindmillTimestamp(wl.get(i).getTimestamp());
      if (i > 0 && ts < prevTs) {
        return null; // Unsorted input: fall back to general TreeMap insert + trim path.
      }
      prevTs = ts;
      if (ts >= start && ts < limit) {
        if (firstInRange < 0) {
          firstInRange = i;
          firstTs = ts;
          inRangeWeight += BUCKET_OVERHEAD_BYTES + wl.getElementWeight(i);
        } else if (ts != prevInRangeTs) {
          inRangeWeight += BUCKET_OVERHEAD_BYTES + wl.getElementWeight(i);
        } else {
          inRangeWeight += EXTRA_ELEMENT_OVERHEAD_BYTES + wl.getElementWeight(i);
        }
        prevInRangeTs = ts;
        lastInRange = i;
        lastTs = ts;
      }
    }
    if (firstInRange < 0) {
      addCachedRange(range);
      trimToBudget(effectiveMaxBytes);
      return cachedRanges.encloses(range);
    }
    lastAccessAnchorTs =
        computeReadAnchorForBounds(lastReadStartMicros, lastReadLimitMicros, firstTs, lastTs);
    if (inRangeWeight <= effectiveMaxBytes) {
      for (int i = firstInRange; i <= lastInRange; i++) {
        TimestampedValue<T> tv = wl.get(i);
        insertCachedEntry(
            WindmillTimeUtils.harnessToWindmillTimestamp(tv.getTimestamp()),
            tv,
            wl.getElementWeight(i));
      }
      addCachedRange(range);
      return cachedRanges.encloses(range);
    }

    boolean trimRight = lastAccessAnchorTs < midpoint(firstTs, lastTs);
    long budgetForData =
        Math.max(0L, targetBytes - BASE_CACHE_OVERHEAD_BYTES - INTERVAL_OVERHEAD_BYTES);
    if (!trimRight) {
      insertNewestGroupsWithinBudget(range, wl, firstInRange, lastInRange, budgetForData);
    } else {
      insertOldestGroupsWithinBudget(range, wl, firstInRange, lastInRange, budgetForData);
    }

    trimToBudget(effectiveMaxBytes);
    return cachedRanges.encloses(range);
  }

  /**
   * Left-trim fast path: inserts whole timestamp groups from the newest end of {@code wl} until
   * {@code budgetForData} is reached and records the surviving right coverage suffix.
   */
  private void insertNewestGroupsWithinBudget(
      Range<Long> range,
      WeightedList<TimestampedValue<T>> wl,
      int firstInRange,
      int lastInRange,
      long budgetForData) {
    long usedDataBytes = 0L;
    int idx = lastInRange;
    long lastEvictedTs = Long.MIN_VALUE;
    boolean evictedAny = false;
    while (idx >= firstInRange) {
      long groupTs = WindmillTimeUtils.harnessToWindmillTimestamp(wl.get(idx).getTimestamp());
      int groupStart = idx;
      long groupWeight = BUCKET_OVERHEAD_BYTES + wl.getElementWeight(idx);
      while (groupStart > firstInRange
          && WindmillTimeUtils.harnessToWindmillTimestamp(wl.get(groupStart - 1).getTimestamp())
              == groupTs) {
        groupStart--;
        groupWeight += EXTRA_ELEMENT_OVERHEAD_BYTES + wl.getElementWeight(groupStart);
      }
      if (usedDataBytes + groupWeight > budgetForData) {
        lastEvictedTs = groupTs;
        evictedAny = true;
        break;
      }
      for (int j = groupStart; j <= idx; j++) {
        insertCachedEntry(groupTs, wl.get(j), wl.getElementWeight(j));
      }
      usedDataBytes += groupWeight;
      idx = groupStart - 1;
    }
    if (!evictedAny) {
      addCachedRange(range);
    } else if (lastEvictedTs != Long.MAX_VALUE) {
      long cutTs = lastEvictedTs + 1L;
      if (cutTs < range.upperEndpoint()) {
        addCachedRange(
            Range.closedOpen(Math.max(range.lowerEndpoint(), cutTs), range.upperEndpoint()));
      }
    }
  }

  /**
   * Right-trim fast path: inserts whole timestamp groups from the oldest end of {@code wl} until
   * {@code budgetForData} is reached and records the surviving left coverage prefix.
   */
  private void insertOldestGroupsWithinBudget(
      Range<Long> range,
      WeightedList<TimestampedValue<T>> wl,
      int firstInRange,
      int lastInRange,
      long budgetForData) {
    long usedDataBytes = 0L;
    int idx = firstInRange;
    long firstEvictedTs = Long.MAX_VALUE;
    boolean evictedAny = false;
    while (idx <= lastInRange) {
      long groupTs = WindmillTimeUtils.harnessToWindmillTimestamp(wl.get(idx).getTimestamp());
      int groupEnd = idx;
      long groupWeight = BUCKET_OVERHEAD_BYTES + wl.getElementWeight(idx);
      while (groupEnd < lastInRange
          && WindmillTimeUtils.harnessToWindmillTimestamp(wl.get(groupEnd + 1).getTimestamp())
              == groupTs) {
        groupEnd++;
        groupWeight += EXTRA_ELEMENT_OVERHEAD_BYTES + wl.getElementWeight(groupEnd);
      }
      if (usedDataBytes + groupWeight > budgetForData) {
        firstEvictedTs = groupTs;
        evictedAny = true;
        break;
      }
      for (int j = idx; j <= groupEnd; j++) {
        insertCachedEntry(groupTs, wl.get(j), wl.getElementWeight(j));
      }
      usedDataBytes += groupWeight;
      idx = groupEnd + 1;
    }
    if (!evictedAny) {
      addCachedRange(range);
    } else if (firstEvictedTs > range.lowerEndpoint()) {
      addCachedRange(
          Range.closedOpen(range.lowerEndpoint(), Math.min(range.upperEndpoint(), firstEvictedTs)));
    }
  }

  void applyClear() {
    clearAll(/* resetFrontierMetadata= */ true);
    addCachedRange(FULL_RANGE);
  }

  void applyClearRange(long startMicros, long limitMicros) {
    if (startMicros >= limitMicros) {
      return;
    }
    removeEntriesInRange(startMicros, limitMicros);
    addCachedRange(Range.closedOpen(startMicros, limitMicros));
    if (limitMicros == WindmillOrderedList.MAX_TS_MICROS || coversFullRange()) {
      recordFrontierProbeResult(true);
    }
  }

  /**
   * Records a persisted addition. Writes through to cache if {@code tsMicros} lies inside a cached
   * range; otherwise marks that an uncached write occurred so frontier read-ahead can recover.
   */
  boolean applyPersistedAdd(long tsMicros, TimestampedValue<T> tv, long elemWeight) {
    if (hasSingleCachedRange) {
      if (tsMicros >= singleRangeStart && tsMicros < singleRangeLimit) {
        insertCachedEntry(tsMicros, tv, elemWeight);
        return true;
      }
    } else if (cachedRanges.contains(tsMicros)) {
      insertCachedEntry(tsMicros, tv, elemWeight);
      return true;
    }
    sawUncachedAddSinceLastRead = true;
    return false;
  }

  /**
   * Enforces {@link #maxDisjointIntervals} and {@code effectiveMaxBytes} using LRU whole-interval
   * eviction followed by direction-aware edge trimming of whole timestamp buckets.
   *
   * @return {@code true} if any interval, bucket, or disabled-cache metadata was evicted.
   */
  boolean trimToBudget(long effectiveMaxBytes) {
    long cap = Math.min(maxCachedBytes, effectiveMaxBytes);
    if (cap < MIN_USABLE_CACHE_BYTES) {
      return clearAll(/* resetFrontierMetadata= */ true);
    }

    boolean trimmed = evictExcessIntervals();
    if (getWeight() <= cap) {
      return trimmed;
    }

    long targetBytes = computeHysteresisTarget(cap);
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
          if (getWeight() > cap) {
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
        if (lastAccessAnchorTs < mid) {
          trimmed |= trimSingleIntervalFromRight(onlyRange, targetBytes);
        } else {
          trimmed |= trimSingleIntervalFromLeft(onlyRange, targetBytes);
        }
      }
    }
    return trimmed;
  }

  private boolean clearAll(boolean resetFrontierMetadata) {
    boolean hadState =
        !cachedRanges.isEmpty()
            || !cachedEntries.isEmpty()
            || (resetFrontierMetadata
                && (sawUncachedAddSinceLastRead
                    || frontierProbeBackoff != 0
                    || frontierProbeSkipCount != 0));
    if (!hadState) {
      return false;
    }
    cachedEntries.clear();
    totalEncodedBytes = 0L;
    totalElementCount = 0;
    cachedRanges.clear();
    if (intervalLastAccess != null) {
      intervalLastAccess.clear();
    }
    updateSingleRangeCache();
    if (resetFrontierMetadata) {
      sawUncachedAddSinceLastRead = false;
      frontierProbeBackoff = 0;
      frontierProbeSkipCount = 0;
      lastReadStartMicros = WindmillOrderedList.MIN_TS_MICROS;
      lastReadLimitMicros = WindmillOrderedList.MAX_TS_MICROS;
      lastAccessAnchorTs = WindmillOrderedList.MAX_TS_MICROS;
    }
    return true;
  }

  private boolean evictExcessIntervals() {
    boolean evicted = false;
    while (cachedRanges.asRanges().size() > maxDisjointIntervals) {
      Range<Long> victim = selectVictimInterval();
      if (victim == null) {
        break;
      }
      evictInterval(victim);
      evicted = true;
    }
    return evicted;
  }

  private boolean trimSingleIntervalFromLeft(Range<Long> onlyRange, long targetBytes) {
    boolean trimmed = false;
    long lastEvictedTs = cachedEntries.firstKey();
    while (getWeight() > targetBytes && !cachedEntries.isEmpty()) {
      Map.Entry<Long, TimestampBucket<T>> first = cachedEntries.pollFirstEntry();
      if (first == null) {
        break;
      }
      TimestampBucket<T> bucket = first.getValue();
      totalEncodedBytes -= bucket.encodedBytes();
      totalElementCount -= bucket.size();
      lastEvictedTs = first.getKey();
      trimmed = true;
    }
    if (lastEvictedTs == Long.MAX_VALUE) {
      removeCachedRange(onlyRange);
    } else {
      long cutTs = lastEvictedTs + 1L;
      if (cutTs >= onlyRange.upperEndpoint()) {
        removeCachedRange(onlyRange);
      } else if (cutTs > onlyRange.lowerEndpoint()) {
        removeCachedRange(Range.closedOpen(onlyRange.lowerEndpoint(), cutTs));
      }
    }
    return trimmed;
  }

  private boolean trimSingleIntervalFromRight(Range<Long> onlyRange, long targetBytes) {
    boolean trimmed = false;
    long firstEvictedTs = cachedEntries.lastKey();
    while (getWeight() > targetBytes && !cachedEntries.isEmpty()) {
      Map.Entry<Long, TimestampBucket<T>> last = cachedEntries.pollLastEntry();
      if (last == null) {
        break;
      }
      TimestampBucket<T> bucket = last.getValue();
      totalEncodedBytes -= bucket.encodedBytes();
      totalElementCount -= bucket.size();
      firstEvictedTs = last.getKey();
      trimmed = true;
    }
    if (firstEvictedTs <= onlyRange.lowerEndpoint()) {
      removeCachedRange(onlyRange);
    } else if (firstEvictedTs < onlyRange.upperEndpoint()) {
      removeCachedRange(Range.closedOpen(firstEvictedTs, onlyRange.upperEndpoint()));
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
      @Nullable RangeSet<Long> pendingDeletes,
      List<Range<Long>> excludedRanges) {
    if (startMicros >= limitMicros || cachedEntries.isEmpty()) {
      return Collections.emptyList();
    }
    if (excludedRanges.size() == 1) {
      Range<Long> ex = excludedRanges.get(0);
      if (ex.lowerEndpoint() <= startMicros && ex.upperEndpoint() >= limitMicros) {
        return Collections.emptyList();
      }
    }
    NavigableMap<Long, TimestampBucket<T>> sub =
        cachedEntries.subMap(startMicros, true, limitMicros, false);
    if (sub.isEmpty()) {
      return Collections.emptyList();
    }
    boolean hasDeletes = pendingDeletes != null && !pendingDeletes.isEmpty();
    boolean hasExcludes = !excludedRanges.isEmpty();
    return BucketSnapshotIterable.fromFilteredMap(
        sub, hasDeletes ? pendingDeletes : null, hasExcludes ? excludedRanges : null);
  }

  private void insertCachedEntry(long tsMicros, TimestampedValue<T> tv, long elemWeight) {
    long clampedWeight = Math.max(0L, elemWeight);
    TimestampBucket<T> bucket = cachedEntries.get(tsMicros);
    if (bucket == null) {
      cachedEntries.put(tsMicros, new TimestampBucket<>(tv, clampedWeight));
    } else {
      bucket.add(tv, clampedWeight);
    }
    totalEncodedBytes += clampedWeight;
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
      totalEncodedBytes -= bucket.encodedBytes();
      totalElementCount -= bucket.size();
      iter.remove();
    }
  }

  private void addCachedRange(Range<Long> range) {
    if (range.isEmpty()) {
      return;
    }
    cachedRanges.add(range);
    updateSingleRangeCache();
    if (cachedRanges.asRanges().size() > 1) {
      Range<Long> merged = cachedRanges.rangeContaining(range.lowerEndpoint());
      syncIntervalRecency(merged, ++accessSeq);
    } else if (intervalLastAccess != null && !intervalLastAccess.isEmpty()) {
      intervalLastAccess.clear();
    }
  }

  private void removeCachedRange(Range<Long> range) {
    if (range.isEmpty()) {
      return;
    }
    cachedRanges.remove(range);
    updateSingleRangeCache();
    if (cachedRanges.asRanges().size() > 1) {
      syncIntervalRecency(null, accessSeq);
    } else if (intervalLastAccess != null && !intervalLastAccess.isEmpty()) {
      intervalLastAccess.clear();
    }
  }

  private void updateSingleRangeCache() {
    if (cachedRanges.asRanges().size() == 1) {
      Range<Long> only = cachedRanges.asRanges().iterator().next();
      hasSingleCachedRange = true;
      singleRangeStart = only.lowerEndpoint();
      singleRangeLimit = only.upperEndpoint();
    } else {
      hasSingleCachedRange = false;
      singleRangeStart = 0L;
      singleRangeLimit = 0L;
    }
  }

  private Map<Range<Long>, Long> getOrCreateIntervalLastAccess() {
    if (intervalLastAccess == null) {
      intervalLastAccess = new HashMap<>(4);
    }
    return intervalLastAccess;
  }

  private void syncIntervalRecency(@Nullable Range<Long> touchedRange, long seq) {
    Map<Range<Long>, Long> recency = getOrCreateIntervalLastAccess();
    recency.keySet().retainAll(cachedRanges.asRanges());
    long defaultSeq = touchedRange != null ? seq - 1 : seq;
    for (Range<Long> current : cachedRanges.asRanges()) {
      recency.putIfAbsent(current, defaultSeq);
    }
    if (touchedRange != null) {
      recency.put(touchedRange, seq);
    }
  }

  private @Nullable Range<Long> selectVictimInterval() {
    Range<Long> bestNonFrontier = null;
    long bestNonFrontierSeq = Long.MAX_VALUE;
    Range<Long> bestAny = null;
    long bestAnySeq = Long.MAX_VALUE;
    Map<Range<Long>, Long> recency = intervalLastAccess;

    for (Range<Long> r : cachedRanges.asRanges()) {
      long seq = recency != null ? recency.getOrDefault(r, 0L) : 0L;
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

  private boolean hasEnoughCachedBytesInSpan(long startMicros, long limitMicros, long threshold) {
    if (threshold <= 0L) {
      return true;
    }
    if (startMicros >= limitMicros || cachedEntries.isEmpty()) {
      return false;
    }
    long bytes = 0L;
    for (TimestampBucket<T> bucket :
        cachedEntries.subMap(startMicros, true, limitMicros, false).values()) {
      bytes += bucket.encodedBytes();
      if (bytes >= threshold) {
        return true;
      }
    }
    return false;
  }

  private boolean hasCachedRangeAtOrAfter(long tsMicros) {
    if (cachedRanges.isEmpty() || tsMicros >= WindmillOrderedList.MAX_TS_MICROS) {
      return false;
    }
    if (hasSingleCachedRange) {
      return singleRangeLimit > tsMicros;
    }
    return !cachedRanges
        .subRangeSet(Range.closedOpen(tsMicros, WindmillOrderedList.MAX_TS_MICROS))
        .isEmpty();
  }

  /** Overflow-safe 75% hysteresis target: {@code effectiveMaxBytes - (effectiveMaxBytes >>> 2)}. */
  private static long computeHysteresisTarget(long effectiveMaxBytes) {
    return effectiveMaxBytes - (effectiveMaxBytes >>> 2);
  }

  /**
   * Overflow-safe integer midpoint {@code floor((a + b) / 2)} across the entire signed {@code long}
   * domain. Precondition: {@code a <= b}.
   */
  private static long midpoint(long a, long b) {
    Preconditions.checkArgument(a <= b, "midpoint requires a <= b, got %s > %s", a, b);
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

  /**
   * Compact mutation-safe snapshot iterable over append-only {@link TimestampBucket}s. Stores
   * parallel arrays of bucket references and captured sizes to avoid per-bucket wrapper and
   * per-element {@link TimestampedValue} allocations on hot cache-hit reads.
   */
  static final class BucketSnapshotIterable<T> implements Iterable<TimestampedValue<T>> {
    private static final int INITIAL_CAPACITY = 16;

    private final @Nullable TimestampBucket<T>[] buckets;
    private final int[] sizes;
    private final int bucketCount;

    private BucketSnapshotIterable(
        @Nullable TimestampBucket<T>[] buckets, int[] sizes, int bucketCount) {
      this.buckets = buckets;
      this.sizes = sizes;
      this.bucketCount = bucketCount;
    }

    static <T> Iterable<TimestampedValue<T>> fromMap(
        NavigableMap<Long, TimestampBucket<T>> bucketsByTs) {
      return fromFilteredMap(bucketsByTs, null, null);
    }

    @SuppressWarnings("unchecked")
    static <T> Iterable<TimestampedValue<T>> fromFilteredMap(
        NavigableMap<Long, TimestampBucket<T>> bucketsByTs,
        @Nullable RangeSet<Long> pendingDeletes,
        @Nullable List<Range<Long>> excludedRanges) {
      if (bucketsByTs.isEmpty()) {
        return Collections.emptyList();
      }
      @Nullable TimestampBucket<T>[] buckets =
          (@Nullable TimestampBucket<T>[]) new TimestampBucket<?>[INITIAL_CAPACITY];
      int[] sizes = new int[INITIAL_CAPACITY];
      int count = 0;
      for (Map.Entry<Long, TimestampBucket<T>> entry : bucketsByTs.entrySet()) {
        long tsMicros = entry.getKey();
        if (pendingDeletes != null && pendingDeletes.contains(tsMicros)) {
          continue;
        }
        if (excludedRanges != null && containedInSortedRanges(excludedRanges, tsMicros)) {
          continue;
        }
        TimestampBucket<T> bucket = entry.getValue();
        int sz = bucket.size();
        if (sz > 0) {
          if (count == buckets.length) {
            int nextCap = buckets.length << 1;
            buckets = Arrays.copyOf(buckets, nextCap);
            sizes = Arrays.copyOf(sizes, nextCap);
          }
          buckets[count] = bucket;
          sizes[count] = sz;
          count++;
        }
      }
      if (count == 0) {
        return Collections.emptyList();
      }
      return new BucketSnapshotIterable<>(buckets, sizes, count);
    }

    @Override
    public Iterator<TimestampedValue<T>> iterator() {
      return new Iterator<TimestampedValue<T>>() {
        private int bucketIdx = 0;
        private int valueIdx = 0;

        @Override
        public boolean hasNext() {
          while (bucketIdx < bucketCount) {
            if (valueIdx < sizes[bucketIdx]) {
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
          @Nullable TimestampBucket<T> bucket = buckets[bucketIdx];
          if (bucket == null) {
            throw new IllegalStateException("Unexpected null bucket at index " + bucketIdx);
          }
          return bucket.get(valueIdx++);
        }
      };
    }
  }
}
