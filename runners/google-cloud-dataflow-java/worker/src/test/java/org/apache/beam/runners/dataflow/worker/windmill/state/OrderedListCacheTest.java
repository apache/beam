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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.FetchPlan;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.sdk.values.TimestampedValue;
import org.hamcrest.Matchers;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link OrderedListCache}. */
@RunWith(JUnit4.class)
public class OrderedListCacheTest {
  private static final RangeSet<Long> EMPTY_DELETES = TreeRangeSet.create();
  private static final long DEFAULT_CAP = OrderedListCache.DEFAULT_MAX_CACHED_BYTES;

  private static long msToUs(long millis) {
    return millis * 1000L;
  }

  private static TimestampedValue<String> tv(String value, long millis) {
    return TimestampedValue.of(value, Instant.ofEpochMilli(millis));
  }

  private static WeightedList<TimestampedValue<String>> weighted(
      long weightPerElem, TimestampedValue<String>... elems) {
    WeightedList<TimestampedValue<String>> list = WeightedList.withElementWeights(elems.length);
    for (TimestampedValue<String> elem : elems) {
      list.addWeighted(elem, weightPerElem);
    }
    return list;
  }

  @Test
  public void testNewKeyCoversFullRangeAndWritesThrough() {
    OrderedListCache<String> cache = new OrderedListCache<>(true);

    assertTrue(cache.shouldRetainInCache());
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, EMPTY_DELETES));
    assertTrue(
        cache
            .planFetch(
                WindmillOrderedList.MIN_TS_MICROS,
                WindmillOrderedList.MAX_TS_MICROS,
                false,
                EMPTY_DELETES,
                DEFAULT_CAP)
            .isEmpty());

    assertTrue(cache.applyPersistedAdd(msToUs(10), tv("a", 10), 16));
    assertTrue(cache.applyPersistedAdd(msToUs(10), tv("b", 10), 16));
    assertEquals(Boolean.FALSE, cache.checkIsEmpty(false, EMPTY_DELETES));
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(20), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("a", 10), tv("b", 10)));
  }

  @Test
  public void testSlidingWindowDeltaFetchAndCoalescing() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    assertNull(cache.checkIsEmpty(false, EMPTY_DELETES));

    FetchPlan first = cache.planFetch(msToUs(10), msToUs(20), false, EMPTY_DELETES, DEFAULT_CAP);
    assertEquals(ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))), first.fetchRanges);
    assertFalse(first.frontierExtended);

    assertTrue(
        cache.putCompleteRanges(
            first.fetchRanges, weighted(10, tv("a", 12), tv("b", 18)), DEFAULT_CAP));

    // Overlapping sliding window [15, 25): only [20, 25) is missing.
    FetchPlan slide = cache.planFetch(msToUs(15), msToUs(25), false, EMPTY_DELETES, DEFAULT_CAP);
    assertEquals(ImmutableList.of(Range.closedOpen(msToUs(20), msToUs(25))), slide.fetchRanges);
    assertTrue(cache.putCompleteRanges(slide.fetchRanges, weighted(10, tv("c", 22)), DEFAULT_CAP));

    // Cached ranges [10, 20) and [20, 25) should have coalesced to [10, 25).
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(25))),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
    assertTrue(
        cache.planFetch(msToUs(10), msToUs(25), false, EMPTY_DELETES, DEFAULT_CAP).isEmpty());
    assertThat(
        cache.snapshotRange(msToUs(10), msToUs(25), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("a", 12), tv("b", 18), tv("c", 22)));
  }

  @Test
  public void testCoalescingVsMultiRangeFetchAroundCachedMiddle() {
    // Low threshold (100 bytes) to test multi-range vs hull coalescing.
    OrderedListCache<String> cache = new OrderedListCache<>(false, 100_000, 8, 100);

    // Small middle (< 100 bytes): should coalesce into single covering range [0, 30).
    cache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        weighted(20, tv("small", 15)),
        100_000);
    FetchPlan smallMiddlePlan =
        cache.planFetch(msToUs(0), msToUs(30), false, EMPTY_DELETES, 100_000);
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(30))), smallMiddlePlan.fetchRanges);

    // Re-populating coalesced range [0, 30) must NOT duplicate already-cached "small".
    cache.putCompleteRanges(
        smallMiddlePlan.fetchRanges,
        weighted(20, tv("left", 5), tv("small", 15), tv("right", 25)),
        100_000);
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(30), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("left", 5), tv("small", 15), tv("right", 25)));

    // Large middle (>= 100 bytes) in a fresh cache: should issue 2-range fetch [[0, 10), [20, 30)).
    OrderedListCache<String> largeMidCache = new OrderedListCache<>(false, 100_000, 8, 100);
    largeMidCache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        weighted(200, tv("large", 15)),
        100_000);
    FetchPlan largeMiddlePlan =
        largeMidCache.planFetch(msToUs(0), msToUs(30), false, EMPTY_DELETES, 100_000);
    assertEquals(
        ImmutableList.of(
            Range.closedOpen(msToUs(0), msToUs(10)), Range.closedOpen(msToUs(20), msToUs(30))),
        largeMiddlePlan.fetchRanges);
  }

  @Test
  public void testAdaptiveFrontierReadAheadAndBackoff() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);

    // Cold read-only key must NOT extend to MAX.
    FetchPlan readOnlyPlan =
        cache.planFetch(msToUs(0), msToUs(10), false, EMPTY_DELETES, DEFAULT_CAP);
    assertFalse(readOnlyPlan.frontierExtended);
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(10))), readOnlyPlan.fetchRanges);

    // Uncached add triggers frontier read-ahead on next trailing miss (even if query < add ts).
    assertFalse(cache.applyPersistedAdd(msToUs(50), tv("future", 50), 16));
    assertTrue(cache.isSawUncachedAddSinceLastRead());

    // Zero budget suppresses frontier probing.
    FetchPlan disabledPlan = cache.planFetch(msToUs(0), msToUs(20), false, EMPTY_DELETES, 0L);
    assertFalse(disabledPlan.frontierExtended);

    FetchPlan probePlan = cache.planFetch(msToUs(0), msToUs(20), false, EMPTY_DELETES, DEFAULT_CAP);
    assertTrue(probePlan.frontierExtended);
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), WindmillOrderedList.MAX_TS_MICROS)),
        probePlan.fetchRanges);

    // Simulate probe truncation / failure -> backoff suppresses immediate re-probing.
    cache.recordFrontierProbeResult(false);
    FetchPlan backedOffPlan =
        cache.planFetch(msToUs(0), msToUs(20), false, EMPTY_DELETES, DEFAULT_CAP);
    assertFalse(backedOffPlan.frontierExtended);
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(20))), backedOffPlan.fetchRanges);

    // After INITIAL_FRONTIER_PROBE_BACKOFF normal misses, backoff expires and probing re-enables.
    for (int i = 0; i < OrderedListCache.INITIAL_FRONTIER_PROBE_BACKOFF; i++) {
      cache.recordNormalMiss();
    }
    FetchPlan retryPlan = cache.planFetch(msToUs(0), msToUs(20), false, EMPTY_DELETES, DEFAULT_CAP);
    assertTrue(retryPlan.frontierExtended);

    // Successful probe recovers [0, MAX) and clears the uncached-add flag.
    cache.recordFetchResult(
        retryPlan,
        msToUs(0),
        msToUs(20),
        weighted(16, tv("past", 5), tv("future", 50)),
        DEFAULT_CAP);
    assertFalse(cache.isSawUncachedAddSinceLastRead());
    assertTrue(cache.applyPersistedAdd(msToUs(60), tv("newer", 60), 16));
  }

  @Test
  public void
      testFrontierRecoveryClearsStaleFlagOnFullScanAndAvoidsFalseBackoffOnUnrelatedEviction() {
    // Subcase A: non-extended full read [MIN, MAX) clears stale sawUncachedAddSinceLastRead.
    OrderedListCache<String> fullScanCache = new OrderedListCache<>(false);
    assertFalse(fullScanCache.applyPersistedAdd(msToUs(50), tv("x", 50), 16));
    assertTrue(fullScanCache.isSawUncachedAddSinceLastRead());

    FetchPlan fullPlan =
        fullScanCache.planFetch(
            WindmillOrderedList.MIN_TS_MICROS,
            WindmillOrderedList.MAX_TS_MICROS,
            false,
            EMPTY_DELETES,
            DEFAULT_CAP);
    assertFalse(fullPlan.frontierExtended);
    fullScanCache.recordFetchResult(
        fullPlan,
        WindmillOrderedList.MIN_TS_MICROS,
        WindmillOrderedList.MAX_TS_MICROS,
        weighted(16, tv("x", 50)),
        DEFAULT_CAP);
    assertFalse(fullScanCache.isSawUncachedAddSinceLastRead());

    // Subcase B: frontier probe retains [100, MAX) even when an unrelated older interval is evicted
    // to honor maxDisjointIntervals -> must clear sawUncachedAddSinceLastRead (no false backoff!).
    OrderedListCache<String> multiIntervalCache = new OrderedListCache<>(false, 100_000, 2, 64_000);
    multiIntervalCache.applyClearRange(msToUs(0), msToUs(10));
    multiIntervalCache.applyClearRange(msToUs(20), msToUs(30));
    assertFalse(multiIntervalCache.applyPersistedAdd(msToUs(105), tv("f", 105), 16));

    FetchPlan probe =
        multiIntervalCache.planFetch(msToUs(100), msToUs(106), false, EMPTY_DELETES, 100_000);
    assertTrue(probe.frontierExtended);
    multiIntervalCache.recordFetchResult(
        probe, msToUs(100), msToUs(106), weighted(16, tv("f", 105)), 100_000);
    assertFalse(multiIntervalCache.isSawUncachedAddSinceLastRead());
    assertTrue(
        multiIntervalCache
            .getCachedRangesView()
            .encloses(Range.closedOpen(msToUs(100), WindmillOrderedList.MAX_TS_MICROS)));
  }

  @Test
  public void testLeftEdgeTrimmingPreservesFrontierAndDuplicateTimestamps() {
    // BASE(256) + INTERVAL(200) = 456 B fixed. Each 2-elem bucket with 100 B/elem = 120 + 24 + 200
    // = 344 B. Budget 1100 B -> target 825 B (456 + 344 = 800 <= 825 -> fits 1 bucket!).
    OrderedListCache<String> cache = new OrderedListCache<>(true, 1100, 8, 64_000);
    cache.recordReadAccess(msToUs(30), WindmillOrderedList.MAX_TS_MICROS);

    cache.applyPersistedAdd(msToUs(10), tv("a1", 10), 100);
    cache.applyPersistedAdd(msToUs(10), tv("a2", 10), 100);
    cache.applyPersistedAdd(msToUs(20), tv("b1", 20), 100);
    cache.applyPersistedAdd(msToUs(20), tv("b2", 20), 100);
    cache.applyPersistedAdd(msToUs(30), tv("c1", 30), 100);
    cache.applyPersistedAdd(msToUs(30), tv("c2", 30), 100);

    assertTrue(cache.trimToBudget(1100));
    assertTrue(cache.getWeight() <= 1100);

    // Oldest buckets (10, 20) evicted whole; frontier [20ms+1us, MAX) preserved with both c1, c2.
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(20) + 1, WindmillOrderedList.MAX_TS_MICROS)),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
    assertThat(
        cache.snapshotRange(
            WindmillOrderedList.MIN_TS_MICROS,
            WindmillOrderedList.MAX_TS_MICROS,
            EMPTY_DELETES,
            Collections.emptyList()),
        Matchers.contains(tv("c1", 30), tv("c2", 30)));
  }

  @Test
  public void testSentinelBoundsPreserveFrontierWithPostEpochTimestamps() {
    // Realistic 2026 epoch timestamps (~1.77e12 ms) verify that sentinel MIN_TS_MICROS /
    // MAX_TS_MICROS bounds in read() and readRange(null, watermark) do not distort
    // lastAccessAnchorTs negative and invert left-edge trimming!
    long baseMs = 1_770_000_000_000L;

    // Case 1: Full read() [MIN_TS_MICROS, MAX_TS_MICROS) must trim LEFT and keep write frontier.
    // Weight math: base(256) + interval(200) = 456; each single-element bucket = 120 + 250 = 370.
    // 3 buckets = 1566 > 1200 -> trims toward 75% target (900): 2 buckets = 1196 > 900,
    // 1 bucket (c) = 826 <= 900 -> keeps bucket c whole.
    OrderedListCache<String> fullReadCache = new OrderedListCache<>(true, 1200, 8, 64_000);
    fullReadCache.applyPersistedAdd(msToUs(baseMs + 10), tv("a", baseMs + 10), 250);
    fullReadCache.applyPersistedAdd(msToUs(baseMs + 20), tv("b", baseMs + 20), 250);
    fullReadCache.applyPersistedAdd(msToUs(baseMs + 30), tv("c", baseMs + 30), 250);
    fullReadCache.recordReadAccess(
        WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS);

    assertTrue(fullReadCache.trimToBudget(1200));
    assertEquals(
        ImmutableList.of(
            Range.closedOpen(msToUs(baseMs + 20) + 1, WindmillOrderedList.MAX_TS_MICROS)),
        ImmutableList.copyOf(fullReadCache.getCachedRangesView().asRanges()));
    assertThat(
        fullReadCache.snapshotRange(
            WindmillOrderedList.MIN_TS_MICROS,
            WindmillOrderedList.MAX_TS_MICROS,
            EMPTY_DELETES,
            Collections.emptyList()),
        Matchers.contains(tv("c", baseMs + 30)));

    // Case 2: FIFO watermark prefix drain [MIN_TS_MICROS, baseMs + 25) anchors at watermark
    // (baseMs + 25 > mid baseMs + 20) -> trims LEFT (oldest), preserving write frontier!
    OrderedListCache<String> fifoCache = new OrderedListCache<>(true, 1200, 8, 64_000);
    fifoCache.applyPersistedAdd(msToUs(baseMs + 10), tv("a", baseMs + 10), 250);
    fifoCache.applyPersistedAdd(msToUs(baseMs + 20), tv("b", baseMs + 20), 250);
    fifoCache.applyPersistedAdd(msToUs(baseMs + 30), tv("c", baseMs + 30), 250);
    fifoCache.recordReadAccess(WindmillOrderedList.MIN_TS_MICROS, msToUs(baseMs + 25));

    assertTrue(fifoCache.trimToBudget(1200));
    assertEquals(
        ImmutableList.of(
            Range.closedOpen(msToUs(baseMs + 20) + 1, WindmillOrderedList.MAX_TS_MICROS)),
        ImmutableList.copyOf(fifoCache.getCachedRangesView().asRanges()));
  }

  @Test
  public void testRightEdgeTrimmingWhenAnchorIsNearLeftEdge() {
    OrderedListCache<String> cache = new OrderedListCache<>(true, 1100, 8, 64_000);
    cache.applyPersistedAdd(msToUs(10), tv("a1", 10), 100);
    cache.applyPersistedAdd(msToUs(10), tv("a2", 10), 100);
    cache.applyPersistedAdd(msToUs(20), tv("b1", 20), 100);
    cache.applyPersistedAdd(msToUs(20), tv("b2", 20), 100);
    cache.applyPersistedAdd(msToUs(30), tv("c1", 30), 100);
    cache.applyPersistedAdd(msToUs(30), tv("c2", 30), 100);

    // Anchor near left edge [0, 11ms) -> should trim from RIGHT, preserving oldest bucket (10ms).
    cache.recordReadAccess(msToUs(0), msToUs(11));
    assertTrue(cache.trimToBudget(1100));
    assertTrue(cache.getWeight() <= 1100);
    assertEquals(
        ImmutableList.of(Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, msToUs(20))),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
    assertThat(
        cache.snapshotRange(
            WindmillOrderedList.MIN_TS_MICROS,
            WindmillOrderedList.MAX_TS_MICROS,
            EMPTY_DELETES,
            Collections.emptyList()),
        Matchers.contains(tv("a1", 10), tv("a2", 10)));
  }

  @Test
  public void testOversizedColdSingleRangeFastPathPreservesWholeBuckets() {
    // Weight math: base(256) + interval(200) = 456; each 2-element bucket = 120 + 200 + 24 + 200
    // = 544. Total for 3 buckets = 2088 > 1400 -> fast path trims to 75% target (1050):
    // 1 bucket = 1000 <= 1050, 2 buckets = 1544 > 1050 -> keeps bucket 30ms (c1, c2) whole!
    OrderedListCache<String> cache = new OrderedListCache<>(false, 1400, 8, 64_000);
    WeightedList<TimestampedValue<String>> wl =
        weighted(
            200,
            tv("a1", 10),
            tv("a2", 10),
            tv("b1", 20),
            tv("b2", 20),
            tv("c1", 30),
            tv("c2", 30));
    // Anchor at MAX -> left-trim fast path keeps newest bucket (30ms) whole!
    cache.recordReadAccess(msToUs(0), WindmillOrderedList.MAX_TS_MICROS);
    assertFalse(
        cache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(40))), wl, 1400));
    assertTrue(cache.getWeight() <= 1400);
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(40), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("c1", 30), tv("c2", 30)));
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(20) + 1, msToUs(40))),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
  }

  @Test
  public void testPutCompleteRangesWithNonWeightedListWeightedIterable() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    List<TimestampedValue<String>> backing = ImmutableList.of(tv("x", 10), tv("y", 20));
    final class CustomWeightedIterable implements Iterable<TimestampedValue<String>>, Weighted {
      @Override
      public Iterator<TimestampedValue<String>> iterator() {
        return backing.iterator();
      }

      @Override
      public long getWeight() {
        return 41L;
      }
    }

    assertTrue(
        cache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(30))),
            new CustomWeightedIterable(),
            DEFAULT_CAP));
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(30), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("x", 10), tv("y", 20)));
  }

  @Test
  public void testCheckIsEmptyWithPendingDeletesCoveringUncoveredRanges() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    cache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        weighted(10, tv("a", 15)),
        DEFAULT_CAP);

    // Deleting [10, 20) still leaves [MIN, 10) and [20, MAX) unknown -> null.
    RangeSet<Long> partialDeletes = TreeRangeSet.create();
    partialDeletes.add(Range.closedOpen(msToUs(10), msToUs(20)));
    assertNull(cache.checkIsEmpty(false, partialDeletes));

    // Deleting [MIN, 10) U [10, 20) U [20, MAX) covers FULL_RANGE -> Boolean.TRUE.
    RangeSet<Long> fullDeletes = TreeRangeSet.create();
    fullDeletes.add(Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, msToUs(10)));
    fullDeletes.add(Range.closedOpen(msToUs(10), msToUs(20)));
    fullDeletes.add(Range.closedOpen(msToUs(20), WindmillOrderedList.MAX_TS_MICROS));
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, fullDeletes));
  }

  @Test
  public void testMaxDisjointIntervalsEvictsLruNonFrontier() {
    OrderedListCache<String> cache = new OrderedListCache<>(false, 100_000, 3, 64_000);

    cache.applyClearRange(msToUs(0), msToUs(10));
    cache.applyClearRange(msToUs(20), msToUs(30));
    cache.applyClearRange(msToUs(40), msToUs(50));
    cache.applyClearRange(msToUs(60), WindmillOrderedList.MAX_TS_MICROS);

    // Touch [0, 10) so [20, 30) becomes LRU non-frontier.
    cache.recordReadAccess(msToUs(0), msToUs(10));

    assertTrue(cache.trimToBudget(100_000));
    assertEquals(3, cache.getCachedRangesView().asRanges().size());
    assertTrue(cache.getCachedRangesView().encloses(Range.closedOpen(msToUs(0), msToUs(10))));
    assertFalse(cache.getCachedRangesView().intersects(Range.closedOpen(msToUs(20), msToUs(30))));
    assertTrue(cache.getCachedRangesView().encloses(Range.closedOpen(msToUs(40), msToUs(50))));
    assertTrue(
        cache
            .getCachedRangesView()
            .encloses(Range.closedOpen(msToUs(60), WindmillOrderedList.MAX_TS_MICROS)));
  }

  @Test
  public void testSnapshotIsolationAcrossSubsequentMutations() {
    OrderedListCache<String> cache = new OrderedListCache<>(true);
    cache.applyPersistedAdd(msToUs(10), tv("a", 10), 10);
    cache.applyPersistedAdd(msToUs(20), tv("b", 20), 10);

    Iterable<TimestampedValue<String>> snapshot =
        cache.snapshotRange(msToUs(0), msToUs(30), EMPTY_DELETES, Collections.emptyList());

    // Mutate cache aggressively before iterating snapshot.
    cache.applyPersistedAdd(msToUs(10), tv("a_later", 10), 10);
    cache.applyClearRange(msToUs(0), msToUs(30));
    cache.applyPersistedAdd(msToUs(15), tv("c", 15), 10);

    assertThat(snapshot, Matchers.contains(tv("a", 10), tv("b", 20)));
  }

  @Test
  public void testZeroAndTinyBudgetClearsAllStateIncludingFrontierMetadata() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    assertFalse(cache.applyPersistedAdd(msToUs(10), tv("a", 10), 100));
    assertTrue(cache.shouldRetainInCache());
    assertTrue(cache.getWeight() >= OrderedListCache.BASE_CACHE_OVERHEAD_BYTES);

    // Zero budget clears entries, ranges, AND uncached-add frontier metadata.
    assertTrue(cache.trimToBudget(0));
    assertFalse(cache.shouldRetainInCache());
    assertFalse(cache.isSawUncachedAddSinceLastRead());
    assertEquals(0, cache.getWeight());
    assertEquals(0, cache.getCachedElementCount());

    // Budget smaller than MIN_USABLE_CACHE_BYTES clears cleanly to 0 weight.
    cache.applyClearRange(msToUs(0), msToUs(10));
    assertTrue(cache.trimToBudget(OrderedListCache.MIN_USABLE_CACHE_BYTES - 1));
    assertFalse(cache.shouldRetainInCache());
    assertTrue(cache.getCachedRangesView().isEmpty());
    assertEquals(0, cache.getWeight());
  }
}
