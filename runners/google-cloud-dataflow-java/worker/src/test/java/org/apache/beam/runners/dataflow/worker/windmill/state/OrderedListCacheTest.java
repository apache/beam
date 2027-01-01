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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import java.util.AbstractList;
import java.util.ArrayList;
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
    assertEquals(
        OrderedListCache.BASE_CACHE_OVERHEAD_BYTES
            + OrderedListCache.INTERVAL_OVERHEAD_BYTES
            + 2L * OrderedListCache.BUCKET_OVERHEAD_BYTES
            + 41L,
        cache.getWeight());
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(30), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("x", 10), tv("y", 20)));

    // Re-passing a WeightedList after clearElementWeights() uses aggregate weight distribution.
    WeightedList<TimestampedValue<String>> clearedWeights = weighted(30, tv("p", 40), tv("q", 50));
    clearedWeights.clearElementWeights();
    assertFalse(clearedWeights.hasElementWeights());
    OrderedListCache<String> fallbackCache = new OrderedListCache<>(false);
    assertTrue(
        fallbackCache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(30), msToUs(60))),
            clearedWeights,
            DEFAULT_CAP));
    assertEquals(
        OrderedListCache.BASE_CACHE_OVERHEAD_BYTES
            + OrderedListCache.INTERVAL_OVERHEAD_BYTES
            + 2L * OrderedListCache.BUCKET_OVERHEAD_BYTES
            + 60L,
        fallbackCache.getWeight());
    assertThat(
        fallbackCache.snapshotRange(msToUs(30), msToUs(60), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("p", 40), tv("q", 50)));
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

  @Test
  public void testPutCompleteRangesBelowMinUsableCapClearsExistingCache() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    cache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(20))),
        weighted(100, tv("a", 10)),
        DEFAULT_CAP);
    assertTrue(cache.getWeight() > OrderedListCache.MIN_USABLE_CACHE_BYTES);
    assertEquals(1, cache.getCachedElementCount());

    WeightedList<TimestampedValue<String>> incoming = weighted(100, tv("b", 30));
    assertFalse(
        cache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(20), msToUs(40))),
            incoming,
            OrderedListCache.MIN_USABLE_CACHE_BYTES - 1));
    assertFalse(incoming.hasElementWeights());
    assertFalse(cache.shouldRetainInCache());
    assertTrue(cache.getCachedRangesView().isEmpty());
    assertEquals(0, cache.getCachedElementCount());
    assertEquals(0L, cache.getWeight());
  }

  @Test
  public void testOneToTwoIntervalTransitionEvictsStaleHigherTimestampInterval() {
    // Regression: when transitioning from 1 interval [20, 30) to 2 intervals by inserting a
    // lower-timestamp interval [0, 10), [20, 30) must be strictly older than [0, 10) so
    // selectVictimInterval evicts [20, 30) instead of thrashing [0, 10).
    // Budget 1100 (75% hysteresis target = 825) fits 1 interval + 1 bucket (456 + 320 = 776 <= 825)
    // but not 2 intervals + 2 buckets (256 + 400 + 640 = 1296 > 1100).
    OrderedListCache<String> cache = new OrderedListCache<>(false, 1100, 8, 64_000);
    assertTrue(
        cache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(20), msToUs(30))),
            weighted(200, tv("old", 25)),
            1100));

    assertTrue(
        cache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(10))),
            weighted(200, tv("new", 5)),
            1100));

    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(10))),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(40), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("new", 5)));
  }

  @Test
  public void testColdBoundedEpochPrefixReadClampsAnchorAndTrimsLeft() {
    // Regression: cold bounded [Instant.EPOCH (0), now) read with 2026 entries in [now-30ms, now)
    // must clamp lastAccessAnchorTs against observed entry bounds instead of using midpoint(0, now)
    // (~1998) and inverting trim direction to evict the newest entries.
    long nowMs = 1_770_000_000_000L;

    // Subcase A: oversized cold single-range fast path.
    OrderedListCache<String> oversizedCache = new OrderedListCache<>(false, 1400, 8, 64_000);
    FetchPlan oversizedPlan =
        oversizedCache.planFetch(0L, msToUs(nowMs), false, EMPTY_DELETES, 1400);
    WeightedList<TimestampedValue<String>> wl =
        weighted(
            200,
            tv("a1", nowMs - 30),
            tv("a2", nowMs - 30),
            tv("b1", nowMs - 20),
            tv("b2", nowMs - 20),
            tv("c1", nowMs - 10),
            tv("c2", nowMs - 10));
    oversizedCache.recordFetchResult(oversizedPlan, 0L, msToUs(nowMs), wl, 1400);
    assertThat(
        oversizedCache.snapshotRange(0L, msToUs(nowMs), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("c1", nowMs - 10), tv("c2", nowMs - 10)));

    // Subcase B: cold fetch fits under initial cap, then subsequent cap drop triggers trimToBudget
    // without another read -> must still trim LEFT (not right via stale 1998 anchor).
    OrderedListCache<String> fitThenTrimCache = new OrderedListCache<>(false, 4096, 8, 64_000);
    FetchPlan fitPlan = fitThenTrimCache.planFetch(0L, msToUs(nowMs), false, EMPTY_DELETES, 4096);
    fitThenTrimCache.recordFetchResult(
        fitPlan,
        0L,
        msToUs(nowMs),
        weighted(250, tv("a", nowMs - 30), tv("b", nowMs - 20), tv("c", nowMs - 10)),
        4096);
    assertTrue(fitThenTrimCache.trimToBudget(1200));
    assertThat(
        fitThenTrimCache.snapshotRange(0L, msToUs(nowMs), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("c", nowMs - 10)));
  }

  @Test
  public void testCheckIsEmptyHandlesClosedUpperBoundsAndUnboundedPendingDeletes() {
    OrderedListCache<String> cache = new OrderedListCache<>(true);
    cache.applyPersistedAdd(msToUs(10), tv("a", 10), 16);
    cache.applyPersistedAdd(msToUs(20), tv("b", 20), 16);

    // Closed upper bound covering only 10ms must advance past 10ms (no infinite loop) to find 20ms.
    RangeSet<Long> closedFirst = TreeRangeSet.create();
    closedFirst.add(Range.closed(msToUs(5), msToUs(10)));
    assertEquals(Boolean.FALSE, cache.checkIsEmpty(false, closedFirst));

    // Singleton deletes covering both exact timestamps must report empty.
    RangeSet<Long> singletons = TreeRangeSet.create();
    singletons.add(Range.singleton(msToUs(10)));
    singletons.add(Range.singleton(msToUs(20)));
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, singletons));

    // Unbounded-above delete Range.atLeast(10ms) must terminate cleanly and report empty.
    RangeSet<Long> unboundedAbove = TreeRangeSet.create();
    unboundedAbove.add(Range.atLeast(msToUs(10)));
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, unboundedAbove));

    // Range.all() must terminate cleanly and report empty.
    RangeSet<Long> deleteAll = TreeRangeSet.create();
    deleteAll.add(Range.all());
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, deleteAll));
  }

  @Test
  public void testSnapshotRangeResizesBeyondInitialCapacityAndFiltersDeletesAndExcludes() {
    OrderedListCache<String> cache = new OrderedListCache<>(true);
    List<TimestampedValue<String>> expected = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      cache.applyPersistedAdd(msToUs(i), tv("v" + i, i), 10);
      expected.add(tv("v" + i, i));
    }

    // More than INITIAL_CAPACITY (16) buckets exercises BucketSnapshotIterable array resizing.
    assertEquals(
        expected,
        ImmutableList.copyOf(
            cache.snapshotRange(msToUs(0), msToUs(25), EMPTY_DELETES, Collections.emptyList())));

    // Filter out [5, 10) via pendingDeletes and [15, 20) via excludedRanges.
    RangeSet<Long> deletes = TreeRangeSet.create();
    deletes.add(Range.closedOpen(msToUs(5), msToUs(10)));
    List<Range<Long>> excluded = ImmutableList.of(Range.closedOpen(msToUs(15), msToUs(20)));
    List<TimestampedValue<String>> filteredExpected = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      if ((i >= 5 && i < 10) || (i >= 15 && i < 20)) {
        continue;
      }
      filteredExpected.add(tv("v" + i, i));
    }
    assertEquals(
        filteredExpected,
        ImmutableList.copyOf(cache.snapshotRange(msToUs(0), msToUs(25), deletes, excluded)));
  }

  @Test
  public void testOversizedColdSingleRangeRightTrimUnsortedFallbackAndOutOfRange() {
    // Subcase A: right-trim fast path (insertOldestGroupsWithinBudget) when anchor is near left.
    OrderedListCache<String> rightTrimCache = new OrderedListCache<>(false, 1400, 8, 64_000);
    rightTrimCache.recordReadAccess(msToUs(0), msToUs(11));
    assertFalse(
        rightTrimCache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(40))),
            weighted(
                200,
                tv("a1", 10),
                tv("a2", 10),
                tv("b1", 20),
                tv("b2", 20),
                tv("c1", 30),
                tv("c2", 30)),
            1400));
    assertThat(
        rightTrimCache.snapshotRange(msToUs(0), msToUs(40), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("a1", 10), tv("a2", 10)));
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(20))),
        ImmutableList.copyOf(rightTrimCache.getCachedRangesView().asRanges()));

    // Subcase B: unsorted input falls back to general TreeMap path and still trims correctly.
    OrderedListCache<String> unsortedCache = new OrderedListCache<>(false, 1400, 8, 64_000);
    unsortedCache.recordReadAccess(msToUs(0), WindmillOrderedList.MAX_TS_MICROS);
    assertFalse(
        unsortedCache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(40))),
            weighted(
                200,
                tv("c1", 30),
                tv("a1", 10),
                tv("b1", 20),
                tv("c2", 30),
                tv("b2", 20),
                tv("a2", 10)),
            1400));
    assertThat(
        unsortedCache.snapshotRange(msToUs(0), msToUs(40), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("c1", 30), tv("c2", 30)));

    // Subcase C: out-of-range elements push total weight > budget, but in-range weight fits ->
    // must retain full range without trimming in-range entry.
    OrderedListCache<String> outOfRangeCache = new OrderedListCache<>(false, 1000, 8, 64_000);
    assertTrue(
        outOfRangeCache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
            weighted(400, tv("before", 5), tv("inside", 15), tv("after", 25)),
            1000));
    assertThat(
        outOfRangeCache.snapshotRange(
            msToUs(0), msToUs(30), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("inside", 15)));
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        ImmutableList.copyOf(outOfRangeCache.getCachedRangesView().asRanges()));

    // Subcase D: all elements out-of-range -> records empty coverage range cleanly.
    OrderedListCache<String> allOutCache = new OrderedListCache<>(false, 1000, 8, 64_000);
    assertTrue(
        allOutCache.putCompleteRanges(
            ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
            weighted(600, tv("before", 5), tv("after", 25)),
            1000));
    assertEquals(0, allOutCache.getCachedElementCount());
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        ImmutableList.copyOf(allOutCache.getCachedRangesView().asRanges()));
  }

  @Test
  public void testApplyClearHullCoalescingAboveMaxGapsAndNonWeightedBackoff() {
    // 1. applyClear() wipes entries & frontier metadata and restores FULL_RANGE.
    OrderedListCache<String> cache = new OrderedListCache<>(false, 100_000, 16, 10);
    cache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        weighted(50, tv("x", 15)),
        100_000);
    assertFalse(cache.applyPersistedAdd(msToUs(50), tv("y", 50), 50));
    assertTrue(cache.isSawUncachedAddSinceLastRead());

    cache.applyClear();
    assertEquals(0, cache.getCachedElementCount());
    assertFalse(cache.isSawUncachedAddSinceLastRead());
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, EMPTY_DELETES));
    assertEquals(
        ImmutableList.of(OrderedListCache.FULL_RANGE),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));

    // 2. More than MAX_MULTI_RANGE_GAPS (4) gaps must coalesce into a single covering hull even
    // when cached middle bytes exceed minCachedMiddleBytesForMultiRange.
    OrderedListCache<String> manyGapsCache = new OrderedListCache<>(false, 100_000, 16, 10);
    for (int i = 0; i < 4; i++) {
      long start = (i * 2 + 1) * 10L;
      manyGapsCache.putCompleteRanges(
          ImmutableList.of(Range.closedOpen(msToUs(start), msToUs(start + 10))),
          weighted(100, tv("m" + i, start + 5)),
          100_000);
    }
    // Query [0, 90) leaves 5 gaps: [0,10), [20,30), [40,50), [60,70), [80,90) > 4 -> coalesced!
    FetchPlan hullPlan =
        manyGapsCache.planFetch(msToUs(0), msToUs(90), false, EMPTY_DELETES, 100_000);
    assertEquals(ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(90))), hullPlan.fetchRanges);

    // 3. recordFetchResult with a non-Weighted (multi-page) Iterable triggers frontier backoff.
    OrderedListCache<String> multiPageCache = new OrderedListCache<>(false);
    assertFalse(multiPageCache.applyPersistedAdd(msToUs(50), tv("f", 50), 16));
    FetchPlan probe =
        multiPageCache.planFetch(msToUs(0), msToUs(20), false, EMPTY_DELETES, DEFAULT_CAP);
    assertTrue(probe.frontierExtended);
    multiPageCache.recordFetchResult(
        probe, msToUs(0), msToUs(20), ImmutableList.of(tv("a", 5), tv("f", 50)), DEFAULT_CAP);
    // Backoff must now suppress frontier extension on the next miss.
    FetchPlan afterBackoff =
        multiPageCache.planFetch(msToUs(0), msToUs(20), false, EMPTY_DELETES, DEFAULT_CAP);
    assertFalse(afterBackoff.frontierExtended);
  }

  @Test
  public void testPutCompleteRangesPreservesInvariantsOnMidIterationException() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    cache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        weighted(20, tv("existing", 15)),
        DEFAULT_CAP);

    // Case 1: non-List Weighted Iterable throws during iteration -> cache remains completely
    // intact.
    final class FailingIterable implements Iterable<TimestampedValue<String>>, Weighted {
      @Override
      public Iterator<TimestampedValue<String>> iterator() {
        return new Iterator<TimestampedValue<String>>() {
          private int idx = 0;

          @Override
          public boolean hasNext() {
            return true;
          }

          @Override
          public TimestampedValue<String> next() {
            if (idx++ == 0) {
              return tv("first", 5);
            }
            throw new IllegalStateException("boom during iteration");
          }
        };
      }

      @Override
      public long getWeight() {
        return 40L;
      }
    }
    assertThrows(
        IllegalStateException.class,
        () ->
            cache.putCompleteRanges(
                ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(30))),
                new FailingIterable(),
                DEFAULT_CAP));
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(10), msToUs(20))),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
    assertThat(
        cache.snapshotRange(msToUs(0), msToUs(30), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("existing", 15)));

    // Case 2: Weighted List throws mid-get() -> overlapping coverage and partial entries are both
    // cleaned up so no silent empty cache hits or orphaned entries remain.
    final class FailingWeightedList extends AbstractList<TimestampedValue<String>>
        implements Weighted {
      @Override
      public TimestampedValue<String> get(int index) {
        if (index == 0) {
          return tv("partial", 5);
        }
        throw new IllegalStateException("boom during list get");
      }

      @Override
      public int size() {
        return 2;
      }

      @Override
      public long getWeight() {
        return 40L;
      }
    }
    assertThrows(
        IllegalStateException.class,
        () ->
            cache.putCompleteRanges(
                ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(30))),
                new FailingWeightedList(),
                DEFAULT_CAP));
    assertTrue(cache.getCachedRangesView().isEmpty());
    assertEquals(0, cache.getCachedElementCount());
  }

  @Test
  public void testPlanFetchClearedPendingDeletesCanonicalizationTailDeleteAndCapEnforcement() {
    // 1. cleared == true always yields FetchPlan.EMPTY.
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    assertTrue(cache.planFetch(msToUs(0), msToUs(30), true, EMPTY_DELETES, DEFAULT_CAP).isEmpty());

    // 2. Closed/singleton pendingDeletes are canonicalized to half-open [start, limit) ranges
    // (and discretely empty (k, k+1) gaps are skipped).
    RangeSet<Long> closedDeletes = TreeRangeSet.create();
    closedDeletes.add(Range.closed(msToUs(0), msToUs(10)));
    FetchPlan afterClosed =
        cache.planFetch(msToUs(0), msToUs(30), false, closedDeletes, DEFAULT_CAP);
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(10) + 1L, msToUs(30))), afterClosed.fetchRanges);

    RangeSet<Long> singletonDelete = TreeRangeSet.create();
    singletonDelete.add(Range.singleton(msToUs(10)));
    FetchPlan singlePointQuery =
        cache.planFetch(msToUs(10), msToUs(10) + 1L, false, singletonDelete, DEFAULT_CAP);
    assertTrue(singlePointQuery.isEmpty());

    // 3. Trailing pendingDeletes covering [t_cutoff, MAX_TS_MICROS) suppresses frontier extension
    // even when sawUncachedAddSinceLastRead is true.
    assertFalse(cache.applyPersistedAdd(msToUs(50), tv("future", 50), 16));
    assertTrue(cache.isSawUncachedAddSinceLastRead());
    RangeSet<Long> tailDeletes = TreeRangeSet.create();
    tailDeletes.add(Range.closedOpen(msToUs(20), WindmillOrderedList.MAX_TS_MICROS));
    FetchPlan tailDeletedPlan =
        cache.planFetch(msToUs(0), msToUs(30), false, tailDeletes, DEFAULT_CAP);
    assertFalse(tailDeletedPlan.frontierExtended);
    assertEquals(
        ImmutableList.of(Range.closedOpen(msToUs(0), msToUs(20))), tailDeletedPlan.fetchRanges);

    // 4. applyClearRange(..., MAX_TS_MICROS) resets frontier probe metadata even when start > MIN.
    cache.applyClearRange(msToUs(20), WindmillOrderedList.MAX_TS_MICROS);
    assertFalse(cache.isSawUncachedAddSinceLastRead());

    // 5. Constructor maxCachedBytes cap is enforced even when caller passes a larger
    // effectiveMaxBytes, and negative elemWeight is clamped to 0.
    OrderedListCache<String> cappedCache = new OrderedListCache<>(true, 1100, 8, 64_000);
    cappedCache.applyPersistedAdd(msToUs(10), tv("neg", 10), -500);
    assertEquals(
        OrderedListCache.BASE_CACHE_OVERHEAD_BYTES
            + OrderedListCache.INTERVAL_OVERHEAD_BYTES
            + OrderedListCache.BUCKET_OVERHEAD_BYTES,
        cappedCache.getWeight());
    cappedCache.applyPersistedAdd(msToUs(20), tv("b", 20), 400);
    cappedCache.applyPersistedAdd(msToUs(30), tv("c", 30), 400);
    assertTrue(cappedCache.trimToBudget(DEFAULT_CAP));
    assertTrue(cappedCache.getWeight() <= 1100);
  }
}
