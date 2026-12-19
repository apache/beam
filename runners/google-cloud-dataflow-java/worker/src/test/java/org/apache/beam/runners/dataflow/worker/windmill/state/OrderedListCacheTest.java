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
import org.apache.beam.runners.dataflow.worker.windmill.state.OrderedListCache.FetchPlan;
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

  private static long ms(long millis) {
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

    assertTrue(cache.hasCachedState());
    assertEquals(Boolean.TRUE, cache.checkIsEmpty(false, EMPTY_DELETES));
    assertTrue(
        cache
            .planFetch(
                WindmillOrderedList.MIN_TS_MICROS,
                WindmillOrderedList.MAX_TS_MICROS,
                false,
                EMPTY_DELETES)
            .isEmpty());

    assertTrue(cache.applyPersistedAdd(ms(10), tv("a", 10), 16));
    assertTrue(cache.applyPersistedAdd(ms(10), tv("b", 10), 16));
    assertEquals(Boolean.FALSE, cache.checkIsEmpty(false, EMPTY_DELETES));
    assertThat(
        cache.snapshotRange(ms(0), ms(20), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("a", 10), tv("b", 10)));
  }

  @Test
  public void testSlidingWindowDeltaFetchAndCoalescing() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);
    assertNull(cache.checkIsEmpty(false, EMPTY_DELETES));

    FetchPlan first = cache.planFetch(ms(10), ms(20), false, EMPTY_DELETES);
    assertEquals(ImmutableList.of(Range.closedOpen(ms(10), ms(20))), first.fetchRanges);
    assertFalse(first.frontierExtended);

    assertTrue(
        cache.putCompleteRanges(
            first.fetchRanges,
            weighted(10, tv("a", 12), tv("b", 18)),
            OrderedListCache.DEFAULT_MAX_CACHED_BYTES));

    // Overlapping sliding window [15, 25): only [20, 25) is missing.
    FetchPlan slide = cache.planFetch(ms(15), ms(25), false, EMPTY_DELETES);
    assertEquals(ImmutableList.of(Range.closedOpen(ms(20), ms(25))), slide.fetchRanges);
    assertTrue(
        cache.putCompleteRanges(
            slide.fetchRanges,
            weighted(10, tv("c", 22)),
            OrderedListCache.DEFAULT_MAX_CACHED_BYTES));

    // Cached ranges [10, 20) and [20, 25) should have coalesced to [10, 25).
    assertEquals(
        ImmutableList.of(Range.closedOpen(ms(10), ms(25))),
        ImmutableList.copyOf(cache.getCachedRangesView().asRanges()));
    assertTrue(cache.planFetch(ms(10), ms(25), false, EMPTY_DELETES).isEmpty());
    assertThat(
        cache.snapshotRange(ms(10), ms(25), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("a", 12), tv("b", 18), tv("c", 22)));
  }

  @Test
  public void testCoalescingVsMultiRangeFetchAroundCachedMiddle() {
    // Low threshold (100 bytes) to test multi-range vs hull coalescing.
    OrderedListCache<String> cache = new OrderedListCache<>(false, 100_000, 8, 100);

    // Small middle (< 100 bytes): should coalesce into single covering range [0, 30).
    cache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(ms(10), ms(20))), weighted(20, tv("small", 15)), 100_000);
    FetchPlan smallMiddlePlan = cache.planFetch(ms(0), ms(30), false, EMPTY_DELETES);
    assertEquals(ImmutableList.of(Range.closedOpen(ms(0), ms(30))), smallMiddlePlan.fetchRanges);

    // Re-populating coalesced range [0, 30) must NOT duplicate already-cached "small".
    cache.putCompleteRanges(
        smallMiddlePlan.fetchRanges,
        weighted(20, tv("left", 5), tv("small", 15), tv("right", 25)),
        100_000);
    assertThat(
        cache.snapshotRange(ms(0), ms(30), EMPTY_DELETES, Collections.emptyList()),
        Matchers.contains(tv("left", 5), tv("small", 15), tv("right", 25)));

    // Large middle (>= 100 bytes) in a fresh cache: should issue 2-range fetch [[0, 10), [20, 30)).
    OrderedListCache<String> largeMidCache = new OrderedListCache<>(false, 100_000, 8, 100);
    largeMidCache.putCompleteRanges(
        ImmutableList.of(Range.closedOpen(ms(10), ms(20))),
        weighted(200, tv("large", 15)),
        100_000);
    FetchPlan largeMiddlePlan = largeMidCache.planFetch(ms(0), ms(30), false, EMPTY_DELETES);
    assertEquals(
        ImmutableList.of(Range.closedOpen(ms(0), ms(10)), Range.closedOpen(ms(20), ms(30))),
        largeMiddlePlan.fetchRanges);
  }

  @Test
  public void testAdaptiveFrontierReadAheadAndBackoff() {
    OrderedListCache<String> cache = new OrderedListCache<>(false);

    // Cold read-only key must NOT extend to MAX.
    FetchPlan readOnlyPlan = cache.planFetch(ms(0), ms(10), false, EMPTY_DELETES);
    assertFalse(readOnlyPlan.frontierExtended);
    assertEquals(ImmutableList.of(Range.closedOpen(ms(0), ms(10))), readOnlyPlan.fetchRanges);

    // Uncached add triggers frontier read-ahead on next trailing miss (even if query < add ts).
    assertFalse(cache.applyPersistedAdd(ms(50), tv("future", 50), 16));
    assertTrue(cache.isSawUncachedAddSinceLastRead());

    FetchPlan probePlan = cache.planFetch(ms(0), ms(20), false, EMPTY_DELETES);
    assertTrue(probePlan.frontierExtended);
    assertEquals(
        ImmutableList.of(Range.closedOpen(ms(0), WindmillOrderedList.MAX_TS_MICROS)),
        probePlan.fetchRanges);

    // Simulate probe truncation / failure -> backoff suppresses immediate re-probing.
    cache.recordFrontierProbeResult(false);
    FetchPlan backedOffPlan = cache.planFetch(ms(0), ms(20), false, EMPTY_DELETES);
    assertFalse(backedOffPlan.frontierExtended);
    assertEquals(ImmutableList.of(Range.closedOpen(ms(0), ms(20))), backedOffPlan.fetchRanges);

    // After 8 normal misses, backoff expires and frontier probing re-enables.
    for (int i = 0; i < 8; i++) {
      cache.recordNormalMiss();
    }
    FetchPlan retryPlan = cache.planFetch(ms(0), ms(20), false, EMPTY_DELETES);
    assertTrue(retryPlan.frontierExtended);

    // Successful probe recovers [0, MAX) and clears the uncached-add flag.
    assertTrue(
        cache.putCompleteRanges(
            retryPlan.fetchRanges,
            weighted(16, tv("past", 5), tv("future", 50)),
            OrderedListCache.DEFAULT_MAX_CACHED_BYTES));
    cache.recordFrontierProbeResult(true);
    assertFalse(cache.isSawUncachedAddSinceLastRead());
    assertTrue(cache.applyPersistedAdd(ms(60), tv("newer", 60), 16));
  }

  @Test
  public void testLeftEdgeTrimmingPreservesFrontierAndDuplicateTimestamps() {
    // Each timestamp bucket with 2 elements of weight 100 costs: 200 + 64 + 32 = 296 bytes.
    // 1 interval overhead = 64 bytes. Budget 700 bytes -> target 525 bytes (fits ~1 bucket).
    OrderedListCache<String> cache = new OrderedListCache<>(true, 700, 8, 64_000);
    cache.recordReadAccess(ms(30), WindmillOrderedList.MAX_TS_MICROS);

    cache.applyPersistedAdd(ms(10), tv("a1", 10), 100);
    cache.applyPersistedAdd(ms(10), tv("a2", 10), 100);
    cache.applyPersistedAdd(ms(20), tv("b1", 20), 100);
    cache.applyPersistedAdd(ms(20), tv("b2", 20), 100);
    cache.applyPersistedAdd(ms(30), tv("c1", 30), 100);
    cache.applyPersistedAdd(ms(30), tv("c2", 30), 100);

    assertTrue(cache.trimToBudget(700));
    assertTrue(cache.getWeight() <= 700);

    // Oldest buckets (10, 20) evicted whole; frontier [20ms+1us, MAX) preserved with both c1, c2.
    assertEquals(
        ImmutableList.of(Range.closedOpen(ms(20) + 1, WindmillOrderedList.MAX_TS_MICROS)),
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
  public void testRightEdgeTrimmingWhenAnchorIsNearLeftEdge() {
    OrderedListCache<String> cache = new OrderedListCache<>(true, 700, 8, 64_000);
    cache.applyPersistedAdd(ms(10), tv("a1", 10), 100);
    cache.applyPersistedAdd(ms(10), tv("a2", 10), 100);
    cache.applyPersistedAdd(ms(20), tv("b1", 20), 100);
    cache.applyPersistedAdd(ms(20), tv("b2", 20), 100);
    cache.applyPersistedAdd(ms(30), tv("c1", 30), 100);
    cache.applyPersistedAdd(ms(30), tv("c2", 30), 100);

    // Anchor near left edge [0, 11ms) -> should trim from RIGHT, preserving oldest bucket (10ms).
    cache.recordReadAccess(ms(0), ms(11));
    assertTrue(cache.trimToBudget(700));
    assertTrue(cache.getWeight() <= 700);
    assertEquals(
        ImmutableList.of(Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, ms(20))),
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
  public void testMaxDisjointIntervalsEvictsLruNonFrontier() {
    OrderedListCache<String> cache = new OrderedListCache<>(false, 100_000, 3, 64_000);

    cache.applyClearRange(ms(0), ms(10));
    cache.applyClearRange(ms(20), ms(30));
    cache.applyClearRange(ms(40), ms(50));
    cache.applyClearRange(ms(60), WindmillOrderedList.MAX_TS_MICROS);

    // Touch [0, 10) so [20, 30) becomes LRU non-frontier.
    cache.recordReadAccess(ms(0), ms(10));

    assertTrue(cache.trimToBudget(100_000));
    assertEquals(3, cache.getCachedRangesView().asRanges().size());
    assertTrue(cache.getCachedRangesView().encloses(Range.closedOpen(ms(0), ms(10))));
    assertFalse(cache.getCachedRangesView().intersects(Range.closedOpen(ms(20), ms(30))));
    assertTrue(cache.getCachedRangesView().encloses(Range.closedOpen(ms(40), ms(50))));
    assertTrue(
        cache
            .getCachedRangesView()
            .encloses(Range.closedOpen(ms(60), WindmillOrderedList.MAX_TS_MICROS)));
  }

  @Test
  public void testSnapshotIsolationAcrossSubsequentMutations() {
    OrderedListCache<String> cache = new OrderedListCache<>(true);
    cache.applyPersistedAdd(ms(10), tv("a", 10), 10);
    cache.applyPersistedAdd(ms(20), tv("b", 20), 10);

    Iterable<TimestampedValue<String>> snapshot =
        cache.snapshotRange(ms(0), ms(30), EMPTY_DELETES, Collections.emptyList());

    // Mutate cache aggressively before iterating snapshot.
    cache.applyPersistedAdd(ms(10), tv("a_later", 10), 10);
    cache.applyClearRange(ms(0), ms(30));
    cache.applyPersistedAdd(ms(15), tv("c", 15), 10);

    assertThat(snapshot, Matchers.contains(tv("a", 10), tv("b", 20)));
  }

  @Test
  public void testZeroAndTinyBudgetClearsCleanly() {
    OrderedListCache<String> cache = new OrderedListCache<>(true);
    cache.applyPersistedAdd(ms(10), tv("a", 10), 100);
    assertTrue(cache.trimToBudget(0));
    assertFalse(cache.hasCachedState());
    assertEquals(0, cache.getWeight());
    assertEquals(0, cache.getCachedElementCount());

    cache.applyClearRange(ms(0), ms(10));
    assertTrue(cache.trimToBudget(10)); // Smaller than INTERVAL_OVERHEAD_BYTES (64)
    assertTrue(cache.getCachedRangesView().isEmpty());
    assertEquals(0, cache.getWeight());
  }
}
