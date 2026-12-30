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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillState.ReadIndication;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for {@link TieredCacheBonusTuner}, driven directly with synthetic traffic and a
 * synthetic clock.
 *
 * <p>Unless a test is about sampling, every node it reports holds at least one {@link
 * TieredCacheBonusTuner#sampleUnit() sample unit}, so that the shadows track it exactly and its
 * misses are counted unscaled.
 *
 * <p>The tests of how the bonus is chosen run whole workloads through a small model of the cache
 * ({@code ModelCache}), which evicts with the bonus the tuner asks for and reports to the tuner as
 * the cache does, in particular what it evicts and when it had to fetch state that it no longer
 * held.
 */
@RunWith(JUnit4.class)
public class TieredCacheBonusTunerTest {
  @Rule public transient Timeout globalTimeout = Timeout.seconds(120);

  private static final long[] LEVELS = TieredCacheBonusTuner.BONUS_LEVELS;
  private static final int TOP = LEVELS.length - 1;
  private static final long INTERVAL_NANOS = TieredCacheBonusTuner.STEP_INTERVAL_NANOS;
  private static final int MIN_WORK_ITEMS = TieredCacheBonusTuner.MIN_SAMPLED_WORK_ITEMS;

  private static final ReadIndication NOT_READ = ReadIndication.NOT_READ;
  private static final ReadIndication UNTRACKED = ReadIndication.UNTRACKED;
  private static final ReadIndication READ = ReadIndication.READ;
  private static final ReadIndication READ_FETCHED = ReadIndication.READ_FETCHED;

  /** A budget small enough to reason about every node a shadow holds. */
  private static final long SMALL_BUDGET = 1L << 20;

  /** A budget whose shadows hold a few hundred sample units, for whole workloads. */
  private static final long WORKLOAD_BUDGET = 64L << 20;

  private static final double EXACT = 1e-6;

  /** A tuner with a synthetic clock, and helpers that size nodes in sample units. */
  private static final class Harness {
    final TieredCacheBonusTuner tuner;
    final long smallProtectBytes;
    final long unit;
    // Sample units of budget, which is also the most unit-sized nodes a shadow can hold.
    final long budgetUnits;
    private long nowNanos = 12_345L;
    private long nextWindow = 1L;

    Harness(long maxWeight, long smallProtectBytes) {
      tuner = new TieredCacheBonusTuner(maxWeight, smallProtectBytes);
      this.smallProtectBytes = smallProtectBytes;
      unit = tuner.sampleUnit();
      budgetUnits = maxWeight / unit;
      // The first call only starts the tuner's clock.
      tuner.maybeStep(nowNanos);
    }

    /** Returns the identity of a window that has not been used before. */
    long newWindow() {
      return TieredCachePolicy.mix64(nextWindow++);
    }

    long[] newWindows(int count) {
      long[] windows = new long[count];
      for (int i = 0; i < count; i++) {
        windows[i] = newWindow();
      }
      return windows;
    }

    void group(long window, long units, ReadIndication read) {
      tuner.accessGroup(window, units * unit, units * unit, read, false);
    }

    void large(long window, long units, ReadIndication read) {
      tuner.accessLarge(window, 0, units * unit, read, false);
    }

    /** Runs one work item that writes a new unit-sized large cell, without reading anything. */
    void writeNewLarge() {
      tuner.beginWorkItem();
      large(newWindow(), 1L, NOT_READ);
    }

    /** Writes as many new unit-sized large cells as it takes to push everything older out. */
    void flush() {
      for (long i = 0; i < budgetUnits; i++) {
        writeNewLarge();
      }
    }

    /** Lets one step interval pass and has the tuner re-evaluate the bonus. */
    void endInterval() {
      nowNanos += INTERVAL_NANOS;
      tuner.maybeStep(nowNanos);
    }

    int level() {
      long bonus = tuner.bonusBytes();
      for (int i = 0; i < LEVELS.length; i++) {
        if (LEVELS[i] == bonus) {
          return i;
        }
      }
      throw new AssertionError("Bonus " + bonus + " is not one of the candidate levels");
    }

    /** Asserts the fetch rounds and bytes that every shadow has counted so far. */
    void assertFetched(double rounds, double units) {
      for (int k = 0; k < LEVELS.length; k++) {
        assertEquals("rounds of shadow " + k, rounds, tuner.shadowRounds(k), EXACT);
        assertEquals("bytes of shadow " + k, units * unit, tuner.shadowBytes(k), EXACT * unit);
      }
    }
  }

  private static double[] multipliers(long bonusBytes) {
    double[] multipliers = new double[TieredCachePolicy.LIST_COUNT];
    TieredCachePolicy.fillMultipliers(bonusBytes, multipliers);
    return multipliers;
  }

  /** Returns the number that the tuner's description gives under {@code name}. */
  private static long describedNumber(TieredCacheBonusTuner tuner, String name) {
    String described = tuner.describe();
    Matcher matcher = Pattern.compile(" " + name + "=(\\d+)").matcher(described);
    assertTrue(described, matcher.find());
    return Long.parseLong(matcher.group(1));
  }

  /** Returns how many work items the tuner says the cache itself had to fetch in. */
  private static long fetchedWorkItems(TieredCacheBonusTuner tuner) {
    return describedNumber(tuner, "fetchedWorkItems");
  }

  /**
   * Returns the fetch rounds that the plain-LRU shadow counted on state that the cache itself still
   * held and did not have to fetch.
   */
  private static long unconfirmedRounds(TieredCacheBonusTuner tuner) {
    return describedNumber(tuner, "unconfirmedRounds");
  }

  // ---------------------------------------------------------------------------------------------
  // Starting point and sampling.
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testStartsAtPlainLru() {
    // The first candidate is the plain-LRU baseline, and candidates only grow from there.
    assertEquals(0L, LEVELS[0]);
    for (int k = 1; k < LEVELS.length; k++) {
      assertTrue(LEVELS[k] > LEVELS[k - 1]);
    }

    for (long maxWeight : new long[] {1L, 4_096L, SMALL_BUDGET, WORKLOAD_BUDGET, 1L << 40}) {
      TieredCacheBonusTuner tuner = new TieredCacheBonusTuner(maxWeight, maxWeight / 20L);
      assertEquals(0L, tuner.bonusBytes());
      assertTrue(tuner.sampleUnit() >= 1L);
      assertTrue(tuner.sampleUnit() <= maxWeight);
      for (int k = 0; k < LEVELS.length; k++) {
        assertEquals(0.0, tuner.shadowRounds(k), 0.0);
        assertEquals(0.0, tuner.shadowBytes(k), 0.0);
        assertEquals(0, tuner.shadowNodeCount(k));
        assertEquals(0, tuner.shadowLiveNodeCount(k));
      }
      String described = tuner.describe();
      assertTrue(described, described.startsWith("bonusBytes=0 stepsUp=0 stepsDown=0 "));
    }
  }

  @Test
  public void testStaysAtPlainLruWithoutTraffic() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    for (int i = 0; i < 20; i++) {
      h.endInterval();
      assertEquals(0L, h.tuner.bonusBytes());
    }
  }

  @Test
  public void testNodesAreSampledInProportionToTheirSize() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    assertTrue("This test needs room for a few hundred tracked nodes", h.unit >= 1_000L);

    // Every window has a fixed cut below the sample unit, spread evenly over that range.
    int windows = 20_000;
    long[] window = new long[windows];
    int belowTenth = 0;
    for (int i = 0; i < windows; i++) {
      window[i] = TieredCachePolicy.windowHash(TieredCachePolicy.mix64(i), "family", i);
      long cut = h.tuner.cutFor(window[i]);
      assertEquals(cut, h.tuner.cutFor(window[i]));
      assertTrue(cut >= 0L);
      assertTrue(cut < h.unit);
      if (cut < h.unit / 10L) {
        belowTenth++;
      }
    }
    assertEquals(0.1, belowTenth / (double) windows, 0.01);

    // A node is tracked exactly when it holds more bytes than its window's cut. The shadows have
    // room for all of the tracked ones here, so each of them holds one node per tracked group.
    long held = h.unit / 10L;
    int groups = (int) (5L * h.budgetUnits);
    int tracked = 0;
    for (int i = 0; i < groups; i++) {
      h.tuner.beginWorkItem();
      h.tuner.accessGroup(window[i], held, held, NOT_READ, false);
      if (held > h.tuner.cutFor(window[i])) {
        tracked++;
      }
    }
    assertTrue("tracked=" + tracked, tracked > 0 && tracked <= h.budgetUnits);
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(tracked, h.tuner.shadowNodeCount(k));
      assertEquals(tracked, h.tuner.shadowLiveNodeCount(k));
    }

    // Nodes of at least one sample unit are tracked whatever their window's cut is.
    Harness exact = new Harness(SMALL_BUDGET, 0L);
    for (int i = 0; i < exact.budgetUnits; i++) {
      exact.tuner.beginWorkItem();
      exact.tuner.accessGroup(window[i], exact.unit, exact.unit, NOT_READ, false);
      assertEquals(i + 1, exact.tuner.shadowLiveNodeCount(0));
    }
  }

  @Test
  public void testNodeLeavesAndJoinsTheSampleAsItShrinksAndGrowsPastItsCut() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    // Find a window whose cut is neither tiny nor close to the sample unit.
    long window = 0L;
    long cut = 0L;
    for (int i = 0; cut < h.unit / 4L || cut > h.unit / 2L; i++) {
      assertTrue("No window has a cut in the middle of the range", i < 10_000);
      window = TieredCachePolicy.mix64(1_000L + i);
      cut = h.tuner.cutFor(window);
    }

    // At or below the cut: not tracked.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(window, cut, cut, READ_FETCHED, false);
    assertEquals(0, h.tuner.shadowNodeCount(0));
    h.assertFetched(0.0, 0.0);
    // Above the cut: tracked, as a small-cell group or as a large cell.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(window, cut + 1L, cut + 1L, NOT_READ, false);
    assertEquals(1, h.tuner.shadowNodeCount(0));
    h.tuner.accessLarge(window, 7, cut + 1L, NOT_READ, false);
    assertEquals(2, h.tuner.shadowNodeCount(0));
    // Shrinking back to the cut takes a node out of the sample again.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(window, cut, cut, NOT_READ, false);
    assertEquals(1, h.tuner.shadowNodeCount(0));
    h.tuner.accessLarge(window, 7, cut, NOT_READ, false);
    assertEquals(0, h.tuner.shadowNodeCount(0));
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(0, h.tuner.shadowLiveNodeCount(k));
    }
  }

  @Test
  public void testShadowNodeCountStaysBoundedHoweverManyNodesTheCacheHolds() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    int maxLive = (int) h.budgetUnits;

    // First, nothing but small groups, each a tiny fraction of a sample unit. Far more of them are
    // sampled than a shadow has units of budget, and all of them together would fit in the cache;
    // a shadow still holds no more of them than it has units, because each stands for a whole
    // unit's worth of groups like it.
    long smallHeld = 300L;
    assertTrue(h.unit >= 100L * smallHeld);
    int smallGroups = 150_000;
    int sampled = 0;
    for (int i = 0; i < smallGroups; i++) {
      long window = TieredCachePolicy.windowHash(TieredCachePolicy.mix64(-1L - i), "family", "w");
      if (smallHeld > h.tuner.cutFor(window)) {
        sampled++;
      }
      h.tuner.beginWorkItem();
      h.tuner.accessGroup(window, smallHeld, 100L, i % 2 == 0 ? READ : NOT_READ, false);
      if (i % 1_000 == 0 || i == smallGroups - 1) {
        for (int k = 0; k < LEVELS.length; k++) {
          int live = h.tuner.shadowLiveNodeCount(k);
          assertTrue("live=" + live, live <= maxLive);
          assertTrue(h.tuner.shadowNodeCount(k) <= 4 * maxLive + 2_000);
        }
      }
    }
    assertTrue("sampled=" + sampled, sampled > 10 * maxLive);
    assertTrue(sampled * smallHeld < SMALL_BUDGET);
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(maxLive, h.tuner.shadowLiveNodeCount(k));
    }

    // Then a mix: the cache holds, and keeps cycling through, far more nodes than a shadow may
    // track: small groups a fraction of a sample unit big, cells of exactly one unit and cells of
    // several.
    int nodes = 200_000;
    ArrayDeque<long[]> heldByCache = new ArrayDeque<>();
    for (int i = 0; i < nodes; i++) {
      long window = TieredCachePolicy.windowHash(TieredCachePolicy.mix64(i), "family", "window");
      h.tuner.beginWorkItem();
      switch (i % 4) {
        case 0:
          h.tuner.accessGroup(window, 300L, 100L, READ, false);
          break;
        case 1:
          h.tuner.accessGroup(window, h.unit / 3L, h.unit / 3L, READ_FETCHED, false);
          break;
        case 2:
          h.tuner.accessLarge(window, i, h.unit, UNTRACKED, false);
          break;
        default:
          h.tuner.accessLarge(window, i, 3L * h.unit, NOT_READ, true);
          break;
      }
      heldByCache.add(new long[] {window, i});
      // The cache itself holds 50,000 nodes and evicts the oldest beyond that.
      if (heldByCache.size() > 50_000) {
        long[] evicted = heldByCache.remove();
        if (evicted[1] % 4 < 2) {
          h.tuner.evictedGroup(evicted[0]);
        } else {
          h.tuner.evictedLarge(evicted[0], (int) evicted[1]);
        }
      }
      if (i % 1_000 == 0 || i == nodes - 1) {
        for (int k = 0; k < LEVELS.length; k++) {
          int live = h.tuner.shadowLiveNodeCount(k);
          int total = h.tuner.shadowNodeCount(k);
          assertTrue("live=" + live, live <= maxLive);
          // Evicted nodes are remembered too, but not without bound either.
          assertTrue("total=" + total, total <= 4 * maxLive + 2_000);
        }
      }
    }
    // The shadows were kept busy: they are full, and they counted fetches.
    for (int k = 0; k < LEVELS.length; k++) {
      assertTrue(h.tuner.shadowLiveNodeCount(k) >= maxLive / 4);
      assertTrue(h.tuner.shadowRounds(k) > 0.0);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // What a shadow counts as a fetch.
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testFirstSightIsAFetchOnlyIfTheCacheHadToFetch() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    // State the cache created, wrote or read from what it already knew costs no fetch.
    for (ReadIndication read : new ReadIndication[] {NOT_READ, UNTRACKED, READ}) {
      h.tuner.beginWorkItem();
      h.large(h.newWindow(), 1L, read);
      h.group(h.newWindow(), 1L, read);
    }
    h.assertFetched(0.0, 0.0);

    // State the cache had to fetch would have been fetched whatever the bonus.
    h.tuner.beginWorkItem();
    h.large(h.newWindow(), 2L, READ_FETCHED);
    h.assertFetched(1.0, 2.0);
    h.tuner.beginWorkItem();
    long window = h.newWindow();
    h.tuner.accessGroup(window, h.unit, 3L * h.unit, READ_FETCHED, false);
    h.assertFetched(2.0, 5.0);

    // Using it again while the shadow holds it is free, even if the cache fetched it once more.
    for (ReadIndication read : ReadIndication.values()) {
      h.tuner.beginWorkItem();
      h.tuner.accessGroup(window, h.unit, 3L * h.unit, read, false);
    }
    h.assertFetched(2.0, 5.0);
  }

  @Test
  public void testReadOfEvictedNodeIsOneFetchOfItsBytes() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long large = h.newWindow();
    long group = h.newWindow();
    h.tuner.beginWorkItem();
    h.large(large, 2L, NOT_READ);
    h.tuner.beginWorkItem();
    h.group(group, 1L, NOT_READ);
    h.flush();
    h.assertFetched(0.0, 0.0);

    h.tuner.beginWorkItem();
    h.large(large, 2L, READ);
    h.assertFetched(1.0, 2.0);
    h.tuner.beginWorkItem();
    h.group(group, 1L, READ);
    h.assertFetched(2.0, 3.0);

    // Both are back in the shadows now.
    h.tuner.beginWorkItem();
    h.large(large, 2L, READ);
    h.group(group, 1L, READ);
    h.assertFetched(2.0, 3.0);

    // A fetch returns the node as it is now, if that is more than the shadow last saw.
    h.flush();
    h.tuner.beginWorkItem();
    h.large(large, 5L, READ_FETCHED);
    h.assertFetched(3.0, 8.0);
    h.flush();
    h.tuner.beginWorkItem();
    h.large(large, 1L, READ);
    h.assertFetched(4.0, 13.0);
  }

  @Test
  public void testWriteOfEvictedNodeIsNotAFetch() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long large = h.newWindow();
    long untrackedLarge = h.newWindow();
    long group = h.newWindow();
    long untrackedGroup = h.newWindow();
    long groupReadLater = h.newWindow();
    h.tuner.beginWorkItem();
    h.large(large, 1L, NOT_READ);
    h.large(untrackedLarge, 1L, NOT_READ);
    h.group(group, 1L, NOT_READ);
    h.group(untrackedGroup, 1L, NOT_READ);
    h.group(groupReadLater, 1L, NOT_READ);
    h.flush();

    // Overwriting evicted state without reading it brings it back without a fetch.
    h.tuner.beginWorkItem();
    h.large(large, 1L, NOT_READ);
    h.tuner.beginWorkItem();
    h.group(group, 1L, NOT_READ);
    h.assertFetched(0.0, 0.0);
    // A small-cell group that does not say whether it was read is given the benefit of the doubt.
    h.tuner.beginWorkItem();
    h.group(untrackedGroup, 1L, UNTRACKED);
    h.assertFetched(0.0, 0.0);
    // A large cell is not: evicting it must never look cheaper than it is.
    h.tuner.beginWorkItem();
    h.large(untrackedLarge, 1L, UNTRACKED);
    h.assertFetched(1.0, 1.0);

    // If one cell of an evicted group is written and another is read in the same work item, the
    // group still had to be fetched.
    h.tuner.beginWorkItem();
    h.group(groupReadLater, 1L, NOT_READ);
    h.assertFetched(1.0, 1.0);
    h.group(groupReadLater, 1L, READ);
    h.assertFetched(2.0, 2.0);
    h.group(groupReadLater, 1L, READ);
    h.assertFetched(2.0, 2.0);

    // Not so in a later work item: by then the written group is simply cached.
    h.tuner.beginWorkItem();
    h.group(group, 1L, READ);
    h.assertFetched(2.0, 2.0);
  }

  @Test
  public void testAppendToEvictedBagLeavesItEvictedUntilItIsRead() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long bag = h.newWindow();
    h.tuner.beginWorkItem();
    h.large(bag, 2L, NOT_READ);
    h.flush();
    int liveBefore = h.tuner.shadowLiveNodeCount(0);

    // Blind appends do not need the bag's contents, so a cache that evicted it does not get it
    // back, and takes up no room for it.
    for (long units = 3L; units <= 6L; units++) {
      h.tuner.beginWorkItem();
      h.tuner.accessLarge(bag, 0, units * h.unit, NOT_READ, true);
    }
    h.assertFetched(0.0, 0.0);
    assertEquals(liveBefore, h.tuner.shadowLiveNodeCount(0));

    // The read that finally comes has to fetch everything appended meanwhile.
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(bag, 0, 6L * h.unit, READ, false);
    h.assertFetched(1.0, 6.0);
    // Now it is cached, and an append leaves it there.
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(bag, 0, 7L * h.unit, NOT_READ, true);
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(bag, 0, 7L * h.unit, READ, false);
    h.assertFetched(1.0, 6.0);
  }

  @Test
  public void testAtMostOneFetchRoundPerWorkItem() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long[] windows = h.newWindows(4);
    h.tuner.beginWorkItem();
    for (long window : windows) {
      h.large(window, 1L, NOT_READ);
    }
    h.flush();

    // Everything one work item misses is fetched in a single round trip.
    h.tuner.beginWorkItem();
    h.large(windows[0], 1L, READ);
    h.large(windows[1], 1L, READ);
    h.large(windows[2], 1L, READ);
    h.assertFetched(1.0, 3.0);
    // The next work item's miss is another one.
    h.tuner.beginWorkItem();
    h.large(windows[3], 1L, READ);
    h.assertFetched(2.0, 4.0);
    h.tuner.beginWorkItem();
    h.large(h.newWindow(), 1L, READ_FETCHED);
    h.large(h.newWindow(), 2L, READ_FETCHED);
    h.assertFetched(3.0, 7.0);
  }

  @Test
  public void testMissesOfSampledSmallNodesAreScaledUp() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    assertTrue(h.unit >= 1_000L);
    // Windows with a cut of zero, so that their cells are tracked however small they are.
    long quarter = 5L;
    long tenth = 6L;
    long otherTenth = 7L;
    long whole = 8L;
    for (long window : new long[] {quarter, tenth, otherTenth, whole}) {
      assertEquals(0L, h.tuner.cutFor(window));
    }

    // A tracked cell a quarter of a sample unit big stands for four like it: it takes up a whole
    // unit of the shadow's budget, and each of its misses counts four times.
    long quarterHeld = h.unit / 4L;
    double quarterScale = h.unit / (double) quarterHeld;
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(quarter, 0, quarterHeld, NOT_READ, false);
    for (long i = 1; i < h.budgetUnits; i++) {
      h.writeNewLarge();
    }
    // The shadow is exactly full: the next unit pushes the small cell out.
    assertEquals(h.budgetUnits, h.tuner.shadowLiveNodeCount(0));
    h.writeNewLarge();
    assertEquals(h.budgetUnits, h.tuner.shadowLiveNodeCount(0));
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(quarter, 0, quarterHeld, READ, false);
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(quarterScale, h.tuner.shadowRounds(k), EXACT);
      assertEquals(quarterHeld * quarterScale, h.tuner.shadowBytes(k), EXACT * h.unit);
    }

    // A work item's round is counted at the smallest scale among its misses, in whatever order
    // they come, while the bytes of each miss are scaled by its own cell.
    long tenthHeld = h.unit / 10L;
    double tenthScale = h.unit / (double) tenthHeld;
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(tenth, 0, tenthHeld, NOT_READ, false);
    h.tuner.accessLarge(otherTenth, 0, tenthHeld, NOT_READ, false);
    h.tuner.accessLarge(whole, 0, h.unit, NOT_READ, false);
    h.flush();
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(tenth, 0, tenthHeld, READ, false);
    assertEquals(quarterScale + tenthScale, h.tuner.shadowRounds(0), EXACT);
    h.tuner.accessLarge(quarter, 0, quarterHeld, READ, false);
    assertEquals(2.0 * quarterScale, h.tuner.shadowRounds(0), EXACT);
    h.tuner.accessLarge(whole, 0, h.unit, READ, false);
    assertEquals(quarterScale + 1.0, h.tuner.shadowRounds(0), EXACT);
    // A further miss at a bigger scale does not raise it again.
    h.tuner.accessLarge(otherTenth, 0, tenthHeld, READ, false);
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(quarterScale + 1.0, h.tuner.shadowRounds(k), EXACT);
      assertEquals(
          2.0 * quarterHeld * quarterScale + 2.0 * tenthHeld * tenthScale + h.unit,
          h.tuner.shadowBytes(k),
          EXACT * h.unit);
    }

    // A sampled small-cell group's miss counts the bytes that were read, scaled the same way.
    Harness g = new Harness(SMALL_BUDGET, 0L);
    g.tuner.beginWorkItem();
    g.tuner.accessGroup(quarter, quarterHeld, 0L, NOT_READ, false);
    g.flush();
    g.tuner.beginWorkItem();
    g.tuner.accessGroup(quarter, quarterHeld, 100L, READ, false);
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(quarterScale, g.tuner.shadowRounds(k), EXACT);
      assertEquals(100.0 * quarterScale, g.tuner.shadowBytes(k), EXACT);
    }
  }

  @Test
  public void testRemovedNodesAreForgotten() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long group = h.newWindow();
    long large = h.newWindow();
    long flushed = h.newWindow();
    long cleared = h.newWindow();
    h.tuner.beginWorkItem();
    h.group(group, 1L, NOT_READ);
    h.large(large, 1L, NOT_READ);
    h.large(flushed, 3L, NOT_READ);
    h.large(cleared, 3L, NOT_READ);
    int before = h.tuner.shadowLiveNodeCount(0);

    // Dropping a cached node frees its room at once.
    h.tuner.removeGroup(group);
    h.tuner.removeLarge(large, 0, READ);
    assertEquals(before - 2, h.tuner.shadowLiveNodeCount(0));
    assertEquals(before - 2, h.tuner.shadowNodeCount(0));
    h.assertFetched(0.0, 0.0);

    h.flush();
    // A large cell that is read and emptied in the same work item (a buffer being flushed) had to
    // be fetched by a cache that had evicted it; one that is cleared unread did not.
    h.tuner.beginWorkItem();
    h.tuner.removeLarge(flushed, 0, READ);
    h.assertFetched(1.0, 3.0);
    h.tuner.beginWorkItem();
    h.tuner.removeLarge(cleared, 0, NOT_READ);
    h.assertFetched(1.0, 3.0);

    // Whatever was removed is new state the next time it is seen.
    h.tuner.beginWorkItem();
    h.group(group, 1L, READ);
    h.large(large, 1L, READ);
    h.large(flushed, 3L, READ);
    h.large(cleared, 3L, READ);
    h.assertFetched(1.0, 3.0);
    // Removing something the shadows never saw is harmless.
    h.tuner.removeGroup(h.newWindow());
    h.tuner.removeLarge(h.newWindow(), 3, READ);
    h.assertFetched(1.0, 3.0);
  }

  @Test
  public void testRoundCountedOnAnEmptiedLargeCellEndsWithItsWorkItem() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long emptied = h.newWindow();
    long readLater = h.newWindow();
    h.tuner.beginWorkItem();
    h.large(emptied, 1L, NOT_READ);
    h.large(readLater, 1L, NOT_READ);
    h.flush();

    // A work item reads and empties a large cell that the shadows had evicted, and touches
    // nothing else that they track: one fetch round.
    h.tuner.beginWorkItem();
    h.tuner.removeLarge(emptied, 0, READ);
    h.assertFetched(1.0, 1.0);
    // That work item is over. A fetch in the next one is another round.
    h.tuner.beginWorkItem();
    h.large(readLater, 1L, READ);
    h.assertFetched(2.0, 2.0);
  }

  @Test
  public void testNodesEvictedByTheCacheAreEventuallyForgotten() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long remembered = h.newWindow();
    long forgotten = h.newWindow();
    h.tuner.beginWorkItem();
    h.large(remembered, 1L, NOT_READ);
    h.large(forgotten, 1L, NOT_READ);
    h.flush();
    h.tuner.evictedLarge(remembered, 0);
    h.tuner.evictedLarge(forgotten, 0);

    // Soon after its eviction a node is still known, and reading it is a fetch.
    h.tuner.beginWorkItem();
    h.large(remembered, 1L, READ);
    h.assertFetched(1.0, 1.0);

    // Much later, with far more nodes evicted since than a shadow remembers, it is not.
    long churn = 20L * h.budgetUnits + 10_000L;
    ArrayDeque<Long> held = new ArrayDeque<>();
    for (long i = 0; i < churn; i++) {
      long window = h.newWindow();
      h.tuner.beginWorkItem();
      h.large(window, 1L, NOT_READ);
      held.add(window);
      if (held.size() > h.budgetUnits) {
        h.tuner.evictedLarge(held.remove(), 0);
      }
    }
    h.tuner.beginWorkItem();
    h.large(forgotten, 1L, READ);
    h.assertFetched(1.0, 1.0);
    // The cache, having evicted the node too, reports that it had to fetch it, which counts.
    h.flush();
    h.tuner.evictedLarge(forgotten, 0);
    for (long i = 0; i < churn; i++) {
      long window = h.newWindow();
      h.tuner.beginWorkItem();
      h.large(window, 1L, NOT_READ);
      held.add(window);
      if (held.size() > h.budgetUnits) {
        h.tuner.evictedLarge(held.remove(), 0);
      }
    }
    h.tuner.beginWorkItem();
    h.large(forgotten, 1L, READ_FETCHED);
    h.assertFetched(2.0, 2.0);
  }

  @Test
  public void testFlushedBagIsAFetchOnlyForAShadowThatHadEvictedIt() {
    // A bag that is read and cleared stops being a large cell and joins its window's small-cell
    // group. The cache removes the large cell first; when removeLarge reports that at least one
    // shadow tracked the large cell, the cache strips the demoted cell's read from the subsequent
    // accessGroup call (passing NOT_READ). The windows used here have a cut of zero, so that their
    // groups are tracked however small they are.
    long window = 5L;
    long groupHeld = 300L;
    long groupReadBytes = 10L;

    // A shadow that still holds the bag did not have to fetch it, even if the cache did.
    Harness live = new Harness(SMALL_BUDGET, 0L);
    assertEquals(0L, live.tuner.cutFor(window));
    double groupScale = live.unit / (double) groupHeld;
    live.tuner.beginWorkItem();
    live.tuner.accessLarge(window, 0, 2L * live.unit, NOT_READ, true);
    live.tuner.beginWorkItem();
    assertTrue(live.tuner.removeLarge(window, 0, READ_FETCHED));
    live.tuner.accessGroup(window, groupHeld, 0L, NOT_READ, true);
    live.assertFetched(0.0, 0.0);
    // The bag is gone from the shadow, and the group is in it.
    assertEquals(1, live.tuner.shadowNodeCount(0));

    // A shadow that had evicted the bag fetched it, once: the bag's bytes, and nothing on top
    // for the group that the emptied bag now belongs to.
    Harness evicted = new Harness(SMALL_BUDGET, 0L);
    evicted.tuner.beginWorkItem();
    evicted.tuner.accessLarge(window, 0, 2L * evicted.unit, NOT_READ, true);
    evicted.flush();
    evicted.tuner.beginWorkItem();
    assertTrue(evicted.tuner.removeLarge(window, 0, READ_FETCHED));
    evicted.tuner.accessGroup(window, groupHeld, 0L, NOT_READ, true);
    evicted.assertFetched(1.0, 2.0);
    // The cache fetched the bag as well, so the round is not held against the shadow.
    assertEquals(0L, unconfirmedRounds(evicted.tuner));

    // When no shadow knows the bag (never sampled or forgotten by every shadow), removeLarge
    // returns false and the cache forwards READ_FETCHED to accessGroup.
    Harness unknown = new Harness(SMALL_BUDGET, 0L);
    unknown.tuner.beginWorkItem();
    assertFalse(unknown.tuner.removeLarge(window, 0, READ_FETCHED));
    unknown.tuner.accessGroup(window, groupHeld, groupReadBytes, READ_FETCHED, true);
    for (int k = 0; k < LEVELS.length; k++) {
      assertEquals(groupScale, unknown.tuner.shadowRounds(k), EXACT);
      assertEquals(groupReadBytes * groupScale, unknown.tuner.shadowBytes(k), EXACT);
    }
  }

  @Test
  public void testRoundIsUnconfirmedIfTheCacheStillHeldWhatTheShadowHadEvicted() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long[] large = h.newWindows(4);
    long[] group = h.newWindows(3);
    h.tuner.beginWorkItem();
    for (long window : large) {
      h.large(window, 1L, NOT_READ);
    }
    for (long window : group) {
      h.group(window, 1L, NOT_READ);
    }
    // Every shadow evicts all of them, while the cache, as far as it tells the tuner, keeps them.
    h.flush();
    h.assertFetched(0.0, 0.0);
    assertEquals(0L, unconfirmedRounds(h.tuner));

    // The cache serves a read from what it holds. A shadow that had evicted the node needs a
    // fetch round for it that the cache did not need: an unconfirmed one.
    h.tuner.beginWorkItem();
    h.large(large[0], 1L, READ);
    assertEquals(1L, unconfirmedRounds(h.tuner));
    h.tuner.beginWorkItem();
    h.group(group[0], 1L, READ);
    assertEquals(2L, unconfirmedRounds(h.tuner));
    // So it is for a large cell that does not track reads, which counts as read ...
    h.tuner.beginWorkItem();
    h.large(large[1], 1L, UNTRACKED);
    assertEquals(3L, unconfirmedRounds(h.tuner));
    // ... and for a group that is written before one of its cells is read in the same work item.
    h.tuner.beginWorkItem();
    h.group(group[1], 1L, NOT_READ);
    assertEquals(3L, unconfirmedRounds(h.tuner));
    h.group(group[1], 1L, READ);
    assertEquals(4L, unconfirmedRounds(h.tuner));
    h.assertFetched(4.0, 4.0);

    // A round that the cache needed too is confirmed. Either the cache held the node and still
    // had to fetch its contents ...
    h.tuner.beginWorkItem();
    h.large(large[2], 1L, READ_FETCHED);
    // ... or it had evicted the node as well, whatever it can then tell about having read it:
    // a cell that does not track reads, or state that turned out to be empty when read again.
    h.tuner.evictedLarge(large[3], 0);
    h.tuner.evictedGroup(group[2]);
    h.tuner.beginWorkItem();
    h.large(large[3], 1L, UNTRACKED);
    h.tuner.beginWorkItem();
    h.group(group[2], 1L, READ);
    // So is the fetch of state that no shadow knows.
    h.tuner.beginWorkItem();
    h.large(h.newWindow(), 1L, READ_FETCHED);
    h.assertFetched(8.0, 8.0);
    assertEquals(4L, unconfirmedRounds(h.tuner));

    // The same goes for a large cell that a work item reads and then empties.
    for (boolean evictedByCache : new boolean[] {false, true}) {
      for (ReadIndication read : new ReadIndication[] {READ, UNTRACKED, READ_FETCHED}) {
        Harness removal = new Harness(SMALL_BUDGET, 0L);
        long emptied = removal.newWindow();
        removal.tuner.beginWorkItem();
        removal.large(emptied, 1L, NOT_READ);
        removal.flush();
        if (evictedByCache) {
          removal.tuner.evictedLarge(emptied, 0);
        }
        removal.tuner.beginWorkItem();
        removal.tuner.removeLarge(emptied, 0, read);
        removal.assertFetched(1.0, 1.0);
        boolean unconfirmed = !evictedByCache && read != READ_FETCHED;
        assertEquals(
            "evictedByCache=" + evictedByCache + " read=" + read,
            unconfirmed ? 1L : 0L,
            unconfirmedRounds(removal.tuner));
      }
    }
  }

  @Test
  public void testWorkItemRoundIsUnconfirmedOnlyIfAllItsMissesAre() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    // A window with a cut of zero, whose cell is tracked although it is a quarter of a unit.
    long small = 5L;
    assertEquals(0L, h.tuner.cutFor(small));
    long smallHeld = h.unit / 4L;
    long[] held = h.newWindows(6);
    h.tuner.beginWorkItem();
    for (long window : held) {
      h.large(window, 1L, NOT_READ);
    }
    h.tuner.accessLarge(small, 0, smallHeld, NOT_READ, false);
    // Every shadow evicts them, while the cache goes on holding them.
    h.flush();

    // One miss that the cache did not need and one that it did, in either order: the cache
    // needed a fetch round in this work item as well, so the round is confirmed.
    h.tuner.beginWorkItem();
    h.large(held[0], 1L, READ);
    assertEquals(1L, unconfirmedRounds(h.tuner));
    h.large(h.newWindow(), 1L, READ_FETCHED);
    assertEquals(0L, unconfirmedRounds(h.tuner));
    h.assertFetched(1.0, 2.0);
    h.tuner.beginWorkItem();
    h.large(h.newWindow(), 1L, READ_FETCHED);
    h.large(held[1], 1L, READ);
    // And it stays confirmed whatever else the work item misses.
    h.large(held[2], 1L, READ);
    assertEquals(0L, unconfirmedRounds(h.tuner));
    h.assertFetched(2.0, 5.0);

    // A work item with nothing but unconfirmed misses has one unconfirmed round ...
    h.tuner.beginWorkItem();
    h.large(held[3], 1L, READ);
    h.large(held[4], 1L, READ);
    assertEquals(1L, unconfirmedRounds(h.tuner));
    h.assertFetched(3.0, 7.0);

    // ... which is counted, as the round itself is, at the smallest scale among its misses.
    double scale = h.unit / (double) smallHeld;
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(small, 0, smallHeld, READ, false);
    assertEquals(3.0 + scale, h.tuner.shadowRounds(0), EXACT);
    assertEquals(1L + (long) scale, unconfirmedRounds(h.tuner));
    h.large(held[5], 1L, READ);
    assertEquals(2L, unconfirmedRounds(h.tuner));
    h.assertFetched(4.0, 9.0);
  }

  // ---------------------------------------------------------------------------------------------
  // The shadows evict by TieredCachePolicy.
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testShadowsProtectSmallStateWithinItsShare() {
    for (boolean protect : new boolean[] {false, true}) {
      long unit = new TieredCacheBonusTuner(SMALL_BUDGET, 0L).sampleUnit();
      // Two unit-sized small groups are exactly within a protected share of two units.
      Harness h = new Harness(SMALL_BUDGET, protect ? 2L * unit : 0L);
      long[] groups = h.newWindows(2);
      long oldestLarge = h.newWindow();
      h.tuner.beginWorkItem();
      h.group(groups[0], 1L, NOT_READ);
      h.tuner.beginWorkItem();
      h.group(groups[1], 1L, NOT_READ);
      h.tuner.beginWorkItem();
      h.large(oldestLarge, 1L, NOT_READ);
      for (long i = 3; i < h.budgetUnits; i++) {
        h.writeNewLarge();
      }
      assertEquals(h.budgetUnits, h.tuner.shadowLiveNodeCount(0));

      // One node too many. Unprotected, the least recently used node goes, which is a small
      // group; protected, the least recently used large node goes instead.
      h.writeNewLarge();
      h.tuner.beginWorkItem();
      h.group(groups[0], 1L, READ);
      h.assertFetched(protect ? 0.0 : 1.0, protect ? 0.0 : 1.0);
      h.tuner.beginWorkItem();
      h.large(oldestLarge, 1L, READ);
      h.assertFetched(1.0, 1.0);
    }
  }

  @Test
  public void testOnlyReReferencedGroupsAreRetainedLongerByBonusShadows() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    // The top level must retain a unit-sized group at least twice as long for this test.
    double topMultiplier =
        multipliers(LEVELS[TOP])[TieredCachePolicy.smallList(h.unit, true, false)];
    assertTrue("multiplier=" + topMultiplier, topMultiplier >= 2.0);

    long proven = h.newWindow();
    long writtenOnly = h.newWindow();
    long untracked = h.newWindow();
    // Three groups, used in two work items each. Only one of them is read the second time.
    h.tuner.beginWorkItem();
    h.group(proven, 1L, READ);
    h.group(writtenOnly, 1L, NOT_READ);
    h.group(untracked, 1L, UNTRACKED);
    h.tuner.beginWorkItem();
    h.group(proven, 1L, READ);
    h.group(writtenOnly, 1L, NOT_READ);
    h.group(untracked, 1L, UNTRACKED);

    // Churn large cells until plain LRU has just evicted all three groups: after one budget's
    // worth of new nodes they are the oldest nodes by a margin of a few work items.
    for (long i = 0; i < h.budgetUnits + 2L; i++) {
      h.writeNewLarge();
    }

    h.tuner.beginWorkItem();
    h.group(writtenOnly, 1L, READ);
    h.tuner.beginWorkItem();
    h.group(untracked, 1L, READ);
    // No bonus retained the groups that showed no re-reference.
    h.assertFetched(2.0, 2.0);

    h.tuner.beginWorkItem();
    h.group(proven, 1L, READ);
    // Plain LRU evicted the re-referenced group as well; the top bonus kept it.
    assertEquals(3.0, h.tuner.shadowRounds(0), EXACT);
    assertEquals(2.0, h.tuner.shadowRounds(TOP), EXACT);
    assertEquals(3.0 * h.unit, h.tuner.shadowBytes(0), EXACT);
    assertEquals(2.0 * h.unit, h.tuner.shadowBytes(TOP), EXACT);
    // Bigger bonuses never retain less.
    for (int k = 1; k < LEVELS.length; k++) {
      assertTrue(h.tuner.shadowRounds(k) <= h.tuner.shadowRounds(k - 1));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Choosing the bonus.
  // ---------------------------------------------------------------------------------------------

  /**
   * A model of the cache that the tuner works for, for the tests of how the bonus is chosen.
   *
   * <p>It holds whole nodes sized in sample units, evicts them by {@link TieredCachePolicy} with
   * whatever bonus the tuner currently asks for, and reports to the tuner as the cache does: every
   * node that a work item touches and whether it was read, a read of state that is not cached being
   * one that had to fetch it, and every node that it evicts.
   */
  private static final class ModelCache {
    private enum Use {
      READ,
      WRITE,
      UNTRACKED
    }

    private static final class Node {
      final long window;
      final boolean large;
      // Work item that created the node, or brought it back after it had been evicted.
      final long birth;
      long units;
      long lastTouch;
      boolean proven;
      int list;

      Node(long window, boolean large, long birth) {
        this.window = window;
        this.large = large;
        this.birth = birth;
      }
    }

    private final Harness h;
    private final long roomUnits;
    private final Map<Long, Node> nodes = new HashMap<>();
    // One LRU list per list of the policy, least recently used node first.
    private final List<LinkedHashSet<Node>> lists = new ArrayList<>();
    private final long[] listUnits = new long[TieredCachePolicy.LIST_COUNT];
    private long heldUnits;
    private long clock;
    private boolean fetchedInWorkItem;
    private long fetchingWorkItems;

    /** A cache of exactly the size that the tuner was created for. */
    ModelCache(Harness h) {
      this(h, h.budgetUnits);
    }

    /** A cache with room for {@code roomUnits} sample units, whatever the tuner was told. */
    ModelCache(Harness h, long roomUnits) {
      this.h = h;
      this.roomUnits = roomUnits;
      for (int i = 0; i < TieredCachePolicy.LIST_COUNT; i++) {
        lists.add(new LinkedHashSet<>());
      }
    }

    void beginWorkItem() {
      clock++;
      fetchedInWorkItem = false;
      h.tuner.beginWorkItem();
    }

    /** Reads a small-cell group, which the cache has to fetch first unless it holds it. */
    void readGroup(long window, long units) {
      access(window, false, units, Use.READ);
    }

    /** Creates or overwrites a small-cell group without reading it. */
    void writeGroup(long window, long units) {
      access(window, false, units, Use.WRITE);
    }

    /** Reads a large cell, which the cache has to fetch first unless it holds it. */
    void readLarge(long window, long units) {
      access(window, true, units, Use.READ);
    }

    /** Creates or overwrites a large cell without reading it. */
    void writeLarge(long window, long units) {
      access(window, true, units, Use.WRITE);
    }

    /**
     * Uses a large cell whose state does not track whether it is read, such as a map: the cache
     * cannot tell the tuner whether it had to fetch anything for it.
     */
    void useUntrackedLarge(long window, long units) {
      access(window, true, units, Use.UNTRACKED);
    }

    /** Work items so far in which the cache had to fetch state that it did not hold. */
    long fetchingWorkItems() {
      return fetchingWorkItems;
    }

    private void access(long window, boolean large, long units, Use use) {
      Node node = nodes.get(window);
      ReadIndication indication;
      switch (use) {
        case READ:
          indication = node != null ? READ : READ_FETCHED;
          break;
        case WRITE:
          indication = NOT_READ;
          break;
        default:
          indication = UNTRACKED;
          break;
      }
      if (indication == READ_FETCHED && !fetchedInWorkItem) {
        fetchedInWorkItem = true;
        fetchingWorkItems++;
      }
      if (node == null) {
        node = new Node(window, large, clock);
        nodes.put(window, node);
      } else {
        assertEquals("A window of the model is either a group or a large cell", large, node.large);
        unlink(node);
      }
      // As in the cache, a group has shown re-reference once its contents had to be fetched, or
      // were read in a later work item than the one that created it.
      if (!large && (indication == READ_FETCHED || (indication == READ && node.birth != clock))) {
        node.proven = true;
      }
      node.units = units;
      node.lastTouch = clock;
      node.list =
          large
              ? TieredCachePolicy.LARGE
              : TieredCachePolicy.smallList(units * h.unit, node.proven, false);
      lists.get(node.list).add(node);
      listUnits[node.list] += units;
      heldUnits += units;
      long bytes = units * h.unit;
      if (large) {
        h.tuner.accessLarge(window, 0, bytes, indication, false);
      } else {
        h.tuner.accessGroup(window, bytes, bytes, indication, false);
      }
      evictToRoom();
    }

    private void unlink(Node node) {
      assertTrue(lists.get(node.list).remove(node));
      listUnits[node.list] -= node.units;
      heldUnits -= node.units;
    }

    private void evictToRoom() {
      double[] multipliers = multipliers(h.tuner.bonusBytes());
      long[] ages = new long[TieredCachePolicy.LIST_COUNT];
      while (heldUnits > roomUnits) {
        long smallUnits = 0L;
        for (int i = 0; i < ages.length; i++) {
          LinkedHashSet<Node> list = lists.get(i);
          ages[i] = list.isEmpty() ? -1L : clock - list.iterator().next().lastTouch;
          if (i >= TieredCachePolicy.SMALL_NEW) {
            smallUnits += listUnits[i];
          }
        }
        int victimList =
            TieredCachePolicy.pickVictim(
                ages, multipliers, smallUnits * h.unit <= h.smallProtectBytes);
        Node victim = lists.get(victimList).iterator().next();
        unlink(victim);
        nodes.remove(victim.window);
        if (victim.large) {
          h.tuner.evictedLarge(victim.window, 0);
        } else {
          h.tuner.evictedGroup(victim.window);
        }
      }
    }
  }

  /**
   * Traffic in which every work item reads one small-cell group, cycling over a fixed set, and
   * writes a large cell that is never used again. Plain LRU keeps the last {@code budget / 5} work
   * items' worth of nodes, which is less than one cycle over the groups, so it evicts every group
   * before it is read again, and a cache of that size has to fetch a group in every work item. The
   * groups add up to under a third of the budget, so a bonus that makes them outlast the churning
   * large cells long enough keeps them all, at no cost: the large cells it evicts sooner are never
   * read.
   */
  private static final class ChurnWorkload {
    static final long LARGE_UNITS = 4L;
    final Harness h;
    final ModelCache cache;
    final long[] groups;
    int next;

    ChurnWorkload(Harness h, ModelCache cache) {
      this.h = h;
      this.cache = cache;
      assertTrue("budgetUnits=" + h.budgetUnits, h.budgetUnits >= 128L);
      this.groups = h.newWindows((int) (h.budgetUnits * 3L / 10L));
    }

    void run(int workItems) {
      for (int i = 0; i < workItems; i++) {
        cache.beginWorkItem();
        cache.readGroup(groups[next], 1L);
        next = (next + 1) % groups.length;
        cache.writeLarge(h.newWindow(), LARGE_UNITS);
      }
    }

    /** Work items it takes to read every group once. */
    int cycle() {
      return groups.length;
    }
  }

  /**
   * Traffic in which three work items out of four read one small-cell group each, cycling over a
   * fixed set, and the fourth uses one of a few big, warm large cells, also in turn. Plain LRU
   * keeps all the large cells cached and has room left for most, but not all, of the groups, so
   * every group read is a (small) fetch. A bonus that makes the groups outlast the large cells
   * keeps all the groups instead, at the price of one large cell. Three quarters of the fetch
   * rounds go away; but if the large cells are read, rather than overwritten, each use of one
   * becomes a fetch of {@link #LARGE_UNITS} sample units.
   */
  private static final class DisplacingWorkload {
    static final long LARGE_UNITS = 28L;
    final ModelCache cache;
    final long[] groups;
    final long[] larges;
    final boolean largeCellsAreRead;
    int nextGroup;
    int nextLarge;
    long workItem;

    DisplacingWorkload(Harness h, ModelCache cache, boolean largeCellsAreRead) {
      this.cache = cache;
      this.largeCellsAreRead = largeCellsAreRead;
      assertTrue("budgetUnits=" + h.budgetUnits, h.budgetUnits >= 256L);
      // For a budget of 512 units: 15 large cells of 28 units and 110 groups of one unit, 18
      // units more than fit.
      this.larges = h.newWindows((int) (h.budgetUnits * 15L / 512L));
      this.groups = h.newWindows((int) (h.budgetUnits * 110L / 512L));
    }

    void run(int workItems) {
      for (int i = 0; i < workItems; i++) {
        cache.beginWorkItem();
        if (workItem++ % 4L != 3L) {
          cache.readGroup(groups[nextGroup], 1L);
          nextGroup = (nextGroup + 1) % groups.length;
        } else {
          if (largeCellsAreRead) {
            cache.readLarge(larges[nextLarge], LARGE_UNITS);
          } else {
            cache.writeLarge(larges[nextLarge], LARGE_UNITS);
          }
          nextLarge = (nextLarge + 1) % larges.length;
        }
      }
    }

    /** Work items it takes to read every group once. */
    int cycle() {
      return groups.length * 4 / 3 + 1;
    }
  }

  /** Runs intervals until the bonus has not changed for a few of them, and returns its levels. */
  private static List<Integer> runUntilSettled(Harness h, Runnable interval, int maxIntervals) {
    List<Integer> levels = new ArrayList<>();
    int unchanged = 0;
    for (int i = 0; i < maxIntervals && unchanged < 5; i++) {
      int before = h.level();
      interval.run();
      h.endInterval();
      levels.add(h.level());
      unchanged = h.level() == before ? unchanged + 1 : 0;
    }
    assertTrue("The bonus kept changing: " + levels, unchanged >= 5);
    return levels;
  }

  /** Asserts that the bonus moved one level at a time and never in the given wrong direction. */
  private static void assertSingleSteps(List<Integer> levels, int from, boolean upwards) {
    int previous = from;
    for (int level : levels) {
      int step = level - previous;
      assertTrue(
          "Expected single " + (upwards ? "upward" : "downward") + " steps: " + levels,
          step == 0 || step == (upwards ? 1 : -1));
      previous = level;
    }
  }

  @Test
  public void testCountsTheWorkItemsInWhichTheCacheItselfHadToFetch() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    assertEquals(0L, fetchedWorkItems(h.tuner));

    // One work item, however many of the nodes it touched had to be fetched.
    h.tuner.beginWorkItem();
    h.large(h.newWindow(), 1L, READ_FETCHED);
    h.large(h.newWindow(), 2L, READ_FETCHED);
    h.group(h.newWindow(), 1L, READ_FETCHED);
    // A work item is counted once it is over.
    assertEquals(0L, fetchedWorkItems(h.tuner));
    h.tuner.beginWorkItem();
    assertEquals(1L, fetchedWorkItems(h.tuner));

    // Work items that only wrote state, or read what the cache held, are not counted.
    for (ReadIndication read : new ReadIndication[] {NOT_READ, UNTRACKED, READ}) {
      h.large(h.newWindow(), 1L, read);
      h.group(h.newWindow(), 1L, read);
      h.tuner.beginWorkItem();
    }
    assertEquals(1L, fetchedWorkItems(h.tuner));

    // The cache's fetches are counted on all of its traffic, not only on the sampled part of it.
    long unsampled = 0L;
    long cut = 0L;
    for (int i = 0; cut < h.unit / 2L; i++) {
      assertTrue("No window has a cut in the upper half of the range", i < 10_000);
      unsampled = TieredCachePolicy.mix64(2_000L + i);
      cut = h.tuner.cutFor(unsampled);
    }
    int nodesBefore = h.tuner.shadowNodeCount(0);
    h.tuner.accessGroup(unsampled, cut, cut, READ_FETCHED, false);
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(unsampled, 3, cut, READ_FETCHED, false);
    h.tuner.beginWorkItem();
    assertEquals(nodesBefore, h.tuner.shadowNodeCount(0));
    assertEquals(3L, fetchedWorkItems(h.tuner));
  }

  @Test
  public void testStepsUpOneLevelPerIntervalWhileBonusSavesFetchRoundsForFree() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    ChurnWorkload workload = new ChurnWorkload(h, cache);
    int perInterval = Math.max(2 * workload.cycle(), 2 * MIN_WORK_ITEMS);

    List<Integer> levels = runUntilSettled(h, () -> workload.run(perInterval), 40);

    // The bonus was adopted, and one level per interval.
    int adopted = h.level();
    assertTrue("levels=" + levels + " " + h.tuner.describe(), adopted > 0);
    assertSingleSteps(levels, 0, true);
    String described = h.tuner.describe();
    assertTrue(described, described.contains(" stepsUp=" + adopted + " stepsDown=0 "));

    // It is the smallest candidate that keeps the groups cached: its shadow needed far fewer
    // fetch rounds than plain LRU did, for no more bytes, and no smaller candidate did.
    double baseRounds = h.tuner.shadowRounds(0);
    assertTrue(described, baseRounds > 5.0 * workload.cycle());
    assertTrue(described, h.tuner.shadowRounds(adopted) < 0.5 * baseRounds);
    assertTrue(described, h.tuner.shadowBytes(adopted) <= h.tuner.shadowBytes(0));
    for (int k = 1; k < adopted; k++) {
      assertTrue(described, h.tuner.shadowRounds(k) > 0.9 * baseRounds);
    }
    // And so, below that level, the cache had to fetch a group in every work item.
    long intervalsBelowAdopted = levels.indexOf(adopted) + 1L;
    assertTrue(described, cache.fetchingWorkItems() >= intervalsBelowAdopted * perInterval);

    // While the traffic stays as it is, so does the bonus. The cache keeps all the groups now and
    // fetches nothing any more, so every round that the plain-LRU shadow still counts is on state
    // the cache holds. That is what the bonus is for, and no reason to give it up.
    long fetchingWorkItems = cache.fetchingWorkItems();
    long unconfirmed = unconfirmedRounds(h.tuner);
    for (int i = 0; i < 10; i++) {
      workload.run(perInterval);
      h.endInterval();
      assertEquals(adopted, h.level());
    }
    assertEquals(fetchingWorkItems, cache.fetchingWorkItems());
    assertEquals(fetchingWorkItems, fetchedWorkItems(h.tuner));
    assertEquals(
        (long) (h.tuner.shadowRounds(0) - baseRounds), unconfirmedRounds(h.tuner) - unconfirmed);
  }

  @Test
  public void testBonusIsNotAdoptedWhenThePlainLruShadowEvictsWhatTheCacheStillHolds() {
    for (boolean cacheHasRoomToSpare : new boolean[] {false, true}) {
      Harness h = new Harness(WORKLOAD_BUDGET, 0L);
      // The same traffic through a cache of the size the tuner was created for, and through one
      // that in fact has twice that room, so that it never loses a group.
      ModelCache cache =
          new ModelCache(h, cacheHasRoomToSpare ? 2L * h.budgetUnits : h.budgetUnits);
      ChurnWorkload workload = new ChurnWorkload(h, cache);
      // The pipeline creates the groups itself, so that neither cache has to fetch them at first.
      for (long group : workload.groups) {
        cache.beginWorkItem();
        cache.writeGroup(group, 1L);
      }
      int perInterval = Math.max(2 * workload.cycle(), 2 * MIN_WORK_ITEMS);
      int intervals = 25;
      int highestLevel = 0;
      // What the plain-LRU shadow counted while no bonus was applied.
      double roundsAtPlainLru = 0.0;
      long unconfirmedAtPlainLru = 0L;
      for (int i = 0; i < intervals; i++) {
        boolean plainLru = h.level() == 0;
        workload.run(perInterval);
        if (plainLru) {
          roundsAtPlainLru = h.tuner.shadowRounds(0);
          unconfirmedAtPlainLru = unconfirmedRounds(h.tuner);
        }
        h.endInterval();
        highestLevel = Math.max(highestLevel, h.level());
      }
      String described = "cacheHasRoomToSpare=" + cacheHasRoomToSpare + " " + h.tuner.describe();

      // Either way the shadows, which assume the size the tuner was created for, make a case for
      // the bonus: plain LRU needs a fetch round in nearly every work item, the top level hardly
      // any, and no more bytes.
      assertTrue(described, h.tuner.shadowRounds(0) > 0.9 * intervals * perInterval);
      assertTrue(described, h.tuner.shadowRounds(TOP) < 0.1 * h.tuner.shadowRounds(0));
      assertTrue(described, h.tuner.shadowBytes(TOP) <= h.tuner.shadowBytes(0));
      assertTrue(described, roundsAtPlainLru > 0.0);

      if (cacheHasRoomToSpare) {
        // But this cache never evicted a group, and served every read from what it held: all of
        // the plain-LRU shadow's rounds are on state that the cache still held. While no bonus is
        // applied that shadow is supposed to model the cache; one that evicts what the cache
        // keeps does not, and nothing is adopted on the strength of it.
        assertEquals(described, 0L, cache.fetchingWorkItems());
        assertEquals(described, (long) roundsAtPlainLru, unconfirmedAtPlainLru);
        assertEquals(described, 0, highestLevel);
        assertTrue(described, described.contains(" stepsUp=0 stepsDown=0 "));
      } else {
        // This cache evicted, and then had to fetch, just what its plain-LRU shadow did. None of
        // that shadow's rounds was on state the cache still held, and the bonus was adopted.
        assertTrue(described, cache.fetchingWorkItems() > 0L);
        assertEquals(described, 0L, unconfirmedAtPlainLru);
        assertTrue(described, highestLevel > 0);
        assertEquals(described, highestLevel, h.level());
      }
    }
  }

  @Test
  public void testRoundsOnLargeCellsTheCacheEvictedTooDoNotDiscreditThePlainLruShadow() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    // Four work items out of five use one of many large cells whose state does not track reads,
    // in turn. Neither the cache nor any shadow keeps such a cell until its turn comes again, and
    // every shadow counts its return as a fetch round, since its contents may well have been
    // read; the cache cannot tell. Every fifth work item reads one of a set of small groups, also
    // in turn, which plain LRU has evicted by then as well, and which the cache therefore has to
    // fetch.
    long[] larges = h.newWindows((int) (h.budgetUnits * 200L / 512L));
    long[] groups = h.newWindows((int) (h.budgetUnits * 50L / 512L));
    int perInterval = Math.max(6 * larges.length, 2 * MIN_WORK_ITEMS);
    int intervals = 25;
    int nextLarge = 0;
    int nextGroup = 0;
    // What the plain-LRU shadow counted while no bonus was applied.
    double roundsAtPlainLru = 0.0;
    long unconfirmedAtPlainLru = 0L;
    for (int i = 0; i < intervals * perInterval; i++) {
      cache.beginWorkItem();
      if (i % 5 == 4) {
        cache.readGroup(groups[nextGroup], 1L);
        nextGroup = (nextGroup + 1) % groups.length;
      } else {
        cache.useUntrackedLarge(larges[nextLarge], 4L);
        nextLarge = (nextLarge + 1) % larges.length;
      }
      if (i % perInterval == perInterval - 1) {
        if (h.level() == 0) {
          roundsAtPlainLru = h.tuner.shadowRounds(0);
          unconfirmedAtPlainLru = unconfirmedRounds(h.tuner);
        }
        h.endInterval();
      }
    }
    String described = h.tuner.describe();

    // Every node is tracked exactly, so nothing is wrong with the sample. Plain LRU needed a
    // fetch round in nearly every work item; a bonus would have kept the groups cached, which
    // saves the fifth of those rounds that the cache itself reported as fetches, and bytes too.
    assertTrue(described, h.tuner.shadowRounds(0) > 0.95 * intervals * perInterval);
    assertTrue(described, h.tuner.shadowRounds(TOP) < 0.85 * h.tuner.shadowRounds(0));
    assertTrue(described, h.tuner.shadowBytes(TOP) < h.tuner.shadowBytes(0));
    // The cache reported a fetch in only one of five work items.
    assertTrue(described, cache.fetchingWorkItems() > 0L);
    assertTrue(described, fetchedWorkItems(h.tuner) < 0.25 * intervals * perInterval);

    // The cache cannot vouch for the rounds on the large cells. But it had evicted those cells
    // just as its plain-LRU shadow had, so they are no sign of a sample gone wrong, and no
    // reason to distrust the saving: the bonus is adopted.
    assertTrue(described, roundsAtPlainLru > 0.5 * perInterval);
    assertEquals(described, 0L, unconfirmedAtPlainLru);
    assertTrue(described, h.level() > 0);
  }

  @Test
  public void testSavingObservedOnASingleSampledNodeIsNotActedOn() {
    for (boolean singleObservation : new boolean[] {true, false}) {
      Harness h = new Harness(WORKLOAD_BUDGET, 0L);
      // Five hundred small groups of the same size. Either they are so small that the tuner
      // samples one of them, which stands for all five hundred, or they are a hundred times
      // bigger, and it samples a hundred that stand for five each.
      int population = 500;
      int sampled = singleObservation ? 1 : 100;
      long held = h.unit * sampled / population;
      long[] groups = new long[population];
      int tracked = 0;
      int untracked = 0;
      for (long i = 0; tracked + untracked < population; i++) {
        assertTrue("Not enough windows with a suitable cut", i < 1_000_000L);
        long window = TieredCachePolicy.mix64(3_000_000L + i);
        boolean isTracked = held > h.tuner.cutFor(window);
        if (isTracked ? tracked < sampled : untracked < population - sampled) {
          groups[tracked + untracked] = window;
          tracked += isTracked ? 1 : 0;
          untracked += isTracked ? 0 : 1;
        }
      }
      Runnable fetchEveryGroup =
          () -> {
            for (long group : groups) {
              h.tuner.beginWorkItem();
              h.tuner.accessGroup(group, held, held, READ_FETCHED, false);
            }
          };

      // The cache fetches every group, then enough new large cells to make it, and its plain-LRU
      // shadow, evict them all again, and then every group once more.
      long newLargeCells = h.budgetUnits + 100L;
      fetchEveryGroup.run();
      for (long i = 0; i < newLargeCells; i++) {
        h.tuner.beginWorkItem();
        h.large(h.newWindow(), 1L, READ_FETCHED);
      }
      for (long group : groups) {
        h.tuner.evictedGroup(group);
      }
      fetchEveryGroup.run();

      // The shadows' estimates are the same in both cases, and right. Plain LRU needed a fetch
      // round in every work item, as the cache did; a bonus would have saved the second fetch of
      // every group, nearly a third of all rounds, and some bytes with it.
      String described = "singleObservation=" + singleObservation + " " + h.tuner.describe();
      double baseRounds = h.tuner.shadowRounds(0);
      double savedRounds = baseRounds - h.tuner.shadowRounds(TOP);
      assertEquals(described, 2.0 * population + newLargeCells, baseRounds, 0.01 * population);
      assertEquals(described, population, savedRounds, 0.01 * population);
      assertTrue(described, h.tuner.shadowBytes(TOP) < h.tuner.shadowBytes(0));
      h.tuner.beginWorkItem();
      assertEquals(described, 2L * population + newLargeCells, fetchedWorkItems(h.tuner));

      h.endInterval();
      if (singleObservation) {
        // But here the whole saving was observed on one node, in one work item, and that could
        // as well be chance: it is not acted on, then or later.
        assertEquals(described, 0, h.level());
        for (int i = 0; i < 10; i++) {
          for (int j = 0; j < 2 * MIN_WORK_ITEMS; j++) {
            h.tuner.beginWorkItem();
            h.large(h.newWindow(), 1L, READ_FETCHED);
          }
          h.endInterval();
          assertEquals(described, 0, h.level());
        }
      } else {
        // Observed on a hundred nodes in as many work items, it is.
        assertEquals(described, 1, h.level());
      }
    }
  }

  @Test
  public void testStepNeedsAFullIntervalAndEnoughSampledWorkItems() {
    // The level the bonus settles at under this traffic if it is evaluated every interval.
    Harness settled = new Harness(WORKLOAD_BUDGET, 0L);
    ChurnWorkload settledWorkload = new ChurnWorkload(settled, new ModelCache(settled));
    runUntilSettled(
        settled,
        () -> settledWorkload.run(Math.max(2 * settledWorkload.cycle(), 2 * MIN_WORK_ITEMS)),
        40);
    int adopted = settled.level();
    assertTrue(adopted > 0);

    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ChurnWorkload workload = new ChurnWorkload(h, new ModelCache(h));
    // Plenty of evidence that a bonus pays, gathered without ever evaluating it.
    workload.run(10 * Math.max(workload.cycle(), MIN_WORK_ITEMS));
    assertTrue(h.tuner.shadowRounds(adopted) < 0.5 * h.tuner.shadowRounds(0));
    assertEquals(0, h.level());

    // Not before a whole interval has passed since the tuner started ...
    h.nowNanos += INTERVAL_NANOS - 1L;
    h.tuner.maybeStep(h.nowNanos);
    assertEquals(0, h.level());
    // ... and then only one level, however strong the evidence.
    h.nowNanos += 1L;
    h.tuner.maybeStep(h.nowNanos);
    assertEquals(1, h.level());
    h.tuner.maybeStep(h.nowNanos);
    h.tuner.maybeStep(h.nowNanos + INTERVAL_NANOS - 1L);
    assertEquals(1, h.level());

    // Nor before enough work items have been sampled since the last evaluation, however much
    // time has passed.
    workload.run(MIN_WORK_ITEMS - 1);
    h.nowNanos += 100L * INTERVAL_NANOS;
    h.tuner.maybeStep(h.nowNanos);
    assertEquals(1, h.level());
    workload.run(1);
    h.tuner.maybeStep(h.nowNanos);
    assertEquals(Math.min(2, adopted), h.level());
  }

  @Test
  public void testBytesGuardKeepsPlainLruWhenBonusWouldTradeRoundsForBytes() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    // The large cells are read, so that a cache that evicts one has to fetch it back.
    DisplacingWorkload workload = new DisplacingWorkload(h, cache, true);
    int perInterval = Math.max(4 * workload.cycle(), 2 * MIN_WORK_ITEMS);

    for (int i = 0; i < 25; i++) {
      workload.run(perInterval);
      h.endInterval();
      assertEquals("interval " + i + ": " + h.tuner.describe(), 0L, h.tuner.bonusBytes());
    }
    String described = h.tuner.describe();
    assertTrue(described, described.contains(" stepsUp=0 stepsDown=0 "));

    // The plain-LRU shadow cannot be faulted: with no bonus applied and every node at least a
    // sample unit big it models the cache exactly. It counted a fetch round for precisely the
    // work items in which the cache had to fetch, and none on state that the cache still held.
    assertTrue(described, cache.fetchingWorkItems() > 10L * workload.cycle());
    assertEquals(described, (double) cache.fetchingWorkItems(), h.tuner.shadowRounds(0), EXACT);
    assertEquals(described, cache.fetchingWorkItems(), fetchedWorkItems(h.tuner));
    assertEquals(described, 0L, unconfirmedRounds(h.tuner));

    // It is the bytes that held the bonus back: the top level's shadow needed far fewer fetch
    // rounds than plain LRU did, but fetched several times the bytes.
    assertTrue(described, h.tuner.shadowRounds(TOP) < 0.6 * h.tuner.shadowRounds(0));
    assertTrue(described, h.tuner.shadowBytes(TOP) > 3.0 * h.tuner.shadowBytes(0));
  }

  @Test
  public void testSameTrafficIsAdoptedWhenTheBytesAreNotAtStake() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    // As in the test above, except that the large cells are overwritten instead of being read, so
    // that a cache that evicts one never has to fetch it back.
    DisplacingWorkload workload = new DisplacingWorkload(h, cache, false);
    int perInterval = Math.max(4 * workload.cycle(), 2 * MIN_WORK_ITEMS);

    List<Integer> levels = runUntilSettled(h, () -> workload.run(perInterval), 40);

    String described = h.tuner.describe();
    assertEquals(described + " " + levels, TOP, h.level());
    assertSingleSteps(levels, 0, true);
    assertTrue(described, h.tuner.shadowRounds(TOP) < 0.6 * h.tuner.shadowRounds(0));
    assertTrue(described, h.tuner.shadowBytes(TOP) < h.tuner.shadowBytes(0));

    // With the bonus the cache keeps every group, and fetches nothing at all.
    long fetchingWorkItems = cache.fetchingWorkItems();
    assertTrue(described, fetchingWorkItems > 0L);
    for (int i = 0; i < 10; i++) {
      workload.run(perInterval);
      h.endInterval();
      assertEquals(TOP, h.level());
    }
    assertEquals(fetchingWorkItems, cache.fetchingWorkItems());
  }

  @Test
  public void testStepsBackToPlainLruWhenTheEvidenceDisappears() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    ChurnWorkload workload = new ChurnWorkload(h, cache);
    int perInterval = Math.max(2 * workload.cycle(), 2 * MIN_WORK_ITEMS);
    runUntilSettled(h, () -> workload.run(perInterval), 40);
    int adopted = h.level();
    assertTrue(adopted > 0);

    // The pressure goes away: every work item now reads one of a handful of groups that the cache
    // and every shadow keep, so that no candidate needs a fetch any more.
    long[] warm = h.newWindows(8);
    Runnable quiet =
        () -> {
          for (int i = 0; i < 2 * MIN_WORK_ITEMS; i++) {
            cache.beginWorkItem();
            cache.readGroup(warm[i % warm.length], 1L);
          }
        };
    quiet.run();
    double baseRounds = h.tuner.shadowRounds(0);
    double topRounds = h.tuner.shadowRounds(TOP);
    long fetchingWorkItems = cache.fetchingWorkItems();

    List<Integer> levels = new ArrayList<>();
    for (int i = 0; i < 100 && h.level() > 0; i++) {
      quiet.run();
      h.endInterval();
      levels.add(h.level());
    }
    // With nothing left to show for it, the bonus is given up again, one level per interval.
    assertEquals("levels=" + levels + " " + h.tuner.describe(), 0, h.level());
    assertSingleSteps(levels, adopted, false);
    String described = h.tuner.describe();
    assertTrue(
        described, described.contains(" stepsUp=" + adopted + " stepsDown=" + adopted + " "));
    assertEquals(baseRounds, h.tuner.shadowRounds(0), EXACT);
    assertEquals(topRounds, h.tuner.shadowRounds(TOP), EXACT);
    assertEquals(fetchingWorkItems, cache.fetchingWorkItems());

    // And it stays at plain LRU while nothing happens.
    for (int i = 0; i < 10; i++) {
      quiet.run();
      h.endInterval();
      assertEquals(0, h.level());
    }
  }

  @Test
  public void testStepsBackWhenTheBonusStartsCostingBytes() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    ChurnWorkload churn = new ChurnWorkload(h, cache);
    int churnPerInterval = Math.max(2 * churn.cycle(), 2 * MIN_WORK_ITEMS);
    runUntilSettled(h, () -> churn.run(churnPerInterval), 40);
    int adopted = h.level();
    assertTrue(adopted > 0);

    // The traffic changes to one in which retaining small groups pushes out warm large cells
    // that then have to be fetched back.
    DisplacingWorkload displacing = new DisplacingWorkload(h, cache, true);
    int perInterval = Math.max(4 * displacing.cycle(), 2 * MIN_WORK_ITEMS);
    List<Integer> levels = new ArrayList<>();
    for (int i = 0; i < 100 && h.level() > 0; i++) {
      displacing.run(perInterval);
      h.endInterval();
      levels.add(h.level());
    }
    assertEquals("levels=" + levels + " " + h.tuner.describe(), 0, h.level());
    assertSingleSteps(levels, adopted, false);
    for (int i = 0; i < 10; i++) {
      displacing.run(perInterval);
      h.endInterval();
      assertEquals(0, h.level());
    }
  }

  @Test
  public void testClockIsOnlyCheckedOccasionally() {
    TieredCacheBonusTuner tuner = new TieredCacheBonusTuner(WORKLOAD_BUDGET, 0L);
    // The caller reads the clock once every so many persists, at a fixed period.
    int period = 0;
    for (int i = 1; period == 0; i++) {
      assertTrue("dueForClockCheck() never returned true", i <= 1_000_000);
      if (tuner.dueForClockCheck()) {
        period = i;
      }
    }
    assertTrue("period=" + period, period > 1);
    for (int round = 0; round < 3; round++) {
      for (int i = 1; i < period; i++) {
        assertFalse(tuner.dueForClockCheck());
      }
      assertTrue(tuner.dueForClockCheck());
    }
  }

  @Test
  public void testSingleWindowRepeatedHitsCannotPassThreeSigma() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    // One sampled small window (cut == 0) hit repeatedly across work items and intervals. Because
    // inclusion in the sample is per window rather than per work item, all repeated disagreements
    // on this one window fall into a single variance bucket (z == 1.0 < 3.0) and cannot adopt.
    long window = 5L;
    assertEquals(0L, h.tuner.cutFor(window));
    long held = h.unit / 10L;

    // Seed and make the group proven, then repeatedly let plain LRU evict it while bonus shadows
    // keep it, accumulating > 30 disagreements on the same single window.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(window, held, held, READ_FETCHED, false);
    for (int interval = 0; interval < 6; interval++) {
      for (int rep = 0; rep < 6; rep++) {
        // Churn enough large cells to push the group out of plain LRU while top bonus retains it.
        for (long i = 0; i < h.budgetUnits + 4L; i++) {
          h.tuner.beginWorkItem();
          h.large(h.newWindow(), 1L, READ_FETCHED);
        }
        h.tuner.evictedGroup(window);
        h.tuner.beginWorkItem();
        h.tuner.accessGroup(window, held, held, READ_FETCHED, false);
      }
      h.endInterval();
      assertEquals(
          "Single sampled window must not pass 3-sigma on interval "
              + interval
              + ": "
              + h.tuner.describe(),
          0,
          h.level());
    }
    // Confirm the saving itself was large (> 30 * 10 = 300 rounds), yet variance blocked adoption.
    assertTrue(h.tuner.describe(), h.tuner.shadowRounds(0) - h.tuner.shadowRounds(TOP) > 250.0);
  }

  @Test
  public void testLargeCellFlushWithCoLocatedGhostGroupDoesNotChargePhantomGroupMiss() {
    long window = 5L;
    long groupHeld = 300L;
    long groupReadBytes = 10L;
    for (ReadIndication flushRead : new ReadIndication[] {READ, READ_FETCHED}) {
      Harness h = new Harness(SMALL_BUDGET, 0L);
      assertEquals(0L, h.tuner.cutFor(window));
      // Seed a proven small group and churn so plain LRU evicts the small group while keeping a
      // freshly written large cell on the same window (top bonus keeps the small group and evicts
      // the large cell once we churn again).
      h.tuner.beginWorkItem();
      h.tuner.accessGroup(window, groupHeld, groupHeld, READ_FETCHED, false);
      // Push group out of plain LRU (shadows[0]), leaving it as a ghost there while live in TOP.
      for (long i = 0; i < h.budgetUnits + 2L; i++) {
        h.writeNewLarge();
      }
      // Write a large cell on the same window, keeping it live in shadows[0] while the small group
      // remains an evicted ghost in shadows[0].
      h.tuner.beginWorkItem();
      h.tuner.accessLarge(window, 0, 2L * h.unit, NOT_READ, true);
      double roundsBefore = h.tuner.shadowRounds(0);
      double bytesBefore = h.tuner.shadowBytes(0);

      // Flush large cell into the small group: removeLarge handles the large cell (0 rounds in
      // shadows[0] since live) and the cache strips its read from accessGroup (NOT_READ).
      h.tuner.beginWorkItem();
      assertTrue(h.tuner.removeLarge(window, 0, flushRead));
      h.tuner.accessGroup(window, groupHeld, 0L, NOT_READ, true);
      assertEquals(
          "flushRead=" + flushRead + " must not charge phantom small-group miss",
          0.0,
          h.tuner.shadowRounds(0) - roundsBefore,
          EXACT);
      assertEquals(
          "flushRead=" + flushRead + " must not charge phantom small-group bytes",
          0.0,
          h.tuner.shadowBytes(0) - bytesBefore,
          EXACT);

      // Now test when BOTH the large cell AND the small group are evicted ghosts in shadows[0]:
      // flushing the large cell must charge ONLY 1.0 round and 2.0 * unit bytes (the large cell),
      // never an extra scaled small-group miss on top.
      Harness bothGhost = new Harness(SMALL_BUDGET, 0L);
      bothGhost.tuner.beginWorkItem();
      bothGhost.tuner.accessGroup(window, groupHeld, groupHeld, READ_FETCHED, false);
      bothGhost.tuner.beginWorkItem();
      bothGhost.tuner.accessLarge(window, 0, 2L * bothGhost.unit, NOT_READ, true);
      bothGhost.flush();
      double ghostRoundsBefore = bothGhost.tuner.shadowRounds(0);
      double ghostBytesBefore = bothGhost.tuner.shadowBytes(0);
      bothGhost.tuner.beginWorkItem();
      assertTrue(bothGhost.tuner.removeLarge(window, 0, flushRead));
      bothGhost.tuner.accessGroup(window, groupHeld, 0L, NOT_READ, true);
      assertEquals(
          "flushRead=" + flushRead + " should charge only the evicted large cell round",
          1.0,
          bothGhost.tuner.shadowRounds(0) - ghostRoundsBefore,
          EXACT);
      assertEquals(
          "flushRead=" + flushRead + " should charge only the evicted large cell bytes",
          2.0 * bothGhost.unit,
          bothGhost.tuner.shadowBytes(0) - ghostBytesBefore,
          EXACT * bothGhost.unit);
    }

    // Oversized drop with READ_FETCHED counts fetchedWorkItems and does NOT suppress a sibling
    // small group's READ_FETCHED in the same window.
    Harness drop = new Harness(SMALL_BUDGET, 0L);
    long unsampledWindow = 0L;
    for (long i = 1; i < 10_000L; i++) {
      long w = TieredCachePolicy.mix64(900_000L + i);
      if (drop.tuner.cutFor(w) > groupHeld) {
        unsampledWindow = w;
        break;
      }
    }
    drop.tuner.beginWorkItem();
    drop.tuner.removeLarge(unsampledWindow, 0, READ_FETCHED);
    drop.tuner.beginWorkItem();
    assertEquals(1L, fetchedWorkItems(drop.tuner));

    drop.tuner.accessLarge(window, 0, 2L * drop.unit, NOT_READ, false);
    drop.tuner.beginWorkItem();
    drop.tuner.removeLarge(window, 0, READ_FETCHED);
    drop.tuner.accessGroup(window, groupHeld, groupReadBytes, READ_FETCHED, false);
    double groupScale = drop.unit / (double) groupHeld;
    assertEquals(groupScale, drop.tuner.shadowRounds(0), EXACT);
    assertEquals(groupReadBytes * groupScale, drop.tuner.shadowBytes(0), EXACT);
  }

  @Test
  public void testMultiCellGroupNotReadBeforeReadIsOrderIndependent() {
    long window = 5L;
    Harness h = new Harness(SMALL_BUDGET, 0L);
    assertEquals(0L, h.tuner.cutFor(window));
    long smallHeld = h.unit / 8L;
    double smallScale = h.unit / (double) smallHeld;

    // Case A: node unknown (n == null, e.g. ghost trimmed). NOT_READ followed by READ_FETCHED in
    // the same work item must still count the READ_FETCHED miss.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(window, smallHeld, 0L, NOT_READ, false);
    h.tuner.accessGroup(window, smallHeld, 40L, READ_FETCHED, false);
    assertEquals(smallScale, h.tuner.shadowRounds(0), EXACT);
    assertEquals(40.0 * smallScale, h.tuner.shadowBytes(0), EXACT);

    // Case B: ghost group grows 4x on NOT_READ before sibling READ arrives -> miss must be scaled
    // by the smaller pre-write evicted size, not the enlarged post-write size.
    Harness grow = new Harness(SMALL_BUDGET, 0L);
    grow.tuner.beginWorkItem();
    grow.tuner.accessGroup(window, smallHeld, 0L, NOT_READ, false);
    grow.flush();
    grow.tuner.beginWorkItem();
    grow.tuner.accessGroup(window, 4L * smallHeld, 0L, NOT_READ, false);
    grow.tuner.accessGroup(window, 4L * smallHeld, 50L, READ, false);
    assertEquals(smallScale, grow.tuner.shadowRounds(0), EXACT);
    assertEquals(50.0 * smallScale, grow.tuner.shadowBytes(0), EXACT);

    // Case C: ghost group shrinks below cutFor on NOT_READ before sibling READ arrives -> must
    // still count the ghost miss instead of dropping the node early.
    Harness shrink = new Harness(SMALL_BUDGET, 0L);
    long cutWindow = 0L;
    long cut = 0L;
    for (long i = 1; i < 10_000L; i++) {
      long w = TieredCachePolicy.mix64(400_000L + i);
      long c = shrink.tuner.cutFor(w);
      if (c > shrink.unit / 4L && c < shrink.unit / 2L) {
        cutWindow = w;
        cut = c;
        break;
      }
    }
    assertTrue(cut > 0L);
    long aboveCut = cut + 100L;
    long belowCut = Math.max(1L, cut - 100L);
    double aboveScale = shrink.unit / (double) aboveCut;
    shrink.tuner.beginWorkItem();
    shrink.tuner.accessGroup(cutWindow, aboveCut, 0L, NOT_READ, false);
    shrink.flush();
    shrink.tuner.beginWorkItem();
    shrink.tuner.accessGroup(cutWindow, belowCut, 0L, NOT_READ, false);
    shrink.tuner.accessGroup(cutWindow, belowCut, 30L, READ, false);
    assertEquals(aboveScale, shrink.tuner.shadowRounds(0), EXACT);
    assertEquals(30.0 * aboveScale, shrink.tuner.shadowBytes(0), EXACT);
  }

  @Test
  public void testGrowingAppendOnlyLargeBagDoesNotHarmonicOvercount() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    int bagCount = 200;
    int steps = 20;
    long[] bags = h.newWindows(bagCount);

    // Grow each bag linearly from unit/20 to unit across 20 appendOnly steps, flushing the shadow
    // between steps so every bag becomes a ghost at the earliest step it crossed cutFor(w).
    for (int step = 1; step <= steps; step++) {
      long held = Math.max(1L, (h.unit * step) / steps);
      for (long bag : bags) {
        h.tuner.beginWorkItem();
        h.tuner.accessLarge(bag, 0, held, NOT_READ, true);
      }
      // Churn enough large cells to evict the bags before the next append.
      for (long i = 0; i < h.budgetUnits + 10L; i++) {
        h.writeNewLarge();
      }
    }

    // Finally read every bag once at full size (unit): true misses = 200 rounds / 200 * unit bytes.
    // Without updating ghost heldBytes on appendOnly growth, harmonic overcount was ~3.6x (~720).
    for (long bag : bags) {
      h.tuner.beginWorkItem();
      h.tuner.accessLarge(bag, 0, h.unit, READ_FETCHED, false);
    }
    assertEquals(
        "Growing appendOnly bags should have ~1.0x miss rounds, not harmonic overcount",
        (double) bagCount,
        h.tuner.shadowRounds(0),
        0.15 * bagCount);
    assertEquals(
        "Growing appendOnly bags should have ~1.0x miss bytes, not harmonic overcount",
        bagCount * (double) h.unit,
        h.tuner.shadowBytes(0),
        0.15 * bagCount * h.unit);
  }

  @Test
  public void testIdleGapDoesNotDisableBytesGuard() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    DisplacingWorkload workload = new DisplacingWorkload(h, cache, true);
    int perInterval = Math.max(4 * workload.cycle(), 2 * MIN_WORK_ITEMS);

    for (int i = 0; i < 15; i++) {
      workload.run(perInterval);
      // Simulate a 10,000-second idle gap before each evaluation.
      h.nowNanos += 1_000L * INTERVAL_NANOS;
      h.tuner.maybeStep(h.nowNanos);
      assertEquals(
          "Idle gap must not inject unbounded bytes slack on interval "
              + i
              + ": "
              + h.tuner.describe(),
          0L,
          h.tuner.bonusBytes());
    }
  }

  @Test
  public void testUnconfirmedRoundsFromAdoptedLevelDoNotBlockReAdoptionAfterStepDown() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    ChurnWorkload churn = new ChurnWorkload(h, cache);
    int perInterval = Math.max(2 * churn.cycle(), 2 * MIN_WORK_ITEMS);

    // Adopt a positive bonus and run for many intervals so shadows[0] accumulates plenty of
    // unconfirmed rounds while level > 0.
    runUntilSettled(h, () -> churn.run(perInterval), 40);
    int adopted = h.level();
    assertTrue(adopted > 0);
    for (int i = 0; i < 10; i++) {
      churn.run(perInterval);
      h.endInterval();
      assertEquals(adopted, h.level());
    }

    // Step back down to 0 via quiet traffic.
    long[] warm = h.newWindows(8);
    Runnable quiet =
        () -> {
          for (int i = 0; i < 2 * MIN_WORK_ITEMS; i++) {
            cache.beginWorkItem();
            cache.readGroup(warm[i % warm.length], 1L);
          }
        };
    for (int i = 0; i < 100 && h.level() > 0; i++) {
      quiet.run();
      h.endInterval();
    }
    assertEquals(0, h.level());

    // Immediately resume churn: stale level > 0 unconfirmed rounds must NOT block re-adoption.
    runUntilSettled(h, () -> churn.run(perInterval), 40);
    assertTrue("Expected re-adoption after step-down: " + h.tuner.describe(), h.level() > 0);
  }

  @Test
  public void testUpdateWeightDropTouchLiveGroupAndFilterSaturationRebuild() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long gGhost = h.newWindow();
    long lShrink = h.newWindow();

    // touchLiveGroup promotes a live node without resurrecting an evicted ghost.
    h.tuner.beginWorkItem();
    h.group(gGhost, 1L, NOT_READ);
    h.flush();
    h.tuner.beginWorkItem();
    h.tuner.touchLiveGroup(gGhost, h.unit, false);
    // Reading gGhost afterwards still sees it as an evicted ghost (1 miss).
    h.tuner.beginWorkItem();
    h.group(gGhost, 1L, READ);
    h.assertFetched(1.0, 1.0);

    // Live group touched via touchLiveGroup moves to MRU and survives a budget-1 churn.
    Harness liveH = new Harness(SMALL_BUDGET, 0L);
    long gLive2 = liveH.newWindow();
    liveH.tuner.beginWorkItem();
    liveH.group(gLive2, 1L, NOT_READ);
    for (long i = 0; i < liveH.budgetUnits - 2L; i++) {
      liveH.writeNewLarge();
    }
    liveH.tuner.beginWorkItem();
    liveH.tuner.touchLiveGroup(gLive2, liveH.unit, false);
    for (long i = 0; i < liveH.budgetUnits - 1L; i++) {
      liveH.writeNewLarge();
    }
    liveH.tuner.beginWorkItem();
    liveH.group(gLive2, 1L, READ);
    liveH.assertFetched(0.0, 0.0);

    // updateLargeWeight shrinks a live large cell so other nodes are not evicted unnecessarily.
    Harness shrinkH = new Harness(SMALL_BUDGET, 0L);
    shrinkH.tuner.beginWorkItem();
    shrinkH.large(lShrink, shrinkH.budgetUnits - 2L, NOT_READ);
    long companion = shrinkH.newWindow();
    shrinkH.tuner.beginWorkItem();
    shrinkH.large(companion, 1L, NOT_READ);
    shrinkH.tuner.updateLargeWeight(lShrink, 0, shrinkH.unit);
    // Shrinking freed (budgetUnits - 3) units: adding 2 new units must not evict companion.
    shrinkH.writeNewLarge();
    shrinkH.writeNewLarge();
    shrinkH.tuner.beginWorkItem();
    shrinkH.large(companion, 1L, READ);
    shrinkH.assertFetched(0.0, 0.0);

    // dropGroup and dropLarge silently remove nodes without advancing sampledWorkItems or rounds.
    int beforeCount = shrinkH.tuner.shadowNodeCount(0);
    shrinkH.tuner.dropLarge(lShrink, 0);
    assertEquals(beforeCount - 1, shrinkH.tuner.shadowNodeCount(0));
    long droppedGroup = shrinkH.newWindow();
    shrinkH.tuner.beginWorkItem();
    shrinkH.group(droppedGroup, 1L, NOT_READ);
    int withGroup = shrinkH.tuner.shadowNodeCount(0);
    shrinkH.tuner.dropGroup(droppedGroup);
    assertEquals(withGroup - 1, shrinkH.tuner.shadowNodeCount(0));

    // appendOnly on ghostsGone (!inCache): cache reports a blind append on a bag it now holds
    // (moving the evicted shadow ghost from ghostsGone back to ghostsInCache with inCache=true);
    // a subsequent READ from cache is an unconfirmed shadow miss of the grown size, whereas a
    // READ_FETCHED is confirmed.
    Harness gone = new Harness(SMALL_BUDGET, 0L);
    long bag = gone.newWindow();
    gone.tuner.beginWorkItem();
    gone.large(bag, 1L, NOT_READ);
    gone.tuner.evictedLarge(bag, 0);
    gone.flush();
    gone.tuner.beginWorkItem();
    gone.tuner.accessLarge(bag, 0, 3L * gone.unit, NOT_READ, true);
    gone.tuner.beginWorkItem();
    gone.tuner.accessLarge(bag, 0, 3L * gone.unit, READ, false);
    gone.assertFetched(1.0, 3.0);
    assertEquals(1L, unconfirmedRounds(gone.tuner));

    Harness goneFetched = new Harness(SMALL_BUDGET, 0L);
    long bag2 = goneFetched.newWindow();
    goneFetched.tuner.beginWorkItem();
    goneFetched.large(bag2, 1L, NOT_READ);
    goneFetched.tuner.evictedLarge(bag2, 0);
    goneFetched.flush();
    goneFetched.tuner.beginWorkItem();
    goneFetched.tuner.accessLarge(bag2, 0, 3L * goneFetched.unit, NOT_READ, true);
    goneFetched.tuner.beginWorkItem();
    goneFetched.tuner.accessLarge(bag2, 0, 3L * goneFetched.unit, READ_FETCHED, false);
    goneFetched.assertFetched(1.0, 3.0);
    assertEquals(0L, unconfirmedRounds(goneFetched.tuner));

    // High-churn filter saturation triggers mid-interval rebuild without dropping tracked nodes.
    Harness churn = new Harness(SMALL_BUDGET, 0L);
    long tracked = churn.newWindow();
    churn.tuner.beginWorkItem();
    churn.large(tracked, 1L, NOT_READ);
    for (int i = 0; i < 4_000; i++) {
      churn.writeNewLarge();
    }
    // Re-adding tracked after heavy churn still works cleanly.
    churn.tuner.beginWorkItem();
    churn.large(tracked, 1L, READ_FETCHED);
    assertTrue(churn.tuner.shadowRounds(0) >= 1.0);
  }

  @Test
  public void testMultiWindowLargeDemotionInOneWorkItemDoesNotClobberEarlierWindow() {
    long w1 = 5L;
    long w2 = 6L;
    long groupHeld = 300L;
    Harness h = new Harness(SMALL_BUDGET, 0L);
    assertEquals(0L, h.tuner.cutFor(w1));
    assertEquals(0L, h.tuner.cutFor(w2));

    // Seed ghost small groups AND live large cells on both w1 and w2.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(w1, groupHeld, groupHeld, READ_FETCHED, false);
    h.tuner.accessGroup(w2, groupHeld, groupHeld, READ_FETCHED, false);
    h.flush();
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(w1, 0, 2L * h.unit, NOT_READ, true);
    h.tuner.accessLarge(w2, 0, 2L * h.unit, NOT_READ, true);
    double roundsBefore = h.tuner.shadowRounds(0);
    double bytesBefore = h.tuner.shadowBytes(0);

    // One work item batches BOTH removeLarge calls before BOTH accessGroup calls (matching
    // TieredWindmillStateCache.persistDirty(), which passes NOT_READ once removeLarge returns
    // true). Neither window may charge a phantom group miss.
    h.tuner.beginWorkItem();
    assertTrue(h.tuner.removeLarge(w1, 0, READ_FETCHED));
    assertTrue(h.tuner.removeLarge(w2, 0, READ_FETCHED));
    h.tuner.accessGroup(w1, groupHeld, 0L, NOT_READ, true);
    h.tuner.accessGroup(w2, groupHeld, 0L, NOT_READ, true);
    assertEquals(0.0, h.tuner.shadowRounds(0) - roundsBefore, EXACT);
    assertEquals(0.0, h.tuner.shadowBytes(0) - bytesBefore, EXACT);
  }

  @Test
  public void testSingleWindowPenaltyOnBonusShadowIsNotSmearedAcrossBaselineBuckets() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    // One single sampled large window B (sub-sample-unit, cut == 0) that bonus shadows evict while
    // plain LRU keeps, paired with 100 distinct sampled small windows A_i that plain LRU evicts
    // while bonus shadows keep. Because B is one single sampled cluster, its negative contribution
    // must stay concentrated in B's variance bucket so the net difference cannot pass 3-sigma.
    long singleLarge = 5L;
    assertEquals(0L, h.tuner.cutFor(singleLarge));
    long smallHeld = h.unit / 12L;
    long largeHeld = smallHeld + h.unit / 200L; // slightly larger -> slightly smaller scale

    // Find 80 distinct small windows with cut == 0 (always sampled at smallHeld).
    long[] smalls = new long[80];
    int found = 0;
    for (long i = 10; found < smalls.length && i < 1_000_000L; i++) {
      long w = TieredCachePolicy.mix64(7_000_000L + i);
      if (h.tuner.cutFor(w) < smallHeld && w != singleLarge) {
        smalls[found++] = w;
      }
    }
    assertEquals(smalls.length, found);

    // Seed smalls as proven and singleLarge as live.
    for (long w : smalls) {
      h.tuner.beginWorkItem();
      h.tuner.accessGroup(w, smallHeld, smallHeld, READ_FETCHED, false);
    }
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(singleLarge, 0, largeHeld, NOT_READ, false);

    // Drive work items where shadows[0] misses smalls[i] (scale ~12) while shadows[TOP] misses
    // singleLarge (scale ~11.4): raw rounds saving is ~5% and bytes are equal, but ALL of TOP's
    // penalty comes from a single window, so true cluster z << 3.0.
    for (int interval = 0; interval < 6; interval++) {
      for (int i = 0; i < smalls.length; i++) {
        // Churn enough large cells to push smalls[i] out of plain LRU while keeping singleLarge
        // live in plain LRU and evicted in TOP.
        for (long c = 0; c < h.budgetUnits; c++) {
          h.writeNewLarge();
        }
        h.tuner.evictedGroup(smalls[i]);
        h.tuner.beginWorkItem();
        h.tuner.accessGroup(smalls[i], smallHeld, smallHeld, READ_FETCHED, false);
        h.tuner.accessLarge(singleLarge, 0, largeHeld, READ, false);
      }
      h.endInterval();
      assertEquals(
          "Single-window penalty must not be smeared across baseline buckets: "
              + h.tuner.describe(),
          0,
          h.level());
    }
  }

  @Test
  public void testQuietTrafficAfterBytesGuardStepDownDoesNotBounceBackUp() {
    Harness h = new Harness(WORKLOAD_BUDGET, 0L);
    ModelCache cache = new ModelCache(h);
    ChurnWorkload churn = new ChurnWorkload(h, cache);
    int churnPerInterval = Math.max(2 * churn.cycle(), 2 * MIN_WORK_ITEMS);
    runUntilSettled(h, () -> churn.run(churnPerInterval), 40);
    assertTrue(h.level() > 0);

    // Force step-down to level 0 via displacing workload (bytes guard fails).
    DisplacingWorkload displacing = new DisplacingWorkload(h, cache, true);
    int dispPerInterval = Math.max(4 * displacing.cycle(), 2 * MIN_WORK_ITEMS);
    for (int i = 0; i < 60 && h.level() > 0; i++) {
      displacing.run(dispPerInterval);
      h.endInterval();
    }
    assertEquals(0, h.level());

    // Immediately switch to completely quiet zero-miss traffic: must stay at level 0 and NEVER
    // bounce back to level 1 as smoothedBytes decays faster than smoothedBytesSlack.
    long[] warm = h.newWindows(8);
    for (int interval = 0; interval < 20; interval++) {
      for (int i = 0; i < 2 * MIN_WORK_ITEMS; i++) {
        cache.beginWorkItem();
        cache.readGroup(warm[i % warm.length], 1L);
      }
      h.endInterval();
      assertEquals(
          "Quiet zero-miss traffic after step-down must not bounce back up on interval "
              + interval
              + ": "
              + h.tuner.describe(),
          0,
          h.level());
    }
  }

  @Test
  public void testAppendOnlySmallGroupGhostStaysGhostUntilReadAndTrimsGhostCap() {
    // 1. Blind appends (both fixed-size combining compaction and growing small bag appends) on an
    // evicted SmallCellGroup ghost keep it a ghost until a subsequent read, preserving fetchBytes
    // and updating heldBytes to the high-water mark.
    long bagWin = 5L;
    long clearWin = 6L;
    long initialHeld = 300L;
    long grownHeld = 400L;
    Harness h = new Harness(SMALL_BUDGET, 0L);
    assertEquals(0L, h.tuner.cutFor(bagWin));
    assertEquals(0L, h.tuner.cutFor(clearWin));

    h.tuner.beginWorkItem();
    h.tuner.accessGroup(bagWin, initialHeld, 0L, NOT_READ, false, false);
    h.tuner.accessGroup(clearWin, initialHeld, 0L, NOT_READ, false, false);
    h.flush();

    // Fixed-size blind append (same weight) + growing blind append on bagWin: stays a ghost.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(bagWin, initialHeld, 0L, NOT_READ, false, true);
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(bagWin, grownHeld, 0L, NOT_READ, false, true);
    h.assertFetched(0.0, 0.0);

    // Non-append-only overwrite (e.g. user clear() + add()) on clearWin resurrects the ghost.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(clearWin, initialHeld, 0L, NOT_READ, false, false);

    // Subsequent read on bagWin counts the ghost miss at grownHeld's scale; clearWin is a hit.
    double expectedScale = h.unit / (double) grownHeld;
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(bagWin, grownHeld, 200L, READ, false, false);
    assertEquals(expectedScale, h.tuner.shadowRounds(0), EXACT);
    assertEquals(200.0 * expectedScale, h.tuner.shadowBytes(0), EXACT);

    h.tuner.beginWorkItem();
    h.tuner.accessGroup(clearWin, initialHeld, 150L, READ, false, false);
    assertEquals(expectedScale, h.tuner.shadowRounds(0), EXACT);
    assertEquals(200.0 * expectedScale, h.tuner.shadowBytes(0), EXACT);

    // 2. Moving appendOnly ghosts from ghostsGone -> ghostsInCache enforces the ghostsInCache cap
    // via trimGhosts() for both large and small nodes.
    Harness trimH = new Harness(SMALL_BUDGET, 0L);
    int cap = (int) (3L * trimH.budgetUnits + 128L);
    long[] bags = trimH.newWindows(cap);
    for (long bag : bags) {
      trimH.tuner.beginWorkItem();
      trimH.large(bag, 1L, NOT_READ);
      trimH.tuner.evictedLarge(bag, 0);
    }
    trimH.flush();
    for (long bag : bags) {
      trimH.tuner.beginWorkItem();
      trimH.tuner.accessLarge(bag, 0, 2L * trimH.unit, NOT_READ, true);
    }
    assertTrue(
        "shadowNodeCount=" + trimH.tuner.shadowNodeCount(0),
        trimH.tuner.shadowNodeCount(0) <= 4L * trimH.budgetUnits + 128L);
  }

  @Test
  public void testAsymmetricGhostTrimmedLargeDemotionChargesLargeScaleNotSmallGroupScale() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    // Seed half the shadow budget with tiny proven small groups (cut < 200B, 32x multiplier in
    // shadows[TOP], 1x in shadows[0]) so shadows[TOP] evicts large cells much earlier than
    // shadows[0].
    int smallCount = (int) (h.budgetUnits / 2L);
    long smallHeld = 200L;
    int seeded = 0;
    for (long i = 1; seeded < smallCount && i < 1_000_000L; i++) {
      long w = TieredCachePolicy.mix64(9_000_000L + i);
      if (h.tuner.cutFor(w) < smallHeld) {
        h.tuner.beginWorkItem();
        h.tuner.accessGroup(w, smallHeld, smallHeld, READ_FETCHED, false, false);
        seeded++;
      }
    }
    assertEquals(smallCount, seeded);

    // Write target large cell (cut == 0 so a demoted 200B group would also be sampled with a
    // huge scaleFor(200) multiplier if READ_FETCHED leaked to it).
    long target = 5L;
    assertEquals(0L, h.tuner.cutFor(target));
    h.tuner.beginWorkItem();
    h.tuner.accessLarge(target, 0, h.unit, NOT_READ, false);
    h.tuner.evictedLarge(target, 0);

    // Churn evicted large cells until shadows[TOP] has evicted target AND trimmed its ghost
    // from ghostsGone while shadows[0] still tracks target.
    int churn = 0;
    while (h.tuner.shadowTracksLarge(TOP, target, 0)) {
      assertTrue("shadows[TOP] never trimmed target ghost", churn < 500);
      long w = h.newWindow();
      h.tuner.beginWorkItem();
      h.tuner.accessLarge(w, 0, h.unit, NOT_READ, false);
      h.tuner.evictedLarge(w, 0);
      churn++;
    }
    assertTrue(
        "Expected shadows[0] to still track target while shadows[TOP] trimmed its ghost",
        h.tuner.shadowTracksLarge(0, target, 0));

    double topRoundsBefore = h.tuner.shadowRounds(TOP);
    double topBytesBefore = h.tuner.shadowBytes(TOP);
    double smallScale = h.unit / (double) smallHeld;
    assertTrue("smallScale=" + smallScale, smallScale > 4.0);

    // Demote target into its small group with READ_FETCHED: removeLarge returns true and charges
    // shadows[TOP] 1.0 round (large cell scale) and 1.0 * unit bytes, never inflating to
    // smallScale.
    h.tuner.beginWorkItem();
    assertTrue(h.tuner.removeLarge(target, 0, READ_FETCHED));
    h.tuner.accessGroup(target, smallHeld, 0L, NOT_READ, true, false);
    assertEquals(1.0, h.tuner.shadowRounds(TOP) - topRoundsBefore, EXACT);
    assertEquals((double) h.unit, h.tuner.shadowBytes(TOP) - topBytesBefore, EXACT);
  }

  @Test
  public void testUnsampledShrinkAndAppendOnlyDropGhostsSymmetricallyWithLiveNodes() {
    for (boolean viaUpdateWeight : new boolean[] {true, false}) {
      Harness h = new Harness(SMALL_BUDGET, 0L);
      // Seed half the budget with proven small groups so shadows[TOP] evicts a large cell to a
      // ghost while shadows[0] keeps it live.
      int smallCount = (int) (h.budgetUnits / 2L);
      long smallHeld = 200L;
      int seeded = 0;
      for (long i = 1; seeded < smallCount && i < 1_000_000L; i++) {
        long w = TieredCachePolicy.mix64(11_000_000L + i);
        if (h.tuner.cutFor(w) < smallHeld) {
          h.tuner.beginWorkItem();
          h.tuner.accessGroup(w, smallHeld, smallHeld, READ_FETCHED, false, false);
          seeded++;
        }
      }
      assertEquals(smallCount, seeded);

      // Find a window with cut near 0.5 * unit so initialHeld > cut and shrunkHeld <= cut.
      long target = 0L;
      long cut = 0L;
      for (long i = 1; i < 100_000L; i++) {
        long cand = TieredCachePolicy.mix64(13_000_000L + i);
        long c = h.tuner.cutFor(cand);
        if (c >= h.unit / 3L && c <= (2L * h.unit) / 3L) {
          target = cand;
          cut = c;
          break;
        }
      }
      assertTrue("cut=" + cut, cut > 0L);

      h.tuner.beginWorkItem();
      h.tuner.accessLarge(target, 0, cut + 100L, NOT_READ, false);
      // Churn enough large cells that shadows[TOP] evicts target to a ghost while shadows[0]
      // keeps target live (shadows[0] evicts the older small groups first).
      for (int i = 0; i < smallCount; i++) {
        h.writeNewLarge();
      }
      assertTrue(h.tuner.shadowTracksLarge(0, target, 0));
      assertTrue(h.tuner.shadowTracksLarge(TOP, target, 0));

      // Shrink below cut via either updateLargeWeight or appendOnly accessLarge: both live
      // (shadows[0]) and ghost (shadows[TOP]) must drop symmetrically so removeLarge does not
      // misclassify shadows[0]'s !sampled drop as a trimmed ghost miss.
      h.tuner.beginWorkItem();
      if (viaUpdateWeight) {
        h.tuner.updateLargeWeight(target, 0, cut);
      } else {
        h.tuner.accessLarge(target, 0, cut, NOT_READ, true);
      }
      assertFalse("viaUpdateWeight=" + viaUpdateWeight, h.tuner.shadowTracksLarge(0, target, 0));
      assertFalse("viaUpdateWeight=" + viaUpdateWeight, h.tuner.shadowTracksLarge(TOP, target, 0));

      double rounds0Before = h.tuner.shadowRounds(0);
      h.tuner.beginWorkItem();
      assertFalse(h.tuner.removeLarge(target, 0, READ));
      assertEquals(0.0, h.tuner.shadowRounds(0) - rounds0Before, EXACT);
    }
  }

  @Test
  public void testSmallGroupGhostReadMissPreservedOnRemovalAndSurvivingMigration() {
    Harness h = new Harness(SMALL_BUDGET, 0L);
    long wRemove = 5L;
    long wSurvive = 6L;
    assertEquals(0L, h.tuner.cutFor(wRemove));
    assertEquals(0L, h.tuner.cutFor(wSurvive));
    long groupHeld = 400L;
    double scale = h.unit / (double) groupHeld;

    // Seed two proven small groups, then churn enough large cells that shadows[0] evicts both to
    // ghosts while shadows[TOP] keeps both live.
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(wRemove, groupHeld, 0L, READ_FETCHED, false);
    h.tuner.accessGroup(wSurvive, groupHeld, 0L, READ_FETCHED, false);
    for (long i = 0; i < h.budgetUnits + 2L; i++) {
      h.writeNewLarge();
    }
    double rounds0Before = h.tuner.shadowRounds(0);
    double bytes0Before = h.tuner.shadowBytes(0);
    double roundsTopBefore = h.tuner.shadowRounds(TOP);

    // 1. Sole cell read and removed (promoted to LargeNode or dropped oversized): removeGroup
    // charges shadows[0] the ghost miss and 0 to shadows[TOP].
    h.tuner.beginWorkItem();
    h.tuner.removeGroup(wRemove, READ, 200L);
    assertEquals(scale, h.tuner.shadowRounds(0) - rounds0Before, EXACT);
    assertEquals(200.0 * scale, h.tuner.shadowBytes(0) - bytes0Before, EXACT);
    assertEquals(0.0, h.tuner.shadowRounds(TOP) - roundsTopBefore, EXACT);

    // 2. Cell read and migrated out of a surviving group: noteGhostGroupRead charges shadows[0]
    // without resurrecting the ghost (so a later read of the untouched sibling still misses).
    rounds0Before = h.tuner.shadowRounds(0);
    bytes0Before = h.tuner.shadowBytes(0);
    h.tuner.beginWorkItem();
    h.tuner.noteGhostGroupRead(wSurvive, READ, 150L);
    h.tuner.updateGroupWeight(wSurvive, 250L, false);
    assertEquals(scale, h.tuner.shadowRounds(0) - rounds0Before, EXACT);
    assertEquals(150.0 * scale, h.tuner.shadowBytes(0) - bytes0Before, EXACT);
    assertEquals(0.0, h.tuner.shadowRounds(TOP) - roundsTopBefore, EXACT);

    rounds0Before = h.tuner.shadowRounds(0);
    h.tuner.beginWorkItem();
    h.tuner.accessGroup(wSurvive, 250L, 100L, READ, false);
    assertEquals(scale, h.tuner.shadowRounds(0) - rounds0Before, EXACT);
    assertEquals(0.0, h.tuner.shadowRounds(TOP) - roundsTopBefore, EXACT);
  }
}
