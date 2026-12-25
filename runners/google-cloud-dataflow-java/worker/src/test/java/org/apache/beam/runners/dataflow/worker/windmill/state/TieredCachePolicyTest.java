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

import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.DEAD_WRITE;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.LARGE;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.LIST_COUNT;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.MAX_MULTIPLIER;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.SMALL_NEW;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.SMALL_PROVEN_BASE;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.SMALL_PROVEN_CLASSES;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.cellHash;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.fillMultipliers;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.mix64;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.pickVictim;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.smallList;
import static org.apache.beam.runners.dataflow.worker.windmill.state.TieredCachePolicy.windowHash;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link TieredCachePolicy}. */
@RunWith(JUnit4.class)
public class TieredCachePolicyTest {

  /** Age reported for a list that has no eviction candidate. */
  private static final long NONE = -1L;

  /** Returns candidate ages with the given (list, age) pairs set and no candidate elsewhere. */
  private static long[] ages(long... listAgePairs) {
    assertEquals(0, listAgePairs.length % 2);
    long[] ages = new long[LIST_COUNT];
    Arrays.fill(ages, NONE);
    for (int i = 0; i < listAgePairs.length; i += 2) {
      ages[(int) listAgePairs[i]] = listAgePairs[i + 1];
    }
    return ages;
  }

  /** Returns the multipliers {@link TieredCachePolicy#fillMultipliers} produces for a bonus. */
  private static double[] multipliers(long bonusBytes) {
    double[] out = new double[LIST_COUNT];
    // Poison the array so that a slot fillMultipliers forgets to write is noticed.
    Arrays.fill(out, Double.NaN);
    fillMultipliers(bonusBytes, out);
    return out;
  }

  /** Returns multipliers that are all 1 except for one list. */
  private static double[] multipliersWith(int list, double multiplier) {
    double[] out = new double[LIST_COUNT];
    Arrays.fill(out, 1.0);
    out[list] = multiplier;
    return out;
  }

  @Test
  public void testListLayout() {
    // pickVictim relies on this order: dead writes first, then large before any small list.
    assertEquals(0, DEAD_WRITE);
    assertTrue(DEAD_WRITE < LARGE);
    assertTrue(LARGE < SMALL_NEW);
    assertTrue(SMALL_NEW < SMALL_PROVEN_BASE);
    assertEquals(SMALL_PROVEN_BASE + SMALL_PROVEN_CLASSES, LIST_COUNT);
  }

  @Test
  public void testPickVictimWithoutCandidatesReturnsMinusOne() {
    for (long bonus : new long[] {0L, 4096L}) {
      assertEquals(-1, pickVictim(ages(), multipliers(bonus), false));
      assertEquals(-1, pickVictim(ages(), multipliers(bonus), true));
    }
  }

  @Test
  public void testPickVictimEvictsDeadWriteFirst() {
    // The dead-write tail is the youngest candidate of all, and still goes first, whatever the
    // protection state or the bonus.
    long[] ages = new long[LIST_COUNT];
    Arrays.fill(ages, 1_000_000L);
    ages[DEAD_WRITE] = 0L;
    for (long bonus : new long[] {0L, 1024L, Long.MAX_VALUE}) {
      assertEquals(DEAD_WRITE, pickVictim(ages, multipliers(bonus), false));
      assertEquals(DEAD_WRITE, pickVictim(ages, multipliers(bonus), true));
    }
    assertEquals(DEAD_WRITE, pickVictim(ages(DEAD_WRITE, 0L), multipliers(0L), false));
    // A dead write is evicted ahead of protected small state even when no other large exists.
    assertEquals(
        DEAD_WRITE, pickVictim(ages(DEAD_WRITE, 0L, SMALL_NEW, 50L), multipliers(0L), true));

    // Without a dead-write candidate the list is simply not considered.
    ages[DEAD_WRITE] = NONE;
    assertNotEquals(DEAD_WRITE, pickVictim(ages, multipliers(0L), false));
  }

  @Test
  public void testPickVictimIsLruAcrossListsWithEqualMultipliers() {
    double[] plain = multipliers(0L);

    // Whichever list holds the oldest tail is the victim.
    for (int oldest = LARGE; oldest < LIST_COUNT; oldest++) {
      long[] ages = ages();
      for (int list = LARGE; list < LIST_COUNT; list++) {
        ages[list] = 10L + list;
      }
      ages[oldest] = 100L;
      assertEquals(oldest, pickVictim(ages, plain, false));
    }

    // Evicting tail after tail yields one global oldest-first order over all lists.
    long[] ages =
        ages(
            LARGE,
            5L,
            SMALL_NEW,
            9L,
            SMALL_PROVEN_BASE,
            2L,
            SMALL_PROVEN_BASE + 1,
            7L,
            SMALL_PROVEN_BASE + 2,
            0L,
            SMALL_PROVEN_BASE + 3,
            12L,
            SMALL_PROVEN_BASE + 4,
            3L);
    int[] expectedOrder = {
      SMALL_PROVEN_BASE + 3,
      SMALL_NEW,
      SMALL_PROVEN_BASE + 1,
      LARGE,
      SMALL_PROVEN_BASE + 4,
      SMALL_PROVEN_BASE,
      SMALL_PROVEN_BASE + 2
    };
    for (int expected : expectedOrder) {
      assertEquals(expected, pickVictim(ages, plain, false));
      ages[expected] = NONE;
    }
    assertEquals(-1, pickVictim(ages, plain, false));

    // A single candidate is picked even at age zero.
    for (int list = LARGE; list < LIST_COUNT; list++) {
      assertEquals(list, pickVictim(ages(list, 0L), plain, false));
    }
  }

  @Test
  public void testPickVictimLargeWinsTies() {
    double[] plain = multipliers(0L);
    for (int small = SMALL_NEW; small < LIST_COUNT; small++) {
      assertEquals(LARGE, pickVictim(ages(LARGE, 4L, small, 4L), plain, false));
      // Everything touched in the current work item still ties in favour of large.
      assertEquals(LARGE, pickVictim(ages(LARGE, 0L, small, 0L), plain, false));
      // One tick of age is enough to break the tie either way.
      assertEquals(small, pickVictim(ages(LARGE, 4L, small, 5L), plain, false));
      assertEquals(LARGE, pickVictim(ages(LARGE, 5L, small, 4L), plain, false));
    }
    long[] allTied = new long[LIST_COUNT];
    Arrays.fill(allTied, 3L);
    allTied[DEAD_WRITE] = NONE;
    assertEquals(LARGE, pickVictim(allTied, plain, false));
  }

  @Test
  public void testPickVictimSkipsSmallOnlyWhenProtectedAndLargeCandidateExists() {
    double[] plain = multipliers(0L);
    long[] smallOlder = ages(LARGE, 1L, SMALL_NEW, 50L, SMALL_PROVEN_BASE, 60L);

    // Not protected: plain LRU, so the oldest small-cell group goes.
    assertEquals(SMALL_PROVEN_BASE, pickVictim(smallOlder, plain, false));
    // Protected and a large node can be evicted instead: small is skipped however old it is.
    assertEquals(LARGE, pickVictim(smallOlder, plain, true));

    // Protected but there is no large candidate: protection must not block eviction.
    long[] smallOnly = ages(SMALL_NEW, 50L, SMALL_PROVEN_BASE, 60L);
    assertEquals(SMALL_PROVEN_BASE, pickVictim(smallOnly, plain, true));
    assertEquals(SMALL_PROVEN_BASE, pickVictim(smallOnly, plain, false));

    // The same holds for every small list on its own.
    for (int small = SMALL_NEW; small < LIST_COUNT; small++) {
      assertEquals(LARGE, pickVictim(ages(LARGE, 0L, small, 1_000_000L), plain, true));
      assertEquals(small, pickVictim(ages(LARGE, 0L, small, 1_000_000L), plain, false));
      assertEquals(small, pickVictim(ages(small, 0L), plain, true));
    }
  }

  @Test
  public void testPickVictimMultiplierLetsOlderProvenSmallOutliveYoungerLarge() {
    int proven = SMALL_PROVEN_BASE;
    double[] plain = multipliers(0L);
    double[] doubled = multipliersWith(proven, 2.0);

    // The re-referenced group was touched 8 ticks ago and the large node only 4 ticks ago. Plain
    // LRU evicts the group; retained twice as long, the group outlives the younger large node.
    long[] ages = ages(LARGE, 4L, proven, 8L);
    assertEquals(proven, pickVictim(ages, plain, false));
    assertEquals(LARGE, pickVictim(ages, doubled, false));

    // Retention is exactly "multiplier times longer", large first on the resulting tie: with ages
    // counted from one, (9 + 1) / 2 == 4 + 1.
    assertEquals(LARGE, pickVictim(ages(LARGE, 4L, proven, 9L), doubled, false));
    assertEquals(proven, pickVictim(ages(LARGE, 4L, proven, 10L), doubled, false));

    // A group that has not shown re-reference gets no such grace.
    assertEquals(SMALL_NEW, pickVictim(ages(LARGE, 4L, SMALL_NEW, 8L), doubled, false));
    assertEquals(SMALL_NEW, pickVictim(ages(SMALL_NEW, 8L, proven, 8L), doubled, false));

    // With real bonus multipliers the smallest class is retained longest: at equal age the
    // biggest re-referenced class goes first, and only the small classes outlive the large node.
    double[] bonus = multipliers(4096L);
    assertEquals(
        SMALL_PROVEN_BASE + SMALL_PROVEN_CLASSES - 1,
        pickVictim(
            ages(
                SMALL_PROVEN_BASE,
                100L,
                SMALL_PROVEN_BASE + 1,
                100L,
                SMALL_PROVEN_BASE + 2,
                100L,
                SMALL_PROVEN_BASE + 3,
                100L,
                SMALL_PROVEN_BASE + 4,
                100L),
            bonus,
            false));
    // (100 + 1) / (1 + 4096 / 362) < 9 + 1 < (100 + 1) / (1 + 4096 / 8192).
    assertEquals(LARGE, pickVictim(ages(LARGE, 9L, SMALL_PROVEN_BASE, 100L), bonus, false));
    assertEquals(
        SMALL_PROVEN_BASE + 4,
        pickVictim(ages(LARGE, 9L, SMALL_PROVEN_BASE + 4, 100L), bonus, false));

    // Even the capped multiplier only delays eviction: 32x older than the large tail is too old.
    double[] capped = multipliers(Long.MAX_VALUE);
    assertEquals(LARGE, pickVictim(ages(LARGE, 0L, proven, 31L), capped, false));
    assertEquals(proven, pickVictim(ages(LARGE, 0L, proven, 32L), capped, false));
  }

  @Test
  public void testSmallListClassBoundaries() {
    long[][] heldBytesAndClass = {
      {0L, 0},
      {1L, 0},
      {511L, 0},
      {512L, 1},
      {1023L, 1},
      {1024L, 2},
      {2047L, 2},
      {2048L, 3},
      {4095L, 3},
      {4096L, 4},
      {1L << 20, 4},
      {Long.MAX_VALUE, 4}
    };
    for (long[] c : heldBytesAndClass) {
      assertEquals(
          "heldBytes=" + c[0], SMALL_PROVEN_BASE + (int) c[1], smallList(c[0], true, false));
    }
    // The biggest class is the last list.
    assertEquals(LIST_COUNT - 1, smallList(Long.MAX_VALUE, true, false));
  }

  @Test
  public void testSmallListUnprovenOrEmptyIsSmallNew() {
    for (long heldBytes : new long[] {0L, 511L, 512L, 2048L, 4096L, Long.MAX_VALUE}) {
      // Not re-referenced, whatever the size.
      assertEquals(SMALL_NEW, smallList(heldBytes, false, false));
      assertEquals(SMALL_NEW, smallList(heldBytes, false, true));
      // Re-referenced, but holding only empty cells.
      assertEquals(SMALL_NEW, smallList(heldBytes, true, true));
      // Only re-referenced and non-empty groups get a size class.
      assertTrue(smallList(heldBytes, true, false) >= SMALL_PROVEN_BASE);
    }
  }

  @Test
  public void testFillMultipliersZeroBonusIsPlainLru() {
    for (long bonus : new long[] {0L, -1L, Long.MIN_VALUE}) {
      double[] m = multipliers(bonus);
      for (int list = 0; list < LIST_COUNT; list++) {
        assertEquals("bonus=" + bonus + " list=" + list, 1.0, m[list], 0.0);
      }
    }
  }

  @Test
  public void testFillMultipliersScaleWithBonusOverClassWeight() {
    // Representative held bytes of the five re-referenced size classes.
    double[] classWeight = {362.0, 724.0, 1448.0, 2896.0, 8192.0};
    assertEquals(SMALL_PROVEN_CLASSES, classWeight.length);

    for (long bonus : new long[] {1L, 362L, 1024L, 1448L, 4096L}) {
      double[] m = multipliers(bonus);
      // Only re-referenced small-cell groups ever get a bonus.
      assertEquals(1.0, m[DEAD_WRITE], 0.0);
      assertEquals(1.0, m[LARGE], 0.0);
      assertEquals(1.0, m[SMALL_NEW], 0.0);
      for (int c = 0; c < SMALL_PROVEN_CLASSES; c++) {
        assertEquals(
            "bonus=" + bonus + " class=" + c,
            1.0 + bonus / classWeight[c],
            m[SMALL_PROVEN_BASE + c],
            1e-12);
        assertTrue(m[SMALL_PROVEN_BASE + c] > 1.0);
        if (c > 0) {
          // The same bonus retains smaller groups longer than bigger ones.
          assertTrue(m[SMALL_PROVEN_BASE + c] < m[SMALL_PROVEN_BASE + c - 1]);
        }
      }
    }

    double[] m = multipliers(1448L);
    assertEquals(5.0, m[SMALL_PROVEN_BASE], 0.0);
    assertEquals(3.0, m[SMALL_PROVEN_BASE + 1], 0.0);
    assertEquals(2.0, m[SMALL_PROVEN_BASE + 2], 0.0);
    assertEquals(1.5, m[SMALL_PROVEN_BASE + 3], 0.0);

    // A bigger bonus never retains a class for less time.
    double[] less = multipliers(1024L);
    double[] more = multipliers(4096L);
    for (int c = 0; c < SMALL_PROVEN_CLASSES; c++) {
      assertTrue(more[SMALL_PROVEN_BASE + c] > less[SMALL_PROVEN_BASE + c]);
    }
  }

  @Test
  public void testFillMultipliersCapAtMaxMultiplier() {
    assertEquals(32.0, MAX_MULTIPLIER, 0.0);

    // 1 + (31 * 362) / 362 reaches the cap exactly, for the smallest class only.
    double[] atCap = multipliers(31L * 362L);
    assertEquals(MAX_MULTIPLIER, atCap[SMALL_PROVEN_BASE], 0.0);
    for (int c = 1; c < SMALL_PROVEN_CLASSES; c++) {
      assertTrue(atCap[SMALL_PROVEN_BASE + c] < MAX_MULTIPLIER);
    }
    // One byte less stays just below it.
    assertTrue(multipliers(31L * 362L - 1L)[SMALL_PROVEN_BASE] < MAX_MULTIPLIER);
    // One byte more does not exceed it.
    assertEquals(MAX_MULTIPLIER, multipliers(31L * 362L + 1L)[SMALL_PROVEN_BASE], 0.0);

    // Huge bonuses saturate every class and still leave the other lists alone.
    for (long bonus : new long[] {31L * 8192L, 1L << 40, Long.MAX_VALUE}) {
      double[] m = multipliers(bonus);
      for (int c = 0; c < SMALL_PROVEN_CLASSES; c++) {
        assertEquals(
            "bonus=" + bonus + " class=" + c, MAX_MULTIPLIER, m[SMALL_PROVEN_BASE + c], 0.0);
      }
      assertEquals(1.0, m[DEAD_WRITE], 0.0);
      assertEquals(1.0, m[LARGE], 0.0);
      assertEquals(1.0, m[SMALL_NEW], 0.0);
    }
  }

  @Test
  public void testHashesAreDeterministicAndSeparateTheirInputs() {
    // mix64 is a bijection, so distinct inputs never collide.
    Set<Long> mixed = new HashSet<>();
    for (long i = 0; i < 10_000L; i++) {
      assertEquals(mix64(i), mix64(i));
      assertTrue(mixed.add(mix64(i)));
    }

    long window = windowHash(42L, "family", "namespace");
    // Equal (not merely identical) namespace keys identify the same window.
    String equalNamespace = String.valueOf("namespace".toCharArray());
    assertEquals(window, windowHash(42L, "family", equalNamespace));
    assertNotEquals(window, windowHash(43L, "family", "namespace"));
    assertNotEquals(window, windowHash(42L, "family2", "namespace"));
    assertNotEquals(window, windowHash(42L, "family", "namespace2"));
    // The same namespace under a different family is a different window, and vice versa.
    assertNotEquals(windowHash(42L, "a", "b"), windowHash(42L, "b", "a"));

    long cell = cellHash(window, 7);
    assertEquals(cell, cellHash(window, 7));
    assertNotEquals(cell, cellHash(window, 8));
    assertNotEquals(cell, cellHash(window + 1L, 7));
    // A window's small-cell group and its large cells have distinct identities.
    assertNotEquals(window, cell);
    assertNotEquals(window, cellHash(window, 0));
  }

  @Test
  public void testHashesAreNeverZero() {
    assertEquals(0L, mix64(0L));

    // Pick the key hash that makes the mixed input zero; the identity is remapped to one.
    String family = "family";
    Object namespace = "namespace";
    long h = 31L * family.hashCode() + namespace.hashCode();
    assertEquals(1L, windowHash(h * 0x9E3779B97F4A7C15L, family, namespace));
    int tagHash = 5;
    long tagMultiplier = 0xC2B2AE3D27D4EB4FL;
    assertEquals(1L, cellHash(-(tagHash * tagMultiplier), tagHash));
    assertEquals(1L, cellHash(0L, 0));

    for (long i = 0; i < 10_000L; i++) {
      assertNotEquals(0L, windowHash(i, family, i));
      assertNotEquals(0L, cellHash(i, (int) i));
    }
  }
}
