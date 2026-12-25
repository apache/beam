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

/**
 * Victim-selection rule shared by {@link TieredWindmillStateCache} and the shadow caches of {@link
 * TieredCacheBonusTuner}.
 *
 * <p>Nodes live in a fixed set of LRU lists. Every node records the logical time it was last
 * touched, and the victim is the list tail with the greatest {@code age / multiplier}. With every
 * multiplier equal to 1 this is exactly one global LRU across all lists (large nodes first on
 * ties). Three bounded deviations from plain LRU apply:
 *
 * <ul>
 *   <li>{@link #DEAD_WRITE} nodes (bags cleared without ever being read) are always evicted first.
 *   <li>Small-cell groups are skipped while they total no more than a small share of the budget and
 *       a large node can be evicted instead, because evicting them frees almost nothing but costs a
 *       fetch later.
 *   <li>Small-cell groups that have shown re-reference are retained {@code 1 + bonus / weight}
 *       times longer, where the bonus is zero unless {@link TieredCacheBonusTuner} finds that it
 *       pays on the live workload.
 * </ul>
 */
final class TieredCachePolicy {
  /** Large bags that were cleared at least once without being read; evicted first. */
  static final int DEAD_WRITE = 0;

  /** All other large cells. */
  static final int LARGE = 1;

  /** Small-cell groups that have not shown re-reference, or hold only empty cells. */
  static final int SMALL_NEW = 2;

  /** First of {@link #SMALL_PROVEN_CLASSES} lists of re-referenced small-cell groups, by size. */
  static final int SMALL_PROVEN_BASE = 3;

  static final int SMALL_PROVEN_CLASSES = 5;
  static final int LIST_COUNT = SMALL_PROVEN_BASE + SMALL_PROVEN_CLASSES;

  /** Upper bound on how much longer than plain LRU a re-referenced small-cell group is kept. */
  static final double MAX_MULTIPLIER = 32.0;

  // Representative held bytes of each re-referenced size class: [0, 512), [512, 1K), [1K, 2K),
  // [2K, 4K) and 4K or more.
  private static final double[] CLASS_WEIGHT = {362.0, 724.0, 1448.0, 2896.0, 8192.0};

  private TieredCachePolicy() {}

  /**
   * Returns the list for a small-cell group holding {@code heldBytes} (its weight plus the
   * per-window overhead it keeps alive).
   */
  static int smallList(long heldBytes, boolean proven, boolean empty) {
    if (!proven || empty) {
      return SMALL_NEW;
    }
    if (heldBytes < 512L) {
      return SMALL_PROVEN_BASE;
    }
    if (heldBytes < 1024L) {
      return SMALL_PROVEN_BASE + 1;
    }
    if (heldBytes < 2048L) {
      return SMALL_PROVEN_BASE + 2;
    }
    if (heldBytes < 4096L) {
      return SMALL_PROVEN_BASE + 3;
    }
    return SMALL_PROVEN_BASE + 4;
  }

  /** Fills {@code out} with the retention multiplier of every list for the given bonus. */
  static void fillMultipliers(long bonusBytes, double[] out) {
    out[DEAD_WRITE] = 1.0;
    out[LARGE] = 1.0;
    out[SMALL_NEW] = 1.0;
    for (int i = 0; i < SMALL_PROVEN_CLASSES; i++) {
      out[SMALL_PROVEN_BASE + i] =
          bonusBytes <= 0L ? 1.0 : Math.min(MAX_MULTIPLIER, 1.0 + bonusBytes / CLASS_WEIGHT[i]);
    }
  }

  /**
   * Returns the index of the list to evict from, or {@code -1} if no list has a candidate.
   *
   * @param ages age of each list's eviction candidate in logical time units, or a negative value if
   *     the list has none
   * @param multipliers retention multiplier of each list, from {@link #fillMultipliers}
   * @param smallProtected whether small-cell groups currently total no more than their protected
   *     share of the budget
   */
  static int pickVictim(long[] ages, double[] multipliers, boolean smallProtected) {
    if (ages[DEAD_WRITE] >= 0L) {
      return DEAD_WRITE;
    }
    int end = (smallProtected && ages[LARGE] >= 0L) ? LARGE + 1 : LIST_COUNT;
    int best = -1;
    double bestScore = -1.0;
    for (int i = LARGE; i < end; i++) {
      long age = ages[i];
      if (age < 0L) {
        continue;
      }
      double score = (age + 1.0) / multipliers[i];
      // Strictly greater so that the large list wins ties against small-cell groups.
      if (score > bestScore) {
        bestScore = score;
        best = i;
      }
    }
    return best;
  }

  /** SplitMix64 finalizer, used to derive well-distributed identities for sampling and ghosts. */
  static long mix64(long z) {
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
    return z ^ (z >>> 31);
  }

  /** Identity of a (key, stateFamily, window) for sampling and ghost tracking. */
  static long windowHash(long keyHash, String stateFamily, Object namespaceKey) {
    long h = 31L * stateFamily.hashCode() + namespaceKey.hashCode();
    long mixed = mix64(keyHash ^ (h * 0x9E3779B97F4A7C15L));
    return mixed == 0L ? 1L : mixed;
  }

  /** Identity of one large cell within a window. */
  static long cellHash(long windowHash, int tagHash) {
    long mixed = mix64(windowHash + tagHash * 0xC2B2AE3D27D4EB4FL);
    return mixed == 0L ? 1L : mixed;
  }
}
