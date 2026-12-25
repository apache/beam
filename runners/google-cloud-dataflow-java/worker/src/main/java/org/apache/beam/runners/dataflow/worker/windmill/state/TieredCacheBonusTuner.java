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
import java.util.Arrays;
import java.util.HashMap;
import java.util.concurrent.TimeUnit;
import javax.annotation.concurrent.NotThreadSafe;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillState.ReadIndication;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Chooses the small-state retention bonus of {@link TieredWindmillStateCache} online.
 *
 * <p>No fixed bonus is right for every pipeline: retaining small state longer saves fetch round
 * trips where large cells are churning anyway, but costs fetched bytes where warm large values are
 * pushed out instead. Following the adaptive approach of Keren, Einziger and Scalosub
 * ("Latency-Aware Caching with Delayed Hits", NSDI '26), this class keeps one metadata-only shadow
 * cache per candidate bonus, feeds the same sample of the cache's traffic to all of them, and
 * compares how many fetch rounds and fetched bytes each would have needed.
 *
 * <p>The first candidate is always a bonus of zero, i.e. plain LRU, and is where the tuner starts.
 * A higher bonus is adopted, one level per evaluation, only when its shadow needs significantly
 * fewer fetch rounds than the plain-LRU shadow while fetching at most {@value
 * #BYTES_GUARD_PERCENT}% of its bytes (plus a small slack). An adopted level is given up again as
 * soon as it exceeds that bytes limit, no longer needs fewer rounds than plain LRU, or there is no
 * eviction pressure left to learn from, so the cache deviates from plain LRU only where the live
 * workload shows that it pays. While no bonus is applied the plain-LRU shadow models the cache
 * itself, which gives a check on the sample: if most of that shadow's fetch rounds are on state the
 * cache still holds, the sample is not representative and no bonus is adopted.
 *
 * <p>Sampling: every (key, stateFamily, window) has a fixed pseudo-random cut between zero and the
 * {@link #sampleUnit()}, and a node is tracked while it holds more bytes than its window's cut. A
 * node is therefore tracked with probability proportional to its size, and always once it holds at
 * least one sample unit. A tracked node is charged {@code max(size, sampleUnit)} against the
 * shadow's budget and its misses are scaled by {@code max(1, sampleUnit / size)}, which keeps both
 * unbiased while every large cell that matters is followed exactly. Because every tracked node is
 * charged at least one sample unit, a shadow never holds more than {@code budget / sampleUnit} live
 * nodes regardless of how many nodes the cache holds.
 *
 * <p>A shadow is an approximation: it sees which nodes a work item touched, their sizes, and how
 * their cells reported being read (see {@link ReadIndication}). It treats a read of a node it has
 * evicted as one fetch round, counts at most one round per work item, and follows a small-cell
 * group as a whole rather than cell by cell, so its estimates are indicative rather than exact.
 *
 * <p>Not thread safe: every method must be called with the owning cache's eviction lock held,
 * except {@link #bonusBytes()}.
 */
@NotThreadSafe
final class TieredCacheBonusTuner {
  /** Candidate bonus levels in bytes; index 0 must be the plain-LRU baseline. */
  @VisibleForTesting static final long[] BONUS_LEVELS = {0L, 1024L, 4096L, 16384L};

  @VisibleForTesting static final long STEP_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);
  @VisibleForTesting static final int MIN_SAMPLED_WORK_ITEMS = 200;
  static final int BYTES_GUARD_PERCENT = 105;
  private static final long BYTES_SLACK_PER_SECOND = 100_000L;
  private static final double MIN_ROUNDS_IMPROVEMENT = 0.97;
  // Standard deviations by which a bonus must beat plain LRU on fetch rounds to be adopted. Three
  // keeps adoptions on noise alone to roughly one in a thousand evaluations.
  private static final double SIGNIFICANCE_SIGMAS = 3.0;
  // Misses the plain-LRU shadow must have seen before any bonus is considered.
  private static final double MIN_BASELINE_MISSES = 8.0;
  // Weight given to earlier intervals when smoothing evidence across evaluations.
  private static final double EVIDENCE_DECAY = 0.5;
  // While the cache itself runs plain LRU, its plain-LRU shadow models it. If more than this share
  // of that shadow's fetch rounds are on state the cache still held and did not have to fetch, the
  // sample is not representative and no bonus is adopted.
  private static final double MAX_UNCONFIRMED_BASELINE_SHARE = 0.5;
  private static final int PERSISTS_PER_CLOCK_CHECK = 256;

  // One tracked node per 128 KB of budget keeps shadow metadata within about 2% of the cache.
  private static final int BUDGET_SHIFT_PER_TRACKED_NODE = 17;
  private static final long MIN_TRACKED_NODES = 32L;
  private static final long MAX_TRACKED_NODES = 4096L;
  // Evicted nodes a shadow remembers beyond the number of nodes it holds.
  private static final int GHOST_SLACK = 64;
  private static final int FILTER_BITS_PER_TRACKED_NODE = 64;

  private static final class ShadowNode {
    final long hash;
    final long windowHash;
    final boolean large;
    // Bytes the node holds in the cache; while evicted, the bytes it held when it was evicted.
    long heldBytes;
    // For a large cell, the bytes a fetch of it returns (kept up to date while it is evicted).
    long fetchBytes;
    long lastTouch;
    // Work item in which the node was created or brought back after eviction.
    long birth;
    int list = -1;
    boolean ghost;
    boolean proven;
    // Brought back by a write without a read; a read later in the same work item still fetches.
    boolean pendingMiss;
    // Whether the cache itself held the node when it was brought back that way.
    boolean pendingMissUnconfirmed;
    // Whether the cache itself currently holds this node, as far as the tuner was told.
    boolean inCache = true;
    @Nullable ShadowNode prev;
    @Nullable ShadowNode next;

    ShadowNode(long hash, long windowHash, boolean large) {
      this.hash = hash;
      this.windowHash = windowHash;
      this.large = large;
    }
  }

  private static final class ShadowList {
    final ShadowNode head = new ShadowNode(0L, 0L, false);
    final ShadowNode tail = new ShadowNode(0L, 0L, false);
    long total;
    int count;

    ShadowList() {
      head.next = tail;
      tail.prev = head;
    }

    void addFirst(ShadowNode n, long weight) {
      ShadowNode first = head.next;
      n.prev = head;
      n.next = first;
      if (first != null) {
        first.prev = n;
      }
      head.next = n;
      total += weight;
      count++;
    }

    void remove(ShadowNode n, long weight) {
      ShadowNode p = n.prev;
      ShadowNode x = n.next;
      if (p != null) {
        p.next = x;
      }
      if (x != null) {
        x.prev = p;
      }
      n.prev = null;
      n.next = null;
      total -= weight;
      count--;
    }

    @Nullable ShadowNode last() {
      ShadowNode l = tail.prev;
      return l == head ? null : l;
    }
  }

  /** Metadata-only model of the cache running with one fixed bonus. */
  private final class Shadow {
    final double[] multipliers = new double[TieredCachePolicy.LIST_COUNT];
    final long[] ages = new long[TieredCachePolicy.LIST_COUNT];
    final ShadowList[] lists = new ShadowList[TieredCachePolicy.LIST_COUNT];
    // Evicted nodes the cache still holds, which must be remembered for as long as it does, and
    // evicted nodes the cache has dropped as well.
    final ShadowList ghostsInCache = new ShadowList();
    final ShadowList ghostsGone = new ShadowList();
    final HashMap<Long, ShadowNode> nodes = new HashMap<>();
    long total;
    // Estimates for the whole cache, i.e. already scaled up from the sample.
    double rounds;
    // Variance of the difference between the plain-LRU shadow's rounds and this shadow's.
    double roundsDifferenceVariance;
    double bytes;
    double misses;
    // Rounds counted on state the cache itself still held, i.e. that the cache did not need.
    double unconfirmedRounds;
    // Scale of the fetch round already counted for the current work item, or zero, and how much
    // of it is currently counted as unconfirmed.
    double workItemRoundScale;
    double workItemUnconfirmedScale;
    // Window and work item of a large cell whose removal already accounted for a fetch that the
    // cache reported, so that the cell's new place in its small-cell group does not count it again.
    long fetchAccountedWindow;
    long fetchAccountedClock = -1L;

    Shadow(long bonus) {
      TieredCachePolicy.fillMultipliers(bonus, multipliers);
      for (int i = 0; i < lists.length; i++) {
        lists[i] = new ShadowList();
      }
    }

    private void unlink(ShadowNode n) {
      if (n.ghost) {
        (n.inCache ? ghostsInCache : ghostsGone).remove(n, 0L);
        n.ghost = false;
      } else if (n.list >= 0) {
        long charged = chargedBytes(n.heldBytes);
        lists[n.list].remove(n, charged);
        total -= charged;
        n.list = -1;
      }
    }

    private void drop(ShadowNode n) {
      unlink(n);
      nodes.remove(n.hash);
    }

    private void link(ShadowNode n, long heldBytes, long fetchBytes, boolean dead, boolean empty) {
      unlink(n);
      n.heldBytes = heldBytes;
      n.fetchBytes = n.large ? fetchBytes : 0L;
      n.lastTouch = clock;
      n.list =
          n.large
              ? (dead ? TieredCachePolicy.DEAD_WRITE : TieredCachePolicy.LARGE)
              : TieredCachePolicy.smallList(heldBytes, n.proven, empty);
      long charged = chargedBytes(heldBytes);
      lists[n.list].addFirst(n, charged);
      total += charged;
    }

    /**
     * Counts a fetch of {@code fetchedBytes}, observed on a node tracked with the given scale. At
     * most one fetch round is counted per work item, at the smallest scale among its misses: the
     * nodes of a window share one cut, so the work item is observed whenever its largest missed
     * node is tracked.
     *
     * @param unconfirmed whether the cache itself still held the node and did not report a fetch
     */
    private void countMiss(long fetchedBytes, double scale, boolean unconfirmed) {
      workItemHasRound = true;
      bytes += fetchedBytes * scale;
      misses += 1.0;
      double counted = workItemRoundScale;
      double roundScale = counted == 0.0 ? scale : Math.min(counted, scale);
      // The work item's round is unconfirmed only if every miss in it is.
      boolean roundUnconfirmed = unconfirmed && (counted == 0.0 || workItemUnconfirmedScale > 0.0);
      double unconfirmedScale = roundUnconfirmed ? roundScale : 0.0;
      rounds += roundScale - counted;
      unconfirmedRounds += unconfirmedScale - workItemUnconfirmedScale;
      workItemRoundScale = roundScale;
      workItemUnconfirmedScale = unconfirmedScale;
    }

    /** Returns whether this shadow tracked the node before or tracks it after the access. */
    boolean access(
        long windowHash,
        long hash,
        boolean large,
        long heldBytes,
        long fetchBytes,
        ReadIndication read,
        boolean dead,
        boolean empty,
        boolean appendOnly,
        boolean sampled) {
      if (!large
          && read == ReadIndication.READ_FETCHED
          && fetchAccountedClock == clock
          && fetchAccountedWindow == windowHash) {
        // The fetch was of a large cell that has just been emptied into this group, and this
        // shadow has already accounted for it on the large cell.
        read = ReadIndication.READ;
        fetchAccountedClock = -1L;
      }
      boolean fetched = read == ReadIndication.READ_FETCHED;
      ShadowNode n = nodes.get(hash);
      // A large cell that does not track reads is assumed to be read whenever it is touched, so
      // that the cost of evicting it is never underestimated.
      boolean readsContents =
          read == ReadIndication.READ
              || read == ReadIndication.READ_FETCHED
              || (large && read == ReadIndication.UNTRACKED);
      if (n == null) {
        if (!sampled) {
          return false;
        }
        n = new ShadowNode(hash, windowHash, large);
        n.birth = clock;
        nodes.put(hash, n);
        if (fetched) {
          // The cache had to fetch this state, and so would a cache that never held it.
          countMiss(fetchBytes, scaleFor(heldBytes), false);
          n.proven = !large;
        }
      } else if (n.ghost) {
        if (appendOnly) {
          // Blind append to a bag this shadow evicted: the bag stays uncached, and a later read
          // fetches all of it.
          n.fetchBytes = fetchBytes;
          if (!n.inCache) {
            ghostsGone.remove(n, 0L);
            n.inCache = true;
            ghostsInCache.addFirst(n, 0L);
          }
          return true;
        }
        if (readsContents) {
          // This shadow evicted the node and its contents are needed again: one fetch.
          countMiss(
              Math.max(fetchBytes, n.fetchBytes), scaleFor(n.heldBytes), n.inCache && !fetched);
          n.proven = !large;
          n.pendingMiss = false;
        } else {
          // Written without being read: back in the cache without a fetch, unless another cell of
          // a small-cell group is read later in this work item.
          n.proven = false;
          n.pendingMiss = !large;
          n.pendingMissUnconfirmed = n.inCache;
        }
        n.birth = clock;
      } else if (!large && (read == ReadIndication.READ || fetched)) {
        if (n.pendingMiss && n.birth == clock) {
          countMiss(
              Math.max(fetchBytes, n.fetchBytes),
              scaleFor(n.heldBytes),
              n.pendingMissUnconfirmed && !fetched);
          n.pendingMiss = false;
          n.proven = true;
        } else if (n.birth != clock || fetched) {
          n.proven = true;
        }
      }
      if (!sampled) {
        // The node shrank below its window's cut and leaves the sample.
        drop(n);
        return true;
      }
      link(n, heldBytes, fetchBytes, dead, empty);
      n.inCache = true;
      evictToBudget();
      return true;
    }

    /**
     * The node went away for a reason other than eviction (cleared, resized, dropped). Returns
     * whether this shadow tracked it.
     *
     * @param read how a large cell was read in the current work item before it went away
     */
    boolean remove(long windowHash, long hash, ReadIndication read) {
      fetchAccountedClock = -1L;
      ShadowNode n = nodes.get(hash);
      if (n == null) {
        return false;
      }
      boolean fetched = read == ReadIndication.READ_FETCHED;
      if (n.large) {
        if (n.ghost && read != ReadIndication.NOT_READ) {
          // The cell was read and then emptied in the same work item (e.g. a buffer flush).
          countMiss(n.fetchBytes, scaleFor(n.heldBytes), n.inCache && !fetched);
        }
        if (fetched) {
          fetchAccountedWindow = windowHash;
          fetchAccountedClock = clock;
        }
      }
      drop(n);
      return true;
    }

    /** The cache itself evicted the node. */
    void evictedFromCache(long hash) {
      ShadowNode n = nodes.get(hash);
      if (n == null || !n.inCache) {
        return;
      }
      if (n.ghost) {
        ghostsInCache.remove(n, 0L);
        n.inCache = false;
        ghostsGone.addFirst(n, 0L);
        trimGhosts();
      } else {
        n.inCache = false;
      }
    }

    private void evictToBudget() {
      while (total > maxWeight) {
        long small = 0L;
        for (int i = 0; i < lists.length; i++) {
          ShadowNode t = lists[i].last();
          ages[i] = t == null ? -1L : Math.max(0L, clock - t.lastTouch);
          if (i >= TieredCachePolicy.SMALL_NEW) {
            small += lists[i].total;
          }
        }
        int victimList =
            TieredCachePolicy.pickVictim(ages, multipliers, small <= smallProtectBytes);
        if (victimList < 0) {
          break;
        }
        ShadowNode victim = lists[victimList].last();
        if (victim == null) {
          break;
        }
        unlink(victim);
        victim.ghost = true;
        victim.proven = false;
        victim.pendingMiss = false;
        (victim.inCache ? ghostsInCache : ghostsGone).addFirst(victim, 0L);
      }
      trimGhosts();
    }

    private void trimGhosts() {
      int live = nodes.size() - ghostsInCache.count - ghostsGone.count;
      while (ghostsGone.count > live + GHOST_SLACK) {
        forgetOldest(ghostsGone);
      }
      // Only reached if the cache dropped nodes without telling the tuner (e.g. invalidation).
      while (ghostsInCache.count > 2 * trackedNodeTarget + GHOST_SLACK) {
        forgetOldest(ghostsInCache);
      }
    }

    private void forgetOldest(ShadowList ghosts) {
      ShadowNode oldest = ghosts.last();
      if (oldest == null) {
        return;
      }
      ghosts.remove(oldest, 0L);
      oldest.ghost = false;
      nodes.remove(oldest.hash);
    }
  }

  private final long maxWeight;
  private final long smallProtectBytes;
  private final int trackedNodeTarget;
  private final long sampleUnit;
  // One bit per window that may have a tracked node, so that untracked traffic is rejected
  // without a map lookup. Rebuilt at every evaluation.
  private final long[] trackedWindowFilter;
  private final Shadow[] shadows = new Shadow[BONUS_LEVELS.length];
  private final double[] roundsAtLastStep = new double[BONUS_LEVELS.length];
  private final double[] varianceAtLastStep = new double[BONUS_LEVELS.length];
  private final double[] bytesAtLastStep = new double[BONUS_LEVELS.length];
  private final double[] smoothedRounds = new double[BONUS_LEVELS.length];
  private final double[] smoothedVariance = new double[BONUS_LEVELS.length];
  private final double[] smoothedBytes = new double[BONUS_LEVELS.length];
  private double missesAtLastStep;
  private double smoothedBaselineMisses;
  private double smoothedBytesSlack;
  private double unconfirmedAtLastStep;
  private double smoothedUnconfirmedRounds;
  // Work items in which the cache itself had to fetch existing state, counted on all traffic.
  private boolean workItemFetched;
  private long fetchedWorkItems;

  private long clock;
  private int level;
  private volatile long bonusBytes;
  private long lastStepNanos;
  private boolean started;
  private boolean workItemSampled;
  // Whether any shadow counted a fetch round in the current work item.
  private boolean workItemHasRound;
  private long sampledWorkItems;
  private long sampledAtLastStep;
  private int persistsSinceClockCheck;
  private long stepsUp;
  private long stepsDown;

  TieredCacheBonusTuner(long maxWeight, long smallProtectBytes) {
    this.maxWeight = maxWeight;
    this.smallProtectBytes = smallProtectBytes;
    this.trackedNodeTarget =
        (int)
            Math.max(
                MIN_TRACKED_NODES,
                Math.min(MAX_TRACKED_NODES, maxWeight >>> BUDGET_SHIFT_PER_TRACKED_NODE));
    this.sampleUnit = Math.max(1L, maxWeight / trackedNodeTarget);
    int filterBits =
        Integer.highestOneBit(trackedNodeTarget * FILTER_BITS_PER_TRACKED_NODE - 1) << 1;
    this.trackedWindowFilter = new long[filterBits >>> 6];
    for (int i = 0; i < shadows.length; i++) {
      shadows[i] = new Shadow(BONUS_LEVELS[i]);
    }
  }

  /** Returns the bonus the cache should currently apply. Safe to call without the lock. */
  long bonusBytes() {
    return bonusBytes;
  }

  /** Size above which a node is always tracked, and the least a tracked node is charged. */
  @VisibleForTesting
  long sampleUnit() {
    return sampleUnit;
  }

  /** Returns the size a node of this window must exceed to be tracked. */
  @VisibleForTesting
  long cutFor(long windowHash) {
    return (long) ((windowHash >>> 11) * 0x1.0p-53 * sampleUnit);
  }

  private long chargedBytes(long heldBytes) {
    return Math.max(heldBytes, sampleUnit);
  }

  private double scaleFor(long heldBytes) {
    return heldBytes >= sampleUnit ? 1.0 : (double) sampleUnit / Math.max(1L, heldBytes);
  }

  private int filterIndex(long windowHash) {
    return (int) (windowHash >>> 20) & ((trackedWindowFilter.length << 6) - 1);
  }

  private boolean mayTrack(long windowHash) {
    int i = filterIndex(windowHash);
    return (trackedWindowFilter[i >>> 6] & (1L << i)) != 0L;
  }

  private void markTracked(long windowHash) {
    int i = filterIndex(windowHash);
    trackedWindowFilter[i >>> 6] |= 1L << i;
  }

  private void rebuildTrackedWindowFilter() {
    Arrays.fill(trackedWindowFilter, 0L);
    for (Shadow s : shadows) {
      for (ShadowNode n : s.nodes.values()) {
        markTracked(n.windowHash);
      }
    }
  }

  /** Starts a work item; at most one fetch round per shadow is counted until the next. */
  void beginWorkItem() {
    endWorkItem();
    clock++;
  }

  /**
   * Folds the finished work item into the variance of each shadow's difference from the plain-LRU
   * shadow. The shadows see the same sampled work items, so the difference of their round counts
   * varies far less than the counts themselves; only work items they disagree on contribute.
   */
  private void endWorkItem() {
    if (workItemFetched) {
      workItemFetched = false;
      fetchedWorkItems++;
    }
    workItemSampled = false;
    if (!workItemHasRound) {
      return;
    }
    workItemHasRound = false;
    double base = shadows[0].workItemRoundScale;
    shadows[0].workItemRoundScale = 0.0;
    shadows[0].workItemUnconfirmedScale = 0.0;
    for (int k = 1; k < shadows.length; k++) {
      Shadow s = shadows[k];
      double difference = base - s.workItemRoundScale;
      s.roundsDifferenceVariance += difference * difference;
      s.workItemRoundScale = 0.0;
      s.workItemUnconfirmedScale = 0.0;
    }
  }

  private void noteSampledWorkItem() {
    if (!workItemSampled) {
      workItemSampled = true;
      sampledWorkItems++;
    }
  }

  /**
   * Reports that the current work item touched a small-cell group.
   *
   * @param windowHash stable identity of the group's (key, stateFamily, window)
   * @param heldBytes bytes the group now holds in the cache, including per-window overhead
   * @param readBytes bytes of the group's cells that this report says were read; what a fetch would
   *     have to return if the group were not cached
   * @param read strongest read indication among the cells the work item touched
   * @param empty whether the group holds only empty cells
   */
  void accessGroup(
      long windowHash, long heldBytes, long readBytes, ReadIndication read, boolean empty) {
    if (read == ReadIndication.READ_FETCHED) {
      workItemFetched = true;
    }
    boolean sampled = heldBytes > cutFor(windowHash);
    if (!sampled && !mayTrack(windowHash)) {
      return;
    }
    access(windowHash, windowHash, false, heldBytes, readBytes, read, false, empty, false, sampled);
  }

  /**
   * Reports that the current work item touched a large cell.
   *
   * @param windowHash stable identity of the cell's (key, stateFamily, window)
   * @param tagHash hash of the cell's tag within the window
   * @param heldBytes bytes the cell now holds in the cache
   * @param read the cell's read indication
   * @param dead whether the cell is a dead-write bag
   * @param appendOnly whether the cell is a bag that was only appended to
   */
  void accessLarge(
      long windowHash,
      int tagHash,
      long heldBytes,
      ReadIndication read,
      boolean dead,
      boolean appendOnly) {
    if (read == ReadIndication.READ_FETCHED) {
      workItemFetched = true;
    }
    boolean sampled = heldBytes > cutFor(windowHash);
    if (!sampled && !mayTrack(windowHash)) {
      return;
    }
    access(
        windowHash,
        TieredCachePolicy.cellHash(windowHash, tagHash),
        true,
        heldBytes,
        heldBytes,
        read,
        dead,
        false,
        appendOnly,
        sampled);
  }

  private void access(
      long windowHash,
      long hash,
      boolean large,
      long heldBytes,
      long fetchBytes,
      ReadIndication read,
      boolean dead,
      boolean empty,
      boolean appendOnly,
      boolean sampled) {
    boolean tracked = false;
    for (Shadow s : shadows) {
      tracked |=
          s.access(
              windowHash,
              hash,
              large,
              heldBytes,
              fetchBytes,
              read,
              dead,
              empty,
              appendOnly,
              sampled);
    }
    if (tracked) {
      noteSampledWorkItem();
      if (sampled) {
        markTracked(windowHash);
      }
    }
  }

  /** Reports that a small-cell group went away for a reason other than eviction. */
  void removeGroup(long windowHash) {
    if (!mayTrack(windowHash)) {
      return;
    }
    boolean tracked = false;
    for (Shadow s : shadows) {
      tracked |= s.remove(windowHash, windowHash, ReadIndication.NOT_READ);
    }
    if (tracked) {
      noteSampledWorkItem();
    }
  }

  /**
   * Reports that a tag is not, or is no longer, a large cell: it was cleared, shrank into its
   * window's small-cell group, or was dropped for a reason other than eviction.
   *
   * @param read the cell's read indication for the current work item
   */
  void removeLarge(long windowHash, int tagHash, ReadIndication read) {
    if (!mayTrack(windowHash)) {
      return;
    }
    long hash = TieredCachePolicy.cellHash(windowHash, tagHash);
    boolean tracked = false;
    for (Shadow s : shadows) {
      tracked |= s.remove(windowHash, hash, read);
    }
    if (tracked) {
      noteSampledWorkItem();
    }
  }

  /** Reports that the cache evicted a small-cell group. */
  void evictedGroup(long windowHash) {
    if (!mayTrack(windowHash)) {
      return;
    }
    for (Shadow s : shadows) {
      s.evictedFromCache(windowHash);
    }
  }

  /** Reports that the cache evicted a large cell. */
  void evictedLarge(long windowHash, int tagHash) {
    if (!mayTrack(windowHash)) {
      return;
    }
    long hash = TieredCachePolicy.cellHash(windowHash, tagHash);
    for (Shadow s : shadows) {
      s.evictedFromCache(hash);
    }
  }

  /**
   * Called on every dirty persist; returns {@code true} occasionally, when the caller should read
   * the clock and call {@link #maybeStep}.
   */
  boolean dueForClockCheck() {
    if (++persistsSinceClockCheck < PERSISTS_PER_CLOCK_CHECK) {
      return false;
    }
    persistsSinceClockCheck = 0;
    return true;
  }

  /** Re-evaluates the bonus if an interval has elapsed and enough evidence has accumulated. */
  void maybeStep(long nowNanos) {
    if (!started) {
      started = true;
      lastStepNanos = nowNanos;
      return;
    }
    if (nowNanos - lastStepNanos < STEP_INTERVAL_NANOS
        || sampledWorkItems - sampledAtLastStep < MIN_SAMPLED_WORK_ITEMS) {
      return; // Keep accumulating evidence.
    }
    endWorkItem();
    double seconds = (nowNanos - lastStepNanos) / 1e9;
    for (int k = 0; k < shadows.length; k++) {
      Shadow s = shadows[k];
      smoothedRounds[k] = smoothedRounds[k] * EVIDENCE_DECAY + (s.rounds - roundsAtLastStep[k]);
      smoothedVariance[k] =
          smoothedVariance[k] * EVIDENCE_DECAY
              + (s.roundsDifferenceVariance - varianceAtLastStep[k]);
      smoothedBytes[k] = smoothedBytes[k] * EVIDENCE_DECAY + (s.bytes - bytesAtLastStep[k]);
      roundsAtLastStep[k] = s.rounds;
      varianceAtLastStep[k] = s.roundsDifferenceVariance;
      bytesAtLastStep[k] = s.bytes;
    }
    smoothedBaselineMisses =
        smoothedBaselineMisses * EVIDENCE_DECAY + (shadows[0].misses - missesAtLastStep);
    missesAtLastStep = shadows[0].misses;
    smoothedBytesSlack = smoothedBytesSlack * EVIDENCE_DECAY + BYTES_SLACK_PER_SECOND * seconds;
    smoothedUnconfirmedRounds =
        smoothedUnconfirmedRounds * EVIDENCE_DECAY
            + (shadows[0].unconfirmedRounds - unconfirmedAtLastStep);
    unconfirmedAtLastStep = shadows[0].unconfirmedRounds;
    boolean baselineCredible =
        level > 0
            || smoothedUnconfirmedRounds <= MAX_UNCONFIRMED_BASELINE_SHARE * smoothedRounds[0];

    int best = 0;
    boolean keepLevel = level == 0;
    if (smoothedBaselineMisses >= MIN_BASELINE_MISSES && baselineCredible) {
      double baseRounds = smoothedRounds[0];
      double bytesLimit = smoothedBytes[0] * BYTES_GUARD_PERCENT / 100.0 + smoothedBytesSlack;
      double bestRounds = baseRounds;
      for (int k = 1; k < shadows.length; k++) {
        double rounds = smoothedRounds[k];
        boolean bytesOk = smoothedBytes[k] <= bytesLimit;
        boolean significant =
            baseRounds - rounds
                > SIGNIFICANCE_SIGMAS * Math.sqrt(Math.max(0.0, smoothedVariance[k]));
        if (k == level) {
          // Adopting a level takes significant evidence; keeping it only takes that it still
          // passes the bytes guard and needs fewer rounds than plain LRU, so that noise in a
          // sparse sample does not make the bonus come and go.
          keepLevel = bytesOk && rounds < baseRounds;
        }
        if (bytesOk && significant && rounds < bestRounds * MIN_ROUNDS_IMPROVEMENT) {
          best = k;
          bestRounds = rounds;
        }
      }
    }
    if (best > level) {
      level++;
      stepsUp++;
    } else if (best < level && (!keepLevel || smoothedRounds[level] >= smoothedRounds[best])) {
      level--;
      stepsDown++;
    }
    bonusBytes = BONUS_LEVELS[level];
    sampledAtLastStep = sampledWorkItems;
    lastStepNanos = nowNanos;
    rebuildTrackedWindowFilter();
  }

  /** Describes the tuner's state for status pages and logs. Call with the eviction lock held. */
  String describe() {
    StringBuilder sb = new StringBuilder();
    sb.append("bonusBytes=").append(bonusBytes);
    sb.append(" stepsUp=").append(stepsUp);
    sb.append(" stepsDown=").append(stepsDown);
    sb.append(" sampleUnitBytes=").append(sampleUnit);
    sb.append(" sampledWorkItems=").append(sampledWorkItems);
    sb.append(" fetchedWorkItems=").append(fetchedWorkItems);
    sb.append(" unconfirmedRounds=").append((long) shadows[0].unconfirmedRounds);
    for (int k = 0; k < shadows.length; k++) {
      Shadow s = shadows[k];
      sb.append(" shadow").append(BONUS_LEVELS[k]).append("Rounds=").append((long) s.rounds);
      sb.append(" shadow").append(BONUS_LEVELS[k]).append("Bytes=").append((long) s.bytes);
      sb.append(" shadow").append(BONUS_LEVELS[k]).append("Nodes=").append(s.nodes.size());
    }
    return sb.toString();
  }

  @VisibleForTesting
  double shadowRounds(int levelIndex) {
    return shadows[levelIndex].rounds;
  }

  @VisibleForTesting
  double shadowBytes(int levelIndex) {
    return shadows[levelIndex].bytes;
  }

  @VisibleForTesting
  int shadowNodeCount(int levelIndex) {
    return shadows[levelIndex].nodes.size();
  }

  @VisibleForTesting
  int shadowLiveNodeCount(int levelIndex) {
    Shadow s = shadows[levelIndex];
    return s.nodes.size() - s.ghostsInCache.count - s.ghostsGone.count;
  }
}
