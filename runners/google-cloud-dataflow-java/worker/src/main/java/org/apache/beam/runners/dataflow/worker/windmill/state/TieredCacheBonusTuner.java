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
import java.util.ArrayList;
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
 * Small cells of state types that do not implement {@link ReadIndication} (currently maps, sets,
 * multimaps, ordered lists and watermark holds) remain in {@link TieredCachePolicy#SMALL_NEW} and
 * are not charged miss penalties on small-group eviction.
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
  // Fixed hash buckets for cluster-aware variance of shadow round differences across windows.
  private static final int VARIANCE_BUCKETS = 64;
  // Cap the elapsed time folded into bytes slack so idle or low-QPS gaps cannot disable the
  // bytes guard.
  private static final double MAX_SLACK_SECONDS = 2.0 * STEP_INTERVAL_NANOS / 1e9;
  // Bound re-tiering scan steps so ShadowList.insertByLastTouch stays O(1) under evictionLock.
  private static final int MAX_RETIER_SCAN = 64;

  private static final class ShadowNode {
    final long hash;
    final long windowHash;
    final boolean large;
    // Bytes the node holds in the cache; while evicted, the largest bytes it held while tracked.
    long heldBytes;
    // For a large cell, the bytes a fetch of it returns (kept up to date while it is evicted).
    long fetchBytes;
    long lastTouch;
    // Work item in which the node was created or brought back after eviction.
    long birth;
    int list = -1;
    boolean ghost;
    boolean proven;
    // Brought back by a write without a read; a read later in the same work item still fetches,
    // scaled by pendingMissHeldBytes.
    boolean pendingMiss;
    long pendingMissHeldBytes;
    // Whether the cache itself held the node when it was brought back that way.
    boolean pendingMissUnconfirmed;
    // Freshly inserted by a write without a fetch; a READ_FETCHED later in the same work item
    // still counts as a fetch.
    boolean pendingFetchOnly;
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

    /**
     * Inserts {@code n} near its {@code lastTouch} position in O(1) bounded steps from the nearer
     * list end.
     */
    void insertByLastTouch(ShadowNode n, long weight) {
      ShadowNode first = head.next;
      ShadowNode last = tail.prev;
      if (count == 0 || first == null || last == null || n.lastTouch >= first.lastTouch) {
        addFirst(n, weight);
        return;
      }
      if (n.lastTouch <= last.lastTouch) {
        n.prev = last;
        n.next = tail;
        last.next = n;
        tail.prev = n;
        total += weight;
        count++;
        return;
      }
      if (first.lastTouch - n.lastTouch <= n.lastTouch - last.lastTouch) {
        ShadowNode cur = first;
        int steps = 0;
        while (cur != tail && cur.lastTouch > n.lastTouch && steps < MAX_RETIER_SCAN) {
          ShadowNode next = cur.next;
          if (next == null) {
            break;
          }
          cur = next;
          steps++;
        }
        ShadowNode before = cur.prev;
        n.prev = before;
        n.next = cur;
        if (before != null) {
          before.next = n;
        }
        cur.prev = n;
      } else {
        ShadowNode cur = last;
        int steps = 0;
        while (cur != head && cur.lastTouch < n.lastTouch && steps < MAX_RETIER_SCAN) {
          ShadowNode prev = cur.prev;
          if (prev == null) {
            break;
          }
          cur = prev;
          steps++;
        }
        ShadowNode after = cur.next;
        n.prev = cur;
        n.next = after;
        cur.next = n;
        if (after != null) {
          after.prev = n;
        }
      }
      total += weight;
      count++;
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
    // Per-bucket round differences (baseline - this shadow) for the current interval and EWMA.
    final double[] intervalBucketDiff = new double[VARIANCE_BUCKETS];
    final double[] smoothedBucketDiff = new double[VARIANCE_BUCKETS];
    long total;
    // Cumulative estimates for status/debug reporting.
    double rounds;
    double bytes;
    double unconfirmedRounds;
    // Per-interval accumulators reset at each evaluation to avoid cumulative precision loss.
    double intervalRounds;
    double intervalBytes;
    double intervalMisses;
    double intervalUnconfirmedRounds;
    // Scale and window identity of the fetch round already counted for the current work item, or
    // zero, and how much of it is currently counted as unconfirmed.
    double workItemRoundScale;
    double workItemUnconfirmedScale;
    long workItemRoundWindow;
    // Windows whose large cell was removed/demoted into their small-cell group in the current
    // work item, so that the subsequent group access does not count the large cell's read again.
    long largeReadAccountedWindow;
    long largeReadAccountedClock = -1L;
    long @Nullable [] extraAccountedWindows;
    int extraAccountedCount;
    // Nodes shrank below cutFor on a NOT_READ ghost access; kept unlinked until endWorkItem()
    // so a sibling READ in the same work item still observes the ghost miss.
    @Nullable ArrayList<ShadowNode> deferredDrops;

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

    private void link(ShadowNode n, long heldBytes, long fetchBytes, boolean empty) {
      unlink(n);
      n.heldBytes = heldBytes;
      n.fetchBytes = n.large ? fetchBytes : 0L;
      n.lastTouch = clock;
      n.list =
          n.large
              ? TieredCachePolicy.LARGE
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
    private void countMiss(long windowHash, long fetchedBytes, double scale, boolean unconfirmed) {
      workItemHasRound = true;
      double scaledBytes = fetchedBytes * scale;
      bytes += scaledBytes;
      intervalBytes += scaledBytes;
      intervalMisses += 1.0;
      double counted = workItemRoundScale;
      double roundScale;
      if (counted == 0.0 || scale < counted) {
        roundScale = scale;
        workItemRoundWindow = windowHash;
      } else {
        roundScale = counted;
      }
      // The work item's round is unconfirmed only if every miss in it is.
      boolean roundUnconfirmed = unconfirmed && (counted == 0.0 || workItemUnconfirmedScale > 0.0);
      double unconfirmedScale = roundUnconfirmed ? roundScale : 0.0;
      double deltaRounds = roundScale - counted;
      double deltaUnconfirmed = unconfirmedScale - workItemUnconfirmedScale;
      rounds += deltaRounds;
      intervalRounds += deltaRounds;
      unconfirmedRounds += deltaUnconfirmed;
      intervalUnconfirmedRounds += deltaUnconfirmed;
      workItemRoundScale = roundScale;
      workItemUnconfirmedScale = unconfirmedScale;
    }

    private void noteLargeReadAccounted(long windowHash) {
      if (largeReadAccountedClock != clock) {
        largeReadAccountedClock = clock;
        largeReadAccountedWindow = windowHash;
        extraAccountedCount = 0;
        return;
      }
      if (largeReadAccountedWindow == windowHash) {
        return;
      }
      long[] extra = extraAccountedWindows;
      if (extra == null) {
        extra = new long[4];
        extraAccountedWindows = extra;
      }
      for (int i = 0; i < extraAccountedCount; i++) {
        if (extra[i] == windowHash) {
          return;
        }
      }
      if (extraAccountedCount == extra.length) {
        extra = Arrays.copyOf(extra, extra.length * 2);
        extraAccountedWindows = extra;
      }
      extra[extraAccountedCount++] = windowHash;
    }

    private boolean consumeLargeReadAccounted(long windowHash) {
      if (largeReadAccountedClock != clock) {
        return false;
      }
      if (largeReadAccountedWindow == windowHash) {
        long[] extra = extraAccountedWindows;
        if (extra != null && extraAccountedCount > 0) {
          largeReadAccountedWindow = extra[--extraAccountedCount];
        } else {
          largeReadAccountedClock = -1L;
        }
        return true;
      }
      long[] extra = extraAccountedWindows;
      if (extra != null) {
        for (int i = 0; i < extraAccountedCount; i++) {
          if (extra[i] == windowHash) {
            extra[i] = extra[--extraAccountedCount];
            return true;
          }
        }
      }
      return false;
    }

    /** Returns whether this shadow tracked the node before or tracks it after the access. */
    boolean access(
        long windowHash,
        long hash,
        boolean large,
        long heldBytes,
        long fetchBytes,
        ReadIndication read,
        boolean empty,
        boolean appendOnly,
        boolean sampled) {
      if (!large
          && (read == ReadIndication.READ || read == ReadIndication.READ_FETCHED)
          && consumeLargeReadAccounted(windowHash)) {
        // The read belonged to a large cell that has just been emptied/shrunk into this group and
        // was already accounted for on the large cell; avoid counting a second miss on the group.
        read = ReadIndication.NOT_READ;
        fetchBytes = 0L;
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
          countMiss(windowHash, fetchBytes, scaleFor(heldBytes), false);
          n.proven = !large;
        } else {
          n.pendingFetchOnly = !large;
          n.pendingMissHeldBytes = heldBytes;
        }
      } else if (n.ghost) {
        if (appendOnly && !readsContents) {
          // Blind append to a bag this shadow evicted: the bag stays uncached, and a later read
          // fetches all of it. Keep heldBytes at the high-water mark so growing bags stay unbiased.
          n.heldBytes = Math.max(n.heldBytes, heldBytes);
          n.fetchBytes = n.large ? fetchBytes : Math.max(n.fetchBytes, fetchBytes);
          if (!n.inCache) {
            ghostsGone.remove(n, 0L);
            n.inCache = true;
            ghostsInCache.addFirst(n, 0L);
            trimGhosts();
          }
          return true;
        }
        if (readsContents) {
          // This shadow evicted the node and its contents are needed again: one fetch.
          countMiss(
              windowHash,
              Math.max(fetchBytes, n.fetchBytes),
              scaleFor(n.heldBytes),
              n.inCache && !fetched);
          n.proven = !large;
          n.pendingMiss = false;
          n.pendingFetchOnly = false;
        } else {
          // Written without being read: back in the cache without a fetch, unless another cell of
          // a small-cell group is read later in this work item.
          n.proven = false;
          n.pendingMiss = !large;
          n.pendingMissHeldBytes = n.heldBytes;
          n.pendingMissUnconfirmed = n.inCache;
          n.pendingFetchOnly = false;
        }
        n.birth = clock;
      } else if (!large && (read == ReadIndication.READ || fetched)) {
        if (n.pendingMiss && n.birth == clock) {
          countMiss(
              windowHash,
              Math.max(fetchBytes, n.fetchBytes),
              scaleFor(n.pendingMissHeldBytes),
              n.pendingMissUnconfirmed && !fetched);
          n.pendingMiss = false;
          n.proven = true;
        } else if (fetched && n.pendingFetchOnly && n.birth == clock) {
          countMiss(
              windowHash,
              fetchBytes,
              scaleFor(sampled ? heldBytes : n.pendingMissHeldBytes),
              false);
          n.pendingFetchOnly = false;
          n.proven = true;
        } else if (n.birth != clock || fetched) {
          n.proven = true;
        }
      }
      if (n.birth != clock) {
        n.pendingMiss = false;
        n.pendingFetchOnly = false;
      }
      if (!sampled) {
        // The node shrank below its window's cut and leaves the sample. If a ghost SmallCellGroup
        // was just written with NOT_READ, keep it unlinked until endWorkItem() so a sibling READ
        // in the same work item still observes the ghost miss.
        if (n.pendingMiss && n.birth == clock) {
          boolean alreadyDeferred = n.list < 0 && !n.ghost;
          unlink(n);
          n.inCache = true;
          if (!alreadyDeferred) {
            if (deferredDrops == null) {
              deferredDrops = new ArrayList<>(2);
            }
            deferredDrops.add(n);
            hasDeferredDrops = true;
          }
        } else {
          drop(n);
        }
        return true;
      }
      link(n, heldBytes, fetchBytes, empty);
      n.inCache = true;
      evictToBudget();
      return true;
    }

    void finishDeferredDrops() {
      ArrayList<ShadowNode> drops = deferredDrops;
      if (drops != null && !drops.isEmpty()) {
        for (int i = 0; i < drops.size(); i++) {
          ShadowNode n = drops.get(i);
          if (n.list < 0 && !n.ghost) {
            nodes.remove(n.hash, n);
          }
        }
        drops.clear();
      }
    }

    /**
     * Promotes a live small-cell group on a get-only touch without resurrecting an evicted ghost.
     */
    boolean touchLiveGroup(long windowHash, long heldBytes, boolean empty, boolean sampled) {
      ShadowNode n = nodes.get(windowHash);
      if (n == null || n.ghost || n.list < 0) {
        return false;
      }
      if (!sampled) {
        drop(n);
        return true;
      }
      link(n, heldBytes, 0L, empty);
      n.inCache = true;
      evictToBudget();
      return true;
    }

    /**
     * Updates a tracked node's weight in place without advancing {@code lastTouch} or resurrecting
     * an evicted ghost.
     */
    void updateWeight(long hash, long newHeldBytes, boolean empty, boolean sampled) {
      ShadowNode n = nodes.get(hash);
      if (n == null) {
        return;
      }
      if (n.ghost) {
        if (n.large) {
          n.fetchBytes = newHeldBytes;
        }
        return;
      }
      if (n.list < 0) {
        return;
      }
      if (!sampled) {
        drop(n);
        return;
      }
      long oldCharged = chargedBytes(n.heldBytes);
      long newCharged = chargedBytes(newHeldBytes);
      int desiredList =
          n.large
              ? TieredCachePolicy.LARGE
              : TieredCachePolicy.smallList(newHeldBytes, n.proven, empty);
      if (desiredList == n.list) {
        n.heldBytes = newHeldBytes;
        if (n.large) {
          n.fetchBytes = newHeldBytes;
        }
        long delta = newCharged - oldCharged;
        lists[n.list].total += delta;
        total += delta;
      } else {
        unlink(n);
        n.heldBytes = newHeldBytes;
        n.fetchBytes = n.large ? newHeldBytes : 0L;
        n.list = desiredList;
        lists[desiredList].insertByLastTouch(n, newCharged);
        total += newCharged;
      }
      if (total > maxWeight) {
        evictToBudget();
      }
    }

    /**
     * The node went away for a reason other than eviction (cleared, resized, dropped). Returns
     * whether this shadow tracked it.
     *
     * @param read how a large cell was read in the current work item before it went away
     * @param demotedToGroup whether the large cell is transitioning into its window's small-cell
     *     group in the same work item
     */
    boolean remove(long windowHash, long hash, ReadIndication read, boolean demotedToGroup) {
      ShadowNode n = nodes.get(hash);
      if (n == null) {
        return false;
      }
      boolean fetched = read == ReadIndication.READ_FETCHED;
      if (n.large) {
        if (n.ghost && read != ReadIndication.NOT_READ) {
          // The cell was read and then emptied in the same work item (e.g. a buffer flush).
          countMiss(windowHash, n.fetchBytes, scaleFor(n.heldBytes), n.inCache && !fetched);
        }
        if (demotedToGroup
            && (read == ReadIndication.READ || read == ReadIndication.READ_FETCHED)) {
          noteLargeReadAccounted(windowHash);
        }
      }
      drop(n);
      return true;
    }

    /**
     * Accounts for a removed large cell whose ghost this shadow previously trimmed while at least
     * one sibling shadow still tracked it.
     */
    void accountTrimmedLargeRemoval(
        long windowHash,
        long knownHeldBytes,
        long knownFetchBytes,
        boolean knownInCache,
        ReadIndication read,
        boolean demotedToGroup) {
      boolean fetched = read == ReadIndication.READ_FETCHED;
      if (read != ReadIndication.NOT_READ) {
        countMiss(windowHash, knownFetchBytes, scaleFor(knownHeldBytes), knownInCache && !fetched);
      }
      if (demotedToGroup && (read == ReadIndication.READ || read == ReadIndication.READ_FETCHED)) {
        noteLargeReadAccounted(windowHash);
      }
    }

    /** Silently forgets a node invalidated or rolled back by the cache. */
    void dropSilent(long hash) {
      ShadowNode n = nodes.get(hash);
      if (n != null) {
        drop(n);
      }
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
      // Cap ghosts retained for nodes still held by the real cache (e.g., when a higher bonus or
      // small protection keeps nodes alive that a lower-bonus shadow evicted, or after drops).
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
  // without a map lookup. Rebuilt at every evaluation or if churn fills the filter past 25%.
  private final long[] trackedWindowFilter;
  private final int maxFilterMarks;
  private int filterMarks;
  private int marksAfterLastRebuild;
  private final Shadow[] shadows = new Shadow[BONUS_LEVELS.length];
  private final double[] smoothedRounds = new double[BONUS_LEVELS.length];
  private final double[] smoothedBytes = new double[BONUS_LEVELS.length];
  private double smoothedBaselineMisses;
  private double smoothedBytesSlack;
  private double smoothedUnconfirmedRounds;
  private double smoothedLevel0BaselineRounds;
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
  private boolean hasDeferredDrops;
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
    this.maxFilterMarks = filterBits >>> 2;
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
    // Use the lowest bits so the filter index is uncorrelated with cutFor(windowHash)'s top bits.
    return (int) windowHash & ((trackedWindowFilter.length << 6) - 1);
  }

  private boolean mayTrack(long windowHash) {
    int i = filterIndex(windowHash);
    return (trackedWindowFilter[i >>> 6] & (1L << i)) != 0L;
  }

  private void markTracked(long windowHash) {
    int i = filterIndex(windowHash);
    int word = i >>> 6;
    long bit = 1L << i;
    if ((trackedWindowFilter[word] & bit) == 0L) {
      trackedWindowFilter[word] |= bit;
      if (++filterMarks > Math.max(maxFilterMarks, marksAfterLastRebuild * 2)) {
        rebuildTrackedWindowFilter();
      }
    }
  }

  private void rebuildTrackedWindowFilter() {
    Arrays.fill(trackedWindowFilter, 0L);
    filterMarks = 0;
    for (Shadow s : shadows) {
      for (ShadowNode n : s.nodes.values()) {
        int i = filterIndex(n.windowHash);
        int word = i >>> 6;
        long bit = 1L << i;
        if ((trackedWindowFilter[word] & bit) == 0L) {
          trackedWindowFilter[word] |= bit;
          filterMarks++;
        }
      }
    }
    marksAfterLastRebuild = filterMarks;
  }

  /** Starts a work item; at most one fetch round per shadow is counted until the next. */
  void beginWorkItem() {
    endWorkItem();
    clock++;
  }

  /**
   * Folds the finished work item into each shadow's window-bucketed round difference against the
   * plain-LRU shadow. Grouping by {@code windowHash} captures cluster-sampling correlation across
   * repeated accesses to the same sampled window (both within and across intervals) as well as
   * paired cancellation on work items the shadows agree on.
   */
  private void endWorkItem() {
    if (workItemFetched) {
      workItemFetched = false;
      fetchedWorkItems++;
    }
    workItemSampled = false;
    if (hasDeferredDrops) {
      hasDeferredDrops = false;
      for (Shadow s : shadows) {
        s.finishDeferredDrops();
      }
    }
    if (!workItemHasRound) {
      return;
    }
    workItemHasRound = false;
    double base = shadows[0].workItemRoundScale;
    long baseWindow = shadows[0].workItemRoundWindow;
    shadows[0].workItemRoundScale = 0.0;
    shadows[0].workItemUnconfirmedScale = 0.0;
    shadows[0].workItemRoundWindow = 0L;
    for (int k = 1; k < shadows.length; k++) {
      Shadow s = shadows[k];
      double scale = s.workItemRoundScale;
      if (base != scale) {
        if (base > 0.0 && scale > 0.0 && baseWindow != s.workItemRoundWindow) {
          // Both shadows missed different windows: attribute each miss to its own window's bucket
          // so a single sampled window on one side cannot be smeared across many buckets.
          s.intervalBucketDiff[(int) baseWindow & (VARIANCE_BUCKETS - 1)] += base;
          s.intervalBucketDiff[(int) s.workItemRoundWindow & (VARIANCE_BUCKETS - 1)] -= scale;
        } else {
          long bucketWindow = base > 0.0 ? baseWindow : s.workItemRoundWindow;
          s.intervalBucketDiff[(int) bucketWindow & (VARIANCE_BUCKETS - 1)] += base - scale;
        }
      }
      s.workItemRoundScale = 0.0;
      s.workItemUnconfirmedScale = 0.0;
      s.workItemRoundWindow = 0L;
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
    accessGroup(windowHash, heldBytes, readBytes, read, empty, false);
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
   * @param appendOnly whether every touched cell in the group was a blind bag append (not read and
   *     not cleared by the user)
   */
  void accessGroup(
      long windowHash,
      long heldBytes,
      long readBytes,
      ReadIndication read,
      boolean empty,
      boolean appendOnly) {
    if (read == ReadIndication.READ_FETCHED) {
      workItemFetched = true;
    }
    boolean sampled = heldBytes > cutFor(windowHash);
    if (!sampled && !mayTrack(windowHash)) {
      return;
    }
    access(windowHash, windowHash, false, heldBytes, readBytes, read, empty, appendOnly, sampled);
  }

  /**
   * Reports that the current work item touched a large cell.
   *
   * @param windowHash stable identity of the cell's (key, stateFamily, window)
   * @param tagHash hash of the cell's tag within the window
   * @param heldBytes bytes the cell now holds in the cache
   * @param read the cell's read indication
   * @param appendOnly whether the cell is a bag that was only appended to
   */
  void accessLarge(
      long windowHash, int tagHash, long heldBytes, ReadIndication read, boolean appendOnly) {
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
      boolean empty,
      boolean appendOnly,
      boolean sampled) {
    boolean tracked = false;
    for (Shadow s : shadows) {
      tracked |=
          s.access(
              windowHash, hash, large, heldBytes, fetchBytes, read, empty, appendOnly, sampled);
    }
    if (tracked) {
      noteSampledWorkItem();
      if (sampled) {
        markTracked(windowHash);
      }
    }
  }

  /**
   * Reports a get-only touch of a small-cell group (no {@code put} in this work item): promotes
   * live shadow nodes without resurrecting evicted ghosts.
   */
  void touchLiveGroup(long windowHash, long heldBytes, boolean empty) {
    if (!mayTrack(windowHash)) {
      return;
    }
    boolean sampled = heldBytes > cutFor(windowHash);
    boolean tracked = false;
    for (Shadow s : shadows) {
      tracked |= s.touchLiveGroup(windowHash, heldBytes, empty, sampled);
    }
    if (tracked) {
      noteSampledWorkItem();
    }
  }

  /** Reports an in-place weight/empty change on a small-cell group without promoting it. */
  void updateGroupWeight(long windowHash, long newHeldBytes, boolean empty) {
    if (!mayTrack(windowHash)) {
      return;
    }
    boolean sampled = newHeldBytes > cutFor(windowHash);
    for (Shadow s : shadows) {
      s.updateWeight(windowHash, newHeldBytes, empty, sampled);
    }
  }

  /** Reports an in-place weight reduction on a large cell (e.g. shrink) without promoting it. */
  void updateLargeWeight(long windowHash, int tagHash, long newHeldBytes) {
    if (!mayTrack(windowHash)) {
      return;
    }
    long hash = TieredCachePolicy.cellHash(windowHash, tagHash);
    boolean sampled = newHeldBytes > cutFor(windowHash);
    for (Shadow s : shadows) {
      s.updateWeight(hash, newHeldBytes, false, sampled);
    }
  }

  /** Reports that a small-cell group went away for a reason other than eviction. */
  void removeGroup(long windowHash) {
    if (!mayTrack(windowHash)) {
      return;
    }
    boolean tracked = false;
    for (Shadow s : shadows) {
      tracked |= s.remove(windowHash, windowHash, ReadIndication.NOT_READ, false);
    }
    if (tracked) {
      noteSampledWorkItem();
    }
  }

  /**
   * Reports that a tag is no longer a large cell because it shrank or cleared into its window's
   * small-cell group.
   *
   * @param read the cell's read indication for the current work item
   */
  void removeLarge(long windowHash, int tagHash, ReadIndication read) {
    removeLarge(windowHash, tagHash, read, true);
  }

  /**
   * Reports that a tag is not, or is no longer, a large cell.
   *
   * @param read the cell's read indication for the current work item
   * @param demotedToGroup {@code true} if the tag is moving into its window's small-cell group in
   *     the same work item; {@code false} if it was dropped outright (e.g. oversized)
   * @return {@code true} if at least one shadow tracked this tag as a large cell
   */
  boolean removeLarge(long windowHash, int tagHash, ReadIndication read, boolean demotedToGroup) {
    if (read == ReadIndication.READ_FETCHED) {
      workItemFetched = true;
    }
    if (!mayTrack(windowHash)) {
      return false;
    }
    long hash = TieredCachePolicy.cellHash(windowHash, tagHash);
    long knownHeldBytes = 0L;
    long knownFetchBytes = 0L;
    boolean knownInCache = false;
    boolean anyHadLarge = false;
    for (Shadow s : shadows) {
      ShadowNode n = s.nodes.get(hash);
      if (n != null && n.large) {
        anyHadLarge = true;
        if (n.heldBytes > knownHeldBytes) {
          knownHeldBytes = n.heldBytes;
        }
        if (n.fetchBytes > knownFetchBytes) {
          knownFetchBytes = n.fetchBytes;
        }
        knownInCache |= n.inCache;
      }
    }
    if (!anyHadLarge) {
      return false;
    }
    for (Shadow s : shadows) {
      if (!s.remove(windowHash, hash, read, demotedToGroup)) {
        // Every shadow shares cutFor(windowHash), so a shadow missing a large cell that another
        // shadow still tracks must have evicted it and trimmed its ghost. Charge the miss at the
        // large cell's scale rather than dropping it or letting a demoted small-group access charge
        // an inflated small-group scale.
        s.accountTrimmedLargeRemoval(
            windowHash, knownHeldBytes, knownFetchBytes, knownInCache, read, demotedToGroup);
      }
    }
    noteSampledWorkItem();
    return true;
  }

  /** Silently drops a small-cell group invalidated or rolled back by the cache. */
  void dropGroup(long windowHash) {
    if (!mayTrack(windowHash)) {
      return;
    }
    for (Shadow s : shadows) {
      s.dropSilent(windowHash);
    }
  }

  /** Silently drops a large cell invalidated or rolled back by the cache. */
  void dropLarge(long windowHash, int tagHash) {
    if (!mayTrack(windowHash)) {
      return;
    }
    long hash = TieredCachePolicy.cellHash(windowHash, tagHash);
    for (Shadow s : shadows) {
      s.dropSilent(hash);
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
   * Called on every persist (dirty or read-only); returns {@code true} occasionally, when the
   * caller should read the clock and call {@link #maybeStep}.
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
    double slackSeconds =
        Math.min(Math.max(0.0, (nowNanos - lastStepNanos) / 1e9), MAX_SLACK_SECONDS);
    double baseIntervalRounds = shadows[0].intervalRounds;
    double baseIntervalMisses = shadows[0].intervalMisses;
    double baseIntervalUnconfirmed = shadows[0].intervalUnconfirmedRounds;
    double[] variance = new double[shadows.length];
    for (int k = 0; k < shadows.length; k++) {
      Shadow s = shadows[k];
      smoothedRounds[k] = smoothedRounds[k] * EVIDENCE_DECAY + s.intervalRounds;
      smoothedBytes[k] = smoothedBytes[k] * EVIDENCE_DECAY + s.intervalBytes;
      if (k > 0) {
        double var = 0.0;
        for (int b = 0; b < VARIANCE_BUCKETS; b++) {
          double d = s.smoothedBucketDiff[b] * EVIDENCE_DECAY + s.intervalBucketDiff[b];
          s.smoothedBucketDiff[b] = d;
          s.intervalBucketDiff[b] = 0.0;
          var += d * d;
        }
        variance[k] = var;
      }
      s.intervalRounds = 0.0;
      s.intervalBytes = 0.0;
      s.intervalMisses = 0.0;
      s.intervalUnconfirmedRounds = 0.0;
    }
    smoothedBaselineMisses = smoothedBaselineMisses * EVIDENCE_DECAY + baseIntervalMisses;
    smoothedBytesSlack =
        smoothedBytesSlack * EVIDENCE_DECAY + BYTES_SLACK_PER_SECOND * slackSeconds;
    boolean baselineCredible;
    if (level == 0) {
      smoothedUnconfirmedRounds =
          smoothedUnconfirmedRounds * EVIDENCE_DECAY + baseIntervalUnconfirmed;
      smoothedLevel0BaselineRounds =
          smoothedLevel0BaselineRounds * EVIDENCE_DECAY + baseIntervalRounds;
      baselineCredible =
          smoothedLevel0BaselineRounds > 0.0
              && smoothedUnconfirmedRounds
                  <= MAX_UNCONFIRMED_BASELINE_SHARE * smoothedLevel0BaselineRounds;
    } else {
      smoothedUnconfirmedRounds = 0.0;
      smoothedLevel0BaselineRounds = 0.0;
      baselineCredible = true;
    }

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
            baseRounds - rounds > SIGNIFICANCE_SIGMAS * Math.sqrt(Math.max(0.0, variance[k]));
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

  @VisibleForTesting
  boolean shadowTracksLarge(int levelIndex, long windowHash, int tagHash) {
    ShadowNode n = shadows[levelIndex].nodes.get(TieredCachePolicy.cellHash(windowHash, tagHash));
    return n != null && n.large;
  }
}
