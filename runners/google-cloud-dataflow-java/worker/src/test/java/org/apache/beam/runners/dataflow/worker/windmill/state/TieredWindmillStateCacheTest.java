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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.Futures;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.core.cache.ReadIndication;
import org.apache.beam.runners.core.cache.TieredCacheBonusTuner;
import org.apache.beam.runners.core.cache.TieredCachePolicy;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.state.TieredWindmillStateCache.FamilySession;
import org.apache.beam.runners.dataflow.worker.windmill.state.TieredWindmillStateCache.KeyEntry;
import org.apache.beam.runners.dataflow.worker.windmill.state.TieredWindmillStateCache.LargeNode;
import org.apache.beam.runners.dataflow.worker.windmill.state.TieredWindmillStateCache.SmallCellGroup;
import org.apache.beam.runners.dataflow.worker.windmill.state.TieredWindmillStateCache.Tier;
import org.apache.beam.runners.dataflow.worker.windmill.state.TieredWindmillStateCache.WindowEntry;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.State;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.apache.beam.sdk.util.Weighted;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Direct unit tests for {@link TieredWindmillStateCache}. */
@RunWith(JUnit4.class)
public class TieredWindmillStateCacheTest {

  private static final String COMP = "comp";
  private static final String FAM1 = "f1";
  private static final String FAM2 = "f2";
  private static final StateNamespace GLOBAL = StateNamespaces.global();

  @Rule public transient Timeout globalTimeout = Timeout.seconds(120);

  private static WindmillComputationKey key(String name) {
    return WindmillComputationKey.create(COMP, ByteString.copyFromUtf8(name), name.hashCode());
  }

  private static InternedByteString tag(String name) {
    return InternedByteString.of(ByteString.copyFromUtf8(name));
  }

  private static StateNamespace windowNs(long startMs, long endMs) {
    return StateNamespaces.window(
        IntervalWindow.getCoder(),
        new IntervalWindow(Instant.ofEpochMilli(startMs), Instant.ofEpochMilli(endMs)));
  }

  /**
   * A cached cell under test control. {@link #plain} cells are ordinary cells that do not track
   * reads; {@link #reporting} cells report a chosen {@link ReadIndication}.
   */
  private static final class FakeState extends WindmillState implements State {
    final @Nullable String label;
    // Reported by every consumeReadIndication() call until the test changes it.
    ReadIndication readIndication = ReadIndication.UNTRACKED;
    int readIndicationsConsumed;
    long shrinkableBytes;
    long forcedShrinkReturn = -1L;
    boolean retainAfterShrink = true;
    final AtomicInteger shrinkCalls = new AtomicInteger();
    @Nullable Runnable onShrink;

    FakeState() {
      this(null);
    }

    FakeState(@Nullable String label) {
      this.label = label;
    }

    static FakeState plain() {
      return new FakeState();
    }

    static FakeState plain(String label) {
      return new FakeState(label);
    }

    static FakeState reporting(ReadIndication readIndication) {
      FakeState s = new FakeState();
      s.readIndication = readIndication;
      return s;
    }

    @Override
    public void clear() {}

    @Override
    Future<Windmill.WorkItemCommitRequest> persist(WindmillStateCache.ForKeyAndFamily cache) {
      return Futures.immediateFuture(Windmill.WorkItemCommitRequest.getDefaultInstance());
    }

    @Override
    ReadIndication consumeReadIndication() {
      readIndicationsConsumed++;
      return readIndication;
    }

    @Override
    long shrinkBy(long bytesToFree) {
      shrinkCalls.incrementAndGet();
      if (onShrink != null) {
        onShrink.run();
      }
      if (forcedShrinkReturn >= 0L) {
        return forcedShrinkReturn;
      }
      if (bytesToFree <= 0L || shrinkableBytes <= 0L) {
        return 0L;
      }
      long freed = Math.min(bytesToFree, shrinkableBytes);
      shrinkableBytes -= freed;
      return freed;
    }

    @Override
    boolean shouldRetainInCache() {
      return retainAfterShrink;
    }
  }

  // Per-window and per-cell weights, mirroring the Guava-backed cache.
  private static final long WINDOW = TieredWindmillStateCache.WINDOW_OVERHEAD;
  private static final long CELL = TieredWindmillStateCache.CELL_OVERHEAD;

  /**
   * Returns a cache running the plain core rule: no small-state protection and no retention bonus,
   * so the victim is always the least recently used node across all lists.
   */
  private static TieredWindmillStateCache newCache(long maxWeightBytes, long largeThresholdBytes) {
    return newCache(maxWeightBytes, largeThresholdBytes, 0);
  }

  /** Returns a cache with small-state protection and no retention bonus. */
  private static TieredWindmillStateCache newCache(
      long maxWeightBytes, long largeThresholdBytes, int smallProtectPercent) {
    return new TieredWindmillStateCache(
        maxWeightBytes, largeThresholdBytes, smallProtectPercent, 0L, 4);
  }

  // Summary row of a cache that holds no nodes in any list.
  private static final String EMPTY_ENTRIES_HTML =
      "Entries</th><td>smallCells=0 (reReferenced=0), large=0</td>";

  private static String renderHtml(TieredWindmillStateCache cache) {
    StringWriter sw = new StringWriter();
    cache.appendSummaryHtml(new PrintWriter(sw), Long.MAX_VALUE);
    return sw.toString();
  }

  /** Returns the small-cell group of the key's global window in {@link #FAM1}. */
  private static SmallCellGroup smallGroup(KeyEntry ke) {
    WindowEntry we = ke.getWindow(FAM1, GLOBAL.getCacheKey());
    assertNotNull(we);
    assertNotNull(we.smallCells);
    return we.smallCells;
  }

  /**
   * Runs one work item on a key that puts one cell into its global window, and returns the key's
   * entry.
   */
  private static KeyEntry workItem(
      TieredWindmillStateCache cache,
      String keyName,
      long workToken,
      String tagName,
      State state,
      long weight) {
    FamilySession session = cache.openFamily(cache.forKey(key(keyName), 1L, workToken), FAM1);
    session.put(GLOBAL, tag(tagName), state, weight);
    session.persist(Long.MAX_VALUE);
    return session.keyEntry;
  }

  /** Writes one cell on a new key in a work item of its own and returns the key's entry. */
  private static KeyEntry writeCell(
      TieredWindmillStateCache cache, String keyName, State state, long weight) {
    return workItem(cache, keyName, 1L, "c", state, weight);
  }

  @Test
  public void testSmallCellGroupPutOverwriteRemoveAndShrinkWithHysteresis() {
    KeyEntry ke = new KeyEntry(key("k"), 1L, 1L, 0L);
    WindowEntry we = new WindowEntry(ke, FAM1, GLOBAL.getCacheKey());
    SmallCellGroup group = new SmallCellGroup(we);
    we.smallCells = group;

    assertEquals(2, group.tags.length);
    assertEquals(0, group.size);
    assertFalse(group.remove(tag("missing")));

    // Insert 16 distinct tags -> backing arrays grow 2 -> 4 -> 8 -> 16.
    FakeState[] states = new FakeState[16];
    for (int i = 0; i < 16; i++) {
      states[i] = FakeState.plain();
      assertTrue(group.put(tag("t" + i), states[i], 10L + i));
    }
    assertEquals(16, group.size);
    assertEquals(16, group.tags.length);
    assertEquals(16 * 10L + (15 * 16L) / 2L, group.payloadWeight);

    // Overwriting with identical (state, weight) returns false; changing weight or state returns
    // true and updates payloadWeight accurately.
    assertFalse(group.put(tag("t0"), states[0], 10L));
    assertTrue(group.put(tag("t0"), states[0], 110L));
    assertEquals(16 * 10L + 120L + 100L, group.payloadWeight);
    FakeState replacement = FakeState.plain();
    assertTrue(group.put(tag("t0"), replacement, 10L));
    assertSame(replacement, group.get(tag("t0")));
    assertEquals(16 * 10L + 120L, group.payloadWeight);

    // Remove 11 entries (head, middle, tail) leaving size = 5 (> 16 / 4): no shrink yet.
    assertTrue(group.remove(tag("t0")));
    assertTrue(group.remove(tag("t7")));
    assertTrue(group.remove(tag("t15")));
    for (int i = 1; i <= 8; i++) {
      if (i != 7) {
        assertTrue(group.remove(tag("t" + i)));
      }
    }
    assertTrue(group.remove(tag("t9")));
    assertEquals(5, group.size);
    assertEquals(16, group.tags.length);

    // Remove 1 more -> size = 4 (== 16 / 4): halves capacity 16 -> 8.
    assertTrue(group.remove(tag("t10")));
    assertEquals(4, group.size);
    assertEquals(8, group.tags.length);
    assertEquals(8, group.states.length);
    assertEquals(8, group.weights.length);
    for (int i = 11; i <= 14; i++) {
      assertSame(states[i], group.get(tag("t" + i)));
    }
    for (int i = group.size; i < group.tags.length; i++) {
      assertNull(group.tags[i]);
      assertNull(group.states[i]);
      assertEquals(0L, group.weights[i]);
    }

    // Remove 2 more -> size = 2 (== 8 / 4): halves capacity 8 -> 4.
    assertTrue(group.remove(tag("t11")));
    assertTrue(group.remove(tag("t12")));
    assertEquals(2, group.size);
    assertEquals(4, group.tags.length);

    // Alternating put/remove between size 2 and 4 never reallocates past 4 or shrinks below 4.
    for (int round = 0; round < 5; round++) {
      group.put(tag("a"), FakeState.plain(), 5L);
      group.put(tag("b"), FakeState.plain(), 5L);
      assertEquals(4, group.size);
      assertEquals(4, group.tags.length);
      assertTrue(group.remove(tag("a")));
      assertTrue(group.remove(tag("b")));
      assertEquals(2, group.size);
      assertEquals(4, group.tags.length);
    }

    // Dropping to 1 or 0 keeps capacity at 4 (does not allocate replacement arrays on empty).
    assertTrue(group.remove(tag("t13")));
    assertEquals(1, group.size);
    assertEquals(4, group.tags.length);
    assertNull(group.tags[1]);
    assertNull(group.states[1]);
    assertEquals(0L, group.weights[1]);
    assertEquals(24L, group.payloadWeight);

    assertTrue(group.remove(tag("t14")));
    assertEquals(0, group.size);
    assertEquals(0L, group.payloadWeight);
    assertEquals(4, group.tags.length);
  }

  @Test
  public void testSmallCellGroupTagIndexPromotionDemotionAndSwapIntegrity() {
    KeyEntry ke = new KeyEntry(key("k"), 1L, 1L, 0L);
    WindowEntry we = new WindowEntry(ke, FAM1, GLOBAL.getCacheKey());
    SmallCellGroup group = new SmallCellGroup(we);

    FakeState[] states = new FakeState[40];
    for (int i = 0; i < 32; i++) {
      states[i] = FakeState.plain();
      group.put(tag("t" + i), states[i], 10L);
    }
    assertNull(group.tagIndex);
    assertEquals(32L * CELL + 320L, group.computedWeight());

    // 33rd tag promotes to the auxiliary tagIndex. Neither the index nor the doubled backing
    // arrays are charged: weight stays one hash-map entry per cell plus the payload.
    for (int i = 32; i < 40; i++) {
      states[i] = FakeState.plain();
      group.put(tag("t" + i), states[i], 10L);
    }
    assertNotNull(group.tagIndex);
    assertEquals(40, group.tagIndex.size());
    assertEquals(64, group.tags.length);
    assertEquals(40L * CELL + 400L, group.computedWeight());

    // Removing from head/middle exercises swap-with-last index updates; stays indexed at size 17.
    for (int i = 0; i < 23; i++) {
      assertTrue(group.remove(tag("t" + i)));
    }
    assertEquals(17, group.size);
    assertNotNull(group.tagIndex);
    for (int i = 23; i < 40; i++) {
      assertSame(states[i], group.get(tag("t" + i)));
    }
    // Overwriting a moved element while indexed updates the right slot.
    FakeState updated = FakeState.plain();
    assertTrue(group.put(tag("t39"), updated, 25L));
    assertSame(updated, group.get(tag("t39")));

    // Dropping to 16 demotes tagIndex back to null and halves backing capacity 64 -> 32.
    assertTrue(group.remove(tag("t23")));
    assertEquals(16, group.size);
    assertNull(group.tagIndex);
    assertEquals(32, group.tags.length);
    for (int i = 24; i < 39; i++) {
      assertSame(states[i], group.get(tag("t" + i)));
    }
    assertSame(updated, group.get(tag("t39")));
    assertEquals(16L * CELL + 15L * 10L + 25L, group.computedWeight());
  }

  @Test
  public void testKeyEntryInlineSingleWindowPromotionDemotionAndTokenUpdates() {
    KeyEntry ke = new KeyEntry(key("k"), 10L, 5L, 0L);
    // Every window of a key is charged the per-window overhead plus the key's bytes.
    long perWindow = WINDOW + 1L;
    assertEquals(perWindow, ke.keyOverhead());
    assertEquals(0L, ke.keyAndMapOverhead());
    assertFalse(ke.hasWindows());
    assertEquals(0, ke.windowCount());

    WindowEntry w1 = new WindowEntry(ke, FAM1, GLOBAL.getCacheKey());
    ke.putWindow(w1);
    assertSame(w1, ke.singleWindow);
    assertNull(ke.windows);
    assertEquals(1, ke.windowCount());
    assertEquals(perWindow, ke.keyAndMapOverhead());
    assertSame(w1, ke.getWindow(FAM1, GLOBAL.getCacheKey()));
    assertNull(ke.getWindow(FAM2, GLOBAL.getCacheKey()));

    // Replacing the same (family, namespace) stays inline.
    WindowEntry w1b = new WindowEntry(ke, FAM1, GLOBAL.getCacheKey());
    ke.putWindow(w1b);
    assertSame(w1b, ke.singleWindow);
    assertNull(ke.windows);

    // Adding a second entry (even same namespace in a different stateFamily) promotes to HashMap.
    WindowEntry w2 = new WindowEntry(ke, FAM2, GLOBAL.getCacheKey());
    ke.putWindow(w2);
    assertNull(ke.singleWindow);
    assertNotNull(ke.windows);
    assertEquals(2, ke.windowCount());
    assertEquals(2L * perWindow, ke.keyAndMapOverhead());
    assertSame(w1b, ke.getWindow(FAM1, GLOBAL.getCacheKey()));
    assertSame(w2, ke.getWindow(FAM2, GLOBAL.getCacheKey()));

    // Removing an unrelated instance for the same key is a no-op.
    ke.removeWindow(w1);
    assertEquals(2, ke.windowCount());

    // Removing down to 1 demotes back to the inline singleWindow slot.
    ke.removeWindow(w1b);
    assertSame(w2, ke.singleWindow);
    assertNull(ke.windows);
    assertEquals(1, ke.windowCount());
    assertEquals(perWindow, ke.keyAndMapOverhead());

    ke.removeWindow(w2);
    assertFalse(ke.hasWindows());
    assertNull(ke.singleWindow);
    assertNull(ke.windows);
    assertEquals(0, ke.windowCount());
    assertEquals(0L, ke.keyAndMapOverhead());

    // updateTokens enforces exact cacheToken match and strictly increasing workToken.
    assertFalse(ke.updateTokens(11L, 6L));
    assertFalse(ke.updateTokens(10L, 5L));
    assertFalse(ke.updateTokens(10L, 4L));
    assertTrue(ke.updateTokens(10L, 6L));
    assertEquals(6L, ke.workToken);
  }

  @Test
  public void testStatelessForKeyAndZeroCapacityDoNotInsertIntoKeyIndex() {
    assertThrows(IllegalArgumentException.class, () -> newCache(-1L, 1024L));

    TieredWindmillStateCache zero = newCache(0L, 1024L);
    KeyEntry ke = zero.forKey(key("k"), 1L, 1L);
    FamilySession s1 = zero.openFamily(ke, FAM1);
    assertFalse(s1.attached);
    assertNull(s1.get(GLOBAL, tag("t")));
    s1.put(GLOBAL, tag("t"), FakeState.plain(), 100L);
    s1.persist(Long.MAX_VALUE);
    // Second openFamily on zero-capacity cache also remains detached and leaves keyIndex empty.
    FamilySession s2 = zero.openFamily(ke, FAM2);
    assertFalse(s2.attached);
    s2.put(GLOBAL, tag("t"), FakeState.plain(), 100L);
    s2.persist(Long.MAX_VALUE);
    assertEquals(0L, zero.getWeight());
    assertEquals(0L, zero.getKeyCount());

    // Stateless stages call forKey() without ever calling openFamily() or persist().
    TieredWindmillStateCache normal = newCache(10_000L, 1024L);
    for (int i = 0; i < 50; i++) {
      normal.forKey(key("stateless" + i), 1L, 1L);
    }
    assertEquals(0L, normal.getKeyCount());
    assertEquals(0L, normal.getWeight());

    // Read-only misses across sibling FamilySessions also never populate keyIndex.
    KeyEntry kMiss = normal.forKey(key("miss"), 1L, 1L);
    FamilySession m1 = normal.openFamily(kMiss, FAM1);
    FamilySession m2 = normal.openFamily(kMiss, FAM2);
    assertNull(m1.get(GLOBAL, tag("absent")));
    assertNull(m2.get(GLOBAL, tag("absent")));
    m1.persist(Long.MAX_VALUE);
    m2.persist(Long.MAX_VALUE);
    assertEquals(0L, normal.getKeyCount());
    assertEquals(0L, normal.getWeight());
  }

  @Test
  public void testStagedPutsInvisibleUntilPersistAndSafeOnInvalidateInFlight() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");

    // Seed with a small cell.
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FakeState initial = FakeState.plain("v0");
    FamilySession seed = cache.openFamily(ke, FAM1);
    seed.put(GLOBAL, tag("t"), initial, 50L);
    seed.persist(Long.MAX_VALUE);
    long initialWeight = cache.getWeight();

    // Stage a small -> large transition and a brand new cell; neither mutates shared state before
    // persist().
    FakeState stagedLarge = FakeState.plain("v1");
    FakeState stagedExtra = FakeState.plain("v2");
    FamilySession s = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    s.put(GLOBAL, tag("t"), stagedLarge, 500L);
    s.put(GLOBAL, tag("extra"), stagedExtra, 40L);
    assertSame(stagedLarge, s.get(GLOBAL, tag("t")));
    assertSame(stagedExtra, s.get(GLOBAL, tag("extra")));
    assertEquals(initialWeight, cache.getWeight());
    WindowEntry we = ke.getWindow(FAM1, GLOBAL.getCacheKey());
    assertNotNull(we);
    assertNotNull(we.smallCells);
    assertSame(initial, we.smallCells.get(tag("t")));
    assertNull(we.smallCells.get(tag("extra")));
    assertNull(we.largeCells);

    // Sibling session that did not write these tags still sees the committed state (not staged).
    FamilySession sibling = cache.openFamily(ke, FAM1);
    assertSame(initial, sibling.get(GLOBAL, tag("t")));
    assertNull(sibling.get(GLOBAL, tag("extra")));
    sibling.persist(Long.MAX_VALUE);
    assertEquals(1, ke.inFlight);

    // Invalidate while staged session is in flight: weight drops immediately, eagerInvalidations
    // increments, and later persist() (even twice) neither resurrects nor double-decrements.
    cache.invalidate(ck);
    assertTrue(ke.invalidated);
    assertTrue(ke.evicted);
    assertEquals(0L, cache.getWeight());
    assertEquals(0L, cache.getKeyCount());
    assertEquals(1L, cache.getEagerInvalidations());

    s.persist(Long.MAX_VALUE);
    s.persist(Long.MAX_VALUE);
    assertEquals(0, ke.inFlight);
    assertNull(ke.singleWindow);
    assertNull(ke.windows);
    assertEquals(0L, cache.getWeight());
    assertEquals(0L, cache.getKeyCount());
  }

  @Test
  public void testSiblingSessionSurvivesWhenFirstDropsLastCell() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");

    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession seed = cache.openFamily(ke, FAM1);
    seed.put(GLOBAL, tag("t"), FakeState.plain(), 100L);
    seed.persist(Long.MAX_VALUE);
    assertEquals(1L, cache.getKeyCount());

    // f1 drops the only cell (oversized) while f2 is open and writes a valid cell.
    KeyEntry k2 = cache.forKey(ck, 1L, 2L);
    FamilySession f1 = cache.openFamily(k2, FAM1);
    FamilySession f2 = cache.openFamily(k2, FAM2);
    f1.put(GLOBAL, tag("t"), FakeState.plain(), 1_000L);
    f1.persist(500L);
    assertFalse(k2.evicted);
    assertEquals(1, k2.inFlight);

    FakeState saved = FakeState.plain("saved");
    f2.put(GLOBAL, tag("u"), saved, 100L);
    f2.persist(500L);
    assertFalse(k2.evicted);
    assertEquals(1L, cache.getKeyCount());

    FamilySession check = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM2);
    assertSame(saved, check.get(GLOBAL, tag("u")));
    check.persist(Long.MAX_VALUE);

    // If f2 finishes read-only after f1 drops the last cell, the now-empty key is pruned.
    KeyEntry k3 = cache.forKey(ck, 1L, 4L);
    FamilySession d1 = cache.openFamily(k3, FAM2);
    FamilySession d2 = cache.openFamily(k3, FAM1);
    d1.put(GLOBAL, tag("u"), FakeState.plain(), 1_000L);
    d1.persist(500L);
    assertFalse(k3.evicted);
    d2.persist(500L);
    assertTrue(k3.evicted);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());
  }

  @Test
  public void testThresholdBoundaryWeightAccountingAndTierTransitions() {
    long threshold = 256L;
    TieredWindmillStateCache cache = newCache(100_000L, threshold);
    WindmillComputationKey ck = key("k1");
    InternedByteString t = tag("c");
    FakeState s = FakeState.plain();

    // Exactly at threshold stays in SmallCellGroup, which starts out in Tier.SMALL_NEW.
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession s1 = cache.openFamily(ke, FAM1);
    s1.put(GLOBAL, t, s, threshold);
    s1.persist(Long.MAX_VALUE);
    WindowEntry we = ke.getWindow(FAM1, GLOBAL.getCacheKey());
    assertNotNull(we);
    assertNotNull(we.smallCells);
    assertEquals(Tier.SMALL_NEW, we.smallCells.linkedTier);
    assertNull(we.largeCells);
    long expectedSmallWeight = (WINDOW + 2L) + CELL + threshold;
    assertEquals(expectedSmallWeight, cache.getWeight());

    // Threshold + 1 promotes from SmallCellGroup to LargeNode (Tier.LARGE).
    FamilySession s2 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    s2.put(GLOBAL, t, s, threshold + 1L);
    s2.persist(Long.MAX_VALUE);
    assertNull(we.smallCells);
    assertNotNull(we.largeCells);
    LargeNode ln = we.largeCells.get(t);
    assertNotNull(ln);
    assertEquals(Tier.LARGE, ln.linkedTier);
    assertEquals((WINDOW + 2L) + CELL + (threshold + 1L), cache.getWeight());

    // Adding a small sibling coexists with the LargeNode.
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    assertSame(s, s3.get(GLOBAL, t));
    s3.put(GLOBAL, tag("sibling"), FakeState.plain(), 10L);
    s3.persist(Long.MAX_VALUE);
    assertEquals(Tier.LARGE, ln.linkedTier);
    assertEquals((WINDOW + 2L) + CELL + (threshold + 1L) + CELL + 10L, cache.getWeight());

    // Shrinking back to the threshold returns the cell to SmallCellGroup alongside its sibling.
    FamilySession s4 = cache.openFamily(cache.forKey(ck, 1L, 4L), FAM1);
    s4.put(GLOBAL, t, s, threshold);
    s4.persist(Long.MAX_VALUE);
    assertNotNull(we.smallCells);
    assertNull(we.largeCells);
    assertTrue(we.smallCells.linkedTier.isSmall());
    assertEquals(expectedSmallWeight + CELL + 10L, cache.getWeight());
  }

  @Test
  public void testOversizedEntriesAndDynamicLimitLoweringAndOverflow() {
    TieredWindmillStateCache cache = newCache(2_000L, 256L);
    WindmillComputationKey existingKey = key("keep");
    FamilySession keep = cache.openFamily(cache.forKey(existingKey, 1L, 1L), FAM1);
    keep.put(GLOBAL, tag("k"), FakeState.plain(), 50L);
    keep.persist(Long.MAX_VALUE);
    long keptWeight = cache.getWeight();

    // Single LargeNode or SmallCellGroup exceeding maxWeight (and Long.MAX_VALUE) is dropped
    // without wiping existing cached keys.
    FamilySession huge = cache.openFamily(cache.forKey(key("huge"), 1L, 1L), FAM1);
    huge.put(GLOBAL, tag("lg"), FakeState.plain(), 5_000L);
    huge.put(GLOBAL, tag("max"), FakeState.plain(), Long.MAX_VALUE);
    huge.persist(Long.MAX_VALUE);
    assertEquals(keptWeight, cache.getWeight());
    assertEquals(1L, cache.getKeyCount());
    assertEquals(0L, cache.getStats().evictionCount());

    // SmallCellGroup whose computedWeight exceeds maxWeight - keyOverhead is also dropped without
    // wiping existing cached keys.
    TieredWindmillStateCache tightSmall = newCache(2_000L, 4_000L);
    FamilySession sk = tightSmall.openFamily(tightSmall.forKey(existingKey, 1L, 1L), FAM1);
    sk.put(GLOBAL, tag("k"), FakeState.plain(), 50L);
    sk.persist(Long.MAX_VALUE);
    long skWeight = tightSmall.getWeight();
    FamilySession bigSmall = tightSmall.openFamily(tightSmall.forKey(key("bs"), 1L, 1L), FAM1);
    bigSmall.put(GLOBAL, tag("s"), FakeState.plain(), 1_900L);
    bigSmall.persist(Long.MAX_VALUE);
    assertEquals(skWeight, tightSmall.getWeight());
    assertEquals(1L, tightSmall.getKeyCount());

    // Consistent computedWeight() check for LargeNode and SmallCellGroup against maxEntryBytesLimit
    // (including dynamic lowering on read-only/unchanged persist).
    TieredWindmillStateCache limitCache = newCache(100_000L, 256L);
    WindmillComputationKey lk = key("lk");
    FamilySession w1 = limitCache.openFamily(limitCache.forKey(lk, 1L, 1L), FAM1);
    // LargeNode computedWeight = 32 + 300 = 332; SmallCellGroup = 32 + 100 = 132.
    w1.put(GLOBAL, tag("lg"), FakeState.plain(), 300L);
    w1.put(GLOBAL, tag("sm"), FakeState.plain(), 100L);
    w1.persist(Long.MAX_VALUE);

    // Lowering limit to 320 drops only the LargeNode (332 > 320) on read-only persist even though
    // its raw cellWeight (300) is below 320.
    FamilySession r1 = limitCache.openFamily(limitCache.forKey(lk, 1L, 2L), FAM1);
    assertNotNull(r1.get(GLOBAL, tag("lg")));
    assertNotNull(r1.get(GLOBAL, tag("sm")));
    r1.persist(320L);

    FamilySession r2 = limitCache.openFamily(limitCache.forKey(lk, 1L, 3L), FAM1);
    assertNull(r2.get(GLOBAL, tag("lg")));
    assertNotNull(r2.get(GLOBAL, tag("sm")));
    // Lowering limit to 120 drops the untouched-weight SmallCellGroup (132 > 120, although its
    // payload of 100 is below 120) and prunes key.
    r2.persist(120L);
    assertEquals(0L, limitCache.getKeyCount());
    assertEquals(0L, limitCache.getWeight());

    // Overwriting an already-cached LargeNode with an oversized value (32 + 980 > 1,000) drops it.
    FamilySession w2 = limitCache.openFamily(limitCache.forKey(lk, 1L, 4L), FAM1);
    w2.put(GLOBAL, tag("lg"), FakeState.plain(), 300L);
    w2.persist(1_000L);
    assertEquals(1L, limitCache.getKeyCount());
    FamilySession w3 = limitCache.openFamily(limitCache.forKey(lk, 1L, 5L), FAM1);
    w3.put(GLOBAL, tag("lg"), FakeState.plain(), 980L);
    w3.persist(1_000L);
    assertEquals(0L, limitCache.getKeyCount());
    assertEquals(0L, limitCache.getWeight());
  }

  @Test
  public void testFamilySessionReadYourWritesPromotionAndPostPersistGuard() {
    TieredWindmillStateCache cache = newCache(100_000L, 1_024L);
    WindmillComputationKey ck = key("k");

    FakeState v0 = FakeState.plain("v0");
    FamilySession seed = cache.openFamily(cache.forKey(ck, 1L, 1L), FAM1);
    assertThrows(IllegalArgumentException.class, () -> seed.put(GLOBAL, tag("neg"), v0, -1L));
    seed.put(GLOBAL, tag("t0"), v0, 10L);
    seed.persist(Long.MAX_VALUE);

    assertThrows(IllegalStateException.class, () -> seed.get(GLOBAL, tag("t0")));
    assertThrows(IllegalStateException.class, () -> seed.put(GLOBAL, tag("t0"), v0, 10L));

    // Put -> overwrite -> revert on slot 0, plus > 16 distinct pending puts to promote pendingMap.
    FamilySession s = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    FakeState v1 = FakeState.plain("v1");
    s.put(GLOBAL, tag("t0"), v1, 20L);
    assertSame(v1, s.get(GLOBAL, tag("t0")));
    s.put(GLOBAL, tag("t0"), v0, 10L);
    assertSame(v0, s.get(GLOBAL, tag("t0")));

    FakeState[] many = new FakeState[25];
    for (int i = 1; i < many.length; i++) {
      many[i] = FakeState.plain("m" + i);
      s.put(GLOBAL, tag("t" + i), many[i], 10L + i);
    }
    // Overwrite an entry after pendingMap promotion.
    FakeState updated20 = FakeState.plain("m20b");
    s.put(GLOBAL, tag("t20"), updated20, 50L);
    assertSame(updated20, s.get(GLOBAL, tag("t20")));
    assertSame(many[5], s.get(GLOBAL, tag("t5")));
    s.persist(Long.MAX_VALUE);

    FamilySession check = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    assertSame(v0, check.get(GLOBAL, tag("t0")));
    assertSame(updated20, check.get(GLOBAL, tag("t20")));
    for (int i = 1; i < many.length; i++) {
      if (i != 20) {
        assertSame(many[i], check.get(GLOBAL, tag("t" + i)));
      }
    }
    check.persist(Long.MAX_VALUE);
  }

  @Test
  public void testUpdatingOneSmallCellDoesNotPromoteUntouchedSiblingLargeNode() {
    // k1 = 166 B (window) + 82 B (small group) + 1,032 B (l1); k2 = 166 B + 1,032 B.
    TieredWindmillStateCache cache = newCache(5_000L, 256L);
    KeyEntry k1 = cache.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("s"), FakeState.plain(), 50L);
    s1.put(GLOBAL, tag("l1"), FakeState.plain(), 1_000L);
    s1.persist(Long.MAX_VALUE);

    KeyEntry k2 = cache.forKey(key("k2"), 1L, 1L);
    FamilySession s2 = cache.openFamily(k2, FAM1);
    s2.put(GLOBAL, tag("l2"), FakeState.plain(), 1_000L);
    s2.persist(Long.MAX_VALUE);

    // Update only the small cell on k1 without touching l1; l1 must remain LRU behind l2.
    FamilySession update = cache.openFamily(cache.forKey(key("k1"), 1L, 2L), FAM1);
    update.put(GLOBAL, tag("s"), FakeState.plain(), 60L);
    update.persist(Long.MAX_VALUE);

    // k3 (166 B + 2,432 B) brings the total to 5,086 B, so exactly one large node has to go: the
    // least recently used one. Had the small update promoted l1, that would be l2.
    FamilySession push = cache.openFamily(cache.forKey(key("k3"), 1L, 1L), FAM1);
    push.put(GLOBAL, tag("l3"), FakeState.plain(), 2_400L);
    push.persist(Long.MAX_VALUE);
    assertEquals(1L, cache.getStats().evictionCount());

    FamilySession c1 = cache.openFamily(cache.forKey(key("k1"), 1L, 3L), FAM1);
    assertNull(c1.get(GLOBAL, tag("l1")));
    assertNotNull(c1.get(GLOBAL, tag("s")));
    c1.persist(Long.MAX_VALUE);
    assertFalse(k2.evicted);
  }

  @Test
  public void testEvictionPriorityOrderAndLruPromotion() {
    TieredWindmillStateCache cache = newCache(3_500L, 256L);

    // 1. Oldest node is a small cell (169 + 32 + 100 = 301 B).
    KeyEntry smallKe = cache.forKey(key("small"), 1L, 1L);
    FamilySession fs = cache.openFamily(smallKe, FAM1);
    fs.put(GLOBAL, tag("s"), FakeState.plain(), 100L);
    fs.persist(Long.MAX_VALUE);

    // 2. Two LARGE cells (r1 older, r2 newer), 1,098 B each -> total 2,497 B.
    KeyEntry r1Ke = cache.forKey(key("r1"), 1L, 1L);
    FamilySession fr1 = cache.openFamily(r1Ke, FAM1);
    fr1.put(GLOBAL, tag("x"), FakeState.plain(), 900L);
    fr1.persist(Long.MAX_VALUE);
    KeyEntry r2Ke = cache.forKey(key("r2"), 1L, 1L);
    FamilySession fr2 = cache.openFamily(r2Ke, FAM1);
    fr2.put(GLOBAL, tag("x"), FakeState.plain(), 900L);
    fr2.persist(Long.MAX_VALUE);
    assertEquals(2_497L, cache.getWeight());

    // Touch r1 so r2 becomes the LRU within LARGE.
    FamilySession touchR1 = cache.openFamily(cache.forKey(key("r1"), 1L, 2L), FAM1);
    assertNotNull(touchR1.get(GLOBAL, tag("x")));
    touchR1.persist(Long.MAX_VALUE);

    // Push 1 (1,200 B cell -> 1,398 B; total 3,895 > 3,500): evicts oldest first across all lists:
    // smallKe (301 B) frees only part of the 395 B excess, then LRU LARGE (r2) goes; r1 stays.
    FamilySession push1 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    push1.put(GLOBAL, tag("x"), FakeState.plain(), 1_200L);
    push1.persist(Long.MAX_VALUE);
    assertTrue(smallKe.evicted);
    assertTrue(r2Ke.evicted);
    assertFalse(r1Ke.evicted);
    assertEquals(2L, cache.getStats().evictionCount());
    FamilySession checkSmall = cache.openFamily(cache.forKey(key("small"), 1L, 2L), FAM1);
    assertNull(checkSmall.get(GLOBAL, tag("s")));
    checkSmall.persist(Long.MAX_VALUE);
  }

  @Test
  public void testSmallStateAboveProtectedShareIsEvictedInLruOrder() {
    // 20% of 5,000 B (1,000 B) of small state is protected. Small state beyond that share is
    // neither shielded nor singled out: victims are simply taken oldest first.
    TieredWindmillStateCache cache = newCache(5_000L, 256L, 20);
    KeyEntry lgKe = cache.forKey(key("lg"), 1L, 1L);
    FamilySession fl = cache.openFamily(lgKe, FAM1);
    fl.put(GLOBAL, tag("x"), FakeState.plain(), 500L);
    fl.persist(Long.MAX_VALUE);

    // 698 B (lg) + 11 small keys of 398 or 399 B = 5,077 B. Small state totals 4,379 B, far above
    // its protected share, so the oldest node overall goes, and that is the large one.
    KeyEntry[] smallKeys = new KeyEntry[11];
    for (int i = 0; i < smallKeys.length; i++) {
      assertEquals(0L, cache.getStats().evictionCount());
      smallKeys[i] = cache.forKey(key("s" + i), 1L, 1L);
      FamilySession fs = cache.openFamily(smallKeys[i], FAM1);
      fs.put(GLOBAL, tag("s"), FakeState.plain(), 200L);
      fs.persist(Long.MAX_VALUE);
    }
    assertTrue(lgKe.evicted);
    for (KeyEntry smallKey : smallKeys) {
      assertFalse(smallKey.evicted);
    }
    assertEquals(1L, cache.getStats().evictionCount());
    assertEquals(4_379L, cache.getWeight());

    // A younger large node (699 B) brings the total to 5,078 B. Now the oldest node is a small
    // group, and it is evicted even though a large node could have been evicted instead.
    KeyEntry lg2Ke = cache.forKey(key("lg2"), 1L, 1L);
    FamilySession fl2 = cache.openFamily(lg2Ke, FAM1);
    fl2.put(GLOBAL, tag("x"), FakeState.plain(), 500L);
    fl2.persist(Long.MAX_VALUE);
    assertFalse(lg2Ke.evicted);
    assertTrue(smallKeys[0].evicted);
    assertFalse(smallKeys[1].evicted);
    assertEquals(2L, cache.getStats().evictionCount());
    assertTrue(cache.getWeight() <= 5_000L);
  }

  @Test
  public void testSiblingSmallCellsEvictedTogetherAndLargeEvictedIndependently() {
    TieredWindmillStateCache cache = newCache(5_000L, 256L);
    WindmillComputationKey ck = key("k");
    KeyEntry kEntry = cache.forKey(ck, 1L, 1L);
    FamilySession s1 = cache.openFamily(kEntry, FAM1);
    s1.put(GLOBAL, tag("a"), FakeState.plain(), 50L);
    s1.put(GLOBAL, tag("b"), FakeState.plain(), 50L);
    s1.put(GLOBAL, tag("big"), FakeState.plain(), 1_800L);
    s1.persist(Long.MAX_VALUE);

    // Insert large entries on other keys until something has to go. k's small group and k's large
    // cell were last touched by the same work item, and on that tie the large cell goes first: on
    // its own, leaving the small group of the same window cached.
    for (int i = 0; i < 3; i++) {
      FamilySession sp = cache.openFamily(cache.forKey(key("lg" + i), 1L, 1L), FAM1);
      sp.put(GLOBAL, tag("big"), FakeState.plain(), 1_000L);
      sp.persist(Long.MAX_VALUE);
    }
    assertEquals(1L, cache.getStats().evictionCount());
    FamilySession check = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertNull(check.get(GLOBAL, tag("big")));
    assertNotNull(check.get(GLOBAL, tag("a")));
    assertNotNull(check.get(GLOBAL, tag("b")));
    check.persist(Long.MAX_VALUE);

    // Flood with small entries one by one without touching k again, so that k's group ages to the
    // LRU tail; both siblings must vanish on the exact same eviction because they share one
    // SmallCellGroup node.
    boolean evicted = false;
    for (int i = 0; i < 30; i++) {
      FamilySession ss = cache.openFamily(cache.forKey(key("sm" + i), 1L, 1L), FAM1);
      ss.put(GLOBAL, tag("s"), FakeState.plain(), 200L);
      ss.persist(Long.MAX_VALUE);
      WindowEntry we = kEntry.getWindow(FAM1, GLOBAL.getCacheKey());
      State sa = we == null || we.smallCells == null ? null : we.smallCells.get(tag("a"));
      State sb = we == null || we.smallCells == null ? null : we.smallCells.get(tag("b"));
      if (sa == null || sb == null) {
        assertNull("Expected sibling a evicted with b on step " + i, sa);
        assertNull("Expected sibling b evicted with a on step " + i, sb);
        evicted = true;
        break;
      }
    }
    assertTrue(evicted);
    assertTrue(kEntry.evicted);
  }

  @Test
  public void testSmallStateCanFillCacheBeyondProtectedShareWhenNoLargeCellsExist() {
    // Only 10% (500 B of 5,000 B) of small state is protected, but that share is not a cap: 12
    // small entries (398 or 399 B each = 4,778 B) all fit.
    TieredWindmillStateCache cache = newCache(5_000L, 256L, 10);
    KeyEntry[] keys = new KeyEntry[13];
    for (int i = 0; i < 12; i++) {
      keys[i] = cache.forKey(key("k" + i), 1L, 1L);
      FamilySession s = cache.openFamily(keys[i], FAM1);
      s.put(GLOBAL, tag("s"), FakeState.plain(), 200L);
      s.persist(Long.MAX_VALUE);
    }
    assertTrue("weight=" + cache.getWeight(), cache.getWeight() > 4_000L);
    assertTrue("weight=" + cache.getWeight(), cache.getWeight() <= 5_000L);
    assertEquals(0L, cache.getStats().evictionCount());

    // One more does not fit, and then only the least recently used small group goes.
    keys[12] = cache.forKey(key("k12"), 1L, 1L);
    FamilySession s = cache.openFamily(keys[12], FAM1);
    s.put(GLOBAL, tag("s"), FakeState.plain(), 200L);
    s.persist(Long.MAX_VALUE);
    assertEquals(1L, cache.getStats().evictionCount());
    assertTrue(keys[0].evicted);
    for (int i = 1; i < keys.length; i++) {
      assertFalse(keys[i].evicted);
    }
  }

  @Test
  public void testConfigClamping() {
    String htmlHigh = renderHtml(new TieredWindmillStateCache(10_000L, 10L, 99, 0L, 4));
    assertTrue(htmlHigh.contains("largeCellThreshold=64B"));
    assertTrue(htmlHigh.contains("smallProtect=50%"));

    String htmlLow = renderHtml(new TieredWindmillStateCache(10_000L, 512L, -1, 0L, 4));
    assertTrue(htmlLow.contains("largeCellThreshold=512B"));
    assertTrue(htmlLow.contains("smallProtect=0%"));

    // Values within [0, 50] are used as given, at both ends too.
    for (int percent : new int[] {0, 1, 5, 50}) {
      String html = renderHtml(new TieredWindmillStateCache(10_000L, 512L, percent, 0L, 4));
      assertTrue(html, html.contains("smallProtect=" + percent + "%</td>"));
    }
  }

  @Test
  public void testPinnedKeysAreSkippedAndFallbackToNextTier() {
    TieredWindmillStateCache cache = newCache(3_500L, 256L);
    KeyEntry ke = cache.forKey(key("pinned"), 1L, 1L);
    FamilySession f1 = cache.openFamily(ke, FAM1);
    FamilySession f2 = cache.openFamily(ke, FAM2);
    assertEquals(2, ke.inFlight);
    f1.put(GLOBAL, tag("big"), FakeState.plain(), 1_500L);
    f1.persist(Long.MAX_VALUE);
    assertEquals(1, ke.inFlight);
    // Repeated persist is idempotent.
    f1.persist(Long.MAX_VALUE);
    assertEquals(1, ke.inFlight);

    KeyEntry unpinnedRead = cache.forKey(key("ur"), 1L, 1L);
    FamilySession fr = cache.openFamily(unpinnedRead, FAM1);
    fr.put(GLOBAL, tag("r"), FakeState.plain(), 1_000L);
    fr.persist(Long.MAX_VALUE);

    // The oldest entry is pinned, so eviction skips it and evicts the next oldest entry.
    FamilySession other = cache.openFamily(cache.forKey(key("other"), 1L, 1L), FAM1);
    other.put(GLOBAL, tag("big"), FakeState.plain(), 1_200L);
    other.persist(Long.MAX_VALUE);
    assertFalse(ke.evicted);
    assertTrue(unpinnedRead.evicted);

    f2.persist(Long.MAX_VALUE);
    assertEquals(0, ke.inFlight);

    // Once unpinned, pushing another key evicts ke (oldest).
    FamilySession other2 = cache.openFamily(cache.forKey(key("other2"), 1L, 1L), FAM1);
    other2.put(GLOBAL, tag("big"), FakeState.plain(), 2_000L);
    other2.persist(Long.MAX_VALUE);
    assertTrue(ke.evicted);
  }

  @Test
  public void testPinnedSkipCapSpillsOverAndContinuesUnboundedWhenNeeded() {
    int pinnedCount = TieredWindmillStateCache.MAX_PINNED_SKIP + 1;
    long maxWeight = 230_000L;
    TieredWindmillStateCache cache = newCache(maxWeight, 256L);

    // Insert pinnedCount pinned LARGE entries first so LARGE holds the oldest tail.
    List<FamilySession> pinnedHolders = new ArrayList<>(pinnedCount);
    for (int i = 0; i < pinnedCount; i++) {
      KeyEntry pk = cache.forKey(key("w" + i), 1L, 1L);
      FamilySession writer = cache.openFamily(pk, FAM1);
      pinnedHolders.add(cache.openFamily(pk, FAM2));
      writer.put(GLOBAL, tag("w"), FakeState.plain(), 500L);
      writer.persist(Long.MAX_VALUE);
    }

    // Insert an unpinned LARGE entry behind the pinned tail, and an even younger unpinned small
    // entry in SMALL_NEW.
    KeyEntry unpinnedLarge = cache.forKey(key("ul"), 1L, 1L);
    FamilySession fl = cache.openFamily(unpinnedLarge, FAM1);
    fl.put(GLOBAL, tag("w"), FakeState.plain(), 2_000L);
    fl.persist(Long.MAX_VALUE);

    KeyEntry unpinnedSmall = cache.forKey(key("us"), 1L, 1L);
    FamilySession fs = cache.openFamily(unpinnedSmall, FAM1);
    fs.put(GLOBAL, tag("s"), FakeState.plain(), 200L);
    fs.persist(Long.MAX_VALUE);
    assertTrue(cache.getWeight() < maxWeight);

    // Step 1: overshoot by ~100 B. Scanning LARGE pauses at MAX_PINNED_SKIP and spills over to
    // SMALL_NEW, evicting unpinnedSmall while leaving unpinnedLarge intact.
    long fixedNodeOverhead = (WINDOW + 2L) + CELL;
    long cell1 = maxWeight - cache.getWeight() - fixedNodeOverhead + 100L;
    FamilySession p1 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    p1.put(GLOBAL, tag("p"), FakeState.plain(), cell1);
    p1.persist(Long.MAX_VALUE);
    assertTrue(unpinnedSmall.evicted);
    assertFalse(unpinnedLarge.evicted);
    assertTrue(cache.getWeight() <= maxWeight);

    // Step 2: overshoot by ~200 B again with SMALL_NEW empty and p1/p2 pinned. All pinned nodes at
    // the tail of LARGE are skipped across the unbounded continuation pass to evict unpinnedLarge.
    FamilySession pinP1 = cache.openFamily(cache.forKey(key("p1"), 1L, 2L), FAM2);
    long cell2 = maxWeight - cache.getWeight() - fixedNodeOverhead + 200L;
    KeyEntry p2Ke = cache.forKey(key("p2"), 1L, 1L);
    FamilySession p2 = cache.openFamily(p2Ke, FAM1);
    FamilySession pinP2 = cache.openFamily(p2Ke, FAM2);
    p2.put(GLOBAL, tag("p"), FakeState.plain(), cell2);
    p2.persist(Long.MAX_VALUE);
    assertTrue(unpinnedLarge.evicted);
    assertTrue(cache.getWeight() <= maxWeight);

    pinP2.persist(Long.MAX_VALUE);
    pinP1.persist(Long.MAX_VALUE);
    for (FamilySession holder : pinnedHolders) {
      holder.persist(Long.MAX_VALUE);
      assertEquals(0, holder.keyEntry.inFlight);
    }
  }

  @Test
  public void testInPlaceShrinkRetainsEntryOrEvictsWhenNotRetained() {
    TieredWindmillStateCache cache = newCache(5_000L, 256L);
    WindmillComputationKey ck = key("big");
    FakeState shrinkable = FakeState.plain();
    shrinkable.shrinkableBytes = 2_000L;
    shrinkable.retainAfterShrink = true;

    FamilySession s1 = cache.openFamily(cache.forKey(ck, 1L, 1L), FAM1);
    s1.put(GLOBAL, tag("mm"), shrinkable, 3_000L);
    s1.persist(Long.MAX_VALUE);

    // 3,199 B + 2,202 B is 401 B over; the LRU cell is trimmed by max(401, 3,000 / 4) = 750 B.
    FamilySession s2 = cache.openFamily(cache.forKey(key("pusher"), 1L, 1L), FAM1);
    s2.put(GLOBAL, tag("p"), FakeState.plain(), 2_000L);
    s2.persist(Long.MAX_VALUE);

    assertEquals(1L, cache.getShrinkCalls());
    assertEquals(750L, cache.getShrinkBytes());
    assertEquals(0L, cache.getStats().evictionCount());
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertSame(shrinkable, s3.get(GLOBAL, tag("mm")));
    s3.persist(Long.MAX_VALUE);
    // Reading the shrunk cell made it the most recently used; touch the pusher so that the shrunk
    // cell is the eviction candidate again.
    FamilySession touchPusher = cache.openFamily(cache.forKey(key("pusher"), 1L, 2L), FAM1);
    assertNotNull(touchPusher.get(GLOBAL, tag("p")));
    touchPusher.persist(Long.MAX_VALUE);

    // When shouldRetainInCache() returns false after shrinking, the node is evicted instead.
    shrinkable.shrinkableBytes = 5_000L;
    shrinkable.retainAfterShrink = false;
    FamilySession s4 = cache.openFamily(cache.forKey(key("pusher2"), 1L, 1L), FAM1);
    s4.put(GLOBAL, tag("p"), FakeState.plain(), 1_000L);
    s4.persist(Long.MAX_VALUE);

    FamilySession s5 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    assertNull(s5.get(GLOBAL, tag("mm")));
    s5.persist(Long.MAX_VALUE);
    assertEquals(2, shrinkable.shrinkCalls.get());
    assertEquals(1L, cache.getShrinkCalls());
    assertEquals(1L, cache.getStats().evictionCount());
  }

  @Test
  public void testShrinkEdgeCases() {
    // 1. shrinkBy returns 0 -> evicted.
    TieredWindmillStateCache c1 = newCache(5_000L, 256L);
    FakeState returnsZero = FakeState.plain();
    returnsZero.forcedShrinkReturn = 0L;
    KeyEntry k1 = c1.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = c1.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("x"), returnsZero, 3_000L);
    s1.persist(Long.MAX_VALUE);
    FamilySession p1 = c1.openFamily(c1.forKey(key("p1"), 1L, 1L), FAM1);
    p1.put(GLOBAL, tag("x"), FakeState.plain(), 2_000L);
    p1.persist(Long.MAX_VALUE);
    assertEquals(1, returnsZero.shrinkCalls.get());
    assertTrue(k1.evicted);

    // 2. shrinkBy returns >= cellWeight with retain == true -> evicted.
    TieredWindmillStateCache c2 = newCache(5_000L, 256L);
    FakeState freesAll = FakeState.plain();
    freesAll.forcedShrinkReturn = 3_000L;
    freesAll.retainAfterShrink = true;
    KeyEntry k2 = c2.forKey(key("k2"), 1L, 1L);
    FamilySession s2 = c2.openFamily(k2, FAM1);
    s2.put(GLOBAL, tag("x"), freesAll, 3_000L);
    s2.persist(Long.MAX_VALUE);
    FamilySession p2 = c2.openFamily(c2.forKey(key("p2"), 1L, 1L), FAM1);
    p2.put(GLOBAL, tag("x"), FakeState.plain(), 2_000L);
    p2.persist(Long.MAX_VALUE);
    assertEquals(1, freesAll.shrinkCalls.get());
    assertTrue(k2.evicted);

    // 3. needed >= cellWeight -> shrinkBy skipped, evicted immediately (1,198 B + 4,898 B is
    // 1,096 B over, more than the 1,000 B cell holds).
    TieredWindmillStateCache c3 = newCache(5_000L, 256L);
    FakeState skipNeeded = FakeState.plain();
    skipNeeded.shrinkableBytes = 1_000L;
    KeyEntry k3 = c3.forKey(key("k3"), 1L, 1L);
    FamilySession s3 = c3.openFamily(k3, FAM1);
    s3.put(GLOBAL, tag("x"), skipNeeded, 1_000L);
    s3.persist(Long.MAX_VALUE);
    FamilySession p3 = c3.openFamily(c3.forKey(key("p3"), 1L, 1L), FAM1);
    p3.put(GLOBAL, tag("x"), FakeState.plain(), 4_700L);
    p3.persist(Long.MAX_VALUE);
    assertEquals(0, skipNeeded.shrinkCalls.get());
    assertTrue(k3.evicted);

    // 4. cellWeight - targetFree <= largeCellThresholdBytes -> shrinkBy skipped (498 B + 1,598 B
    // is only 96 B over, but 300 - 96 <= 256).
    TieredWindmillStateCache c4 = newCache(2_000L, 256L);
    FakeState skipThreshold = FakeState.plain();
    skipThreshold.shrinkableBytes = 200L;
    KeyEntry k4 = c4.forKey(key("k4"), 1L, 1L);
    FamilySession s4 = c4.openFamily(k4, FAM1);
    s4.put(GLOBAL, tag("x"), skipThreshold, 300L);
    s4.persist(Long.MAX_VALUE);
    FamilySession p4 = c4.openFamily(c4.forKey(key("p4"), 1L, 1L), FAM1);
    p4.put(GLOBAL, tag("x"), FakeState.plain(), 1_400L);
    p4.persist(Long.MAX_VALUE);
    assertEquals(0, skipThreshold.shrinkCalls.get());
    assertTrue(k4.evicted);

    // 5. shrinkBy frees more than requested, leaving 0 < cellWeight - freed <= threshold ->
    // shrink rejected so the shrunken cell is not stranded in Tier.LARGE; evicted immediately.
    TieredWindmillStateCache c5 = newCache(3_000L, 256L);
    FakeState overShrink = FakeState.plain();
    overShrink.forcedShrinkReturn = 800L;
    KeyEntry k5 = c5.forKey(key("k5"), 1L, 1L);
    FamilySession s5 = c5.openFamily(k5, FAM1);
    s5.put(GLOBAL, tag("x"), overShrink, 1_000L);
    s5.persist(Long.MAX_VALUE);
    FamilySession p5 = c5.openFamily(c5.forKey(key("p5"), 1L, 1L), FAM1);
    p5.put(GLOBAL, tag("x"), FakeState.plain(), 1_700L);
    p5.persist(Long.MAX_VALUE);
    assertEquals(1, overShrink.shrinkCalls.get());
    assertTrue(k5.evicted);
    assertEquals(0L, c5.getShrinkCalls());
    assertEquals(0L, c5.getShrinkBytes());

    // 6. Successful shrink notifies the adaptive bonus tuner of the reduced weight so the shadow
    // does not over-charge the shrunken node and falsely evict unrelated entries.
    long maxWeight = 120_000L;
    TieredWindmillStateCache c6 = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    FakeState shrinkable = FakeState.reporting(ReadIndication.NOT_READ);
    shrinkable.shrinkableBytes = 60_000L;
    KeyEntry k6 = writeCell(c6, "k6", shrinkable, 80_000L);
    KeyEntry bystander =
        writeCell(c6, "bystander", FakeState.reporting(ReadIndication.NOT_READ), 20_000L);
    // Push over 120 KB so k6 shrinks by 25% (20 KB) -> 60 KB instead of evicting bystander.
    writeCell(c6, "pusher", FakeState.reporting(ReadIndication.NOT_READ), 30_000L);
    assertFalse(k6.evicted);
    assertFalse(bystander.evicted);
    assertEquals(1L, c6.getShrinkCalls());
    assertEquals(20_000L, c6.getShrinkBytes());
    // Reading bystander afterwards is a hit in both the real cache and the plain-LRU shadow.
    FamilySession readBystander = c6.openFamily(c6.forKey(key("bystander"), 1L, 2L), FAM1);
    FakeState cachedBystander = (FakeState) readBystander.get(GLOBAL, tag("c"));
    assertNotNull(cachedBystander);
    cachedBystander.readIndication = ReadIndication.READ;
    readBystander.put(GLOBAL, tag("c"), cachedBystander, 20_000L);
    readBystander.persist(Long.MAX_VALUE);
    assertEquals(0L, summaryStat(c6, "unconfirmedRounds"));
    assertEquals(0L, summaryStat(c6, "shadow0Rounds"));
  }

  private static WindmillCombiningState<Integer, int[], Integer> combiningState(
      StateTag<CombiningState<Integer, int[], Integer>> tag,
      Coder<int[]> accumCoder,
      WindmillStateCache.ForKeyAndFamily workItem,
      boolean isNewKey) {
    WindmillCombiningState<Integer, int[], Integer> state =
        new WindmillCombiningState<>(
            GLOBAL,
            tag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            workItem,
            isNewKey,
            WindmillTagEncodingV1.instance());
    state.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    return state;
  }

  @Test
  public void testWindmillCombiningStateReReferenceTracking() throws Exception {
    // WindmillCombiningState keeps its accumulators in a WindmillBag and compacts them at persist.
    // Internal compaction must not mark the state as re-referenced; only a user read does.
    WindmillStateCache facade =
        WindmillStateCache.builder().setSizeMb(1).setEnableTieredCache(true).build();
    TieredWindmillStateCache store = facade.getTieredStoreForTesting();
    assertNotNull(store);
    WindmillComputationKey ck = key("comb");
    Coder<int[]> accumCoder =
        Sum.ofIntegers().getAccumulatorCoder(CoderRegistry.createDefault(), VarIntCoder.of());
    StateTag<CombiningState<Integer, int[], Integer>> combTag =
        StateTags.combiningValue("c", accumCoder, Sum.ofIntegers());
    StateTag<BagState<int[]>> internalBagTag = StateTags.convertToBagTagInternal(combTag);
    InternedByteString encodedBagTag =
        WindmillTagEncodingV1.instance().stateTag(GLOBAL, internalBagTag);

    WindmillStateCache.ForKeyAndFamily wi1 =
        facade.forComputation(COMP).forKey(ck, 1L, 1L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs1 =
        combiningState(combTag, accumCoder, wi1, true);
    cs1.add(5);
    cs1.persist(wi1).get();
    cs1.cleanupAfterWorkItem();
    wi1.persist();

    // Blind add to the cached bag, compacted at persist: does not count as re-referenced.
    WindmillStateCache.ForKeyAndFamily wi2 =
        facade.forComputation(COMP).forKey(ck, 1L, 2L).forFamily(FAM1);
    WindmillBag<?> cachedBag = (WindmillBag<?>) wi2.get(GLOBAL, encodedBagTag);
    assertNotNull(cachedBag);
    WindmillCombiningState<Integer, int[], Integer> cs2 =
        combiningState(combTag, accumCoder, wi2, false);
    cs2.add(7);
    cs2.persist(wi2).get();
    cs2.cleanupAfterWorkItem();
    wi2.persist();
    assertTrue(renderHtml(store).contains("smallCells=1 (reReferenced=0), "));

    // Read-then-add: a user read marks the small group as re-referenced.
    WindmillStateCache.ForKeyAndFamily wi3 =
        facade.forComputation(COMP).forKey(ck, 1L, 3L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs3 =
        combiningState(combTag, accumCoder, wi3, false);
    assertEquals(Integer.valueOf(12), cs3.read());
    cs3.add(3);
    cs3.persist(wi3).get();
    cs3.cleanupAfterWorkItem();
    wi3.persist();
    assertTrue(renderHtml(store).contains("smallCells=1 (reReferenced=1), "));
  }

  @Test
  public void testWindmillMultimapShrinkGuardsRetentionAndCompletenessReset() throws Exception {
    InternedByteString mmKey =
        WindmillTagEncodingV1.instance()
            .stateTag(GLOBAL, StateTags.multimap("mm", StringUtf8Coder.of(), StringUtf8Coder.of()));
    WindmillMultimap<String, String> mm =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), true);
    WindmillStateReader reader = mock(WindmillStateReader.class);
    WindmillStateCache facade =
        WindmillStateCache.builder().setSizeMb(1).setEnableTieredCache(true).build();

    assertEquals(0L, mm.shrinkBy(100L));
    assertFalse(mm.shouldRetainInCache());

    WindmillStateCache.ForKeyAndFamily wi1 =
        facade.forComputation(COMP).forKey(key("mm"), 1L, 1L).forFamily(FAM1);
    mm.initializeForWorkItem(reader, () -> null);
    for (int i = 0; i < 10; i++) {
      mm.put("k" + i, "val");
    }
    // Uncommitted edits suppress shrinkBy.
    assertEquals(0L, mm.shrinkBy(10_000L));
    mm.persist(wi1).get();
    wi1.persist();

    // Before shrinking, complete and allKeysKnown avoid reader calls.
    mm.keys().readLater();
    mm.entries().readLater();
    verifyNoInteractions(reader);

    assertEquals(0L, mm.shrinkBy(0L));
    assertEquals(0L, mm.shrinkBy(-1L));
    assertTrue(mm.shrinkBy(100L) > 0L);
    assertTrue(mm.shouldRetainInCache());

    // After shrinking, both allKeysKnown and complete are cleared so subsequent prefetches hit
    // the reader.
    mm.keys().readLater();
    mm.entries().readLater();
    verify(reader).multimapFetchAllFuture(eq(true), any(), any(), any());
    verify(reader).multimapFetchAllFuture(eq(false), any(), any(), any());

    // Shrinking to empty marks shouldRetainInCache() false.
    mm.shrinkBy(Long.MAX_VALUE);
    assertFalse(mm.shouldRetainInCache());
    mm.cleanupAfterWorkItem();

    // Peak >= 1024 drops from cache once shrunk to <= peak / 8 (to avoid retaining a huge table).
    WindmillMultimap<String, String> largeMm =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), true);
    WindmillStateCache.ForKeyAndFamily wi2 =
        facade.forComputation(COMP).forKey(key("mm2"), 1L, 1L).forFamily(FAM1);
    largeMm.initializeForWorkItem(reader, () -> null);
    String pad = new String(new char[100]).replace('\0', 'a');
    for (int i = 0; i < 1_024; i++) {
      largeMm.put("k" + i, pad);
    }
    largeMm.persist(wi2).get();
    wi2.persist();
    // Free roughly 90% of entries so <= 128 remain while still non-empty.
    long entryApprox = 128L + 4L + 100L;
    long freed = largeMm.shrinkBy(920L * entryApprox);
    assertTrue(freed > 0L);
    assertFalse(largeMm.shouldRetainInCache());
    assertTrue(largeMm.shrinkBy(Long.MAX_VALUE) > 0L);
    largeMm.cleanupAfterWorkItem();
  }

  @Test
  public void testTokenInvalidationAndOpenFamilyEvictionRaces() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");

    // Invalidating a non-existent key is a safe no-op.
    cache.invalidate(key("missing"));
    assertEquals(0L, cache.getEagerInvalidations());

    KeyEntry ke1 = cache.forKey(ck, 1L, 2L);
    FamilySession s1 = cache.openFamily(ke1, FAM1);
    s1.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    s1.persist(Long.MAX_VALUE);
    assertTrue(cache.getWeight() > 0L);

    // Strictly older workToken replaces ke1.
    KeyEntry keOlder = cache.forKey(ck, 1L, 1L);
    assertNotSame(ke1, keOlder);
    assertTrue(ke1.invalidated);
    assertEquals(0L, cache.getWeight());

    // Cache token flip eagerly invalidates the existing entry.
    FamilySession sOlder = cache.openFamily(keOlder, FAM1);
    sOlder.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    sOlder.persist(Long.MAX_VALUE);
    KeyEntry ke2 = cache.forKey(ck, 2L, 2L);
    assertTrue(keOlder.invalidated);
    assertEquals(0L, cache.getWeight());

    // Equal workToken replaces ke2.
    FamilySession s2 = cache.openFamily(ke2, FAM1);
    s2.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    s2.persist(Long.MAX_VALUE);
    KeyEntry ke3 = cache.forKey(ck, 2L, 2L);
    assertTrue(ke2.invalidated);
    assertEquals(0L, cache.getWeight());

    // openFamily on explicitly invalidated ke2 returns detached non-caching session.
    FamilySession detached = cache.openFamily(ke2, FAM1);
    assertFalse(detached.attached);
    assertNull(detached.get(GLOBAL, tag("t")));
    detached.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    detached.persist(Long.MAX_VALUE);
    assertEquals(0L, cache.getWeight());

    // Seed ke3, then invalidate; openFamily on invalidated ke3 must NOT resurrect it.
    FamilySession s3 = cache.openFamily(ke3, FAM1);
    s3.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    s3.persist(Long.MAX_VALUE);
    cache.invalidate(ck);
    assertEquals(0L, cache.getKeyCount());
    FamilySession blocked = cache.openFamily(ke3, FAM1);
    assertFalse(blocked.attached);
    blocked.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    blocked.persist(Long.MAX_VALUE);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    // Abandoned inFlight > 0 entry is invalidated and replaced rather than reused.
    KeyEntry live = cache.forKey(ck, 2L, 3L);
    FamilySession seedLive = cache.openFamily(live, FAM1);
    seedLive.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    seedLive.persist(Long.MAX_VALUE);
    FamilySession abandoned = cache.openFamily(live, FAM1);
    assertEquals(1, live.inFlight);
    KeyEntry replacement = cache.forKey(ck, 2L, 4L);
    assertNotSame(live, replacement);
    assertTrue(live.invalidated);
    assertEquals(0, replacement.inFlight);
    assertEquals(0L, cache.getWeight());
    abandoned.persist(Long.MAX_VALUE);
    assertEquals(0, live.inFlight);

    // Clean LRU eviction (evicted && !invalidated) without epoch change yields a fresh attached
    // KeyEntry; if invalidate() happened after LRU eviction, openFamily refuses to attach.
    TieredWindmillStateCache small = newCache(2_000L, 256L);
    WindmillComputationKey ek = key("ev");
    KeyEntry keEv = small.forKey(ek, 1L, 1L);
    FamilySession se = small.openFamily(keEv, FAM1);
    se.put(GLOBAL, tag("x"), FakeState.plain(), 1_000L);
    se.persist(Long.MAX_VALUE);
    KeyEntry handle = small.forKey(ek, 1L, 2L);
    FamilySession push = small.openFamily(small.forKey(key("p"), 1L, 1L), FAM1);
    push.put(GLOBAL, tag("x"), FakeState.plain(), 1_000L);
    push.persist(Long.MAX_VALUE);
    assertTrue(handle.evicted);
    assertFalse(handle.invalidated);

    FamilySession afterEvict = small.openFamily(handle, FAM1);
    assertTrue(afterEvict.attached);
    assertNotSame(handle, afterEvict.keyEntry);
    afterEvict.persist(Long.MAX_VALUE);

    small.invalidate(ek);
    FamilySession afterEvictAndInvalidate = small.openFamily(handle, FAM1);
    assertFalse(afterEvictAndInvalidate.attached);
    afterEvictAndInvalidate.put(GLOBAL, tag("x"), FakeState.plain(), 100L);
    afterEvictAndInvalidate.persist(Long.MAX_VALUE);
    FamilySession verifyBlocked = small.openFamily(small.forKey(ek, 1L, 3L), FAM1);
    assertNull(verifyBlocked.get(GLOBAL, tag("x")));
    verifyBlocked.persist(Long.MAX_VALUE);
    assertEquals(0, verifyBlocked.keyEntry.inFlight);
  }

  @Test
  public void testReadOnlyPersistSkipsContendedEvictionLockWithoutBlocking() throws Exception {
    TieredWindmillStateCache cache = newCache(4_000L, 256L);
    CountDownLatch insideShrink = new CountDownLatch(1);
    CountDownLatch releaseShrink = new CountDownLatch(1);

    FakeState shrinker = FakeState.plain();
    shrinker.shrinkableBytes = 1_500L;
    shrinker.onShrink =
        () -> {
          insideShrink.countDown();
          try {
            releaseShrink.await(30, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };

    FamilySession s1 = cache.openFamily(cache.forKey(key("big"), 1L, 1L), FAM1);
    s1.put(GLOBAL, tag("b"), shrinker, 2_000L);
    s1.persist(Long.MAX_VALUE);

    FakeState readerCell = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry readerKe = cache.forKey(key("reader"), 1L, 1L);
    FamilySession s2 = cache.openFamily(readerKe, FAM1);
    s2.put(GLOBAL, tag("s"), readerCell, 50L);
    s2.persist(Long.MAX_VALUE);

    ExecutorService exec = Executors.newSingleThreadExecutor();
    try {
      Future<?> evictor =
          exec.submit(
              () -> {
                FamilySession p = cache.openFamily(cache.forKey(key("push"), 1L, 1L), FAM1);
                p.put(GLOBAL, tag("p"), FakeState.plain(), 1_500L);
                p.persist(Long.MAX_VALUE);
              });
      assertTrue(insideShrink.await(5, TimeUnit.SECONDS));

      // While evictionLock is held inside shrinkBy, read-only persist must return immediately.
      // This work item also read its unchanged cell.
      FamilySession readOnly = cache.openFamily(cache.forKey(key("reader"), 1L, 2L), FAM1);
      assertNotNull(readOnly.get(GLOBAL, tag("s")));
      readerCell.readIndication = ReadIndication.READ;
      readOnly.put(GLOBAL, tag("s"), readerCell, 50L);
      readOnly.persist(Long.MAX_VALUE);
      assertFalse(evictor.isDone());
      assertEquals(0, readOnly.keyEntry.inFlight);

      releaseShrink.countDown();
      evictor.get(5, TimeUnit.SECONDS);
    } finally {
      releaseShrink.countDown();
      exec.shutdownNow();
    }

    assertTrue(renderHtml(cache).contains("Read-Only tryLock Skips</th><td>1</td>"));

    // The skipped persist dropped the read it had seen along with the promotion, rather than
    // leaving it behind for a later work item: one that touches the cell without reading it does
    // not make the group look re-referenced.
    readerCell.readIndication = ReadIndication.NOT_READ;
    FamilySession later = cache.openFamily(cache.forKey(key("reader"), 1L, 3L), FAM1);
    later.put(GLOBAL, tag("s"), readerCell, 50L);
    later.persist(Long.MAX_VALUE);
    SmallCellGroup readerGroup = smallGroup(readerKe);
    assertFalse(readerGroup.proven);
    assertEquals(Tier.SMALL_NEW, readerGroup.linkedTier);
    // Whereas a read that is persisted does.
    readerCell.readIndication = ReadIndication.READ;
    FamilySession reread = cache.openFamily(cache.forKey(key("reader"), 1L, 4L), FAM1);
    reread.put(GLOBAL, tag("s"), readerCell, 50L);
    reread.persist(Long.MAX_VALUE);
    assertTrue(readerGroup.proven);
    assertEquals(Tier.SMALL_PROVEN_0, readerGroup.linkedTier);
  }

  @Test
  public void testSummaryHtmlWithNonZeroMetrics() {
    TieredWindmillStateCache cache = newCache(6_100L, 256L, 10);
    FakeState shrinker = FakeState.plain();
    shrinker.shrinkableBytes = 1_500L;
    FamilySession s1 = cache.openFamily(cache.forKey(key("big"), 1L, 1L), FAM1);
    s1.put(GLOBAL, tag("b"), shrinker, 3_000L);
    s1.persist(Long.MAX_VALUE);

    FamilySession s2 = cache.openFamily(cache.forKey(key("inv"), 1L, 1L), FAM1);
    s2.put(GLOBAL, tag("s"), FakeState.plain(), 32L);
    s2.persist(Long.MAX_VALUE);
    cache.invalidate(key("inv"));

    // Trigger shrink then eviction.
    FamilySession s3 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    s3.put(GLOBAL, tag("l"), FakeState.plain(), 3_000L);
    s3.persist(Long.MAX_VALUE);
    shrinker.shrinkableBytes = 0L;
    FamilySession s4 = cache.openFamily(cache.forKey(key("p2"), 1L, 1L), FAM1);
    s4.put(windowNs(0, 10), tag("s"), FakeState.plain(), 32L);
    s4.put(windowNs(10, 20), tag("w"), FakeState.plain(), 2_000L);
    s4.persist(Long.MAX_VALUE);

    String html = renderHtml(cache);
    assertTrue(html.contains("<td>Tiered</td>"));
    assertTrue(html, html.contains("Evictions</th><td>1 (small=0, large=1)</td>"));
    assertTrue(html, html.contains("Entries</th><td>smallCells=1 (reReferenced=0), large=2</td>"));
    assertTrue(html.contains("Shrinks</th><td>1 (750 bytes freed)"));
    assertTrue(html.contains("Eager Invalidations</th><td>1</td>"));
    assertTrue(html.contains("Read-Only tryLock Skips</th><td>0</td>"));
    assertTrue(
        html, html.contains("Tier Config</th><td>largeCellThreshold=256B, smallProtect=10%</td>"));
    assertTrue(html, html.contains("Small-State Bonus</th><td>fixed bonusBytes=0</td>"));
    assertTrue(html.contains("Keys</th><td>2</td>"));
    assertTrue(html.contains("Entry Size Limit"));
  }

  @Test
  public void testConcurrentMultiFamilyAccessAndInvalidation() throws Exception {
    long maxWeight = 64_000L;
    runConcurrentMultiFamilyAccessAndInvalidation(newCache(maxWeight, 256L), maxWeight);
  }

  @Test
  public void testConcurrentMultiFamilyAccessAndInvalidationWithProtectionAndAdaptiveBonus()
      throws Exception {
    // Same load with small-state protection and the online bonus tuner switched on, as in the
    // default configuration.
    long maxWeight = 64_000L;
    runConcurrentMultiFamilyAccessAndInvalidation(
        new TieredWindmillStateCache(maxWeight, 256L, 5, -1L, 4), maxWeight);
  }

  private static void runConcurrentMultiFamilyAccessAndInvalidation(
      TieredWindmillStateCache cache, long maxWeight) throws Exception {
    int threads = 8;
    int keysPerThread = 12;
    int iters = 300;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    List<Future<?>> futures = new ArrayList<>();
    try {
      for (int t = 0; t < threads; t++) {
        final int tid = t;
        futures.add(
            pool.submit(
                () -> {
                  Random rng = new Random(tid * 131L + 7L);
                  long[] tokens = new long[keysPerThread];
                  boolean[] lastAbandoned = new boolean[keysPerThread];
                  for (int i = 0; i < iters; i++) {
                    int kid = rng.nextInt(keysPerThread);
                    String kname = "t" + tid + "-k" + kid;
                    WindmillComputationKey ck = key(kname);
                    int action = rng.nextInt(20);
                    if (action == 0) {
                      cache.invalidate(ck);
                      lastAbandoned[kid] = false;
                      continue;
                    }
                    if (action == 1) {
                      renderHtml(cache);
                      continue;
                    }
                    long wt = ++tokens[kid];
                    KeyEntry ke = cache.forKey(ck, 1L, wt);
                    lastAbandoned[kid] = false;
                    FamilySession s1 = cache.openFamily(ke, FAM1);
                    KeyEntry shared = s1.attached ? s1.keyEntry : ke;
                    FamilySession s2 = cache.openFamily(shared, FAM2);
                    StateNamespace ns = rng.nextBoolean() ? GLOBAL : windowNs(0, 100);
                    String nsName = ns == GLOBAL ? "g" : "w";

                    assertLabel(s1.get(ns, tag("s")), kname + ":" + FAM1 + ":" + nsName + ":s");
                    assertLabel(s1.get(ns, tag("l")), kname + ":" + FAM1 + ":" + nsName + ":l");
                    assertLabel(s2.get(ns, tag("s")), kname + ":" + FAM2 + ":" + nsName + ":s");
                    assertLabel(s2.get(ns, tag("l")), kname + ":" + FAM2 + ":" + nsName + ":l");
                    if (rng.nextInt(8) == 0) {
                      s1.put(
                          ns,
                          tag("s"),
                          FakeState.plain(kname + ":" + FAM1 + ":" + nsName + ":s"),
                          64L);
                      lastAbandoned[kid] = true;
                      continue;
                    }
                    if (rng.nextBoolean()) {
                      s1.put(
                          ns,
                          tag("s"),
                          FakeState.plain(kname + ":" + FAM1 + ":" + nsName + ":s"),
                          64L);
                      s2.put(
                          ns,
                          tag("s"),
                          FakeState.plain(kname + ":" + FAM2 + ":" + nsName + ":s"),
                          64L);
                    }
                    if (rng.nextInt(3) == 0) {
                      String lbl1 = kname + ":" + FAM1 + ":" + nsName + ":l";
                      FakeState big1 = FakeState.plain(lbl1);
                      big1.shrinkableBytes = 1_000L;
                      s1.put(ns, tag("l"), big1, 2_000L);
                      String lbl2 = kname + ":" + FAM2 + ":" + nsName + ":l";
                      FakeState big2 = FakeState.plain(lbl2);
                      big2.shrinkableBytes = 1_000L;
                      s2.put(ns, tag("l"), big2, 2_000L);
                    }
                    s1.persist(Long.MAX_VALUE);
                    s2.persist(Long.MAX_VALUE);
                  }
                  // Replace only keys whose final visit was abandoned so live keys remain while no
                  // pinned keys inflate cache weight past maxWeight.
                  for (int kid = 0; kid < keysPerThread; kid++) {
                    if (lastAbandoned[kid]) {
                      cache.forKey(key("t" + tid + "-k" + kid), 1L, ++tokens[kid]);
                    }
                  }
                }));
      }
      for (Future<?> f : futures) {
        f.get();
      }
      // Run one dirty persist to trigger eviction if the final abandoned keys were holding weight.
      FamilySession settle = cache.openFamily(cache.forKey(key("settle"), 1L, 1L), FAM1);
      settle.put(GLOBAL, tag("s"), FakeState.plain("settle"), 64L);
      settle.persist(Long.MAX_VALUE);
      cache.invalidate(key("settle"));
      assertTrue("Expected evictions under load", cache.getStats().evictionCount() > 0L);
      assertTrue("weight=" + cache.getWeight(), cache.getWeight() <= maxWeight);
      for (int t = 0; t < threads; t++) {
        for (int k = 0; k < keysPerThread; k++) {
          cache.invalidate(key("t" + t + "-k" + k));
        }
      }
      assertEquals(0L, cache.getKeyCount());
      assertEquals(0L, cache.getWeight());
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void testConcurrentInvalidateVsInFlightSessions() throws Exception {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("race");
    AtomicBoolean stop = new AtomicBoolean(false);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> invalidator =
          pool.submit(
              () -> {
                while (!stop.get()) {
                  cache.invalidate(ck);
                }
              });
      Future<?> worker =
          pool.submit(
              () -> {
                for (int i = 1; i <= 20_000; i++) {
                  KeyEntry ke = cache.forKey(ck, 1L, i);
                  FamilySession s = cache.openFamily(ke, FAM1);
                  s.get(GLOBAL, tag("s"));
                  if ((i & 1) == 0) {
                    s.put(GLOBAL, tag("s"), FakeState.plain(), 64L);
                  }
                  if ((i % 7) == 0) {
                    s.put(GLOBAL, tag("l"), FakeState.plain(), 512L);
                  }
                  s.persist(Long.MAX_VALUE);
                }
              });
      worker.get(30, TimeUnit.SECONDS);
      stop.set(true);
      invalidator.get(30, TimeUnit.SECONDS);
      cache.invalidate(ck);
      assertEquals(0L, cache.getKeyCount());
      assertEquals(0L, cache.getWeight());
      assertTrue(renderHtml(cache).contains(EMPTY_ENTRIES_HTML));
    } finally {
      stop.set(true);
      pool.shutdownNow();
    }
  }

  @Test
  public void testSingleKeySelfEvictionAndDeferredOverBudgetOnReadOnlyUnpin() {
    long maxWeight = 3_000L;
    TieredWindmillStateCache cache = newCache(maxWeight, 256L);
    WindmillComputationKey solo = key("solo");

    // Part A: a single key writing windows across sequential work items evicts its own older
    // windows rather than growing unboundedly past maxWeight.
    for (int i = 0; i < 10; i++) {
      FamilySession s = cache.openFamily(cache.forKey(solo, 1L, i + 1L), FAM1);
      s.put(windowNs(i * 10L, (i + 1) * 10L), tag("l"), FakeState.plain(), 1_000L);
      s.persist(Long.MAX_VALUE);
      assertTrue("iter=" + i + " weight=" + cache.getWeight(), cache.getWeight() <= maxWeight);
    }
    assertTrue(cache.getStats().evictionCount() > 0L);

    // Part B: fused stage with dirty f1 and read-only f2; f1.persist() cannot evict solo while f2
    // holds inFlight == 1, so f2's read-only unpinAfterFinish() triggers deferred eviction.
    cache.invalidate(solo);
    for (int i = 0; i < 6; i++) {
      KeyEntry ke = cache.forKey(solo, 2L, i + 1L);
      FamilySession f1 = cache.openFamily(ke, FAM1);
      FamilySession f2 = cache.openFamily(ke, FAM2);
      f1.put(GLOBAL, tag("t" + i), FakeState.plain(), 1_200L);
      f1.persist(Long.MAX_VALUE);
      f2.persist(Long.MAX_VALUE);
      assertTrue("iter=" + i + " weight=" + cache.getWeight(), cache.getWeight() <= maxWeight);
    }
  }

  @Test
  public void testShrinkReturningLessThanTargetFreeEvictsInSingleCall() {
    TieredWindmillStateCache cache = newCache(5_000L, 256L);
    FakeState partial = FakeState.plain();
    // targetFree will be max(needed, 750) >= 750; returning 100 (< targetFree) must evict in 1 call
    // rather than looping repeatedly under evictionLock.
    partial.forcedShrinkReturn = 100L;
    KeyEntry k1 = cache.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("x"), partial, 3_000L);
    s1.persist(Long.MAX_VALUE);

    FamilySession p1 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    p1.put(GLOBAL, tag("x"), FakeState.plain(), 2_000L);
    p1.persist(Long.MAX_VALUE);

    assertEquals(1, partial.shrinkCalls.get());
    assertTrue(k1.evicted);
    assertEquals(0L, cache.getShrinkCalls());
    assertEquals(1L, cache.getStats().evictionCount());
  }

  @Test
  public void testFamilySessionClearsReferencesAfterPersistAndDeduplicatesInterleavedTouches() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");
    FamilySession seed = cache.openFamily(cache.forKey(ck, 1L, 1L), FAM1);
    for (int i = 0; i < 20; i++) {
      seed.put(windowNs(i * 10L, (i + 1) * 10L), tag("s"), FakeState.plain(), 32L);
    }
    seed.persist(Long.MAX_VALUE);
    assertFalse(seed.hasRetainedReferencesForTesting());

    // Repeatedly interleave reads across 20 windows (above the 16-entry dedup-set threshold).
    FamilySession reader = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    for (int round = 0; round < 5; round++) {
      for (int i = 0; i < 20; i++) {
        assertNotNull(reader.get(windowNs(i * 10L, (i + 1) * 10L), tag("s")));
      }
    }
    assertEquals(20, reader.touchedNodeCountForTesting());
    reader.persist(Long.MAX_VALUE);
    assertFalse(reader.hasRetainedReferencesForTesting());
  }

  private static StateNamespace throwingHashNamespace(String name, AtomicBoolean armed) {
    return new StateNamespace() {
      private final Object cacheKey =
          new Object() {
            @Override
            public int hashCode() {
              if (armed.get()) {
                throw new IllegalStateException("boom:" + name);
              }
              return name.hashCode();
            }
          };

      @Override
      public String stringKey() {
        return name;
      }

      @Override
      public Object getCacheKey() {
        return cacheKey;
      }

      @Override
      public void appendTo(Appendable sb) throws IOException {
        sb.append(name);
      }
    };
  }

  @Test
  public void testExceptionMidPersistDirtyDoesNotOrphanUnindexedOrIndexedNodes() {
    // Unindexed key with sibling open: first put stores GLOBAL in singleWindow and links its node;
    // second put throws from its namespace key's hashCode() while its window is being created.
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    KeyEntry unindexed = cache.forKey(key("u"), 1L, 1L);
    FamilySession f1 = cache.openFamily(unindexed, FAM1);
    FamilySession f2 = cache.openFamily(unindexed, FAM2);
    AtomicBoolean armed1 = new AtomicBoolean(true);
    f1.put(GLOBAL, tag("ok"), FakeState.plain(), 64L);
    f1.put(throwingHashNamespace("bad1", armed1), tag("bad"), FakeState.plain(), 64L);
    assertThrows(IllegalStateException.class, () -> f1.persist(Long.MAX_VALUE));
    assertTrue(unindexed.invalidated);
    assertTrue(unindexed.evicted);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());
    assertTrue(renderHtml(cache).contains(EMPTY_ENTRIES_HTML));
    f2.persist(Long.MAX_VALUE);
    assertEquals(0, unindexed.inFlight);

    // Indexed key: throwing mid-persistDirty keeps key overhead synced and inFlight decremented.
    WindmillComputationKey ik = key("idx");
    FamilySession seed = cache.openFamily(cache.forKey(ik, 1L, 1L), FAM1);
    seed.put(GLOBAL, tag("ok"), FakeState.plain(), 64L);
    seed.put(windowNs(0, 10), tag("w"), FakeState.plain(), 64L);
    seed.persist(Long.MAX_VALUE);
    long singleWindowWeight = (WINDOW + 3L) + CELL + 64L;
    assertEquals(2L * singleWindowWeight, cache.getWeight());
    KeyEntry live = cache.forKey(ik, 1L, 2L);
    FamilySession s = cache.openFamily(live, FAM1);
    // Drop windowNs(0, 10) (demoting to singleWindow), then fail on creating a 2nd window.
    AtomicBoolean armed2 = new AtomicBoolean(false);
    s.put(windowNs(0, 10), tag("w"), FakeState.plain(), 1_000L);
    s.put(throwingHashNamespace("bad2", armed2), tag("bad"), FakeState.plain(), 64L);
    armed2.set(true);
    assertThrows(IllegalStateException.class, () -> s.persist(500L));
    assertEquals(0, live.inFlight);
    assertEquals(1L, cache.getKeyCount());
    assertEquals(singleWindowWeight, cache.getWeight());
    assertTrue(
        renderHtml(cache).contains("Entries</th><td>smallCells=1 (reReferenced=0), large=0</td>"));
  }

  @Test
  public void testMaxWeightAndLargeCellThresholdAreCappedBelowOverflow() {
    // Passing maxWeight above MAX_WEIGHT_BYTES (including Long.MAX_VALUE) clamps cleanly to
    // MAX_WEIGHT_BYTES so 64-bit LruList weight tracking cannot overflow, while still evicting
    // and shrinking accurately near the cap.
    long maxWeight = TieredWindmillStateCache.MAX_WEIGHT_BYTES;
    TieredWindmillStateCache cache = newCache(Long.MAX_VALUE, Long.MAX_VALUE);
    long halfPlus = (maxWeight / 2L) + 1_000_000L;

    KeyEntry k1 = cache.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("a"), FakeState.plain(), halfPlus);
    s1.persist(Long.MAX_VALUE);

    KeyEntry k2 = cache.forKey(key("k2"), 1L, 1L);
    FamilySession s2 = cache.openFamily(k2, FAM1);
    s2.put(GLOBAL, tag("a"), FakeState.plain(), halfPlus);
    s2.persist(Long.MAX_VALUE);

    assertTrue(k1.evicted);
    assertFalse(k2.evicted);
    assertEquals((WINDOW + 2L) + CELL + halfPlus, cache.getWeight());

    // Two shrinkable nodes near MAX_WEIGHT_BYTES shrink accurately in a single call.
    TieredWindmillStateCache shrinkCache = newCache(Long.MAX_VALUE, 256L);
    long nearCap = maxWeight - 10_000L;
    FakeState st1 = FakeState.plain();
    st1.shrinkableBytes = nearCap;
    FakeState st2 = FakeState.plain();
    st2.shrinkableBytes = nearCap;
    FamilySession sk1 = shrinkCache.openFamily(shrinkCache.forKey(key("s1"), 1L, 1L), FAM1);
    sk1.put(GLOBAL, tag("a"), st1, nearCap);
    sk1.persist(Long.MAX_VALUE);
    FamilySession sk2 = shrinkCache.openFamily(shrinkCache.forKey(key("s2"), 1L, 1L), FAM1);
    sk2.put(GLOBAL, tag("a"), st2, nearCap);
    sk2.persist(Long.MAX_VALUE);
    assertEquals(1, st1.shrinkCalls.get());
    assertEquals(0, st2.shrinkCalls.get());
    assertEquals(maxWeight, shrinkCache.getWeight());
  }

  @Test
  public void testForKeyDoesNotRefreshBirthEpochAcrossConcurrentInvalidate() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    long initialEpoch = ke.birthEpoch;
    FamilySession seed = cache.openFamily(ke, FAM1);
    seed.put(GLOBAL, tag("t"), FakeState.plain(), 64L);
    seed.persist(Long.MAX_VALUE);

    // Invalidate a different key sharing the same epoch stripe to bump invalidationEpochs[s].
    cache.invalidate(
        WindmillComputationKey.create(COMP, ByteString.copyFromUtf8("other"), ck.shardingKey()));
    KeyEntry reused = cache.forKey(ck, 1L, 2L);
    assertSame(ke, reused);
    assertEquals(initialEpoch, reused.birthEpoch);

    // Drop the last window cleanly so ke becomes evicted (not invalidated); a subsequent openFamily
    // must refuse to attach because the stripe epoch changed since ke was created.
    FamilySession drop = cache.openFamily(reused, FAM1);
    drop.put(GLOBAL, tag("t"), FakeState.plain(), 1_000L);
    drop.persist(200L);
    assertTrue(reused.evicted);
    assertFalse(reused.invalidated);

    FamilySession afterDrop = cache.openFamily(reused, FAM2);
    assertFalse(afterDrop.attached);
    afterDrop.persist(Long.MAX_VALUE);
  }

  @Test
  public void testLargeOnlyKeyOverheadDoesNotCountTowardProtectedSmallShare() {
    // 50% of 2,000 B (1,000 B) of small state is protected. Each small key is 166 + 32 + 50 =
    // 248 B, so the four of them total 992 B and stay protected.
    TieredWindmillStateCache cache = newCache(2_000L, 256L, 50);
    KeyEntry[] smalls = new KeyEntry[4];
    for (int i = 0; i < smalls.length; i++) {
      smalls[i] = cache.forKey(key("s" + i), 1L, 1L);
      FamilySession fs = cache.openFamily(smalls[i], FAM1);
      fs.put(GLOBAL, tag("s"), FakeState.plain(), 50L);
      fs.persist(Long.MAX_VALUE);
    }
    // Large-only keys are 166 B of key overhead + 32 + 300 = 498 B each; the third one brings the
    // total to 2,486 B.
    KeyEntry[] larges = new KeyEntry[3];
    for (int i = 0; i < larges.length; i++) {
      assertEquals(0L, cache.getStats().evictionCount());
      larges[i] = cache.forKey(key("l" + i), 1L, 1L);
      FamilySession fl = cache.openFamily(larges[i], FAM1);
      fl.put(GLOBAL, tag("l"), FakeState.plain(), 300L);
      fl.persist(Long.MAX_VALUE);
    }
    // The small keys are the oldest nodes, but they are within their protected share and a large
    // node can be evicted instead. Were the 3 * 166 B of large-only key overhead counted as small
    // state, small state would total 1,490 B, lose its protection, and s0 and s1 would go.
    for (KeyEntry sk : smalls) {
      assertFalse(sk.evicted);
    }
    assertTrue(larges[0].evicted);
    assertFalse(larges[1].evicted);
    assertFalse(larges[2].evicted);
    assertEquals(1L, cache.getStats().evictionCount());
  }

  @Test
  public void testKeyEntryWindowsRehashAfterBurstAndMultiWindowExactWeight() {
    TieredWindmillStateCache cache = newCache(1_000_000L, 256L);
    WindmillComputationKey ck = key("burst");
    // Each window is charged the per-window overhead plus the key's 5 bytes.
    long perWindow = WINDOW + 5L;
    KeyEntry ke = cache.forKey(ck, 1L, 1L);

    FamilySession s1 = cache.openFamily(ke, FAM1);
    for (int i = 0; i < 40; i++) {
      s1.put(windowNs(i * 10L, (i + 1) * 10L), tag("t"), FakeState.plain(), 100L);
    }
    s1.persist(Long.MAX_VALUE);
    assertEquals(40, ke.windowCount());
    assertNotNull(ke.windows);
    Object beforeMap = ke.windows;
    long groupWeight = CELL + 100L;
    assertEquals(40L * (perWindow + groupWeight), cache.getWeight());

    // Drop 32 windows (leaving 8 <= 40 / 4): windows map rehashes to a fresh compacted HashMap.
    FamilySession s2 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    for (int i = 0; i < 32; i++) {
      s2.put(windowNs(i * 10L, (i + 1) * 10L), tag("t"), FakeState.plain(), 1_000L);
    }
    s2.persist(500L);
    assertEquals(8, ke.windowCount());
    assertNotNull(ke.windows);
    assertNotSame(beforeMap, ke.windows);
    assertEquals(8L * (perWindow + groupWeight), cache.getWeight());

    // Drop 7 more (leaving 1): demotes back to inline singleWindow with exact weight.
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    for (int i = 32; i < 39; i++) {
      s3.put(windowNs(i * 10L, (i + 1) * 10L), tag("t"), FakeState.plain(), 1_000L);
    }
    s3.persist(500L);
    assertEquals(1, ke.windowCount());
    assertNull(ke.windows);
    assertNotNull(ke.singleWindow);
    assertEquals(perWindow + groupWeight, cache.getWeight());
  }

  @Test
  public void testPublishIfNeededLockedRaces() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck1 = key("inv");
    KeyEntry k1 = cache.forKey(ck1, 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("t"), FakeState.plain(), 50L);
    cache.invalidate(ck1);
    s1.persist(Long.MAX_VALUE);
    assertTrue(k1.invalidated);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    // Two unindexed KeyEntrys racing to publish: winner survives, loser rolls back cleanly.
    WindmillComputationKey ck2 = key("race");
    KeyEntry r1 = cache.forKey(ck2, 1L, 1L);
    KeyEntry r2 = cache.forKey(ck2, 1L, 2L);
    FamilySession fs1 = cache.openFamily(r1, FAM1);
    FamilySession fs2 = cache.openFamily(r2, FAM1);
    FakeState winner = FakeState.plain("winner");
    fs1.put(GLOBAL, tag("t"), FakeState.plain("loser"), 50L);
    fs2.put(GLOBAL, tag("t"), winner, 50L);
    fs2.persist(Long.MAX_VALUE);
    long winnerWeight = cache.getWeight();
    fs1.persist(Long.MAX_VALUE);
    assertTrue(r1.invalidated);
    assertEquals(1L, cache.getKeyCount());
    assertEquals(winnerWeight, cache.getWeight());
    FamilySession check = cache.openFamily(cache.forKey(ck2, 1L, 3L), FAM1);
    assertSame(winner, check.get(GLOBAL, tag("t")));
    check.persist(Long.MAX_VALUE);
  }

  @Test
  public void testStagingAndEvictionEdgeCases() {
    // 1. Overwrite inside pendingList (sizes 2..16 before pendingMap promotion), plus
    // hasOversizedTouchedNode triggered by the 2nd node in touchedReadNodes.
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");
    FamilySession s1 = cache.openFamily(cache.forKey(ck, 1L, 1L), FAM1);
    s1.put(GLOBAL, tag("a"), FakeState.plain("a1"), 20L);
    s1.put(GLOBAL, tag("b"), FakeState.plain("b1"), 30L);
    FakeState b2 = FakeState.plain("b2");
    s1.put(GLOBAL, tag("b"), b2, 40L);
    s1.put(GLOBAL, tag("lg"), FakeState.plain("lg"), 500L);
    s1.persist(Long.MAX_VALUE);

    FamilySession r = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertSame(b2, r.get(GLOBAL, tag("b"))); // singleTouchedNode (within 300 B limit)
    assertNotNull(r.get(GLOBAL, tag("lg"))); // 2nd node in touchedReadNodes (532 > 300)
    r.persist(300L);
    FamilySession r2 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    assertSame(b2, r2.get(GLOBAL, tag("b")));
    assertNull(r2.get(GLOBAL, tag("lg")));
    r2.persist(Long.MAX_VALUE);

    // 2. removeSmallCellLocked with surviving sibling exceeding lowered limit, and
    // applySmallPutLocked dropping an existing SmallCellGroup.
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 4L), FAM1);
    s3.put(GLOBAL, tag("a"), FakeState.plain("aBig"), 500L); // promotes a -> large
    s3.persist(60L); // remaining SmallCellGroup (b=40 -> 72 > 60) and a (532 > 60) both drop
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    FamilySession s4 = cache.openFamily(cache.forKey(ck, 1L, 5L), FAM1);
    s4.put(GLOBAL, tag("a"), FakeState.plain(), 100L); // 32 + 100 = 132 <= 200
    s4.persist(200L);
    assertEquals(1L, cache.getKeyCount());
    FamilySession s5 = cache.openFamily(cache.forKey(ck, 1L, 6L), FAM1);
    s5.put(GLOBAL, tag("b"), FakeState.plain(), 100L); // 2 * 32 + 200 = 264 > 200
    s5.persist(200L);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    // 3. removeSmallCellLocked does not promote untouched surviving small sibling to MRU head.
    TieredWindmillStateCache orderCache = newCache(2_000L, 256L);
    KeyEntry kOld = orderCache.forKey(key("o1"), 1L, 1L);
    FamilySession fo = orderCache.openFamily(kOld, FAM1);
    fo.put(GLOBAL, tag("stay"), FakeState.plain(), 50L);
    fo.put(GLOBAL, tag("move"), FakeState.plain(), 50L);
    fo.persist(Long.MAX_VALUE);
    KeyEntry kNew = orderCache.forKey(key("n1"), 1L, 1L);
    FamilySession fn = orderCache.openFamily(kNew, FAM1);
    fn.put(GLOBAL, tag("stay"), FakeState.plain(), 100L);
    fn.persist(Long.MAX_VALUE);
    // Promote "move" from small to large on kOld; "stay" stays LRU behind kNew.
    FamilySession promote = orderCache.openFamily(orderCache.forKey(key("o1"), 1L, 2L), FAM1);
    promote.put(GLOBAL, tag("move"), FakeState.plain(), 300L);
    promote.persist(Long.MAX_VALUE);
    // Add 3 smalls (2,072 > 2,000) so only the single LRU small group (o1's, 82 B) is evicted.
    for (int i = 0; i < 3; i++) {
      FamilySession fs = orderCache.openFamily(orderCache.forKey(key("f" + i), 1L, 1L), FAM1);
      fs.put(GLOBAL, tag("s"), FakeState.plain(), 200L);
      fs.persist(Long.MAX_VALUE);
    }
    assertEquals(1L, orderCache.getStats().evictionCount());
    assertNull(kOld.getWindow(FAM1, GLOBAL.getCacheKey()).smallCells);
    assertFalse(kNew.evicted);

    // 4. Eviction falls back to the next oldest list when the oldest list's nodes are all pinned,
    // and evictIfNeededLocked terminates cleanly when every list is pinned.
    TieredWindmillStateCache pinnedCache = newCache(2_000L, 256L);
    KeyEntry pSmall = pinnedCache.forKey(key("ps"), 1L, 1L);
    FamilySession psw = pinnedCache.openFamily(pSmall, FAM1);
    FamilySession psh = pinnedCache.openFamily(pSmall, FAM2);
    psw.put(GLOBAL, tag("s"), FakeState.plain(), 250L); // 166 + 282 = 448, the oldest node
    psw.persist(Long.MAX_VALUE);
    KeyEntry uLarge = pinnedCache.forKey(key("ul"), 1L, 1L);
    FamilySession ulw = pinnedCache.openFamily(uLarge, FAM1);
    ulw.put(GLOBAL, tag("l"), FakeState.plain(), 300L); // 166 + 332 = 498
    ulw.persist(Long.MAX_VALUE);
    KeyEntry pRead = pinnedCache.forKey(key("pr"), 1L, 1L);
    FamilySession prw = pinnedCache.openFamily(pRead, FAM1);
    FamilySession prh = pinnedCache.openFamily(pRead, FAM2);
    prw.put(GLOBAL, tag("r"), FakeState.plain(), 900L); // 166 + 932 = 1,098 -> 2,044 in total
    prw.persist(Long.MAX_VALUE);
    assertTrue(uLarge.evicted);
    assertFalse(pSmall.evicted);

    // Pin a node in every list and push over budget; terminates without hanging, then unpinning
    // drains.
    KeyEntry pWrite = pinnedCache.forKey(key("pw"), 1L, 1L);
    FamilySession pww = pinnedCache.openFamily(pWrite, FAM1);
    FamilySession pwh = pinnedCache.openFamily(pWrite, FAM2);
    pww.put(GLOBAL, tag("w"), FakeState.plain(), 1_200L);
    pww.persist(Long.MAX_VALUE);
    assertTrue(pinnedCache.getWeight() > 2_000L);
    psh.persist(Long.MAX_VALUE);
    prh.persist(Long.MAX_VALUE);
    pwh.persist(Long.MAX_VALUE);
    assertTrue(pinnedCache.getWeight() <= 2_000L);
    // Each unpin let eviction resume with the oldest node that had become evictable.
    assertTrue(pSmall.evicted);
    assertTrue(pRead.evicted);
    assertFalse(pWrite.evicted);
  }

  @Test
  public void testCombiningStateCompactNowAndMultimapShrinkBoundaries() throws Exception {
    Coder<int[]> accumCoder =
        Sum.ofIntegers().getAccumulatorCoder(CoderRegistry.createDefault(), VarIntCoder.of());
    StateTag<CombiningState<Integer, int[], Integer>> combTag =
        StateTags.combiningValue("c2", accumCoder, Sum.ofIntegers());
    InternedByteString encodedBagTag =
        WindmillTagEncodingV1.instance()
            .stateTag(GLOBAL, StateTags.convertToBagTagInternal(combTag));
    WindmillStateCache facade =
        WindmillStateCache.builder().setSizeMb(1).setEnableTieredCache(true).build();
    WindmillStateReader reader = mock(WindmillStateReader.class);
    when(reader.bagFuture(any(), any(), eq(accumCoder)))
        .thenReturn(Futures.immediateFuture(Collections.singletonList(new int[] {4})));

    WindmillStateCache.ForKeyAndFamily wi =
        facade.forComputation(COMP).forKey(key("cn"), 1L, 1L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs =
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            wi,
            false,
            WindmillTagEncodingV1.instance());
    cs.initializeForWorkItem(reader, () -> null);
    cs.addAccum(new int[] {2});
    WindmillStateInternals.COMPACT_NOW.set(() -> true);
    try {
      cs.persist(wi).get();
    } finally {
      WindmillStateInternals.COMPACT_NOW.remove();
    }
    wi.persist();
    WindmillStateCache.ForKeyAndFamily wi2 =
        facade.forComputation(COMP).forKey(key("cn"), 1L, 2L).forFamily(FAM1);
    WindmillBag<?> bag = (WindmillBag<?>) wi2.get(GLOBAL, encodedBagTag);
    assertNotNull(bag);
    WindmillCombiningState<Integer, int[], Integer> cs2 =
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            wi2,
            false,
            WindmillTagEncodingV1.instance());
    cs2.initializeForWorkItem(reader, () -> null);
    assertFalse(cs2.isEmpty().read());
    // The compaction's fetch was consumed with the put and is not attributed to this read of the
    // now cached accumulators.
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    cs2.cleanupAfterWorkItem();
    wi2.persist();

    // WindmillMultimap: hasLocalRemovals suppresses shrinkBy; clear() resets peak; exact boundaries
    // for shouldRetainInCache() (peak=1023 at size=1 retained; peak=1024 at size=129 retained vs
    // 128 dropped); peak captured before removal loop; MAX_SHRINK_REMOVALS = 4096 cap.
    InternedByteString mmKey =
        WindmillTagEncodingV1.instance()
            .stateTag(
                GLOBAL, StateTags.multimap("mmb", StringUtf8Coder.of(), StringUtf8Coder.of()));
    WindmillMultimap<String, String> mm =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), true);
    WindmillStateCache.ForKeyAndFamily mwi =
        facade.forComputation(COMP).forKey(key("mmb"), 1L, 1L).forFamily(FAM1);
    mm.initializeForWorkItem(reader, () -> null);
    for (int i = 0; i < 1_024; i++) {
      mm.put(String.format("k%04d", i), "x");
    }
    mm.persist(mwi).get();
    mwi.persist();

    // Remove 895 entries via shrinkBy (leaving 129 > 1024/8) -> retained; 1 more (128) -> dropped.
    // Each entry weight = 5 (key) + 1 (val) + 128 (overhead) = 134 B.
    long oneEntry = mm.shrinkBy(1L);
    assertEquals(134L, oneEntry);
    assertEquals(894L * 134L, mm.shrinkBy(894L * 134L));
    assertTrue(mm.shouldRetainInCache());
    assertEquals(134L, mm.shrinkBy(1L));
    assertFalse(mm.shouldRetainInCache());

    // Peak is captured before the removal loop in persistDirectly (900 KNOWN_NONEXISTENT entries
    // loaded via get() are pruned during persist, dropping 1,024 -> 124 <= 1,024 / 8).
    when(reader.multimapFetchSingleEntryFuture(any(), any(), any(), eq(StringUtf8Coder.of())))
        .thenAnswer(inv -> Futures.immediateFuture(Collections.emptyList()));
    WindmillMultimap<String, String> mmExisting =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), false);
    mmExisting.initializeForWorkItem(reader, () -> null);
    for (int i = 0; i < 900; i++) {
      mmExisting.get(String.format("m%04d", i)).read();
    }
    for (int i = 0; i < 124; i++) {
      mmExisting.put(String.format("k%04d", i), "x");
    }
    WindmillStateCache.ForKeyAndFamily mwi3 =
        facade.forComputation(COMP).forKey(key("mmb3"), 1L, 1L).forFamily(FAM1);
    mmExisting.persist(mwi3).get();
    mwi3.persist();
    assertFalse(mmExisting.shouldRetainInCache());
    // With hasLocalAdditions == false, hasLocalRemovals alone suppresses shrinkBy.
    mmExisting.remove("k0000");
    assertEquals(0L, mmExisting.shrinkBy(10_000L));
    mmExisting.cleanupAfterWorkItem();

    // clear() resets peak so peak=1023 at size=1 is retained.
    mm.clear();
    for (int i = 0; i < 1_023; i++) {
      mm.put(String.format("k%04d", i), "x");
    }
    WindmillStateCache.ForKeyAndFamily mwi2 =
        facade.forComputation(COMP).forKey(key("mmb"), 1L, 2L).forFamily(FAM1);
    mm.persist(mwi2).get();
    mwi2.persist();
    mm.shrinkBy(1_022L * 134L);
    assertTrue(mm.shouldRetainInCache());

    // Read-only persistDirectly fast path captures peak loaded via entries().read().
    class WeightedEntries extends ArrayList<Map.Entry<ByteString, Iterable<String>>>
        implements Weighted {
      @Override
      public long getWeight() {
        return size() * 6L;
      }
    }
    WeightedEntries fetched = new WeightedEntries();
    for (int i = 0; i < 1_024; i++) {
      fetched.add(
          new AbstractMap.SimpleEntry<>(
              ByteString.copyFromUtf8(String.format("k%04d", i)), Collections.singletonList("x")));
    }
    when(reader.multimapFetchAllFuture(eq(false), any(), any(), eq(StringUtf8Coder.of())))
        .thenReturn(Futures.immediateFuture(fetched));
    WindmillMultimap<String, String> mmReadOnly =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), false);
    mmReadOnly.initializeForWorkItem(reader, () -> null);
    assertNotNull(mmReadOnly.entries().read());
    WindmillStateCache.ForKeyAndFamily mwiRo =
        facade.forComputation(COMP).forKey(key("mmro"), 1L, 1L).forFamily(FAM1);
    mmReadOnly.persist(mwiRo).get();
    mwiRo.persist();
    for (int i = 0; i < 900; i++) {
      mmReadOnly.remove(String.format("k%04d", i));
    }
    WindmillStateCache.ForKeyAndFamily mwiRo2 =
        facade.forComputation(COMP).forKey(key("mmro"), 1L, 2L).forFamily(FAM1);
    mmReadOnly.persist(mwiRo2).get();
    mwiRo2.persist();
    // Follow-up write persist prunes the 900 KNOWN_NONEXISTENT tombstones (1,024 -> 124 <= 128).
    mmReadOnly.put("k0999", "y");
    WindmillStateCache.ForKeyAndFamily mwiRo3 =
        facade.forComputation(COMP).forKey(key("mmro"), 1L, 3L).forFamily(FAM1);
    mmReadOnly.persist(mwiRo3).get();
    mwiRo3.persist();
    assertFalse(mmReadOnly.shouldRetainInCache());
    mmReadOnly.cleanupAfterWorkItem();

    // MAX_SHRINK_REMOVALS caps a single shrinkBy call at 4,096 entries.
    mm.clear();
    for (int i = 0; i < 5_000; i++) {
      mm.put(String.format("k%04d", i), "x");
    }
    WindmillStateCache.ForKeyAndFamily mwi4 =
        facade.forComputation(COMP).forKey(key("mmb"), 1L, 4L).forFamily(FAM1);
    mm.persist(mwi4).get();
    mwi4.persist();
    assertEquals(4_096L * 134L, mm.shrinkBy(Long.MAX_VALUE));
    mm.cleanupAfterWorkItem();
  }

  @Test
  public void testTierOrderMatchesPolicyLists() {
    // The cache indexes its lists by Tier ordinal and TieredCachePolicy picks victims by list
    // index, so the two must agree.
    Tier[] tiers = Tier.values();
    assertEquals(TieredCachePolicy.LIST_COUNT, tiers.length);
    assertEquals(TieredCachePolicy.LARGE, Tier.LARGE.ordinal());
    assertEquals(TieredCachePolicy.SMALL_NEW, Tier.SMALL_NEW.ordinal());
    assertEquals(TieredCachePolicy.SMALL_PROVEN_BASE, Tier.SMALL_PROVEN_0.ordinal());
    assertEquals(
        TieredCachePolicy.SMALL_PROVEN_BASE + TieredCachePolicy.SMALL_PROVEN_CLASSES - 1,
        Tier.SMALL_PROVEN_4.ordinal());
    for (Tier tier : tiers) {
      assertEquals(tier.name(), tier.ordinal() >= TieredCachePolicy.SMALL_NEW, tier.isSmall());
    }
    assertFalse(Tier.LARGE.isSmall());
    // Every size class of TieredCachePolicy.smallList maps onto a small tier.
    for (long heldBytes : new long[] {0L, 512L, 1_024L, 2_048L, 4_096L}) {
      assertTrue(tiers[TieredCachePolicy.smallList(heldBytes, true, false)].isSmall());
    }
  }

  @Test
  public void testWeightsChargePerWindowAndPerCell() {
    // The values that the byte counts in this class's comments are based on.
    assertEquals(164L, WINDOW);
    assertEquals(32L, CELL);

    TieredWindmillStateCache cache = newCache(1_000_000L, 256L);
    WindmillComputationKey ck = key("7 bytes");
    assertEquals(7, ck.key().size());
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession f1 = cache.openFamily(ke, FAM1);
    FamilySession f2 = cache.openFamily(ke, FAM2);
    // (f1, global window): two small cells, one of them weightless, and a large cell.
    f1.put(GLOBAL, tag("a"), FakeState.plain(), 10L);
    f1.put(GLOBAL, tag("b"), FakeState.plain(), 0L);
    f1.put(GLOBAL, tag("big"), FakeState.plain(), 1_000L);
    // (f1, interval window): a large cell only.
    f1.put(windowNs(0, 10), tag("big"), FakeState.plain(), 300L);
    // (f2, global window): the same namespace under another state family is another window.
    f2.put(GLOBAL, tag("a"), FakeState.plain(), 256L);
    f1.persist(Long.MAX_VALUE);
    f2.persist(Long.MAX_VALUE);

    // Each window costs 164 B plus the key's bytes, each cell its weight plus 32 B, whether it
    // lives in a small-cell group or in a large node of its own.
    long expected =
        3L * (164L + 7L) + (10L + 32L) + (0L + 32L) + (1_000L + 32L) + (300L + 32L) + (256L + 32L);
    assertEquals(expected, cache.getWeight());
    assertEquals(1L, cache.getKeyCount());
    assertEquals(3, ke.windowCount());

    // Growing a cell changes the weight by exactly the difference, also when that moves the cell
    // from the small-cell group to a large node.
    FamilySession grow = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    grow.put(GLOBAL, tag("b"), FakeState.plain(), 7L);
    grow.put(GLOBAL, tag("a"), FakeState.plain(), 400L);
    grow.persist(Long.MAX_VALUE);
    expected += 7L + (400L - 10L);
    assertEquals(expected, cache.getWeight());

    // Dropping a window's only cell gives back the cell, its entry and the window.
    FamilySession drop = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    drop.put(windowNs(0, 10), tag("big"), FakeState.plain(), 5_000L);
    drop.persist(1_000L);
    expected -= (300L + 32L) + (164L + 7L);
    assertEquals(expected, cache.getWeight());
    assertEquals(2, ke.windowCount());

    cache.invalidate(ck);
    assertEquals(0L, cache.getWeight());
    assertEquals(0L, cache.getKeyCount());
  }

  @Test
  public void testHotLargeCellIsNotEvictedInFavourOfColdSmallGroups() {
    // With and without small-state protection.
    for (int protectPercent : new int[] {0, 5}) {
      long maxWeight = 10_000L;
      TieredWindmillStateCache cache = newCache(maxWeight, 256L, protectPercent);
      WindmillComputationKey hotKey = key("hot");
      FakeState hot = FakeState.plain("hot");
      KeyEntry hotKe = cache.forKey(hotKey, 1L, 1L);
      FamilySession seed = cache.openFamily(hotKe, FAM1);
      seed.put(GLOBAL, tag("big"), hot, 4_000L);
      seed.persist(Long.MAX_VALUE);

      // Every round writes a small cell on a new key that is never touched again, and then uses
      // the large cell. About 19 of the small groups fit next to it.
      KeyEntry lastCold = hotKe;
      for (int i = 0; i < 100; i++) {
        lastCold = writeCell(cache, "cold" + i, FakeState.plain(), 100L);
        FamilySession use = cache.openFamily(cache.forKey(hotKey, 1L, i + 2L), FAM1);
        assertSame("round " + i, hot, use.get(GLOBAL, tag("big")));
        use.persist(Long.MAX_VALUE);
        assertTrue(cache.getWeight() <= maxWeight);
      }
      assertFalse(hotKe.evicted);
      assertFalse(lastCold.evicted);
      // Room was made by evicting cold small groups only.
      long evictions = cache.getStats().evictionCount();
      assertTrue("evictions=" + evictions, evictions >= 75L);
      String html = renderHtml(cache);
      assertTrue(
          html,
          html.contains("Evictions</th><td>" + evictions + " (small=" + evictions + ", large=0)"));

      // Once nothing uses the large cell any more it ages like everything else: it outlives the
      // small groups that are older than its last use, and goes before any younger one.
      KeyEntry firstLater = writeCell(cache, "later0", FakeState.plain(), 100L);
      for (int i = 1; !hotKe.evicted; i++) {
        assertTrue("The unused large cell was never evicted", i < 100);
        assertFalse(firstLater.evicted);
        writeCell(cache, "later" + i, FakeState.plain(), 100L);
      }
      assertTrue(lastCold.evicted);
      assertFalse(firstLater.evicted);
      assertEquals(evictions + 20L, cache.getStats().evictionCount());
    }
  }

  @Test
  public void testSmallProtectionSkipsSmallGroupsOnlyWhileUnderShareAndLargeIsEvictable() {
    // 20% of 10,000 B (2,000 B) of small state is protected. Small keys are 398 B each, large
    // keys 2,198 B.
    TieredWindmillStateCache cache = newCache(10_000L, 256L, 20);
    KeyEntry[] smalls = new KeyEntry[6];
    KeyEntry[] larges = new KeyEntry[6];
    for (int i = 0; i < 4; i++) {
      smalls[i] = writeCell(cache, "s" + i, FakeState.plain(), 200L);
    }
    for (int i = 0; i < 4; i++) {
      assertEquals(0L, cache.getStats().evictionCount());
      larges[i] = writeCell(cache, "l" + i, FakeState.plain(), 2_000L);
    }
    // 1,592 + 4 * 2,198 = 10,384 B. The four small groups are the oldest nodes of all, but they
    // are within the protected share and a large node can be evicted instead: the LRU large one.
    assertTrue(larges[0].evicted);
    for (int i = 0; i < 4; i++) {
      assertFalse(smalls[i].evicted);
    }
    assertEquals(1L, cache.getStats().evictionCount());
    assertEquals(8_186L, cache.getWeight());

    // Two more small groups lift small state to 2,388 B, above its share; everything still fits.
    smalls[4] = writeCell(cache, "s4", FakeState.plain(), 200L);
    smalls[5] = writeCell(cache, "s5", FakeState.plain(), 200L);
    assertEquals(1L, cache.getStats().evictionCount());

    // The next large key brings the total to 11,180 B, 1,180 B too much. Small state is not
    // protected now, so the oldest node goes: s0. That takes small state back to 1,990 B, within
    // its share, so the remainder is taken from the LRU large node (l1) and not from s1.
    larges[4] = writeCell(cache, "l4", FakeState.plain(), 2_000L);
    assertTrue(smalls[0].evicted);
    assertFalse(smalls[1].evicted);
    assertTrue(larges[1].evicted);
    assertFalse(larges[2].evicted);
    assertEquals(3L, cache.getStats().evictionCount());
    assertEquals(8_584L, cache.getWeight());

    // Protection holds only while a large node can be evicted instead. With every large node
    // pinned by a work item in flight, the oldest small groups go although small state is within
    // its share: 10,782 B needs 782 B freed, which takes s1 and s2.
    List<FamilySession> pins = new ArrayList<>();
    for (int i = 2; i <= 4; i++) {
      pins.add(cache.openFamily(cache.forKey(key("l" + i), 1L, 2L), FAM2));
    }
    larges[5] = cache.forKey(key("l5"), 1L, 1L);
    FamilySession writer = cache.openFamily(larges[5], FAM1);
    pins.add(cache.openFamily(larges[5], FAM2));
    writer.put(GLOBAL, tag("c"), FakeState.plain(), 2_000L);
    writer.persist(Long.MAX_VALUE);
    assertTrue(smalls[1].evicted);
    assertTrue(smalls[2].evicted);
    assertFalse(smalls[3].evicted);
    for (int i = 2; i <= 5; i++) {
      assertFalse(larges[i].evicted);
    }
    assertEquals(5L, cache.getStats().evictionCount());
    assertEquals(9_986L, cache.getWeight());

    for (FamilySession pin : pins) {
      pin.persist(Long.MAX_VALUE);
      assertEquals(0, pin.keyEntry.inFlight);
    }
    assertEquals(5L, cache.getStats().evictionCount());
  }

  @Test
  public void testPutAlwaysConsumesReadIndication() {
    // The indication is consumed on every put, so that a read can never be attributed to a later
    // work item: by a cache without capacity ...
    FakeState cell = FakeState.reporting(ReadIndication.READ);
    TieredWindmillStateCache zero = newCache(0L, 256L);
    FamilySession uncached = zero.openFamily(zero.forKey(key("k"), 1L, 1L), FAM1);
    uncached.put(GLOBAL, tag("t"), cell, 10L);
    assertEquals(1, cell.readIndicationsConsumed);
    uncached.persist(Long.MAX_VALUE);

    // ... by a session that is detached because its key was invalidated ...
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    KeyEntry invalidated = writeCell(cache, "gone", FakeState.plain(), 10L);
    cache.invalidate(key("gone"));
    FamilySession detached = cache.openFamily(invalidated, FAM1);
    assertFalse(detached.attached);
    detached.put(GLOBAL, tag("t"), cell, 10L);
    assertEquals(2, cell.readIndicationsConsumed);
    detached.persist(Long.MAX_VALUE);

    // ... and by an attached session for a staged put, a repeated put of the staged cell and a
    // put of an unchanged cached cell alike. Lookups do not consume it.
    FamilySession staged = cache.openFamily(cache.forKey(key("k"), 1L, 1L), FAM1);
    staged.put(GLOBAL, tag("t"), cell, 10L);
    assertEquals(3, cell.readIndicationsConsumed);
    assertSame(cell, staged.get(GLOBAL, tag("t")));
    staged.put(GLOBAL, tag("t"), cell, 20L);
    assertEquals(4, cell.readIndicationsConsumed);
    staged.persist(Long.MAX_VALUE);
    FamilySession unchanged = cache.openFamily(cache.forKey(key("k"), 1L, 2L), FAM1);
    assertSame(cell, unchanged.get(GLOBAL, tag("t")));
    assertEquals(4, cell.readIndicationsConsumed);
    unchanged.put(GLOBAL, tag("t"), cell, 20L);
    assertEquals(5, cell.readIndicationsConsumed);
    unchanged.persist(Long.MAX_VALUE);
    assertEquals(5, cell.readIndicationsConsumed);
  }

  @Test
  public void testGroupReadInLaterWorkItemMovesToProvenTierOfItsSizeClass() {
    // Cells of up to 8 KB are small here, so that one cell can reach every size class. A group
    // holds its cell's weight, the cell's 32 B entry and its window's 164 B plus a one-byte key.
    TieredWindmillStateCache cache = newCache(1_000_000L, 8_192L);
    long[] weights = {314L, 315L, 826L, 827L, 1_850L, 1_851L, 3_898L, 3_899L, 8_192L};
    Tier[] tiers = {
      Tier.SMALL_PROVEN_0, // holds 511 B
      Tier.SMALL_PROVEN_1, // 512 B
      Tier.SMALL_PROVEN_1, // 1,023 B
      Tier.SMALL_PROVEN_2, // 1,024 B
      Tier.SMALL_PROVEN_2, // 2,047 B
      Tier.SMALL_PROVEN_3, // 2,048 B
      Tier.SMALL_PROVEN_3, // 4,095 B
      Tier.SMALL_PROVEN_4, // 4,096 B
      Tier.SMALL_PROVEN_4
    };
    for (int i = 0; i < weights.length; i++) {
      String keyName = String.valueOf((char) ('a' + i));
      FakeState cell = FakeState.reporting(ReadIndication.READ);
      // A read in the work item that caches the group says nothing about it being read again.
      KeyEntry ke = workItem(cache, keyName, 1L, "c", cell, weights[i]);
      SmallCellGroup group = smallGroup(ke);
      assertFalse(group.proven);
      assertEquals(Tier.SMALL_NEW, group.linkedTier);
      // A read in a later work item does. The cell is unchanged, so this is a read-only persist.
      workItem(cache, keyName, 2L, "c", cell, weights[i]);
      assertTrue(group.proven);
      Tier expected = tiers[i];
      assertEquals("weight=" + weights[i], expected, group.linkedTier);
      assertEquals(weights[i] + CELL, group.linkedWeight);
    }
    assertTrue(
        renderHtml(cache).contains("Entries</th><td>smallCells=9 (reReferenced=9), large=0</td>"));

    // The window's overhead includes the key, so a longer key can tip a group into the next class.
    FakeState cell = FakeState.reporting(ReadIndication.READ);
    KeyEntry longerKey = workItem(cache, "ab", 1L, "c", cell, 314L);
    workItem(cache, "ab", 2L, "c", cell, 314L);
    assertEquals(Tier.SMALL_PROVEN_1, smallGroup(longerKey).linkedTier);
  }

  @Test
  public void testGroupReReferenceEvidence() {
    TieredWindmillStateCache cache = newCache(1_000_000L, 8_192L);

    // A read that had to fetch existing contents is evidence at once, in the work item that caches
    // the group.
    KeyEntry fetched =
        writeCell(cache, "fetched", FakeState.reporting(ReadIndication.READ_FETCHED), 100L);
    assertTrue(smallGroup(fetched).proven);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(fetched).linkedTier);

    // Cells that were only written, or that do not track reads, are no evidence however often
    // they are used, whether they change or not.
    for (ReadIndication read :
        new ReadIndication[] {ReadIndication.NOT_READ, ReadIndication.UNTRACKED}) {
      FakeState cell = FakeState.reporting(read);
      String keyName = "k-" + read;
      KeyEntry ke = workItem(cache, keyName, 1L, "c", cell, 100L);
      workItem(cache, keyName, 2L, "c", cell, 100L);
      workItem(cache, keyName, 3L, "c", cell, 120L);
      workItem(cache, keyName, 4L, "c", FakeState.reporting(read), 120L);
      assertFalse(read.toString(), smallGroup(ke).proven);
      assertEquals(read.toString(), Tier.SMALL_NEW, smallGroup(ke).linkedTier);
    }
    // Values that are not WindmillState cannot say either.
    State opaque = () -> {};
    KeyEntry opaqueKe = workItem(cache, "opaque", 1L, "c", opaque, 100L);
    workItem(cache, "opaque", 2L, "c", opaque, 100L);
    workItem(cache, "opaque", 3L, "c", opaque, 120L);
    assertEquals(Tier.SMALL_NEW, smallGroup(opaqueKe).linkedTier);
    // Looking a cell up without using it is not a read of it.
    KeyEntry lookedUp = writeCell(cache, "lookup", FakeState.reporting(ReadIndication.READ), 100L);
    FamilySession lookup = cache.openFamily(cache.forKey(key("lookup"), 1L, 2L), FAM1);
    assertNotNull(lookup.get(GLOBAL, tag("c")));
    lookup.persist(Long.MAX_VALUE);
    assertEquals(Tier.SMALL_NEW, smallGroup(lookedUp).linkedTier);

    // A read of a cell that also changed in the later work item counts (dirty persist).
    FakeState changing = FakeState.reporting(ReadIndication.READ);
    KeyEntry dirty = workItem(cache, "dirty", 1L, "c", changing, 100L);
    assertEquals(Tier.SMALL_NEW, smallGroup(dirty).linkedTier);
    workItem(cache, "dirty", 2L, "c", changing, 150L);
    assertTrue(smallGroup(dirty).proven);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(dirty).linkedTier);
    assertEquals(150L + CELL, smallGroup(dirty).linkedWeight);

    // One cell that was read proves the whole group, and of several puts of a cell in one work
    // item the strongest indication counts.
    FakeState a = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState b = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry pair = cache.forKey(key("pair"), 1L, 1L);
    FamilySession create = cache.openFamily(pair, FAM1);
    create.put(GLOBAL, tag("a"), a, 100L);
    create.put(GLOBAL, tag("b"), b, 100L);
    create.persist(Long.MAX_VALUE);
    FamilySession readOne = cache.openFamily(cache.forKey(key("pair"), 1L, 2L), FAM1);
    a.readIndication = ReadIndication.READ;
    readOne.put(GLOBAL, tag("a"), a, 110L);
    a.readIndication = ReadIndication.NOT_READ;
    readOne.put(GLOBAL, tag("a"), a, 120L);
    readOne.put(GLOBAL, tag("b"), b, 100L);
    readOne.persist(Long.MAX_VALUE);
    SmallCellGroup group = smallGroup(pair);
    assertTrue(group.proven);
    // 220 B of cells, two entries and a 168 B window: 452 B.
    assertEquals(Tier.SMALL_PROVEN_0, group.linkedTier);
    // The same goes for unchanged cells, whichever of them the work item puts last.
    FakeState c = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState d = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry unchangedPair = cache.forKey(key("unchanged"), 1L, 1L);
    FamilySession createUnchanged = cache.openFamily(unchangedPair, FAM1);
    createUnchanged.put(GLOBAL, tag("c"), c, 100L);
    createUnchanged.put(GLOBAL, tag("d"), d, 100L);
    createUnchanged.persist(Long.MAX_VALUE);
    c.readIndication = ReadIndication.READ;
    FamilySession readFirst = cache.openFamily(cache.forKey(key("unchanged"), 1L, 2L), FAM1);
    readFirst.put(GLOBAL, tag("c"), c, 100L);
    readFirst.put(GLOBAL, tag("d"), d, 100L);
    readFirst.persist(Long.MAX_VALUE);
    assertTrue(smallGroup(unchangedPair).proven);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(unchangedPair).linkedTier);

    // Re-reference is remembered while the group stays cached: later work items that only write
    // keep it in a proven tier, and which one follows what the group holds.
    workItem(cache, "pair", 3L, "b", b, 1_000L);
    assertEquals(Tier.SMALL_PROVEN_2, group.linkedTier);
    workItem(cache, "pair", 4L, "b", b, 8_000L);
    assertEquals(Tier.SMALL_PROVEN_4, group.linkedTier);
    workItem(cache, "pair", 5L, "b", b, 400L);
    assertEquals(Tier.SMALL_PROVEN_1, group.linkedTier);
    assertTrue(group.proven);
  }

  @Test
  public void testGroupOfEmptyCellsStaysInSmallNew() {
    TieredWindmillStateCache cache = newCache(1_000_000L, 256L);
    FakeState cell = FakeState.reporting(ReadIndication.READ);
    // A cell that weighs no more than its (5 B) tag holds no value.
    KeyEntry ke = workItem(cache, "k", 1L, "empty", cell, 5L);
    workItem(cache, "k", 2L, "empty", cell, 5L);
    SmallCellGroup group = smallGroup(ke);
    // The group was read again, but caching the fact that state is empty earns no bonus.
    assertTrue(group.proven);
    assertEquals(0, group.nonEmptyCells);
    assertEquals(Tier.SMALL_NEW, group.linkedTier);
    workItem(cache, "k", 3L, "empty", cell, 0L);
    assertEquals(Tier.SMALL_NEW, group.linkedTier);

    // Once a cell holds a value the group takes its proven tier, without having to be read again.
    cell.readIndication = ReadIndication.NOT_READ;
    workItem(cache, "k", 4L, "empty", cell, 6L);
    assertEquals(1, group.nonEmptyCells);
    assertEquals(Tier.SMALL_PROVEN_0, group.linkedTier);
    // And it leaves that tier when the value is cleared again.
    workItem(cache, "k", 5L, "empty", cell, 5L);
    assertEquals(0, group.nonEmptyCells);
    assertEquals(Tier.SMALL_NEW, group.linkedTier);

    // One cell with a value among empty ones is enough.
    workItem(cache, "k", 6L, "full", FakeState.reporting(ReadIndication.NOT_READ), 5L);
    assertEquals(2, group.size);
    assertEquals(1, group.nonEmptyCells);
    assertEquals(Tier.SMALL_PROVEN_0, group.linkedTier);
  }

  @Test
  public void testSmallCellGroupCountsNonEmptyCells() {
    KeyEntry ke = new KeyEntry(key("k"), 1L, 1L, 0L);
    SmallCellGroup group = new SmallCellGroup(new WindowEntry(ke, FAM1, GLOBAL.getCacheKey()));
    FakeState state = FakeState.plain();
    InternedByteString a = tag("aa");
    InternedByteString b = tag("bb");
    InternedByteString c = tag("cc");

    // A cell holds a value if it weighs more than its two-byte tag.
    group.put(a, state, 2L);
    group.put(b, state, 0L);
    assertEquals(0, group.nonEmptyCells);
    group.put(c, state, 3L);
    assertEquals(1, group.nonEmptyCells);

    // Overwrites count transitions only.
    group.put(a, state, 3L);
    assertEquals(2, group.nonEmptyCells);
    group.put(a, state, 10L);
    assertEquals(2, group.nonEmptyCells);
    group.put(a, FakeState.plain(), 10L);
    assertEquals(2, group.nonEmptyCells);
    group.put(c, state, 2L);
    assertEquals(1, group.nonEmptyCells);
    group.put(c, state, 2L);
    assertEquals(1, group.nonEmptyCells);
    group.put(b, state, 1L);
    assertEquals(1, group.nonEmptyCells);

    // Removals give back what the removed cell contributed.
    assertFalse(group.remove(tag("missing")));
    assertEquals(1, group.nonEmptyCells);
    assertTrue(group.remove(b));
    assertEquals(1, group.nonEmptyCells);
    assertTrue(group.remove(a));
    assertEquals(0, group.nonEmptyCells);
    group.put(b, state, 5L);
    assertEquals(1, group.nonEmptyCells);
    assertTrue(group.remove(c));
    assertTrue(group.remove(b));
    assertEquals(0, group.nonEmptyCells);
    assertEquals(0, group.size);
  }

  @Test
  public void testEvictedGroupStartsOverUnlessItsContentsHadToBeFetched() {
    // 2,400 B hold two 298 B groups and one 1,197 B large key, but not a second large key.
    TieredWindmillStateCache cache = newCache(2_400L, 256L);
    FakeState cell1 = FakeState.reporting(ReadIndication.READ);
    FakeState cell2 = FakeState.reporting(ReadIndication.READ);
    KeyEntry g1 = workItem(cache, "g1", 1L, "c", cell1, 100L);
    KeyEntry g2 = workItem(cache, "g2", 1L, "c", cell2, 100L);
    workItem(cache, "g1", 2L, "c", cell1, 100L);
    workItem(cache, "g2", 2L, "c", cell2, 100L);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(g1).linkedTier);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(g2).linkedTier);

    // Budget pressure evicts both groups.
    writeCell(cache, "x", FakeState.plain(), 1_000L);
    writeCell(cache, "y", FakeState.plain(), 1_000L);
    assertTrue(g1.evicted);
    assertTrue(g2.evicted);

    // A group that is cached again by a cell that only read what it had itself written is new.
    KeyEntry g1Again = workItem(cache, "g1", 3L, "c", cell1, 100L);
    assertNotSame(g1, g1Again);
    assertFalse(smallGroup(g1Again).proven);
    assertEquals(Tier.SMALL_NEW, smallGroup(g1Again).linkedTier);

    // A cell that had to fetch its contents back says so, and that is evidence: this is how a
    // group that was evicted too early is recognised when it returns.
    cell2.readIndication = ReadIndication.READ_FETCHED;
    KeyEntry g2Again = workItem(cache, "g2", 3L, "c", cell2, 100L);
    assertNotSame(g2, g2Again);
    assertTrue(smallGroup(g2Again).proven);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(g2Again).linkedTier);
  }

  /**
   * Caches a small group that is used in two work items, then writes large cells on new keys, each
   * of which forces one eviction, and returns how many of them it takes until the group is the node
   * that is evicted.
   */
  private static int largeWritesUntilGroupEvicted(long fixedBonusBytes, ReadIndication secondUse) {
    // 4,500 B hold the 297 B group and one 2,197 B large key, but not two of those.
    TieredWindmillStateCache cache =
        new TieredWindmillStateCache(4_500L, 256L, 0, fixedBonusBytes, 4);
    assertEquals(fixedBonusBytes, cache.currentBonusBytes());
    FakeState cell = FakeState.reporting(ReadIndication.READ);
    KeyEntry group = workItem(cache, "g", 1L, "c", cell, 100L);
    cell.readIndication = secondUse;
    workItem(cache, "g", 2L, "c", cell, 100L);
    writeCell(cache, "l", FakeState.plain(), 2_000L);
    for (int writes = 1; writes <= 200; writes++) {
      writeCell(cache, "p" + writes, FakeState.plain(), 2_000L);
      // Each write evicts one node: the group, or the large cell written just before.
      assertEquals(writes, cache.getStats().evictionCount());
      if (group.evicted) {
        return writes;
      }
    }
    throw new AssertionError("The group was never evicted with bonus " + fixedBonusBytes);
  }

  @Test
  public void testFixedBonusRetainsReReferencedGroupLongerThanYoungerLargeCells() {
    // With no bonus, the group does not outlive the large cell that was used after it: it is the
    // least recently used node when the first eviction is needed.
    assertEquals(1, largeWritesUntilGroupEvicted(0L, ReadIndication.READ));
    // With a bonus, it does: the more recently used large cell goes instead.
    assertTrue(largeWritesUntilGroupEvicted(1_024L, ReadIndication.READ) > 1);

    // How much longer follows from the retention multiplier of the group's size class. When the
    // n-th large cell is written the group was last used n + 1 work items ago and the large cell
    // before it one work item ago, so the group goes as soon as (n + 2) / multiplier exceeds 2.
    int previous = 0;
    for (long bonus : new long[] {0L, 362L, 1_024L, 4_096L, 16_384L}) {
      double[] multipliers = new double[TieredCachePolicy.LIST_COUNT];
      TieredCachePolicy.fillMultipliers(bonus, multipliers);
      double multiplier = multipliers[TieredCachePolicy.smallList(297L, true, false)];
      int expected = 1;
      while ((expected + 2.0) / multiplier <= 2.0) {
        expected++;
      }
      assertEquals(
          "bonus=" + bonus, expected, largeWritesUntilGroupEvicted(bonus, ReadIndication.READ));
      assertTrue(expected >= previous);
      previous = expected;

      // A group that was not read again is not retained any longer, whatever the bonus.
      assertEquals(1, largeWritesUntilGroupEvicted(bonus, ReadIndication.NOT_READ));
      assertEquals(1, largeWritesUntilGroupEvicted(bonus, ReadIndication.UNTRACKED));
    }
    // The biggest bonus above is capped: 32 times longer, not 46.
    assertEquals(63, previous);
  }

  @Test
  public void testFixedBonusPinsTheBonusAndNegativeValueLeavesItToTheTuner() {
    for (long fixed : new long[] {0L, 1L, 4_096L, Long.MAX_VALUE}) {
      TieredWindmillStateCache cache = new TieredWindmillStateCache(10_000L, 256L, 5, fixed, 4);
      assertEquals(fixed, cache.currentBonusBytes());
      String html = renderHtml(cache);
      assertTrue(
          html, html.contains("Small-State Bonus</th><td>fixed bonusBytes=" + fixed + "</td>"));
    }

    // Any negative value selects the online tuner, which starts from plain LRU.
    for (long adaptive : new long[] {-1L, Long.MIN_VALUE}) {
      TieredWindmillStateCache cache = new TieredWindmillStateCache(10_000L, 256L, 5, adaptive, 4);
      assertEquals(0L, cache.currentBonusBytes());
      String html = renderHtml(cache);
      assertTrue(html, html.contains("Small-State Bonus</th><td>adaptive bonusBytes=0 "));
    }

    // There is nothing to tune without a budget, or with one too large to ever be under pressure.
    for (long maxWeight : new long[] {0L, Long.MAX_VALUE}) {
      TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 5, -1L, 4);
      assertEquals(0L, cache.currentBonusBytes());
      String html = renderHtml(cache);
      assertTrue(
          html, html.contains("Small-State Bonus</th><td>adaptive disabled (bonusBytes=0)</td>"));
    }
  }

  /** Returns the number that follows {@code name=} in the cache's summary. */
  private static long summaryStat(TieredWindmillStateCache cache, String name) {
    Matcher matcher = Pattern.compile("[ >]" + name + "=(\\d+)").matcher(renderHtml(cache));
    assertTrue(name, matcher.find());
    return Long.parseLong(matcher.group(1));
  }

  @Test
  public void testAdaptiveBonusModeReportsLargeCellTrafficToTuner() {
    long maxWeight = 100_000L;
    // Cells of at least one sample unit are always sampled by the tuner and counted unscaled, so
    // that its plain-LRU shadow evicts exactly what this cache evicts.
    long cellWeight = Math.max(new TieredCacheBonusTuner(maxWeight, 0L).sampleUnit(), 1_000L);
    // What a large cell on a one-byte key holds, its window's overhead included.
    long held = cellWeight + CELL + WINDOW + 1L;
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    assertEquals(0L, summaryStat(cache, "sampledWorkItems"));
    assertEquals(0L, summaryStat(cache, "shadow0Rounds"));

    // A cell whose contents had to be fetched is a fetch round whatever the bonus would have been;
    // a cell that was only written is not.
    KeyEntry first =
        writeCell(cache, "0", FakeState.reporting(ReadIndication.READ_FETCHED), cellWeight);
    assertEquals(1L, summaryStat(cache, "sampledWorkItems"));
    assertEquals(1L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(held, summaryStat(cache, "shadow0Bytes"));
    assertEquals(1L, summaryStat(cache, "shadow0Nodes"));
    KeyEntry second =
        writeCell(cache, "1", FakeState.reporting(ReadIndication.NOT_READ), cellWeight);
    assertEquals(2L, summaryStat(cache, "sampledWorkItems"));
    assertEquals(1L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(2L, summaryStat(cache, "shadow0Nodes"));
    // The tuner also counts the work items in which this cache itself had to fetch, each once the
    // next one begins, for its description.
    assertEquals(1L, summaryStat(cache, "fetchedWorkItems"));

    // Write more large cells, on the one-byte keys '2', '3', ..., until the cache has evicted the
    // first two.
    KeyEntry third =
        writeCell(cache, "2", FakeState.reporting(ReadIndication.NOT_READ), cellWeight);
    for (int i = 3; !second.evicted; i++) {
      assertTrue("The first cells were never evicted", i < 75);
      writeCell(
          cache,
          String.valueOf((char) ('0' + i)),
          FakeState.reporting(ReadIndication.NOT_READ),
          cellWeight);
    }
    assertTrue(first.evicted);
    assertEquals(1L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(1L, summaryStat(cache, "fetchedWorkItems"));

    // Writing an evicted cell again without reading it costs no fetch. Reading it does: the
    // plain-LRU shadow evicted the cell when the cache did.
    writeCell(cache, "1", FakeState.reporting(ReadIndication.NOT_READ), cellWeight);
    assertEquals(1L, summaryStat(cache, "shadow0Rounds"));
    writeCell(cache, "0", FakeState.reporting(ReadIndication.READ_FETCHED), cellWeight);
    assertEquals(2L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(2L * held, summaryStat(cache, "shadow0Bytes"));
    writeCell(cache, "1", FakeState.reporting(ReadIndication.NOT_READ), cellWeight);
    assertEquals(2L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(2L, summaryStat(cache, "fetchedWorkItems"));
    // A cell that does not track reads counts as read when it comes back, which is a fetch round
    // for the plain-LRU shadow. The cache had evicted the cell too, and told the tuner so: the
    // round is not one that the tuner holds against that shadow.
    assertTrue(third.evicted);
    writeCell(cache, "2", FakeState.plain(), cellWeight);
    assertEquals(3L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(0L, summaryStat(cache, "unconfirmedRounds"));
    // None of this is evidence enough to move away from plain LRU.
    assertEquals(0L, cache.currentBonusBytes());
    assertTrue(cache.getWeight() <= maxWeight);
  }

  @Test
  public void testAdaptiveBonusModeSamplesSmallGroupsBySize() {
    long maxWeight = 100_000L;
    // The tuner samples nodes in proportion to their size: a node is followed if it holds more
    // bytes than its window's cut. A tuner with the same budget tells which cut a window has.
    TieredCacheBonusTuner probe = new TieredCacheBonusTuner(maxWeight, 0L);
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    long sampledWorkItems = 0L;
    int unsampledGroups = 0;
    for (int i = 0; i < 100; i++) {
      KeyEntry ke = writeCell(cache, "s" + i, FakeState.reporting(ReadIndication.NOT_READ), 100L);
      WindowEntry we = ke.getWindow(FAM1, GLOBAL.getCacheKey());
      assertNotNull(we);
      // What the group holds: its cell, the cell's entry and its window's overhead.
      long groupHeld = 100L + CELL + ke.keyOverhead();
      assertTrue(groupHeld < probe.sampleUnit());
      if (groupHeld > probe.cutFor(we.hash)) {
        sampledWorkItems++;
      } else {
        unsampledGroups++;
      }
      assertEquals("group " + i, sampledWorkItems, summaryStat(cache, "sampledWorkItems"));
      assertEquals("group " + i, sampledWorkItems, summaryStat(cache, "shadow0Nodes"));
    }
    // Some groups were sampled and most were not.
    assertTrue("sampled=" + sampledWorkItems, sampledWorkItems > 0L);
    assertTrue("unsampled=" + unsampledGroups, unsampledGroups > sampledWorkItems);
    assertEquals(0L, summaryStat(cache, "shadow0Rounds"));
    assertEquals(0L, summaryStat(cache, "fetchedWorkItems"));

    // The work items in which the cache itself had to fetch are counted whether or not the tuner
    // samples the state they fetched, each once the next work item begins.
    int fetchingWorkItems = 20;
    for (int i = 0; i < fetchingWorkItems; i++) {
      writeCell(cache, "f" + i, FakeState.reporting(ReadIndication.READ_FETCHED), 100L);
      assertEquals("group " + i, i, summaryStat(cache, "fetchedWorkItems"));
    }
    for (ReadIndication read :
        new ReadIndication[] {
          ReadIndication.READ, ReadIndication.UNTRACKED, ReadIndication.NOT_READ
        }) {
      writeCell(cache, "n" + read, FakeState.reporting(read), 100L);
      assertEquals(fetchingWorkItems, summaryStat(cache, "fetchedWorkItems"));
    }
  }

  /** A fetched bag page whose encoded size is known, as {@link WindmillStateReader} returns. */
  private static final class WeightedList<T> extends ArrayList<T> implements Weighted {
    private final long weight;

    WeightedList(long weight, List<T> values) {
      super(values);
      this.weight = weight;
    }

    @Override
    public long getWeight() {
      return weight;
    }
  }

  @Test
  public void testWindmillBagReadIndication() {
    InternedByteString bagKey =
        WindmillTagEncodingV1.instance().stateTag(GLOBAL, StateTags.bag("b", StringUtf8Coder.of()));
    WindmillStateReader reader = mock(WindmillStateReader.class);

    // A bag whose contents are known: reads before clear are plain reads, once; reads after clear
    // never needed prior cached contents and report NOT_READ.
    WindmillBag<String> bag = new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), true);
    bag.initializeForWorkItem(reader, () -> null);
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    assertFalse(bag.consumeClearedByUser());
    bag.add("v1");
    bag.readLater();
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    assertEquals(1, Iterables.size(bag.read()));
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    assertFalse(bag.isEmpty().read());
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    // Reading before clear() preserves READ even when cleared later in the same work item.
    assertEquals(1, Iterables.size(bag.read()));
    bag.clear();
    assertTrue(bag.consumeClearedByUser());
    assertFalse(bag.consumeClearedByUser());
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    // Reading after clear() (including isEmpty()) never needed prior state -> NOT_READ.
    bag.add("v2");
    assertEquals(1, Iterables.size(bag.read()));
    assertFalse(bag.isEmpty().read());
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    // Compacting the bag for a combining state is not a read or user clear.
    assertEquals(1, Iterables.size(bag.readForCompaction()));
    bag.clearForCompaction();
    assertFalse(bag.consumeClearedByUser());
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    verifyNoInteractions(reader);

    // A bag whose contents have to be fetched: a read that brings back data says so.
    when(reader.bagFuture(eq(bagKey.byteString()), eq(FAM1), eq(StringUtf8Coder.of())))
        .thenReturn(Futures.immediateFuture(new WeightedList<>(6L, Arrays.asList("abc", "def"))));
    WindmillBag<String> stored =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    stored.initializeForWorkItem(reader, () -> null);
    stored.add("local");
    stored.readLater();
    assertEquals(ReadIndication.NOT_READ, stored.consumeReadIndication());
    assertEquals(3, Iterables.size(stored.read()));
    // Further reads of the now cached contents do not weaken the indication.
    assertFalse(stored.isEmpty().read());
    assertEquals(ReadIndication.READ_FETCHED, stored.consumeReadIndication());
    assertEquals(3, Iterables.size(stored.read()));
    assertEquals(ReadIndication.READ, stored.consumeReadIndication());

    // Read-then-clear on an uncached bag preserves READ_FETCHED.
    WindmillBag<String> flushed =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    flushed.initializeForWorkItem(reader, () -> null);
    assertEquals(2, Iterables.size(flushed.read()));
    flushed.clear();
    assertTrue(flushed.consumeClearedByUser());
    assertEquals(ReadIndication.READ_FETCHED, flushed.consumeReadIndication());

    // Clear-then-read on an uncached bag needs no fetch and reports NOT_READ.
    WindmillBag<String> clearedFirst =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    clearedFirst.initializeForWorkItem(reader, () -> null);
    clearedFirst.clear();
    clearedFirst.add("fresh");
    assertEquals(1, Iterables.size(clearedFirst.read()));
    assertFalse(clearedFirst.isEmpty().read());
    assertEquals(ReadIndication.NOT_READ, clearedFirst.consumeReadIndication());
    assertTrue(clearedFirst.consumeClearedByUser());

    // isEmpty() fetches as well.
    WindmillBag<String> probed =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    probed.initializeForWorkItem(reader, () -> null);
    assertFalse(probed.isEmpty().read());
    assertEquals(ReadIndication.READ_FETCHED, probed.consumeReadIndication());

    // A fetch for compaction is not a read by the user, though the user can still read after it.
    WindmillBag<String> compacted =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    compacted.initializeForWorkItem(reader, () -> null);
    assertEquals(2, Iterables.size(compacted.readForCompaction()));
    assertEquals(ReadIndication.NOT_READ, compacted.consumeReadIndication());
    assertEquals(2, Iterables.size(compacted.read()));
    assertEquals(ReadIndication.READ, compacted.consumeReadIndication());

    // A multi-page fetch (non-Weighted iterable, e.g. PagingIterable) still reports READ_FETCHED.
    when(reader.bagFuture(eq(bagKey.byteString()), eq(FAM1), eq(StringUtf8Coder.of())))
        .thenReturn(Futures.immediateFuture(Collections.singletonList("paged")));
    WindmillBag<String> paged =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    paged.initializeForWorkItem(reader, () -> null);
    assertEquals(1, Iterables.size(paged.read()));
    paged.clear();
    assertEquals(ReadIndication.READ_FETCHED, paged.consumeReadIndication());

    // A fetch that finds the bag empty brought nothing back that a cache could have saved.
    when(reader.bagFuture(eq(bagKey.byteString()), eq(FAM1), eq(StringUtf8Coder.of())))
        .thenReturn(Futures.immediateFuture(new WeightedList<>(0L, Collections.emptyList())));
    WindmillBag<String> empty =
        new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), false);
    empty.initializeForWorkItem(reader, () -> null);
    assertTrue(empty.isEmpty().read());
    assertEquals(ReadIndication.READ, empty.consumeReadIndication());
  }

  @Test
  public void testWindmillValueReadIndication() {
    InternedByteString valueKey =
        WindmillTagEncodingV1.instance()
            .stateTag(GLOBAL, StateTags.value("v", StringUtf8Coder.of()));
    WindmillStateReader reader = mock(WindmillStateReader.class);

    // A value that is known: unmodified reads are plain reads, once; reads after write/clear in
    // the same work item never needed prior cached contents and report NOT_READ.
    WindmillValue<String> value =
        new WindmillValue<>(GLOBAL, valueKey, FAM1, StringUtf8Coder.of(), true);
    value.initializeForWorkItem(reader, () -> null);
    assertEquals(ReadIndication.NOT_READ, value.consumeReadIndication());
    assertNull(value.read());
    assertEquals(ReadIndication.READ, value.consumeReadIndication());
    assertEquals(ReadIndication.NOT_READ, value.consumeReadIndication());
    // Reading before write/clear preserves READ.
    assertNull(value.read());
    value.write("a");
    assertEquals(ReadIndication.READ, value.consumeReadIndication());
    // Reading after write or clear reports NOT_READ.
    value.clear();
    assertNull(value.read());
    value.write("b");
    value.readLater();
    assertEquals("b", value.read());
    assertEquals(ReadIndication.NOT_READ, value.consumeReadIndication());
    verifyNoInteractions(reader);

    // A value that has to be fetched: the read that brings it back says so.
    when(reader.valueFuture(eq(valueKey.byteString()), eq(FAM1), eq(StringUtf8Coder.of())))
        .thenReturn(Futures.immediateFuture("stored"));
    WindmillValue<String> stored =
        new WindmillValue<>(GLOBAL, valueKey, FAM1, StringUtf8Coder.of(), false);
    stored.initializeForWorkItem(reader, () -> null);
    stored.readLater();
    assertEquals(ReadIndication.NOT_READ, stored.consumeReadIndication());
    assertEquals("stored", stored.read());
    // Reading the now known value again does not weaken the indication.
    assertEquals("stored", stored.read());
    assertEquals(ReadIndication.READ_FETCHED, stored.consumeReadIndication());
    assertEquals("stored", stored.read());
    assertEquals(ReadIndication.READ, stored.consumeReadIndication());
    // Reading and then overwriting/clearing preserves READ_FETCHED on an uncached value.
    WindmillValue<String> readThenClear =
        new WindmillValue<>(GLOBAL, valueKey, FAM1, StringUtf8Coder.of(), false);
    readThenClear.initializeForWorkItem(reader, () -> null);
    assertEquals("stored", readThenClear.read());
    readThenClear.clear();
    assertEquals(ReadIndication.READ_FETCHED, readThenClear.consumeReadIndication());

    // A value overwritten or cleared before it is read needs no fetch and reports NOT_READ.
    WindmillValue<String> overwritten =
        new WindmillValue<>(GLOBAL, valueKey, FAM1, StringUtf8Coder.of(), false);
    overwritten.initializeForWorkItem(reader, () -> null);
    overwritten.write("new");
    assertEquals("new", overwritten.read());
    assertEquals(ReadIndication.NOT_READ, overwritten.consumeReadIndication());

    WindmillValue<String> cleared =
        new WindmillValue<>(GLOBAL, valueKey, FAM1, StringUtf8Coder.of(), false);
    cleared.initializeForWorkItem(reader, () -> null);
    cleared.clear();
    assertNull(cleared.read());
    assertEquals(ReadIndication.NOT_READ, cleared.consumeReadIndication());

    // A fetch that finds no value brought nothing back that a cache could have saved.
    when(reader.valueFuture(eq(valueKey.byteString()), eq(FAM1), eq(StringUtf8Coder.of())))
        .thenReturn(Futures.immediateFuture(null));
    WindmillValue<String> absent =
        new WindmillValue<>(GLOBAL, valueKey, FAM1, StringUtf8Coder.of(), false);
    absent.initializeForWorkItem(reader, () -> null);
    assertNull(absent.read());
    assertEquals(ReadIndication.READ, absent.consumeReadIndication());
  }

  @Test
  public void testWindmillCombiningStateReadIndication() throws Exception {
    Coder<int[]> accumCoder =
        Sum.ofIntegers().getAccumulatorCoder(CoderRegistry.createDefault(), VarIntCoder.of());
    StateTag<CombiningState<Integer, int[], Integer>> combTag =
        StateTags.combiningValue("c", accumCoder, Sum.ofIntegers());
    InternedByteString encodedBagTag =
        WindmillTagEncodingV1.instance()
            .stateTag(GLOBAL, StateTags.convertToBagTagInternal(combTag));
    // The Guava backend never consumes read indications, which leaves them for this test to see.
    WindmillStateCache guava = WindmillStateCache.builder().setSizeMb(1).build();
    WindmillComputationKey ck = key("comb");

    // Only added to, on a new key: nothing was read.
    WindmillStateCache.ForKeyAndFamily wi1 =
        guava.forComputation(COMP).forKey(ck, 1L, 1L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs1 =
        combiningState(combTag, accumCoder, wi1, true);
    cs1.add(5);
    cs1.persist(wi1).get();
    WindmillBag<?> bag = (WindmillBag<?>) wi1.get(GLOBAL, encodedBagTag);
    assertNotNull(bag);
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    wi1.persist();

    // Only added to again: persisting compacts the cached accumulators, which reads them, but
    // that is not a read by the user.
    WindmillStateCache.ForKeyAndFamily wi2 =
        guava.forComputation(COMP).forKey(ck, 1L, 2L).forFamily(FAM1);
    assertSame(bag, wi2.get(GLOBAL, encodedBagTag));
    WindmillCombiningState<Integer, int[], Integer> cs2 =
        combiningState(combTag, accumCoder, wi2, false);
    cs2.add(7);
    cs2.persist(wi2).get();
    assertEquals(ReadIndication.NOT_READ, bag.consumeReadIndication());
    wi2.persist();

    // Reads by the user are reported, however the value is asked for, and survive the compaction
    // that follows them.
    WindmillStateCache.ForKeyAndFamily wi3 =
        guava.forComputation(COMP).forKey(ck, 1L, 3L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs3 =
        combiningState(combTag, accumCoder, wi3, false);
    assertEquals(Integer.valueOf(12), cs3.read());
    cs3.add(3);
    cs3.persist(wi3).get();
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    wi3.persist();
    WindmillStateCache.ForKeyAndFamily wi4 =
        guava.forComputation(COMP).forKey(ck, 1L, 4L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs4 =
        combiningState(combTag, accumCoder, wi4, false);
    assertFalse(cs4.isEmpty().read());
    cs4.persist(wi4).get();
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    wi4.persist();
    WindmillStateCache.ForKeyAndFamily wi5 =
        guava.forComputation(COMP).forKey(ck, 1L, 5L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs5 =
        combiningState(combTag, accumCoder, wi5, false);
    assertEquals(15, cs5.getAccum()[0]);
    cs5.persist(wi5).get();
    assertEquals(ReadIndication.READ, bag.consumeReadIndication());
    wi5.persist();

    // Accumulators that are not cached: a forced compaction fetches them, which is still not a
    // read by the user ...
    WindmillStateReader reader = mock(WindmillStateReader.class);
    when(reader.bagFuture(any(), any(), eq(accumCoder)))
        .thenAnswer(
            invocation ->
                Futures.immediateFuture(
                    new WeightedList<>(1L, Collections.singletonList(new int[] {4}))));
    WindmillStateCache.ForKeyAndFamily forced =
        guava.forComputation(COMP).forKey(key("forced"), 1L, 1L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> forcedState =
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            forced,
            false,
            WindmillTagEncodingV1.instance());
    forcedState.initializeForWorkItem(reader, () -> null);
    forcedState.add(2);
    WindmillStateInternals.COMPACT_NOW.set(() -> true);
    try {
      forcedState.persist(forced).get();
    } finally {
      WindmillStateInternals.COMPACT_NOW.remove();
    }
    WindmillBag<?> forcedBag = (WindmillBag<?>) forced.get(GLOBAL, encodedBagTag);
    assertNotNull(forcedBag);
    assertEquals(ReadIndication.NOT_READ, forcedBag.consumeReadIndication());

    // ... whereas a read by the user that has to fetch them is reported as such.
    WindmillStateCache.ForKeyAndFamily fetching =
        guava.forComputation(COMP).forKey(key("fetching"), 1L, 1L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> fetchingState =
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            fetching,
            false,
            WindmillTagEncodingV1.instance());
    fetchingState.initializeForWorkItem(reader, () -> null);
    assertEquals(Integer.valueOf(4), fetchingState.read());
    fetchingState.persist(fetching).get();
    WindmillBag<?> fetchedBag = (WindmillBag<?>) fetching.get(GLOBAL, encodedBagTag);
    assertNotNull(fetchedBag);
    assertEquals(ReadIndication.READ_FETCHED, fetchedBag.consumeReadIndication());
  }

  @Test
  public void testSmallToLargeMigrationDoesNotPromoteSiblingsOrLeakReadAndRetiersEmptyGroup() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("mig");
    FakeState t1 = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState t2 = FakeState.reporting(ReadIndication.NOT_READ);

    // Seed {t1 (100B), t2 (100B)} in an unproven SMALL_NEW group, then advance clock with another
    // key so mig's SmallCellGroup has a strictly older lastTouch.
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession s1 = cache.openFamily(ke, FAM1);
    s1.put(GLOBAL, tag("t1"), t1, 100L);
    s1.put(GLOBAL, tag("t2"), t2, 100L);
    s1.persist(Long.MAX_VALUE);
    SmallCellGroup group = smallGroup(ke);
    long originalTouch = group.lastTouch;
    assertFalse(group.proven);
    assertEquals(Tier.SMALL_NEW, group.linkedTier);

    KeyEntry younger = writeCell(cache, "younger", FakeState.plain(), 100L);
    SmallCellGroup youngerGroup = smallGroup(younger);
    assertTrue(youngerGroup.lastTouch > originalTouch);

    // Touch only t1 via get(), stage an unchanged READ put on t1, then grow t1 into a LargeNode.
    // Untouched sibling t2 must NOT be promoted to MRU or inherit t1's READ / proven flag.
    FamilySession s2 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertSame(t1, s2.get(GLOBAL, tag("t1")));
    t1.readIndication = ReadIndication.READ;
    s2.put(GLOBAL, tag("t1"), t1, 100L);
    t1.readIndication = ReadIndication.READ;
    s2.put(GLOBAL, tag("t1"), t1, 1_000L);
    s2.persist(Long.MAX_VALUE);

    assertEquals(originalTouch, group.lastTouch);
    assertFalse(group.proven);
    assertEquals(Tier.SMALL_NEW, group.linkedTier);
    assertEquals(1, group.size);

    // Now test a proven group where the remaining sibling is an empty (weight=0) cell: migrating
    // the only non-empty cell to LargeNode must demote the all-empty group from SMALL_PROVEN_*
    // back to SMALL_NEW while preserving its original lastTouch (not promoting to MRU).
    WindmillComputationKey ck2 = key("migEmpty");
    FakeState nonempty = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState emptySibling = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry ke2 = cache.forKey(ck2, 1L, 1L);
    FamilySession e1 = cache.openFamily(ke2, FAM1);
    e1.put(GLOBAL, tag("ne"), nonempty, 100L);
    e1.put(GLOBAL, tag("em"), emptySibling, 0L);
    e1.persist(Long.MAX_VALUE);
    // Read nonempty in a second work item to make the group proven.
    FamilySession e2 = cache.openFamily(cache.forKey(ck2, 1L, 2L), FAM1);
    nonempty.readIndication = ReadIndication.READ;
    e2.put(GLOBAL, tag("ne"), nonempty, 100L);
    e2.persist(Long.MAX_VALUE);
    SmallCellGroup emptyGroup = smallGroup(ke2);
    assertTrue(emptyGroup.proven);
    assertEquals(Tier.SMALL_PROVEN_0, emptyGroup.linkedTier);
    long touchBeforeMigration = emptyGroup.lastTouch;

    // Advance logical clock so emptyGroup is older than a newer SMALL_NEW node.
    KeyEntry newerSmall = writeCell(cache, "newerSmall", FakeState.plain(), 100L);
    SmallCellGroup newerGroup = smallGroup(newerSmall);
    assertTrue(newerGroup.lastTouch > touchBeforeMigration);

    // Migrate ne -> LargeNode without touching em.
    FamilySession e3 = cache.openFamily(cache.forKey(ck2, 1L, 3L), FAM1);
    assertSame(nonempty, e3.get(GLOBAL, tag("ne")));
    nonempty.readIndication = ReadIndication.READ;
    e3.put(GLOBAL, tag("ne"), nonempty, 1_000L);
    e3.persist(Long.MAX_VALUE);

    assertEquals(1, emptyGroup.size);
    assertEquals(0, emptyGroup.nonEmptyCells);
    assertEquals(Tier.SMALL_NEW, emptyGroup.linkedTier);
    assertEquals(touchBeforeMigration, emptyGroup.lastTouch);
    // The surviving empty group is older than newerGroup so it sits behind newerGroup (closer to
    // eviction tail), and /cachez no longer counts it as reReferenced.
    assertTrue(renderHtml(cache).contains("reReferenced=0"));
  }

  @Test
  public void testCoalescedSmallGroupAccessPendingReadMergingAndAbandonedSessionSafety() {
    long maxWeight = 100_000L;
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);

    // Unchanged put with READ on an abandoned session (no persist) must leave shared state clean.
    WindmillComputationKey ck2 = key("abandonedClean");
    FakeState cleanCell = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry ke2 = writeCell(cache, "abandonedClean", cleanCell, 100L);
    SmallCellGroup cleanGroup = smallGroup(ke2);
    FamilySession sAbandoned = cache.openFamily(ke2, FAM1);
    cleanCell.readIndication = ReadIndication.READ;
    sAbandoned.put(GLOBAL, tag("c"), cleanCell, 100L);
    // Abandon sAbandoned without calling persist(): cleanGroup must remain unproven.
    assertFalse(cleanGroup.proven);
    // Release pin so ke2 can be tested cleanly by a fresh session with NOT_READ.
    ke2.inFlight = 0;
    cleanCell.readIndication = ReadIndication.NOT_READ;
    FamilySession afterAbandoned = cache.openFamily(cache.forKey(ck2, 1L, 2L), FAM1);
    afterAbandoned.put(GLOBAL, tag("c"), cleanCell, 100L);
    afterAbandoned.persist(Long.MAX_VALUE);
    assertFalse(cleanGroup.proven);
    assertEquals(Tier.SMALL_NEW, cleanGroup.linkedTier);

    // Pending read merging across inline slot, pendingList, and spilled pendingMap (>16 tags):
    // READ_FETCHED followed by NOT_READ for the same tag preserves READ_FETCHED.
    long fetchedBefore = summaryStat(cache, "fetchedWorkItems");
    KeyEntry multiKe = cache.forKey(key("multiTag"), 1L, 1L);
    FamilySession multi = cache.openFamily(multiKe, FAM1);
    for (int i = 0; i < 20; i++) {
      multi.put(
          GLOBAL,
          tag("t" + i),
          FakeState.reporting(i == 0 ? ReadIndication.READ_FETCHED : ReadIndication.NOT_READ),
          20L);
    }
    // Overwrite tag t0 in the spilled pendingMap with NOT_READ: strongest stays READ_FETCHED.
    multi.put(GLOBAL, tag("t0"), FakeState.reporting(ReadIndication.NOT_READ), 20L);
    multi.persist(Long.MAX_VALUE);
    // Advance one work item so fetchedWorkItems reflects the finished work item.
    writeCell(cache, "tick", FakeState.reporting(ReadIndication.NOT_READ), 20L);
    assertEquals(fetchedBefore + 1L, summaryStat(cache, "fetchedWorkItems"));
    // Because READ_FETCHED survived merging, multiKe's small group became proven on creation.
    assertTrue(smallGroup(multiKe).proven);
  }

  @Test
  public void testReadOnlyPersistEvaluatesBonusTunerAndStepsDown() {
    long maxWeight = 500_000L;
    AtomicLong nowNanos = new AtomicLong(1_000_000L);
    TieredWindmillStateCache cache =
        new TieredWindmillStateCache(maxWeight, 1_024L, 0, -1L, 4, nowNanos::get);
    TieredCacheBonusTuner probe = new TieredCacheBonusTuner(maxWeight, 0L);
    long unit = probe.sampleUnit();
    long largeWeight = Math.max(4_000L, 4L * unit);
    long smallWeight = 400L;

    // Pick 16 small-group keys that are sampled by the tuner (cut < smallWeight) and span 16
    // distinct variance buckets so their saving cleanly passes the 3-sigma significance gate.
    int groupCount = 16;
    WindmillComputationKey[] hotKeys = new WindmillComputationKey[groupCount];
    long[] workTokens = new long[groupCount];
    long usedBuckets = 0L;
    int found = 0;
    for (int candidate = 0; found < groupCount && candidate < 20_000; candidate++) {
      WindmillComputationKey gk = key("hot-" + candidate);
      KeyEntry ke = cache.forKey(gk, 1L, 1L);
      long windowHash = TieredCachePolicy.windowHash(ke.keyHash, FAM1, GLOBAL.getCacheKey());
      long bucketBit = 1L << ((int) windowHash & 63);
      if (probe.cutFor(windowHash) < smallWeight && (usedBuckets & bucketBit) == 0L) {
        usedBuckets |= bucketBit;
        hotKeys[found] = gk;
        workTokens[found] = 1L;
        FamilySession s = cache.openFamily(ke, FAM1);
        s.put(GLOBAL, tag("g"), FakeState.reporting(ReadIndication.READ_FETCHED), smallWeight);
        s.persist(Long.MAX_VALUE);
        found++;
      } else {
        cache.invalidate(gk);
      }
    }
    assertEquals(groupCount, found);

    // Phase 1: drive churn traffic (cycling proven small groups + one-shot large cells) until the
    // online tuner adopts a positive bonus.
    int churnSeq = 0;
    for (int interval = 0; interval < 40 && cache.currentBonusBytes() == 0L; interval++) {
      nowNanos.addAndGet(TieredCacheBonusTuner.STEP_INTERVAL_NANOS);
      for (int i = 0; i < 600; i++) {
        int g = i % groupCount;
        WindmillComputationKey gk = hotKeys[g];
        FamilySession sg = cache.openFamily(cache.forKey(gk, 1L, ++workTokens[g]), FAM1);
        FakeState existing = (FakeState) sg.get(GLOBAL, tag("g"));
        if (existing != null) {
          existing.readIndication = ReadIndication.READ;
          sg.put(GLOBAL, tag("g"), existing, smallWeight);
        } else {
          sg.put(GLOBAL, tag("g"), FakeState.reporting(ReadIndication.READ_FETCHED), smallWeight);
        }
        sg.persist(Long.MAX_VALUE);

        writeCell(
            cache,
            "churn-" + churnSeq++,
            FakeState.reporting(ReadIndication.NOT_READ),
            largeWeight);
      }
    }
    assertTrue(
        "Expected positive bonus to be adopted under churn: " + renderHtml(cache),
        cache.currentBonusBytes() > 0L);

    // Phase 2: switch to pure read-only / fixed-size unchanged-weight traffic (taking the
    // promoteTouchedReadOnly path exclusively) on a small hot working set that fits in cache.
    int warmCount = 4;
    long[] warmTokens = new long[warmCount];
    for (int i = 0; i < warmCount; i++) {
      WindmillComputationKey wk = key("warm-" + i);
      FamilySession s = cache.openFamily(cache.forKey(wk, 1L, ++warmTokens[i]), FAM1);
      s.put(GLOBAL, tag("w"), FakeState.reporting(ReadIndication.NOT_READ), unit);
      s.persist(Long.MAX_VALUE);
    }
    for (int interval = 0; interval < 60 && cache.currentBonusBytes() > 0L; interval++) {
      nowNanos.addAndGet(TieredCacheBonusTuner.STEP_INTERVAL_NANOS);
      for (int i = 0; i < 600; i++) {
        int w = i % warmCount;
        WindmillComputationKey wk = key("warm-" + w);
        FamilySession s = cache.openFamily(cache.forKey(wk, 1L, ++warmTokens[w]), FAM1);
        FakeState state = (FakeState) s.get(GLOBAL, tag("w"));
        assertNotNull(state);
        state.readIndication = ReadIndication.READ;
        // Same state instance + same weight -> unchanged fast path -> promoteTouchedReadOnly().
        s.put(GLOBAL, tag("w"), state, unit);
        s.persist(Long.MAX_VALUE);
      }
    }
    assertEquals(
        "Read-only traffic should evaluate tuner and step back to plain LRU: " + renderHtml(cache),
        0L,
        cache.currentBonusBytes());
  }

  @Test
  public void testGetOnlySessionOnShadowEvictedSmallAndLargeNodes() {
    long maxWeight = 120_000L;
    TieredCacheBonusTuner probe = new TieredCacheBonusTuner(maxWeight, 0L);
    long unit = probe.sampleUnit();
    // Use smallProtectPercent=50 so the real cache retains the small group while shadows (or
    // large-cell churn in the shadow) can be tested; even more directly, pin a key so real cache
    // holds a live node while churn evicts it from shadow0.
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);

    // 1. Pinned LargeNode: churn evicts it in shadow0 (ghost) while real cache still holds it.
    // A get()-only session reports UNTRACKED for the LargeNode, counting the ghost miss instead
    // of silently resurrecting it as NOT_READ with 0 misses.
    WindmillComputationKey lk = key("pinnedMap");
    KeyEntry lke = cache.forKey(lk, 1L, 1L);
    FamilySession pinL = cache.openFamily(lke, FAM2);
    FamilySession seedL = cache.openFamily(lke, FAM1);
    seedL.put(GLOBAL, tag("m"), FakeState.plain(), unit);
    seedL.persist(Long.MAX_VALUE);
    for (int i = 0; i < 50; i++) {
      writeCell(cache, "churnL-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    assertFalse(lke.evicted);
    long roundsBefore = summaryStat(cache, "shadow0Rounds");
    FamilySession getOnlyL = cache.openFamily(lke, FAM1);
    assertNotNull(getOnlyL.get(GLOBAL, tag("m")));
    getOnlyL.persist(Long.MAX_VALUE);
    assertEquals(roundsBefore + 1L, summaryStat(cache, "shadow0Rounds"));
    pinL.persist(Long.MAX_VALUE);

    // 2. Pinned sampled SmallCellGroup: churn evicts it in shadow0 (ghost) while real cache holds
    // it. A get()-only session calls touchLiveGroup, which must NOT resurrect the shadow0 ghost;
    // a subsequent READ still observes the shadow0 ghost miss.
    WindmillComputationKey sk = null;
    KeyEntry ske = null;
    for (int c = 0; c < 10_000; c++) {
      WindmillComputationKey cand = key("pinnedSmall-" + c);
      KeyEntry candKe = cache.forKey(cand, 1L, 1L);
      long wh = TieredCachePolicy.windowHash(candKe.keyHash, FAM1, GLOBAL.getCacheKey());
      if (probe.cutFor(wh) < 100L) {
        sk = cand;
        ske = candKe;
        break;
      }
      cache.invalidate(cand);
    }
    assertNotNull(sk);
    assertNotNull(ske);
    FakeState smallState = FakeState.reporting(ReadIndication.NOT_READ);
    FamilySession pinS = cache.openFamily(ske, FAM2);
    FamilySession seedS = cache.openFamily(ske, FAM1);
    seedS.put(GLOBAL, tag("s"), smallState, 100L);
    seedS.persist(Long.MAX_VALUE);
    for (int i = 0; i < 50; i++) {
      writeCell(cache, "churnS-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    assertFalse(ske.evicted);
    long smallRoundsBefore = summaryStat(cache, "shadow0Rounds");
    FamilySession getOnlyS = cache.openFamily(ske, FAM1);
    assertSame(smallState, getOnlyS.get(GLOBAL, tag("s")));
    getOnlyS.persist(Long.MAX_VALUE);
    assertEquals(smallRoundsBefore, summaryStat(cache, "shadow0Rounds"));
    // If getOnlyS had resurrected the shadow0 ghost, this READ would see 0 rounds instead of >0.
    FamilySession readS = cache.openFamily(ske, FAM1);
    smallState.readIndication = ReadIndication.READ;
    readS.put(GLOBAL, tag("s"), smallState, 100L);
    readS.persist(Long.MAX_VALUE);
    assertTrue(summaryStat(cache, "shadow0Rounds") > smallRoundsBefore);
    pinS.persist(Long.MAX_VALUE);
  }

  @Test
  public void testAdaptiveCacheClearAddBagAndInvalidationSyncTuner() throws Exception {
    long maxWeight = 120_000L;
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    long unit = new TieredCacheBonusTuner(maxWeight, 0L).sampleUnit();
    InternedByteString bagTag =
        WindmillTagEncodingV1.instance().stateTag(GLOBAL, StateTags.bag("b", StringUtf8Coder.of()));
    WindmillStateReader reader = mock(WindmillStateReader.class);
    when(reader.bagFuture(any(), any(), any()))
        .thenReturn(Futures.immediateFuture(new WeightedList<>(0L, Collections.emptyList())));

    // 1. User bag.clear() + add() on a large bag is NOT appendOnly: even if a shadow had evicted
    // the bag, clear()+add() brings it back live in shadows so a subsequent read is not a miss.
    WindmillComputationKey bk = key("bagKey");
    WindmillBag<String> bag = new WindmillBag<>(GLOBAL, bagTag, FAM1, StringUtf8Coder.of(), true);
    bag.initializeForWorkItem(reader, () -> null);
    bag.add("init");
    KeyEntry bke = cache.forKey(bk, 1L, 1L);
    FamilySession s1 = cache.openFamily(bke, FAM1);
    s1.put(GLOBAL, bagTag, bag, unit);
    s1.persist(Long.MAX_VALUE);
    // Evict bagKey from both cache and shadows by churning other keys.
    for (int i = 0; !bke.evicted && i < 60; i++) {
      writeCell(cache, "pad-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    assertTrue(bke.evicted);
    // Re-create via user clear() + add() without reading (clearedByUser == true -> !appendOnly).
    WindmillBag<String> overwritten =
        new WindmillBag<>(GLOBAL, bagTag, FAM1, StringUtf8Coder.of(), false);
    overwritten.initializeForWorkItem(reader, () -> null);
    overwritten.clear();
    overwritten.add("fresh");
    assertEquals(ReadIndication.NOT_READ, overwritten.consumeReadIndication());
    // Re-trigger clear so consumeClearedByUser() is true at put() time.
    overwritten.clear();
    overwritten.add("fresh2");
    FamilySession s2 = cache.openFamily(cache.forKey(bk, 1L, 2L), FAM1);
    s2.put(GLOBAL, bagTag, overwritten, unit);
    s2.persist(Long.MAX_VALUE);
    // Now read overwritten: must be a shadow hit (0 rounds), NOT a phantom appendOnly ghost miss.
    overwritten.read();
    FamilySession s3 = cache.openFamily(cache.forKey(bk, 1L, 3L), FAM1);
    s3.put(GLOBAL, bagTag, overwritten, unit);
    s3.persist(Long.MAX_VALUE);
    assertEquals(0L, summaryStat(cache, "shadow0Rounds"));

    // 2. invalidate() drops shadow nodes immediately so shadows do not retain stale entries.
    long nodesBefore = summaryStat(cache, "shadow0Nodes");
    cache.invalidate(bk);
    assertEquals(nodesBefore - 1L, summaryStat(cache, "shadow0Nodes"));
  }

  @Test
  public void testEvictOneClearsAccountedOverheadOfConcurrentlyInvalidatedKey() {
    TieredWindmillStateCache cache = newCache(2_500L, 256L);
    KeyEntry dead = writeCell(cache, "dead", FakeState.plain(), 1_000L);
    KeyEntry alive = writeCell(cache, "alive", FakeState.plain(), 800L);
    assertTrue(dead.accountedKeyOverhead() > 0L);

    // Simulate a concurrent invalidate() that marked dead.invalidated = true and is waiting on
    // evictionLock while another thread pushes weight over maxWeight.
    dead.invalidated = true;
    KeyEntry newcomer = writeCell(cache, "newcomer", FakeState.plain(), 1_000L);

    // Eviction scans dead, zeros its accountedKeyOverhead, and unlinks its node without
    // spuriously evicting alive.
    assertEquals(0L, dead.accountedKeyOverhead());
    assertFalse(alive.evicted);
    assertFalse(newcomer.evicted);
    assertTrue(cache.getWeight() <= 2_500L);

    cache.invalidate(key("dead"));
    cache.invalidate(key("alive"));
    cache.invalidate(key("newcomer"));
    assertEquals(0L, cache.getWeight());
  }

  @Test
  public void testLargeDemotionPreservesSiblingSmallReadAndRepeatedPutReconciliation() {
    // 1. Canonical window firing: cached LargeNode tagL is read & cleared to small in the SAME
    // work item that reads a co-located SmallCellGroup sibling tagS (whose shadow0 node is an
    // evicted ghost while tagL is still live in shadow0). Demoting tagL (wasLarge=true) must NOT
    // suppress tagS's real shadow0 miss.
    long maxWeight = 120_000L;
    TieredCacheBonusTuner probe = new TieredCacheBonusTuner(maxWeight, 0L);
    long unit = probe.sampleUnit();
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    WindmillComputationKey ck = null;
    KeyEntry ke = null;
    for (int c = 0; c < 10_000; c++) {
      WindmillComputationKey cand = key("demoteSib-" + c);
      KeyEntry candKe = cache.forKey(cand, 1L, 1L);
      long wh = TieredCachePolicy.windowHash(candKe.keyHash, FAM1, GLOBAL.getCacheKey());
      if (probe.cutFor(wh) < 100L) {
        ck = cand;
        ke = candKe;
        break;
      }
      cache.invalidate(cand);
    }
    assertNotNull(ck);
    assertNotNull(ke);
    FakeState tagS = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState tagL = FakeState.reporting(ReadIndication.NOT_READ);
    // Pin ke while churning so group(tagS) becomes a shadow0 ghost, then add fresh tagL (live in
    // both real cache and shadow0).
    FamilySession pin = cache.openFamily(ke, FAM2);
    FamilySession seedS = cache.openFamily(ke, FAM1);
    seedS.put(GLOBAL, tag("tagS"), tagS, 100L);
    seedS.persist(Long.MAX_VALUE);
    for (int i = 0; i < 50; i++) {
      writeCell(cache, "churnD-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    FamilySession seedL = cache.openFamily(ke, FAM1);
    seedL.put(GLOBAL, tag("tagL"), tagL, unit);
    seedL.persist(Long.MAX_VALUE);

    long roundsBefore = summaryStat(cache, "shadow0Rounds");
    FamilySession fire = cache.openFamily(ke, FAM1);
    tagS.readIndication = ReadIndication.READ;
    fire.put(GLOBAL, tag("tagS"), tagS, 100L);
    tagL.readIndication = ReadIndication.READ;
    fire.put(GLOBAL, tag("tagL"), tagL, 10L);
    fire.persist(Long.MAX_VALUE);
    assertTrue(
        "Demoting cached LargeNode must not suppress sibling small READ in shadow0",
        summaryStat(cache, "shadow0Rounds") > roundsBefore);
    assertTrue(smallGroup(ke).proven);
    pin.persist(Long.MAX_VALUE);

    // 2. Repeated put() after unchanged fast path reconciles READ without leaking onto siblings:
    // group holds {t1, t2} (unproven); session calls get(t2), unchanged put(t1, 100, READ), then
    // dirty put(t1, 1000, NOT_READ) migrating t1 -> LargeNode. Untouched/get-only t2 must NOT
    // inherit t1's READ or become proven.
    TieredWindmillStateCache c2 = newCache(100_000L, 256L);
    WindmillComputationKey k2 = key("reconcile");
    FakeState t1 = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState t2 = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry ke2 = c2.forKey(k2, 1L, 1L);
    FamilySession init2 = c2.openFamily(ke2, FAM1);
    init2.put(GLOBAL, tag("t1"), t1, 100L);
    init2.put(GLOBAL, tag("t2"), t2, 100L);
    init2.persist(Long.MAX_VALUE);
    assertFalse(smallGroup(ke2).proven);

    FamilySession mig = c2.openFamily(c2.forKey(k2, 1L, 2L), FAM1);
    assertSame(t2, mig.get(GLOBAL, tag("t2")));
    t1.readIndication = ReadIndication.READ;
    mig.put(GLOBAL, tag("t1"), t1, 100L); // unchanged fast path consumes READ
    // Second put on t1 grows to LargeNode with NOT_READ (already consumed).
    mig.put(GLOBAL, tag("t1"), t1, 1_000L);
    mig.persist(Long.MAX_VALUE);
    assertFalse(
        "t1's unchanged-fast-path READ must not leak onto sibling t2", smallGroup(ke2).proven);

    // 3. Deferred removeSmallCellLocked: pending0 migrates t2 -> LargeNode (temporarily dropping
    // group weight below cutFor), while pending1 adds t3 (restoring weight above cutFor). The
    // shadow node must NOT be prematurely dropped on the transient weight.
    TieredWindmillStateCache c3 = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    WindmillComputationKey k3 = null;
    KeyEntry ke3 = null;
    long cut3 = 0L;
    for (int c = 0; c < 10_000; c++) {
      WindmillComputationKey cand = key("deferShrink-" + c);
      KeyEntry candKe = c3.forKey(cand, 1L, 1L);
      long wh = TieredCachePolicy.windowHash(candKe.keyHash, FAM1, GLOBAL.getCacheKey());
      long cut = probe.cutFor(wh);
      // Group overhead is ~200B; pick a cut between 350B and 450B so {t1(50B)} is below cut while
      // {t1(50B), t2(250B)} and {t1(50B), t3(250B)} are above cut.
      if (cut >= 350L && cut <= 450L) {
        k3 = cand;
        ke3 = candKe;
        cut3 = cut;
        break;
      }
      c3.invalidate(cand);
    }
    assertNotNull(k3);
    assertNotNull(ke3);
    assertTrue(cut3 > 0L);
    FamilySession s3a = c3.openFamily(ke3, FAM1);
    s3a.put(GLOBAL, tag("t1"), FakeState.reporting(ReadIndication.READ_FETCHED), 50L);
    s3a.put(GLOBAL, tag("t2"), FakeState.reporting(ReadIndication.NOT_READ), 250L);
    s3a.persist(Long.MAX_VALUE);
    long nodesBefore = summaryStat(c3, "shadow0Nodes");
    FamilySession s3b = c3.openFamily(c3.forKey(k3, 1L, 2L), FAM1);
    s3b.put(GLOBAL, tag("t2"), FakeState.reporting(ReadIndication.NOT_READ), 1_000L);
    s3b.put(GLOBAL, tag("t3"), FakeState.reporting(ReadIndication.NOT_READ), 250L);
    s3b.persist(Long.MAX_VALUE);
    // Both the surviving SmallCellGroup AND the new LargeNode(t2) are tracked in shadow0.
    assertTrue(summaryStat(c3, "shadow0Nodes") >= nodesBefore + 1L);
  }

  @Test
  public void testKeyOverheadSplitMultiTagReconciliationAndLargeOnlyWindowOverhead() {
    // 1. Per-window key overhead is split between smallKeyOverheadWeight (smallWindowCount) and
    // largeKeyOverheadWeight (large-only windows), so many large-only windows on a key with one
    // small window do not prematurely disable small-state protection.
    TieredWindmillStateCache c1 = newCache(20_000L, 256L, 5); // smallProtectBytes = 1,000 B
    WindmillComputationKey mk = key("multiWin");
    KeyEntry mke = c1.forKey(mk, 1L, 1L);
    FamilySession sm = c1.openFamily(mke, FAM1);
    // 1 small window (~232 B + 174 B overhead = 406 B <= 1,000 B protected share).
    sm.put(GLOBAL, tag("meta"), FakeState.plain(), 200L);
    // 15 large-only windows (15 * 174 B = 2,610 B overhead, which would blow past 1,000 B if
    // charged to smallKeyOverheadWeight).
    for (int i = 0; i < 15; i++) {
      sm.put(windowNs(i * 10L, (i + 1) * 10L), tag("buf"), FakeState.plain(), 600L);
    }
    sm.persist(Long.MAX_VALUE);
    long perWin = mke.keyOverhead();
    assertEquals(perWin, mke.accountedSmallOverhead);
    assertEquals(15L * perWin, mke.accountedLargeOverhead);
    // Push enough large traffic to trigger eviction: small GLOBAL window stays protected (evicts
    // older large windows first, not the small window).
    for (int i = 0; i < 6; i++) {
      writeCell(c1, "push-" + i, FakeState.plain(), 2_000L);
    }
    FamilySession checkSmall = c1.openFamily(c1.forKey(mk, 1L, 2L), FAM1);
    assertNotNull(checkSmall.get(GLOBAL, tag("meta")));
    checkSmall.persist(Long.MAX_VALUE);

    // 2. Multi-tag unchanged put() reconciliation on a SmallCellGroup:
    // tagA unchanged READ + tagB unchanged NOT_READ + modifying tagA -> LargeNode (NOT_READ).
    // tagA keeps its READ on the new LargeNode while tagB's remaining group stays unproven.
    TieredWindmillStateCache c2 = newCache(100_000L, 256L);
    WindmillComputationKey k2 = key("multiUnchanged");
    FakeState stateA = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState stateB = FakeState.reporting(ReadIndication.NOT_READ);
    KeyEntry ke2 = c2.forKey(k2, 1L, 1L);
    FamilySession s2a = c2.openFamily(ke2, FAM1);
    s2a.put(GLOBAL, tag("tagA"), stateA, 50L);
    s2a.put(GLOBAL, tag("tagB"), stateB, 50L);
    s2a.persist(Long.MAX_VALUE);
    assertFalse(smallGroup(ke2).proven);

    FamilySession s2b = c2.openFamily(c2.forKey(k2, 1L, 2L), FAM1);
    stateA.readIndication = ReadIndication.READ;
    s2b.put(GLOBAL, tag("tagA"), stateA, 50L); // unchanged fast path #1 (READ)
    stateB.readIndication = ReadIndication.NOT_READ;
    s2b.put(GLOBAL, tag("tagB"), stateB, 50L); // unchanged fast path #2 (NOT_READ) -> multi-tag
    // Modifying put on tagA (weight 5000, NOT_READ) must reconcile tagA's READ out of group.
    stateA.readIndication = ReadIndication.NOT_READ;
    s2b.put(GLOBAL, tag("tagA"), stateA, 5_000L);
    s2b.persist(Long.MAX_VALUE);
    assertFalse("tagA's reconciled READ must not remain on tagB's group", smallGroup(ke2).proven);

    // 3. Large-only window with 2 large cells splits window keyOverhead() across largeCells.size().
    long maxWeight = 120_000L;
    long unit = new TieredCacheBonusTuner(maxWeight, 0L).sampleUnit();
    TieredWindmillStateCache c3 = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    WindmillComputationKey k3 = key("twoLarge");
    KeyEntry ke3 = c3.forKey(k3, 1L, 1L);
    FamilySession s3 = c3.openFamily(ke3, FAM1);
    s3.put(GLOBAL, tag("l1"), FakeState.reporting(ReadIndication.NOT_READ), unit);
    s3.put(GLOBAL, tag("l2"), FakeState.reporting(ReadIndication.READ_FETCHED), unit);
    s3.persist(Long.MAX_VALUE);
    // l2 was inserted when largeCells.size() == 2, so its held bytes charge keyOverhead() / 2.
    long expectedL2Held = unit + CELL + ke3.keyOverhead() / 2L;
    assertEquals(expectedL2Held, summaryStat(c3, "shadow0Bytes"));
  }

  private static WindmillStateCache.ForKeyAndFamily forwardPutsTo(
      FamilySession session, long overrideWeight) {
    WindmillStateCache.ForKeyAndFamily mockCache = mock(WindmillStateCache.ForKeyAndFamily.class);
    doAnswer(
            inv -> {
              session.put(
                  inv.getArgument(0),
                  inv.getArgument(1),
                  inv.getArgument(2),
                  overrideWeight >= 0L ? overrideWeight : inv.getArgument(3));
              return null;
            })
        .when(mockCache)
        .put(any(), any(), any(), anyLong());
    return mockCache;
  }

  @Test
  public void testSmallBagAndCombiningAppendOnlyPreservesShadowGhostUntilRead() throws IOException {
    long maxWeight = 120_000L;
    TieredCacheBonusTuner probe = new TieredCacheBonusTuner(maxWeight, 0L);
    long unit = probe.sampleUnit();
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 4_096L, 0, -1L, 4);
    WindmillStateReader reader = mock(WindmillStateReader.class);
    InternedByteString bagTag =
        WindmillTagEncodingV1.instance().stateTag(GLOBAL, StateTags.bag("b", StringUtf8Coder.of()));

    // Find 3 keys whose GLOBAL windows are guaranteed sampled even at small weights (cut < 100B).
    WindmillComputationKey[] keys = new WindmillComputationKey[3];
    KeyEntry[] entries = new KeyEntry[3];
    int found = 0;
    for (int c = 0; found < 3 && c < 20_000; c++) {
      WindmillComputationKey cand = key("smallBag-" + c);
      KeyEntry ke = cache.forKey(cand, 1L, 1L);
      long wh = TieredCachePolicy.windowHash(ke.keyHash, FAM1, GLOBAL.getCacheKey());
      if (probe.cutFor(wh) < 100L) {
        keys[found] = cand;
        entries[found] = ke;
        found++;
      } else {
        cache.invalidate(cand);
      }
    }
    assertEquals(3, found);

    // Pin all 3 keys in the real cache while churning large cells so shadows[0] evicts all 3
    // SmallCellGroups to ghostsInCache while the real cache keeps them live.
    FamilySession[] pins = new FamilySession[3];
    List<WindmillBag<String>> bags = new ArrayList<>(3);
    for (int i = 0; i < 3; i++) {
      pins[i] = cache.openFamily(entries[i], FAM2);
      WindmillBag<String> bag = new WindmillBag<>(GLOBAL, bagTag, FAM1, StringUtf8Coder.of(), true);
      bag.initializeForWorkItem(reader, () -> null);
      bag.add("init");
      bags.add(bag);
      FamilySession seed = cache.openFamily(entries[i], FAM1);
      bag.persistDirectly(forwardPutsTo(seed, 100L));
      seed.persist(Long.MAX_VALUE);
    }
    for (int i = 0; i < 60; i++) {
      writeCell(cache, "sbChurn-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    assertEquals(0L, summaryStat(cache, "shadow0Rounds"));

    // Case A (dirty small put): growing blind append on bags[0] keeps shadow0 node a ghost until
    // read.
    bags.get(0).add("more");
    FamilySession dirtyAppend = cache.openFamily(entries[0], FAM1);
    bags.get(0).persistDirectly(forwardPutsTo(dirtyAppend, 200L));
    dirtyAppend.persist(Long.MAX_VALUE);
    assertEquals(0L, summaryStat(cache, "shadow0Rounds"));

    bags.get(0).read();
    FamilySession readAfterDirty = cache.openFamily(entries[0], FAM1);
    bags.get(0).persistDirectly(forwardPutsTo(readAfterDirty, 200L));
    readAfterDirty.persist(Long.MAX_VALUE);
    long roundsAfterDirty = summaryStat(cache, "shadow0Rounds");
    assertTrue("Dirty appendOnly small bag must keep ghost until read", roundsAfterDirty > 0L);

    // Case B (unchanged fixed-size fast path, e.g. WindmillCombiningState): readForCompaction +
    // clearForCompaction + add + persistDirectly resets cleared=false while keeping
    // clearedByUser=false, so putting with identical weight hits the unchanged fast path with
    // appendOnly=true and keeps the shadow0 node a ghost until read.
    bags.get(1).readForCompaction();
    bags.get(1).clearForCompaction();
    bags.get(1).add("comp");
    FamilySession unchangedAppend = cache.openFamily(entries[1], FAM1);
    bags.get(1).persistDirectly(forwardPutsTo(unchangedAppend, 100L));
    unchangedAppend.persist(Long.MAX_VALUE);
    assertEquals(roundsAfterDirty, summaryStat(cache, "shadow0Rounds"));

    bags.get(1).read();
    FamilySession readAfterUnchanged = cache.openFamily(entries[1], FAM1);
    bags.get(1).persistDirectly(forwardPutsTo(readAfterUnchanged, 100L));
    readAfterUnchanged.persist(Long.MAX_VALUE);
    long roundsAfterUnchanged = summaryStat(cache, "shadow0Rounds");
    assertTrue(
        "Unchanged appendOnly small combining bag must keep ghost until read",
        roundsAfterUnchanged > roundsAfterDirty);

    // Case C (user clear + add): sets clearedByUser=true (clearing appendOnly inside put()) so the
    // ghost resurrects and subsequent read is a shadow0 hit (0 additional rounds).
    bags.get(2).clear();
    bags.get(2).add("over");
    FamilySession userOverwrite = cache.openFamily(entries[2], FAM1);
    bags.get(2).persistDirectly(forwardPutsTo(userOverwrite, 100L));
    userOverwrite.persist(Long.MAX_VALUE);
    bags.get(2).read();
    FamilySession readAfterClear = cache.openFamily(entries[2], FAM1);
    bags.get(2).persistDirectly(forwardPutsTo(readAfterClear, 100L));
    readAfterClear.persist(Long.MAX_VALUE);
    assertEquals(roundsAfterUnchanged, summaryStat(cache, "shadow0Rounds"));

    for (FamilySession pin : pins) {
      pin.persist(Long.MAX_VALUE);
    }
  }

  @Test
  public void testEvictedLargeDemotionWithAsymmetricTrimmedGhostDoesNotLeakReadToSmallGroup() {
    for (boolean readSibling : new boolean[] {false, true}) {
      long maxWeight = 120_000L;
      TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
      TieredCacheBonusTuner tuner = cache.tunerForTesting();
      assertNotNull(tuner);
      long unit = tuner.sampleUnit();
      int topLevel = TieredCacheBonusTuner.BONUS_LEVELS.length - 1;
      int budgetUnits = (int) (maxWeight / unit);

      // Seed half the budget with tiny proven small groups so shadows[topLevel] holds one more
      // live node than shadows[0] (whose live large cells exceed unit by key+cell overhead), giving
      // shadows[0] a slightly tighter ghostsGone cap so shadows[0] trims target's ghost first while
      // shadows[topLevel] still retains it.
      int smallCount = Math.max(2, budgetUnits / 2);
      int seeded = 0;
      for (int i = 0; seeded < smallCount && i < 20_000; i++) {
        WindmillComputationKey cand = key("asymSm-" + readSibling + "-" + i);
        KeyEntry ke = cache.forKey(cand, 1L, 1L);
        long wh = TieredCachePolicy.windowHash(ke.keyHash, FAM1, GLOBAL.getCacheKey());
        if (tuner.cutFor(wh) < 100L) {
          FamilySession s = cache.openFamily(ke, FAM1);
          s.put(GLOBAL, tag("s"), FakeState.reporting(ReadIndication.READ_FETCHED), 50L);
          s.persist(Long.MAX_VALUE);
          seeded++;
        } else {
          cache.invalidate(cand);
        }
      }
      assertEquals(smallCount, seeded);

      // Pick a target key whose GLOBAL window has cut < 100B (so a ~250B SmallCellGroup is sampled
      // with a huge scaleFor multiplier if READ_FETCHED leaked to it).
      WindmillComputationKey target = null;
      long targetHash = 0L;
      for (int c = 0; c < 20_000; c++) {
        WindmillComputationKey cand = key("asymTgt-" + readSibling + "-" + c);
        KeyEntry ke = cache.forKey(cand, 1L, 1L);
        long wh = TieredCachePolicy.windowHash(ke.keyHash, FAM1, GLOBAL.getCacheKey());
        if (tuner.cutFor(wh) < 100L) {
          target = cand;
          targetHash = wh;
          break;
        }
        cache.invalidate(cand);
      }
      assertNotNull(target);

      InternedByteString bigTag = tag("big");
      InternedByteString sibTag = tag("sib");
      KeyEntry initial = writeCell(cache, target, 1L, bigTag, FakeState.plain(), unit);

      // Churn unit-sized large cells until target is evicted from the real cache AND one shadow
      // (shadows[0]) has trimmed target's large ghost while another (shadows[topLevel]) still
      // tracks it.
      int churn = 0;
      while (!initial.evicted || tuner.shadowTracksLarge(0, targetHash, bigTag.hashCode())) {
        assertTrue("shadows[0] never trimmed target large ghost", churn < 600);
        writeCell(
            cache,
            "asymChurn-" + readSibling + "-" + churn,
            FakeState.reporting(ReadIndication.NOT_READ),
            unit);
        churn++;
      }
      assertTrue(
          "Expected shadows[topLevel] to still track target while shadows[0] trimmed its ghost",
          tuner.shadowTracksLarge(topLevel, targetHash, bigTag.hashCode()));

      // Create a fresh unproven SmallCellGroup holding sibling sibTag on target (wasLarge will be
      // false when bigTag is demoted because bigTag was evicted from the real cache).
      FakeState sib = FakeState.reporting(ReadIndication.NOT_READ);
      KeyEntry ke = writeCell(cache, target, 2L, sibTag, sib, 100L);
      assertFalse(smallGroup(ke).proven);

      double rounds0Before = tuner.shadowRounds(0);
      FamilySession demote = cache.openFamily(cache.forKey(target, 1L, 3L), FAM1);
      if (readSibling) {
        sib.readIndication = ReadIndication.READ;
        demote.put(GLOBAL, sibTag, sib, 100L);
      }
      demote.put(GLOBAL, bigTag, FakeState.reporting(ReadIndication.READ_FETCHED), 10L);
      demote.persist(Long.MAX_VALUE);
      if (readSibling) {
        assertTrue(
            "Co-located small sibling READ must still promote the group to proven",
            smallGroup(ke).proven);
      } else {
        assertFalse(
            "Demoted evicted large cell READ_FETCHED must not mark untouched small sibling proven",
            smallGroup(ke).proven);
        // shadows[0] (which trimmed target's ghost) must be charged 1.0 round at the large cell's
        // scale, NOT scaleFor(smallGroupHeld) (~12x).
        assertEquals(1.0, tuner.shadowRounds(0) - rounds0Before, 1e-9);
      }
    }
  }

  @Test
  public void testSmallCellGroupPayloadWeightDoesNotUnderflowAfterSaturation() {
    KeyEntry ke = new KeyEntry(key("sat"), 1L, 1L, 0L);
    SmallCellGroup group = new SmallCellGroup(new WindowEntry(ke, FAM1, GLOBAL.getCacheKey()));
    FakeState s = FakeState.plain();
    InternedByteString t1 = tag("t1");
    InternedByteString t2 = tag("t2");

    // Saturate payloadWeight to Long.MAX_VALUE, overwrite t1 down to 100, then remove t2:
    // recomputing on saturated subtraction prevents undercount/negative payloadWeight.
    group.put(t1, s, Long.MAX_VALUE - 500L);
    group.put(t2, s, 1_000L);
    assertEquals(Long.MAX_VALUE, group.payloadWeight);
    group.put(t1, s, 100L);
    assertEquals(1_100L, group.payloadWeight);
    assertTrue(group.remove(t2));
    assertEquals(100L, group.payloadWeight);

    // Direct removal from saturated state also recomputes exact remaining weight.
    group.put(t2, s, Long.MAX_VALUE - 50L);
    assertEquals(Long.MAX_VALUE, group.payloadWeight);
    assertTrue(group.remove(t2));
    assertEquals(100L, group.payloadWeight);
  }

  @Test
  public void testSmallToLargePromotionAndOversizedDropPreserveSmallGhostReadMiss() {
    long maxWeight = 120_000L;
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    TieredCacheBonusTuner tuner = cache.tunerForTesting();
    assertNotNull(tuner);
    long unit = tuner.sampleUnit();

    // Find 3 sampled keys (cut < 100B).
    WindmillComputationKey[] keys = new WindmillComputationKey[3];
    KeyEntry[] entries = new KeyEntry[3];
    int found = 0;
    for (int c = 0; found < 3 && c < 20_000; c++) {
      WindmillComputationKey cand = key("promGhost-" + c);
      KeyEntry ke = cache.forKey(cand, 1L, 1L);
      long wh = TieredCachePolicy.windowHash(ke.keyHash, FAM1, GLOBAL.getCacheKey());
      if (tuner.cutFor(wh) < 100L) {
        keys[found] = cand;
        entries[found] = ke;
        found++;
      } else {
        cache.invalidate(cand);
      }
    }
    assertEquals(3, found);

    // Pin all 3 keys in the real cache so shadows[0] evicts their SmallCellGroups to ghosts.
    FamilySession[] pins = new FamilySession[3];
    FakeState soleCell = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState migCell = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState sibCell = FakeState.reporting(ReadIndication.NOT_READ);
    FakeState overCell = FakeState.reporting(ReadIndication.NOT_READ);
    for (int i = 0; i < 3; i++) {
      pins[i] = cache.openFamily(entries[i], FAM2);
    }
    FamilySession s0 = cache.openFamily(entries[0], FAM1);
    s0.put(GLOBAL, tag("c"), soleCell, 100L);
    s0.persist(Long.MAX_VALUE);

    FamilySession s1 = cache.openFamily(entries[1], FAM1);
    s1.put(GLOBAL, tag("mig"), migCell, 100L);
    s1.put(GLOBAL, tag("sib"), sibCell, 100L);
    s1.persist(Long.MAX_VALUE);

    FamilySession s2 = cache.openFamily(entries[2], FAM1);
    s2.put(GLOBAL, tag("ov"), overCell, 100L);
    s2.persist(Long.MAX_VALUE);

    for (int i = 0; i < 60; i++) {
      writeCell(cache, "pgChurn-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    assertEquals(0.0, tuner.shadowRounds(0), 1e-9);

    // 1. Sole cell read and promoted to LargeNode: shadows[0] counts the small-group ghost miss.
    double before = tuner.shadowRounds(0);
    soleCell.readIndication = ReadIndication.READ;
    FamilySession p0 = cache.openFamily(entries[0], FAM1);
    p0.put(GLOBAL, tag("c"), soleCell, 1_000L);
    p0.persist(Long.MAX_VALUE);
    assertTrue(
        "Sole small-to-large promotion must count ghost read miss", tuner.shadowRounds(0) > before);

    // 2. Multi-cell group: migCell read and promoted while sibCell stays untouched. shadows[0]
    // counts migCell's ghost miss, while sibCell's group stays unproven in real cache and still a
    // ghost in shadows[0].
    before = tuner.shadowRounds(0);
    migCell.readIndication = ReadIndication.READ;
    FamilySession p1 = cache.openFamily(entries[1], FAM1);
    p1.put(GLOBAL, tag("mig"), migCell, 1_000L);
    p1.persist(Long.MAX_VALUE);
    double afterMig = tuner.shadowRounds(0);
    assertTrue(
        "Surviving-group small-to-large promotion must count ghost read miss", afterMig > before);
    assertFalse("Untouched sibling group must remain unproven", smallGroup(entries[1]).proven);

    // Later reading untouched sibCell still hits the ghost in shadows[0].
    sibCell.readIndication = ReadIndication.READ;
    FamilySession p1Sib = cache.openFamily(entries[1], FAM1);
    p1Sib.put(GLOBAL, tag("sib"), sibCell, 100L);
    p1Sib.persist(Long.MAX_VALUE);
    assertTrue(
        "Untouched sibling must remain a ghost until read", tuner.shadowRounds(0) > afterMig);

    // 3. Small cell read and rejected as oversized: shadows[0] still counts the ghost miss.
    before = tuner.shadowRounds(0);
    overCell.readIndication = ReadIndication.READ;
    FamilySession p2 = cache.openFamily(entries[2], FAM1);
    p2.put(GLOBAL, tag("ov"), overCell, maxWeight + 1_000L);
    p2.persist(Long.MAX_VALUE);
    assertTrue(
        "Oversized drop of read small cell must count ghost read miss",
        tuner.shadowRounds(0) > before);

    for (FamilySession pin : pins) {
      pin.persist(Long.MAX_VALUE);
    }
  }

  @Test
  public void testSiblingLargeWeightsRefreshedInTunerOnWindowCompositionChange() {
    long maxWeight = 120_000L;
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 0, -1L, 4);
    TieredCacheBonusTuner tuner = cache.tunerForTesting();
    assertNotNull(tuner);
    long unit = tuner.sampleUnit();

    // Start with a large-only window holding l1 (held = unit + CELL + keyOverhead).
    WindmillComputationKey ck = key("compRefresh");
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession pin = cache.openFamily(ke, FAM2);
    FakeState l1 = FakeState.reporting(ReadIndication.NOT_READ);
    FamilySession s1 = cache.openFamily(ke, FAM1);
    s1.put(GLOBAL, tag("l1"), l1, unit);
    s1.persist(Long.MAX_VALUE);

    // Add a small cell to the same window: l1's shadow weight must drop keyOverhead() immediately
    // so shadow0 does not double-count keyOverhead() across SmallCellGroup and l1.
    FamilySession s2 = cache.openFamily(ke, FAM1);
    s2.put(GLOBAL, tag("sm"), FakeState.reporting(ReadIndication.NOT_READ), 50L);
    s2.persist(Long.MAX_VALUE);

    // Churn until shadow0 evicts l1 to a ghost (while real cache keeps ke pinned), then read l1:
    // shadow0Bytes must equal unit + CELL (without keyOverhead()).
    for (int i = 0; i < 60; i++) {
      writeCell(cache, "refChurn-" + i, FakeState.reporting(ReadIndication.NOT_READ), unit);
    }
    l1.readIndication = ReadIndication.READ;
    FamilySession s3 = cache.openFamily(ke, FAM1);
    s3.put(GLOBAL, tag("l1"), l1, unit);
    s3.persist(Long.MAX_VALUE);
    assertEquals((double) (unit + CELL), tuner.shadowBytes(0), 1e-6);
    pin.persist(Long.MAX_VALUE);
  }

  @Test
  public void testWindmillMultimapAndWatermarkHoldReadIndication() throws Exception {
    // 1. WindmillMultimap read indication across cached hits, fetches, writes, and clears.
    InternedByteString mmKey =
        WindmillTagEncodingV1.instance()
            .stateTag(GLOBAL, StateTags.multimap("mm", StringUtf8Coder.of(), StringUtf8Coder.of()));
    WindmillStateReader reader = mock(WindmillStateReader.class);
    WindmillMultimap<String, String> mm =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), true);
    mm.initializeForWorkItem(reader, () -> null);

    // Put-only is NOT_READ.
    mm.put("k1", "v1");
    assertEquals(ReadIndication.NOT_READ, mm.consumeReadIndication());
    mm.persistDirectly(mock(WindmillStateCache.ForKeyAndFamily.class));

    // Cached get / containsKey / isEmpty / keys / entries all report READ.
    assertEquals(Collections.singletonList("v1"), Lists.newArrayList(mm.get("k1").read()));
    assertEquals(ReadIndication.READ, mm.consumeReadIndication());
    assertTrue(mm.containsKey("k1").read());
    assertEquals(ReadIndication.READ, mm.consumeReadIndication());
    assertFalse(mm.isEmpty().read());
    assertEquals(ReadIndication.READ, mm.consumeReadIndication());
    assertEquals(Collections.singletonList("k1"), Lists.newArrayList(mm.keys().read()));
    assertEquals(ReadIndication.READ, mm.consumeReadIndication());
    assertEquals(1, Iterables.size(mm.entries().read()));
    assertEquals(ReadIndication.READ, mm.consumeReadIndication());

    // Local remove(k1) followed by get(k1).read() never needed prior contents -> NOT_READ.
    mm.remove("k1");
    assertTrue(Iterables.isEmpty(mm.get("k1").read()));
    assertEquals(ReadIndication.NOT_READ, mm.consumeReadIndication());
    mm.persistDirectly(mock(WindmillStateCache.ForKeyAndFamily.class));

    // User clear() followed by reads -> NOT_READ.
    mm.clear();
    assertTrue(Iterables.isEmpty(mm.keys().read()));
    assertTrue(Iterables.isEmpty(mm.entries().read()));
    assertEquals(ReadIndication.NOT_READ, mm.consumeReadIndication());
    mm.persistDirectly(mock(WindmillStateCache.ForKeyAndFamily.class));

    // Uncached fetch returning non-empty values -> READ_FETCHED.
    when(reader.multimapFetchSingleEntryFuture(any(), eq(mmKey.byteString()), eq(FAM1), any()))
        .thenReturn(
            Futures.immediateFuture(new WeightedList<>(4L, Collections.singletonList("v2"))));
    WindmillMultimap<String, String> uncachedMm =
        new WindmillMultimap<>(
            GLOBAL, mmKey, FAM1, StringUtf8Coder.of(), StringUtf8Coder.of(), false);
    uncachedMm.initializeForWorkItem(reader, () -> null);
    assertEquals(Collections.singletonList("v2"), Lists.newArrayList(uncachedMm.get("k2").read()));
    assertEquals(ReadIndication.READ_FETCHED, uncachedMm.consumeReadIndication());

    // Small WindmillMultimap read across two work items promotes to SMALL_PROVEN in the cache.
    TieredWindmillStateCache cache = newCache(100_000L, 4_096L);
    KeyEntry mmKe = cache.forKey(key("mmProven"), 1L, 1L);
    FamilySession mmS1 = cache.openFamily(mmKe, FAM1);
    mm.put("k3", "v3");
    mm.persistDirectly(forwardPutsTo(mmS1, -1L));
    mmS1.persist(Long.MAX_VALUE);
    assertEquals(Tier.SMALL_NEW, smallGroup(mmKe).linkedTier);

    FamilySession mmS2 = cache.openFamily(cache.forKey(key("mmProven"), 1L, 2L), FAM1);
    assertEquals(Collections.singletonList("v3"), Lists.newArrayList(mm.get("k3").read()));
    mm.persistDirectly(forwardPutsTo(mmS2, -1L));
    mmS2.persist(Long.MAX_VALUE);
    assertTrue(smallGroup(mmKe).proven);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(mmKe).linkedTier);

    // 2. WindmillWatermarkHold read indication across cached hits, fetches, clears, and LATEST.
    InternedByteString holdKey =
        WindmillTagEncodingV1.instance()
            .stateTag(GLOBAL, StateTags.watermarkStateInternal("wh", TimestampCombiner.EARLIEST));
    WindmillWatermarkHold hold =
        new WindmillWatermarkHold(GLOBAL, holdKey, FAM1, TimestampCombiner.EARLIEST, true);
    hold.initializeForWorkItem(reader, () -> null);
    hold.add(new Instant(1000L));
    assertEquals(ReadIndication.NOT_READ, hold.consumeReadIndication());
    KeyEntry whKe = cache.forKey(key("whProven"), 1L, 1L);
    FamilySession whS1 = cache.openFamily(whKe, FAM1);
    hold.persist(forwardPutsTo(whS1, -1L)).get();
    whS1.persist(Long.MAX_VALUE);
    assertEquals(Tier.SMALL_NEW, smallGroup(whKe).linkedTier);

    // Read-only persist on cached hold reports READ and promotes SmallCellGroup to proven.
    assertEquals(new Instant(1000L), hold.read());
    FamilySession whS2 = cache.openFamily(cache.forKey(key("whProven"), 1L, 2L), FAM1);
    hold.persist(forwardPutsTo(whS2, -1L)).get();
    whS2.persist(Long.MAX_VALUE);
    assertTrue(smallGroup(whKe).proven);
    assertEquals(Tier.SMALL_PROVEN_0, smallGroup(whKe).linkedTier);

    // Clear then read reports NOT_READ.
    hold.clear();
    assertNull(hold.read());
    assertEquals(ReadIndication.NOT_READ, hold.consumeReadIndication());

    // Uncached fetch returning a hold reports READ_FETCHED.
    when(reader.watermarkFuture(eq(holdKey.byteString()), eq(FAM1)))
        .thenReturn(Futures.immediateFuture(new Instant(2000L)));
    WindmillWatermarkHold uncachedHold =
        new WindmillWatermarkHold(GLOBAL, holdKey, FAM1, TimestampCombiner.LATEST, false);
    uncachedHold.initializeForWorkItem(reader, () -> null);
    assertEquals(new Instant(2000L), uncachedHold.read());
    assertEquals(ReadIndication.READ_FETCHED, uncachedHold.consumeReadIndication());

    // TimestampCombiner.LATEST add() on uncached hold fetches during persist() -> READ_FETCHED.
    WindmillWatermarkHold latestHold =
        new WindmillWatermarkHold(GLOBAL, holdKey, FAM1, TimestampCombiner.LATEST, false);
    latestHold.initializeForWorkItem(reader, () -> null);
    latestHold.add(new Instant(3000L));
    latestHold.persist(mock(WindmillStateCache.ForKeyAndFamily.class)).get();
    assertEquals(ReadIndication.READ_FETCHED, latestHold.consumeReadIndication());
  }

  private static KeyEntry writeCell(
      TieredWindmillStateCache cache,
      WindmillComputationKey ck,
      long workToken,
      InternedByteString tag,
      State state,
      long weight) {
    KeyEntry ke = cache.forKey(ck, 1L, workToken);
    FamilySession s = cache.openFamily(ke, FAM1);
    s.put(GLOBAL, tag, state, weight);
    s.persist(Long.MAX_VALUE);
    return ke;
  }

  private static void assertLabel(@Nullable State state, String expected) {
    if (state != null) {
      assertEquals(expected, ((FakeState) state).label);
    }
  }
}
