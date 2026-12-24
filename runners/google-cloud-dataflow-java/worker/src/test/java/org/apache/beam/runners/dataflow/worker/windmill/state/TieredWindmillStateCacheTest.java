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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Futures;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.AbstractMap;
import java.util.ArrayList;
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
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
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

  private static final class FakeState extends WindmillState implements State {
    final @Nullable String label;
    boolean readActive = true;
    boolean throwOnIsReadActive;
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

    static FakeState readActive() {
      return new FakeState();
    }

    static FakeState readActive(String label) {
      return new FakeState(label);
    }

    static FakeState writeOnly() {
      FakeState s = new FakeState();
      s.readActive = false;
      return s;
    }

    static FakeState writeOnly(String label) {
      FakeState s = new FakeState(label);
      s.readActive = false;
      return s;
    }

    @Override
    public void clear() {}

    @Override
    Future<Windmill.WorkItemCommitRequest> persist(WindmillStateCache.ForKeyAndFamily cache) {
      return Futures.immediateFuture(Windmill.WorkItemCommitRequest.getDefaultInstance());
    }

    @Override
    boolean isReadActive() {
      if (throwOnIsReadActive) {
        throw new IllegalStateException("isReadActive boom");
      }
      return readActive;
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

  private static TieredWindmillStateCache newCache(long maxWeightBytes, long largeThresholdBytes) {
    return new TieredWindmillStateCache(maxWeightBytes, largeThresholdBytes, 50, 4);
  }

  private static String renderHtml(TieredWindmillStateCache cache) {
    StringWriter sw = new StringWriter();
    cache.appendSummaryHtml(new PrintWriter(sw), Long.MAX_VALUE);
    return sw.toString();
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
      states[i] = FakeState.readActive();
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
    FakeState replacement = FakeState.readActive();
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
      group.put(tag("a"), FakeState.readActive(), 5L);
      group.put(tag("b"), FakeState.readActive(), 5L);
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
      states[i] = FakeState.readActive();
      group.put(tag("t" + i), states[i], 10L);
    }
    assertNull(group.tagIndex);
    assertEquals(
        TieredWindmillStateCache.SMALL_CELL_GROUP_OVERHEAD
            + 32L * TieredWindmillStateCache.SMALL_CELL_SLOT_OVERHEAD
            + 320L,
        group.computedWeight());

    // 33rd tag promotes to auxiliary tagIndex and adds index entry overhead.
    for (int i = 32; i < 40; i++) {
      states[i] = FakeState.readActive();
      group.put(tag("t" + i), states[i], 10L);
    }
    assertNotNull(group.tagIndex);
    assertEquals(40, group.tagIndex.size());
    assertEquals(
        TieredWindmillStateCache.SMALL_CELL_GROUP_OVERHEAD
            + 64L * TieredWindmillStateCache.SMALL_CELL_SLOT_OVERHEAD
            + TieredWindmillStateCache.MULTI_WINDOW_MAP_BASE_OVERHEAD
            + 40L * TieredWindmillStateCache.SMALL_CELL_INDEX_ENTRY_OVERHEAD
            + 400L,
        group.computedWeight());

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
    FakeState updated = FakeState.readActive();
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
    assertEquals(
        TieredWindmillStateCache.SMALL_CELL_GROUP_OVERHEAD
            + 32L * TieredWindmillStateCache.SMALL_CELL_SLOT_OVERHEAD
            + 15L * 10L
            + 25L,
        group.computedWeight());
  }

  @Test
  public void testKeyEntryInlineSingleWindowPromotionDemotionAndTokenUpdates() {
    KeyEntry ke = new KeyEntry(key("k"), 10L, 5L, 0L);
    long baseKeyOverhead = TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 1L;
    assertEquals(baseKeyOverhead, ke.keyOverhead());
    assertEquals(0L, ke.keyAndMapOverhead());
    assertFalse(ke.hasWindows());
    assertEquals(0, ke.windowCount());

    WindowEntry w1 = new WindowEntry(ke, FAM1, GLOBAL.getCacheKey());
    ke.putWindow(w1);
    assertSame(w1, ke.singleWindow);
    assertNull(ke.windows);
    assertEquals(1, ke.windowCount());
    assertEquals(baseKeyOverhead, ke.keyAndMapOverhead());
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
    assertEquals(
        baseKeyOverhead
            + TieredWindmillStateCache.MULTI_WINDOW_MAP_BASE_OVERHEAD
            + 2L * TieredWindmillStateCache.MULTI_WINDOW_ENTRY_OVERHEAD,
        ke.keyAndMapOverhead());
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
    assertEquals(baseKeyOverhead, ke.keyAndMapOverhead());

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
    s1.put(GLOBAL, tag("t"), FakeState.readActive(), 100L);
    s1.persist(Long.MAX_VALUE);
    // Second openFamily on zero-capacity cache also remains detached and leaves keyIndex empty.
    FamilySession s2 = zero.openFamily(ke, FAM2);
    assertFalse(s2.attached);
    s2.put(GLOBAL, tag("t"), FakeState.readActive(), 100L);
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
    FakeState initial = FakeState.readActive("v0");
    FamilySession seed = cache.openFamily(ke, FAM1);
    seed.put(GLOBAL, tag("t"), initial, 50L);
    seed.persist(Long.MAX_VALUE);
    long initialWeight = cache.getWeight();

    // Stage a small -> large transition and a brand new cell; neither mutates shared state before
    // persist().
    FakeState stagedLarge = FakeState.readActive("v1");
    FakeState stagedExtra = FakeState.readActive("v2");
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
    seed.put(GLOBAL, tag("t"), FakeState.readActive(), 100L);
    seed.persist(Long.MAX_VALUE);
    assertEquals(1L, cache.getKeyCount());

    // f1 drops the only cell (oversized) while f2 is open and writes a valid cell.
    KeyEntry k2 = cache.forKey(ck, 1L, 2L);
    FamilySession f1 = cache.openFamily(k2, FAM1);
    FamilySession f2 = cache.openFamily(k2, FAM2);
    f1.put(GLOBAL, tag("t"), FakeState.readActive(), 1_000L);
    f1.persist(500L);
    assertFalse(k2.evicted);
    assertEquals(1, k2.inFlight);

    FakeState saved = FakeState.readActive("saved");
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
    d1.put(GLOBAL, tag("u"), FakeState.readActive(), 1_000L);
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
    FakeState s = FakeState.readActive();

    // Exactly at threshold stays in SmallCellGroup (Tier.SMALL_CELLS).
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession s1 = cache.openFamily(ke, FAM1);
    s1.put(GLOBAL, t, s, threshold);
    s1.persist(Long.MAX_VALUE);
    WindowEntry we = ke.getWindow(FAM1, GLOBAL.getCacheKey());
    assertNotNull(we);
    assertNotNull(we.smallCells);
    assertEquals(Tier.SMALL_CELLS, we.smallCells.linkedTier);
    assertNull(we.largeCells);
    long expectedSmallWeight =
        (TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 2L)
            + TieredWindmillStateCache.SMALL_CELL_GROUP_OVERHEAD
            + 2L * TieredWindmillStateCache.SMALL_CELL_SLOT_OVERHEAD
            + threshold;
    assertEquals(expectedSmallWeight, cache.getWeight());

    // Threshold + 1 promotes from SmallCellGroup to LargeNode (Tier.LARGE_READ).
    FamilySession s2 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    s2.put(GLOBAL, t, s, threshold + 1L);
    s2.persist(Long.MAX_VALUE);
    assertNull(we.smallCells);
    assertNotNull(we.largeCells);
    LargeNode ln = we.largeCells.get(t);
    assertNotNull(ln);
    assertEquals(Tier.LARGE_READ, ln.linkedTier);
    assertEquals(
        (TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 2L)
            + TieredWindmillStateCache.LARGE_CELL_OVERHEAD
            + (threshold + 1L),
        cache.getWeight());

    // Switching isReadActive to false moves the LargeNode to Tier.LARGE_WRITE_ONLY on put+persist
    // (unchanged LargeNode touch path).
    s.readActive = false;
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    s3.put(GLOBAL, t, s, threshold + 1L);
    s3.persist(Long.MAX_VALUE);
    assertEquals(Tier.LARGE_WRITE_ONLY, ln.linkedTier);

    // Flipping back to read-active migrates back to LARGE_READ on read-only persist.
    s.readActive = true;
    FamilySession s4 = cache.openFamily(cache.forKey(ck, 1L, 4L), FAM1);
    assertSame(s, s4.get(GLOBAL, t));
    s4.persist(Long.MAX_VALUE);
    assertEquals(Tier.LARGE_READ, ln.linkedTier);

    // Same migration works on the dirty persist path when an unrelated sibling cell is written.
    s.readActive = false;
    FamilySession s5 = cache.openFamily(cache.forKey(ck, 1L, 5L), FAM1);
    s5.put(GLOBAL, t, s, threshold + 1L);
    s5.persist(Long.MAX_VALUE);
    assertEquals(Tier.LARGE_WRITE_ONLY, ln.linkedTier);

    s.readActive = true;
    FamilySession s6 = cache.openFamily(cache.forKey(ck, 1L, 6L), FAM1);
    assertSame(s, s6.get(GLOBAL, t));
    s6.put(GLOBAL, tag("sibling"), FakeState.readActive(), 10L);
    s6.persist(Long.MAX_VALUE);
    assertEquals(Tier.LARGE_READ, ln.linkedTier);

    // Demoting back to threshold returns to SmallCellGroup.
    FamilySession s7 = cache.openFamily(cache.forKey(ck, 1L, 7L), FAM1);
    s7.put(GLOBAL, t, s, threshold);
    s7.persist(Long.MAX_VALUE);
    assertNotNull(we.smallCells);
    assertNull(we.largeCells);
    assertEquals(expectedSmallWeight + 10L, cache.getWeight());
  }

  @Test
  public void testOversizedEntriesAndDynamicLimitLoweringAndOverflow() {
    TieredWindmillStateCache cache = newCache(2_000L, 256L);
    WindmillComputationKey existingKey = key("keep");
    FamilySession keep = cache.openFamily(cache.forKey(existingKey, 1L, 1L), FAM1);
    keep.put(GLOBAL, tag("k"), FakeState.readActive(), 50L);
    keep.persist(Long.MAX_VALUE);
    long keptWeight = cache.getWeight();

    // Single LargeNode or SmallCellGroup exceeding maxWeight (and Long.MAX_VALUE) is dropped
    // without wiping existing cached keys.
    FamilySession huge = cache.openFamily(cache.forKey(key("huge"), 1L, 1L), FAM1);
    huge.put(GLOBAL, tag("lg"), FakeState.readActive(), 5_000L);
    huge.put(GLOBAL, tag("max"), FakeState.readActive(), Long.MAX_VALUE);
    huge.persist(Long.MAX_VALUE);
    assertEquals(keptWeight, cache.getWeight());
    assertEquals(1L, cache.getKeyCount());
    assertEquals(0L, cache.getStats().evictionCount());

    // SmallCellGroup whose computedWeight exceeds maxWeight - keyOverhead is also dropped without
    // wiping existing cached keys.
    TieredWindmillStateCache tightSmall = newCache(2_000L, 4_000L);
    FamilySession sk = tightSmall.openFamily(tightSmall.forKey(existingKey, 1L, 1L), FAM1);
    sk.put(GLOBAL, tag("k"), FakeState.readActive(), 50L);
    sk.persist(Long.MAX_VALUE);
    long skWeight = tightSmall.getWeight();
    FamilySession bigSmall = tightSmall.openFamily(tightSmall.forKey(key("bs"), 1L, 1L), FAM1);
    bigSmall.put(GLOBAL, tag("s"), FakeState.readActive(), 1_900L);
    bigSmall.persist(Long.MAX_VALUE);
    assertEquals(skWeight, tightSmall.getWeight());
    assertEquals(1L, tightSmall.getKeyCount());

    // Consistent computedWeight() check for LargeNode and SmallCellGroup against maxEntryBytesLimit
    // (including dynamic lowering on read-only/unchanged persist).
    TieredWindmillStateCache limitCache = newCache(100_000L, 256L);
    WindmillComputationKey lk = key("lk");
    FamilySession w1 = limitCache.openFamily(limitCache.forKey(lk, 1L, 1L), FAM1);
    // LargeNode computedWeight = 128 + 300 = 428; SmallCellGroup = 144 + 32 + 100 = 276.
    w1.put(GLOBAL, tag("lg"), FakeState.readActive(), 300L);
    w1.put(GLOBAL, tag("sm"), FakeState.readActive(), 100L);
    w1.persist(Long.MAX_VALUE);

    // Lowering limit to 400 drops only the LargeNode (428 > 400) on read-only persist even though
    // its raw cellWeight (300) is below 400.
    FamilySession r1 = limitCache.openFamily(limitCache.forKey(lk, 1L, 2L), FAM1);
    assertNotNull(r1.get(GLOBAL, tag("lg")));
    assertNotNull(r1.get(GLOBAL, tag("sm")));
    r1.persist(400L);

    FamilySession r2 = limitCache.openFamily(limitCache.forKey(lk, 1L, 3L), FAM1);
    assertNull(r2.get(GLOBAL, tag("lg")));
    assertNotNull(r2.get(GLOBAL, tag("sm")));
    // Lowering limit to 200 drops the untouched-weight SmallCellGroup (276 > 200) and prunes key.
    r2.persist(200L);
    assertEquals(0L, limitCache.getKeyCount());
    assertEquals(0L, limitCache.getWeight());

    // Overwriting an already-cached LargeNode with an oversized value drops it.
    FamilySession w2 = limitCache.openFamily(limitCache.forKey(lk, 1L, 4L), FAM1);
    w2.put(GLOBAL, tag("lg"), FakeState.readActive(), 300L);
    w2.persist(1_000L);
    FamilySession w3 = limitCache.openFamily(limitCache.forKey(lk, 1L, 5L), FAM1);
    w3.put(GLOBAL, tag("lg"), FakeState.readActive(), 950L);
    w3.persist(1_000L);
    assertEquals(0L, limitCache.getKeyCount());
    assertEquals(0L, limitCache.getWeight());
  }

  @Test
  public void testFamilySessionReadYourWritesPromotionAndPostPersistGuard() {
    TieredWindmillStateCache cache = newCache(100_000L, 1_024L);
    WindmillComputationKey ck = key("k");

    FakeState v0 = FakeState.readActive("v0");
    FamilySession seed = cache.openFamily(cache.forKey(ck, 1L, 1L), FAM1);
    assertThrows(IllegalArgumentException.class, () -> seed.put(GLOBAL, tag("neg"), v0, -1L));
    seed.put(GLOBAL, tag("t0"), v0, 10L);
    seed.persist(Long.MAX_VALUE);

    assertThrows(IllegalStateException.class, () -> seed.get(GLOBAL, tag("t0")));
    assertThrows(IllegalStateException.class, () -> seed.put(GLOBAL, tag("t0"), v0, 10L));

    // Put -> overwrite -> revert on slot 0, plus > 16 distinct pending puts to promote pendingMap.
    FamilySession s = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    FakeState v1 = FakeState.readActive("v1");
    s.put(GLOBAL, tag("t0"), v1, 20L);
    assertSame(v1, s.get(GLOBAL, tag("t0")));
    s.put(GLOBAL, tag("t0"), v0, 10L);
    assertSame(v0, s.get(GLOBAL, tag("t0")));

    FakeState[] many = new FakeState[25];
    for (int i = 1; i < many.length; i++) {
      many[i] = FakeState.readActive("m" + i);
      s.put(GLOBAL, tag("t" + i), many[i], 10L + i);
    }
    // Overwrite an entry after pendingMap promotion.
    FakeState updated20 = FakeState.readActive("m20b");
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
    // 50% small floor (2,500 B) keeps small tier under floor so eviction targets LARGE_READ.
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_000L, 256L, 50, 4);
    KeyEntry k1 = cache.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("s"), FakeState.readActive(), 50L);
    s1.put(GLOBAL, tag("l1"), FakeState.readActive(), 1_000L);
    s1.persist(Long.MAX_VALUE);

    KeyEntry k2 = cache.forKey(key("k2"), 1L, 1L);
    FamilySession s2 = cache.openFamily(k2, FAM1);
    s2.put(GLOBAL, tag("l2"), FakeState.readActive(), 1_000L);
    s2.persist(Long.MAX_VALUE);

    // Update only the small cell on k1 without touching l1; l1 must remain LRU behind l2.
    FamilySession update = cache.openFamily(cache.forKey(key("k1"), 1L, 2L), FAM1);
    update.put(GLOBAL, tag("s"), FakeState.readActive(), 60L);
    update.persist(Long.MAX_VALUE);

    FamilySession push = cache.openFamily(cache.forKey(key("k3"), 1L, 1L), FAM1);
    push.put(GLOBAL, tag("l3"), FakeState.readActive(), 2_000L);
    push.persist(Long.MAX_VALUE);

    FamilySession c1 = cache.openFamily(cache.forKey(key("k1"), 1L, 3L), FAM1);
    assertNull(c1.get(GLOBAL, tag("l1")));
    c1.persist(Long.MAX_VALUE);
    assertFalse(k2.evicted);
  }

  @Test
  public void testEvictionPriorityOrderAndLruPromotion() {
    // 50% small floor (2,750 B), 5,500 B total.
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_500L, 256L, 50, 4);

    // 1. Small cell (165 + 144 + 32 + 100 = 441 B).
    FamilySession fs = cache.openFamily(cache.forKey(key("small"), 1L, 1L), FAM1);
    fs.put(GLOBAL, tag("s"), FakeState.readActive(), 100L);
    fs.persist(Long.MAX_VALUE);

    // 2. Two LARGE_READ (r1 older, r2 newer) and two LARGE_WRITE_ONLY (w1 older, w2), 1,190 B each.
    KeyEntry r1Ke = cache.forKey(key("r1"), 1L, 1L);
    FamilySession fr1 = cache.openFamily(r1Ke, FAM1);
    fr1.put(GLOBAL, tag("x"), FakeState.readActive(), 900L);
    fr1.persist(Long.MAX_VALUE);
    KeyEntry r2Ke = cache.forKey(key("r2"), 1L, 1L);
    FamilySession fr2 = cache.openFamily(r2Ke, FAM1);
    fr2.put(GLOBAL, tag("x"), FakeState.readActive(), 900L);
    fr2.persist(Long.MAX_VALUE);
    KeyEntry w1Ke = cache.forKey(key("w1"), 1L, 1L);
    FamilySession fw1 = cache.openFamily(w1Ke, FAM1);
    fw1.put(GLOBAL, tag("x"), FakeState.writeOnly(), 900L);
    fw1.persist(Long.MAX_VALUE);
    KeyEntry w2Ke = cache.forKey(key("w2"), 1L, 1L);
    FamilySession fw2 = cache.openFamily(w2Ke, FAM1);
    fw2.put(GLOBAL, tag("x"), FakeState.writeOnly(), 900L);
    fw2.persist(Long.MAX_VALUE);

    // Touch w1 so w2 becomes the LRU within LARGE_WRITE_ONLY.
    FamilySession touchW1 = cache.openFamily(cache.forKey(key("w1"), 1L, 2L), FAM1);
    assertNotNull(touchW1.get(GLOBAL, tag("x")));
    touchW1.persist(Long.MAX_VALUE);

    // Push 1 (1,000 B cell -> 1,290 B): evicts w2 (LRU LARGE_WRITE_ONLY) first.
    FamilySession push1 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    push1.put(GLOBAL, tag("x"), FakeState.readActive(), 1_000L);
    push1.persist(Long.MAX_VALUE);
    assertTrue(w2Ke.evicted);
    assertFalse(w1Ke.evicted);
    assertFalse(r1Ke.evicted);

    // Push 2 (1,000 B cell -> 1,290 B): evicts remaining LARGE_WRITE_ONLY (w1) before LARGE_READ.
    FamilySession push2 = cache.openFamily(cache.forKey(key("p2"), 1L, 1L), FAM1);
    push2.put(GLOBAL, tag("x"), FakeState.readActive(), 1_000L);
    push2.persist(Long.MAX_VALUE);
    assertTrue(w1Ke.evicted);
    assertFalse(r1Ke.evicted);
    assertFalse(r2Ke.evicted);

    // Push 3 (900 B cell -> 1,190 B): evicts LRU LARGE_READ (r1) before r2 and small.
    FamilySession push3 = cache.openFamily(cache.forKey(key("p3"), 1L, 1L), FAM1);
    push3.put(GLOBAL, tag("x"), FakeState.readActive(), 900L);
    push3.persist(Long.MAX_VALUE);
    assertTrue(r1Ke.evicted);
    assertFalse(r2Ke.evicted);
    FamilySession checkSmall = cache.openFamily(cache.forKey(key("small"), 1L, 2L), FAM1);
    assertNotNull(checkSmall.get(GLOBAL, tag("s")));
    checkSmall.persist(Long.MAX_VALUE);
  }

  @Test
  public void testSmallTierFirstEvictionWhenSmallExceedsFloorAndLargeWithinFairShare() {
    // 20% small floor (1,000 B), 80% large fair share (4,000 B).
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_000L, 256L, 20, 4);
    KeyEntry lgKe = cache.forKey(key("lg"), 1L, 1L);
    FamilySession fl = cache.openFamily(lgKe, FAM1);
    fl.put(GLOBAL, tag("x"), FakeState.readActive(), 500L);
    fl.persist(Long.MAX_VALUE);

    KeyEntry[] smallKeys = new KeyEntry[8];
    for (int i = 0; i < smallKeys.length; i++) {
      smallKeys[i] = cache.forKey(key("s" + i), 1L, 1L);
      FamilySession fs = cache.openFamily(smallKeys[i], FAM1);
      fs.put(GLOBAL, tag("s"), FakeState.readActive(), 200L);
      fs.persist(Long.MAX_VALUE);
    }
    assertFalse(lgKe.evicted);
    assertTrue(smallKeys[0].evicted);
    assertTrue(cache.getWeight() <= 5_000L);
  }

  @Test
  public void testSiblingSmallCellsEvictedTogetherAndLargeEvictedIndependently() {
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_000L, 256L, 50, 4);
    WindmillComputationKey ck = key("k");
    KeyEntry kEntry = cache.forKey(ck, 1L, 1L);
    FamilySession s1 = cache.openFamily(kEntry, FAM1);
    s1.put(GLOBAL, tag("a"), FakeState.readActive(), 50L);
    s1.put(GLOBAL, tag("b"), FakeState.readActive(), 50L);
    s1.put(GLOBAL, tag("big"), FakeState.writeOnly(), 1_800L);
    s1.persist(Long.MAX_VALUE);

    // Insert large entries on other keys to evict k's large cell while preserving k's small group.
    for (int i = 0; i < 3; i++) {
      FamilySession sp = cache.openFamily(cache.forKey(key("lg" + i), 1L, 1L), FAM1);
      sp.put(GLOBAL, tag("big"), FakeState.readActive(), 1_500L);
      sp.persist(Long.MAX_VALUE);
    }
    FamilySession check = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertNull(check.get(GLOBAL, tag("big")));
    assertNotNull(check.get(GLOBAL, tag("a")));
    assertNotNull(check.get(GLOBAL, tag("b")));
    check.persist(Long.MAX_VALUE);

    // Flood with small entries one by one without touching k (so k stays at LRU tail); both
    // siblings must vanish on the exact same eviction because they share one SmallCellGroup node.
    boolean evicted = false;
    for (int i = 0; i < 30; i++) {
      FamilySession ss = cache.openFamily(cache.forKey(key("sm" + i), 1L, 1L), FAM1);
      ss.put(GLOBAL, tag("s"), FakeState.readActive(), 200L);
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
  }

  @Test
  public void testSmallTierSoftFloorCanUseFullCacheWhenNoLargeCellsExist() {
    // 10% small floor (500 B of 5,000 B), yet 9 small entries (538 B each = 4,842 B) all fit.
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_000L, 256L, 10, 4);
    for (int i = 0; i < 9; i++) {
      FamilySession s = cache.openFamily(cache.forKey(key("k" + i), 1L, 1L), FAM1);
      s.put(GLOBAL, tag("s"), FakeState.readActive(), 200L);
      s.persist(Long.MAX_VALUE);
    }
    assertTrue("weight=" + cache.getWeight(), cache.getWeight() > 4_000L);
    assertTrue("weight=" + cache.getWeight(), cache.getWeight() <= 5_000L);
    assertEquals(0L, cache.getStats().evictionCount());
  }

  @Test
  public void testConfigClamping() {
    String htmlHigh = renderHtml(new TieredWindmillStateCache(10_000L, 10L, 99, 4));
    assertTrue(htmlHigh.contains("largeCellThreshold=64B"));
    assertTrue(htmlHigh.contains("smallTierFloor=90%"));

    String htmlLow = renderHtml(new TieredWindmillStateCache(10_000L, 512L, 0, 4));
    assertTrue(htmlLow.contains("smallTierFloor=10%"));
  }

  @Test
  public void testPinnedKeysAreSkippedAndFallbackToNextTier() {
    TieredWindmillStateCache cache = new TieredWindmillStateCache(3_500L, 256L, 50, 4);
    KeyEntry ke = cache.forKey(key("pinned"), 1L, 1L);
    FamilySession f1 = cache.openFamily(ke, FAM1);
    FamilySession f2 = cache.openFamily(ke, FAM2);
    assertEquals(2, ke.inFlight);
    f1.put(GLOBAL, tag("big"), FakeState.writeOnly(), 1_500L);
    f1.persist(Long.MAX_VALUE);
    assertEquals(1, ke.inFlight);
    // Repeated persist is idempotent.
    f1.persist(Long.MAX_VALUE);
    assertEquals(1, ke.inFlight);

    KeyEntry unpinnedRead = cache.forKey(key("ur"), 1L, 1L);
    FamilySession fr = cache.openFamily(unpinnedRead, FAM1);
    fr.put(GLOBAL, tag("r"), FakeState.readActive(), 1_000L);
    fr.persist(Long.MAX_VALUE);

    // Preferred LARGE_WRITE_ONLY tier is pinned, so eviction falls back to LARGE_READ.
    FamilySession other = cache.openFamily(cache.forKey(key("other"), 1L, 1L), FAM1);
    other.put(GLOBAL, tag("big"), FakeState.readActive(), 1_200L);
    other.persist(Long.MAX_VALUE);
    assertFalse(ke.evicted);
    assertTrue(unpinnedRead.evicted);

    f2.persist(Long.MAX_VALUE);
    assertEquals(0, ke.inFlight);

    // Once unpinned, pushing another key evicts ke.
    FamilySession other2 = cache.openFamily(cache.forKey(key("other2"), 1L, 1L), FAM1);
    other2.put(GLOBAL, tag("big"), FakeState.readActive(), 2_000L);
    other2.persist(Long.MAX_VALUE);
    assertTrue(ke.evicted);
  }

  @Test
  public void testPinnedSkipCapSpillsOverAndContinuesUnboundedWhenNeeded() {
    int pinnedCount = TieredWindmillStateCache.MAX_PINNED_SKIP + 1;
    long maxWeight = 230_000L;
    TieredWindmillStateCache cache = new TieredWindmillStateCache(maxWeight, 256L, 10, 4);

    KeyEntry unpinnedRead = cache.forKey(key("ur"), 1L, 1L);
    FamilySession fr = cache.openFamily(unpinnedRead, FAM1);
    fr.put(GLOBAL, tag("r"), FakeState.readActive(), 2_000L);
    fr.persist(Long.MAX_VALUE);

    // Insert pinnedCount pinned LARGE_WRITE_ONLY entries (sit at the LRU tail).
    List<FamilySession> pinnedHolders = new ArrayList<>(pinnedCount);
    for (int i = 0; i < pinnedCount; i++) {
      KeyEntry pk = cache.forKey(key("w" + i), 1L, 1L);
      FamilySession writer = cache.openFamily(pk, FAM1);
      pinnedHolders.add(cache.openFamily(pk, FAM2));
      writer.put(GLOBAL, tag("w"), FakeState.writeOnly(), 500L);
      writer.persist(Long.MAX_VALUE);
    }

    // Insert an unpinned LARGE_WRITE_ONLY entry at the MRU head, behind pinnedCount pinned nodes.
    KeyEntry unpinnedWrite = cache.forKey(key("uw"), 1L, 1L);
    FamilySession fw = cache.openFamily(unpinnedWrite, FAM1);
    fw.put(GLOBAL, tag("w"), FakeState.writeOnly(), 2_000L);
    fw.persist(Long.MAX_VALUE);
    assertTrue(cache.getWeight() < maxWeight);

    // Step 1: overshoot by ~200 B. Scanning LARGE_WRITE_ONLY pauses at MAX_PINNED_SKIP and spills
    // over to LARGE_READ, evicting unpinnedRead while leaving unpinnedWrite intact.
    long fixedNodeOverhead =
        (TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 2L)
            + TieredWindmillStateCache.LARGE_CELL_OVERHEAD;
    long cell1 = maxWeight - cache.getWeight() - fixedNodeOverhead + 200L;
    FamilySession p1 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    p1.put(GLOBAL, tag("p"), FakeState.readActive(), cell1);
    p1.persist(Long.MAX_VALUE);
    assertTrue(unpinnedRead.evicted);
    assertFalse(unpinnedWrite.evicted);
    assertTrue(cache.getWeight() <= maxWeight);

    // Step 2: overshoot by ~200 B again with LARGE_READ containing only pinned p1 and p2 (held
    // pinned via a sibling FamilySession across p2.persist so bounded spillover does not evict p2).
    // All pinned nodes at the tail of LARGE_WRITE_ONLY are skipped across the unbounded
    // continuation pass to evict unpinnedWrite.
    FamilySession pinP1 = cache.openFamily(cache.forKey(key("p1"), 1L, 2L), FAM2);
    long cell2 = maxWeight - cache.getWeight() - fixedNodeOverhead + 200L;
    KeyEntry p2Ke = cache.forKey(key("p2"), 1L, 1L);
    FamilySession p2 = cache.openFamily(p2Ke, FAM1);
    FamilySession pinP2 = cache.openFamily(p2Ke, FAM2);
    p2.put(GLOBAL, tag("p"), FakeState.readActive(), cell2);
    p2.persist(Long.MAX_VALUE);
    assertTrue(unpinnedWrite.evicted);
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
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_000L, 256L, 10, 4);
    WindmillComputationKey ck = key("big");
    FakeState shrinkable = FakeState.writeOnly();
    shrinkable.shrinkableBytes = 2_000L;
    shrinkable.retainAfterShrink = true;

    FamilySession s1 = cache.openFamily(cache.forKey(ck, 1L, 1L), FAM1);
    s1.put(GLOBAL, tag("mm"), shrinkable, 3_000L);
    s1.persist(Long.MAX_VALUE);

    FamilySession s2 = cache.openFamily(cache.forKey(key("pusher"), 1L, 1L), FAM1);
    s2.put(GLOBAL, tag("p"), FakeState.readActive(), 2_000L);
    s2.persist(Long.MAX_VALUE);

    assertEquals(1L, cache.getShrinkCalls());
    assertEquals(750L, cache.getShrinkBytes());
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertSame(shrinkable, s3.get(GLOBAL, tag("mm")));
    s3.persist(Long.MAX_VALUE);

    // When shouldRetainInCache() returns false after shrinking, the node is evicted instead.
    shrinkable.shrinkableBytes = 5_000L;
    shrinkable.retainAfterShrink = false;
    FamilySession s4 = cache.openFamily(cache.forKey(key("pusher2"), 1L, 1L), FAM1);
    s4.put(GLOBAL, tag("p"), FakeState.readActive(), 1_000L);
    s4.persist(Long.MAX_VALUE);

    FamilySession s5 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    assertNull(s5.get(GLOBAL, tag("mm")));
    s5.persist(Long.MAX_VALUE);
    assertEquals(2, shrinkable.shrinkCalls.get());
    assertEquals(1L, cache.getShrinkCalls());
  }

  @Test
  public void testShrinkEdgeCases() {
    // 1. shrinkBy returns 0 -> evicted.
    TieredWindmillStateCache c1 = new TieredWindmillStateCache(5_000L, 256L, 10, 4);
    FakeState returnsZero = FakeState.writeOnly();
    returnsZero.forcedShrinkReturn = 0L;
    KeyEntry k1 = c1.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = c1.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("x"), returnsZero, 3_000L);
    s1.persist(Long.MAX_VALUE);
    FamilySession p1 = c1.openFamily(c1.forKey(key("p1"), 1L, 1L), FAM1);
    p1.put(GLOBAL, tag("x"), FakeState.readActive(), 2_000L);
    p1.persist(Long.MAX_VALUE);
    assertEquals(1, returnsZero.shrinkCalls.get());
    assertTrue(k1.evicted);

    // 2. shrinkBy returns >= cellWeight with retain == true -> evicted.
    TieredWindmillStateCache c2 = new TieredWindmillStateCache(5_000L, 256L, 10, 4);
    FakeState freesAll = FakeState.writeOnly();
    freesAll.forcedShrinkReturn = 3_000L;
    freesAll.retainAfterShrink = true;
    KeyEntry k2 = c2.forKey(key("k2"), 1L, 1L);
    FamilySession s2 = c2.openFamily(k2, FAM1);
    s2.put(GLOBAL, tag("x"), freesAll, 3_000L);
    s2.persist(Long.MAX_VALUE);
    FamilySession p2 = c2.openFamily(c2.forKey(key("p2"), 1L, 1L), FAM1);
    p2.put(GLOBAL, tag("x"), FakeState.readActive(), 2_000L);
    p2.persist(Long.MAX_VALUE);
    assertEquals(1, freesAll.shrinkCalls.get());
    assertTrue(k2.evicted);

    // 3. needed >= cellWeight -> shrinkBy skipped, evicted immediately.
    TieredWindmillStateCache c3 = new TieredWindmillStateCache(5_000L, 256L, 10, 4);
    FakeState skipNeeded = FakeState.writeOnly();
    skipNeeded.shrinkableBytes = 1_000L;
    KeyEntry k3 = c3.forKey(key("k3"), 1L, 1L);
    FamilySession s3 = c3.openFamily(k3, FAM1);
    s3.put(GLOBAL, tag("x"), skipNeeded, 1_000L);
    s3.persist(Long.MAX_VALUE);
    FamilySession p3 = c3.openFamily(c3.forKey(key("p3"), 1L, 1L), FAM1);
    p3.put(GLOBAL, tag("x"), FakeState.readActive(), 4_600L);
    p3.persist(Long.MAX_VALUE);
    assertEquals(0, skipNeeded.shrinkCalls.get());
    assertTrue(k3.evicted);

    // 4. cellWeight - targetFree <= largeCellThresholdBytes -> shrinkBy skipped.
    TieredWindmillStateCache c4 = new TieredWindmillStateCache(2_000L, 256L, 10, 4);
    FakeState skipThreshold = FakeState.writeOnly();
    skipThreshold.shrinkableBytes = 200L;
    KeyEntry k4 = c4.forKey(key("k4"), 1L, 1L);
    FamilySession s4 = c4.openFamily(k4, FAM1);
    s4.put(GLOBAL, tag("x"), skipThreshold, 300L);
    s4.persist(Long.MAX_VALUE);
    FamilySession p4 = c4.openFamily(c4.forKey(key("p4"), 1L, 1L), FAM1);
    p4.put(GLOBAL, tag("x"), FakeState.readActive(), 1_300L);
    p4.persist(Long.MAX_VALUE);
    assertEquals(0, skipThreshold.shrinkCalls.get());
    assertTrue(k4.evicted);

    // 5. shrinkBy frees more than requested, leaving cellWeight <= threshold -> retained once, then
    // evicted without calling shrinkBy again.
    TieredWindmillStateCache c5 = new TieredWindmillStateCache(3_000L, 256L, 10, 4);
    FakeState overShrink = FakeState.writeOnly();
    overShrink.forcedShrinkReturn = 800L;
    KeyEntry k5 = c5.forKey(key("k5"), 1L, 1L);
    FamilySession s5 = c5.openFamily(k5, FAM1);
    s5.put(GLOBAL, tag("x"), overShrink, 1_000L);
    s5.persist(Long.MAX_VALUE);
    FamilySession p5 = c5.openFamily(c5.forKey(key("p5"), 1L, 1L), FAM1);
    p5.put(GLOBAL, tag("x"), FakeState.readActive(), 1_550L);
    p5.persist(Long.MAX_VALUE);
    assertEquals(1, overShrink.shrinkCalls.get());
    assertFalse(k5.evicted);
    assertEquals(800L, c5.getShrinkBytes());
    // Use a small overshoot (needed = 69 < 200) so shrinkBy is skipped strictly because
    // cellWeight (200) - targetFree (69) <= largeCellThresholdBytes (256), not needed >= weight.
    FamilySession p5b = c5.openFamily(c5.forKey(key("p5b"), 1L, 1L), FAM1);
    p5b.put(GLOBAL, tag("x"), FakeState.readActive(), 400L);
    p5b.persist(Long.MAX_VALUE);
    assertEquals(1, overShrink.shrinkCalls.get());
    assertTrue(k5.evicted);
  }

  @Test
  public void testWindmillBagAndCombiningStateReadActiveRouting() throws Exception {
    InternedByteString bagKey =
        WindmillTagEncodingV1.instance().stateTag(GLOBAL, StateTags.bag("b", StringUtf8Coder.of()));
    WindmillBag<String> bag = new WindmillBag<>(GLOBAL, bagKey, FAM1, StringUtf8Coder.of(), true);
    assertFalse(bag.isReadActive());
    bag.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    bag.add("v1");
    bag.readLater();
    assertFalse(bag.isReadActive());
    assertFalse(bag.isEmpty().read());
    assertTrue(bag.isReadActive());
    bag.clear();
    assertFalse(bag.isReadActive());
    bag.read();
    assertTrue(bag.isReadActive());

    // WindmillCombiningState: blind-append compaction stays write-only; read and read-then-add stay
    // read-active; clear resets to write-only.
    WindmillStateCache facade =
        WindmillStateCache.builder().setSizeMb(1).setEnableTieredCache(true).build();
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
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            wi1,
            true,
            WindmillTagEncodingV1.instance());
    cs1.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    cs1.add(5);
    cs1.persist(wi1).get();
    cs1.cleanupAfterWorkItem();
    wi1.persist();

    // Cached blind-append compaction stays write-only.
    WindmillStateCache.ForKeyAndFamily wi2 =
        facade.forComputation(COMP).forKey(ck, 1L, 2L).forFamily(FAM1);
    WindmillBag<?> cachedBag = (WindmillBag<?>) wi2.get(GLOBAL, encodedBagTag);
    assertNotNull(cachedBag);
    assertFalse(cachedBag.isReadActive());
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
    cs2.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    cs2.add(7);
    cs2.persist(wi2).get();
    cs2.cleanupAfterWorkItem();
    wi2.persist();
    assertFalse(cachedBag.isReadActive());

    // Read-then-add flips to read-active and preserves it across persist compaction.
    WindmillStateCache.ForKeyAndFamily wi3 =
        facade.forComputation(COMP).forKey(ck, 1L, 3L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs3 =
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            wi3,
            false,
            WindmillTagEncodingV1.instance());
    cs3.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    assertEquals(Integer.valueOf(12), cs3.read());
    assertTrue(cachedBag.isReadActive());
    cs3.add(3);
    cs3.persist(wi3).get();
    cs3.cleanupAfterWorkItem();
    wi3.persist();
    assertTrue(cachedBag.isReadActive());

    // Read-only keeps read-active; clear resets to write-only.
    WindmillStateCache.ForKeyAndFamily wi4 =
        facade.forComputation(COMP).forKey(ck, 1L, 4L).forFamily(FAM1);
    WindmillCombiningState<Integer, int[], Integer> cs4 =
        new WindmillCombiningState<>(
            GLOBAL,
            combTag,
            FAM1,
            accumCoder,
            Sum.ofIntegers(),
            wi4,
            false,
            WindmillTagEncodingV1.instance());
    cs4.initializeForWorkItem(mock(WindmillStateReader.class), () -> null);
    assertEquals(Integer.valueOf(15), cs4.read());
    cs4.persist(wi4).get();
    assertTrue(cachedBag.isReadActive());
    cs4.clear();
    assertFalse(cachedBag.isReadActive());
    cs4.cleanupAfterWorkItem();
    wi4.persist();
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
    s1.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
    s1.persist(Long.MAX_VALUE);
    assertTrue(cache.getWeight() > 0L);

    // Strictly older workToken replaces ke1.
    KeyEntry keOlder = cache.forKey(ck, 1L, 1L);
    assertNotSame(ke1, keOlder);
    assertTrue(ke1.invalidated);
    assertEquals(0L, cache.getWeight());

    // Cache token flip eagerly invalidates the existing entry.
    FamilySession sOlder = cache.openFamily(keOlder, FAM1);
    sOlder.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
    sOlder.persist(Long.MAX_VALUE);
    KeyEntry ke2 = cache.forKey(ck, 2L, 2L);
    assertTrue(keOlder.invalidated);
    assertEquals(0L, cache.getWeight());

    // Equal workToken replaces ke2.
    FamilySession s2 = cache.openFamily(ke2, FAM1);
    s2.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
    s2.persist(Long.MAX_VALUE);
    KeyEntry ke3 = cache.forKey(ck, 2L, 2L);
    assertTrue(ke2.invalidated);
    assertEquals(0L, cache.getWeight());

    // openFamily on explicitly invalidated ke2 returns detached non-caching session.
    FamilySession detached = cache.openFamily(ke2, FAM1);
    assertFalse(detached.attached);
    assertNull(detached.get(GLOBAL, tag("t")));
    detached.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
    detached.persist(Long.MAX_VALUE);
    assertEquals(0L, cache.getWeight());

    // Seed ke3, then invalidate; openFamily on invalidated ke3 must NOT resurrect it.
    FamilySession s3 = cache.openFamily(ke3, FAM1);
    s3.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
    s3.persist(Long.MAX_VALUE);
    cache.invalidate(ck);
    assertEquals(0L, cache.getKeyCount());
    FamilySession blocked = cache.openFamily(ke3, FAM1);
    assertFalse(blocked.attached);
    blocked.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
    blocked.persist(Long.MAX_VALUE);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    // Abandoned inFlight > 0 entry is invalidated and replaced rather than reused.
    KeyEntry live = cache.forKey(ck, 2L, 3L);
    FamilySession seedLive = cache.openFamily(live, FAM1);
    seedLive.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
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
    se.put(GLOBAL, tag("x"), FakeState.writeOnly(), 1_000L);
    se.persist(Long.MAX_VALUE);
    KeyEntry handle = small.forKey(ek, 1L, 2L);
    FamilySession push = small.openFamily(small.forKey(key("p"), 1L, 1L), FAM1);
    push.put(GLOBAL, tag("x"), FakeState.readActive(), 1_000L);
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
    afterEvictAndInvalidate.put(GLOBAL, tag("x"), FakeState.readActive(), 100L);
    afterEvictAndInvalidate.persist(Long.MAX_VALUE);
    FamilySession verifyBlocked = small.openFamily(small.forKey(ek, 1L, 3L), FAM1);
    assertNull(verifyBlocked.get(GLOBAL, tag("x")));
    verifyBlocked.persist(Long.MAX_VALUE);
    assertEquals(0, verifyBlocked.keyEntry.inFlight);
  }

  @Test
  public void testReadOnlyPersistSkipsContendedEvictionLockWithoutBlocking() throws Exception {
    TieredWindmillStateCache cache = new TieredWindmillStateCache(4_000L, 256L, 10, 4);
    CountDownLatch insideShrink = new CountDownLatch(1);
    CountDownLatch releaseShrink = new CountDownLatch(1);

    FakeState shrinker = FakeState.readActive();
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

    FamilySession s2 = cache.openFamily(cache.forKey(key("reader"), 1L, 1L), FAM1);
    s2.put(GLOBAL, tag("s"), FakeState.readActive(), 50L);
    s2.persist(Long.MAX_VALUE);

    ExecutorService exec = Executors.newSingleThreadExecutor();
    try {
      Future<?> evictor =
          exec.submit(
              () -> {
                FamilySession p = cache.openFamily(cache.forKey(key("push"), 1L, 1L), FAM1);
                p.put(GLOBAL, tag("p"), FakeState.readActive(), 1_500L);
                p.persist(Long.MAX_VALUE);
              });
      assertTrue(insideShrink.await(5, TimeUnit.SECONDS));

      // While evictionLock is held inside shrinkBy, read-only persist must return immediately.
      FamilySession readOnly = cache.openFamily(cache.forKey(key("reader"), 1L, 2L), FAM1);
      assertNotNull(readOnly.get(GLOBAL, tag("s")));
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
  }

  @Test
  public void testSummaryHtmlWithNonZeroMetrics() {
    TieredWindmillStateCache cache = new TieredWindmillStateCache(6_100L, 256L, 10, 4);
    FakeState shrinker = FakeState.writeOnly();
    shrinker.shrinkableBytes = 1_500L;
    FamilySession s1 = cache.openFamily(cache.forKey(key("big"), 1L, 1L), FAM1);
    s1.put(GLOBAL, tag("b"), shrinker, 3_000L);
    s1.persist(Long.MAX_VALUE);

    FamilySession s2 = cache.openFamily(cache.forKey(key("inv"), 1L, 1L), FAM1);
    s2.put(GLOBAL, tag("s"), FakeState.readActive(), 32L);
    s2.persist(Long.MAX_VALUE);
    cache.invalidate(key("inv"));

    // Trigger shrink then eviction.
    FamilySession s3 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    s3.put(GLOBAL, tag("l"), FakeState.readActive(), 3_000L);
    s3.persist(Long.MAX_VALUE);
    shrinker.shrinkableBytes = 0L;
    FamilySession s4 = cache.openFamily(cache.forKey(key("p2"), 1L, 1L), FAM1);
    s4.put(windowNs(0, 10), tag("s"), FakeState.readActive(), 32L);
    s4.put(windowNs(10, 20), tag("w"), FakeState.writeOnly(), 2_000L);
    s4.persist(Long.MAX_VALUE);

    String html = renderHtml(cache);
    assertTrue(html.contains("<td>Tiered</td>"));
    assertTrue(html.contains("Evictions</th><td>1 (small=0, largeWrite=1, largeRead=0)"));
    assertTrue(html.contains("Entries</th><td>smallCells=1, largeWrite=1, largeRead=1</td>"));
    assertTrue(html.contains("Shrinks</th><td>1 (750 bytes freed)"));
    assertTrue(html.contains("Eager Invalidations</th><td>1</td>"));
    assertTrue(html.contains("Read-Only tryLock Skips</th><td>0</td>"));
    assertTrue(html.contains("Tier Config</th><td>largeCellThreshold=256B, smallTierFloor=10%"));
    assertTrue(html.contains("Keys</th><td>2</td>"));
    assertTrue(html.contains("Entry Size Limit"));
  }

  @Test
  public void testConcurrentMultiFamilyAccessAndInvalidation() throws Exception {
    long maxWeight = 64_000L;
    TieredWindmillStateCache cache = newCache(maxWeight, 256L);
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
                          FakeState.readActive(kname + ":" + FAM1 + ":" + nsName + ":s"),
                          64L);
                      lastAbandoned[kid] = true;
                      continue;
                    }
                    if (rng.nextBoolean()) {
                      s1.put(
                          ns,
                          tag("s"),
                          FakeState.readActive(kname + ":" + FAM1 + ":" + nsName + ":s"),
                          64L);
                      s2.put(
                          ns,
                          tag("s"),
                          FakeState.readActive(kname + ":" + FAM2 + ":" + nsName + ":s"),
                          64L);
                    }
                    if (rng.nextInt(3) == 0) {
                      String lbl1 = kname + ":" + FAM1 + ":" + nsName + ":l";
                      FakeState big1 =
                          rng.nextBoolean()
                              ? FakeState.writeOnly(lbl1)
                              : FakeState.readActive(lbl1);
                      big1.shrinkableBytes = 1_000L;
                      s1.put(ns, tag("l"), big1, 2_000L);
                      String lbl2 = kname + ":" + FAM2 + ":" + nsName + ":l";
                      FakeState big2 =
                          rng.nextBoolean()
                              ? FakeState.writeOnly(lbl2)
                              : FakeState.readActive(lbl2);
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
      settle.put(GLOBAL, tag("s"), FakeState.readActive("settle"), 64L);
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
                    s.put(GLOBAL, tag("s"), FakeState.readActive(), 64L);
                  }
                  if ((i % 7) == 0) {
                    s.put(GLOBAL, tag("l"), FakeState.readActive(), 512L);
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
      assertTrue(renderHtml(cache).contains("smallCells=0, largeWrite=0, largeRead=0"));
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
      s.put(windowNs(i * 10L, (i + 1) * 10L), tag("l"), FakeState.readActive(), 1_000L);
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
      f1.put(GLOBAL, tag("t" + i), FakeState.readActive(), 1_200L);
      f1.persist(Long.MAX_VALUE);
      f2.persist(Long.MAX_VALUE);
      assertTrue("iter=" + i + " weight=" + cache.getWeight(), cache.getWeight() <= maxWeight);
    }
  }

  @Test
  public void testShrinkReturningLessThanTargetFreeEvictsInSingleCall() {
    TieredWindmillStateCache cache = new TieredWindmillStateCache(5_000L, 256L, 10, 4);
    FakeState partial = FakeState.writeOnly();
    // targetFree will be max(needed, 750) >= 750; returning 100 (< targetFree) must evict in 1 call
    // rather than looping repeatedly under evictionLock.
    partial.forcedShrinkReturn = 100L;
    KeyEntry k1 = cache.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("x"), partial, 3_000L);
    s1.persist(Long.MAX_VALUE);

    FamilySession p1 = cache.openFamily(cache.forKey(key("p1"), 1L, 1L), FAM1);
    p1.put(GLOBAL, tag("x"), FakeState.readActive(), 2_000L);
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
      seed.put(windowNs(i * 10L, (i + 1) * 10L), tag("s"), FakeState.readActive(), 32L);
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
    // second put triggers HashMap promotion and throws inside WindowKey's hashCode().
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    KeyEntry unindexed = cache.forKey(key("u"), 1L, 1L);
    FamilySession f1 = cache.openFamily(unindexed, FAM1);
    FamilySession f2 = cache.openFamily(unindexed, FAM2);
    AtomicBoolean armed1 = new AtomicBoolean(true);
    f1.put(GLOBAL, tag("ok"), FakeState.readActive(), 64L);
    f1.put(throwingHashNamespace("bad1", armed1), tag("bad"), FakeState.readActive(), 64L);
    assertThrows(IllegalStateException.class, () -> f1.persist(Long.MAX_VALUE));
    assertTrue(unindexed.invalidated);
    assertTrue(unindexed.evicted);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());
    assertTrue(renderHtml(cache).contains("smallCells=0, largeWrite=0, largeRead=0"));
    f2.persist(Long.MAX_VALUE);
    assertEquals(0, unindexed.inFlight);

    // Indexed key: throwing mid-persistDirty keeps key overhead synced and inFlight decremented.
    WindmillComputationKey ik = key("idx");
    FamilySession seed = cache.openFamily(cache.forKey(ik, 1L, 1L), FAM1);
    seed.put(GLOBAL, tag("ok"), FakeState.readActive(), 64L);
    seed.put(windowNs(0, 10), tag("w"), FakeState.readActive(), 64L);
    seed.persist(Long.MAX_VALUE);
    long singleWindowWeight =
        (TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 3L)
            + TieredWindmillStateCache.SMALL_CELL_GROUP_OVERHEAD
            + 2L * TieredWindmillStateCache.SMALL_CELL_SLOT_OVERHEAD
            + 64L;
    KeyEntry live = cache.forKey(ik, 1L, 2L);
    FamilySession s = cache.openFamily(live, FAM1);
    // Drop windowNs(0, 10) (demoting to singleWindow), then fail on promoting a 2nd window.
    AtomicBoolean armed2 = new AtomicBoolean(false);
    s.put(windowNs(0, 10), tag("w"), FakeState.readActive(), 1_000L);
    s.put(throwingHashNamespace("bad2", armed2), tag("bad"), FakeState.readActive(), 64L);
    armed2.set(true);
    assertThrows(IllegalStateException.class, () -> s.persist(500L));
    assertEquals(0, live.inFlight);
    assertEquals(1L, cache.getKeyCount());
    assertEquals(singleWindowWeight, cache.getWeight());
    assertTrue(renderHtml(cache).contains("smallCells=1, largeWrite=0, largeRead=0"));
  }

  @Test
  public void testLruListTotalWeightDoesNotOverflowNearLongMaxValue() {
    long maxWeight = (Long.MAX_VALUE / WindmillStateCache.MEGABYTES) * WindmillStateCache.MEGABYTES;
    TieredWindmillStateCache cache = newCache(maxWeight, 256L);
    long halfPlus = 5_000_000_000_000_000_000L;

    KeyEntry k1 = cache.forKey(key("k1"), 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("a"), FakeState.readActive(), halfPlus);
    s1.persist(Long.MAX_VALUE);

    KeyEntry k2 = cache.forKey(key("k2"), 1L, 1L);
    FamilySession s2 = cache.openFamily(k2, FAM1);
    s2.put(GLOBAL, tag("a"), FakeState.readActive(), halfPlus);
    s2.persist(Long.MAX_VALUE);

    // Without 128-bit weight tracking, 5e18 + 5e18 would wrap negative and skip eviction.
    assertTrue(k1.evicted);
    assertFalse(k2.evicted);
    assertEquals(
        (TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 2L)
            + TieredWindmillStateCache.LARGE_CELL_OVERHEAD
            + halfPlus,
        cache.getWeight());

    // Two shrinkable 9e18 nodes near maxWeight: exact 128-bit excessWeightLocked() computes the
    // true deficit (~8.78e18) rather than saturated Long.MAX_VALUE - maxWeight, so k1 shrinks in a
    // single call without double-shrinking or exiting over budget.
    TieredWindmillStateCache shrinkCache = newCache(maxWeight, 256L);
    long nineE18 = 9_000_000_000_000_000_000L;
    FakeState st1 = FakeState.readActive();
    st1.shrinkableBytes = nineE18;
    FakeState st2 = FakeState.readActive();
    st2.shrinkableBytes = nineE18;
    FamilySession sk1 = shrinkCache.openFamily(shrinkCache.forKey(key("s1"), 1L, 1L), FAM1);
    sk1.put(GLOBAL, tag("a"), st1, nineE18);
    sk1.persist(Long.MAX_VALUE);
    FamilySession sk2 = shrinkCache.openFamily(shrinkCache.forKey(key("s2"), 1L, 1L), FAM1);
    sk2.put(GLOBAL, tag("a"), st2, nineE18);
    sk2.persist(Long.MAX_VALUE);
    assertEquals(1, st1.shrinkCalls.get());
    assertEquals(0, st2.shrinkCalls.get());
    assertEquals(maxWeight, shrinkCache.getWeight());

    // Direct Long.MAX_VALUE maxWeight also evicts properly instead of comparing saturated == max.
    TieredWindmillStateCache exactMax = newCache(Long.MAX_VALUE, 256L);
    KeyEntry em1 = exactMax.forKey(key("k1"), 1L, 1L);
    FamilySession es1 = exactMax.openFamily(em1, FAM1);
    es1.put(GLOBAL, tag("a"), FakeState.readActive(), halfPlus);
    es1.persist(Long.MAX_VALUE);
    KeyEntry em2 = exactMax.forKey(key("k2"), 1L, 1L);
    FamilySession es2 = exactMax.openFamily(em2, FAM1);
    es2.put(GLOBAL, tag("a"), FakeState.readActive(), halfPlus);
    es2.persist(Long.MAX_VALUE);
    assertTrue(em1.evicted);
    assertFalse(em2.evicted);
    assertEquals(
        (TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 2L)
            + TieredWindmillStateCache.LARGE_CELL_OVERHEAD
            + halfPlus,
        exactMax.getWeight());
  }

  @Test
  public void testIsReadActiveThrowUnpinsReadOnlyAndLeavesLargeNodeIntact() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");
    FakeState initial = FakeState.readActive("orig");
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    FamilySession seed = cache.openFamily(ke, FAM1);
    seed.put(GLOBAL, tag("l"), initial, 500L);
    seed.persist(Long.MAX_VALUE);
    long initialWeight = cache.getWeight();

    // Throwing in isReadActive() during read-only persist still decrements inFlight and clears
    // session references.
    initial.throwOnIsReadActive = true;
    FamilySession ro = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertSame(initial, ro.get(GLOBAL, tag("l")));
    assertThrows(IllegalStateException.class, () -> ro.persist(Long.MAX_VALUE));
    assertEquals(0, ke.inFlight);
    assertFalse(ro.hasRetainedReferencesForTesting());
    initial.throwOnIsReadActive = false;

    // Throwing in isReadActive() during dirty overwrite leaves the existing LargeNode state,
    // weight, and tier untouched (and a new-tag insert leaves no unlinked LargeNode).
    FakeState bad = FakeState.readActive("bad");
    bad.throwOnIsReadActive = true;
    FamilySession rw = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    rw.put(GLOBAL, tag("l"), bad, 900L);
    assertThrows(IllegalStateException.class, () -> rw.persist(Long.MAX_VALUE));
    assertEquals(0, ke.inFlight);
    assertEquals(initialWeight, cache.getWeight());
    FamilySession rw2 = cache.openFamily(cache.forKey(ck, 1L, 4L), FAM1);
    rw2.put(GLOBAL, tag("l2"), bad, 900L);
    assertThrows(IllegalStateException.class, () -> rw2.persist(Long.MAX_VALUE));
    assertEquals(0, ke.inFlight);
    assertEquals(initialWeight, cache.getWeight());
    FamilySession verify = cache.openFamily(cache.forKey(ck, 1L, 5L), FAM1);
    assertSame(initial, verify.get(GLOBAL, tag("l")));
    assertNull(verify.get(GLOBAL, tag("l2")));
    verify.persist(Long.MAX_VALUE);
  }

  @Test
  public void testForKeyDoesNotRefreshBirthEpochAcrossConcurrentInvalidate() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck = key("k");
    KeyEntry ke = cache.forKey(ck, 1L, 1L);
    long initialEpoch = ke.birthEpoch;
    FamilySession seed = cache.openFamily(ke, FAM1);
    seed.put(GLOBAL, tag("t"), FakeState.readActive(), 64L);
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
    drop.put(GLOBAL, tag("t"), FakeState.readActive(), 1_000L);
    drop.persist(200L);
    assertTrue(reused.evicted);
    assertFalse(reused.invalidated);

    FamilySession afterDrop = cache.openFamily(reused, FAM2);
    assertFalse(afterDrop.attached);
    afterDrop.persist(Long.MAX_VALUE);
  }

  @Test
  public void testLargeOnlyKeyOverheadDoesNotStarveSmallTierFloor() {
    // 50% small floor (2,000 B), 4,000 B total. Large-only keys carry 178 B key overhead + 128 B
    // node + 300 B cell = 606 B each; 4 large-only keys = 2,424 B (> 2,000 B large fair share).
    TieredWindmillStateCache cache = new TieredWindmillStateCache(4_000L, 256L, 50, 4);
    KeyEntry[] smalls = new KeyEntry[4];
    for (int i = 0; i < smalls.length; i++) {
      // Each small key: 178 + 144 + 32 + 50 = 404 B; 4 keys = 1,616 B <= 2,000 B floor.
      smalls[i] = cache.forKey(key("s" + i), 1L, 1L);
      FamilySession fs = cache.openFamily(smalls[i], FAM1);
      fs.put(GLOBAL, tag("s"), FakeState.readActive(), 50L);
      fs.persist(Long.MAX_VALUE);
    }
    KeyEntry[] larges = new KeyEntry[4];
    for (int i = 0; i < larges.length; i++) {
      larges[i] = cache.forKey(key("l" + i), 1L, 1L);
      FamilySession fl = cache.openFamily(larges[i], FAM1);
      fl.put(GLOBAL, tag("l"), FakeState.readActive(), 300L);
      fl.persist(Long.MAX_VALUE);
    }
    // Without separating largeKeyOverheadWeight, smallTotal would be 1,616 + 4*178 = 2,328 > 2,000
    // and largeTotal would be 4*428 = 1,712 <= 2,000, wrongly evicting s0 instead of l0.
    for (KeyEntry sk : smalls) {
      assertFalse(sk.evicted);
    }
    assertTrue(larges[0].evicted);
  }

  @Test
  public void testKeyEntryWindowsRehashAfterBurstAndMultiWindowExactWeight() {
    TieredWindmillStateCache cache = newCache(1_000_000L, 256L);
    WindmillComputationKey ck = key("burst");
    long baseKey = TieredWindmillStateCache.KEY_ENTRY_OVERHEAD + 5L;
    KeyEntry ke = cache.forKey(ck, 1L, 1L);

    FamilySession s1 = cache.openFamily(ke, FAM1);
    for (int i = 0; i < 40; i++) {
      s1.put(windowNs(i * 10L, (i + 1) * 10L), tag("t"), FakeState.readActive(), 100L);
    }
    s1.persist(Long.MAX_VALUE);
    assertEquals(40, ke.windowCount());
    assertNotNull(ke.windows);
    Object beforeMap = ke.windows;
    long groupWeight =
        TieredWindmillStateCache.SMALL_CELL_GROUP_OVERHEAD
            + 2L * TieredWindmillStateCache.SMALL_CELL_SLOT_OVERHEAD
            + 100L;
    assertEquals(
        baseKey
            + TieredWindmillStateCache.MULTI_WINDOW_MAP_BASE_OVERHEAD
            + 40L * TieredWindmillStateCache.MULTI_WINDOW_ENTRY_OVERHEAD
            + 40L * groupWeight,
        cache.getWeight());

    // Drop 32 windows (leaving 8 <= 40 / 4): windows map rehashes to a fresh compacted HashMap.
    FamilySession s2 = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    for (int i = 0; i < 32; i++) {
      s2.put(windowNs(i * 10L, (i + 1) * 10L), tag("t"), FakeState.readActive(), 1_000L);
    }
    s2.persist(500L);
    assertEquals(8, ke.windowCount());
    assertNotNull(ke.windows);
    assertNotSame(beforeMap, ke.windows);
    assertEquals(
        baseKey
            + TieredWindmillStateCache.MULTI_WINDOW_MAP_BASE_OVERHEAD
            + 8L * TieredWindmillStateCache.MULTI_WINDOW_ENTRY_OVERHEAD
            + 8L * groupWeight,
        cache.getWeight());

    // Drop 7 more (leaving 1): demotes back to inline singleWindow with exact weight.
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    for (int i = 32; i < 39; i++) {
      s3.put(windowNs(i * 10L, (i + 1) * 10L), tag("t"), FakeState.readActive(), 1_000L);
    }
    s3.persist(500L);
    assertEquals(1, ke.windowCount());
    assertNull(ke.windows);
    assertNotNull(ke.singleWindow);
    assertEquals(baseKey + groupWeight, cache.getWeight());
  }

  @Test
  public void testPublishIfNeededLockedRaces() {
    TieredWindmillStateCache cache = newCache(100_000L, 256L);
    WindmillComputationKey ck1 = key("inv");
    KeyEntry k1 = cache.forKey(ck1, 1L, 1L);
    FamilySession s1 = cache.openFamily(k1, FAM1);
    s1.put(GLOBAL, tag("t"), FakeState.readActive(), 50L);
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
    FakeState winner = FakeState.readActive("winner");
    fs1.put(GLOBAL, tag("t"), FakeState.readActive("loser"), 50L);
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
    s1.put(GLOBAL, tag("a"), FakeState.readActive("a1"), 20L);
    s1.put(GLOBAL, tag("b"), FakeState.readActive("b1"), 30L);
    FakeState b2 = FakeState.readActive("b2");
    s1.put(GLOBAL, tag("b"), b2, 40L);
    s1.put(GLOBAL, tag("lg"), FakeState.readActive("lg"), 500L);
    s1.persist(Long.MAX_VALUE);

    FamilySession r = cache.openFamily(cache.forKey(ck, 1L, 2L), FAM1);
    assertSame(b2, r.get(GLOBAL, tag("b"))); // singleTouchedNode (within 300 B limit)
    assertNotNull(r.get(GLOBAL, tag("lg"))); // 2nd node in touchedReadNodes (628 > 300)
    r.persist(300L);
    FamilySession r2 = cache.openFamily(cache.forKey(ck, 1L, 3L), FAM1);
    assertSame(b2, r2.get(GLOBAL, tag("b")));
    assertNull(r2.get(GLOBAL, tag("lg")));
    r2.persist(Long.MAX_VALUE);

    // 2. removeSmallCellLocked with surviving sibling exceeding lowered limit, and
    // applySmallPutLocked dropping an existing SmallCellGroup.
    FamilySession s3 = cache.openFamily(cache.forKey(ck, 1L, 4L), FAM1);
    s3.put(GLOBAL, tag("a"), FakeState.readActive("aBig"), 500L); // promotes a -> large
    s3.persist(200L); // remaining SmallCellGroup (b=40 -> 216 > 200) and a (628 > 200) both drop
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    FamilySession s4 = cache.openFamily(cache.forKey(ck, 1L, 5L), FAM1);
    s4.put(GLOBAL, tag("a"), FakeState.readActive(), 100L);
    s4.persist(300L);
    FamilySession s5 = cache.openFamily(cache.forKey(ck, 1L, 6L), FAM1);
    s5.put(GLOBAL, tag("b"), FakeState.readActive(), 100L); // 144 + 32 + 200 = 376 > 300
    s5.persist(300L);
    assertEquals(0L, cache.getKeyCount());
    assertEquals(0L, cache.getWeight());

    // 3. removeSmallCellLocked does not promote untouched surviving small sibling to MRU head.
    TieredWindmillStateCache orderCache = new TieredWindmillStateCache(2_800L, 256L, 50, 4);
    KeyEntry kOld = orderCache.forKey(key("o1"), 1L, 1L);
    FamilySession fo = orderCache.openFamily(kOld, FAM1);
    fo.put(GLOBAL, tag("stay"), FakeState.readActive(), 50L);
    fo.put(GLOBAL, tag("move"), FakeState.readActive(), 50L);
    fo.persist(Long.MAX_VALUE);
    KeyEntry kNew = orderCache.forKey(key("n1"), 1L, 1L);
    FamilySession fn = orderCache.openFamily(kNew, FAM1);
    fn.put(GLOBAL, tag("stay"), FakeState.readActive(), 100L);
    fn.persist(Long.MAX_VALUE);
    // Promote "move" from small to large on kOld; "stay" stays LRU behind kNew.
    FamilySession promote = orderCache.openFamily(orderCache.forKey(key("o1"), 1L, 2L), FAM1);
    promote.put(GLOBAL, tag("move"), FakeState.readActive(), 300L);
    promote.persist(Long.MAX_VALUE);
    // Add 3 smalls (2,948 > 2,800) so only the single LRU small group (o1, 226 B) is evicted.
    for (int i = 0; i < 3; i++) {
      FamilySession fs = orderCache.openFamily(orderCache.forKey(key("f" + i), 1L, 1L), FAM1);
      fs.put(GLOBAL, tag("s"), FakeState.readActive(), 200L);
      fs.persist(Long.MAX_VALUE);
    }
    assertNull(kOld.getWindow(FAM1, GLOBAL.getCacheKey()).smallCells);
    assertFalse(kNew.evicted);

    // 4. preferLarge == false spills over to LARGE_WRITE_ONLY when SMALL_CELLS are all pinned, and
    // evictIfNeededLocked terminates cleanly when all 3 tiers are pinned.
    TieredWindmillStateCache pinnedCache = new TieredWindmillStateCache(2_000L, 256L, 20, 4);
    KeyEntry pSmall = pinnedCache.forKey(key("ps"), 1L, 1L);
    FamilySession psw = pinnedCache.openFamily(pSmall, FAM1);
    FamilySession psh = pinnedCache.openFamily(pSmall, FAM2);
    psw.put(GLOBAL, tag("s"), FakeState.readActive(), 250L); // 178 + 426 = 604 > 400 floor
    psw.persist(Long.MAX_VALUE);
    KeyEntry uLarge = pinnedCache.forKey(key("ul"), 1L, 1L);
    FamilySession ulw = pinnedCache.openFamily(uLarge, FAM1);
    ulw.put(GLOBAL, tag("l"), FakeState.writeOnly(), 300L); // 178 + 428 = 606 <= 1600 fair share
    ulw.persist(Long.MAX_VALUE);
    KeyEntry pRead = pinnedCache.forKey(key("pr"), 1L, 1L);
    FamilySession prw = pinnedCache.openFamily(pRead, FAM1);
    FamilySession prh = pinnedCache.openFamily(pRead, FAM2);
    prw.put(GLOBAL, tag("r"), FakeState.readActive(), 600L);
    prw.persist(Long.MAX_VALUE);
    assertTrue(uLarge.evicted);

    // Pin all 3 tiers and push over budget; terminates without hanging, then unpinning drains.
    KeyEntry pWrite = pinnedCache.forKey(key("pw"), 1L, 1L);
    FamilySession pww = pinnedCache.openFamily(pWrite, FAM1);
    FamilySession pwh = pinnedCache.openFamily(pWrite, FAM2);
    pww.put(GLOBAL, tag("w"), FakeState.writeOnly(), 1_200L);
    pww.persist(Long.MAX_VALUE);
    assertTrue(pinnedCache.getWeight() > 2_000L);
    psh.persist(Long.MAX_VALUE);
    prh.persist(Long.MAX_VALUE);
    pwh.persist(Long.MAX_VALUE);
    assertTrue(pinnedCache.getWeight() <= 2_000L);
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
    assertFalse(bag.isReadActive());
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
    assertTrue(bag.isReadActive());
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

  private static void assertLabel(@Nullable State state, String expected) {
    if (state != null) {
      assertEquals(expected, ((FakeState) state).label);
    }
  }
}
