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
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.Closeable;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItemCommitRequest;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.MultimapState;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.state.WatermarkHoldState;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for Phase 1 write elision and Phase 5.1 read-only watermark hold caching. */
@RunWith(JUnit4.class)
public class WindmillStateWriteElisionTest {

  private static final String COMP = "comp";
  private static final String FAMILY = "family";
  private static final ByteString KEY = ByteString.copyFromUtf8("k");
  private static final long SHARDING_KEY = 1L;
  private static final StateNamespace NS = StateNamespaces.global();
  private static final StateTag<ValueState<String>> VAL =
      StateTags.value("v", StringUtf8Coder.of());
  private static final StateTag<BagState<String>> BAG = StateTags.bag("b", StringUtf8Coder.of());
  private static final StateTag<BagState<Void>> VOID_BAG = StateTags.bag("vb", VoidCoder.of());

  private InMemoryWindmillStateBackend backend;
  private WindmillStateCache cache;
  private long workToken = 1L;
  private long cacheToken = 1L;

  private static Closeable noopScope() {
    return () -> {};
  }

  @Before
  public void setUp() {
    backend = new InMemoryWindmillStateBackend();
    cache = WindmillStateCache.builder().setSizeMb(16).build();
  }

  private WindmillStateInternals<String> next(boolean isNewKey) {
    return next(isNewKey, null);
  }

  private WindmillStateInternals<String> next(boolean isNewKey, @Nullable Instant inputWatermark) {
    long token = workToken++;
    return new WindmillStateInternals<>(
        "k",
        FAMILY,
        backend.newReader(KEY, SHARDING_KEY, token),
        isNewKey,
        cache
            .forComputation(COMP)
            .forKey(WindmillComputationKey.create(COMP, KEY, SHARDING_KEY), cacheToken, token)
            .forFamily(FAMILY, inputWatermark),
        WindmillTagEncodingV1.instance(),
        WindmillStateWriteElisionTest::noopScope);
  }

  private WorkItemCommitRequest commit(WindmillStateInternals<?> s) {
    WorkItemCommitRequest.Builder b =
        WorkItemCommitRequest.newBuilder()
            .setKey(KEY)
            .setShardingKey(SHARDING_KEY)
            .setWorkToken(workToken)
            .setCacheToken(cacheToken);
    s.persist(b);
    WorkItemCommitRequest req = b.build();
    backend.applyCommit(req);
    return req;
  }

  @Test
  public void testValueClearAfterEmptyReadSkipsDelete() {
    WindmillStateInternals<String> s = next(false);
    ValueState<String> v = s.state(NS, VAL);
    assertNull(v.read());
    v.clear();
    assertEquals(0, commit(s).getValueUpdatesCount());
  }

  @Test
  public void testValueWriteThenClearOnKnownEmptySkipsDelete() {
    WindmillStateInternals<String> s = next(true);
    ValueState<String> v = s.state(NS, VAL);
    v.write("x");
    v.clear();
    assertEquals(0, commit(s).getValueUpdatesCount());
  }

  @Test
  public void testValueClearOnUnknownStillDeletes() {
    WindmillStateInternals<String> s = next(false);
    s.state(NS, VAL).clear();
    WorkItemCommitRequest c = commit(s);
    assertEquals(1, c.getValueUpdatesCount());
    assertTrue(c.getValueUpdates(0).getValue().getData().isEmpty());
  }

  @Test
  public void testValueClearWriteClearOnNonEmptyStillDeletes() {
    WindmillStateInternals<String> s1 = next(true);
    s1.state(NS, VAL).write("persisted");
    commit(s1);

    WindmillStateInternals<String> s2 = next(false);
    ValueState<String> v = s2.state(NS, VAL);
    v.clear();
    v.write("temp");
    v.clear();
    WorkItemCommitRequest c = commit(s2);
    assertEquals(1, c.getValueUpdatesCount());
    assertTrue(c.getValueUpdates(0).getValue().getData().isEmpty());
    assertTrue(backend.getValues().isEmpty());
  }

  @Test
  public void testBagClearPatterns() {
    // 1. Clear after empty read.
    WindmillStateInternals<String> s1 = next(false);
    BagState<String> b1 = s1.state(NS, BAG);
    assertFalse(b1.read().iterator().hasNext());
    b1.clear();
    assertEquals(0, commit(s1).getBagUpdatesCount());

    // 2. Add then clear on known-empty.
    WindmillStateInternals<String> s2 = next(false);
    BagState<String> b2 = s2.state(NS, BAG);
    b2.add("x");
    b2.clear();
    assertEquals(0, commit(s2).getBagUpdatesCount());

    // 3. Clear on unknown still deletes.
    cacheToken++;
    WindmillStateInternals<String> s3 = next(false);
    s3.state(NS, BAG).clear();
    WorkItemCommitRequest c3 = commit(s3);
    assertEquals(1, c3.getBagUpdatesCount());
    assertTrue(c3.getBagUpdates(0).getDeleteAll());

    // 4. clear(), add(), clear() on non-empty still deletes.
    WindmillStateInternals<String> s4 = next(false);
    s4.state(NS, BAG).add("persisted");
    commit(s4);
    assertEquals(1, backend.getBags().size());

    WindmillStateInternals<String> s5 = next(false);
    BagState<String> b5 = s5.state(NS, BAG);
    b5.clear();
    b5.add("temp");
    b5.clear();
    WorkItemCommitRequest c5 = commit(s5);
    assertEquals(1, c5.getBagUpdatesCount());
    assertTrue(c5.getBagUpdates(0).getDeleteAll());
    assertTrue(backend.getBags().isEmpty());
  }

  @Test
  public void testBagZeroByteCoderNotTreatedAsEmpty() {
    WindmillStateInternals<String> s1 = next(true);
    s1.state(NS, VOID_BAG).add(null);
    commit(s1);
    assertEquals(1, backend.getBags().values().iterator().next().size());

    // Warm clear must emit delete_all even though encodedSize == 0.
    WindmillStateInternals<String> s2 = next(false);
    s2.state(NS, VOID_BAG).clear();
    WorkItemCommitRequest c2 = commit(s2);
    assertEquals(1, c2.getBagUpdatesCount());
    assertTrue(c2.getBagUpdates(0).getDeleteAll());
    assertTrue(backend.getBags().isEmpty());

    // Cold read of zero-byte element followed by clear must also emit delete_all.
    WindmillStateInternals<String> s3 = next(false);
    s3.state(NS, VOID_BAG).add(null);
    commit(s3);
    cacheToken++;

    WindmillStateInternals<String> s4 = next(false);
    BagState<Void> b4 = s4.state(NS, VOID_BAG);
    assertTrue(b4.read().iterator().hasNext());
    b4.clear();
    WorkItemCommitRequest c4 = commit(s4);
    assertEquals(1, c4.getBagUpdatesCount());
    assertTrue(c4.getBagUpdates(0).getDeleteAll());
    assertTrue(backend.getBags().isEmpty());
  }

  @Test
  public void testWatermarkHoldElisionEarliestAndEndOfWindow() {
    for (TimestampCombiner combiner :
        new TimestampCombiner[] {TimestampCombiner.EARLIEST, TimestampCombiner.END_OF_WINDOW}) {
      backend.clearAll();
      cacheToken++;
      StateTag<WatermarkHoldState> tag = StateTags.watermarkStateInternal("h", combiner);

      WindmillStateInternals<String> s1 = next(true);
      s1.state(NS, tag).add(Instant.ofEpochMilli(1000));
      assertEquals(1, commit(s1).getWatermarkHoldsCount());

      // Adding later timestamp is elided.
      WindmillStateInternals<String> s2 = next(false);
      s2.state(NS, tag).add(Instant.ofEpochMilli(2000));
      assertEquals(0, commit(s2).getWatermarkHoldsCount());

      // Clear + same timestamp is elided.
      WindmillStateInternals<String> s3 = next(false);
      WatermarkHoldState h3 = s3.state(NS, tag);
      h3.clear();
      h3.add(Instant.ofEpochMilli(1000));
      assertEquals(0, commit(s3).getWatermarkHoldsCount());

      // Adding earlier timestamp MUST be sent (even under END_OF_WINDOW, whose combine returns
      // arg0).
      WindmillStateInternals<String> s4 = next(false);
      s4.state(NS, tag).add(Instant.ofEpochMilli(500));
      WorkItemCommitRequest c4 = commit(s4);
      assertEquals(1, c4.getWatermarkHoldsCount());
      assertEquals(500_000L, c4.getWatermarkHolds(0).getTimestamps(0));

      // Clear + different + clear on non-empty still resets.
      WindmillStateInternals<String> s5 = next(false);
      WatermarkHoldState h5 = s5.state(NS, tag);
      h5.clear();
      h5.add(Instant.ofEpochMilli(700));
      h5.clear();
      WorkItemCommitRequest c5 = commit(s5);
      assertEquals(1, c5.getWatermarkHoldsCount());
      assertTrue(c5.getWatermarkHolds(0).getReset());
      assertTrue(backend.getHolds().isEmpty());
    }
  }

  @Test
  public void testWatermarkHoldUpperBoundDoesNotAnswerRead() {
    StateTag<WatermarkHoldState> tag =
        StateTags.watermarkStateInternal("h", TimestampCombiner.EARLIEST);
    // Seed persisted hold = 500 without caching.
    WindmillStateInternals<String> seed = next(true);
    seed.state(NS, tag).add(Instant.ofEpochMilli(500));
    commit(seed);
    cacheToken++;

    // Cold blind add of 1000 establishes upper bound 1000.
    WindmillStateInternals<String> s1 = next(false);
    s1.state(NS, tag).add(Instant.ofEpochMilli(1000));
    assertEquals(1, commit(s1).getWatermarkHoldsCount());

    // Subsequent add of 1500 >= upper bound 1000 is elided.
    WindmillStateInternals<String> s2 = next(false);
    s2.state(NS, tag).add(Instant.ofEpochMilli(1500));
    assertEquals(0, commit(s2).getWatermarkHoldsCount());

    // Read must still fetch the true backend value (500), not return the upper bound (1000).
    backend.clearRecorded();
    WindmillStateInternals<String> s3 = next(false);
    assertEquals(Instant.ofEpochMilli(500), s3.state(NS, tag).read());
    assertEquals(1, backend.getRecordedRequests().size());
    assertEquals(0, commit(s3).getWatermarkHoldsCount());

    // Subsequent read is now cached (5.1).
    backend.clearRecorded();
    WindmillStateInternals<String> s4 = next(false);
    assertEquals(Instant.ofEpochMilli(500), s4.state(NS, tag).read());
    assertEquals(0, backend.getRecordedRequests().size());
  }

  @Test
  public void testWatermarkHoldElisionLatest() {
    StateTag<WatermarkHoldState> tag =
        StateTags.watermarkStateInternal("hl", TimestampCombiner.LATEST);
    WindmillStateInternals<String> s1 = next(true);
    s1.state(NS, tag).add(Instant.ofEpochMilli(1000));
    assertEquals(1, commit(s1).getWatermarkHoldsCount());

    // Earlier timestamp does not change LATEST -> elided.
    WindmillStateInternals<String> s2 = next(false);
    s2.state(NS, tag).add(Instant.ofEpochMilli(500));
    assertEquals(0, commit(s2).getWatermarkHoldsCount());

    // Later timestamp updates LATEST -> sent.
    WindmillStateInternals<String> s3 = next(false);
    s3.state(NS, tag).add(Instant.ofEpochMilli(2000));
    WorkItemCommitRequest c3 = commit(s3);
    assertEquals(1, c3.getWatermarkHoldsCount());
    assertEquals(2_000_000L, c3.getWatermarkHolds(0).getTimestamps(0));

    // Clear + same timestamp -> elided.
    WindmillStateInternals<String> s4 = next(false);
    WatermarkHoldState h4 = s4.state(NS, tag);
    h4.clear();
    h4.add(Instant.ofEpochMilli(2000));
    assertEquals(0, commit(s4).getWatermarkHoldsCount());
  }

  @Test
  public void testKillSwitchDisablesWriteElision() {
    cache = WindmillStateCache.builder().setSizeMb(16).setEnableWriteElision(false).build();
    WindmillStateInternals<String> s = next(true);
    s.state(NS, VAL).clear();
    s.state(NS, BAG).clear();
    WorkItemCommitRequest c = commit(s);
    assertEquals(1, c.getValueUpdatesCount());
    assertEquals(1, c.getBagUpdatesCount());
    assertThat(backend.getValues().keySet(), containsInAnyOrder());
  }

  @Test
  public void testCombiningReadOnlyDoesNotWrite() {
    StateTag<CombiningState<Integer, int[], Integer>> tag =
        StateTags.combiningValueFromInputInternal("sum", VarIntCoder.of(), Sum.ofIntegers());
    // Reading an empty combining cell sends nothing and stays isEmpty() == true.
    WindmillStateInternals<String> s1 = next(true);
    CombiningState<Integer, int[], Integer> c1 = s1.state(NS, tag);
    assertEquals(Integer.valueOf(0), c1.read());
    assertEquals(Integer.valueOf(0), c1.read());
    assertTrue(c1.isEmpty().read());
    assertEquals(0, commit(s1).getBagUpdatesCount());
    assertTrue(backend.getBags().isEmpty());

    // Add once -> writes 1 accumulator.
    WindmillStateInternals<String> s2 = next(false);
    s2.state(NS, tag).add(10);
    assertEquals(1, commit(s2).getBagUpdatesCount());

    // Read-only (twice) on single-accumulator bag -> sends nothing, no double-merge.
    WindmillStateInternals<String> s3 = next(false);
    CombiningState<Integer, int[], Integer> c3 = s3.state(NS, tag);
    assertEquals(Integer.valueOf(10), c3.read());
    assertEquals(Integer.valueOf(10), c3.read());
    assertFalse(c3.isEmpty().read());
    assertEquals(0, commit(s3).getBagUpdatesCount());

    // Read then add -> rewrites compacted sum.
    WindmillStateInternals<String> s4 = next(false);
    CombiningState<Integer, int[], Integer> c4 = s4.state(NS, tag);
    assertEquals(Integer.valueOf(10), c4.read());
    c4.add(5);
    assertEquals(Integer.valueOf(15), c4.read());
    WorkItemCommitRequest req4 = commit(s4);
    assertEquals(1, req4.getBagUpdatesCount());
    assertTrue(req4.getBagUpdates(0).getDeleteAll());
    assertEquals(1, req4.getBagUpdates(0).getValuesCount());

    // Blind-append a second accumulator from a cold cache -> reading compacts once, next read
    // sends nothing.
    WindmillStateInternals.COMPACT_NOW.set(() -> false);
    try {
      cacheToken++;
      WindmillStateInternals<String> s5 = next(false);
      s5.state(NS, tag).add(7);
      WorkItemCommitRequest req5 = commit(s5);
      assertEquals(1, req5.getBagUpdatesCount());
      assertFalse(req5.getBagUpdates(0).getDeleteAll());

      WindmillStateInternals<String> s6 = next(false);
      CombiningState<Integer, int[], Integer> c6 = s6.state(NS, tag);
      assertEquals(Integer.valueOf(22), c6.read());
      assertEquals(Integer.valueOf(22), c6.read());
      WorkItemCommitRequest req6 = commit(s6);
      assertEquals(1, req6.getBagUpdatesCount());
      assertTrue(req6.getBagUpdates(0).getDeleteAll());
      assertEquals(1, req6.getBagUpdates(0).getValuesCount());

      WindmillStateInternals<String> s7 = next(false);
      assertEquals(Integer.valueOf(22), s7.state(NS, tag).read());
      assertEquals(0, commit(s7).getBagUpdatesCount());
    } finally {
      WindmillStateInternals.COMPACT_NOW.remove();
    }
  }

  @Test
  public void testTwoPhasePersistBatchesOrderedListAndHoldReads() {
    StateTag<OrderedListState<String>> ol1 = StateTags.orderedList("ol1", StringUtf8Coder.of());
    StateTag<OrderedListState<String>> ol2 = StateTags.orderedList("ol2", StringUtf8Coder.of());
    StateTag<WatermarkHoldState> hl1 =
        StateTags.watermarkStateInternal("hl1", TimestampCombiner.LATEST);
    StateTag<WatermarkHoldState> hl2 =
        StateTags.watermarkStateInternal("hl2", TimestampCombiner.LATEST);
    StateTag<CombiningState<Integer, int[], Integer>> c1 =
        StateTags.combiningValueFromInputInternal("c1", VarIntCoder.of(), Sum.ofIntegers());
    StateTag<CombiningState<Integer, int[], Integer>> c2 =
        StateTags.combiningValueFromInputInternal("c2", VarIntCoder.of(), Sum.ofIntegers());

    WindmillStateInternals.COMPACT_NOW.set(() -> true);
    try {
      WindmillStateInternals<String> s = next(false);
      s.state(NS, ol1).add(TimestampedValue.of("a", Instant.ofEpochMilli(100)));
      s.state(NS, ol2).add(TimestampedValue.of("b", Instant.ofEpochMilli(200)));
      s.state(NS, hl1).add(Instant.ofEpochMilli(300));
      s.state(NS, hl2).add(Instant.ofEpochMilli(400));
      s.state(NS, c1).add(1);
      s.state(NS, c2).add(2);
      backend.clearRecorded();
      commit(s);
      // All persist-time reads (both IdTrackers, both LATEST holds, and both combining bags)
      // must share a single GetData RPC round.
      assertEquals(1, backend.getRecordedRequests().size());
    } finally {
      WindmillStateInternals.COMPACT_NOW.remove();
    }
  }

  private static String repeatChar(char c, int count) {
    char[] arr = new char[count];
    java.util.Arrays.fill(arr, c);
    return new String(arr);
  }

  @Test
  public void testPerCellBudgetsKeepSiblingCached() {
    cache.setMaxCachedEntryBytesOverride(2_000L);
    StateTag<ValueState<String>> small = StateTags.value("small", StringUtf8Coder.of());
    StateTag<ValueState<String>> bigVal = StateTags.value("bigVal", StringUtf8Coder.of());
    StateTag<BagState<String>> bigBag = StateTags.bag("bigBag", StringUtf8Coder.of());
    String bigV = repeatChar('v', 1_500);
    String bigB = repeatChar('b', 1_500);

    WindmillStateInternals<String> s1 = next(true);
    s1.state(NS, small).write("ok");
    s1.state(NS, bigVal).write(bigV);
    s1.state(NS, bigBag).add(bigB);
    commit(s1);

    backend.clearRecorded();
    WindmillStateInternals<String> s2 = next(false);
    // Small sibling remains cached despite oversized value and bag in the same namespace.
    assertEquals("ok", s2.state(NS, small).read());
    assertEquals(0, backend.getRecordedRequests().size());
    // Oversized value and bag were dropped individually and refetch on read.
    assertEquals(bigV, s2.state(NS, bigVal).read());
    assertEquals(1, backend.getRecordedRequests().size());
    assertEquals(bigB, s2.state(NS, bigBag).read().iterator().next());
    assertEquals(2, backend.getRecordedRequests().size());
  }

  @Test
  public void testMultimapPerCellBudgetEvictsLruEntries() {
    cache = WindmillStateCache.builder().setSizeMb(16).setMaxCachedEntryBytes(2_000L).build();
    StateTag<MultimapState<String, String>> mmTag =
        StateTags.multimap("mm", StringUtf8Coder.of(), StringUtf8Coder.of());
    String v1 = repeatChar('a', 200);
    String v2 = repeatChar('b', 200);
    String v3 = repeatChar('c', 200);

    WindmillStateInternals<String> s1 = next(true);
    MultimapState<String, String> mm1 = s1.state(NS, mmTag);
    mm1.put("k1", v1);
    mm1.put("k2", v2);
    commit(s1);

    // Touch k1 so k2 becomes least-recently used, then insert k3 to push over the ~900 B budget.
    WindmillStateInternals<String> s2 = next(false);
    MultimapState<String, String> mm2 = s2.state(NS, mmTag);
    assertEquals(v1, mm2.get("k1").read().iterator().next());
    mm2.put("k3", v3);
    commit(s2);

    backend.clearRecorded();
    WindmillStateInternals<String> s3 = next(false);
    MultimapState<String, String> mm3 = s3.state(NS, mmTag);
    assertEquals(v1, mm3.get("k1").read().iterator().next());
    assertEquals(v3, mm3.get("k3").read().iterator().next());
    assertEquals(0, backend.getRecordedRequests().size());
    assertEquals(v2, mm3.get("k2").read().iterator().next());
    assertEquals(1, backend.getRecordedRequests().size());
  }

  @Test
  public void testExpiredEmptyWindowEvictedButLiveAndGlobalRetained() {
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(100));
    StateNamespace wns = StateNamespaces.window(IntervalWindow.getCoder(), w);

    // Populate both namespaces as known-empty while window is live.
    WindmillStateInternals<String> s1 = next(true, Instant.ofEpochMilli(50));
    assertNull(s1.state(NS, VAL).read());
    assertNull(s1.state(wns, VAL).read());
    commit(s1);

    // At maxTimestamp (99), window is not yet past watermark -> retained.
    backend.clearRecorded();
    WindmillStateInternals<String> s2 = next(false, Instant.ofEpochMilli(99));
    assertNull(s2.state(wns, VAL).read());
    assertEquals(0, backend.getRecordedRequests().size());
    commit(s2);

    // Past maxTimestamp (100) -> window entry is evicted on persist, while global is kept.
    backend.clearRecorded();
    WindmillStateInternals<String> s3 = next(false, Instant.ofEpochMilli(100));
    assertNull(s3.state(wns, VAL).read());
    assertNull(s3.state(NS, VAL).read());
    assertEquals(0, backend.getRecordedRequests().size());
    commit(s3);

    backend.clearRecorded();
    WindmillStateInternals<String> s4 = next(false, Instant.ofEpochMilli(100));
    assertNull(s4.state(NS, VAL).read());
    assertEquals(0, backend.getRecordedRequests().size());
    assertNull(s4.state(wns, VAL).read());
    assertEquals(1, backend.getRecordedRequests().size());
  }

  @Test
  public void testBagSnapshotIsolationOnConcurrentAddAndPromotion() {
    // Start with 1 persisted element (inline single in ConcatIterables), then append while
    // iterating across both localAdditions and ConcatIterables promotion.
    WindmillStateInternals<String> s1 = next(true);
    s1.state(NS, BAG).add("p1");
    commit(s1);

    WindmillStateInternals<String> s2 = next(false);
    BagState<String> b2 = s2.state(NS, BAG);
    b2.add("l1");
    Iterable<String> snap = b2.read();
    b2.add("l2");
    java.util.Iterator<String> it = snap.iterator();
    assertTrue(it.hasNext());
    assertEquals("p1", it.next());
    b2.add("l3");
    assertTrue(it.hasNext());
    assertEquals("l1", it.next());
    assertFalse(it.hasNext());
    commit(s2);

    // Promote ConcatIterables from 1 segment to 2 segments via persist while keeping snapshot.
    ConcatIterables<String> ci = new ConcatIterables<>();
    ci.extendWith(java.util.Collections.singletonList("a"));
    Iterable<String> ciSnap1 = ci.snapshot();
    ci.extendWith(java.util.Collections.singletonList("b"));
    Iterable<String> ciSnap2 = ci.snapshot();
    ci.extendWith(java.util.Collections.singletonList("c"));
    assertThat(ciSnap1, contains("a"));
    assertThat(ciSnap2, contains("a", "b"));
    assertThat(ci, contains("a", "b", "c"));
  }

  @Test
  public void testPagingIterableDefersPageTwoUntilExhausted() {
    WindmillStateInternals<String> s1 = next(true);
    BagState<String> b1 = s1.state(NS, BAG);
    b1.add("e1");
    b1.add("e2");
    b1.add("e3");
    commit(s1);

    cacheToken++;
    backend.setMaxBagElementsPerPage(1);
    backend.clearRecorded();
    WindmillStateInternals<String> s2 = next(false);
    java.util.Iterator<String> it = s2.state(NS, BAG).read().iterator();
    assertEquals(1, backend.getRecordedRequests().size());
    assertEquals("e1", it.next());
    // Still only 1 fetch round until page 1 is exhausted and next element is requested.
    assertEquals(1, backend.getRecordedRequests().size());
    assertEquals("e2", it.next());
    assertEquals(2, backend.getRecordedRequests().size());
    assertEquals("e3", it.next());
    assertEquals(3, backend.getRecordedRequests().size());
    assertFalse(it.hasNext());
  }

  @Test
  public void testValueReadOnlySkipsReEncodingOnPersist() {
    java.util.concurrent.atomic.AtomicInteger encodeCount =
        new java.util.concurrent.atomic.AtomicInteger();
    org.apache.beam.sdk.coders.Coder<String> countingCoder =
        new org.apache.beam.sdk.coders.AtomicCoder<String>() {
          @Override
          public void encode(String value, java.io.OutputStream outStream)
              throws java.io.IOException {
            encodeCount.incrementAndGet();
            StringUtf8Coder.of().encode(value, outStream);
          }

          @Override
          public String decode(java.io.InputStream inStream) throws java.io.IOException {
            return StringUtf8Coder.of().decode(inStream);
          }
        };
    StateTag<ValueState<String>> tag = StateTags.value("cv", countingCoder);
    WindmillStateInternals<String> s1 = next(true);
    s1.state(NS, tag).write("hello");
    commit(s1);
    assertEquals(1, encodeCount.get());

    // Cold read + persist must reuse decoded byte length without invoking coder.encode again.
    cacheToken++;
    WindmillStateInternals<String> s2 = next(false);
    assertEquals("hello", s2.state(NS, tag).read());
    commit(s2);
    assertEquals(1, encodeCount.get());
  }
}
