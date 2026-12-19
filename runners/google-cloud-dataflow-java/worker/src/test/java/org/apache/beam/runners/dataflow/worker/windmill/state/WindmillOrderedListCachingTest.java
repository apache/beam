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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import com.google.common.util.concurrent.Futures;
import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaceForTest;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.WindmillStateTestUtils;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.KeyedGetDataRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.KeyedGetDataResponse;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.SortedListEntry;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.SortedListRange;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListDeleteRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListFetchRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListFetchResponse;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListInsertRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagSortedListUpdateRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagValue;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItemCommitRequest;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.hamcrest.Matchers;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/** End-to-end caching tests for {@link WindmillOrderedList} and {@link WindmillStateCache}. */
@RunWith(JUnit4.class)
public class WindmillOrderedListCachingTest {
  private static final StateNamespace NAMESPACE = new StateNamespaceForTest("ns");
  private static final String STATE_FAMILY = "family";
  private static final String COMPUTATION = "comp";
  private static final ByteString KEY_BYTES = ByteString.copyFrom("key", StandardCharsets.UTF_8);
  private static final long SHARDING_KEY = 42L;
  private static final StateTag<OrderedListState<String>> LIST_ADDR =
      StateTags.orderedList("orderedList", StringUtf8Coder.of());
  private static final StateTag<OrderedListState<String>> LIST_B_ADDR =
      StateTags.orderedList("orderedListB", StringUtf8Coder.of());
  private static final StateTag<ValueState<String>> SIBLING_VALUE_ADDR =
      StateTags.value("siblingVal", StringUtf8Coder.of());

  @Mock private WindmillStateReader mockReader;
  @Mock private Supplier<Closeable> readStateSupplier;

  private WindmillStateCache cache;
  private long workToken = 0;

  private static ByteString userKey(String id) {
    return ByteString.copyFromUtf8(NAMESPACE.stringKey() + "+u" + id);
  }

  private static ByteString systemKey(String id) {
    return ByteString.copyFromUtf8(NAMESPACE.stringKey() + "+s" + id);
  }

  private static long secUs(long seconds) {
    return seconds * 1_000_000L;
  }

  private static TimestampedValue<String> tvSec(String val, long seconds) {
    return TimestampedValue.of(val, Instant.ofEpochSecond(seconds));
  }

  private static WeightedList<TimestampedValue<String>> weighted(
      long weightPerElem, TimestampedValue<String>... elems) {
    WeightedList<TimestampedValue<String>> list = WeightedList.withElementWeights(elems.length);
    for (TimestampedValue<String> elem : elems) {
      list.addWeighted(elem, weightPerElem);
    }
    return list;
  }

  private static WorkItemCommitRequest persistAndFlushCache(
      WindmillStateInternals<String> internals) {
    WorkItemCommitRequest.Builder builder = WorkItemCommitRequest.newBuilder();
    internals.persist(builder);
    return builder.buildPartial();
  }

  private WindmillStateCache.ForKeyAndFamily currentKeyCache(WindmillStateCache targetCache) {
    workToken++;
    return targetCache
        .forComputation(COMPUTATION)
        .forKey(WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY), 7L, workToken)
        .forFamily(STATE_FAMILY);
  }

  private MockWorkItemHarness newMockWorkItem(boolean isNewKey) {
    WindmillStateCache.ForKeyAndFamily keyCache = currentKeyCache(cache);
    WindmillStateInternals<String> internals =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            isNewKey,
            keyCache,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    return new MockWorkItemHarness(internals);
  }

  private WorkItemHarness newWorkItem(
      WindmillStateCache targetCache, FakeWindmillBackend fakeBackend, boolean isNewKey) {
    WindmillStateCache.ForKeyAndFamily keyCache = currentKeyCache(targetCache);
    WindmillStateReader realReader =
        WindmillStateReader.forTesting(
            fakeBackend::handleGetData, KEY_BYTES, SHARDING_KEY, workToken);
    WindmillStateInternals<String> internals =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            realReader,
            isNewKey,
            keyCache,
            WindmillTagEncodingV1.instance(),
            () -> () -> {});
    return new WorkItemHarness(targetCache, internals, fakeBackend);
  }

  private WorkItemHarness newWorkItem(FakeWindmillBackend fakeBackend, boolean isNewKey) {
    return newWorkItem(cache, fakeBackend, isNewKey);
  }

  private void stubEmptyIdTrackerReads() {
    when(mockReader.valueFuture(
            systemKey("orderedList" + IdTracker.IDS_AVAILABLE_STR),
            STATE_FAMILY,
            IdTracker.IDS_AVAILABLE_CODER))
        .thenReturn(Futures.immediateFuture(null));
    when(mockReader.valueFuture(
            systemKey("orderedList" + IdTracker.DELETIONS_STR),
            STATE_FAMILY,
            IdTracker.SUBRANGE_DELETIONS_CODER))
        .thenReturn(Futures.immediateFuture(null));
  }

  @Before
  public void setUp() {
    MockitoAnnotations.initMocks(this);
    cache = WindmillStateCache.builder().setSizeMb(64).build();
  }

  @After
  public void tearDown() throws Exception {
    WindmillStateTestUtils.assertNoReference(cache, WindmillStateReader.class);
    WindmillStateTestUtils.assertNoReference(cache, CachingStateTable.class);
  }

  @Test
  public void testNewKeyFifoWriteAndDrainZeroReadsAcrossWorkItems() {
    MockWorkItemHarness wi1 = newMockWorkItem(true);
    wi1.state().add(tvSec("e1", 10));
    wi1.state().add(tvSec("e2", 20));
    WorkItemCommitRequest commit1 = wi1.persist();
    assertEquals(1, commit1.getSortedListUpdatesCount());
    assertEquals(2, commit1.getSortedListUpdates(0).getInserts(0).getEntriesCount());
    assertEquals(0L, commit1.getSortedListUpdates(0).getInserts(0).getEntries(0).getId());
    assertEquals(1L, commit1.getSortedListUpdates(0).getInserts(0).getEntries(1).getId());
    verifyNoInteractions(mockReader);

    // Work item 2: watermark timer drains [0, 15s), clears [0, 15s), adds e3@30s.
    MockWorkItemHarness wi2 = newMockWorkItem(false);
    assertThat(
        wi2.state().readRange(Instant.EPOCH, Instant.ofEpochSecond(15)),
        Matchers.contains(tvSec("e1", 10)));
    wi2.state().clearRange(Instant.EPOCH, Instant.ofEpochSecond(15));
    wi2.state().add(tvSec("e3", 30));
    WorkItemCommitRequest commit2 = wi2.persist();
    // IdTracker must have been re-bound to wi2's derivedStateTable and assign id=2 (no collision!).
    assertEquals(1, commit2.getSortedListUpdatesCount());
    assertEquals(2L, commit2.getSortedListUpdates(0).getInserts(0).getEntries(0).getId());
    verifyNoInteractions(mockReader);

    // Work item 3: pure read-only hit -> 0 Windmill RPCs and 0 commit updates (IdTracker
    // untouched).
    MockWorkItemHarness wi3 = newMockWorkItem(false);
    assertFalse(wi3.state().isEmpty().read());
    assertThat(wi3.state().read(), Matchers.contains(tvSec("e2", 20), tvSec("e3", 30)));
    WorkItemCommitRequest commit3 = wi3.persist();
    assertEquals(0, commit3.getSortedListUpdatesCount());
    assertEquals(0, commit3.getValueUpdatesCount());
    verifyNoInteractions(mockReader);
  }

  @Test
  public void testSlidingWindowPartialCacheHitAcrossWorkItems() {
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(10), secUs(20)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("a", 12), tvSec("b", 18))));

    MockWorkItemHarness wi1 = newMockWorkItem(false);
    assertThat(
        wi1.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(20)),
        Matchers.contains(tvSec("a", 12), tvSec("b", 18)));
    WorkItemCommitRequest commit1 = wi1.persist();
    assertEquals(0, commit1.getSortedListUpdatesCount());

    // Work item 2: sliding window [15s, 25s) -> only fetches missing delta [20s, 25s)!
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(20), secUs(25)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("c", 22))));

    MockWorkItemHarness wi2 = newMockWorkItem(false);
    assertThat(
        wi2.state().readRange(Instant.ofEpochSecond(15), Instant.ofEpochSecond(25)),
        Matchers.contains(tvSec("b", 18), tvSec("c", 22)));
    wi2.persist();

    // Work item 3: full [10s, 25s) is now a 100% cache hit!
    MockWorkItemHarness wi3 = newMockWorkItem(false);
    assertThat(
        wi3.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(25)),
        Matchers.contains(tvSec("a", 12), tvSec("b", 18), tvSec("c", 22)));
    wi3.persist();

    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(secUs(10), secUs(20)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(secUs(20), secUs(25)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
    verifyNoMoreInteractions(mockReader);
  }

  @Test
  public void testMultiRangeFetchWithLargeCachedMiddle() {
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(10), secUs(20)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(100_000, tvSec("middle", 15))));

    MockWorkItemHarness wi1 = newMockWorkItem(false);
    assertThat(
        wi1.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(20)),
        Matchers.contains(tvSec("middle", 15)));
    wi1.persist();

    ImmutableList<Range<Long>> expectedGaps =
        ImmutableList.of(
            Range.closedOpen(secUs(0), secUs(10)), Range.closedOpen(secUs(20), secUs(30)));
    when(mockReader.orderedListFuture(
            expectedGaps, userKey("orderedList"), STATE_FAMILY, StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("left", 5), tvSec("right", 25))));

    MockWorkItemHarness wi2 = newMockWorkItem(false);
    assertThat(
        wi2.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30)),
        Matchers.contains(tvSec("left", 5), tvSec("middle", 15), tvSec("right", 25)));
    wi2.persist();

    verify(mockReader, times(1))
        .orderedListFuture(
            expectedGaps, userKey("orderedList"), STATE_FAMILY, StringUtf8Coder.of());
  }

  @Test
  public void testColdFrontierRecoveryAfterEviction() {
    stubEmptyIdTrackerReads();

    MockWorkItemHarness wi1 = newMockWorkItem(false);
    wi1.state().add(tvSec("e1", 10));
    wi1.state().add(tvSec("e2", 20));
    wi1.persist();

    when(mockReader.orderedListFuture(
            Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("e1", 10), tvSec("e2", 20))));

    MockWorkItemHarness wi2 = newMockWorkItem(false);
    assertThat(
        wi2.state().readRange(null, Instant.ofEpochSecond(15)), Matchers.contains(tvSec("e1", 10)));
    wi2.state().clearRange(Instant.EPOCH, Instant.ofEpochSecond(15));
    wi2.persist();

    MockWorkItemHarness wi3 = newMockWorkItem(false);
    wi3.state().add(tvSec("e3", 25));
    assertThat(
        wi3.state().readRange(null, Instant.ofEpochSecond(30)),
        Matchers.contains(tvSec("e2", 20), tvSec("e3", 25)));
    wi3.persist();

    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
  }

  @Test
  public void testPrefixReadFromTimestampMinValueLeavesNoUncachedSliver() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    wi1.state().add(tvSec("e1", 10));
    wi1.state().add(tvSec("e2", 20));
    wi1.persistAndCommit();
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    // Cold uncached add triggers frontier recovery on the next prefix drain.
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    wi2.state().add(tvSec("e3", 30));
    wi2.persistAndCommit();

    // Drain using BoundedWindow.TIMESTAMP_MIN_VALUE (not null) -> recovers FULL_RANGE including
    // below TIMESTAMP_MIN_VALUE with no uncached 808 us sliver.
    int fetchesBefore = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertThat(
        wi3.state().readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, Instant.ofEpochSecond(15)),
        Matchers.contains(tvSec("e1", 10)));
    wi3.persistAndCommit();
    assertEquals(fetchesBefore + 1, fakeBackend.totalSortedListFetches);

    // Subsequent isEmpty() and full read() must hit cache with 0 additional RPCs!
    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertFalse(wi4.state().isEmpty().read());
    assertThat(
        wi4.state().read(), Matchers.contains(tvSec("e1", 10), tvSec("e2", 20), tvSec("e3", 30)));
    wi4.persistAndCommit();
    assertEquals(fetchesBefore + 1, fakeBackend.totalSortedListFetches);
  }

  @Test
  public void testFrontierProbeTruncationStopsAtLimitAndBacksOff() {
    stubEmptyIdTrackerReads();

    MockWorkItemHarness wi1 = newMockWorkItem(false);
    wi1.state().add(tvSec("e1", 5));
    wi1.persist();

    AtomicInteger elementsRead = new AtomicInteger(0);
    Iterable<TimestampedValue<String>> nonWeightedLazy =
        () ->
            new Iterator<TimestampedValue<String>>() {
              private final List<TimestampedValue<String>> data =
                  ImmutableList.of(tvSec("e1", 5), tvSec("e2", 15), tvSec("e3", 25));
              private int idx = 0;

              @Override
              public boolean hasNext() {
                return idx < data.size();
              }

              @Override
              public TimestampedValue<String> next() {
                elementsRead.incrementAndGet();
                return data.get(idx++);
              }
            };

    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(0), WindmillOrderedList.MAX_TS_MICROS),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(nonWeightedLazy));

    MockWorkItemHarness wi2 = newMockWorkItem(false);
    assertThat(
        wi2.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("e1", 5)));
    assertEquals(2, elementsRead.get());
    wi2.persist();

    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(0), secUs(10)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("e1", 5))));

    MockWorkItemHarness wi3 = newMockWorkItem(false);
    assertThat(
        wi3.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("e1", 5)));
    wi3.persist();

    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(secUs(0), secUs(10)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
  }

  @Test
  public void testSnapshotIsolationAcrossMutationsInSameWorkItem() {
    MockWorkItemHarness wi1 = newMockWorkItem(true);
    wi1.state().add(tvSec("a", 1));
    wi1.state().add(tvSec("b", 2));
    wi1.persist();

    MockWorkItemHarness wi2 = newMockWorkItem(false);
    OrderedListState<String> list2 = wi2.state();
    list2.add(tvSec("c", 3));
    Iterable<TimestampedValue<String>> snapshot =
        list2.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10));

    list2.add(tvSec("d", 4));
    list2.clearRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(5));
    list2.clear();

    assertThat(snapshot, Matchers.contains(tvSec("a", 1), tvSec("b", 2), tvSec("c", 3)));
    wi2.persist();
  }

  @Test
  public void testEdgeTrimmingRespectsMaxCachedEntryBytes() {
    cache = WindmillStateCache.builder().setSizeMb(64).setMaxCachedEntryBytes(4096).build();

    MockWorkItemHarness wi1 = newMockWorkItem(true);
    String payload = String.join("", Collections.nCopies(200, "x"));
    for (int i = 1; i <= 30; i++) {
      wi1.state().add(tvSec(payload + i, i));
    }
    wi1.persist();

    assertTrue(cache.getWeight() > 0);
    assertTrue(cache.getWeight() <= 4096);

    MockWorkItemHarness wi2 = newMockWorkItem(false);
    assertThat(
        wi2.state().readRange(Instant.ofEpochSecond(29), Instant.ofEpochSecond(31)),
        Matchers.contains(tvSec(payload + 29, 29), tvSec(payload + 30, 30)));
    wi2.persist();
    verifyNoInteractions(mockReader);

    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(0), secUs(2)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(210, tvSec(payload + 1, 1))));
    MockWorkItemHarness wi3 = newMockWorkItem(false);
    assertThat(
        wi3.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(2)),
        Matchers.contains(tvSec(payload + 1, 1)));
    wi3.persist();
    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(secUs(0), secUs(2)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
  }

  @Test
  public void testTrimToEmptyReclaimsWeightAndPreservesSiblingState() {
    cache = WindmillStateCache.builder().setSizeMb(16).setMaxCachedEntryBytes(10_000).build();
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    String largeVal = String.join("", Collections.nCopies(2_000, "z"));

    // Populate ordered list + sibling ValueState in the same namespace.
    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    wi1.state().add(tvSec(largeVal, 10));
    wi1.internals.state(NAMESPACE, SIBLING_VALUE_ADDR).write("sibling_ok");
    wi1.persistAndCommit();
    long weightWithList = cache.getWeight();
    assertTrue(weightWithList > 2_000);

    // Lower maxCachedEntryBytes so ordered list trims to empty (effective cap < MIN_USABLE_CACHE)
    // while sibling ValueState still fits cleanly.
    cache.setMaxCachedEntryBytesOverride(900);
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    assertEquals("sibling_ok", wi2.internals.state(NAMESPACE, SIBLING_VALUE_ADDR).read());
    wi2.state().isEmpty().read(); // Binds ordered list so persistDirectly trims & removes it.
    wi2.persistAndCommit();

    // Phantom weight from the trimmed ordered list must be reclaimed so sibling ValueState stays
    // cached (not evicted by stale weight pushing StateCacheEntry over 900 bytes!).
    assertTrue(cache.getWeight() > 0);
    assertTrue(cache.getWeight() < weightWithList);

    // Verify sibling ValueState is still served from cache with 0 value RPCs.
    int valueFetchesBefore = fakeBackend.totalValueFetches;
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertEquals("sibling_ok", wi3.internals.state(NAMESPACE, SIBLING_VALUE_ADDR).read());
    wi3.persistAndCommit();
    assertEquals(valueFetchesBefore, fakeBackend.totalValueFetches);
  }

  @Test
  public void testTwoOrderedListsInSameNamespaceRespectMaxCachedEntryBytesWithoutThrashing() {
    cache = WindmillStateCache.builder().setSizeMb(16).setMaxCachedEntryBytes(8192).build();
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    String pad = String.join("", Collections.nCopies(250, "q"));

    // Populate TWO OrderedListStates in the same namespace beyond 4 KB each.
    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> listA = wi1.internals.state(NAMESPACE, LIST_ADDR);
    OrderedListState<String> listB = wi1.internals.state(NAMESPACE, LIST_B_ADDR);
    for (int i = 1; i <= 25; i++) {
      listA.add(tvSec(pad + "_a_" + i, i));
      listB.add(tvSec(pad + "_b_" + i, i));
    }
    wi1.persistAndCommit();

    // Both lists must fit jointly under 8192 without triggering whole-namespace invalidation!
    assertTrue(cache.getWeight() > 0);
    assertTrue(cache.getWeight() <= 8192);

    // Hot tails of BOTH lists must be served from cache with 0 Windmill RPCs!
    int fetchesBefore = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    assertThat(
        wi2.internals
            .state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(25), Instant.ofEpochSecond(26)),
        Matchers.contains(tvSec(pad + "_a_25", 25)));
    assertThat(
        wi2.internals
            .state(NAMESPACE, LIST_B_ADDR)
            .readRange(Instant.ofEpochSecond(25), Instant.ofEpochSecond(26)),
        Matchers.contains(tvSec(pad + "_b_25", 25)));
    wi2.persistAndCommit();
    assertEquals(fetchesBefore, fakeBackend.totalSortedListFetches);
  }

  @Test
  public void testFifoWatermarkDrainWithPostEpochTimestampsPreservesWriteFrontier() {
    cache = WindmillStateCache.builder().setSizeMb(16).setMaxCachedEntryBytes(6144).build();
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    long baseSec = 1_770_000_000L; // Year 2026 epoch seconds.
    String pad = String.join("", Collections.nCopies(300, "f"));

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    for (int i = 1; i <= 20; i++) {
      wi1.state().add(tvSec(pad + "_" + i, baseSec + i));
    }
    wi1.persistAndCommit();

    // Watermark prefix drain readRange(null, baseSec + 18) with post-epoch timestamps must anchor
    // at watermark (not negative millennia) and preserve the newest write frontier (baseSec + 20)!
    int fetchesBefore = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    wi2.state().readRange(null, Instant.ofEpochSecond(baseSec + 18));
    wi2.state().add(tvSec(pad + "_21", baseSec + 21));
    wi2.persistAndCommit();

    // Reading the newly appended frontier entry must be a 0-RPC cache hit!
    int fetchesAfterDrain = fakeBackend.totalSortedListFetches;
    assertTrue(fetchesAfterDrain >= fetchesBefore);
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertThat(
        wi3.state()
            .readRange(Instant.ofEpochSecond(baseSec + 20), Instant.ofEpochSecond(baseSec + 22)),
        Matchers.contains(tvSec(pad + "_20", baseSec + 20), tvSec(pad + "_21", baseSec + 21)));
    wi3.persistAndCommit();
    assertEquals(fetchesAfterDrain, fakeBackend.totalSortedListFetches);
  }

  /**
   * Randomized differential test exercising real {@link WindmillStateReader} (including multi-range
   * {@code fetch_ranges} and pagination), real {@link WindmillStateCache} with tight byte limits
   * and random evictions, real {@link IdTracker} persistence + ID uniqueness verification, and all
   * {@link OrderedListState} operations across 300 work items against a reference in-memory model.
   */
  @Test
  public void testRandomizedDifferentialAgainstReferenceModel() throws Exception {
    FakeWindmillBackend fakeBackend =
        runRandomizedDifferential(
            /* seed= */ 0xBEEF1234L,
            /* workItems= */ 300,
            /* cacheSizeMb= */ 8,
            /* maxCachedEntryBytes= */ 4096,
            /* maxEntriesPerPage= */ 4,
            WorkloadProfile.MIXED_GENERAL,
            /* allowAborts= */ false);
    assertTrue("Expected paginated fetches to be exercised", fakeBackend.paginatedFetches > 0);
  }

  @Test
  public void testRandomizedDifferentialUltraTightAndDisabledCacheCaps() throws Exception {
    // Tight 2048-byte ceiling forces aggressive edge trimming on almost every insert and read under
    // heavy duplicate timestamps.
    FakeWindmillBackend tightBackend =
        runRandomizedDifferential(
            /* seed= */ 0xCAFE1111L,
            /* workItems= */ 250,
            /* cacheSizeMb= */ 8,
            /* maxCachedEntryBytes= */ 2048,
            /* maxEntriesPerPage= */ 3,
            WorkloadProfile.HEAVY_DUPLICATES_TIGHT_CAP,
            /* allowAborts= */ false);
    assertTrue("Expected paginated fetches under tight cap", tightBackend.paginatedFetches > 0);

    // Tiny 256-byte ceiling (below MIN_USABLE_CACHE_BYTES) exercises repeated trim-to-empty removal
    // from WindmillStateCache without stale weights.
    runRandomizedDifferential(
        /* seed= */ 0xCAFE3333L,
        /* workItems= */ 100,
        /* cacheSizeMb= */ 8,
        /* maxCachedEntryBytes= */ 256,
        /* maxEntriesPerPage= */ 3,
        WorkloadProfile.MIXED_GENERAL,
        /* allowAborts= */ false);

    // Zero cache entry limit disables caching completely.
    WindmillStateCache zeroCache =
        WindmillStateCache.builder().setSizeMb(8).setMaxCachedEntryBytes(0).build();
    runRandomizedDifferentialWithCache(
        zeroCache,
        /* seed= */ 0xCAFE2222L,
        /* workItems= */ 150,
        /* maxEntriesPerPage= */ 3,
        WorkloadProfile.MIXED_GENERAL,
        /* allowAborts= */ false);
    assertEquals(0L, zeroCache.getWeight());
  }

  @Test
  public void testRandomizedDifferentialSlidingWindowAndFifoWorkloads() throws Exception {
    runRandomizedDifferential(
        /* seed= */ 0x511D1E01L,
        /* workItems= */ 300,
        /* cacheSizeMb= */ 8,
        /* maxCachedEntryBytes= */ 3072,
        /* maxEntriesPerPage= */ 5,
        WorkloadProfile.SLIDING_WINDOW_AND_FIFO,
        /* allowAborts= */ false);
  }

  @Test
  public void testRandomizedDifferentialWithMultiRangeFetches() throws Exception {
    // Large payloads (~35 KB each) cross the 64 KB multi-range threshold with 2+ cached entries so
    // randomized wide reads over cached islands exercise real multi-range fetch_ranges RPCs.
    FakeWindmillBackend backend =
        runRandomizedDifferential(
            /* seed= */ 0x7777AAAAAL,
            /* workItems= */ 150,
            /* cacheSizeMb= */ 16,
            /* maxCachedEntryBytes= */ 512L * 1024L,
            /* maxEntriesPerPage= */ 4,
            WorkloadProfile.MULTI_RANGE_HIGH_VOLUME,
            /* allowAborts= */ false);
    assertTrue(
        "Expected randomized multi-range fetches to be exercised", backend.multiRangeFetches > 0);
    assertTrue(
        "Expected randomized paginated fetches to be exercised", backend.paginatedFetches > 0);
  }

  @Test
  public void testRandomizedDifferentialWithSimulatedWorkItemAborts() throws Exception {
    WindmillStateCache localCache =
        WindmillStateCache.builder().setSizeMb(8).setMaxCachedEntryBytes(4096).build();
    FakeWindmillBackend backend =
        runRandomizedDifferentialWithCache(
            localCache,
            /* seed= */ 0xAB077001L,
            /* workItems= */ 200,
            /* maxEntriesPerPage= */ 4,
            WorkloadProfile.MIXED_GENERAL,
            /* allowAborts= */ true);

    // Run one final committed work item to guarantee an active entry, then verify whole-cache
    // leak-freedom across BOTH active and orphaned entries (via cleanupAfterAbort()).
    WorkItemHarness finalWi = newWorkItem(localCache, backend, false);
    finalWi.state().read();
    finalWi.persistAndCommit();
    Object activeEntry =
        currentKeyCache(localCache)
            .get(NAMESPACE, WindmillTagEncodingV1.instance().stateTag(NAMESPACE, LIST_ADDR));
    assertNotNull("Expected active cached entry after final committed read", activeEntry);
    WindmillStateTestUtils.assertNoReference(localCache, WindmillStateReader.class);
    WindmillStateTestUtils.assertNoReference(localCache, CachingStateTable.class);
  }

  private enum WorkloadProfile {
    MIXED_GENERAL,
    HEAVY_DUPLICATES_TIGHT_CAP,
    SLIDING_WINDOW_AND_FIFO,
    MULTI_RANGE_HIGH_VOLUME
  }

  private FakeWindmillBackend runRandomizedDifferential(
      long seed,
      int workItems,
      long cacheSizeMb,
      long maxCachedEntryBytes,
      int maxEntriesPerPage,
      WorkloadProfile profile,
      boolean allowAborts)
      throws Exception {
    WindmillStateCache localCache =
        WindmillStateCache.builder()
            .setSizeMb(cacheSizeMb)
            .setMaxCachedEntryBytes(maxCachedEntryBytes)
            .build();
    FakeWindmillBackend backend =
        runRandomizedDifferentialWithCache(
            localCache, seed, workItems, maxEntriesPerPage, profile, allowAborts);
    WindmillStateTestUtils.assertNoReference(localCache, WindmillStateReader.class);
    WindmillStateTestUtils.assertNoReference(localCache, CachingStateTable.class);
    return backend;
  }

  private FakeWindmillBackend runRandomizedDifferentialWithCache(
      WindmillStateCache targetCache,
      long seed,
      int workItems,
      int maxEntriesPerPage,
      WorkloadProfile profile,
      boolean allowAborts) {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(maxEntriesPerPage);
    NavigableMap<Long, List<String>> referenceModel = new TreeMap<>();
    String largePrefix =
        profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME
            ? String.join("", Collections.nCopies(35_000, "p"))
            : "";

    Random rng = new Random(seed);
    boolean isFirstWorkItem = true;
    int[] valueSeq = new int[] {0};
    long watermarkMs = 0L;

    for (int wi = 0; wi < workItems; wi++) {
      int evictionPeriod = profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME ? 8 : 15;
      if (!isFirstWorkItem && rng.nextInt(evictionPeriod) == 0) {
        targetCache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
      }

      boolean simulateAbort = allowAborts && !isFirstWorkItem && rng.nextInt(12) == 0;
      NavigableMap<Long, List<String>> savedReference =
          simulateAbort ? deepCopyReference(referenceModel) : null;

      WorkItemHarness harness = newWorkItem(targetCache, fakeBackend, isFirstWorkItem);
      isFirstWorkItem = false;

      OrderedListState<String> state = harness.state();
      List<Iterable<TimestampedValue<String>>> savedSnapshots = new ArrayList<>();
      List<List<TimestampedValue<String>>> expectedSnapshots = new ArrayList<>();

      if (profile == WorkloadProfile.SLIDING_WINDOW_AND_FIFO) {
        watermarkMs += rng.nextInt(3);
      }

      int ops =
          profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME
              ? 1 + rng.nextInt(5)
              : 1 + rng.nextInt(8);
      for (int op = 0; op < ops; op++) {
        if (profile == WorkloadProfile.SLIDING_WINDOW_AND_FIFO) {
          runSlidingFifoOp(
              rng, watermarkMs, valueSeq, state, referenceModel, savedSnapshots, expectedSnapshots);
        } else {
          runGeneralOp(
              rng,
              profile,
              largePrefix,
              valueSeq,
              state,
              referenceModel,
              savedSnapshots,
              expectedSnapshots);
        }
      }

      for (int i = 0; i < savedSnapshots.size(); i++) {
        assertSameMultisetPerTimestamp(expectedSnapshots.get(i), savedSnapshots.get(i));
      }

      if (simulateAbort) {
        harness.abortAndInvalidate();
        referenceModel = savedReference;
      } else {
        harness.persistAndCommit();
      }
    }

    return fakeBackend;
  }

  private static void runSlidingFifoOp(
      Random rng,
      long watermarkMs,
      int[] valueSeq,
      OrderedListState<String> state,
      NavigableMap<Long, List<String>> referenceModel,
      List<Iterable<TimestampedValue<String>>> savedSnapshots,
      List<List<TimestampedValue<String>>> expectedSnapshots) {
    int action = rng.nextInt(100);
    if (action < 40) {
      long tsMs = Math.max(0L, watermarkMs + rng.nextInt(18) - 4);
      String val = "s" + valueSeq[0]++;
      state.add(TimestampedValue.of(val, Instant.ofEpochMilli(tsMs)));
      referenceModel.computeIfAbsent(tsMs, k -> new ArrayList<>()).add(val);
    } else if (action < 65) {
      long a = Math.max(0L, watermarkMs - 6 + rng.nextInt(5));
      long b = watermarkMs + 4 + rng.nextInt(10);
      if (rng.nextBoolean()) {
        state.readRangeLater(Instant.ofEpochMilli(a), Instant.ofEpochMilli(b));
      }
      Iterable<TimestampedValue<String>> actualIter =
          state.readRange(Instant.ofEpochMilli(a), Instant.ofEpochMilli(b));
      List<TimestampedValue<String>> expected = readReferenceRange(referenceModel, a, b);
      if (rng.nextInt(4) == 0) {
        savedSnapshots.add(actualIter);
        expectedSnapshots.add(expected);
      } else {
        assertSameMultisetPerTimestamp(expected, actualIter);
      }
    } else if (action < 85) {
      Instant limit = Instant.ofEpochMilli(watermarkMs);
      Iterable<TimestampedValue<String>> drained = state.readRange(null, limit);
      List<TimestampedValue<String>> expected =
          readReferenceRange(referenceModel, Long.MIN_VALUE, watermarkMs);
      assertSameMultisetPerTimestamp(expected, drained);
      if (watermarkMs > 0) {
        state.clearRange(Instant.EPOCH, limit);
        referenceModel.subMap(0L, true, watermarkMs, false).clear();
      }
    } else if (action < 95) {
      assertEquals(referenceModel.isEmpty(), state.isEmpty().read());
    } else {
      state.clear();
      referenceModel.clear();
    }
  }

  private static void runGeneralOp(
      Random rng,
      WorkloadProfile profile,
      String largePrefix,
      int[] valueSeq,
      OrderedListState<String> state,
      NavigableMap<Long, List<String>> referenceModel,
      List<Iterable<TimestampedValue<String>>> savedSnapshots,
      List<List<TimestampedValue<String>>> expectedSnapshots) {
    int tsDomain = profile == WorkloadProfile.HEAVY_DUPLICATES_TIGHT_CAP ? 12 : 40;
    int action = rng.nextInt(100);
    if (action < 35) {
      long tsMs = rng.nextInt(tsDomain);
      String val = largePrefix + "v" + valueSeq[0]++ + "_" + rng.nextInt(5);
      state.add(TimestampedValue.of(val, Instant.ofEpochMilli(tsMs)));
      referenceModel.computeIfAbsent(tsMs, k -> new ArrayList<>()).add(val);
    } else if (action < 60) {
      long a;
      long b;
      if (profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME && rng.nextInt(3) == 0) {
        a = 0;
        b = tsDomain + 2L;
      } else if (profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME && rng.nextBoolean()) {
        a = 10L + rng.nextInt(8);
        b = a + 8L + rng.nextInt(8);
      } else {
        a = rng.nextInt(tsDomain + 5);
        b = rng.nextInt(tsDomain + 5);
      }
      if (rng.nextBoolean()) {
        state.readRangeLater(Instant.ofEpochMilli(a), Instant.ofEpochMilli(b));
      }
      Iterable<TimestampedValue<String>> actualIter =
          state.readRange(Instant.ofEpochMilli(a), Instant.ofEpochMilli(b));
      List<TimestampedValue<String>> expected = readReferenceRange(referenceModel, a, b);
      if (rng.nextInt(4) == 0) {
        savedSnapshots.add(actualIter);
        expectedSnapshots.add(expected);
      } else {
        assertSameMultisetPerTimestamp(expected, actualIter);
      }
    } else if (action < 68) {
      if (rng.nextBoolean()) {
        state.readLater();
      }
      Iterable<TimestampedValue<String>> actualIter = state.read();
      List<TimestampedValue<String>> expected =
          readReferenceRange(referenceModel, Long.MIN_VALUE, Long.MAX_VALUE);
      assertSameMultisetPerTimestamp(expected, actualIter);
    } else if (action < 84) {
      long a = rng.nextInt(tsDomain + 5);
      long b = rng.nextInt(tsDomain + 5);
      state.clearRange(Instant.ofEpochMilli(a), Instant.ofEpochMilli(b));
      if (a < b) {
        referenceModel.subMap(a, true, b, false).clear();
      }
    } else if (action < 93) {
      if (rng.nextBoolean()) {
        state.isEmpty().readLater();
      }
      assertEquals(referenceModel.isEmpty(), state.isEmpty().read());
    } else {
      state.clear();
      referenceModel.clear();
    }
  }

  @Test
  public void testDuplicateTimestampsSplitAcrossWindmillPageTruncation() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 2);

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    l1.add(tvSec("early", 5));
    for (int i = 0; i < 5; i++) {
      l1.add(tvSec("dup" + i, 10));
    }
    l1.add(tvSec("late", 15));
    wi1.persistAndCommit();
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    List<TimestampedValue<String>> expectedAll =
        ImmutableList.of(
            tvSec("early", 5),
            tvSec("dup0", 10),
            tvSec("dup1", 10),
            tvSec("dup2", 10),
            tvSec("dup3", 10),
            tvSec("dup4", 10),
            tvSec("late", 15));
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        expectedAll, wi2.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(20)));
    wi2.persistAndCommit();
    assertTrue(
        "Expected paginated fetch across duplicate timestamp", fakeBackend.paginatedFetches > 0);
    int fetchesAfterPaginatedRead = fakeBackend.totalSortedListFetches;

    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        expectedAll, wi3.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(20)));
    wi3.persistAndCommit();
    assertTrue(fakeBackend.totalSortedListFetches > fetchesAfterPaginatedRead);

    int fetchesBeforePrefix = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertThat(
        wi4.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("early", 5)));
    wi4.persistAndCommit();
    assertEquals(fetchesBeforePrefix + 1, fakeBackend.totalSortedListFetches);

    WorkItemHarness wi5 = newWorkItem(fakeBackend, false);
    assertThat(
        wi5.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("early", 5)));
    wi5.persistAndCommit();
    assertEquals(fetchesBeforePrefix + 1, fakeBackend.totalSortedListFetches);
  }

  @Test
  public void testDuplicateTimestampsAtLeftAndRightEdgeTrimmingBoundaries() {
    // 6 KB entry ceiling -> ~2.9 KB ordered-list cap (target ~2.2 KB), fitting 2 duplicate buckets
    // (~864 B each) and forcing whole-bucket eviction of the remaining 2 buckets.
    cache = WindmillStateCache.builder().setSizeMb(16).setMaxCachedEntryBytes(6144).build();
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    String pad = String.join("", Collections.nCopies(160, "d"));

    List<TimestampedValue<String>> expectedAll = new ArrayList<>();
    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    for (long sec : new long[] {10, 20, 30, 40}) {
      for (int i = 0; i < 4; i++) {
        TimestampedValue<String> tv = tvSec(pad + "_" + sec + "_" + i, sec);
        l1.add(tv);
        expectedAll.add(tv);
      }
    }
    wi1.persistAndCommit();

    assertTrue(cache.getWeight() > 0);
    assertTrue(cache.getWeight() <= 6144);

    // Part A: Left-edge trim preserved newest bucket t=40s with ALL 4 duplicates intact (0 RPCs).
    int fetchesBeforeTail = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    List<TimestampedValue<String>> expected40 = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      expected40.add(tvSec(pad + "_40_" + i, 40));
    }
    assertSameMultisetPerTimestamp(
        expected40, wi2.state().readRange(Instant.ofEpochSecond(40), Instant.ofEpochSecond(41)));
    wi2.persistAndCommit();
    assertEquals(fetchesBeforeTail, fakeBackend.totalSortedListFetches);

    // Evicted oldest bucket t=10s was evicted atomically; reading [10s, 11s) fetches all 4 dupes.
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    List<TimestampedValue<String>> expected10 = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      expected10.add(tvSec(pad + "_10_" + i, 10));
    }
    assertSameMultisetPerTimestamp(
        expected10, wi3.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(11)));
    wi3.persistAndCommit();
    assertEquals(fetchesBeforeTail + 1, fakeBackend.totalSortedListFetches);

    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        expectedAll, wi4.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(50)));
    wi4.persistAndCommit();

    // Part B: Right-edge trimming through duplicate-timestamp buckets.
    // Populate [10s, 20s] within cap, anchor reads at the left edge [0s, 11s) (anchor = 10.5s),
    // then add [30s, 40s] to exceed cap: 10.5s < midpoint(10s, 40s) = 25s triggers right-edge
    // trimming of t=40s & t=30s while keeping all 4 duplicates of t=10s cached!
    FakeWindmillBackend rightTrimBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    WorkItemHarness wi5 = newWorkItem(rightTrimBackend, true);
    OrderedListState<String> l5 = wi5.state();
    for (long sec : new long[] {10, 20}) {
      for (int i = 0; i < 4; i++) {
        l5.add(tvSec(pad + "_" + sec + "_" + i, sec));
      }
    }
    wi5.persistAndCommit();

    WorkItemHarness wi5b = newWorkItem(rightTrimBackend, false);
    OrderedListState<String> l5b = wi5b.state();
    assertSameMultisetPerTimestamp(
        expected10, l5b.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(11)));
    for (long sec : new long[] {30, 40}) {
      for (int i = 0; i < 4; i++) {
        l5b.add(tvSec(pad + "_" + sec + "_" + i, sec));
      }
    }
    wi5b.persistAndCommit();

    int fetchesAfterRightTrim = rightTrimBackend.totalSortedListFetches;
    WorkItemHarness wi6 = newWorkItem(rightTrimBackend, false);
    // t=10s must be a 0-RPC cache hit with all 4 duplicates!
    assertSameMultisetPerTimestamp(
        expected10, wi6.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(11)));
    assertEquals(fetchesAfterRightTrim, rightTrimBackend.totalSortedListFetches);
    // t=40s was right-edge trimmed atomically, so reading [40s, 41s) fetches all 4 duplicates!
    assertSameMultisetPerTimestamp(
        expected40, wi6.state().readRange(Instant.ofEpochSecond(40), Instant.ofEpochSecond(41)));
    assertEquals(fetchesAfterRightTrim + 1, rightTrimBackend.totalSortedListFetches);
    wi6.persistAndCommit();
  }

  @Test
  public void testAddClearRangeAddReadRangeWithinAndAcrossWorkItems() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    l1.add(tvSec("keepBefore", 2));
    l1.add(tvSec("old1", 5));
    l1.add(tvSec("old2", 5));
    l1.add(tvSec("keepAfter", 8));
    wi1.persistAndCommit();

    // Case A (warm cache): add(5s) -> clearRange(4s, 6s) -> add(5s) -> readRange within same WI.
    int fetchesBeforeWarm = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l2 = wi2.state();
    l2.add(tvSec("pre", 5));
    l2.clearRange(Instant.ofEpochSecond(4), Instant.ofEpochSecond(6));
    l2.add(tvSec("post1", 5));
    l2.add(tvSec("post2", 5));
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("post1", 5), tvSec("post2", 5)),
        l2.readRange(Instant.ofEpochSecond(4), Instant.ofEpochSecond(6)));
    assertSameMultisetPerTimestamp(
        ImmutableList.of(
            tvSec("keepBefore", 2), tvSec("post1", 5), tvSec("post2", 5), tvSec("keepAfter", 8)),
        l2.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    wi2.persistAndCommit();
    assertEquals(fetchesBeforeWarm, fakeBackend.totalSortedListFetches);

    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("post1", 5), tvSec("post2", 5)),
        wi3.state().readRange(Instant.ofEpochSecond(4), Instant.ofEpochSecond(6)));
    wi3.persistAndCommit();
    assertEquals(fetchesBeforeWarm, fakeBackend.totalSortedListFetches);

    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(
            tvSec("keepBefore", 2), tvSec("post1", 5), tvSec("post2", 5), tvSec("keepAfter", 8)),
        wi4.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    wi4.persistAndCommit();

    // Case B (cold cache): deleted range is 0 RPCs; wider read filters stale backend 5s entries.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    int fetchesBeforeCold = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi5 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l5 = wi5.state();
    l5.add(tvSec("preCold", 5));
    l5.clearRange(Instant.ofEpochSecond(4), Instant.ofEpochSecond(6));
    l5.add(tvSec("postCold", 5));
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("postCold", 5)),
        l5.readRange(Instant.ofEpochSecond(4), Instant.ofEpochSecond(6)));
    assertEquals(
        "Deleted range must be answered with 0 RPCs even on cold cache",
        fetchesBeforeCold,
        fakeBackend.totalSortedListFetches);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("keepBefore", 2), tvSec("postCold", 5), tvSec("keepAfter", 8)),
        l5.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    assertEquals(fetchesBeforeCold + 1, fakeBackend.totalSortedListFetches);
    wi5.persistAndCommit();

    WorkItemHarness wi6 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("keepBefore", 2), tvSec("postCold", 5), tvSec("keepAfter", 8)),
        wi6.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    wi6.persistAndCommit();
    assertEquals(fetchesBeforeCold + 1, fakeBackend.totalSortedListFetches);

    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    WorkItemHarness wi7 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("keepBefore", 2), tvSec("postCold", 5), tvSec("keepAfter", 8)),
        wi7.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    wi7.persistAndCommit();
  }

  @Test
  public void testSnapshotIsolationOnColdCacheMissAndMidIterationMutation() {
    // Subcase A: single-page WeightedList cold miss + mid-iteration mutations.
    FakeWindmillBackend singlePageBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    WorkItemHarness setupA = newWorkItem(singlePageBackend, true);
    setupA.state().add(tvSec("a", 1));
    setupA.state().add(tvSec("b", 2));
    setupA.state().add(tvSec("c", 3));
    setupA.state().add(tvSec("d", 4));
    setupA.persistAndCommit();
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    WorkItemHarness wiA = newWorkItem(singlePageBackend, false);
    OrderedListState<String> stateA = wiA.state();
    stateA.add(tvSec("p2", 2));
    stateA.clearRange(Instant.ofEpochSecond(3), Instant.ofEpochSecond(4));
    Iterable<TimestampedValue<String>> snapshotA =
        stateA.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10));

    Iterator<TimestampedValue<String>> iterA = snapshotA.iterator();
    List<TimestampedValue<String>> drainedA = new ArrayList<>();
    assertTrue(iterA.hasNext());
    drainedA.add(iterA.next());
    assertTrue(iterA.hasNext());
    drainedA.add(iterA.next());

    stateA.add(tvSec("mutatedSameTs", 2));
    stateA.add(tvSec("mutatedLater", 5));
    stateA.clearRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10));
    stateA.clear();
    stateA.add(tvSec("afterClear", 1));

    while (iterA.hasNext()) {
      drainedA.add(iterA.next());
    }
    List<TimestampedValue<String>> expectedA =
        ImmutableList.of(tvSec("a", 1), tvSec("b", 2), tvSec("p2", 2), tvSec("d", 4));
    assertSameMultisetPerTimestamp(expectedA, drainedA);
    assertSameMultisetPerTimestamp(expectedA, snapshotA);
    wiA.persistAndCommit();

    // Subcase B: multi-page PagingIterable cold miss with active pendingDeletes + mid-iteration
    // clear/add mutations.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    FakeWindmillBackend pagedBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 2);
    WorkItemHarness setupB = newWorkItem(pagedBackend, true);
    for (int i = 1; i <= 6; i++) {
      setupB.state().add(tvSec("e" + i, i));
    }
    setupB.persistAndCommit();
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    WorkItemHarness wiB = newWorkItem(pagedBackend, false);
    OrderedListState<String> stateB = wiB.state();
    stateB.clearRange(Instant.ofEpochSecond(3), Instant.ofEpochSecond(5));
    stateB.add(tvSec("local4", 4));
    Iterable<TimestampedValue<String>> snapshotB =
        stateB.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10));

    Iterator<TimestampedValue<String>> iterB = snapshotB.iterator();
    List<TimestampedValue<String>> drainedB = new ArrayList<>();
    assertTrue(iterB.hasNext());
    drainedB.add(iterB.next());

    stateB.clear();
    stateB.add(tvSec("afterClearB", 2));
    stateB.clearRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10));

    while (iterB.hasNext()) {
      drainedB.add(iterB.next());
    }
    assertTrue("Expected paginated snapshot read", pagedBackend.paginatedFetches > 0);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(
            tvSec("e1", 1), tvSec("e2", 2), tvSec("local4", 4), tvSec("e5", 5), tvSec("e6", 6)),
        drainedB);
    wiB.persistAndCommit();
  }

  @Test
  public void testMultiWorkItemIdTrackerFiveMinuteBucketCrossingsAndAbortSafety() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    l1.add(tvSec("b0_a", 60));
    l1.add(tvSec("b0_b", 299));
    l1.add(tvSec("b1_a", 300));
    l1.add(tvSec("b2_a", 600));
    wi1.persistAndCommit();

    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l2 = wi2.state();
    l2.add(tvSec("b0_dup", 60));
    l2.add(tvSec("b1_dup", 300));
    l2.clearRange(Instant.EPOCH, Instant.ofEpochSecond(150));
    l2.add(tvSec("b0_readd1", 60));
    wi2.persistAndCommit();

    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l3 = wi3.state();
    l3.clearRange(Instant.EPOCH, Instant.ofEpochSecond(150));
    l3.clearRange(Instant.ofEpochSecond(150), Instant.ofEpochSecond(300));
    l3.add(tvSec("b0_fresh", 60));
    WorkItemCommitRequest commit3 = wi3.persistAndCommit();
    assertEquals(
        "Bucket 0 IDs should reset to 0 after full bucket clear",
        0L,
        commit3.getSortedListUpdates(0).getInserts(0).getEntries(0).getId());

    // Part B: Work-item abort safety — mutate warm cached state heavily, abort without persist(),
    // clean up via cleanupAfterAbort() (matching StreamingModeExecutionContext.invalidateCache()),
    // and verify persisted Windmill truth is untouched and @After asserts zero leaks.
    WorkItemHarness wiAborted = newWorkItem(fakeBackend, false);
    OrderedListState<String> lAborted = wiAborted.state();
    lAborted.add(tvSec("uncommitted", 100));
    lAborted.clearRange(Instant.ofEpochSecond(250), Instant.ofEpochSecond(350));
    lAborted.clear();
    wiAborted.abortAndInvalidate();

    WorkItemHarness wiVerify = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(
            tvSec("b0_fresh", 60), tvSec("b1_a", 300), tvSec("b1_dup", 300), tvSec("b2_a", 600)),
        wiVerify.state().read());
    wiVerify.persistAndCommit();
  }

  @Test
  public void testStreamingFifo100TicksFrontierRecoveryAndLargeBacklogBackoff() {
    FakeWindmillBackend fifoBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    NavigableMap<Long, List<String>> ref = new TreeMap<>();

    WorkItemHarness initWi = newWorkItem(fifoBackend, true);
    for (int s = 1; s <= 3; s++) {
      initWi.state().add(tvSec("init_" + s, s));
      ref.computeIfAbsent(s * 1000L, k -> new ArrayList<>()).add("init_" + s);
    }
    initWi.persistAndCommit();

    for (int tick = 1; tick <= 100; tick++) {
      if (tick == 25 || tick == 60) {
        cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
      }

      WorkItemHarness addWi = newWorkItem(fifoBackend, false);
      long ts1 = tick + 1L;
      long ts2 = tick + 3L;
      addWi.state().add(tvSec("t" + tick + "_a", ts1));
      addWi.state().add(tvSec("t" + tick + "_b", ts2));
      ref.computeIfAbsent(ts1 * 1000L, k -> new ArrayList<>()).add("t" + tick + "_a");
      ref.computeIfAbsent(ts2 * 1000L, k -> new ArrayList<>()).add("t" + tick + "_b");
      addWi.persistAndCommit();

      WorkItemHarness timerWi = newWorkItem(fifoBackend, false);
      Instant watermark = Instant.ofEpochSecond(tick);
      Iterable<TimestampedValue<String>> drained = timerWi.state().readRange(null, watermark);
      List<TimestampedValue<String>> expected =
          readReferenceRange(ref, Long.MIN_VALUE, tick * 1000L);
      assertSameMultisetPerTimestamp(expected, drained);
      timerWi.state().clearRange(Instant.EPOCH, watermark);
      ref.subMap(0L, true, tick * 1000L, false).clear();
      timerWi.persistAndCommit();
    }

    assertEquals(2, fifoBackend.totalSortedListFetches);
    for (List<Range<Long>> ranges : fifoBackend.recordedFetchRanges) {
      assertEquals(
          ImmutableList.of(
              Range.closedOpen(
                  WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS)),
          ranges);
    }

    // Part B: Large future backlog triggers frontier probe truncation + exponential backoff.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    FakeWindmillBackend backlogBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 4);

    WorkItemHarness populate = newWorkItem(backlogBackend, true);
    populate.state().add(tvSec("ready1", 1));
    populate.state().add(tvSec("ready2", 2));
    for (int s = 10; s < 40; s++) {
      populate.state().add(tvSec("future_" + s, s));
    }
    populate.persistAndCommit();
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    WorkItemHarness coldAdd = newWorkItem(backlogBackend, false);
    coldAdd.state().add(tvSec("future_40", 40));
    coldAdd.persistAndCommit();

    WorkItemHarness probeWi = newWorkItem(backlogBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("ready1", 1), tvSec("ready2", 2)),
        probeWi.state().readRange(null, Instant.ofEpochSecond(5)));
    probeWi.persistAndCommit();
    assertEquals(
        ImmutableList.of(
            Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS)),
        backlogBackend.recordedFetchRanges.get(0));

    int countAfterProbe = backlogBackend.recordedFetchRanges.size();
    for (int i = 0; i < OrderedListCache.INITIAL_FRONTIER_PROBE_BACKOFF; i++) {
      long start = 5L + i;
      long limit = 6L + i;
      WorkItemHarness missWi = newWorkItem(backlogBackend, false);
      missWi.state().readRange(Instant.ofEpochSecond(start), Instant.ofEpochSecond(limit));
      missWi.persistAndCommit();
      List<Range<Long>> lastFetch =
          backlogBackend.recordedFetchRanges.get(backlogBackend.recordedFetchRanges.size() - 1);
      assertEquals(
          "Expected exact non-frontier fetch during backoff iteration " + i,
          ImmutableList.of(Range.closedOpen(secUs(start), secUs(limit))),
          lastFetch);
    }
    assertEquals(
        countAfterProbe + OrderedListCache.INITIAL_FRONTIER_PROBE_BACKOFF,
        backlogBackend.recordedFetchRanges.size());

    WorkItemHarness reProbeWi = newWorkItem(backlogBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("future_13", 13)),
        reProbeWi.state().readRange(Instant.ofEpochSecond(13), Instant.ofEpochSecond(14)));
    reProbeWi.persistAndCommit();
    List<Range<Long>> reProbeRanges =
        backlogBackend.recordedFetchRanges.get(backlogBackend.recordedFetchRanges.size() - 1);
    assertEquals(
        ImmutableList.of(Range.closedOpen(secUs(13), WindmillOrderedList.MAX_TS_MICROS)),
        reProbeRanges);
  }

  @Test
  public void testDegenerateAndExtremeTimestampRanges() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    TimestampedValue<String> neg = TimestampedValue.of("neg", Instant.ofEpochMilli(-1000));
    TimestampedValue<String> epoch = TimestampedValue.of("epoch", Instant.EPOCH);
    TimestampedValue<String> seq1 = TimestampedValue.of("seq1", Instant.ofEpochMilli(1));
    TimestampedValue<String> seq2 = TimestampedValue.of("seq2", Instant.ofEpochMilli(2));
    TimestampedValue<String> seq3 = TimestampedValue.of("seq3", Instant.ofEpochMilli(3));
    TimestampedValue<String> farFuture =
        TimestampedValue.of("farFuture", Instant.ofEpochSecond(1_000_000_000L));
    List<TimestampedValue<String>> allEntries =
        ImmutableList.of(neg, epoch, seq1, seq2, seq3, farFuture);

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    for (TimestampedValue<String> tv : allEntries) {
      wi1.state().add(tv);
    }
    wi1.persistAndCommit();

    for (boolean warm : new boolean[] {true, false}) {
      if (!warm) {
        cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
      }
      int fetchesStart = fakeBackend.totalSortedListFetches;
      WorkItemHarness wi = newWorkItem(fakeBackend, false);
      OrderedListState<String> s = wi.state();

      s.readRangeLater(Instant.ofEpochMilli(2), Instant.ofEpochMilli(2));
      s.readRangeLater(Instant.ofEpochMilli(5), Instant.ofEpochMilli(2));
      assertThat(
          s.readRange(Instant.ofEpochMilli(2), Instant.ofEpochMilli(2)), Matchers.emptyIterable());
      assertThat(
          s.readRange(Instant.ofEpochMilli(5), Instant.ofEpochMilli(2)), Matchers.emptyIterable());
      assertThat(
          s.readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, BoundedWindow.TIMESTAMP_MIN_VALUE),
          Matchers.emptyIterable());
      assertThat(
          s.readRange(BoundedWindow.TIMESTAMP_MAX_VALUE, BoundedWindow.TIMESTAMP_MAX_VALUE),
          Matchers.emptyIterable());
      assertThat(
          s.readRange(BoundedWindow.TIMESTAMP_MAX_VALUE, BoundedWindow.TIMESTAMP_MIN_VALUE),
          Matchers.emptyIterable());
      s.clearRange(Instant.ofEpochMilli(2), Instant.ofEpochMilli(2));
      s.clearRange(Instant.ofEpochMilli(5), Instant.ofEpochMilli(2));
      s.clearRange(BoundedWindow.TIMESTAMP_MIN_VALUE, BoundedWindow.TIMESTAMP_MIN_VALUE);
      assertThrows(NullPointerException.class, () -> s.clearRange(null, Instant.ofEpochMilli(2)));
      assertThrows(NullPointerException.class, () -> s.clearRange(Instant.ofEpochMilli(2), null));
      assertEquals(
          "Degenerate ranges must issue 0 RPCs", fetchesStart, fakeBackend.totalSortedListFetches);

      assertSameMultisetPerTimestamp(
          ImmutableList.of(neg, epoch, seq1), s.readRange(null, Instant.ofEpochMilli(2)));
      assertSameMultisetPerTimestamp(
          ImmutableList.of(seq2, seq3, farFuture), s.readRange(Instant.ofEpochMilli(2), null));
      assertSameMultisetPerTimestamp(allEntries, s.readRange(null, null));
      assertSameMultisetPerTimestamp(
          allEntries,
          s.readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, BoundedWindow.TIMESTAMP_MAX_VALUE));
      assertFalse(s.isEmpty().read());
      if (warm) {
        assertEquals(fetchesStart, fakeBackend.totalSortedListFetches);
      }
      wi.persistAndCommit();
    }

    int fetchesBeforePrefixClear = fakeBackend.totalSortedListFetches;
    WorkItemHarness wiPrefixClear = newWorkItem(fakeBackend, false);
    wiPrefixClear.state().clearRange(BoundedWindow.TIMESTAMP_MIN_VALUE, Instant.ofEpochMilli(2));
    assertThat(
        wiPrefixClear.state().readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, Instant.ofEpochMilli(2)),
        Matchers.emptyIterable());
    assertEquals(
        "Pending prefix clearRange from TIMESTAMP_MIN_VALUE must cover lower domain with 0 RPCs",
        fetchesBeforePrefixClear,
        fakeBackend.totalSortedListFetches);
    wiPrefixClear.persistAndCommit();

    WorkItemHarness wiAfterPrefixClear = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(seq2, seq3, farFuture), wiAfterPrefixClear.state().read());
    assertEquals(fetchesBeforePrefixClear, fakeBackend.totalSortedListFetches);
    wiAfterPrefixClear.persistAndCommit();

    int fetchesBeforeClear = fakeBackend.totalSortedListFetches;
    WorkItemHarness wiClear = newWorkItem(fakeBackend, false);
    wiClear.state().clear();
    assertTrue(wiClear.state().isEmpty().read());
    wiClear.persistAndCommit();

    WorkItemHarness wiAfterClear = newWorkItem(fakeBackend, false);
    assertTrue(wiAfterClear.state().isEmpty().read());
    assertThat(wiAfterClear.state().read(), Matchers.emptyIterable());
    wiAfterClear.persistAndCommit();
    assertEquals(fetchesBeforeClear, fakeBackend.totalSortedListFetches);
  }

  @Test
  public void testMultiRangeFetchWithRealWindmillStateReaderEndToEnd() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 2);
    String largePayload = String.join("", Collections.nCopies(70_000, "m"));

    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    l1.add(tvSec("left1", 1));
    l1.add(tvSec("left2", 2));
    l1.add(tvSec(largePayload, 15));
    l1.add(tvSec("right1", 25));
    l1.add(tvSec("right2", 26));
    wi1.persistAndCommit();

    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    // Work item 2: read middle [10s, 20s) -> caches 70KB (> 64KB multi-range threshold).
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    assertThat(
        wi2.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(20)),
        Matchers.contains(tvSec(largePayload, 15)));
    wi2.persistAndCommit();

    // Work item 3: read full [0s, 30s) -> triggers real WindmillStateReader multi-range fetch
    // [[0s, 10s), [20s, 30s)) across pagination (4 entries / 2 per page)!
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertThat(
        wi3.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30)),
        Matchers.contains(
            tvSec("left1", 1),
            tvSec("left2", 2),
            tvSec(largePayload, 15),
            tvSec("right1", 25),
            tvSec("right2", 26)));
    wi3.persistAndCommit();

    assertTrue("Expected real multi-range fetch RPC", fakeBackend.multiRangeFetches > 0);
    assertTrue("Expected paginated multi-range fetch", fakeBackend.paginatedFetches > 0);
  }

  @Test
  public void testFailFastGuardsForMaxTimestampTwoArgInitAndMissingDerivedTable() {
    // 1. Adding outside [TIMESTAMP_MIN_VALUE, TIMESTAMP_MAX_VALUE) must fail fast.
    MockWorkItemHarness wi = newMockWorkItem(true);
    OrderedListState<String> list = wi.state();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            list.add(
                TimestampedValue.of(
                    "underflow",
                    BoundedWindow.TIMESTAMP_MIN_VALUE.minus(org.joda.time.Duration.millis(1)))));
    assertThrows(
        IllegalArgumentException.class,
        () -> list.add(TimestampedValue.of("overflow", BoundedWindow.TIMESTAMP_MAX_VALUE)));
    assertTrue(list.isEmpty().read());

    // 2. Two-argument initializeForWorkItem overload must throw UnsupportedOperationException.
    WindmillOrderedList<String> directList =
        new WindmillOrderedList<>(
            NAMESPACE,
            org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString.of(
                userKey("direct")),
            LIST_ADDR,
            STATE_FAMILY,
            StringUtf8Coder.of(),
            true);
    assertThrows(
        UnsupportedOperationException.class,
        () -> directList.initializeForWorkItem(mockReader, readStateSupplier));

    // 3. Binding OrderedListState on a system CachingStateTable (derivedStateTable == null) must
    // fail fast with IllegalStateException.
    WindmillStateCache.ForKeyAndFamily keyCache =
        cache
            .forComputation(COMPUTATION)
            .forKey(
                WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY),
                0L,
                ++workToken)
            .forFamily(STATE_FAMILY);
    CachingStateTable systemTable =
        CachingStateTable.builder(
                STATE_FAMILY,
                mockReader,
                keyCache,
                true,
                readStateSupplier,
                WindmillTagEncodingV1.instance())
            .build();
    assertThrows(
        IllegalStateException.class,
        () ->
            systemTable.get(
                NAMESPACE, LIST_ADDR, org.apache.beam.sdk.state.StateContexts.nullContext()));
  }

  @Test
  public void testIdTrackerPiggybacksOntoSortedListFetchInSingleGetDataRpc() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    wi1.state().add(tvSec("seed1", 10));
    wi1.state().add(tvSec("seed2", 20));
    wi1.persistAndCommit();

    // Case 1: cold cache + pending add + readRange + persistAndCommit executes in 1 GetData RPC
    // (sorted-list fetch and IdTracker ValueState fetches batched together).
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    int rpcsBeforeAddRead = fakeBackend.totalGetDataRpcs;
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l2 = wi2.state();
    l2.add(tvSec("added", 15));
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("seed1", 10), tvSec("added", 15), tvSec("seed2", 20)),
        l2.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30)));
    wi2.persistAndCommit();
    assertEquals(rpcsBeforeAddRead + 1, fakeBackend.totalGetDataRpcs);

    // Case 2: cold cache + pending clearRange + readRangeLater + readRange + persistAndCommit
    // also executes in a single GetData RPC.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    int rpcsBeforeClearRead = fakeBackend.totalGetDataRpcs;
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l3 = wi3.state();
    l3.clearRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(12));
    l3.readRangeLater(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30));
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("added", 15), tvSec("seed2", 20)),
        l3.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30)));
    wi3.persistAndCommit();
    assertEquals(rpcsBeforeClearRead + 1, fakeBackend.totalGetDataRpcs);
  }

  private static final class MockWorkItemHarness {
    private final WindmillStateInternals<String> internals;

    MockWorkItemHarness(WindmillStateInternals<String> internals) {
      this.internals = internals;
    }

    OrderedListState<String> state() {
      return internals.state(NAMESPACE, LIST_ADDR);
    }

    WorkItemCommitRequest persist() {
      return persistAndFlushCache(internals);
    }
  }

  private static final class WorkItemHarness {
    private final WindmillStateCache targetCache;
    private final WindmillStateInternals<String> internals;
    private final FakeWindmillBackend fakeBackend;

    WorkItemHarness(
        WindmillStateCache targetCache,
        WindmillStateInternals<String> internals,
        FakeWindmillBackend fakeBackend) {
      this.targetCache = targetCache;
      this.internals = internals;
      this.fakeBackend = fakeBackend;
    }

    OrderedListState<String> state() {
      return internals.state(NAMESPACE, LIST_ADDR);
    }

    WorkItemCommitRequest persistAndCommit() {
      WorkItemCommitRequest commit = persistAndFlushCache(internals);
      fakeBackend.applyCommit(commit);
      return commit;
    }

    void abortAndInvalidate() {
      internals.cleanupAfterAbort();
      targetCache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    }
  }

  private static NavigableMap<Long, List<String>> deepCopyReference(
      NavigableMap<Long, List<String>> src) {
    NavigableMap<Long, List<String>> copy = new TreeMap<>();
    for (Map.Entry<Long, List<String>> entry : src.entrySet()) {
      copy.put(entry.getKey(), new ArrayList<>(entry.getValue()));
    }
    return copy;
  }

  private static List<TimestampedValue<String>> readReferenceRange(
      NavigableMap<Long, List<String>> ref, long startMs, long limitMs) {
    if (startMs >= limitMs) {
      return Collections.emptyList();
    }
    List<TimestampedValue<String>> out = new ArrayList<>();
    for (Map.Entry<Long, List<String>> entry :
        ref.subMap(startMs, true, limitMs, false).entrySet()) {
      Instant ts = Instant.ofEpochMilli(entry.getKey());
      for (String val : entry.getValue()) {
        out.add(TimestampedValue.of(val, ts));
      }
    }
    return out;
  }

  /**
   * Asserts identical elements in non-decreasing timestamp order (within identical timestamps,
   * ordering across cached/persisted/pending sources is an unordered multiset).
   */
  private static void assertSameMultisetPerTimestamp(
      List<TimestampedValue<String>> expected, Iterable<TimestampedValue<String>> actualIter) {
    List<TimestampedValue<String>> actual = new ArrayList<>();
    Instant prevTs = null;
    for (TimestampedValue<String> tv : actualIter) {
      if (prevTs != null) {
        assertFalse(
            "Out-of-order timestamps: " + prevTs + " followed by " + tv.getTimestamp(),
            tv.getTimestamp().isBefore(prevTs));
      }
      prevTs = tv.getTimestamp();
      actual.add(tv);
    }
    Comparator<TimestampedValue<String>> canonical =
        Comparator.<TimestampedValue<String>, Instant>comparing(TimestampedValue::getTimestamp)
            .thenComparing(TimestampedValue::getValue);
    List<TimestampedValue<String>> sortedExpected = new ArrayList<>(expected);
    sortedExpected.sort(canonical);
    actual.sort(canonical);
    assertEquals(sortedExpected, actual);
  }

  /**
   * Minimal in-memory Windmill server supporting {@code TagValue} (for {@link IdTracker}) and
   * multi-range paginated {@code TagSortedList} with duplicate {@code (sortKey, id)} assertion.
   */
  private static final class FakeWindmillBackend {
    private final int maxEntriesPerPage;
    private final Map<ByteString, ByteString> tagValues = new HashMap<>();
    // tag -> (sortKeyMicros -> (id -> encodedValue))
    private final Map<ByteString, NavigableMap<Long, NavigableMap<Long, ByteString>>>
        sortedListsByTag = new HashMap<>();
    int totalGetDataRpcs = 0;
    int totalValueFetches = 0;
    int totalSortedListFetches = 0;
    int multiRangeFetches = 0;
    int paginatedFetches = 0;
    final List<List<Range<Long>>> recordedFetchRanges = new ArrayList<>();

    FakeWindmillBackend(int maxEntriesPerPage) {
      this.maxEntriesPerPage = maxEntriesPerPage;
    }

    Optional<KeyedGetDataResponse> handleGetData(KeyedGetDataRequest request) {
      totalGetDataRpcs++;
      KeyedGetDataResponse.Builder resp =
          KeyedGetDataResponse.newBuilder().setKey(request.getKey());

      for (TagValue tvReq : request.getValuesToFetchList()) {
        totalValueFetches++;
        ByteString data = tagValues.get(tvReq.getTag());
        TagValue.Builder tvResp =
            TagValue.newBuilder().setTag(tvReq.getTag()).setStateFamily(tvReq.getStateFamily());
        if (data != null) {
          tvResp.getValueBuilder().setData(data).setTimestamp(Long.MAX_VALUE);
        }
        resp.addValues(tvResp);
      }

      for (TagSortedListFetchRequest listReq : request.getSortedListsToFetchList()) {
        totalSortedListFetches++;
        if (!listReq.hasRequestPosition()) {
          List<Range<Long>> ranges = new ArrayList<>(listReq.getFetchRangesCount());
          for (SortedListRange range : listReq.getFetchRangesList()) {
            ranges.add(Range.closedOpen(range.getStart(), range.getLimit()));
          }
          recordedFetchRanges.add(ranges);
        }
        if (listReq.getFetchRangesCount() > 1) {
          multiRangeFetches++;
        }
        List<SortedListEntry> allMatching = new ArrayList<>();
        NavigableMap<Long, NavigableMap<Long, ByteString>> sortedList =
            sortedListsByTag.getOrDefault(listReq.getTag(), Collections.emptyNavigableMap());
        for (SortedListRange range : listReq.getFetchRangesList()) {
          for (Map.Entry<Long, NavigableMap<Long, ByteString>> e :
              sortedList.subMap(range.getStart(), true, range.getLimit(), false).entrySet()) {
            for (Map.Entry<Long, ByteString> idVal : e.getValue().entrySet()) {
              allMatching.add(
                  SortedListEntry.newBuilder()
                      .setSortKey(e.getKey())
                      .setId(idVal.getKey())
                      .setValue(idVal.getValue())
                      .build());
            }
          }
        }

        int offset =
            listReq.hasRequestPosition()
                ? Integer.parseInt(listReq.getRequestPosition().toStringUtf8())
                : 0;
        int end = Math.min(allMatching.size(), offset + maxEntriesPerPage);

        TagSortedListFetchResponse.Builder listResp =
            TagSortedListFetchResponse.newBuilder()
                .setTag(listReq.getTag())
                .setStateFamily(listReq.getStateFamily())
                .addAllFetchRanges(listReq.getFetchRangesList());
        if (listReq.hasRequestPosition()) {
          listResp.setRequestPosition(listReq.getRequestPosition());
        }
        for (int i = offset; i < end; i++) {
          listResp.addEntries(allMatching.get(i));
        }
        if (end < allMatching.size()) {
          paginatedFetches++;
          listResp.setContinuationPosition(ByteString.copyFromUtf8(Integer.toString(end)));
        }
        resp.addTagSortedLists(listResp);
      }

      return Optional.of(resp.build());
    }

    void applyCommit(WorkItemCommitRequest commit) {
      for (TagValue tv : commit.getValueUpdatesList()) {
        if (tv.hasValue() && !tv.getValue().getData().isEmpty()) {
          tagValues.put(tv.getTag(), tv.getValue().getData());
        } else {
          tagValues.remove(tv.getTag());
        }
      }

      for (TagSortedListUpdateRequest update : commit.getSortedListUpdatesList()) {
        NavigableMap<Long, NavigableMap<Long, ByteString>> sortedList =
            sortedListsByTag.computeIfAbsent(update.getTag(), k -> new TreeMap<>());
        // Deletes always execute before inserts (matching Windmill server semantics).
        for (TagSortedListDeleteRequest del : update.getDeletesList()) {
          SortedListRange range = del.getRange();
          sortedList.subMap(range.getStart(), true, range.getLimit(), false).clear();
        }
        for (TagSortedListInsertRequest ins : update.getInsertsList()) {
          for (SortedListEntry entry : ins.getEntriesList()) {
            NavigableMap<Long, ByteString> byId =
                sortedList.computeIfAbsent(entry.getSortKey(), k -> new TreeMap<>());
            ByteString previous = byId.put(entry.getId(), entry.getValue());
            assertEquals("Duplicate (sortKey, id) detected — IdTracker collision!", null, previous);
          }
        }
      }
    }
  }
}
