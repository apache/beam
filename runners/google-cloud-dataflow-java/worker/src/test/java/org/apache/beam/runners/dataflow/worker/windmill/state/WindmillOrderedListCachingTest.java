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

  private WorkItemCommitRequest persistAndFlushCache(
      WindmillStateInternals<String> internals, WindmillStateCache.ForKeyAndFamily keyCache) {
    WorkItemCommitRequest.Builder builder = WorkItemCommitRequest.newBuilder();
    internals.persist(builder);
    keyCache.persist();
    return builder.buildPartial();
  }

  private WindmillStateCache.ForKeyAndFamily currentKeyCache() {
    workToken++;
    return cache
        .forComputation(COMPUTATION)
        .forKey(WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY), 7L, workToken)
        .forFamily(STATE_FAMILY);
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
    // Work item 1: new key, add two elements and persist.
    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            true,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list1 = wi1.state(NAMESPACE, LIST_ADDR);
    list1.add(tvSec("e1", 10));
    list1.add(tvSec("e2", 20));
    WorkItemCommitRequest commit1 = persistAndFlushCache(wi1, keyCache1);
    assertEquals(1, commit1.getSortedListUpdatesCount());
    assertEquals(2, commit1.getSortedListUpdates(0).getInserts(0).getEntriesCount());
    assertEquals(0L, commit1.getSortedListUpdates(0).getInserts(0).getEntries(0).getId());
    assertEquals(1L, commit1.getSortedListUpdates(0).getInserts(0).getEntries(1).getId());
    verifyNoInteractions(mockReader);

    // Work item 2: watermark timer drains [0, 15s), clears [0, 15s), adds e3@30s.
    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list2 = wi2.state(NAMESPACE, LIST_ADDR);
    assertThat(
        list2.readRange(Instant.EPOCH, Instant.ofEpochSecond(15)),
        Matchers.contains(tvSec("e1", 10)));
    list2.clearRange(Instant.EPOCH, Instant.ofEpochSecond(15));
    list2.add(tvSec("e3", 30));
    WorkItemCommitRequest commit2 = persistAndFlushCache(wi2, keyCache2);
    // IdTracker must have been re-bound to wi2's derivedStateTable and assign id=2 (no collision!).
    assertEquals(1, commit2.getSortedListUpdatesCount());
    assertEquals(2L, commit2.getSortedListUpdates(0).getInserts(0).getEntries(0).getId());
    verifyNoInteractions(mockReader);

    // Work item 3: read full range -> still 0 Windmill RPCs!
    WindmillStateCache.ForKeyAndFamily keyCache3 = currentKeyCache();
    WindmillStateInternals<String> wi3 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache3,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list3 = wi3.state(NAMESPACE, LIST_ADDR);
    assertFalse(list3.isEmpty().read());
    assertThat(list3.read(), Matchers.contains(tvSec("e2", 20), tvSec("e3", 30)));
    WorkItemCommitRequest commit3 = persistAndFlushCache(wi3, keyCache3);
    assertEquals(0, commit3.getSortedListUpdatesCount());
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

    // Work item 1: read [10s, 20s) -> caches [10s, 20s), read-only persist emits no update.
    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi1.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(20)),
        Matchers.contains(tvSec("a", 12), tvSec("b", 18)));
    WorkItemCommitRequest commit1 = persistAndFlushCache(wi1, keyCache1);
    assertEquals(0, commit1.getSortedListUpdatesCount());

    // Work item 2: sliding window [15s, 25s) -> only fetches missing delta [20s, 25s)!
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(20), secUs(25)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("c", 22))));

    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi2.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(15), Instant.ofEpochSecond(25)),
        Matchers.contains(tvSec("b", 18), tvSec("c", 22)));
    persistAndFlushCache(wi2, keyCache2);

    // Work item 3: full [10s, 25s) is now a 100% cache hit!
    WindmillStateCache.ForKeyAndFamily keyCache3 = currentKeyCache();
    WindmillStateInternals<String> wi3 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache3,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi3.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(25)),
        Matchers.contains(tvSec("a", 12), tvSec("b", 18), tvSec("c", 22)));
    persistAndFlushCache(wi3, keyCache3);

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
    // Populate [10s, 20s) with > 64KB weight so multi-range fetch skips the cached middle.
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(10), secUs(20)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(100_000, tvSec("middle", 15))));

    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi1.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(20)),
        Matchers.contains(tvSec("middle", 15)));
    persistAndFlushCache(wi1, keyCache1);

    // Work item 2: query [0s, 30s) -> issues ONE multi-range fetch for [[0s, 10s), [20s, 30s)).
    ImmutableList<Range<Long>> expectedGaps =
        ImmutableList.of(
            Range.closedOpen(secUs(0), secUs(10)), Range.closedOpen(secUs(20), secUs(30)));
    when(mockReader.orderedListFuture(
            expectedGaps, userKey("orderedList"), STATE_FAMILY, StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("left", 5), tvSec("right", 25))));

    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi2.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30)),
        Matchers.contains(tvSec("left", 5), tvSec("middle", 15), tvSec("right", 25)));
    persistAndFlushCache(wi2, keyCache2);

    verify(mockReader, times(1))
        .orderedListFuture(
            expectedGaps, userKey("orderedList"), STATE_FAMILY, StringUtf8Coder.of());
  }

  @Test
  public void testColdFrontierRecoveryAfterEviction() {
    stubEmptyIdTrackerReads();

    // Work item 1: cold key (not newKey), writes e1@10s and e2@20s.
    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list1 = wi1.state(NAMESPACE, LIST_ADDR);
    list1.add(tvSec("e1", 10));
    list1.add(tvSec("e2", 20));
    persistAndFlushCache(wi1, keyCache1);

    // Work item 2: watermark timer reads [MIN, 15s) -> adaptive frontier read-ahead extends to
    // [MIN, MAX), returns ONLY [e1@10s] to caller, and caches [MIN, MAX) including e2@20s.
    when(mockReader.orderedListFuture(
            Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("e1", 10), tvSec("e2", 20))));

    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list2 = wi2.state(NAMESPACE, LIST_ADDR);
    assertThat(
        list2.readRange(null, Instant.ofEpochSecond(15)), Matchers.contains(tvSec("e1", 10)));
    list2.clearRange(Instant.EPOCH, Instant.ofEpochSecond(15));
    persistAndFlushCache(wi2, keyCache2);

    // Work item 3: future add e3@25s + timer drain [MIN, 30s) -> 0 Windmill reads!
    WindmillStateCache.ForKeyAndFamily keyCache3 = currentKeyCache();
    WindmillStateInternals<String> wi3 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache3,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list3 = wi3.state(NAMESPACE, LIST_ADDR);
    list3.add(tvSec("e3", 25));
    assertThat(
        list3.readRange(null, Instant.ofEpochSecond(30)),
        Matchers.contains(tvSec("e2", 20), tvSec("e3", 25)));
    persistAndFlushCache(wi3, keyCache3);

    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
  }

  @Test
  public void testFrontierProbeTruncationStopsAtLimitAndBacksOff() {
    stubEmptyIdTrackerReads();

    // Work item 1: uncached add on cold key.
    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    wi1.state(NAMESPACE, LIST_ADDR).add(tvSec("e1", 5));
    persistAndFlushCache(wi1, keyCache1);

    // Work item 2: frontier probe [0s, MAX) returns a non-Weighted lazy iterable with entries past
    // 10s. Verify stopAtLimit stops as soon as it sees >= 10s without reading further elements.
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

    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi2.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("e1", 5)));
    // Read e1@5s and peeked e2@15s (>= limit 10s), stopping before e3@25s!
    assertEquals(2, elementsRead.get());
    persistAndFlushCache(wi2, keyCache2);

    // Work item 3: backoff active -> readRange(0s, 10s) fetches exact [0s, 10s), NOT [0s, MAX).
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(0), secUs(10)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(20, tvSec("e1", 5))));

    WindmillStateCache.ForKeyAndFamily keyCache3 = currentKeyCache();
    WindmillStateInternals<String> wi3 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache3,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi3.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("e1", 5)));
    persistAndFlushCache(wi3, keyCache3);

    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(secUs(0), secUs(10)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
  }

  @Test
  public void testSnapshotIsolationAcrossMutationsInSameWorkItem() {
    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            true,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list = wi1.state(NAMESPACE, LIST_ADDR);
    list.add(tvSec("a", 1));
    list.add(tvSec("b", 2));
    persistAndFlushCache(wi1, keyCache1);

    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list2 = wi2.state(NAMESPACE, LIST_ADDR);
    list2.add(tvSec("c", 3));
    Iterable<TimestampedValue<String>> snapshot =
        list2.readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10));

    // Mutate after readRange() before iterating snapshot.
    list2.add(tvSec("d", 4));
    list2.clearRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(5));
    list2.clear();

    assertThat(snapshot, Matchers.contains(tvSec("a", 1), tvSec("b", 2), tvSec("c", 3)));
    persistAndFlushCache(wi2, keyCache2);
  }

  @Test
  public void testEdgeTrimmingRespectsMaxCachedEntryBytes() {
    // Tight 4 KB entry limit -> ordered list trims to <= 2 KB, avoiding whole-entry invalidation.
    cache = WindmillStateCache.builder().setSizeMb(64).setMaxCachedEntryBytes(4096).build();

    WindmillStateCache.ForKeyAndFamily keyCache1 = currentKeyCache();
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            true,
            keyCache1,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    OrderedListState<String> list1 = wi1.state(NAMESPACE, LIST_ADDR);
    String payload = String.join("", Collections.nCopies(200, "x"));
    for (int i = 1; i <= 30; i++) {
      list1.add(tvSec(payload + i, i));
    }
    persistAndFlushCache(wi1, keyCache1);

    // Entry must remain in WindmillStateCache (not invalidated) with weight <= 4096.
    assertTrue(cache.getWeight() > 0);
    assertTrue(cache.getWeight() <= 4096);

    // Hot tail (29s, 30s) must still be served from cache with 0 Windmill RPCs!
    WindmillStateCache.ForKeyAndFamily keyCache2 = currentKeyCache();
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache2,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi2.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(29), Instant.ofEpochSecond(31)),
        Matchers.contains(tvSec(payload + 29, 29), tvSec(payload + 30, 30)));
    persistAndFlushCache(wi2, keyCache2);
    verifyNoInteractions(mockReader);

    // Oldest entry (t=1s) was left-edge trimmed, so reading [0s, 2s) fetches from Windmill.
    when(mockReader.orderedListFuture(
            Range.closedOpen(secUs(0), secUs(2)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of()))
        .thenReturn(Futures.immediateFuture(weighted(210, tvSec(payload + 1, 1))));
    WindmillStateCache.ForKeyAndFamily keyCache3 = currentKeyCache();
    WindmillStateInternals<String> wi3 =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            keyCache3,
            WindmillTagEncodingV1.instance(),
            readStateSupplier);
    assertThat(
        wi3.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(2)),
        Matchers.contains(tvSec(payload + 1, 1)));
    persistAndFlushCache(wi3, keyCache3);
    verify(mockReader, times(1))
        .orderedListFuture(
            Range.closedOpen(secUs(0), secUs(2)),
            userKey("orderedList"),
            STATE_FAMILY,
            StringUtf8Coder.of());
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
            /* maxCachedEntryBytes= */ 3072,
            /* maxEntriesPerPage= */ 4,
            WorkloadProfile.MIXED_GENERAL,
            /* allowAborts= */ false);
    assertTrue("Expected paginated fetches to be exercised", fakeBackend.paginatedFetches > 0);
  }

  @Test
  public void testRandomizedDifferentialUltraTightAndDisabledCacheCaps() throws Exception {
    // Ultra-tight 256-byte ceiling (effectiveMaxCachedBytes = 128 bytes) forces aggressive edge
    // trimming on almost every insert and read under heavy duplicate timestamps.
    FakeWindmillBackend tightBackend =
        runRandomizedDifferential(
            /* seed= */ 0xCAFE1111L,
            /* workItems= */ 250,
            /* maxCachedEntryBytes= */ 256,
            /* maxEntriesPerPage= */ 3,
            WorkloadProfile.HEAVY_DUPLICATES_TIGHT_CAP,
            /* allowAborts= */ false);
    assertTrue("Expected paginated fetches under tight cap", tightBackend.paginatedFetches > 0);

    // Zero cache entry limit disables caching completely; verify exact semantics with 0 cached
    // state retained.
    runRandomizedDifferential(
        /* seed= */ 0xCAFE2222L,
        /* workItems= */ 150,
        /* maxCachedEntryBytes= */ 0,
        /* maxEntriesPerPage= */ 3,
        WorkloadProfile.MIXED_GENERAL,
        /* allowAborts= */ false);
    assertEquals(0L, cache.getWeight());
  }

  @Test
  public void testRandomizedDifferentialSlidingWindowAndFifoWorkloads() throws Exception {
    runRandomizedDifferential(
        /* seed= */ 0x511D1E01L,
        /* workItems= */ 300,
        /* maxCachedEntryBytes= */ 2048,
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
    // Exercises frequent mid-work-item aborts (skipping persist() and calling invalidate(), which
    // orphans pre-abort StateCacheEntries in WindmillStateCache until LRU eviction). Uses a local
    // cache and verifies the live post-recovery entry leaks no reader/table references.
    WindmillStateCache savedCache = this.cache;
    try {
      runRandomizedDifferential(
          /* seed= */ 0xAB077001L,
          /* workItems= */ 200,
          /* maxCachedEntryBytes= */ 3072,
          /* maxEntriesPerPage= */ 4,
          WorkloadProfile.MIXED_GENERAL,
          /* allowAborts= */ true);
      Object activeEntry =
          currentKeyCache()
              .get(NAMESPACE, WindmillTagEncodingV1.instance().stateTag(NAMESPACE, LIST_ADDR));
      if (activeEntry != null) {
        WindmillStateTestUtils.assertNoReference(activeEntry, WindmillStateReader.class);
        WindmillStateTestUtils.assertNoReference(activeEntry, CachingStateTable.class);
      }
    } finally {
      this.cache = savedCache;
    }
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
      long maxCachedEntryBytes,
      int maxEntriesPerPage,
      WorkloadProfile profile,
      boolean allowAborts) {
    cache =
        WindmillStateCache.builder()
            .setSizeMb(8)
            .setMaxCachedEntryBytes(maxCachedEntryBytes)
            .build();
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(maxEntriesPerPage);
    NavigableMap<Long, List<String>> referenceModel = new TreeMap<>();
    String largePrefix =
        profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME
            ? String.join("", Collections.nCopies(35_000, "p"))
            : "";

    Random rng = new Random(seed);
    boolean isFirstWorkItem = true;
    int valueSeq = 0;
    long watermarkMs = 0L;

    for (int wi = 0; wi < workItems; wi++) {
      // Periodically simulate full cache invalidation (worker restart / eviction).
      int evictionPeriod = profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME ? 8 : 15;
      if (!isFirstWorkItem && rng.nextInt(evictionPeriod) == 0) {
        cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
      }

      // Snapshot referenceModel so we can simulate occasional work-item aborts cleanly.
      boolean simulateAbort = allowAborts && !isFirstWorkItem && rng.nextInt(12) == 0;
      NavigableMap<Long, List<String>> savedReference =
          simulateAbort ? deepCopyReference(referenceModel) : null;

      WorkItemHarness harness = newWorkItem(fakeBackend, isFirstWorkItem);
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
        int action = rng.nextInt(100);
        if (profile == WorkloadProfile.SLIDING_WINDOW_AND_FIFO) {
          if (action < 40) {
            long tsMs = Math.max(0L, watermarkMs + rng.nextInt(18) - 4);
            String val = "s" + valueSeq++;
            state.add(TimestampedValue.of(val, Instant.ofEpochMilli(tsMs)));
            referenceModel.computeIfAbsent(tsMs, k -> new ArrayList<>()).add(val);
          } else if (action < 65) {
            // Sliding window read around watermark.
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
            // Watermark prefix drain + clearRange.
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
          continue;
        }

        int tsDomain =
            profile == WorkloadProfile.HEAVY_DUPLICATES_TIGHT_CAP
                ? 12
                : (profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME ? 40 : 40);

        if (action < 35) {
          long tsMs = rng.nextInt(tsDomain);
          String val = largePrefix + "v" + valueSeq++ + "_" + rng.nextInt(5);
          state.add(TimestampedValue.of(val, Instant.ofEpochMilli(tsMs)));
          referenceModel.computeIfAbsent(tsMs, k -> new ArrayList<>()).add(val);
        } else if (action < 60) {
          long a;
          long b;
          if (profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME && rng.nextInt(3) == 0) {
            // Wide read likely to span cached middle islands and trigger multi-range fetch.
            a = 0;
            b = tsDomain + 2L;
          } else if (profile == WorkloadProfile.MULTI_RANGE_HIGH_VOLUME && rng.nextBoolean()) {
            // Middle island read to populate > 64KB cached middle.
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

      // Verify all deferred snapshots captured earlier in this work item are still exact!
      for (int i = 0; i < savedSnapshots.size(); i++) {
        assertSameMultisetPerTimestamp(expectedSnapshots.get(i), savedSnapshots.get(i));
      }

      if (simulateAbort) {
        // Simulate work-item failure: do NOT commit; invalidate cache entry and restore reference.
        cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
        referenceModel = savedReference;
      } else {
        harness.persistAndCommit();
      }
    }

    return fakeBackend;
  }

  @Test
  public void testDuplicateTimestampsSplitAcrossWindmillPageTruncation() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 2);

    // Populate 5 duplicates at t=10s plus bracketing entries at 5s and 15s, then evict cache.
    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    l1.add(tvSec("early", 5));
    for (int i = 0; i < 5; i++) {
      l1.add(tvSec("dup" + i, 10));
    }
    l1.add(tvSec("late", 15));
    wi1.persistAndCommit();
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    // Cold read [0s, 20s): splits t=10s across pages (2 entries/page). Must return all 7 elements
    // and must NOT cache the truncated response.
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

    // Re-reading [0s, 20s) must still fetch from Windmill (truncated page was not partially
    // cached).
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        expectedAll, wi3.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(20)));
    wi3.persistAndCommit();
    assertTrue(fakeBackend.totalSortedListFetches > fetchesAfterPaginatedRead);

    // Reading a single-page prefix [0s, 10s) (1 entry <= page size 2) DOES cache cleanly.
    int fetchesBeforePrefix = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertThat(
        wi4.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("early", 5)));
    wi4.persistAndCommit();
    assertEquals(fetchesBeforePrefix + 1, fakeBackend.totalSortedListFetches);

    // Next work item hits cache for [0s, 10s) with 0 RPCs!
    WorkItemHarness wi5 = newWorkItem(fakeBackend, false);
    assertThat(
        wi5.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.contains(tvSec("early", 5)));
    wi5.persistAndCommit();
    assertEquals(fetchesBeforePrefix + 1, fakeBackend.totalSortedListFetches);
  }

  @Test
  public void testDuplicateTimestampsAtLeftAndRightEdgeTrimmingBoundaries() {
    // 4 KB cache entry ceiling -> effectiveMaxCachedBytes = 2048 B, hysteresis target = 1536 B.
    cache = WindmillStateCache.builder().setSizeMb(16).setMaxCachedEntryBytes(4096).build();
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    String pad = String.join("", Collections.nCopies(160, "d"));

    List<TimestampedValue<String>> expectedAll = new ArrayList<>();
    // Part A: Left-edge trimming through duplicate-timestamp buckets (4 duplicates per timestamp).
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

    // Entry stayed cached (not invalidated) and trimmed to <= 2048 B (+ key overhead).
    assertTrue(cache.getWeight() > 0);
    assertTrue(cache.getWeight() <= 4096);

    // Hot tail t=40s survived left-edge trim with ALL 4 duplicates intact (0 RPCs).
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

    // Full scan returns all 16 elements across all 4 duplicate buckets with zero loss/duplication.
    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        expectedAll, wi4.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(50)));
    wi4.persistAndCommit();

    // Part B: Right-edge trimming through duplicate-timestamp buckets.
    // Evict cache, anchor read near t=10s so lastAccessAnchorTs < midpoint, then read [0s, 50s).
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    WorkItemHarness wi5 = newWorkItem(fakeBackend, false);
    // Anchor low around 5s by reading [0s, 10s) (empty, 1 RPC), then read [0s, 50s) -> single-page
    // load triggers right-edge trimming (since lastAccessAnchorTs < midpoint(10s, 40s) = 25s).
    assertThat(
        wi5.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)),
        Matchers.emptyIterable());
    // Now read [0s, 50s) -> fetches [10s, 50s), coalesces to [0s, 50s), trims right edge (40s/30s).
    assertSameMultisetPerTimestamp(
        expectedAll, wi5.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(50)));
    // Set anchor explicitly low again on [0s, 12s) and persist.
    assertSameMultisetPerTimestamp(
        expected10, wi5.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(12)));
    wi5.persistAndCommit();

    // Re-verify: after reading [0s, 50s) with low anchor (via [0s, 12s) preceding a cold load),
    // t=10s is preserved as a 0-RPC cache hit while t=40s was right-trimmed atomically.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    WorkItemHarness wi6 = newWorkItem(fakeBackend, false);
    // Prime anchor at 2.5s via empty [0s, 5s) read, then fetch [0s, 45s) where midpoint of
    // [10s, 40s] is 25s -> lastAccessAnchorTs = 22.5s < 25s triggers right-edge trim!
    wi6.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(5));
    assertSameMultisetPerTimestamp(
        expectedAll, wi6.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(45)));
    wi6.persistAndCommit();

    int fetchesAfterRightTrim = fakeBackend.totalSortedListFetches;
    WorkItemHarness wi7 = newWorkItem(fakeBackend, false);
    // t=10s must be a 0-RPC cache hit with all 4 duplicates!
    assertSameMultisetPerTimestamp(
        expected10, wi7.state().readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(11)));
    assertEquals(fetchesAfterRightTrim, fakeBackend.totalSortedListFetches);
    // t=40s was right-edge trimmed, so reading [40s, 41s) must fetch all 4 duplicates from backend!
    assertSameMultisetPerTimestamp(
        expected40, wi7.state().readRange(Instant.ofEpochSecond(40), Instant.ofEpochSecond(41)));
    assertEquals(fetchesAfterRightTrim + 1, fakeBackend.totalSortedListFetches);
    wi7.persistAndCommit();
  }

  @Test
  public void testAddClearRangeAddReadRangeWithinAndAcrossWorkItems() {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);

    // Work item 1: persist baseline elements.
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

    // Next work item (cache hit, 0 RPCs).
    WorkItemHarness wi3 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("post1", 5), tvSec("post2", 5)),
        wi3.state().readRange(Instant.ofEpochSecond(4), Instant.ofEpochSecond(6)));
    wi3.persistAndCommit();
    assertEquals(fetchesBeforeWarm, fakeBackend.totalSortedListFetches);

    // Invalidate cache -> verify backend persisted truth matches exactly.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
    WorkItemHarness wi4 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(
            tvSec("keepBefore", 2), tvSec("post1", 5), tvSec("post2", 5), tvSec("keepAfter", 8)),
        wi4.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    wi4.persistAndCommit();

    // Case B (cold cache): add(5s) -> clearRange(4s, 6s) -> add(5s) -> readRange(4s, 6s) (0 RPCs)
    // followed by wider readRange(0s, 10s) (hull fetch filtering stale backend 5s entries!).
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

    // Warm hit after cold commit (0 RPCs).
    WorkItemHarness wi6 = newWorkItem(fakeBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("keepBefore", 2), tvSec("postCold", 5), tvSec("keepAfter", 8)),
        wi6.state().readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(10)));
    wi6.persistAndCommit();
    assertEquals(fetchesBeforeCold + 1, fakeBackend.totalSortedListFetches);

    // Cold backend check confirms persisted storage matches.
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

    // Advance iterator partially, then mutate heavily mid-iteration.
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
    // Second full iteration of the same snapshot must still match!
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

    // Mutate state mid-pagination.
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
  public void testMultiWorkItemIdTrackerFiveMinuteBucketCrossingsAndAbortSafety() throws Exception {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);

    // Work item 1: populate across three 5-minute IdTracker buckets ([0,5m), [5m,10m), [10m,15m)).
    WorkItemHarness wi1 = newWorkItem(fakeBackend, true);
    OrderedListState<String> l1 = wi1.state();
    l1.add(tvSec("b0_a", 60));
    l1.add(tvSec("b0_b", 299));
    l1.add(tvSec("b1_a", 300));
    l1.add(tvSec("b2_a", 600));
    wi1.persistAndCommit();

    // Work item 2 (cached): add duplicates in buckets 0 and 1, partially clear [0, 150s), re-add at
    // 60s. FakeWindmillBackend asserts zero (sortKey, id) collisions!
    WorkItemHarness wi2 = newWorkItem(fakeBackend, false);
    OrderedListState<String> l2 = wi2.state();
    l2.add(tvSec("b0_dup", 60));
    l2.add(tvSec("b1_dup", 300));
    l2.clearRange(Instant.EPOCH, Instant.ofEpochSecond(150));
    l2.add(tvSec("b0_readd1", 60));
    wi2.persistAndCommit();

    // Work item 3 (cached): clear remaining [150s, 300s) and [0s, 150s) to wipe bucket 0
    // completely (freeing its IdTracker map entry), then re-add at 60s (ID resets cleanly to 0).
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

    // Confirm zero leaked reader/table references across the committed multi-work-item cache.
    WindmillStateTestUtils.assertNoReference(cache, WindmillStateReader.class);
    WindmillStateTestUtils.assertNoReference(cache, CachingStateTable.class);

    // Part B: Work-item abort safety — mutate a warm cached entry heavily, skip persist(), and
    // invalidate. Uses a dedicated cache instance because WindmillStateCache.invalidate() orphans
    // un-persisted StateCacheEntries in Guava until normal LRU eviction.
    WindmillStateCache savedCache = this.cache;
    this.cache = WindmillStateCache.builder().setSizeMb(16).build();
    try {
      WorkItemHarness wiWarm = newWorkItem(fakeBackend, false);
      assertSameMultisetPerTimestamp(
          ImmutableList.of(
              tvSec("b0_fresh", 60), tvSec("b1_a", 300), tvSec("b1_dup", 300), tvSec("b2_a", 600)),
          wiWarm.state().read());
      wiWarm.persistAndCommit();

      WorkItemHarness wiAborted = newWorkItem(fakeBackend, false);
      OrderedListState<String> lAborted = wiAborted.state();
      lAborted.add(tvSec("uncommitted", 100));
      lAborted.clearRange(Instant.ofEpochSecond(250), Instant.ofEpochSecond(350));
      lAborted.clear();
      cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

      // Next work item recovers exact persisted truth from Work item 3.
      WorkItemHarness wiVerify = newWorkItem(fakeBackend, false);
      assertSameMultisetPerTimestamp(
          ImmutableList.of(
              tvSec("b0_fresh", 60), tvSec("b1_a", 300), tvSec("b1_dup", 300), tvSec("b2_a", 600)),
          wiVerify.state().read());
      wiVerify.persistAndCommit();

      Object activeEntry =
          currentKeyCache()
              .get(NAMESPACE, WindmillTagEncodingV1.instance().stateTag(NAMESPACE, LIST_ADDR));
      WindmillStateTestUtils.assertNoReference(activeEntry, WindmillStateReader.class);
      WindmillStateTestUtils.assertNoReference(activeEntry, CachingStateTable.class);
    } finally {
      this.cache = savedCache;
    }
  }

  @Test
  public void testStreamingFifo100TicksFrontierRecoveryAndLargeBacklogBackoff() {
    // Part A: 100-tick streaming FIFO watermark drain with 2 full cache evictions.
    FakeWindmillBackend fifoBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 100);
    NavigableMap<Long, List<String>> ref = new TreeMap<>();

    // Initial key creation work item.
    WorkItemHarness initWi = newWorkItem(fifoBackend, true);
    for (int s = 1; s <= 3; s++) {
      initWi.state().add(tvSec("init_" + s, s));
      ref.computeIfAbsent(s * 1000L, k -> new ArrayList<>()).add("init_" + s);
    }
    initWi.persistAndCommit();

    for (int tick = 1; tick <= 100; tick++) {
      // Inject 2 full cache invalidations mid-stream.
      if (tick == 25 || tick == 60) {
        cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
      }

      // Element arrival work item: appends events ahead of watermark.
      WorkItemHarness addWi = newWorkItem(fifoBackend, false);
      long ts1 = tick + 1L;
      long ts2 = tick + 3L;
      addWi.state().add(tvSec("t" + tick + "_a", ts1));
      addWi.state().add(tvSec("t" + tick + "_b", ts2));
      ref.computeIfAbsent(ts1 * 1000L, k -> new ArrayList<>()).add("t" + tick + "_a");
      ref.computeIfAbsent(ts2 * 1000L, k -> new ArrayList<>()).add("t" + tick + "_b");
      addWi.persistAndCommit();

      // Watermark timer work item: drains and clears [MIN, tick).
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

    // Across 201 work items with 2 cache evictions, ONLY 2 sorted-list RPCs should occur (1
    // frontier-recovery probe per eviction), and both must extend to [MIN_TS_MICROS,
    // MAX_TS_MICROS).
    assertEquals(2, fifoBackend.totalSortedListFetches);
    for (List<Range<Long>> ranges : fifoBackend.recordedFetchRanges) {
      assertEquals(
          ImmutableList.of(
              Range.closedOpen(
                  WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS)),
          ranges);
    }

    // Part B: Large future backlog causes frontier probe truncation + exponential backoff (8
    // normal misses before re-probing).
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

    // Cold uncached add sets sawUncachedAddSinceLastRead = true.
    WorkItemHarness coldAdd = newWorkItem(backlogBackend, false);
    coldAdd.state().add(tvSec("future_40", 40));
    coldAdd.persistAndCommit();

    // Watermark drain [MIN, 5s) triggers frontier probe [MIN, MAX), which paginates (>4 entries),
    // returns ONLY ready1 & ready2 via stopAtLimit, and activates backoff = 8.
    WorkItemHarness probeWi = newWorkItem(backlogBackend, false);
    assertSameMultisetPerTimestamp(
        ImmutableList.of(tvSec("ready1", 1), tvSec("ready2", 2)),
        probeWi.state().readRange(null, Instant.ofEpochSecond(5)));
    probeWi.persistAndCommit();
    assertEquals(
        ImmutableList.of(
            Range.closedOpen(WindmillOrderedList.MIN_TS_MICROS, WindmillOrderedList.MAX_TS_MICROS)),
        backlogBackend.recordedFetchRanges.get(0));

    // Next 8 misses must fetch exact narrow ranges WITHOUT extending to MAX_TS_MICROS.
    int countAfterProbe = backlogBackend.recordedFetchRanges.size();
    for (int i = 0; i < 8; i++) {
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
    assertEquals(countAfterProbe + 8, backlogBackend.recordedFetchRanges.size());

    // On the 9th miss (backoff expired), frontier probe re-triggers with upper bound MAX_TS_MICROS!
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

    // Check degenerate and extreme queries on BOTH warm cache and cold cache.
    for (boolean warm : new boolean[] {true, false}) {
      if (!warm) {
        cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);
      }
      int fetchesStart = fakeBackend.totalSortedListFetches;
      WorkItemHarness wi = newWorkItem(fakeBackend, false);
      OrderedListState<String> s = wi.state();

      // Empty (min == limit) and inverted (min > limit) ranges must be 0-RPC no-ops.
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
      assertEquals(
          "Degenerate ranges must issue 0 RPCs", fetchesStart, fakeBackend.totalSortedListFetches);

      // Null bounds and BoundedWindow min/max bounds.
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

    // Clear and confirm isEmpty() short-circuits to true with 0 RPCs.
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

  private WorkItemHarness newWorkItem(FakeWindmillBackend fakeBackend, boolean isNewKey) {
    workToken++;
    WindmillStateReader realReader =
        WindmillStateReader.forTesting(
            fakeBackend::handleGetData, KEY_BYTES, SHARDING_KEY, workToken);
    WindmillStateCache.ForKeyAndFamily keyCache =
        cache
            .forComputation(COMPUTATION)
            .forKey(
                WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY), 7L, workToken)
            .forFamily(STATE_FAMILY);
    WindmillStateInternals<String> internals =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            realReader,
            isNewKey,
            keyCache,
            WindmillTagEncodingV1.instance(),
            () -> () -> {});
    return new WorkItemHarness(internals, keyCache, fakeBackend);
  }

  private final class WorkItemHarness {
    private final WindmillStateInternals<String> internals;
    private final WindmillStateCache.ForKeyAndFamily keyCache;
    private final FakeWindmillBackend fakeBackend;

    WorkItemHarness(
        WindmillStateInternals<String> internals,
        WindmillStateCache.ForKeyAndFamily keyCache,
        FakeWindmillBackend fakeBackend) {
      this.internals = internals;
      this.keyCache = keyCache;
      this.fakeBackend = fakeBackend;
    }

    OrderedListState<String> state() {
      return internals.state(NAMESPACE, LIST_ADDR);
    }

    WorkItemCommitRequest persistAndCommit() {
      WorkItemCommitRequest commit = persistAndFlushCache(internals, keyCache);
      fakeBackend.applyCommit(commit);
      return commit;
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

  @Test
  public void testMultiRangeFetchWithRealWindmillStateReaderEndToEnd() throws Exception {
    FakeWindmillBackend fakeBackend = new FakeWindmillBackend(/* maxEntriesPerPage= */ 2);
    String largePayload = String.join("", Collections.nCopies(70_000, "m"));

    // Work item 1: populate t=1s, t=5s (70KB), t=10s, t=15s, t=20s on a new key, then invalidate.
    workToken++;
    WindmillStateReader r1 =
        WindmillStateReader.forTesting(
            fakeBackend::handleGetData, KEY_BYTES, SHARDING_KEY, workToken);
    WindmillStateCache.ForKeyAndFamily kc1 =
        cache
            .forComputation(COMPUTATION)
            .forKey(
                WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY), 7L, workToken)
            .forFamily(STATE_FAMILY);
    WindmillStateInternals<String> wi1 =
        new WindmillStateInternals<>(
            "key", STATE_FAMILY, r1, true, kc1, WindmillTagEncodingV1.instance(), () -> () -> {});
    OrderedListState<String> l1 = wi1.state(NAMESPACE, LIST_ADDR);
    l1.add(tvSec("left1", 1));
    l1.add(tvSec("left2", 2));
    l1.add(tvSec(largePayload, 15));
    l1.add(tvSec("right1", 25));
    l1.add(tvSec("right2", 26));
    fakeBackend.applyCommit(persistAndFlushCache(wi1, kc1));

    // Invalidate cache to simulate cold worker.
    cache.forComputation(COMPUTATION).invalidate(KEY_BYTES, SHARDING_KEY);

    // Work item 2: read middle [10s, 20s) -> caches 70KB (> 64KB multi-range threshold).
    workToken++;
    WindmillStateReader r2 =
        WindmillStateReader.forTesting(
            fakeBackend::handleGetData, KEY_BYTES, SHARDING_KEY, workToken);
    WindmillStateCache.ForKeyAndFamily kc2 =
        cache
            .forComputation(COMPUTATION)
            .forKey(
                WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY), 7L, workToken)
            .forFamily(STATE_FAMILY);
    WindmillStateInternals<String> wi2 =
        new WindmillStateInternals<>(
            "key", STATE_FAMILY, r2, false, kc2, WindmillTagEncodingV1.instance(), () -> () -> {});
    assertThat(
        wi2.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(10), Instant.ofEpochSecond(20)),
        Matchers.contains(tvSec(largePayload, 15)));
    fakeBackend.applyCommit(persistAndFlushCache(wi2, kc2));

    // Work item 3: read full [0s, 30s) -> triggers real WindmillStateReader multi-range fetch
    // [[0s, 10s), [20s, 30s)) across pagination (4 entries / 2 per page)!
    workToken++;
    WindmillStateReader r3 =
        WindmillStateReader.forTesting(
            fakeBackend::handleGetData, KEY_BYTES, SHARDING_KEY, workToken);
    WindmillStateCache.ForKeyAndFamily kc3 =
        cache
            .forComputation(COMPUTATION)
            .forKey(
                WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY), 7L, workToken)
            .forFamily(STATE_FAMILY);
    WindmillStateInternals<String> wi3 =
        new WindmillStateInternals<>(
            "key", STATE_FAMILY, r3, false, kc3, WindmillTagEncodingV1.instance(), () -> () -> {});
    assertThat(
        wi3.state(NAMESPACE, LIST_ADDR)
            .readRange(Instant.ofEpochSecond(0), Instant.ofEpochSecond(30)),
        Matchers.contains(
            tvSec("left1", 1),
            tvSec("left2", 2),
            tvSec(largePayload, 15),
            tvSec("right1", 25),
            tvSec("right2", 26)));
    fakeBackend.applyCommit(persistAndFlushCache(wi3, kc3));

    assertTrue("Expected real multi-range fetch RPC", fakeBackend.multiRangeFetches > 0);
    assertTrue("Expected paginated multi-range fetch", fakeBackend.paginatedFetches > 0);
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
    // sortKeyMicros -> (id -> encodedValue)
    private final NavigableMap<Long, NavigableMap<Long, ByteString>> sortedList = new TreeMap<>();
    int totalSortedListFetches = 0;
    int multiRangeFetches = 0;
    int paginatedFetches = 0;
    final List<List<Range<Long>>> recordedFetchRanges = new ArrayList<>();

    FakeWindmillBackend(int maxEntriesPerPage) {
      this.maxEntriesPerPage = maxEntriesPerPage;
    }

    Optional<KeyedGetDataResponse> handleGetData(KeyedGetDataRequest request) {
      KeyedGetDataResponse.Builder resp =
          KeyedGetDataResponse.newBuilder().setKey(request.getKey());

      for (TagValue tvReq : request.getValuesToFetchList()) {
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
