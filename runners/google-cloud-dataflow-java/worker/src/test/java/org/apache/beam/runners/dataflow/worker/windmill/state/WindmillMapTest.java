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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaceForTest;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.dataflow.options.DataflowWorkerHarnessOptions;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.Coder.Context;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Supplier;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.util.concurrent.Futures;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.util.concurrent.SettableFuture;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/** Unit tests for {@link WindmillMap}. */
@RunWith(JUnit4.class)
public class WindmillMapTest {
  @Rule public transient Timeout globalTimeout = Timeout.seconds(600);

  private static final String STATE_FAMILY = "family";
  private static final StateNamespace NAMESPACE = new StateNamespaceForTest("ns");

  @Mock private WindmillStateReader mockReader;
  @Mock private Supplier<Closeable> readStateSupplier;

  private WindmillStateCache cache;
  private WindmillStateInternals<String> underTest;

  private static ByteString key(StateNamespace namespace, String addrId) {
    return ByteString.copyFromUtf8(namespace.stringKey() + "+u" + addrId);
  }

  private <K> ByteString protoKey(@Nullable K tag, Coder<K> keyCoder) throws IOException {
    ByteStringOutputStream keyStream = new ByteStringOutputStream();
    key(NAMESPACE, "map").writeTo(keyStream);
    if (tag != null) {
      keyCoder.encode(tag, keyStream, Context.OUTER);
    }
    return keyStream.toByteString();
  }

  @SafeVarargs
  private static <T> List<T> weightedList(T... entries) {
    WeightedList<T> list = new WeightedList<>(new ArrayList<>());
    for (T entry : entries) {
      list.addWeighted(entry, 1);
    }
    return list;
  }

  @Before
  public void setUp() {
    MockitoAnnotations.initMocks(this);
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.as(DataflowWorkerHarnessOptions.class);
    cache = WindmillStateCache.builder().setSizeMb(options.getWorkerCacheMb()).build();

    WindmillTagEncoding tagEncoding = WindmillTagEncodingV1.instance();
    underTest =
        new WindmillStateInternals<>(
            "key",
            STATE_FAMILY,
            mockReader,
            false,
            cache
                .forComputation("comp")
                .forKey(
                    WindmillComputationKey.create(
                        "comp", ByteString.copyFrom("key", StandardCharsets.UTF_8), 123),
                    17L,
                    1L)
                .forFamily(STATE_FAMILY),
            tagEncoding,
            readStateSupplier);

    when(mockReader.valuePrefixFuture(any(), any(), any()))
        .thenReturn(Futures.immediateFuture(Collections.emptyList()));
  }

  /**
   * Tests that {@link WindmillMap#computeIfAbsent} correctly computes and inserts when the key was
   * previously read as absent (and therefore placed in {@code negativeCache}).
   */
  @Test
  public void testComputeIfAbsentInsertsWhenNegativelyCached() throws Exception {
    StateTag<MapState<String, Integer>> addr =
        StateTags.map("map", StringUtf8Coder.of(), VarIntCoder.of());
    MapState<String, Integer> mapState = underTest.state(NAMESPACE, addr);

    final String key = "tag1";
    SettableFuture<Integer> future = SettableFuture.create();
    when(mockReader.valueFuture(
            protoKey(key, StringUtf8Coder.of()), STATE_FAMILY, VarIntCoder.of()))
        .thenReturn(future);
    future.set(null);

    // First, read the key -> returns null and populates negativeCache
    assertNull(mapState.get(key).read());

    // Now, call computeIfAbsent on the absent key
    AtomicBoolean mappingFunctionCalled = new AtomicBoolean(false);
    ReadableState<Integer> result =
        mapState.computeIfAbsent(
            key,
            k -> {
              mappingFunctionCalled.set(true);
              return 42;
            });

    assertNull("computeIfAbsent returns null on new insertion", result.read());
    assertTrue(
        "computeIfAbsent must invoke mappingFunction when key was in negativeCache",
        mappingFunctionCalled.get());
    assertEquals(Integer.valueOf(42), mapState.get(key).read());
  }

  /**
   * Tests that {@link WindmillMap#computeIfAbsent} correctly computes and inserts when the key was
   * previously removed in the same work item (and therefore placed in {@code localRemovals}).
   */
  @Test
  public void testComputeIfAbsentInsertsWhenLocallyRemoved() {
    StateTag<MapState<String, Integer>> addr =
        StateTags.map("map", StringUtf8Coder.of(), VarIntCoder.of());
    MapState<String, Integer> mapState = underTest.state(NAMESPACE, addr);

    final String key = "tag1";
    mapState.put(key, 10);
    mapState.remove(key);

    AtomicBoolean mappingFunctionCalled = new AtomicBoolean(false);
    ReadableState<Integer> result =
        mapState.computeIfAbsent(
            key,
            k -> {
              mappingFunctionCalled.set(true);
              return 42;
            });

    assertNull("computeIfAbsent returns null on new insertion", result.read());
    assertTrue(
        "computeIfAbsent must invoke mappingFunction when key was in localRemovals",
        mappingFunctionCalled.get());
    assertEquals(Integer.valueOf(42), mapState.get(key).read());
  }

  /**
   * Tests that {@link WindmillMap#computeIfAbsent} correctly computes and inserts when {@code
   * complete == true} (e.g. after {@link MapState#clear}).
   */
  @Test
  public void testComputeIfAbsentInsertsWhenComplete() {
    StateTag<MapState<String, Integer>> addr =
        StateTags.map("map", StringUtf8Coder.of(), VarIntCoder.of());
    MapState<String, Integer> mapState = underTest.state(NAMESPACE, addr);

    mapState.clear();

    AtomicBoolean mappingFunctionCalled = new AtomicBoolean(false);
    ReadableState<Integer> result =
        mapState.computeIfAbsent(
            "newKey",
            k -> {
              mappingFunctionCalled.set(true);
              return 42;
            });

    assertNull("computeIfAbsent returns null on new insertion", result.read());
    assertTrue(
        "computeIfAbsent must invoke mappingFunction when complete == true",
        mappingFunctionCalled.get());
    assertEquals(Integer.valueOf(42), mapState.get("newKey").read());
  }

  /**
   * Tests that {@link WindmillMap#entries} does not resurrect locally deleted entries when the
   * response from Windmill storage is {@link org.apache.beam.sdk.util.Weighted}.
   */
  @Test
  public void testEntriesDoesNotResurrectDeletedEntryWhenWeighted() throws Exception {
    StateTag<MapState<String, Integer>> addr =
        StateTags.map("map", StringUtf8Coder.of(), VarIntCoder.of());
    MapState<String, Integer> mapState = underTest.state(NAMESPACE, addr);

    final String tag1 = "tag1";
    final String tag2 = "tag2";
    SettableFuture<Iterable<Map.Entry<ByteString, Integer>>> prefixFuture = SettableFuture.create();
    when(mockReader.valuePrefixFuture(
            protoKey(null, StringUtf8Coder.of()), STATE_FAMILY, VarIntCoder.of()))
        .thenReturn(prefixFuture);

    // Delete tag1 locally before reading entries
    mapState.remove(tag1);

    // Windmill storage returns weighted list containing tag1 and tag2
    prefixFuture.set(
        weightedList(
            new AbstractMap.SimpleEntry<>(protoKey(tag1, StringUtf8Coder.of()), 1),
            new AbstractMap.SimpleEntry<>(protoKey(tag2, StringUtf8Coder.of()), 2)));

    Iterable<Map.Entry<String, Integer>> entries = mapState.entries().read();

    assertThat(entries, Matchers.not(Matchers.hasItem(new AbstractMap.SimpleEntry<>(tag1, 1))));
    assertThat(entries, Matchers.hasItem(new AbstractMap.SimpleEntry<>(tag2, 2)));
    assertNull(mapState.get(tag1).read());
  }

  /**
   * Tests that {@link WindmillMap#persistDirectly} succeeds and commits deletion of a removed key
   * after a weighted entries read.
   */
  @Test
  public void testPersistSucceedsAfterRemovalAndWeightedEntriesRead() throws Exception {
    StateTag<MapState<String, Integer>> addr =
        StateTags.map("map", StringUtf8Coder.of(), VarIntCoder.of());
    MapState<String, Integer> mapState = underTest.state(NAMESPACE, addr);

    final String tag1 = "tag1";
    SettableFuture<Iterable<Map.Entry<ByteString, Integer>>> prefixFuture = SettableFuture.create();
    when(mockReader.valuePrefixFuture(
            protoKey(null, StringUtf8Coder.of()), STATE_FAMILY, VarIntCoder.of()))
        .thenReturn(prefixFuture);

    // 1. Remove tag1 locally (adds to localRemovals)
    mapState.remove(tag1);

    // 2. Read entries (weighted) -> does not resurrect tag1 into cachedValues
    prefixFuture.set(
        weightedList(new AbstractMap.SimpleEntry<>(protoKey(tag1, StringUtf8Coder.of()), 1)));
    mapState.entries().read();

    // 3. Persist state: persistDirectly commits tag1 deletion successfully
    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();
    underTest.persist(commitBuilder);

    assertEquals(1, commitBuilder.getValueUpdatesCount());
    assertEquals(protoKey(tag1, StringUtf8Coder.of()), commitBuilder.getValueUpdates(0).getTag());
    assertTrue(commitBuilder.getValueUpdates(0).getValue().getData().isEmpty());
  }
}
