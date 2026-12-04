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
package org.apache.beam.fn.harness.state;

import static java.util.Arrays.asList;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.fn.harness.Caches;
import org.apache.beam.fn.harness.state.FnApiStateAccessor.MutatingStateContext;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.StateKey;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.DelegateCoder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.MultimapState;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.SetState;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TimestampedValue.TimestampedValueCoder;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link FnApiStateAccessor}. */
@RunWith(JUnit4.class)
public class FnApiStateAccessorTest {
  private static final String PTRANSFORM_ID = "ptransformId";
  private static final String STATE_ID = "stateId";
  private static final String CURRENT_KEY = "key";
  private static final Coder<BoundedWindow> WINDOW_CODER =
      DelegateCoder.of(GlobalWindow.Coder.INSTANCE, w -> GlobalWindow.INSTANCE, w -> w);

  @Test
  public void testBagStateLazyByteSizeObservation() throws Exception {
    StateKey stateKey =
        StateKey.newBuilder()
            .setBagUserState(
                StateKey.BagUserState.newBuilder()
                    .setTransformId(PTRANSFORM_ID)
                    .setUserStateId(STATE_ID)
                    .setWindow(encodedWindow())
                    .setKey(encodedCurrentKey()))
            .build();
    FakeBeamFnStateClient client =
        new FakeBeamFnStateClient(
            StringUtf8Coder.of(), ImmutableMap.of(stateKey, asList("A1", "A2", "A3", "A4")), 2);
    FnApiStateAccessor<String> accessor = createAccessor(client);

    BagState<String> bagState =
        accessor.bindBag(STATE_ID, StateSpecs.bag(StringUtf8Coder.of()), StringUtf8Coder.of());

    List<String> actual =
        assertLazyByteSizeObservation(client, bagState.read(), StringUtf8Coder.of());
    assertEquals(asList("A1", "A2", "A3", "A4"), actual);
    accessor.finalizeState();
  }

  @Test
  public void testSetStateLazyByteSizeObservation() throws Exception {
    FakeBeamFnStateClient client =
        new FakeBeamFnStateClient(
            ImmutableMap.of(
                multimapKeysStateKey(), KV.of(StringUtf8Coder.of(), asList("S1", "S2", "S3")),
                multimapValuesStateKey("S1"),
                    KV.of(VoidCoder.of(), Collections.singletonList(null)),
                multimapValuesStateKey("S2"),
                    KV.of(VoidCoder.of(), Collections.singletonList(null)),
                multimapValuesStateKey("S3"),
                    KV.of(VoidCoder.of(), Collections.singletonList(null))));
    FnApiStateAccessor<String> accessor = createAccessor(client);

    SetState<String> setState =
        accessor.bindSet(STATE_ID, StateSpecs.set(StringUtf8Coder.of()), StringUtf8Coder.of());

    List<String> actual =
        assertLazyByteSizeObservation(client, setState.read(), StringUtf8Coder.of());
    assertThat(actual, containsInAnyOrder("S1", "S2", "S3"));
    accessor.finalizeState();
  }

  @Test
  public void testMapStateLazyByteSizeObservation() throws Exception {
    FakeBeamFnStateClient client =
        new FakeBeamFnStateClient(
            ImmutableMap.of(
                multimapKeysStateKey(), KV.of(StringUtf8Coder.of(), asList("K1", "K2")),
                multimapValuesStateKey("K1"),
                    KV.of(StringUtf8Coder.of(), Collections.singletonList("V1")),
                multimapValuesStateKey("K2"),
                    KV.of(StringUtf8Coder.of(), Collections.singletonList("V2"))));
    FnApiStateAccessor<String> accessor = createAccessor(client);

    MapState<String, String> mapState =
        accessor.bindMap(
            STATE_ID,
            StateSpecs.map(StringUtf8Coder.of(), StringUtf8Coder.of()),
            StringUtf8Coder.of(),
            StringUtf8Coder.of());

    List<String> keys =
        assertLazyByteSizeObservation(client, mapState.keys().read(), StringUtf8Coder.of());
    assertThat(keys, containsInAnyOrder("K1", "K2"));

    List<String> values =
        assertLazyByteSizeObservation(client, mapState.values().read(), StringUtf8Coder.of());
    assertThat(values, containsInAnyOrder("V1", "V2"));
    accessor.finalizeState();
  }

  @Test
  public void testMultimapStateLazyByteSizeObservation() throws Exception {
    FakeBeamFnStateClient client =
        new FakeBeamFnStateClient(
            ImmutableMap.of(
                multimapKeysStateKey(), KV.of(StringUtf8Coder.of(), asList("K1", "K2")),
                multimapValuesStateKey("K1"), KV.of(StringUtf8Coder.of(), asList("V1", "V2")),
                multimapValuesStateKey("K2"),
                    KV.of(StringUtf8Coder.of(), Collections.singletonList("V3"))));
    FnApiStateAccessor<String> accessor = createAccessor(client);

    MultimapState<String, String> multimapState =
        accessor.bindMultimap(
            STATE_ID,
            StateSpecs.multimap(StringUtf8Coder.of(), StringUtf8Coder.of()),
            StringUtf8Coder.of(),
            StringUtf8Coder.of());

    List<String> k1Values =
        assertLazyByteSizeObservation(client, multimapState.get("K1").read(), StringUtf8Coder.of());
    assertEquals(asList("V1", "V2"), k1Values);

    List<String> keys =
        assertLazyByteSizeObservation(client, multimapState.keys().read(), StringUtf8Coder.of());
    assertThat(keys, containsInAnyOrder("K1", "K2"));
    accessor.finalizeState();
  }

  @Test
  public void testOrderedListStateLazyByteSizeObservation() throws Exception {
    TimestampedValue<String> tv1 = TimestampedValue.of("E1", Instant.ofEpochMilli(10));
    TimestampedValue<String> tv2 = TimestampedValue.of("E2", Instant.ofEpochMilli(20));
    TimestampedValue<String> tv3 = TimestampedValue.of("E3", Instant.ofEpochMilli(30));
    OrderedListUserState.TimestampedValueCoder<String> wireCoder =
        OrderedListUserState.TimestampedValueCoder.of(StringUtf8Coder.of());
    FakeBeamFnStateClient client =
        new FakeBeamFnStateClient(
            ImmutableMap.of(
                orderedListStateKey(10), KV.of(wireCoder, Collections.singletonList(tv1)),
                orderedListStateKey(20), KV.of(wireCoder, Collections.singletonList(tv2)),
                orderedListStateKey(30), KV.of(wireCoder, Collections.singletonList(tv3))));
    FnApiStateAccessor<String> accessor = createAccessor(client);

    OrderedListState<String> orderedListState =
        accessor.bindOrderedList(
            STATE_ID, StateSpecs.orderedList(StringUtf8Coder.of()), StringUtf8Coder.of());
    TimestampedValueCoder<String> elemCoder = TimestampedValueCoder.of(StringUtf8Coder.of());

    List<TimestampedValue<String>> all =
        assertLazyByteSizeObservation(client, orderedListState.read(), elemCoder);
    assertEquals(asList(tv1, tv2, tv3), all);

    List<TimestampedValue<String>> range =
        assertLazyByteSizeObservation(
            client,
            orderedListState.readRange(Instant.ofEpochMilli(15), Instant.ofEpochMilli(30)),
            elemCoder);
    assertEquals(Collections.singletonList(tv2), range);
    accessor.finalizeState();
  }

  private <T> List<T> assertLazyByteSizeObservation(
      FakeBeamFnStateClient client, Iterable<T> iterable, Coder<T> elemCoder) throws Exception {
    IterableCoder<T> iterableCoder = IterableCoder.of(elemCoder);
    assertTrue(iterableCoder.isRegisterByteSizeObserverCheap(iterable));

    long[] observedTotal = new long[1];
    ElementByteSizeObserver observer =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementByteSize) {
            observedTotal[0] += elementByteSize;
          }
        };

    int callsBefore = client.getCallCount();
    iterableCoder.registerByteSizeObserver(iterable, observer);
    assertTrue(observer.getIsLazy());
    assertEquals(callsBefore, client.getCallCount());
    assertEquals(0L, observedTotal[0]);

    List<T> elements = new ArrayList<>();
    for (T element : iterable) {
      elements.add(element);
    }
    assertTrue(client.getCallCount() > callsBefore);
    observer.advance();

    long expectedBytes = 5L; // IterableLikeCoder header (-1) + terminator (0)
    for (T element : elements) {
      expectedBytes += 1L + Coder.getEncodedElementByteSizeUsingCoder(elemCoder, element);
    }
    assertEquals(expectedBytes, observedTotal[0]);

    // Subsequent iterations should yield the same elements without re-reporting observed bytes.
    List<T> secondPass = new ArrayList<>();
    for (T element : iterable) {
      secondPass.add(element);
    }
    observer.advance();
    assertEquals(elements, secondPass);
    assertEquals(expectedBytes, observedTotal[0]);
    return elements;
  }

  private FnApiStateAccessor<String> createAccessor(BeamFnStateClient client) {
    FnApiStateAccessor<String> accessor =
        new FnApiStateAccessor<>(
            PipelineOptionsFactory.create(),
            Collections.emptySet(),
            PTRANSFORM_ID,
            () -> "instructionId",
            Collections::emptyList,
            Caches::noop,
            Caches.noop(),
            Collections.emptyMap(),
            client,
            StringUtf8Coder.of(),
            WINDOW_CODER);
    accessor.setKeyAndWindowContext(
        new MutatingStateContext<String, BoundedWindow>() {
          @Override
          public String getCurrentKey() {
            return CURRENT_KEY;
          }

          @Override
          public BoundedWindow getCurrentWindow() {
            return GlobalWindow.INSTANCE;
          }
        });
    return accessor;
  }

  private StateKey multimapKeysStateKey() throws IOException {
    return StateKey.newBuilder()
        .setMultimapKeysUserState(
            StateKey.MultimapKeysUserState.newBuilder()
                .setTransformId(PTRANSFORM_ID)
                .setUserStateId(STATE_ID)
                .setWindow(encodedWindow())
                .setKey(encodedCurrentKey()))
        .build();
  }

  private StateKey multimapValuesStateKey(String mapKey) throws IOException {
    return StateKey.newBuilder()
        .setMultimapUserState(
            StateKey.MultimapUserState.newBuilder()
                .setTransformId(PTRANSFORM_ID)
                .setUserStateId(STATE_ID)
                .setWindow(encodedWindow())
                .setKey(encodedCurrentKey())
                .setMapKey(encode(StringUtf8Coder.of(), mapKey)))
        .build();
  }

  private StateKey orderedListStateKey(long sortKey) throws IOException {
    StateKey.Builder builder = StateKey.newBuilder();
    builder
        .getOrderedListUserStateBuilder()
        .setTransformId(PTRANSFORM_ID)
        .setUserStateId(STATE_ID)
        .setWindow(encodedWindow())
        .setKey(encodedCurrentKey())
        .getRangeBuilder()
        .setStart(sortKey)
        .setEnd(sortKey + 1);
    return builder.build();
  }

  private ByteString encodedCurrentKey() throws IOException {
    return encode(StringUtf8Coder.of(), CURRENT_KEY);
  }

  private ByteString encodedWindow() throws IOException {
    return encode(WINDOW_CODER, GlobalWindow.INSTANCE);
  }

  private <T> ByteString encode(Coder<T> coder, T value) throws IOException {
    ByteStringOutputStream out = new ByteStringOutputStream();
    coder.encode(value, out);
    return out.toByteString();
  }
}
