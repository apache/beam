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
package org.apache.beam.runners.dataflow.worker;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.Collectors;
import org.apache.beam.runners.core.DoFnRunner;
import org.apache.beam.runners.core.InMemoryTimerInternals;
import org.apache.beam.runners.core.KeyedWorkItem;
import org.apache.beam.runners.core.KeyedWorkItems;
import org.apache.beam.runners.core.NullSideInputReader;
import org.apache.beam.runners.core.OutputAndTimeBoundedSplittableProcessElementInvoker;
import org.apache.beam.runners.core.ReduceFnRunner;
import org.apache.beam.runners.core.SplittableParDoViaKeyedWorkItems.ProcessFn;
import org.apache.beam.runners.core.StateInternals;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.StateTag;
import org.apache.beam.runners.core.StateTags;
import org.apache.beam.runners.core.SystemReduceFn;
import org.apache.beam.runners.core.TimerInternals.TimerData;
import org.apache.beam.runners.core.triggers.ExecutableTriggerStateMachine;
import org.apache.beam.runners.core.triggers.TriggerStateMachines;
import org.apache.beam.runners.dataflow.worker.streaming.sideinput.SideInputState;
import org.apache.beam.runners.dataflow.worker.util.ValueInEmptyWindows;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.KeyedGetDataRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagBag;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.TagValue;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WatermarkHold;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItemCommitRequest;
import org.apache.beam.runners.dataflow.worker.windmill.state.InMemoryWindmillStateBackend;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateCache;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateInternals;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateReader;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillTagEncodingV1;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.ReadableState;
import org.apache.beam.sdk.state.SetState;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.splittabledofn.OffsetRangeTracker;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.transforms.windowing.Window.ClosingBehavior;
import org.apache.beam.sdk.util.AppliedCombineFn;
import org.apache.beam.sdk.util.WindowedValueMultiReceiver;
import org.apache.beam.sdk.util.construction.TriggerTranslation;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.beam.sdk.values.WindowingStrategy.AccumulationMode;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Golden traffic tests pinning exact Windmill fetch rounds, fetched tags, and committed mutations
 * for each state-using pattern in the Runner v1 streaming worker.
 */
@RunWith(JUnit4.class)
@SuppressWarnings({"nullness", "rawtypes", "unchecked"})
public class WindmillStateTrafficTest {

  private static final String COMPUTATION = "comp";
  private static final String FAMILY = "family";
  private static final ByteString KEY_BYTES = ByteString.copyFromUtf8("k1");
  private static final long SHARDING_KEY = 42L;

  private static Closeable noopScope() {
    return () -> {};
  }

  private InMemoryWindmillStateBackend backend;
  private WindmillStateCache cache;
  private long workToken;
  private long cacheToken;

  @Before
  public void setUp() {
    backend = new InMemoryWindmillStateBackend();
    cache = WindmillStateCache.builder().setSizeMb(16).setSupportMapViaMultimap(true).build();
    workToken = 1L;
    cacheToken = 1L;
  }

  private void evictCache() {
    cacheToken++;
  }

  private WindmillStateInternals<String> newStateInternals(boolean isNewKey) {
    return newStateInternals("k1", KEY_BYTES, isNewKey);
  }

  private <K> WindmillStateInternals<K> newStateInternals(
      K key, ByteString keyBytes, boolean isNewKey) {
    long token = workToken++;
    WindmillStateReader reader = backend.newReader(keyBytes, SHARDING_KEY, token);
    WindmillComputationKey compKey =
        WindmillComputationKey.create(COMPUTATION, keyBytes, SHARDING_KEY);
    return new WindmillStateInternals<>(
        key,
        FAMILY,
        reader,
        isNewKey,
        cache.forComputation(COMPUTATION).forKey(compKey, cacheToken, token).forFamily(FAMILY),
        WindmillTagEncodingV1.instance(),
        WindmillStateTrafficTest::noopScope);
  }

  private WorkItemCommitRequest persistAndApply(WindmillStateInternals<?> state) {
    WorkItemCommitRequest.Builder builder =
        WorkItemCommitRequest.newBuilder()
            .setKey(KEY_BYTES)
            .setShardingKey(SHARDING_KEY)
            .setWorkToken(workToken)
            .setCacheToken(cacheToken);
    state.persist(builder);
    WorkItemCommitRequest commit = builder.build();
    backend.applyCommit(commit);
    return commit;
  }

  private static List<String> fetchedTagSuffixes(KeyedGetDataRequest req) {
    return InMemoryWindmillStateBackend.fetchedTagNames(req).stream()
        .map(
            s -> {
              int colon = s.indexOf(':');
              String prefix = s.substring(0, colon + 1);
              String tag = s.substring(colon + 1);
              int plus = tag.lastIndexOf('+');
              return prefix + (plus >= 0 ? tag.substring(plus + 1) : tag);
            })
        .sorted()
        .collect(Collectors.toList());
  }

  private static List<String> mutationSummaries(WorkItemCommitRequest commit) {
    List<String> out = new ArrayList<>();
    for (TagValue tv : commit.getValueUpdatesList()) {
      String suffix = tagSuffix(tv.getTag());
      if (tv.hasValue() && !tv.getValue().getData().isEmpty()) {
        out.add("V_WRITE:" + suffix);
      } else {
        out.add("V_DEL:" + suffix);
      }
    }
    for (TagBag b : commit.getBagUpdatesList()) {
      String suffix = tagSuffix(b.getTag());
      if (b.getDeleteAll()) {
        out.add("B_DEL:" + suffix);
      }
      if (b.getValuesCount() > 0) {
        out.add("B_ADD:" + suffix);
      }
    }
    for (WatermarkHold h : commit.getWatermarkHoldsList()) {
      String suffix = tagSuffix(h.getTag());
      if (h.getReset()) {
        out.add("H_RST:" + suffix);
      }
      if (h.getTimestampsCount() > 0) {
        out.add("H_ADD:" + suffix);
      }
    }
    Collections.sort(out);
    return out;
  }

  private static String tagSuffix(ByteString tag) {
    String s = tag.toStringUtf8();
    int plus = s.lastIndexOf('+');
    return plus >= 0 ? s.substring(plus + 1) : s;
  }

  private <InputT, OutputT> ReduceFnRunner<String, InputT, OutputT, IntervalWindow> newReduceRunner(
      WindowingStrategy<?, IntervalWindow> strategy,
      SystemReduceFn<String, InputT, ?, OutputT, IntervalWindow> reduceFn,
      StateInternals state,
      InMemoryTimerInternals timers,
      List<WindowedValue<KV<String, OutputT>>> outputs) {
    PipelineOptions options = PipelineOptionsFactory.create();
    return new ReduceFnRunner<>(
        "k1",
        strategy,
        ExecutableTriggerStateMachine.create(
            TriggerStateMachines.stateMachineForTrigger(
                TriggerTranslation.toProto(strategy.getTrigger()))),
        state,
        timers,
        outputs::add,
        NullSideInputReader.empty(),
        reduceFn,
        options);
  }

  @Test
  public void testDefaultTriggerNonMergingGbk() throws Exception {
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(10));
    WindowingStrategy<Object, IntervalWindow> strategy = WindowingStrategy.of(windowFn);
    SystemReduceFn<String, Integer, Iterable<Integer>, Iterable<Integer>, IntervalWindow> reduceFn =
        SystemReduceFn.buffering(VarIntCoder.of());
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    List<WindowedValue<KV<String, Iterable<Integer>>>> outputs = new ArrayList<>();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10_000));

    // Work item 1: cold element ingestion.
    WindmillStateInternals<String> s1 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(7, Instant.ofEpochMilli(100), w, PaneInfo.NO_FIRING))));
    r1.persist();
    WorkItemCommitRequest c1 = persistAndApply(s1);
    assertEquals(0, backend.getRecordedRequests().size());
    assertThat(mutationSummaries(c1), containsInAnyOrder("B_ADD:ubuf", "H_ADD:uhold"));

    // Work item 2: cold EOW/GC firing (empty combinedMetadata).
    evictCache();
    backend.clearRecorded();
    timers.advanceInputWatermark(Instant.ofEpochMilli(10_000));
    TimerData eowTimer = timers.removeNextEventTimer();
    assertNotNull(eowTimer);

    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.onTimers(Collections.singletonList(eowTimer));
    r2.persist();
    WorkItemCommitRequest c2 = persistAndApply(s2);

    assertEquals(1, outputs.size());
    assertEquals(1, backend.getRecordedRequests().size());
    assertThat(
        fetchedTagSuffixes(backend.getRecordedRequests().get(0)),
        containsInAnyOrder("B:ubuf", "B:ucombinedMetadata", "H:uextra", "H:uhold", "V:upaneInfo"));
    // Baseline deletes empty paneInfo and empty combinedMetadata alongside buf and hold.
    assertThat(mutationSummaries(c2), containsInAnyOrder("B_DEL:ubuf", "H_RST:uhold"));
  }

  @Test
  public void testDefaultTriggerCombineNewKey() throws Exception {
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(10));
    WindowingStrategy<Object, IntervalWindow> strategy = WindowingStrategy.of(windowFn);
    AppliedCombineFn<String, Integer, ?, Integer> combineFn =
        AppliedCombineFn.withInputCoder(
            Sum.ofIntegers(),
            CoderRegistry.createDefault(),
            KvCoder.of(StringUtf8Coder.of(), VarIntCoder.of()));
    SystemReduceFn<String, Integer, ?, Integer, IntervalWindow> reduceFn =
        SystemReduceFn.combining(StringUtf8Coder.of(), combineFn);
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    List<WindowedValue<KV<String, Integer>>> outputs = new ArrayList<>();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10_000));

    // Work item 1: is_new_key = true.
    WindmillStateInternals<String> s1 = newStateInternals(true);
    ReduceFnRunner<String, Integer, Integer, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(5, Instant.ofEpochMilli(100), w, PaneInfo.NO_FIRING))));
    r1.persist();
    persistAndApply(s1);
    assertEquals(0, backend.getRecordedRequests().size());

    // Work item 2: warm firing on next work item (is_new_key = false).
    backend.clearRecorded();
    timers.advanceInputWatermark(Instant.ofEpochMilli(10_000));
    TimerData eowTimer = timers.removeNextEventTimer();
    assertNotNull(eowTimer);

    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Integer, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.onTimers(Collections.singletonList(eowTimer));
    r2.persist();
    WorkItemCommitRequest c2 = persistAndApply(s2);

    assertEquals(1, outputs.size());
    assertEquals(Integer.valueOf(5), outputs.get(0).getValue().getValue());
    // Baseline still fetches extra, paneInfo, and combinedMetadata (is_new_key only lived 1 item).
    assertEquals(1, backend.getRecordedRequests().size());
    assertThat(
        fetchedTagSuffixes(backend.getRecordedRequests().get(0)),
        containsInAnyOrder("B:ucombinedMetadata", "H:uextra", "V:upaneInfo"));
    assertThat(mutationSummaries(c2), containsInAnyOrder("B_DEL:ubuf", "H_RST:uhold"));
  }

  @Test
  public void testDefaultTriggerCombineNewKeyTrackedFiresInZeroRounds() throws Exception {
    cache =
        WindmillStateCache.builder()
            .setSizeMb(16)
            .setSupportMapViaMultimap(true)
            .setEnableTieredCache(true)
            .setEnableTrackedNewKeys(true)
            .build();
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(10));
    WindowingStrategy<Object, IntervalWindow> strategy = WindowingStrategy.of(windowFn);
    AppliedCombineFn<String, Integer, ?, Integer> combineFn =
        AppliedCombineFn.withInputCoder(
            Sum.ofIntegers(),
            CoderRegistry.createDefault(),
            KvCoder.of(StringUtf8Coder.of(), VarIntCoder.of()));
    SystemReduceFn<String, Integer, ?, Integer, IntervalWindow> reduceFn =
        SystemReduceFn.combining(StringUtf8Coder.of(), combineFn);
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    List<WindowedValue<KV<String, Integer>>> outputs = new ArrayList<>();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10_000));

    // Work item 1: is_new_key = true -> key becomes tracked on TieredWindmillStateCache.
    long t1 = workToken++;
    WindmillComputationKey compKey =
        WindmillComputationKey.create(COMPUTATION, KEY_BYTES, SHARDING_KEY);
    WindmillStateInternals<String> s1 =
        new WindmillStateInternals<>(
            "k1",
            FAMILY,
            backend.newReader(KEY_BYTES, SHARDING_KEY, t1),
            true,
            cache
                .forComputation(COMPUTATION)
                .forKey(compKey, cacheToken, t1, true)
                .forFamily(FAMILY),
            WindmillTagEncodingV1.instance(),
            WindmillStateTrafficTest::noopScope);
    ReduceFnRunner<String, Integer, Integer, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(5, Instant.ofEpochMilli(100), w, PaneInfo.NO_FIRING))));
    r1.persist();
    persistAndApply(s1);
    assertEquals(0, backend.getRecordedRequests().size());

    // Work item 2: is_new_key = false -> tracked key fires in 0 fetch rounds!
    backend.clearRecorded();
    timers.advanceInputWatermark(Instant.ofEpochMilli(10_000));
    TimerData eowTimer = timers.removeNextEventTimer();
    assertNotNull(eowTimer);

    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Integer, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.onTimers(Collections.singletonList(eowTimer));
    r2.persist();
    WorkItemCommitRequest c2 = persistAndApply(s2);

    assertEquals(1, outputs.size());
    assertEquals(Integer.valueOf(5), outputs.get(0).getValue().getValue());
    assertEquals(0, backend.getRecordedRequests().size());
    assertThat(mutationSummaries(c2), containsInAnyOrder("B_DEL:ubuf", "H_RST:uhold"));
  }

  @Test
  public void testNonDefaultTriggerEarlyAndRepeatFiring() throws Exception {
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(60));
    WindowingStrategy<Object, IntervalWindow> strategy =
        WindowingStrategy.of(windowFn)
            .withTrigger(
                AfterWatermark.pastEndOfWindow()
                    .withEarlyFirings(
                        AfterProcessingTime.pastFirstElementInPane()
                            .plusDelayOf(Duration.standardSeconds(5)))
                    .withLateFirings(AfterPane.elementCountAtLeast(2)))
            .withAllowedLateness(Duration.standardSeconds(60))
            .withMode(AccumulationMode.DISCARDING_FIRED_PANES);
    SystemReduceFn<String, Integer, Iterable<Integer>, Iterable<Integer>, IntervalWindow> reduceFn =
        SystemReduceFn.buffering(VarIntCoder.of());
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    timers.advanceProcessingTime(Instant.ofEpochMilli(1_000));
    List<WindowedValue<KV<String, Iterable<Integer>>>> outputs = new ArrayList<>();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(60_000));

    // Element 1 (cold): fetches closed, delayed, and (before 2.4) late count.
    WindmillStateInternals<String> s1 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(1, Instant.ofEpochMilli(100), w, PaneInfo.NO_FIRING))));
    r1.persist();
    persistAndApply(s1);
    assertEquals(1, backend.getRecordedRequests().size());
    assertThat(
        fetchedTagSuffixes(backend.getRecordedRequests().get(0)),
        containsInAnyOrder("B:ucount", "B:udelayed", "V:uclosed"));

    // Element 2 (warm cache): baseline rewrites delayed (W2) and re-adds hold (W10).
    backend.clearRecorded();
    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(2, Instant.ofEpochMilli(200), w, PaneInfo.NO_FIRING))));
    r2.persist();
    WorkItemCommitRequest c2 = persistAndApply(s2);
    assertEquals(0, backend.getRecordedRequests().size());
    assertThat(mutationSummaries(c2), containsInAnyOrder("B_ADD:ubuf"));

    // Early firing 1 (cold): baseline takes 2 rounds (trigger decision, then emit).
    evictCache();
    backend.clearRecorded();
    timers.advanceProcessingTime(Instant.ofEpochMilli(10_000));
    TimerData early1 = timers.removeNextProcessingTimer();
    assertNotNull(early1);
    WindmillStateInternals<String> s3 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r3 =
        newReduceRunner(strategy, reduceFn, s3, timers, outputs);
    r3.onTimers(Collections.singletonList(early1));
    r3.persist();
    persistAndApply(s3);
    assertEquals(1, outputs.size());
    assertEquals(2, backend.getRecordedRequests().size());

    // Element 3 + Early firing 2 (warm cache): baseline fetches extra alone (W20).
    WindmillStateInternals<String> s4 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r4 =
        newReduceRunner(strategy, reduceFn, s4, timers, outputs);
    r4.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(3, Instant.ofEpochMilli(300), w, PaneInfo.NO_FIRING))));
    r4.persist();
    persistAndApply(s4);

    backend.clearRecorded();
    timers.advanceProcessingTime(Instant.ofEpochMilli(20_000));
    TimerData early2 = timers.removeNextProcessingTimer();
    assertNotNull(early2);
    WindmillStateInternals<String> s5 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r5 =
        newReduceRunner(strategy, reduceFn, s5, timers, outputs);
    r5.onTimers(Collections.singletonList(early2));
    r5.persist();
    persistAndApply(s5);
    assertEquals(2, outputs.size());
    // Extra hold is cached (5.1); late-trigger count is only prefetched (never read) -> 0 rounds.
    assertEquals(0, backend.getRecordedRequests().size());
  }

  @Test
  public void testRepeatEarlyFiringWithoutLateTrigger() throws Exception {
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(60));
    WindowingStrategy<Object, IntervalWindow> strategy =
        WindowingStrategy.of(windowFn)
            .withTrigger(
                AfterWatermark.pastEndOfWindow()
                    .withEarlyFirings(
                        AfterProcessingTime.pastFirstElementInPane()
                            .plusDelayOf(Duration.standardSeconds(5))))
            .withAllowedLateness(Duration.ZERO)
            .withMode(AccumulationMode.DISCARDING_FIRED_PANES);
    SystemReduceFn<String, Integer, Iterable<Integer>, Iterable<Integer>, IntervalWindow> reduceFn =
        SystemReduceFn.buffering(VarIntCoder.of());
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    timers.advanceProcessingTime(Instant.ofEpochMilli(1_000));
    List<WindowedValue<KV<String, Iterable<Integer>>>> outputs = new ArrayList<>();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(60_000));

    WindmillStateInternals<String> s1 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(1, Instant.ofEpochMilli(100), w, PaneInfo.NO_FIRING))));
    r1.persist();
    persistAndApply(s1);

    timers.advanceProcessingTime(Instant.ofEpochMilli(10_000));
    TimerData early1 = timers.removeNextProcessingTimer();
    assertNotNull(early1);
    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.onTimers(Collections.singletonList(early1));
    r2.persist();
    persistAndApply(s2);
    assertEquals(1, outputs.size());

    WindmillStateInternals<String> s3 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r3 =
        newReduceRunner(strategy, reduceFn, s3, timers, outputs);
    r3.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(2, Instant.ofEpochMilli(200), w, PaneInfo.NO_FIRING))));
    r3.persist();
    persistAndApply(s3);

    backend.clearRecorded();
    timers.advanceProcessingTime(Instant.ofEpochMilli(20_000));
    TimerData early2 = timers.removeNextProcessingTimer();
    assertNotNull(early2);
    WindmillStateInternals<String> s4 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r4 =
        newReduceRunner(strategy, reduceFn, s4, timers, outputs);
    r4.onTimers(Collections.singletonList(early2));
    r4.persist();
    persistAndApply(s4);
    assertEquals(2, outputs.size());
    // Read-only empty extra hold is cached after early1 (5.1) -> 0 rounds on early2.
    assertEquals(0, backend.getRecordedRequests().size());
  }

  @Test
  public void testAccumulatingFinalPaneFireAlways() throws Exception {
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(10));
    WindowingStrategy<Object, IntervalWindow> strategy =
        WindowingStrategy.of(windowFn)
            .withMode(AccumulationMode.ACCUMULATING_FIRED_PANES)
            .withClosingBehavior(ClosingBehavior.FIRE_ALWAYS);
    SystemReduceFn<String, Integer, Iterable<Integer>, Iterable<Integer>, IntervalWindow> reduceFn =
        SystemReduceFn.buffering(VarIntCoder.of());
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    List<WindowedValue<KV<String, Iterable<Integer>>>> outputs = new ArrayList<>();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10_000));

    WindmillStateInternals<String> s1 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(9, Instant.ofEpochMilli(100), w, PaneInfo.NO_FIRING))));
    r1.persist();
    persistAndApply(s1);

    evictCache();
    backend.clearRecorded();
    timers.advanceInputWatermark(Instant.ofEpochMilli(10_000));
    TimerData gcTimer = timers.removeNextEventTimer();
    assertNotNull(gcTimer);
    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.onTimers(Collections.singletonList(gcTimer));
    r2.persist();
    persistAndApply(s2);
    assertEquals(1, backend.getRecordedRequests().size());
    assertThat(
        fetchedTagSuffixes(backend.getRecordedRequests().get(0)),
        containsInAnyOrder(
            "B:ucount", "B:ubuf", "B:ucombinedMetadata", "H:uextra", "H:uhold", "V:upaneInfo"));
  }

  @Test
  public void testMergingWindowsSessionsTimerPath() throws Exception {
    Sessions sessions = Sessions.withGapDuration(Duration.standardSeconds(10));
    WindowingStrategy<Object, IntervalWindow> strategy =
        WindowingStrategy.of(sessions)
            .withTrigger(
                AfterWatermark.pastEndOfWindow()
                    .withEarlyFirings(
                        AfterProcessingTime.pastFirstElementInPane()
                            .plusDelayOf(Duration.standardSeconds(5))));
    SystemReduceFn<String, Integer, Iterable<Integer>, Iterable<Integer>, IntervalWindow> reduceFn =
        SystemReduceFn.buffering(VarIntCoder.of());
    InMemoryTimerInternals timers = new InMemoryTimerInternals();
    timers.advanceInputWatermark(Instant.ofEpochMilli(0));
    timers.advanceProcessingTime(Instant.ofEpochMilli(1_000));
    List<WindowedValue<KV<String, Iterable<Integer>>>> outputs = new ArrayList<>();
    IntervalWindow w =
        new IntervalWindow(Instant.ofEpochMilli(1_000), Instant.ofEpochMilli(11_000));

    WindmillStateInternals<String> s1 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r1 =
        newReduceRunner(strategy, reduceFn, s1, timers, outputs);
    r1.processElements(
        KeyedWorkItems.elementsWorkItem(
            "k1",
            Collections.singletonList(
                WindowedValues.of(1, Instant.ofEpochMilli(1_000), w, PaneInfo.NO_FIRING))));
    r1.persist();
    persistAndApply(s1);

    // Cold timer path: baseline fetches tree alone in round 1, trigger in round 2, emit in round 3.
    evictCache();
    backend.clearRecorded();
    timers.advanceProcessingTime(Instant.ofEpochMilli(10_000));
    TimerData early = timers.removeNextProcessingTimer();
    assertNotNull(early);
    WindmillStateInternals<String> s2 = newStateInternals(false);
    ReduceFnRunner<String, Integer, Iterable<Integer>, IntervalWindow> r2 =
        newReduceRunner(strategy, reduceFn, s2, timers, outputs);
    r2.onTimers(Collections.singletonList(early));
    r2.persist();
    persistAndApply(s2);
    assertEquals(3, backend.getRecordedRequests().size());
    assertThat(
        fetchedTagSuffixes(backend.getRecordedRequests().get(0)), containsInAnyOrder("V:utree"));
  }

  @Test
  public void testStatefulDoFnSequentialVsPrefetchedAndClearEmpty() {
    StateNamespace ns = StateNamespaces.global();
    StateTag<ValueState<String>> v1 = StateTags.value("v1", StringUtf8Coder.of());
    StateTag<ValueState<String>> v2 = StateTags.value("v2", StringUtf8Coder.of());
    StateTag<ValueState<String>> v3 = StateTags.value("v3", StringUtf8Coder.of());
    StateTag<BagState<String>> b1 = StateTags.bag("b1", StringUtf8Coder.of());
    StateTag<CombiningState<Integer, int[], Integer>> c1 =
        StateTags.combiningValueFromInputInternal("c1", VarIntCoder.of(), Sum.ofIntegers());

    // Sequential cold reads = 3 rounds.
    WindmillStateInternals<String> s1 = newStateInternals(false);
    s1.state(ns, v1).read();
    s1.state(ns, v2).read();
    s1.state(ns, v3).read();
    persistAndApply(s1);
    assertEquals(3, backend.getRecordedRequests().size());

    // Prefetched cold reads = 1 round.
    evictCache();
    backend.clearRecorded();
    WindmillStateInternals<String> s2 = newStateInternals(false);
    ValueState<String> sv1 = s2.state(ns, v1).readLater();
    ValueState<String> sv2 = s2.state(ns, v2).readLater();
    ValueState<String> sv3 = s2.state(ns, v3).readLater();
    BagState<String> sb1 = s2.state(ns, b1).readLater();
    CombiningState<Integer, int[], Integer> sc1 = s2.state(ns, c1).readLater();
    sv1.read();
    sv2.read();
    sv3.read();
    sb1.read();
    sc1.read();
    sv1.clear();
    sb1.clear();
    WorkItemCommitRequest c = persistAndApply(s2);
    assertEquals(1, backend.getRecordedRequests().size());
    // Deletes of known-empty v1/b1/c1 and read-only c1 rewrite are all elided (1.1-1.3).
    assertTrue(mutationSummaries(c).isEmpty());
  }

  @Test
  public void testSideInputFetcherBlockedMap() {
    FixedWindows windowFn = FixedWindows.of(Duration.standardSeconds(10));
    PCollectionView<String> view =
        TestPipeline.create()
            .apply(Create.empty(StringUtf8Coder.of()))
            .apply(Window.into(windowFn))
            .apply(View.asSingleton());
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10_000));
    StreamingModeExecutionContext.StepContext stepContext =
        mock(StreamingModeExecutionContext.StepContext.class);

    // Work item 1: side input ready -> blockedMap read empty; baseline sends V_DEL on persist.
    WindmillStateInternals<String> s1 = newStateInternals(false);
    when(stepContext.stateInternals()).thenReturn((StateInternals) s1);
    when(stepContext.issueSideInputFetch(
            eq(view), any(BoundedWindow.class), eq(SideInputState.UNKNOWN)))
        .thenReturn(true);
    StreamingSideInputFetcher<String, IntervalWindow> f1 =
        new StreamingSideInputFetcher<>(
            Collections.singletonList(view),
            StringUtf8Coder.of(),
            WindowingStrategy.of(windowFn),
            stepContext);
    assertFalse(
        f1.storeIfBlocked(WindowedValues.of("a", Instant.ofEpochMilli(1), w, PaneInfo.NO_FIRING)));
    f1.persist();
    WorkItemCommitRequest c1 = persistAndApply(s1);
    assertEquals(1, backend.getRecordedRequests().size());
    assertTrue(mutationSummaries(c1).isEmpty());

    // Work item 2: side input becomes not ready -> blockedMap written.
    backend.clearRecorded();
    WindmillStateInternals<String> s2 = newStateInternals(false);
    when(stepContext.stateInternals()).thenReturn((StateInternals) s2);
    when(stepContext.issueSideInputFetch(
            eq(view), any(BoundedWindow.class), eq(SideInputState.UNKNOWN)))
        .thenReturn(false);
    StreamingSideInputFetcher<String, IntervalWindow> f2 =
        new StreamingSideInputFetcher<>(
            Collections.singletonList(view),
            StringUtf8Coder.of(),
            WindowingStrategy.of(windowFn),
            stepContext);
    assertTrue(
        f2.storeIfBlocked(WindowedValues.of("b", Instant.ofEpochMilli(2), w, PaneInfo.NO_FIRING)));
    f2.persist();
    WorkItemCommitRequest c2 = persistAndApply(s2);
    assertThat(
        mutationSummaries(c2),
        containsInAnyOrder("B_ADD:uelem", "H_ADD:uholdForSideinput", "V_WRITE:ublockedMap"));

    // Work item 3: same window still blocked -> baseline rewrites unchanged blockedMap.
    backend.clearRecorded();
    WindmillStateInternals<String> s3 = newStateInternals(false);
    when(stepContext.stateInternals()).thenReturn((StateInternals) s3);
    StreamingSideInputFetcher<String, IntervalWindow> f3 =
        new StreamingSideInputFetcher<>(
            Collections.singletonList(view),
            StringUtf8Coder.of(),
            WindowingStrategy.of(windowFn),
            stepContext);
    assertTrue(
        f3.storeIfBlocked(WindowedValues.of("c", Instant.ofEpochMilli(3), w, PaneInfo.NO_FIRING)));
    f3.persist();
    WorkItemCommitRequest c3 = persistAndApply(s3);
    assertThat(mutationSummaries(c3), containsInAnyOrder("B_ADD:uelem", "V_WRITE:ublockedMap"));
  }

  @Test
  public void testKwiSideInputKeyCell() {
    WindmillStateInternals<String> s1 = newStateInternals(false);
    StreamingModeExecutionContext.StepContext stepContext =
        mock(StreamingModeExecutionContext.StepContext.class);
    when(stepContext.stateInternals()).thenReturn((StateInternals) s1);
    StreamingSideInputFetcher<Integer, IntervalWindow> fetcher =
        mock(StreamingSideInputFetcher.class);
    when(fetcher.getReadyWindows()).thenReturn(Collections.emptySet());
    when(fetcher.prefetchElements(any())).thenReturn(Collections.emptyList());
    when(fetcher.prefetchTimers(any())).thenReturn(Collections.emptyList());
    DoFnRunner<KeyedWorkItem<String, Integer>, KV<String, Integer>> delegate =
        mock(DoFnRunner.class);

    StreamingKeyedWorkItemSideInputDoFnRunner<String, Integer, KV<String, Integer>, IntervalWindow>
        runner =
            new StreamingKeyedWorkItemSideInputDoFnRunner<>(
                delegate, StringUtf8Coder.of(), fetcher, stepContext);
    runner.startBundle();
    IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10));
    runner.processElement(
        new ValueInEmptyWindows<>(
            KeyedWorkItems.elementsWorkItem(
                "k1",
                Collections.singletonList(
                    WindowedValues.of(1, Instant.ofEpochMilli(1), w, PaneInfo.NO_FIRING)))));
    runner.finishBundle();
    WorkItemCommitRequest c1 = persistAndApply(s1);
    // Baseline reads and writes the redundant "key" cell.
    assertEquals(1, backend.getRecordedRequests().size());
    assertThat(
        fetchedTagSuffixes(backend.getRecordedRequests().get(0)), containsInAnyOrder("V:ukey"));
    assertThat(mutationSummaries(c1), containsInAnyOrder("V_WRITE:ukey"));
  }

  static class PausingSdf extends DoFn<String, Long> {
    @ProcessElement
    public ProcessContinuation processElement(
        RestrictionTracker<org.apache.beam.sdk.io.range.OffsetRange, Long> tracker,
        OutputReceiver<Long> out) {
      long pos = tracker.currentRestriction().getFrom();
      if (tracker.tryClaim(pos)) {
        out.output(pos);
      }
      return ProcessContinuation.resume();
    }

    @GetInitialRestriction
    public org.apache.beam.sdk.io.range.OffsetRange getInitialRestriction() {
      return new org.apache.beam.sdk.io.range.OffsetRange(0, 10);
    }

    @NewTracker
    public RestrictionTracker<org.apache.beam.sdk.io.range.OffsetRange, Long> newTracker(
        @Restriction org.apache.beam.sdk.io.range.OffsetRange r) {
      return new OffsetRangeTracker(r);
    }

    @GetInitialWatermarkEstimatorState
    public Instant getInitialWatermarkEstimatorState() {
      return BoundedWindow.TIMESTAMP_MIN_VALUE;
    }

    @NewWatermarkEstimator
    public org.apache.beam.sdk.transforms.splittabledofn.WatermarkEstimator<Instant>
        newWatermarkEstimator(@WatermarkEstimatorState Instant state) {
      return new org.apache.beam.sdk.transforms.splittabledofn.WatermarkEstimators.Manual(state);
    }
  }

  @Test
  public void testSplittableDoFnResume() throws Exception {
    ScheduledExecutorService ses = Executors.newSingleThreadScheduledExecutor();
    try {
      WindowingStrategy<String, IntervalWindow> strategy =
          (WindowingStrategy) WindowingStrategy.of(FixedWindows.of(Duration.standardSeconds(10)));
      IntervalWindow w = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10_000));
      InMemoryTimerInternals timers = new InMemoryTimerInternals();
      timers.advanceProcessingTime(Instant.ofEpochMilli(1_000));
      PipelineOptions options = PipelineOptionsFactory.create();
      TupleTag<Long> mainTag = new TupleTag<>();
      WindowedValueMultiReceiver receiver =
          new WindowedValueMultiReceiver() {
            @Override
            public <T> void output(TupleTag<T> tag, WindowedValue<T> output) {}
          };

      PausingSdf sdf = new PausingSdf();
      ProcessFn<String, Long, org.apache.beam.sdk.io.range.OffsetRange, Long, Instant> processFn =
          new ProcessFn<>(
              sdf,
              StringUtf8Coder.of(),
              org.apache.beam.sdk.io.range.OffsetRange.Coder.of(),
              org.apache.beam.sdk.coders.InstantCoder.of(),
              strategy,
              Collections.emptyMap());
      processFn.setup(options);
      processFn.setSideInputReader(NullSideInputReader.empty());
      processFn.setTimerInternalsFactory(k -> timers);
      processFn.setProcessElementInvoker(
          new OutputAndTimeBoundedSplittableProcessElementInvoker<>(
              sdf,
              options,
              receiver,
              mainTag,
              NullSideInputReader.empty(),
              ses,
              100,
              Duration.standardSeconds(10),
              () -> null));

      // Call 1: initial element (is_new_key) -> 0 reads, writes element/restriction/hold.
      WindmillStateInternals<String> s1 = newStateInternals(true);
      processFn.setStateInternalsFactory(k -> s1);
      KeyedWorkItem<byte[], KV<String, org.apache.beam.sdk.io.range.OffsetRange>> init =
          KeyedWorkItems.elementsWorkItem(
              new byte[] {1},
              Collections.singletonList(
                  WindowedValues.of(
                      KV.of("e", new org.apache.beam.sdk.io.range.OffsetRange(0, 10)),
                      Instant.ofEpochMilli(100),
                      w,
                      PaneInfo.NO_FIRING)));
      // Invoke via ProcessFn's standard SimpleDoFnRunner.
      org.apache.beam.runners.core.StepContext sc1 =
          mock(org.apache.beam.runners.core.StepContext.class);
      when(sc1.stateInternals()).thenReturn(s1);
      when(sc1.timerInternals()).thenReturn(timers);
      DoFnRunner runner1 =
          new org.apache.beam.runners.core.SimpleDoFnRunner<>(
              options,
              processFn,
              NullSideInputReader.empty(),
              receiver,
              mainTag,
              Collections.emptyList(),
              sc1,
              null,
              Collections.emptyMap(),
              strategy,
              org.apache.beam.sdk.transforms.DoFnSchemaInformation.create(),
              Collections.emptyMap());
      runner1.startBundle();
      runner1.processElement(new ValueInEmptyWindows<>(init));
      runner1.finishBundle();
      persistAndApply(s1);
      assertEquals(0, backend.getRecordedRequests().size());

      // Call 2: cold resume via timer -> baseline takes 2 rounds (3 values, then hold at persist).
      evictCache();
      backend.clearRecorded();
      timers.advanceProcessingTime(Instant.ofEpochMilli(2_000));
      TimerData resumeTimer = timers.removeNextProcessingTimer();
      assertNotNull(resumeTimer);
      WindmillStateInternals<String> s2 = newStateInternals(false);
      processFn.setStateInternalsFactory(k -> s2);
      org.apache.beam.runners.core.StepContext sc2 =
          mock(org.apache.beam.runners.core.StepContext.class);
      when(sc2.stateInternals()).thenReturn(s2);
      when(sc2.timerInternals()).thenReturn(timers);
      DoFnRunner runner2 =
          new org.apache.beam.runners.core.SimpleDoFnRunner<>(
              options,
              processFn,
              NullSideInputReader.empty(),
              receiver,
              mainTag,
              Collections.emptyList(),
              sc2,
              null,
              Collections.emptyMap(),
              strategy,
              org.apache.beam.sdk.transforms.DoFnSchemaInformation.create(),
              Collections.emptyMap());
      runner2.startBundle();
      runner2.processElement(
          new ValueInEmptyWindows<>(
              KeyedWorkItems.timersWorkItem(
                  new byte[] {1}, Collections.singletonList(resumeTimer))));
      runner2.finishBundle();
      persistAndApply(s2);
      assertEquals(2, backend.getRecordedRequests().size());
      assertThat(
          fetchedTagSuffixes(backend.getRecordedRequests().get(1)), containsInAnyOrder("H:uhold"));
    } finally {
      ses.shutdownNow();
    }
  }

  @Test
  public void testMapAndSetViaMultimap() {
    StateNamespace ns = StateNamespaces.global();
    StateTag<MapState<String, String>> mapTag =
        StateTags.map("m", StringUtf8Coder.of(), StringUtf8Coder.of());
    StateTag<SetState<String>> setTag = StateTags.set("s", StringUtf8Coder.of());

    WindmillStateInternals<String> s1 = newStateInternals(false);
    MapState<String, String> m = s1.state(ns, mapTag);
    SetState<String> set = s1.state(ns, setTag);
    ReadableState<String> a = m.get("a").readLater();
    ReadableState<String> b = m.get("b").readLater();
    ReadableState<Boolean> c = set.contains("c").readLater();
    a.read();
    b.read();
    c.read();
    assertEquals(1, backend.getRecordedRequests().size());

    // putIfAbsent and addIfAbsent each read eagerly when cold (2 additional rounds).
    backend.clearRecorded();
    m.putIfAbsent("x", "1");
    set.addIfAbsent("y");
    assertEquals(2, backend.getRecordedRequests().size());
    WorkItemCommitRequest commit = persistAndApply(s1);
    assertEquals(2, commit.getMultimapUpdatesCount());
  }
}
