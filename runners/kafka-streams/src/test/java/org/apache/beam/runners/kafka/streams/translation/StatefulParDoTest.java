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
package org.apache.beam.runners.kafka.streams.translation;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.Iterables;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.beam.runners.core.StatefulDoFnRunner;
import org.apache.beam.runners.core.metrics.MetricsContainerStepMap;
import org.apache.beam.runners.kafka.streams.KafkaStreamsPipelineOptions;
import org.apache.beam.runners.kafka.streams.KafkaStreamsTestRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.LengthPrefixCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.MapState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyDescription;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests user state in an executable stage: that it outlives a bundle, and that it goes away once
 * its window has expired.
 */
@RunWith(JUnit4.class)
public class StatefulParDoTest {

  private static final String STATEFUL = "sum-ParMultiDo-RunningSum-";
  private static final String STORE = STATEFUL + ExecutableStageTranslator.USER_STATE_STORE_SUFFIX;
  private static final Duration WINDOW = Duration.millis(10);
  private static final Duration LATENESS = Duration.millis(5);

  /** Records the sum so far of its key and window, and clears it when told to add zero. */
  private static class RunningSumFn extends DoFn<KV<String, Integer>, String> {
    private final SharedTestCollector<String> sums;

    @StateId("sum")
    private final StateSpec<ValueState<Integer>> sumSpec = StateSpecs.value(VarIntCoder.of());

    RunningSumFn(SharedTestCollector<String> sums) {
      this.sums = sums;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Integer> element, @StateId("sum") ValueState<Integer> sum) {
      if (element.getValue() == 0) {
        sum.clear();
        return;
      }
      @Nullable Integer previous = sum.read();
      int updated = (previous == null ? 0 : previous) + element.getValue();
      sum.write(updated);
      sums.record(element.getKey() + "=" + updated);
    }
  }

  private static Pipeline pipeline(int maxBundleSize) {
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(maxBundleSize);
    return Pipeline.create(options);
  }

  private static Pipeline windowedSumPipeline(SharedTestCollector<String> sums) {
    Pipeline pipeline = pipeline(1);
    pipeline
        .apply(Create.of(KV.of("unused", 1)))
        .apply(
            Window.<KV<String, Integer>>into(FixedWindows.of(WINDOW))
                .withAllowedLateness(LATENESS)
                .discardingFiredPanes())
        .apply("sum", ParDo.of(new RunningSumFn(sums)));
    return pipeline;
  }

  /**
   * Feeds the stateful stage of {@link #windowedSumPipeline} through its repartition topic, so that
   * a test decides where the watermark is when an element arrives.
   */
  private static class StageInput implements AutoCloseable {
    private final KafkaStreamsTranslationContext context;
    private final String upstreamId;
    private final TopologyTestDriver driver;
    private final TestInputTopic<byte[], KStreamsPayload<KV<String, Integer>>> topic;

    StageInput(Pipeline pipeline) {
      context = KafkaStreamsTestRunner.translate(pipeline);
      upstreamId = upstreamOf(STATEFUL + GroupByKeyTranslator.SHUFFLE_SUFFIX);
      driver =
          new TopologyTestDriver(
              context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline));
      // The runner does not know VarIntCoder, so it reads those values length-prefixed.
      KStreamsPayloadSerde<KV<String, Integer>> serde =
          new KStreamsPayloadSerde<>(
              WindowedValues.getFullCoder(
                  KvCoder.of(StringUtf8Coder.of(), LengthPrefixCoder.of(VarIntCoder.of())),
                  IntervalWindow.getCoder()));
      topic =
          driver.createInputTopic(
              GroupByKeyTranslator.repartitionTopic(
                  STATEFUL, context.getPipelineOptions().getApplicationId()),
              Serdes.ByteArray().serializer(),
              serde.serializer());
    }

    private String upstreamOf(String nodeName) {
      for (TopologyDescription.Subtopology part :
          context.getTopology().describe().subtopologies()) {
        for (TopologyDescription.Node node : part.nodes()) {
          if (node.name().equals(nodeName)) {
            return Iterables.getOnlyElement(node.predecessors()).name();
          }
        }
      }
      throw new AssertionError("no node named " + nodeName);
    }

    /** An element in every window given by its start. */
    void element(String key, int value, long... windowStarts) {
      List<BoundedWindow> windows = new ArrayList<>();
      for (long start : windowStarts) {
        windows.add(new IntervalWindow(new Instant(start), WINDOW));
      }
      topic.pipeInput(
          key.getBytes(StandardCharsets.UTF_8),
          KStreamsPayload.data(
              WindowedValues.of(
                  KV.of(key, value), new Instant(windowStarts[0]), windows, PaneInfo.NO_FIRING)));
    }

    void watermark(long millis) {
      topic.pipeInput(new byte[0], KStreamsPayload.watermark(millis, upstreamId, 0, 1));
    }

    /** The number of cells in a store, which leaves out the watermark kept in the cleanup store. */
    int entries(String storeName) {
      int count = 0;
      try (KeyValueIterator<byte[], byte[]> it =
          driver.<byte[], byte[]>getKeyValueStore(storeName).all()) {
        while (it.hasNext()) {
          if (!Arrays.equals(it.next().key, UserStateStore.WATERMARK_KEY)) {
            count++;
          }
        }
      }
      return count;
    }

    long droppedElements() {
      long dropped = 0;
      for (MetricResult<Long> counter :
          MetricsContainerStepMap.asAttemptedOnlyMetricResults(context.getMetricsContainerStepMap())
              .queryMetrics(
                  MetricsFilter.builder()
                      .addNameFilter(
                          MetricNameFilter.named(
                              StatefulDoFnRunner.class,
                              StatefulDoFnRunner.DROPPED_DUE_TO_LATENESS_COUNTER))
                      .build())
              .getCounters()) {
        dropped += counter.getAttempted();
      }
      return dropped;
    }

    @Override
    public void close() {
      driver.close();
    }
  }

  private static void assertSumsPerKey(int maxBundleSize) {
    try (SharedTestCollector<String> sums = SharedTestCollector.create()) {
      Pipeline pipeline = pipeline(maxBundleSize);
      pipeline
          .apply(Create.of(KV.of("a", 1), KV.of("b", 10), KV.of("a", 1), KV.of("b", 10)))
          .apply("sum", ParDo.of(new RunningSumFn(sums)));

      KafkaStreamsTestRunner.run(pipeline);

      assertThat(sums.recorded(), containsInAnyOrder("a=1", "a=2", "b=10", "b=20"));
    }
  }

  @Test
  public void stateIsSharedByTheElementsOfAKeyInOneBundle() {
    assertSumsPerKey(1000);
  }

  @Test
  public void stateIsKeptFromOneBundleToTheNext() {
    assertSumsPerKey(1);
  }

  @Test
  public void stateIsDeletedOnceItsWindowHasExpired() {
    try (SharedTestCollector<String> sums = SharedTestCollector.create();
        StageInput input = new StageInput(windowedSumPipeline(sums))) {
      input.element("a", 1, 0);
      input.element("a", 1, 10);
      assertThat(input.entries(STORE), is(2));

      // The first window ends at 9 and accepts late elements up to 14, so its state has to survive
      // a watermark of 14.
      input.watermark(14);
      assertThat(input.entries(STORE), is(2));
      input.element("a", 1, 0);

      input.watermark(15);
      assertThat(input.entries(STORE), is(1));
      assertThat(input.entries(STORE + "-cleanup"), is(1));

      input.watermark(25);
      assertThat(input.entries(STORE), is(0));
      assertThat(input.entries(STORE + "-cleanup"), is(0));
      assertThat(sums.recorded(), contains("a=1", "a=1", "a=2"));
    }
  }

  @Test
  public void anElementIsDroppedOnlyFromItsExpiredWindows() {
    try (SharedTestCollector<String> sums = SharedTestCollector.create();
        StageInput input = new StageInput(windowedSumPipeline(sums))) {
      input.element("a", 1, 0);
      input.watermark(15);

      input.element("a", 5, 0);
      assertThat(sums.recorded(), contains("a=1"));
      assertThat(input.entries(STORE), is(0));
      assertThat(input.droppedElements(), is(1L));

      input.element("a", 7, 0, 10);
      assertThat(sums.recorded(), contains("a=1", "a=7"));
      assertThat(input.droppedElements(), is(2L));
    }
  }

  @Test
  public void clearedStateLeavesNothingBehind() {
    try (SharedTestCollector<String> sums = SharedTestCollector.create();
        StageInput input = new StageInput(windowedSumPipeline(sums))) {
      input.element("a", 1, 0);
      input.element("a", 0, 0);
      assertThat(input.entries(STORE), is(0));
      assertThat(input.entries(STORE + "-cleanup"), is(0));

      input.element("a", 3, 0);
      assertThat(sums.recorded(), contains("a=1", "a=3"));
    }
  }

  /** Adds to a bag, except that zero clears it first, and records how many values it holds. */
  private static class BagFn extends DoFn<KV<String, Integer>, String> {
    private final SharedTestCollector<String> sizes;

    @StateId("bag")
    private final StateSpec<BagState<Integer>> bagSpec = StateSpecs.bag(VarIntCoder.of());

    BagFn(SharedTestCollector<String> sizes) {
      this.sizes = sizes;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Integer> element, @StateId("bag") BagState<Integer> bag) {
      if (element.getValue() == 0) {
        bag.clear();
      }
      bag.add(element.getValue());
      bag.add(element.getValue());
      sizes.record(element.getKey() + "=" + Iterables.size(bag.read()));
    }
  }

  private static void assertBagSizes(int maxBundleSize) {
    try (SharedTestCollector<String> sizes = SharedTestCollector.create()) {
      Pipeline pipeline = pipeline(maxBundleSize);
      pipeline
          .apply(Create.of(KV.of("a", 1)))
          .apply("expand", ParDo.of(new ExpandFn()))
          .setCoder(KvCoder.of(StringUtf8Coder.of(), VarIntCoder.of()))
          .apply("bag", ParDo.of(new BagFn(sizes)));

      KafkaStreamsTestRunner.run(pipeline);

      assertThat(sizes.recorded(), contains("a=2", "a=4", "a=2", "a=4"));
    }
  }

  /** Emits 1, 2, 0, 3 in that order, which a Create does not promise. */
  private static class ExpandFn extends DoFn<KV<String, Integer>, KV<String, Integer>> {
    @ProcessElement
    public void processElement(
        @Element KV<String, Integer> element, OutputReceiver<KV<String, Integer>> out) {
      for (int value : new int[] {1, 2, 0, 3}) {
        out.output(KV.of(element.getKey(), value));
      }
    }
  }

  @Test
  public void bagIsAppendedToAndClearedInOneBundle() {
    assertBagSizes(1000);
  }

  @Test
  public void bagIsAppendedToAndClearedAcrossBundles() {
    assertBagSizes(1);
  }

  private static class MapStateFn extends DoFn<KV<String, Integer>, String> {
    @StateId("map")
    private final StateSpec<MapState<String, Integer>> mapSpec =
        StateSpecs.map(StringUtf8Coder.of(), VarIntCoder.of());

    @ProcessElement
    public void processElement(@StateId("map") MapState<String, Integer> map) {
      map.put("x", 1);
    }
  }

  private static class TimeSortedFn extends DoFn<KV<String, Integer>, String> {
    @StateId("sum")
    private final StateSpec<ValueState<Integer>> sumSpec = StateSpecs.value(VarIntCoder.of());

    @RequiresTimeSortedInput
    @ProcessElement
    public void processElement(@StateId("sum") ValueState<Integer> sum) {
      sum.write(1);
    }
  }

  private static class StatelessTimeSortedFn extends DoFn<KV<String, Integer>, String> {
    @RequiresTimeSortedInput
    @ProcessElement
    public void processElement() {}
  }

  private static String translationError(DoFn<KV<String, Integer>, String> fn) {
    Pipeline pipeline = pipeline(1);
    pipeline.apply(Create.of(KV.of("a", 1))).apply("stateful", ParDo.of(fn));
    return translationError(pipeline);
  }

  private static String translationError(Pipeline pipeline) {
    return String.valueOf(
        assertThrows(
                UnsupportedOperationException.class,
                () -> KafkaStreamsTestRunner.translate(pipeline))
            .getMessage());
  }

  @Test
  public void mapStateIsRejectedAtTranslation() {
    assertThat(translationError(new MapStateFn()), containsString("uses state map of a kind"));
  }

  @Test
  public void timeSortedInputIsRejectedAtTranslation() {
    assertThat(translationError(new TimeSortedFn()), containsString("requires time-sorted input"));
  }

  @Test
  public void timeSortedInputWithoutStateIsRejectedAtTranslation() {
    assertThat(
        translationError(new StatelessTimeSortedFn()),
        containsString("requires time-sorted input"));
  }

  @Test
  public void stateInUnmergedWindowsIsRejectedAtTranslation() {
    try (SharedTestCollector<String> sums = SharedTestCollector.create()) {
      Pipeline pipeline = pipeline(1);
      pipeline
          .apply(Create.of(KV.of("a", 1)))
          .apply(Window.into(Sessions.withGapDuration(WINDOW)))
          .apply("sum", ParDo.of(new RunningSumFn(sums)));
      assertThat(translationError(pipeline), containsString("merging windows"));
    }
  }

  @Test
  public void stateIsAllowedOnceWindowsAreMerged() {
    try (SharedTestCollector<String> sums = SharedTestCollector.create()) {
      Pipeline pipeline = pipeline(1);
      pipeline
          .apply(Create.of(KV.of("a", 1), KV.of("a", 2)))
          .apply(Window.into(Sessions.withGapDuration(WINDOW)))
          .apply(GroupByKey.create())
          .apply("total", ParDo.of(new TotalFn()))
          .setCoder(KvCoder.of(StringUtf8Coder.of(), VarIntCoder.of()))
          .apply("sum", ParDo.of(new RunningSumFn(sums)));

      KafkaStreamsTestRunner.run(pipeline);

      assertThat(sums.recorded(), contains("a=3"));
    }
  }

  private static class TotalFn extends DoFn<KV<String, Iterable<Integer>>, KV<String, Integer>> {
    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<Integer>> group, OutputReceiver<KV<String, Integer>> out) {
      int total = 0;
      for (int value : group.getValue()) {
        total += value;
      }
      out.output(KV.of(group.getKey(), total));
    }
  }
}
