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
package org.apache.beam.runners.spark.structuredstreaming.translation.streaming;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.Iterables;
import java.io.Serializable;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import org.apache.beam.runners.spark.StreamingTest;
import org.apache.beam.runners.spark.structuredstreaming.SparkSessionRule;
import org.apache.beam.runners.spark.structuredstreaming.SparkStructuredStreamingPipelineOptions;
import org.apache.beam.runners.spark.structuredstreaming.io.streaming.BeamReaderCache;
import org.apache.beam.runners.spark.structuredstreaming.io.streaming.TestUnboundedSource;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** End to end tests for stateful ParDo on Spark 4 Structured Streaming. */
@RunWith(JUnit4.class)
@Category(StreamingTest.class)
public class StatefulParDoStreamingTest implements Serializable {

  @ClassRule public static final SparkSessionRule SESSION = new SparkSessionRule();

  @Rule public transient TemporaryFolder tempFolder = new TemporaryFolder();

  private static final String TAG_BATCHES = "stateful-batches";
  private static final String TAG_RESTART = "stateful-restart";
  private static final String TAG_CHAINED = "stateful-chained";
  private static final String TAG_NULL_KEY = "stateful-null-key";
  private static final String TAG_EXPIRY = "stateful-expiry";
  private static final String TAG_MULTI_LEAF = "stateful-multi-leaf";
  private static final String TAG_TAGGED_OUTPUT = "stateful-tagged-output";
  private static final String TAG_ADDITIONAL_ONLY = "stateful-additional-only";
  private static final String TAG_LATE_FIRST_VISIT = "stateful-late-first-visit";
  private static final String TAG_HELD_TIMER_OUTPUT = "stateful-held-timer-output";
  private static final String TAG_SIDE_INPUT = "stateful-side-input";

  @After
  public void tearDown() {
    TestUnboundedSource.forget(TAG_BATCHES);
    TestUnboundedSource.forget(TAG_RESTART);
    TestUnboundedSource.forget(TAG_CHAINED);
    TestUnboundedSource.forget(TAG_NULL_KEY);
    TestUnboundedSource.forget(TAG_EXPIRY);
    TestUnboundedSource.forget(TAG_MULTI_LEAF);
    TestUnboundedSource.forget(TAG_TAGGED_OUTPUT);
    TestUnboundedSource.forget(TAG_ADDITIONAL_ONLY);
    TestUnboundedSource.forget(TAG_LATE_FIRST_VISIT);
    TestUnboundedSource.forget(TAG_HELD_TIMER_OUTPUT);
    TestUnboundedSource.forget(TAG_SIDE_INPUT);
  }

  private static Pipeline pipeline(
      SparkStructuredStreamingPipelineOptions options,
      String tag,
      int count,
      DoFn<KV<String, String>, String> fn,
      String collectorId) {
    options.setMaxRecordsPerBatch(1L);
    Pipeline p = Pipeline.create(options);
    p.apply("Read", Read.from(new TestUnboundedSource(tag, 1, count)))
        .apply("KeySelector", ParDo.of(new KeySelectorFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("StatefulParDo", ParDo.of(fn))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));
    return p;
  }

  @Test
  public void testStateAndTimersAcrossBatches() throws Exception {
    String collectorId = StreamingTestUtils.newCollectorId(TAG_BATCHES);
    Pipeline pipeline =
        pipeline(
            StreamingTestUtils.streamingOptions(tempFolder),
            TAG_BATCHES,
            10,
            new StateAndTimerTestFn(),
            collectorId);
    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(pipeline).getState());

    Set<String> collected = StreamingTestUtils.collected(collectorId);
    assertTrue(
        collected.containsAll(
            Arrays.asList("k1-seen-1", "k1-seen-2", "k2-seen-1", "k1-timer", "k2-early-1")));
    assertFalse(collected.contains("k2-early-2"));
    assertFalse(collected.contains("k2-late"));
  }

  @Test
  public void testCheckpointRestartPreservesStateAndTimers() throws Exception {
    String checkpoint = tempFolder.newFolder("cp").getAbsolutePath();
    String c1 = StreamingTestUtils.newCollectorId("r1");
    String c2 = StreamingTestUtils.newCollectorId("r2");

    TestUnboundedSource.extend(TAG_RESTART, 3);
    Pipeline p1 =
        pipeline(
            StreamingTestUtils.streamingOptions(checkpoint),
            TAG_RESTART,
            10,
            new RestartTestFn(),
            c1);
    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(p1).getState());
    BeamReaderCache.invalidateAll();

    TestUnboundedSource.extend(TAG_RESTART, 10);

    Pipeline p2 =
        pipeline(
            StreamingTestUtils.streamingOptions(checkpoint),
            TAG_RESTART,
            10,
            new RestartTestFn(),
            c2);
    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(p2).getState());

    Set<String> collected = StreamingTestUtils.collected(c2);
    assertTrue(collected.contains("k1-resumed-saved-val") && collected.contains("k1-timer"));
    assertFalse(collected.contains("k1-started"));
  }

  @Test
  public void testChainedStatefulParDoTimerOutputSurvives() throws Exception {
    String collectorId = StreamingTestUtils.newCollectorId(TAG_CHAINED);
    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("Read", Read.from(new TestUnboundedSource(TAG_CHAINED, 1, 4)))
        .apply("KeySelector", ParDo.of(new KeySelectorFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("EmitTimer", ParDo.of(new TimerEmitterFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("Window", Window.into(FixedWindows.of(Duration.millis(500))))
        .apply("Downstream", ParDo.of(new DownstreamFn()))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(pipeline).getState());
    Set<String> collected = StreamingTestUtils.collected(collectorId);
    assertTrue(collected.contains("timer-output"));
  }

  @Test
  public void testNullKey() throws Exception {
    String collectorId = StreamingTestUtils.newCollectorId(TAG_NULL_KEY);
    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("Read", Read.from(new TestUnboundedSource(TAG_NULL_KEY, 1, 5)))
        .apply("WithKeys", WithKeys.of((Void) null))
        .setCoder(KvCoder.of(VoidCoder.of(), StringUtf8Coder.of()))
        .apply("StatefulParDo", ParDo.of(new NullKeyCountFn()))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(pipeline).getState());
    Set<Integer> collected = StreamingTestUtils.collected(collectorId);
    assertTrue(collected.contains(5));
  }

  @Test
  public void testExpiredKeyLeavesNoState() throws Exception {
    String checkpoint = tempFolder.newFolder("cp").getAbsolutePath();
    String collectorId = StreamingTestUtils.newCollectorId(TAG_EXPIRY);
    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(checkpoint);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("Read", Read.from(new TestUnboundedSource(TAG_EXPIRY, 1, 8)))
        .apply("KeySelector", ParDo.of(new ExpiryKeySelectorFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("Window", Window.into(FixedWindows.of(Duration.millis(1000))))
        .apply("StatefulParDo", ParDo.of(new DownstreamFn()))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(pipeline).getState());
    Set<String> collected = StreamingTestUtils.collected(collectorId);
    assertTrue(collected.contains(TestUnboundedSource.element(TAG_EXPIRY, 0, 0)));
    for (String stateVarName : Arrays.asList("beamState", "beamTimers", "beamWatermark")) {
      assertEquals(stateVarName, 0L, StreamingTestUtils.stateRows(checkpoint, stateVarName));
    }
  }

  /**
   * A key's first visit filters late data against the previous batch's watermark, not the minimum
   * watermark, so an element for a new key whose window expired batches ago is dropped (#40446).
   * One whose window ends between the previous and the current batch watermark is kept.
   */
  @Test
  public void testFirstVisitKeyDropsDataLateForPreviousBatch() throws Exception {
    String collectorId = StreamingTestUtils.newCollectorId(TAG_LATE_FIRST_VISIT);
    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("Read", Read.from(new TestUnboundedSource(TAG_LATE_FIRST_VISIT, 1, 8)))
        .apply("KeySelector", ParDo.of(new LateFirstVisitKeySelectorFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("Window", Window.into(FixedWindows.of(Duration.millis(1000))))
        .apply("StatefulParDo", ParDo.of(new DownstreamFn()))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(pipeline).getState());
    Set<String> collected = StreamingTestUtils.collected(collectorId);
    assertTrue(collected.contains(TestUnboundedSource.element(TAG_LATE_FIRST_VISIT, 0, 5)));
    assertFalse(
        collected.contains(
            TestUnboundedSource.element(
                TAG_LATE_FIRST_VISIT, 0, LateFirstVisitKeySelectorFn.LATE)));
    assertTrue(
        collected.contains(
            TestUnboundedSource.element(
                TAG_LATE_FIRST_VISIT, 0, LateFirstVisitKeySelectorFn.BOUNDARY)));
  }

  /**
   * An upstream timer's output timestamp can be behind the previous batch's watermark, since Spark
   * holds no watermark for pending Beam timers. Below a stateful operator a new key keeps such an
   * element.
   */
  @Test
  public void testHeldTimerOutputKeptForNewDownstreamKey() throws Exception {
    String collectorId = StreamingTestUtils.newCollectorId(TAG_HELD_TIMER_OUTPUT);
    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("Read", Read.from(new TestUnboundedSource(TAG_HELD_TIMER_OUTPUT, 1, 8)))
        .apply("WithKey", WithKeys.of("k1"))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("HeldTimer", ParDo.of(new HeldTimerFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply("Window", Window.into(FixedWindows.of(Duration.millis(1000))))
        .apply("Downstream", ParDo.of(new DownstreamFn()))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    assertEquals(PipelineResult.State.DONE, StreamingTestUtils.run(pipeline).getState());
    Set<String> collected = StreamingTestUtils.collected(collectorId);
    assertTrue(collected.contains("held-output"));
  }

  @Test
  public void testStatefulParDoSharedAcrossMultipleLeaves() throws Exception {
    String c0 = StreamingTestUtils.newCollectorId(TAG_MULTI_LEAF + "-0");
    String c1 = StreamingTestUtils.newCollectorId(TAG_MULTI_LEAF + "-1");
    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    PCollection<Integer> counts =
        pipeline
            .apply("Read", Read.from(new TestUnboundedSource(TAG_MULTI_LEAF, 1, 5)))
            .apply("WithKeys", WithKeys.of((Void) null))
            .setCoder(KvCoder.of(VoidCoder.of(), StringUtf8Coder.of()))
            .apply("StatefulParDo", ParDo.of(new NullKeyCountFn()));
    counts.apply("Collect0", ParDo.of(new StreamingTestUtils.CollectDoFn<>(c0)));
    counts.apply("Collect1", ParDo.of(new StreamingTestUtils.CollectDoFn<>(c1)));

    PipelineResult result = StreamingTestUtils.run(pipeline);
    assertEquals(PipelineResult.State.DONE, result.getState());
    for (String collectorId : Arrays.asList(c0, c1)) {
      assertTrue(
          StreamingTestUtils.collected(collectorId).containsAll(Arrays.asList(1, 2, 3, 4, 5)));
    }
    MetricQueryResults metrics =
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(NullKeyCountFn.class, "processed"))
                    .build());
    // TODO(https://github.com/apache/beam/issues/41198): Each leaf query currently executes the
    // upstream stateful ParDo independently (5 elements per leaf = 10 total); update to 5L once
    // #41198 is resolved.
    assertEquals(10L, (long) Iterables.getOnlyElement(metrics.getCounters()).getAttempted());
  }

  @Test
  public void testStatefulParDoTaggedOutput() throws Exception {
    TupleTag<String> mainTag = new TupleTag<String>() {};
    TupleTag<String> additionalTag = new TupleTag<String>() {};
    TupleTag<String> unusedTag = new TupleTag<String>() {};

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    PCollectionTuple outputs =
        pipeline
            .apply("Read", Read.from(new TestUnboundedSource(TAG_TAGGED_OUTPUT, 1, 4)))
            .apply("WithKeys", WithKeys.of("k1"))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .apply(
                "StatefulParDo",
                ParDo.of(new TaggedStateAndTimerFn(mainTag, additionalTag))
                    .withOutputTags(mainTag, TupleTagList.of(additionalTag).and(unusedTag)));

    PCollection<String> flattened =
        PCollectionList.of(outputs.get(mainTag))
            .and(outputs.get(additionalTag))
            .apply("Flatten", Flatten.pCollections());
    PAssert.that(flattened).containsInAnyOrder("k1-1", "k1-2", "k1-3", "k1-4", "k1-timer-4");

    PipelineResult result = StreamingTestUtils.run(pipeline);
    assertEquals(PipelineResult.State.DONE, result.getState());
    TestPipeline.verifyPAssertsSucceeded(pipeline, result);
  }

  @Test
  public void testStatefulParDoOnlyAdditionalOutputConsumed() throws Exception {
    TupleTag<String> mainTag = new TupleTag<String>() {};
    TupleTag<String> additionalTag = new TupleTag<String>() {};

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(1L);
    Pipeline pipeline = Pipeline.create(options);
    PCollectionTuple outputs =
        pipeline
            .apply("Read", Read.from(new TestUnboundedSource(TAG_ADDITIONAL_ONLY, 1, 4)))
            .apply("WithKeys", WithKeys.of("k1"))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .apply(
                "StatefulParDo",
                ParDo.of(new TaggedStateAndTimerFn(mainTag, additionalTag))
                    .withOutputTags(mainTag, TupleTagList.of(additionalTag)));
    PAssert.that(outputs.get(additionalTag)).containsInAnyOrder("k1-timer-4");

    PipelineResult result = StreamingTestUtils.run(pipeline);
    assertEquals(PipelineResult.State.DONE, result.getState());
    TestPipeline.verifyPAssertsSucceeded(pipeline, result);
    MetricQueryResults metrics =
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(MetricNameFilter.named(TaggedStateAndTimerFn.class, "processed"))
                    .build());
    // The unconsumed main output starts no query of its own.
    assertEquals(4L, (long) Iterables.getOnlyElement(metrics.getCounters()).getAttempted());
  }

  @Test
  public void statefulParDoReadsBoundedSingletonSideInput() throws Exception {
    String collectorId = StreamingTestUtils.newCollectorId(TAG_SIDE_INPUT);
    StreamingTestUtils.clear(collectorId);

    SparkStructuredStreamingPipelineOptions options =
        StreamingTestUtils.streamingOptions(tempFolder);
    options.setMaxRecordsPerBatch(2L);
    Pipeline pipeline = Pipeline.create(options);

    PCollectionView<Integer> multiplier =
        pipeline.apply("CreateMultiplier", Create.of(10)).apply("AsSingleton", View.asSingleton());

    pipeline
        .apply("ReadMain", Read.from(new TestUnboundedSource(TAG_SIDE_INPUT, 1, 5)))
        .apply("WithKey", WithKeys.of("k"))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        .apply(
            "StatefulScale",
            ParDo.of(new StatefulScaleCountFn(multiplier)).withSideInputs(multiplier))
        .apply("Collect", ParDo.of(new StreamingTestUtils.CollectDoFn<>(collectorId)));

    PipelineResult result = StreamingTestUtils.run(pipeline);

    Set<Integer> expected = new HashSet<>(Arrays.asList(10, 20, 30, 40, 50));
    assertEquals(
        "pipeline state=" + result.getState(), expected, StreamingTestUtils.collected(collectorId));
  }

  private static final class KeySelectorFn extends DoFn<String, KV<String, String>> {
    @ProcessElement
    public void process(@Element String element, OutputReceiver<KV<String, String>> out) {
      int i = TestUnboundedSource.indexOf(element);
      out.output(KV.of((i == 0 || i == 4) ? "k1" : (i == 1 || i == 3) ? "k2" : "k_other", element));
    }
  }

  private static final class StateAndTimerTestFn extends DoFn<KV<String, String>, String> {
    @StateId("count")
    private final StateSpec<ValueState<Integer>> countSpec = StateSpecs.value();

    @StateId("earlyFired")
    private final StateSpec<ValueState<Integer>> earlyFiredSpec = StateSpecs.value();

    @TimerId("timer1")
    private final TimerSpec timer1Spec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @TimerId("timerEarly")
    private final TimerSpec timerEarlySpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @TimerId("timerLate")
    private final TimerSpec timerLateSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void process(
        @Element KV<String, String> element,
        @Timestamp Instant ts,
        @StateId("count") ValueState<Integer> countState,
        @TimerId("timer1") Timer timer1,
        @TimerId("timerEarly") Timer timerEarly,
        @TimerId("timerLate") Timer timerLate,
        OutputReceiver<String> out) {
      String key = element.getKey();
      int count = (countState.read() == null ? 0 : countState.read()) + 1;
      countState.write(count);
      out.output(key + "-seen-" + count);

      if ("k1".equals(key) && count == 1) {
        timer1.set(ts.plus(Duration.millis(3000)));
      } else if ("k2".equals(key) && count == 1) {
        timerEarly.set(ts.plus(Duration.millis(1000)));
        timerLate.set(ts.plus(Duration.millis(1500)));
      }
    }

    @OnTimer("timer1")
    public void onTimer1(OutputReceiver<String> out) {
      out.output("k1-timer");
    }

    @OnTimer("timerEarly")
    public void onTimerEarly(
        @TimerId("timerLate") Timer timerLate,
        @StateId("earlyFired") ValueState<Integer> earlyFiredState,
        OutputReceiver<String> out) {
      int count = (earlyFiredState.read() == null ? 0 : earlyFiredState.read()) + 1;
      earlyFiredState.write(count);
      out.output("k2-early-" + count);
      timerLate.clear();
    }

    @OnTimer("timerLate")
    public void onTimerLate(OutputReceiver<String> out) {
      out.output("k2-late");
    }
  }

  private static final class RestartTestFn extends DoFn<KV<String, String>, String> {
    @StateId("stored")
    private final StateSpec<ValueState<String>> storedSpec = StateSpecs.value();

    @TimerId("timer")
    private final TimerSpec timerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void process(
        @Element KV<String, String> element,
        @Timestamp Instant ts,
        @StateId("stored") ValueState<String> storedState,
        @TimerId("timer") Timer timer,
        OutputReceiver<String> out) {
      String key = element.getKey();
      String stored = storedState.read();
      if (stored == null) {
        storedState.write("saved-val");
        timer.set(ts.plus(Duration.millis(4000)));
        out.output(key + "-started");
      } else {
        out.output(key + "-resumed-" + stored);
      }
    }

    @OnTimer("timer")
    public void onTimer(OutputReceiver<String> out) {
      out.output("k1-timer");
    }
  }

  private static final class TimerEmitterFn extends DoFn<KV<String, String>, KV<String, String>> {
    @TimerId("t")
    private final TimerSpec timer = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void process(
        @Element KV<String, String> element,
        @Timestamp Instant ts,
        @TimerId("t") Timer timer,
        OutputReceiver<KV<String, String>> out) {
      out.output(KV.of("downstream", element.getValue()));
      if (TestUnboundedSource.indexOf(element.getValue()) == 0) {
        timer.set(ts.plus(Duration.millis(250)));
      }
    }

    @OnTimer("t")
    public void onTimer(@Timestamp Instant ts, OutputReceiver<KV<String, String>> out) {
      out.outputWithTimestamp(KV.of("downstream", "timer-output"), ts);
    }
  }

  /** Sets a timer at element 0 that fires batches later with element 0's timestamp. */
  private static final class HeldTimerFn extends DoFn<KV<String, String>, KV<String, String>> {
    @TimerId("t")
    private final TimerSpec timer = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void process(
        @Element KV<String, String> element, @Timestamp Instant ts, @TimerId("t") Timer timer) {
      if (TestUnboundedSource.indexOf(element.getValue()) == 0) {
        timer
            .withOutputTimestamp(ts)
            .set(ts.plus(Duration.millis(4 * TestUnboundedSource.INTERVAL_MILLIS)));
      }
    }

    @OnTimer("t")
    public void onTimer(@Timestamp Instant ts, OutputReceiver<KV<String, String>> out) {
      out.outputWithTimestamp(KV.of("from-timer", "held-output"), ts);
    }
  }

  private static final class ExpiryKeySelectorFn extends DoFn<String, KV<String, String>> {
    @ProcessElement
    public void process(@Element String element, OutputReceiver<KV<String, String>> out) {
      int i = TestUnboundedSource.indexOf(element);
      if (i == 0) {
        out.output(KV.of("k1", element));
      }
    }
  }

  /**
   * Keys every element by "k1", except element LATE, which gets a new key and a timestamp batches
   * back, and element BOUNDARY, which gets a new key and a timestamp in the window that ends
   * between the previous and the current batch watermark.
   */
  private static final class LateFirstVisitKeySelectorFn extends DoFn<String, KV<String, String>> {
    static final int LATE = 6;
    static final int BOUNDARY = 4;

    @ProcessElement
    public void process(
        @Element String element, @Timestamp Instant ts, OutputReceiver<KV<String, String>> out) {
      int i = TestUnboundedSource.indexOf(element);
      if (i == LATE) {
        out.outputWithTimestamp(
            KV.of("late", element), new Instant(TestUnboundedSource.BASE_MILLIS));
      } else if (i == BOUNDARY) {
        out.outputWithTimestamp(
            KV.of("boundary", element),
            ts.minus(Duration.millis(2 * TestUnboundedSource.INTERVAL_MILLIS)));
      } else {
        out.output(KV.of("k1", element));
      }
    }

    @Override
    @SuppressWarnings("deprecation")
    public Duration getAllowedTimestampSkew() {
      return Duration.standardHours(1);
    }
  }

  private static final class DownstreamFn extends DoFn<KV<String, String>, String> {
    @StateId("state")
    private final StateSpec<ValueState<Integer>> stateSpec = StateSpecs.value();

    @ProcessElement
    public void process(
        @Element KV<String, String> element,
        @StateId("state") ValueState<Integer> state,
        OutputReceiver<String> out) {
      state.write(1);
      out.output(element.getValue());
    }
  }

  private static final class NullKeyCountFn extends DoFn<KV<Void, String>, Integer> {
    private final Counter processed = Metrics.counter(NullKeyCountFn.class, "processed");

    @StateId("count")
    private final StateSpec<ValueState<Integer>> countSpec = StateSpecs.value();

    @ProcessElement
    public void process(
        @StateId("count") ValueState<Integer> countState, OutputReceiver<Integer> out) {
      processed.inc();
      int count = (countState.read() == null ? 0 : countState.read()) + 1;
      countState.write(count);
      out.output(count);
    }
  }

  private static final class TaggedStateAndTimerFn extends DoFn<KV<String, String>, String> {
    private final Counter processed = Metrics.counter(TaggedStateAndTimerFn.class, "processed");
    private final TupleTag<String> mainTag;
    private final TupleTag<String> additionalTag;

    @StateId("count")
    private final StateSpec<ValueState<Integer>> countSpec = StateSpecs.value();

    @TimerId("timer")
    private final TimerSpec timerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    TaggedStateAndTimerFn(TupleTag<String> mainTag, TupleTag<String> additionalTag) {
      this.mainTag = mainTag;
      this.additionalTag = additionalTag;
    }

    @ProcessElement
    public void process(
        @Element KV<String, String> element,
        @Timestamp Instant ts,
        @StateId("count") ValueState<Integer> countState,
        @TimerId("timer") Timer timer,
        MultiOutputReceiver out) {
      processed.inc();
      int count = (countState.read() == null ? 0 : countState.read()) + 1;
      countState.write(count);
      out.get(mainTag).output(element.getKey() + "-" + count);
      if (count == 1) {
        timer.set(ts.plus(Duration.millis(5000)));
      }
    }

    @OnTimer("timer")
    public void onTimer(
        @Key String key,
        @StateId("count") ValueState<Integer> countState,
        MultiOutputReceiver out) {
      out.get(additionalTag).output(key + "-timer-" + countState.read());
    }
  }

  private static final class StatefulScaleCountFn extends DoFn<KV<String, String>, Integer> {
    private final PCollectionView<Integer> multiplier;

    @StateId("count")
    private final StateSpec<ValueState<Integer>> countSpec = StateSpecs.value();

    StatefulScaleCountFn(PCollectionView<Integer> multiplier) {
      this.multiplier = multiplier;
    }

    @ProcessElement
    public void process(ProcessContext c, @StateId("count") ValueState<Integer> countState) {
      Integer prev = countState.read();
      int next = (prev == null ? 0 : prev) + 1;
      countState.write(next);
      c.output(next * c.sideInput(multiplier));
    }
  }
}
