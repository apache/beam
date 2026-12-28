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
package org.apache.beam.runners.spark.structuredstreaming.translation;

import static org.junit.Assert.assertThrows;

import java.io.Serializable;
import org.apache.beam.runners.spark.StreamingTest;
import org.apache.beam.runners.spark.structuredstreaming.SparkSessionRule;
import org.apache.beam.runners.spark.structuredstreaming.SparkStructuredStreamingPipelineOptions;
import org.apache.beam.runners.spark.structuredstreaming.io.streaming.TestUnboundedSource;
import org.apache.beam.runners.spark.structuredstreaming.translation.streaming.StreamingTestUtils;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.CombineFnUtil;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.joda.time.Duration;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Verifies that unsupported transforms in streaming mode fail at translation time. */
@RunWith(JUnit4.class)
@Category(StreamingTest.class)
public class PipelineTranslatorStreamingTest implements Serializable {

  @ClassRule public static final SparkSessionRule SESSION = new SparkSessionRule();
  @Rule public transient TemporaryFolder temp = new TemporaryFolder();

  private PCollection<KV<String, Integer>> kv(String tag) throws Exception {
    SparkStructuredStreamingPipelineOptions o =
        StreamingTestUtils.streamingOptions(temp.newFolder(tag).getAbsolutePath());
    return Pipeline.create(o)
        .apply(Read.from(new TestUnboundedSource(tag, 1, 1)))
        .apply(Window.into(FixedWindows.of(Duration.millis(1))))
        .apply(ParDo.of(new ToKvFn()));
  }

  private static void assertUnsupported(Pipeline pipeline, String expected) {
    Throwable thrown = assertThrows(Exception.class, () -> StreamingTestUtils.run(pipeline));
    for (Throwable t = thrown; t != null; t = t.getCause()) {
      if (t instanceof UnsupportedOperationException
          && t.getMessage().contains(expected)
          && t.getMessage().contains("36841")) {
        return;
      }
    }
    throw new AssertionError("missing " + expected);
  }

  @Test
  public void rejectsUnsupportedStatefulFeatures() throws Exception {
    Object[][] cases = {
      {kv("pt").apply(ParDo.of(new ProcessingTimeTimerDoFn())).getPipeline(), "PROCESSING_TIME"},
      {
        kv("spt").apply(ParDo.of(new SyncProcessingTimeTimerDoFn())).getPipeline(),
        "SYNCHRONIZED_PROCESSING_TIME"
      },
      {
        kv("ptf").apply(ParDo.of(new ProcessingTimeTimerFamilyDoFn())).getPipeline(),
        "PROCESSING_TIME"
      },
      {
        kv("owe").apply(ParDo.of(new OnWindowExpirationDoFn())).getPipeline(), "@OnWindowExpiration"
      },
      {
        kv("rts").apply(ParDo.of(new RequiresTimeSortedInputDoFn())).getPipeline(),
        "@RequiresTimeSortedInput"
      },
      {
        kv("mw")
            .apply(Window.into(Sessions.withGapDuration(Duration.millis(10))))
            .apply(ParDo.of(new StatefulDoFn()))
            .getPipeline(),
        "merging windows"
      },
      {
        kv("gbkmw")
            .apply(Window.into(Sessions.withGapDuration(Duration.millis(10))))
            .apply(GroupByKey.create())
            .getPipeline(),
        "merging windows"
      },
      {
        kv("trig")
            .apply(
                Window.<KV<String, Integer>>into(FixedWindows.of(Duration.millis(1)))
                    .triggering(Repeatedly.forever(AfterWatermark.pastEndOfWindow()))
                    .withAllowedLateness(Duration.millis(1))
                    .discardingFiredPanes())
            .apply(GroupByKey.create())
            .getPipeline(),
        "Custom triggers"
      },
      {
        kv("accum")
            .apply(
                Window.<KV<String, Integer>>into(FixedWindows.of(Duration.millis(1)))
                    .accumulatingFiredPanes())
            .apply(GroupByKey.create())
            .getPipeline(),
        "Accumulating fired panes"
      },
      {
        kv("cgdef")
            .apply(
                Window.<KV<String, Integer>>into(new GlobalWindows())
                    .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
                    .discardingFiredPanes())
            .apply(Count.globally())
            .getPipeline(),
        "Combine.globally() with a default value (use withoutDefaults())"
      },
      {
        unboundedSideInputPipeline("si"),
        "Side input over an unbounded PCollection (" + StatelessDoFn.class.getName() + ")"
      },
      {
        transitiveUnboundedSideInputPipeline("tsi"),
        "Side input over an unbounded PCollection (" + PassIntDoFn.class.getName() + ")"
      },
      {
        boundedBeforeUnboundedSideInputPipeline("bsi"),
        "Side input over an unbounded PCollection (" + PassIntDoFn.class.getName() + ")"
      },
      {
        splittableSideInputPipeline("sdfsi"),
        "Splittable DoFn (" + BoundedSplittableDoFn.class.getName() + ")"
      },
      {
        kv("hk")
            .apply(
                Combine.<String, Integer, Integer>perKey(
                        CombineFnUtil.toFnWithContext(Sum.ofIntegers()))
                    .withHotKeyFanout(2))
            .getPipeline(),
        "Combine.perKey().withHotKeyFanout() with a CombineFnWithContext"
      }
    };

    for (Object[] testCase : cases) {
      assertUnsupported((Pipeline) testCase[0], (String) testCase[1]);
    }
  }

  private Pipeline unboundedSideInputPipeline(String tag) throws Exception {
    PCollection<KV<String, Integer>> in = kv(tag);
    PCollectionView<Iterable<KV<String, Integer>>> view = in.apply(View.asIterable());
    in.apply(ParDo.of(new StatelessDoFn()).withSideInputs(view));
    return in.getPipeline();
  }

  private Pipeline transitiveUnboundedSideInputPipeline(String tag) throws Exception {
    PCollection<KV<String, Integer>> unbounded = kv(tag);
    PCollectionView<Iterable<KV<String, Integer>>> unboundedView =
        unbounded.apply(View.asIterable());
    PCollectionView<Integer> derivedBoundedView =
        unbounded
            .getPipeline()
            .apply(Create.of(1))
            .apply(ParDo.of(new PassIntDoFn()).withSideInputs(unboundedView))
            .apply(View.asSingleton());
    unbounded.apply(ParDo.of(new StatelessDoFn()).withSideInputs(derivedBoundedView));
    return unbounded.getPipeline();
  }

  private Pipeline boundedBeforeUnboundedSideInputPipeline(String tag) throws Exception {
    PCollection<KV<String, Integer>> unbounded = kv(tag);
    Pipeline p = unbounded.getPipeline();
    PCollectionView<Integer> boundedView = p.apply(Create.of(1)).apply(View.asSingleton());
    PCollectionView<Iterable<KV<String, Integer>>> unboundedView =
        unbounded.apply(View.asIterable());
    unbounded
        .apply("ReadBoundedView", ParDo.of(new StatelessDoFn()).withSideInputs(boundedView))
        .apply("ReadUnboundedView", ParDo.of(new PassIntDoFn()).withSideInputs(unboundedView));
    return p;
  }

  private Pipeline splittableSideInputPipeline(String tag) throws Exception {
    PCollection<KV<String, Integer>> unbounded = kv(tag);
    PCollectionView<Integer> view =
        unbounded
            .getPipeline()
            .apply(Create.of(1))
            .apply(ParDo.of(new BoundedSplittableDoFn()))
            .apply(View.asSingleton());
    unbounded.apply(ParDo.of(new StatelessDoFn()).withSideInputs(view));
    return unbounded.getPipeline();
  }

  private static final class BoundedSplittableDoFn extends DoFn<Integer, Integer> {
    @ProcessElement
    public void process(RestrictionTracker<OffsetRange, Long> tracker) {
      tracker.tryClaim(0L);
    }

    @GetInitialRestriction
    public OffsetRange initialRestriction() {
      return new OffsetRange(0, 1);
    }
  }

  private static final class StatelessDoFn extends DoFn<KV<String, Integer>, Integer> {
    @ProcessElement
    public void process(@Element KV<String, Integer> element, OutputReceiver<Integer> out) {
      out.output(element.getValue());
    }
  }

  private static final class PassIntDoFn extends DoFn<Integer, Integer> {
    @ProcessElement
    public void process(@Element Integer element, OutputReceiver<Integer> out) {
      out.output(element);
    }
  }

  private static final class ToKvFn extends DoFn<String, KV<String, Integer>> {
    @ProcessElement
    public void process(@Element String element, OutputReceiver<KV<String, Integer>> out) {
      out.output(KV.of(element, 1));
    }
  }

  private static final class StatefulDoFn extends DoFn<KV<String, Integer>, Integer> {
    @DoFn.StateId("state")
    final StateSpec<?> spec = StateSpecs.value(VarIntCoder.of());

    @ProcessElement
    public void process() {}
  }

  private static final class ProcessingTimeTimerDoFn extends DoFn<KV<String, Integer>, Integer> {
    @TimerId("pt")
    final TimerSpec timer = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    @ProcessElement
    public void process() {}

    @OnTimer("pt")
    public void onTimer() {}
  }

  private static final class SyncProcessingTimeTimerDoFn
      extends DoFn<KV<String, Integer>, Integer> {
    @TimerId("spt")
    final TimerSpec timer = TimerSpecs.timer(TimeDomain.SYNCHRONIZED_PROCESSING_TIME);

    @ProcessElement
    public void process() {}

    @OnTimer("spt")
    public void onTimer() {}
  }

  private static final class ProcessingTimeTimerFamilyDoFn
      extends DoFn<KV<String, Integer>, Integer> {
    @TimerFamily("ptf")
    @SuppressWarnings("unused") // Reflected by DoFnSignatures
    final TimerSpec timer = TimerSpecs.timerMap(TimeDomain.PROCESSING_TIME);

    @ProcessElement
    public void process() {}

    @OnTimerFamily("ptf")
    public void onTimer() {}
  }

  private static final class OnWindowExpirationDoFn extends DoFn<KV<String, Integer>, Integer> {
    @DoFn.StateId("state")
    final StateSpec<?> spec = StateSpecs.value(VarIntCoder.of());

    @ProcessElement
    public void process() {}

    @OnWindowExpiration
    public void onWindowExpiration() {}
  }

  private static final class RequiresTimeSortedInputDoFn
      extends DoFn<KV<String, Integer>, Integer> {
    @RequiresTimeSortedInput
    @ProcessElement
    public void process() {}
  }
}
