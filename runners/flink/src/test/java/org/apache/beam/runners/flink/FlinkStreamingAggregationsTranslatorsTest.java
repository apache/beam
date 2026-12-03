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
package org.apache.beam.runners.flink;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.core.Is.is;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.runners.flink.translation.types.LazyKvWindowedValue;
import org.apache.beam.runners.flink.translation.types.LengthPrefixedCoderTypeSerializer;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests {@link FlinkStreamingAggregationsTranslators}. */
@RunWith(JUnit4.class)
public class FlinkStreamingAggregationsTranslatorsTest {

  private static FlinkPipelineOptions options(boolean streaming, boolean sortedBatchCombine) {
    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setStreaming(streaming);
    options.setSortedBatchCombine(sortedBatchCombine);
    return options;
  }

  private static boolean eligible(
      FlinkPipelineOptions options,
      WindowingStrategy<?, ?> windowingStrategy,
      List<PCollectionView<?>> sideInputs) {
    return FlinkStreamingAggregationsTranslators.useSortedBatchCombine(
        options, windowingStrategy, sideInputs);
  }

  @Test
  public void usesSortedBatchCombineOnlyWhenEligible() {
    WindowingStrategy<?, ?> global = WindowingStrategy.globalDefault();
    List<PCollectionView<?>> none = Collections.emptyList();

    assertThat(eligible(options(false, true), global, none), is(true));

    assertThat("option off", eligible(options(false, false), global, none), is(false));
    assertThat("streaming", eligible(options(true, true), global, none), is(false));
    assertThat(
        "fixed windows",
        eligible(
            options(false, true),
            WindowingStrategy.of(FixedWindows.of(Duration.standardMinutes(1))),
            none),
        is(false));
    assertThat(
        "custom trigger",
        eligible(
            options(false, true),
            global.withTrigger(Repeatedly.forever(AfterPane.elementCountAtLeast(1))),
            none),
        is(false));

    TestPipeline pipeline = TestPipeline.create();
    PCollectionView<?> view = pipeline.apply(Create.of(1)).apply(View.asSingleton());
    assertThat(
        "side inputs",
        eligible(options(false, true), global, Collections.singletonList(view)),
        is(false));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void batchGroupByKeySkipsPartialCombineAndUsesLazyInput() throws Exception {
    for (boolean lazy : new boolean[] {true, false}) {
      FlinkPipelineOptions opts = options(false, true);
      opts.setRunner(FlinkRunner.class);
      opts.setLazyBatchGroupingInputs(lazy);

      Pipeline pipeline = Pipeline.create(opts);
      TupleTag<Long> leftTag = new TupleTag<>();
      TupleTag<Long> rightTag = new TupleTag<>();
      PCollection<KV<String, Long>> left =
          pipeline.apply(
              "Left",
              Create.of(KV.of("a", 1L))
                  .withCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of())));
      PCollection<KV<String, Long>> right =
          pipeline.apply(
              "Right",
              Create.of(KV.of("a", 2L))
                  .withCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of())));
      left.apply("GBK", GroupByKey.create());
      KeyedPCollectionTuple.of(leftTag, left)
          .and(rightTag, right)
          .apply("Join", CoGroupByKey.create());

      StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
      env.setRuntimeMode(RuntimeExecutionMode.BATCH);
      new FlinkStreamingPipelineTranslator(env, opts, false).translate(pipeline);
      StreamGraph graph = env.getStreamGraph();

      List<String> nodeNames = new ArrayList<>();
      StreamNode gbkNode = null;
      StreamNode joinGbkNode = null;
      for (StreamNode node : graph.getStreamNodes()) {
        nodeNames.add(node.getOperatorName());
        if ("GBK".equals(node.getOperatorName())) {
          gbkNode = node;
        } else if (node.getOperatorName().startsWith("Join/")
            && node.getOperatorName().endsWith("/GBK")) {
          joinGbkNode = node;
        }
      }
      assertThat(nodeNames, not(hasItem("Combine: GBK")));
      assertThat(nodeNames, not(hasItem("Combine: Join/GBK")));
      assertThat(nodeNames, not(hasItem("concatenate")));
      assertThat("GBK node present", gbkNode != null, is(true));
      assertThat("Join GBK node present in " + nodeNames, joinGbkNode != null, is(true));
      assertThat(
          joinGbkNode.getTypeSerializersIn()[0],
          instanceOf(LengthPrefixedCoderTypeSerializer.class));

      TypeSerializer<WindowedValue<KV<String, Long>>> inputSerializer =
          (TypeSerializer<WindowedValue<KV<String, Long>>>) gbkNode.getTypeSerializersIn()[0];
      assertThat(inputSerializer, instanceOf(LengthPrefixedCoderTypeSerializer.class));
      DataOutputSerializer out = new DataOutputSerializer(64);
      inputSerializer.serialize(WindowedValues.valueInGlobalWindow(KV.of("a", 1L)), out);
      WindowedValue<KV<String, Long>> decoded =
          inputSerializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
      assertThat(decoded instanceof LazyKvWindowedValue, is(lazy));
    }
  }

  @Test
  public void batchGroupByKeyAndCoGroupByKeyExecuteWithoutPreCombine() {
    FlinkPipelineOptions opts = options(false, true);
    opts.setRunner(FlinkRunner.class);
    opts.setUseDataStreamForBatch(true);
    opts.setParallelism(2);

    Pipeline pipeline = Pipeline.create(opts);
    TupleTag<Long> leftTag = new TupleTag<>();
    TupleTag<Long> rightTag = new TupleTag<>();
    PCollection<KV<String, Long>> left =
        pipeline.apply(
            "Left",
            Create.of(KV.of("a", 1L), KV.of("a", 2L), KV.of("b", 3L))
                .withCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of())));
    PCollection<KV<String, Long>> right =
        pipeline.apply(
            "Right",
            Create.of(KV.of("a", 10L), KV.of("c", 20L))
                .withCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of())));

    PCollection<KV<String, Iterable<Long>>> grouped = left.apply("GBK", GroupByKey.create());
    PAssert.that(grouped)
        .satisfies(
            items -> {
              List<String> summary = new ArrayList<>();
              for (KV<String, Iterable<Long>> kv : items) {
                List<Long> vals = new ArrayList<>();
                kv.getValue().forEach(vals::add);
                Collections.sort(vals);
                summary.add(kv.getKey() + "=" + vals);
              }
              assertThat(summary, containsInAnyOrder("a=[1, 2]", "b=[3]"));
              return null;
            });

    PCollection<KV<String, CoGbkResult>> joined =
        KeyedPCollectionTuple.of(leftTag, left)
            .and(rightTag, right)
            .apply("Join", CoGroupByKey.create());
    PAssert.that(joined)
        .satisfies(
            items -> {
              List<String> summary = new ArrayList<>();
              for (KV<String, CoGbkResult> kv : items) {
                List<Long> l = new ArrayList<>();
                kv.getValue().getAll(leftTag).forEach(l::add);
                Collections.sort(l);
                List<Long> r = new ArrayList<>();
                kv.getValue().getAll(rightTag).forEach(r::add);
                Collections.sort(r);
                summary.add(kv.getKey() + ":" + l + "|" + r);
              }
              assertThat(summary, containsInAnyOrder("a:[1, 2]|[10]", "b:[3]|[]", "c:[]|[20]"));
              return null;
            });

    PCollection<KV<String, Iterable<Long>>> windowed =
        pipeline
            .apply(
                "Windowed",
                Create.timestamped(
                        TimestampedValue.of(KV.of("a", 1L), new Instant(1_000L)),
                        TimestampedValue.of(KV.of("a", 2L), new Instant(2_000L)),
                        TimestampedValue.of(KV.of("a", 3L), new Instant(70_000L)))
                    .withCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of())))
            .apply(Window.into(FixedWindows.of(Duration.standardMinutes(1))))
            .apply("WindowedGBK", GroupByKey.create());
    PAssert.that(windowed)
        .satisfies(
            items -> {
              List<String> summary = new ArrayList<>();
              for (KV<String, Iterable<Long>> kv : items) {
                List<Long> vals = new ArrayList<>();
                kv.getValue().forEach(vals::add);
                Collections.sort(vals);
                summary.add(kv.getKey() + "=" + vals);
              }
              assertThat(summary, containsInAnyOrder("a=[1, 2]", "a=[3]"));
              return null;
            });

    pipeline.run().waitUntilFinish();
  }
}
