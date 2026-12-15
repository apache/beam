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
package org.apache.beam.runners.flink.translation.wrappers.streaming;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.runners.core.construction.SerializablePipelineOptions;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFnSchemaInformation;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.join.RawUnionValue;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.flink.streaming.api.operators.InputSelection;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.TwoInputStreamOperatorTestHarness;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link BatchSideInputDoFnOperator}. */
@RunWith(JUnit4.class)
public class BatchSideInputDoFnOperatorTest implements Serializable {

  @Test
  public void testSelectsSideInputFirstAndSkipsPushbackOnEmptySideInput() throws Exception {
    Pipeline p = Pipeline.create();
    PCollectionView<List<String>> populatedView =
        p.apply("Populated", Create.of("a")).apply(View.asList());
    PCollectionView<List<String>> emptyView =
        p.apply("Empty", Create.empty(StringUtf8Coder.of())).apply(View.asList());

    TupleTag<String> outputTag = new TupleTag<>("main-output");
    Coder<WindowedValue<String>> coder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), GlobalWindow.Coder.INSTANCE);

    Map<Integer, PCollectionView<?>> sideInputTagMapping = new HashMap<>();
    sideInputTagMapping.put(0, populatedView);
    sideInputTagMapping.put(1, emptyView);

    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setStreaming(false);

    DoFn<String, String> doFn =
        new DoFn<String, String>() {
          @ProcessElement
          public void processElement(ProcessContext c) {
            List<String> populated = c.sideInput(populatedView);
            List<String> empty = c.sideInput(emptyView);
            c.output(c.element() + ":" + populated.size() + ":" + empty.size());
          }
        };

    BatchSideInputDoFnOperator<String, String, String> operator =
        new BatchSideInputDoFnOperator<>(
            doFn,
            "batch-side-input-step",
            coder,
            Collections.emptyMap(),
            outputTag,
            Collections.emptyList(),
            new DoFnOperator.MultiOutputOutputManagerFactory<>(
                outputTag, coder, new SerializablePipelineOptions(options)),
            WindowingStrategy.globalDefault(),
            sideInputTagMapping,
            Arrays.asList(populatedView, emptyView),
            options,
            null,
            null,
            DoFnSchemaInformation.create(),
            Collections.emptyMap());

    TwoInputStreamOperatorTestHarness<WindowedValue<String>, RawUnionValue, WindowedValue<String>>
        harness = new TwoInputStreamOperatorTestHarness<>(operator);
    harness.open();

    // Before input 2 ends, only input 2 (side inputs) should be selected.
    assertThat(operator.nextSelection(), is(InputSelection.SECOND));

    // Feed only populatedView (tag 0); emptyView (tag 1) receives no elements.
    harness.processElement2(
        new StreamRecord<>(
            new RawUnionValue(
                0, WindowedValues.valueInGlobalWindow(Collections.singletonList("a")))));
    assertThat(operator.nextSelection(), is(InputSelection.SECOND));

    // End input 2 -> switches selection to input 1 and marks side inputs complete.
    operator.endInput(2);
    assertThat(operator.nextSelection(), is(InputSelection.FIRST));

    // Processing main input must emit immediately without pushing back for emptyView.
    harness.processElement1(new StreamRecord<>(WindowedValues.valueInGlobalWindow("k1")));
    harness.processElement1(new StreamRecord<>(WindowedValues.valueInGlobalWindow("k2")));
    operator.invokeFinishBundle();

    assertThat(harness.getOutput().size(), equalTo(2));
    List<String> emitted =
        Arrays.asList(
            ((StreamRecord<WindowedValue<String>>) harness.getOutput().poll())
                .getValue()
                .getValue(),
            ((StreamRecord<WindowedValue<String>>) harness.getOutput().poll())
                .getValue()
                .getValue());
    assertThat(emitted, containsInAnyOrder("k1:1:0", "k2:1:0"));

    harness.close();
  }

  @Test
  public void testBatchPipelineWithMultipleAndEmptySideInputs() {
    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setStreaming(false);
    options.setParallelism(2);
    Pipeline p = Pipeline.create(options);

    PCollectionView<Map<String, String>> regionMap =
        p.apply("Regions", Create.of(KV.of("u1", "US"), KV.of("u2", "SE"))).apply(View.asMap());
    PCollectionView<Map<String, String>> emptyBlocked =
        p.apply(
                "EmptyBlocked",
                Create.empty(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of())))
            .apply(View.asMap());

    PCollection<String> out =
        p.apply("Main", Create.of("u1", "u2", "u3"))
            .apply(
                "JoinSideInputs",
                ParDo.of(
                        new DoFn<String, String>() {
                          @ProcessElement
                          public void processElement(ProcessContext c) {
                            String region =
                                c.sideInput(regionMap).getOrDefault(c.element(), "NONE");
                            int blockedSize = c.sideInput(emptyBlocked).size();
                            c.output(c.element() + ":" + region + ":" + blockedSize);
                          }
                        })
                    .withSideInputs(regionMap, emptyBlocked));

    PAssert.that(out).containsInAnyOrder("u1:US:0", "u2:SE:0", "u3:NONE:0");
    p.run().waitUntilFinish();
  }

  @Test
  public void testKeyedStatefulBatchParDoWithSideInputStillWorks() {
    PipelineOptions baseOptions = PipelineOptionsFactory.create();
    FlinkPipelineOptions options = baseOptions.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setStreaming(false);
    options.setParallelism(2);
    Pipeline p = Pipeline.create(options);

    PCollectionView<String> prefixView =
        p.apply("Prefix", Create.of("p-")).apply(View.asSingleton());

    PCollection<String> out =
        p.apply("KeyedMain", Create.of(KV.of("k1", "v1"), KV.of("k1", "v2"), KV.of("k2", "v3")))
            .apply(
                "StatefulWithSideInput",
                ParDo.of(
                        new DoFn<KV<String, String>, String>() {
                          @StateId("count")
                          private final StateSpec<ValueState<Integer>> countSpec =
                              StateSpecs.value();

                          @ProcessElement
                          public void processElement(
                              ProcessContext c, @StateId("count") ValueState<Integer> countState) {
                            Integer prev = countState.read();
                            int next = (prev == null ? 0 : prev) + 1;
                            countState.write(next);
                            String prefix = c.sideInput(prefixView);
                            c.output(prefix + c.element().getKey() + ":" + next);
                          }
                        })
                    .withSideInputs(prefixView));

    PAssert.that(out).containsInAnyOrder("p-k1:1", "p-k1:2", "p-k2:1");
    p.run().waitUntilFinish();
  }
}
