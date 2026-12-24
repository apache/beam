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

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Impulse;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.util.construction.graph.ExecutableStage;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.InvalidProtocolBufferException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link FlinkPortablePipelineTranslator#prepareForTranslation}. */
@RunWith(JUnit4.class)
public class FlinkPortablePipelineTranslatorTest {

  private static class StableFn extends DoFn<String, String> {
    @RequiresStableInput
    @ProcessElement
    public void processElement(@Element String element, OutputReceiver<String> out) {
      out.output(element);
    }
  }

  /** Impulse -> Map -> Stable, where Stable requires stable input. */
  static RunnerApi.Pipeline pipelineWithStableParDo() {
    Pipeline p = Pipeline.create();
    p.apply("Impulse", Impulse.create())
        .apply("Map", MapElements.into(TypeDescriptors.strings()).via(bytes -> "element"))
        .apply("Stable", ParDo.of(new StableFn()));
    return PipelineTranslation.toProto(p);
  }

  /** Returns, for each fused stage, the unique names of its transforms. */
  static Set<List<String>> stages(RunnerApi.Pipeline fused) throws InvalidProtocolBufferException {
    RunnerApi.Components components = fused.getComponents();
    Set<List<String>> stages =
        components.getTransformsMap().values().stream()
            .filter(t -> ExecutableStage.URN.equals(t.getSpec().getUrn()))
            .map(
                t -> {
                  try {
                    return RunnerApi.ExecutableStagePayload.parseFrom(t.getSpec().getPayload())
                        .getTransformsList()
                        .stream()
                        .map(id -> components.getTransformsOrThrow(id).getUniqueName())
                        .sorted()
                        .collect(Collectors.toList());
                  } catch (InvalidProtocolBufferException e) {
                    throw new RuntimeException(e);
                  }
                })
            .collect(Collectors.toSet());
    return stages;
  }

  @Test
  public void breaksFusionBeforeStableInputByDefault() throws Exception {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    RunnerApi.Pipeline fused =
        new FlinkStreamingPortablePipelineTranslator()
            .prepareForTranslation(pipelineWithStableParDo(), options);

    assertThat(
        stages(fused),
        containsInAnyOrder(
            containsInAnyOrder("Map/Map/ParMultiDo(Anonymous)"),
            containsInAnyOrder("Stable/ParMultiDo(Stable)")));
  }

  @Test
  public void disablingBreakFusionBeforeStableInputRestoresFusion() throws Exception {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setBreakFusionBeforeStableInput(false);
    RunnerApi.Pipeline fused =
        new FlinkStreamingPortablePipelineTranslator()
            .prepareForTranslation(pipelineWithStableParDo(), options);

    assertThat(
        stages(fused),
        containsInAnyOrder(
            containsInAnyOrder("Map/Map/ParMultiDo(Anonymous)", "Stable/ParMultiDo(Stable)")));
  }

  @Test
  public void prepareForTranslationWithoutOptionsUsesDefaults() throws Exception {
    RunnerApi.Pipeline fused =
        new FlinkStreamingPortablePipelineTranslator()
            .prepareForTranslation(pipelineWithStableParDo());

    assertThat(
        stages(fused),
        containsInAnyOrder(
            containsInAnyOrder("Map/Map/ParMultiDo(Anonymous)"),
            containsInAnyOrder("Stable/ParMultiDo(Stable)")));
  }

  @Test
  public void nullBreakFusionBeforeStableInputBreaksFusion() throws Exception {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setBreakFusionBeforeStableInput(null);
    RunnerApi.Pipeline fused =
        new FlinkStreamingPortablePipelineTranslator()
            .prepareForTranslation(pipelineWithStableParDo(), options);

    assertThat(
        stages(fused),
        containsInAnyOrder(
            containsInAnyOrder("Map/Map/ParMultiDo(Anonymous)"),
            containsInAnyOrder("Stable/ParMultiDo(Stable)")));
  }
}
