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
package org.apache.beam.fn.harness;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Arrays.asList;
import static org.apache.beam.runners.core.WindowMatchers.isValueInGlobalWindow;
import static org.apache.beam.sdk.options.ExperimentalOptions.addExperiment;
import static org.apache.beam.sdk.values.WindowedValues.timestampedValueInGlobalWindow;
import static org.apache.beam.sdk.values.WindowedValues.valueInGlobalWindow;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import org.apache.beam.fn.harness.HandlesSplits.SplitResult;
import org.apache.beam.fn.harness.control.BundleProgressReporter;
import org.apache.beam.fn.harness.control.BundleSplitListener;
import org.apache.beam.fn.harness.state.FakeBeamFnStateClient;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.BundleApplication;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.DelayedBundleApplication;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.StateKey;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.model.pipeline.v1.MetricsApi.MonitoringInfo;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.model.pipeline.v1.RunnerApi.Environment;
import org.apache.beam.runners.core.metrics.MetricUpdates.MetricUpdate;
import org.apache.beam.runners.core.metrics.MetricsContainerImpl;
import org.apache.beam.runners.core.metrics.MetricsContainerStepMap;
import org.apache.beam.runners.core.metrics.MonitoringInfoConstants;
import org.apache.beam.runners.core.metrics.ShortIdMap;
import org.apache.beam.runners.core.metrics.SimpleMonitoringInfoBuilder;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.InstantCoder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.fn.data.BeamFnDataOutboundAggregator;
import org.apache.beam.sdk.fn.data.FnDataReceiver;
import org.apache.beam.sdk.fn.data.LogicalEndpoint;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.MetricKey;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsEnvironment;
import org.apache.beam.sdk.options.ExperimentalOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerMap;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.testing.ResetDateTimeProvider;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DirectWindowedElementFn;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.MapKeys;
import org.apache.beam.sdk.transforms.MapValues;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.splittabledofn.OffsetRangeTracker;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.UserCodeException;
import org.apache.beam.sdk.util.construction.CoderTranslation;
import org.apache.beam.sdk.util.construction.CoderTranslation.TranslationContext;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.ParDoTranslation;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.util.construction.RehydratedComponents;
import org.apache.beam.sdk.util.construction.SdkComponents;
import org.apache.beam.sdk.util.construction.graph.ProtoOverrides;
import org.apache.beam.sdk.util.construction.graph.SplittableParDoExpander;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.InvalidProtocolBufferException;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.util.Durations;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.hamcrest.collection.IsMapContaining;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.joda.time.format.PeriodFormat;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link FnApiDoFnRunner}. */
@RunWith(Enclosed.class)
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  // TODO(https://github.com/apache/beam/issues/21230): Remove when new version of
  // errorprone is released (2.11.0)
  "unused"
})
public class FnApiDoFnRunnerTest implements Serializable {

  @RunWith(JUnit4.class)
  public static class ExecutionTest implements Serializable {
    @Rule public transient ResetDateTimeProvider dateTimeProvider = new ResetDateTimeProvider();

    public static final String TEST_TRANSFORM_ID = "pTransformId";

    private static class ConcatCombineFn extends CombineFn<String, String, String> {
      @Override
      public String createAccumulator() {
        return "";
      }

      @Override
      public String addInput(String accumulator, String input) {
        return accumulator.concat(input);
      }

      @Override
      public String mergeAccumulators(Iterable<String> accumulators) {
        StringBuilder builder = new StringBuilder();
        for (String value : accumulators) {
          builder.append(value);
        }
        return builder.toString();
      }

      @Override
      public String extractOutput(String accumulator) {
        return accumulator;
      }
    }

    private static class TestStatefulDoFn extends DoFn<KV<String, String>, String> {

      @StateId("value")
      private final StateSpec<ValueState<String>> valueStateSpec =
          StateSpecs.value(StringUtf8Coder.of());

      @StateId("bag")
      private final StateSpec<BagState<String>> bagStateSpec = StateSpecs.bag(StringUtf8Coder.of());

      @StateId("combine")
      private final StateSpec<CombiningState<String, String, String>> combiningStateSpec =
          StateSpecs.combining(StringUtf8Coder.of(), new ConcatCombineFn());

      @ProcessElement
      public void processElement(
          ProcessContext context,
          @StateId("value") ValueState<String> valueState,
          @StateId("bag") BagState<String> bagState,
          @StateId("combine") CombiningState<String, String, String> combiningState) {
        context.output("value:" + valueState.read());
        valueState.write(context.element().getValue());

        context.output("bag:" + Iterables.toString(bagState.read()));
        bagState.add(context.element().getValue());

        context.output("combine:" + combiningState.read());
        combiningState.add(context.element().getValue());
      }
    }

    @Test
    public void testUsingUserState() throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<KV<String, String>> valuePCollection =
          p.apply(Create.of(KV.of("unused", "unused")));
      PCollection<String> outputPCollection =
          valuePCollection.apply(TEST_TRANSFORM_ID, ParDo.of(new TestStatefulDoFn()));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId = sdkComponents.registerPCollection(outputPCollection);
      RunnerApi.PTransform pTransform =
          pProto
              .getComponents()
              .getTransformsOrThrow(
                  pProto
                      .getComponents()
                      .getTransformsOrThrow(TEST_TRANSFORM_ID)
                      .getSubtransforms(0));

      FakeBeamFnStateClient fakeClient =
          new FakeBeamFnStateClient(
              StringUtf8Coder.of(),
              ImmutableMap.of(
                  bagUserStateKey("value", "X"), asList("X0"),
                  bagUserStateKey("bag", "X"), asList("X0"),
                  bagUserStateKey("combine", "X"), asList("X0")));

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      // Ensure that bag user state that is initially empty or populated works.
      // Ensure that the key order does not matter when we traverse over KV pairs.
      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(valueInGlobalWindow(KV.of("X", "X1")));
      mainInput.accept(valueInGlobalWindow(KV.of("Y", "Y1")));
      mainInput.accept(valueInGlobalWindow(KV.of("X", "X2")));
      mainInput.accept(valueInGlobalWindow(KV.of("Y", "Y2")));
      assertThat(
          mainOutputValues,
          contains(
              valueInGlobalWindow("value:X0"),
              valueInGlobalWindow("bag:[X0]"),
              valueInGlobalWindow("combine:X0"),
              valueInGlobalWindow("value:null"),
              valueInGlobalWindow("bag:[]"),
              valueInGlobalWindow("combine:"),
              valueInGlobalWindow("value:X1"),
              valueInGlobalWindow("bag:[X0, X1]"),
              valueInGlobalWindow("combine:X0X1"),
              valueInGlobalWindow("value:Y1"),
              valueInGlobalWindow("bag:[Y1]"),
              valueInGlobalWindow("combine:Y1")));
      mainOutputValues.clear();

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      assertEquals(
          new FakeBeamFnStateClient(
                  StringUtf8Coder.of(),
                  ImmutableMap.<StateKey, List<String>>builder()
                      .put(bagUserStateKey("value", "X"), asList("X2"))
                      .put(bagUserStateKey("bag", "X"), asList("X0", "X1", "X2"))
                      .put(bagUserStateKey("combine", "X"), asList("X0X1X2"))
                      .put(bagUserStateKey("value", "Y"), asList("Y2"))
                      .put(bagUserStateKey("bag", "Y"), asList("Y1", "Y2"))
                      .put(bagUserStateKey("combine", "Y"), asList("Y1Y2"))
                      .build())
              .getData(),
          fakeClient.getData());
    }

    /** Produces a bag user {@link StateKey} for the test PTransform id in the global window. */
    private StateKey bagUserStateKey(String userStateId, String key) throws IOException {
      return StateKey.newBuilder()
          .setBagUserState(
              StateKey.BagUserState.newBuilder()
                  .setTransformId(TEST_TRANSFORM_ID)
                  .setUserStateId(userStateId)
                  .setKey(encode(key))
                  .setWindow(
                      ByteString.copyFrom(
                          CoderUtils.encodeToByteArray(
                              GlobalWindow.Coder.INSTANCE, GlobalWindow.INSTANCE))))
          .build();
    }

    private static class TestSideInputDoFn extends DoFn<String, String> {
      private final PCollectionView<String> defaultSingletonSideInput;
      private final PCollectionView<String> singletonSideInput;
      private final PCollectionView<Iterable<String>> iterableSideInput;
      private final TupleTag<String> additionalOutput;

      private TestSideInputDoFn(
          PCollectionView<String> defaultSingletonSideInput,
          PCollectionView<String> singletonSideInput,
          PCollectionView<Iterable<String>> iterableSideInput,
          TupleTag<String> additionalOutput) {
        this.defaultSingletonSideInput = defaultSingletonSideInput;
        this.singletonSideInput = singletonSideInput;
        this.iterableSideInput = iterableSideInput;
        this.additionalOutput = additionalOutput;
      }

      @ProcessElement
      public void processElement(ProcessContext context) {
        context.output(context.element() + ":" + context.sideInput(defaultSingletonSideInput));
        context.output(context.element() + ":" + context.sideInput(singletonSideInput));
        for (String sideInputValue : context.sideInput(iterableSideInput)) {
          context.output(context.element() + ":" + sideInputValue);
        }
        context.output(additionalOutput, context.element() + ":additional");
      }
    }

    @Test
    public void testProcessElementWithSideInputsAndOutputs() throws Exception {
      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection = p.apply(Create.of("unused"));
      PCollectionView<String> defaultSingletonSideInputView =
          valuePCollection.apply(
              View.<String>asSingleton().withDefaultValue("defaultSingletonValue"));
      PCollectionView<String> singletonSideInputView = valuePCollection.apply(View.asSingleton());
      PCollectionView<Iterable<String>> iterableSideInputView =
          valuePCollection.apply(View.asIterable());
      TupleTag<String> mainOutput = new TupleTag<String>("main") {};
      TupleTag<String> additionalOutput = new TupleTag<String>("additional") {};
      PCollectionTuple outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(
                      new TestSideInputDoFn(
                          defaultSingletonSideInputView,
                          singletonSideInputView,
                          iterableSideInputView,
                          additionalOutput))
                  .withSideInputs(
                      defaultSingletonSideInputView, singletonSideInputView, iterableSideInputView)
                  .withOutputTags(mainOutput, TupleTagList.of(additionalOutput)));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents, true);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(mainOutput));
      String additionalPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(additionalOutput));

      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(TEST_TRANSFORM_ID);

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(singletonSideInputView.getTagInternal().getId()),
              asList("singletonValue"),
              iterableSideInputKey(iterableSideInputView.getTagInternal().getId()),
              asList("iterableValue1", "iterableValue2", "iterableValue3"));

      FakeBeamFnStateClient fakeClient =
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData, 1000);

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      List<WindowedValue<String>> additionalOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);
      context.addPCollectionConsumer(
          additionalPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) additionalOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId, additionalPCollectionId));

      // Ensure that bag user state that is initially empty or populated works.
      // Ensure that the bagUserStateKey order does not matter when we traverse over KV pairs.
      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(valueInGlobalWindow("X"));
      mainInput.accept(valueInGlobalWindow("Y"));
      assertThat(
          mainOutputValues,
          contains(
              valueInGlobalWindow("X:defaultSingletonValue"),
              valueInGlobalWindow("X:singletonValue"),
              valueInGlobalWindow("X:iterableValue1"),
              valueInGlobalWindow("X:iterableValue2"),
              valueInGlobalWindow("X:iterableValue3"),
              valueInGlobalWindow("Y:defaultSingletonValue"),
              valueInGlobalWindow("Y:singletonValue"),
              valueInGlobalWindow("Y:iterableValue1"),
              valueInGlobalWindow("Y:iterableValue2"),
              valueInGlobalWindow("Y:iterableValue3")));
      assertThat(
          additionalOutputValues,
          contains(valueInGlobalWindow("X:additional"), valueInGlobalWindow("Y:additional")));
      mainOutputValues.clear();

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      // Assert that state data did not change
      assertEquals(
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData).getData(),
          fakeClient.getData());
    }

    private static class TestNonWindowObservingDoFn extends DoFn<String, String> {
      private final TupleTag<String> additionalOutput;

      private TestNonWindowObservingDoFn(TupleTag<String> additionalOutput) {
        this.additionalOutput = additionalOutput;
      }

      @ProcessElement
      public void processElement(ProcessContext context) {
        context.output(context.element() + ":main");
        context.output(additionalOutput, context.element() + ":additional");
      }
    }

    @Test
    public void testProcessElementWithNonWindowObservingOptimization() throws Exception {
      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection =
          p.apply(Create.of("unused"))
              .apply(Window.into(FixedWindows.of(Duration.standardMinutes(1))));
      TupleTag<String> mainOutput = new TupleTag<String>("main") {};
      TupleTag<String> additionalOutput = new TupleTag<String>("additional") {};
      PCollectionTuple outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new TestNonWindowObservingDoFn(additionalOutput))
                  .withOutputTags(mainOutput, TupleTagList.of(additionalOutput)));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents, true);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(mainOutput));
      String additionalPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(additionalOutput));

      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(TEST_TRANSFORM_ID);

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      List<WindowedValue<String>> additionalOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);
      context.addPCollectionConsumer(
          additionalPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) additionalOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId, additionalPCollectionId));

      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(
          valueInWindows(
              "X",
              new IntervalWindow(new Instant(0L), Duration.standardMinutes(1)),
              new IntervalWindow(new Instant(10L), Duration.standardMinutes(1))));
      mainInput.accept(
          valueInWindows(
              "Y",
              new IntervalWindow(new Instant(1000L), Duration.standardMinutes(1)),
              new IntervalWindow(new Instant(1010L), Duration.standardMinutes(1))));
      // Ensure that each output element is in all the windows and not one per window.
      assertThat(
          mainOutputValues,
          contains(
              valueInWindows(
                  "X:main",
                  new IntervalWindow(new Instant(0L), Duration.standardMinutes(1)),
                  new IntervalWindow(new Instant(10L), Duration.standardMinutes(1))),
              valueInWindows(
                  "Y:main",
                  new IntervalWindow(new Instant(1000L), Duration.standardMinutes(1)),
                  new IntervalWindow(new Instant(1010L), Duration.standardMinutes(1)))));
      assertThat(
          additionalOutputValues,
          contains(
              valueInWindows(
                  "X:additional",
                  new IntervalWindow(new Instant(0L), Duration.standardMinutes(1)),
                  new IntervalWindow(new Instant(10L), Duration.standardMinutes(1))),
              valueInWindows(
                  "Y:additional",
                  new IntervalWindow(new Instant(1000L), Duration.standardMinutes(1)),
                  new IntervalWindow(new Instant(1010L), Duration.standardMinutes(1)))));
      mainOutputValues.clear();

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());
    }

    private static class TestSideInputIsAccessibleForDownstreamCallersDoFn
        extends DoFn<String, Iterable<String>> {
      public static final String USER_COUNTER_NAME = "userCountedElems";
      private final Counter countedElements =
          Metrics.counter(
              TestSideInputIsAccessibleForDownstreamCallersDoFn.class, USER_COUNTER_NAME);

      private final PCollectionView<Iterable<String>> iterableSideInput;

      private TestSideInputIsAccessibleForDownstreamCallersDoFn(
          PCollectionView<Iterable<String>> iterableSideInput) {
        this.iterableSideInput = iterableSideInput;
      }

      @ProcessElement
      public void processElement(ProcessContext context) {
        countedElements.inc();
        context.output(context.sideInput(iterableSideInput));
      }
    }

    @Test
    public void testSideInputIsAccessibleForDownstreamCallers() throws Exception {
      FixedWindows windowFn = FixedWindows.of(Duration.millis(1L));
      IntervalWindow windowA = windowFn.assignWindow(new Instant(1L));
      IntervalWindow windowB = windowFn.assignWindow(new Instant(2L));
      ByteString encodedWindowA =
          ByteString.copyFrom(CoderUtils.encodeToByteArray(windowFn.windowCoder(), windowA));
      ByteString encodedWindowB =
          ByteString.copyFrom(CoderUtils.encodeToByteArray(windowFn.windowCoder(), windowB));

      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection =
          p.apply(Create.of("unused")).apply(Window.into(windowFn));
      PCollectionView<Iterable<String>> iterableSideInputView =
          valuePCollection.apply(View.asIterable());
      PCollection<Iterable<String>> outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new TestSideInputIsAccessibleForDownstreamCallersDoFn(iterableSideInputView))
                  .withSideInputs(iterableSideInputView));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents, true);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId = sdkComponents.registerPCollection(outputPCollection);

      RunnerApi.PTransform pTransform =
          pProto
              .getComponents()
              .getTransformsOrThrow(
                  pProto
                      .getComponents()
                      .getTransformsOrThrow(TEST_TRANSFORM_ID)
                      .getSubtransforms(0));

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(iterableSideInputView.getTagInternal().getId(), encodedWindowA),
              asList("iterableValue1A", "iterableValue2A", "iterableValue3A"),
              iterableSideInputKey(iterableSideInputView.getTagInternal().getId(), encodedWindowB),
              asList("iterableValue1B", "iterableValue2B", "iterableValue3B"));

      FakeBeamFnStateClient fakeClient =
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData, 1000);

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      List<WindowedValue<Iterable<String>>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          Iterables.getOnlyElement(pTransform.getOutputsMap().values()),
          (FnDataReceiver) (FnDataReceiver<WindowedValue<Iterable<String>>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      // Ensure that bag user state that is initially empty or populated works.
      // Ensure that the bagUserStateKey order does not matter when we traverse over KV pairs.
      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(valueInWindows("X", windowA));
      mainInput.accept(valueInWindows("Y", windowB));
      assertThat(mainOutputValues, hasSize(2));
      assertThat(
          mainOutputValues.get(0).getValue(),
          contains("iterableValue1A", "iterableValue2A", "iterableValue3A"));
      assertThat(
          mainOutputValues.get(1).getValue(),
          contains("iterableValue1B", "iterableValue2B", "iterableValue3B"));
      mainOutputValues.clear();

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      // Assert that state data did not change
      assertEquals(
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData).getData(),
          fakeClient.getData());
    }

    /**
     * @return a test MetricUpdate for expected metrics to compare against
     */
    public MetricUpdate create(String stepName, MetricName name, long value) {
      return MetricUpdate.create(MetricKey.create(stepName, name), value);
    }

    @Test
    public void testUsingMetrics() throws Exception {
      MetricsEnvironment.setMetricsSupported(true);
      MetricsContainerStepMap metricsContainerRegistry = new MetricsContainerStepMap();
      MetricsContainerImpl metricsContainer =
          metricsContainerRegistry.getContainer(TEST_TRANSFORM_ID);
      Closeable closeable = MetricsEnvironment.scopedMetricsContainer(metricsContainer);
      FixedWindows windowFn = FixedWindows.of(Duration.millis(1L));
      IntervalWindow windowA = windowFn.assignWindow(new Instant(1L));
      IntervalWindow windowB = windowFn.assignWindow(new Instant(2L));
      ByteString encodedWindowA =
          ByteString.copyFrom(CoderUtils.encodeToByteArray(windowFn.windowCoder(), windowA));
      ByteString encodedWindowB =
          ByteString.copyFrom(CoderUtils.encodeToByteArray(windowFn.windowCoder(), windowB));

      Pipeline p = Pipeline.create();
      PCollection<String> valuePCollection =
          p.apply(Create.of("unused")).apply(Window.into(windowFn));
      PCollectionView<Iterable<String>> iterableSideInputView =
          valuePCollection.apply(View.asIterable());
      PCollection<Iterable<String>> outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new TestSideInputIsAccessibleForDownstreamCallersDoFn(iterableSideInputView))
                  .withSideInputs(iterableSideInputView));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents, true);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId = sdkComponents.registerPCollection(outputPCollection);

      RunnerApi.PTransform pTransform =
          pProto
              .getComponents()
              .getTransformsOrThrow(
                  pProto
                      .getComponents()
                      .getTransformsOrThrow(TEST_TRANSFORM_ID)
                      .getSubtransforms(0));

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(iterableSideInputView.getTagInternal().getId(), encodedWindowA),
              asList("iterableValue1A", "iterableValue2A", "iterableValue3A"),
              iterableSideInputKey(iterableSideInputView.getTagInternal().getId(), encodedWindowB),
              asList("iterableValue1B", "iterableValue2B", "iterableValue3B"));

      FakeBeamFnStateClient fakeClient = new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData);

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      List<WindowedValue<Iterable<String>>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          Iterables.getOnlyElement(pTransform.getOutputsMap().values()),
          (FnDataReceiver) (FnDataReceiver<WindowedValue<Iterable<String>>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      // Ensure that bag user state that is initially empty or populated works.
      // Ensure that the bagUserStateKey order does not matter when we traverse over KV pairs.
      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(valueInWindows("X", windowA));
      mainInput.accept(valueInWindows("Y", windowB));
      mainOutputValues.clear();

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      List<MonitoringInfo> expected = new ArrayList<>();
      SimpleMonitoringInfoBuilder builder = new SimpleMonitoringInfoBuilder();
      builder
          .setUrn(MonitoringInfoConstants.Urns.USER_SUM_INT64)
          .setLabel(
              MonitoringInfoConstants.Labels.NAMESPACE,
              TestSideInputIsAccessibleForDownstreamCallersDoFn.class.getName())
          .setLabel(
              MonitoringInfoConstants.Labels.NAME,
              TestSideInputIsAccessibleForDownstreamCallersDoFn.USER_COUNTER_NAME);
      builder.setLabel(MonitoringInfoConstants.Labels.PTRANSFORM, TEST_TRANSFORM_ID);
      builder.setInt64SumValue(2);
      expected.add(builder.build());

      closeable.close();
      List<MonitoringInfo> result = new ArrayList<>();
      for (MonitoringInfo mi : metricsContainerRegistry.getMonitoringInfos()) {
        result.add(mi);
      }
      assertThat(result, containsInAnyOrder(expected.toArray()));
    }

    private class TestBeamFnDataOutboundAggregator extends BeamFnDataOutboundAggregator {
      private Map<LogicalEndpoint, List<org.apache.beam.sdk.util.construction.Timer<?>>> timers;
      private Map<LogicalEndpoint, List<WindowedValue<String>>> dataOutput;
      private Supplier<String> processBundleRequestIdSupplier;

      public TestBeamFnDataOutboundAggregator(Supplier<String> bundleIdSupplier) {
        super(PipelineOptionsFactory.create(), false);
        this.timers = new HashMap<>();
        this.dataOutput = new HashMap<>();
        this.processBundleRequestIdSupplier = bundleIdSupplier;
      }

      public Map<LogicalEndpoint, List<org.apache.beam.sdk.util.construction.Timer<?>>>
          getOutputTimers() {
        return timers;
      }

      public Map<LogicalEndpoint, List<WindowedValue<String>>> getOutputData() {
        return dataOutput;
      }

      @Override
      public <T> FnDataReceiver<T> registerOutputDataLocation(String pTransformId, Coder<T> coder) {
        return data ->
            dataOutput
                .computeIfAbsent(
                    LogicalEndpoint.data(processBundleRequestIdSupplier.get(), pTransformId),
                    e -> new ArrayList<>())
                .add((WindowedValue<String>) data);
      }

      @Override
      public <T> FnDataReceiver<T> registerOutputTimersLocation(
          String pTransformId, String timerFamilyId, Coder<T> coder) {
        return data ->
            timers
                .computeIfAbsent(
                    LogicalEndpoint.timer(
                        processBundleRequestIdSupplier.get(), pTransformId, timerFamilyId),
                    e -> new ArrayList<>())
                .add((org.apache.beam.sdk.util.construction.Timer<?>) data);
      }
    }

    @Test
    public void testTimers() throws Exception {
      MetricsEnvironment.setMetricsSupported(true);
      MetricsContainerStepMap metricsContainerRegistry = new MetricsContainerStepMap();
      MetricsContainerImpl metricsContainer =
          metricsContainerRegistry.getContainer(TEST_TRANSFORM_ID);
      Closeable closeable = MetricsEnvironment.scopedMetricsContainer(metricsContainer);
      dateTimeProvider.setDateTimeFixed(10000L);

      Pipeline p = Pipeline.create();
      PCollection<KV<String, String>> valuePCollection =
          p.apply(Create.of(KV.of("unused", "unused")));
      PCollection<String> outputPCollection =
          valuePCollection.apply(TEST_TRANSFORM_ID, ParDo.of(new TestTimerfulDoFn()));

      SdkComponents sdkComponents = SdkComponents.create();
      sdkComponents.registerEnvironment(Environment.getDefaultInstance());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId = sdkComponents.registerPCollection(outputPCollection);

      RunnerApi.PTransform pTransform =
          pProto
              .getComponents()
              .getTransformsOrThrow(
                  pProto
                      .getComponents()
                      .getTransformsOrThrow(TEST_TRANSFORM_ID)
                      .getSubtransforms(0))
              .toBuilder()
              .build();

      FakeBeamFnStateClient fakeStateClient =
          new FakeBeamFnStateClient(
              StringUtf8Coder.of(),
              ImmutableMap.of(
                  bagUserStateKey("bag", "X"), asList("X0"),
                  bagUserStateKey("bag", "A"), asList("A0"),
                  bagUserStateKey("bag", "C"), asList("C0")));
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      TestBeamFnDataOutboundAggregator aggregator =
          new TestBeamFnDataOutboundAggregator(() -> "57L");

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeStateClient)
              .processBundleInstructionId("57L")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .outboundAggregators(
                  ImmutableMap.of(ApiServiceDescriptor.getDefaultInstance(), aggregator))
              .timerApiServiceDescriptor(ApiServiceDescriptor.getDefaultInstance())
              .build();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      LogicalEndpoint eventTimer = LogicalEndpoint.timer("57L", TEST_TRANSFORM_ID, "ts-event");
      LogicalEndpoint processingTimer =
          LogicalEndpoint.timer("57L", TEST_TRANSFORM_ID, "ts-processing");
      LogicalEndpoint eventFamilyTimer =
          LogicalEndpoint.timer("57L", TEST_TRANSFORM_ID, "tfs-event-family");
      LogicalEndpoint processingFamilyTimer =
          LogicalEndpoint.timer("57L", TEST_TRANSFORM_ID, "tfs-processing-family");
      // Ensure that bag user state that is initially empty or populated works.
      // Ensure that the key order does not matter when we traverse over KV pairs.
      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(timestampedValueInGlobalWindow(KV.of("X", "X1"), new Instant(1000L)));
      mainInput.accept(timestampedValueInGlobalWindow(KV.of("Y", "Y1"), new Instant(1100L)));
      mainInput.accept(timestampedValueInGlobalWindow(KV.of("X", "X2"), new Instant(1200L)));
      mainInput.accept(timestampedValueInGlobalWindow(KV.of("Y", "Y2"), new Instant(1300L)));

      context
          .getIncomingTimerEndpoint(eventTimer.getTimerFamilyId())
          .getReceiver()
          .accept(timerInGlobalWindow("A", new Instant(1400L), new Instant(2400L)));
      context
          .getIncomingTimerEndpoint(eventTimer.getTimerFamilyId())
          .getReceiver()
          .accept(timerInGlobalWindow("B", new Instant(1500L), new Instant(2500L)));
      // This will be ignored since there are earlier timers, and the earlier timer will eventually
      // push the timer past 1600L.
      context
          .getIncomingTimerEndpoint(eventTimer.getTimerFamilyId())
          .getReceiver()
          .accept(timerInGlobalWindow("A", new Instant(1600L), new Instant(2600L)));
      // This will be ignored since the timer was already cleared in this bundle.
      context
          .getIncomingTimerEndpoint(processingTimer.getTimerFamilyId())
          .getReceiver()
          .accept(timerInGlobalWindow("X", new Instant(1700L), new Instant(2700L)));
      context
          .getIncomingTimerEndpoint(processingTimer.getTimerFamilyId())
          .getReceiver()
          .accept(timerInGlobalWindow("C", new Instant(1800L), new Instant(2800L)));
      context
          .getIncomingTimerEndpoint(processingTimer.getTimerFamilyId())
          .getReceiver()
          .accept(timerInGlobalWindow("B", new Instant(1500), new Instant(10032)));
      context
          .getIncomingTimerEndpoint(eventFamilyTimer.getTimerFamilyId())
          .getReceiver()
          .accept(
              dynamicTimerInGlobalWindow(
                  "B", "event-timer2", new Instant(2000L), new Instant(1650L)));
      context
          .getIncomingTimerEndpoint(processingFamilyTimer.getTimerFamilyId())
          .getReceiver()
          .accept(
              dynamicTimerInGlobalWindow(
                  "Y", "processing-timer2", new Instant(2100L), new Instant(3100L)));

      assertThat(
          mainOutputValues.get(0), isValueInGlobalWindow("key:X mainX[X0]", new Instant(1000L)));

      assertThat(
          mainOutputValues,
          containsInAnyOrder(
              isValueInGlobalWindow("key:X mainX[X0]", new Instant(1000L)),
              isValueInGlobalWindow("key:Y mainY[]", new Instant(1100L)),
              isValueInGlobalWindow("key:X mainX[X0, X1]", new Instant(1200L)),
              isValueInGlobalWindow("key:Y mainY[Y1]", new Instant(1300L)),
              isValueInGlobalWindow("key:A event[A0]", new Instant(1400L)),
              isValueInGlobalWindow("key:B event[]", new Instant(1500L)),
              isValueInGlobalWindow("key:A event[A0, event]", new Instant(1400L)),
              isValueInGlobalWindow("key:A event[A0, event, event]", new Instant(1400L)),
              isValueInGlobalWindow("key:A event[A0, event, event, event]", new Instant(1400L)),
              isValueInGlobalWindow(
                  "key:A event[A0, event, event, event, event]", new Instant(1400L)),
              isValueInGlobalWindow(
                  "key:A event[A0, event, event, event, event, event]", new Instant(1400L)),
              isValueInGlobalWindow(
                  "key:A event[A0, event, event, event, event, event, event]", new Instant(1400L)),
              isValueInGlobalWindow("key:C processing[C0]", new Instant(1800L)),
              isValueInGlobalWindow("key:B processing[event]", new Instant(1500L)),
              isValueInGlobalWindow("key:B event[event, processing]", new Instant(1500)),
              isValueInGlobalWindow("key:B event[event, processing, event]", new Instant(1500)),
              isValueInGlobalWindow(
                  "key:B event[event, processing, event, event]", new Instant(1500)),
              isValueInGlobalWindow(
                  "key:B event-family[event, processing, event, event, event]", new Instant(2000L)),
              isValueInGlobalWindow("key:Y processing-family[Y1, Y2]", new Instant(2100L))));

      mainOutputValues.clear();

      // Timers will get delivered to the client when finishBundle is called.
      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();

      assertThat(
          aggregator.getOutputTimers().get(eventTimer),
          contains(
              clearedTimerInGlobalWindow("X"),
              timerInGlobalWindow("Y", new Instant(2100L), new Instant(2181L)),
              timerInGlobalWindow("A", new Instant(1400L), new Instant(2617L)),
              timerInGlobalWindow("B", new Instant(2000L), new Instant(2071L)),
              timerInGlobalWindow("C", new Instant(1800L), new Instant(1861L))));
      assertThat(
          aggregator.getOutputTimers().get(processingTimer),
          contains(
              clearedTimerInGlobalWindow("X"),
              timerInGlobalWindow("Y", new Instant(2100L), new Instant(10082L)),
              timerInGlobalWindow("A", new Instant(1400L), new Instant(10032L)),
              timerInGlobalWindow("B", new Instant(2000L), new Instant(10072L)),
              timerInGlobalWindow("C", new Instant(1800L), new Instant(10062L))));

      assertThat(
          aggregator.getOutputTimers().get(eventFamilyTimer),
          containsInAnyOrder(
              dynamicTimerInGlobalWindow(
                  "X", "event-timer1", new Instant(1200L), new Instant(1203L)),
              clearedTimerInGlobalWindow("X", "to-delete-event"),
              clearedTimerInGlobalWindow("Y", "to-delete-event"),
              dynamicTimerInGlobalWindow(
                  "Y", "event-timer1", new Instant(2100L), new Instant(2183L)),
              dynamicTimerInGlobalWindow(
                  "A", "event-timer1", new Instant(1400L), new Instant(2619L)),
              dynamicTimerInGlobalWindow(
                  "B", "event-timer1", new Instant(2000L), new Instant(2073L)),
              dynamicTimerInGlobalWindow(
                  "C", "event-timer1", new Instant(1800L), new Instant(1863L))));
      assertThat(
          aggregator.getOutputTimers().get(processingFamilyTimer),
          containsInAnyOrder(
              dynamicTimerInGlobalWindow(
                  "X", "processing-timer1", new Instant(1200L), new Instant(10004L)),
              clearedTimerInGlobalWindow("X", "to-delete-processing"),
              dynamicTimerInGlobalWindow(
                  "Y", "processing-timer1", new Instant(2100L), new Instant(10084L)),
              clearedTimerInGlobalWindow("Y", "to-delete-processing"),
              dynamicTimerInGlobalWindow(
                  "A", "processing-timer1", new Instant(1400L), new Instant(10034L)),
              dynamicTimerInGlobalWindow(
                  "B", "processing-timer1", new Instant(2000L), new Instant(10074L)),
              dynamicTimerInGlobalWindow(
                  "C", "processing-timer1", new Instant(1800L), new Instant(10064L))));

      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      assertEquals(
          new FakeBeamFnStateClient(
                  StringUtf8Coder.of(),
                  ImmutableMap.<StateKey, List<String>>builder()
                      .put(bagUserStateKey("bag", "X"), asList("X0", "X1", "X2"))
                      .put(bagUserStateKey("bag", "Y"), asList("Y1", "Y2", "processing-family"))
                      .put(
                          bagUserStateKey("bag", "A"),
                          asList(
                              "A0", "event", "event", "event", "event", "event", "event", "event"))
                      .put(
                          bagUserStateKey("bag", "B"),
                          asList("event", "processing", "event", "event", "event", "event-family"))
                      .put(bagUserStateKey("bag", "C"), asList("C0", "processing"))
                      .build())
              .getData(),
          fakeStateClient.getData());

      List<MonitoringInfo> expected = new ArrayList<MonitoringInfo>();
      SimpleMonitoringInfoBuilder builder = new SimpleMonitoringInfoBuilder();
      builder
          .setUrn(MonitoringInfoConstants.Urns.USER_SUM_INT64)
          .setLabel(MonitoringInfoConstants.Labels.NAMESPACE, TestTimerfulDoFn.class.getName())
          .setLabel(MonitoringInfoConstants.Labels.NAME, TestTimerfulDoFn.USER_COUNTER_ELEMS_NAME);
      builder.setLabel(MonitoringInfoConstants.Labels.PTRANSFORM, TEST_TRANSFORM_ID);
      builder.setInt64SumValue(4);
      expected.add(builder.build());

      builder = new SimpleMonitoringInfoBuilder();
      builder
          .setUrn(MonitoringInfoConstants.Urns.USER_SUM_INT64)
          .setLabel(MonitoringInfoConstants.Labels.NAMESPACE, TestTimerfulDoFn.class.getName())
          .setLabel(MonitoringInfoConstants.Labels.NAME, TestTimerfulDoFn.USER_COUNTER_TIMERS_NAME);
      builder.setLabel(MonitoringInfoConstants.Labels.PTRANSFORM, TEST_TRANSFORM_ID);
      builder.setInt64SumValue(15);
      expected.add(builder.build());

      closeable.close();
      List<MonitoringInfo> result = new ArrayList<MonitoringInfo>();
      for (MonitoringInfo mi : metricsContainerRegistry.getMonitoringInfos()) {
        result.add(mi);
      }
      assertThat(result, containsInAnyOrder(expected.toArray()));
    }

    private static class TestTimerTaggedOutputDoFn extends DoFn<KV<String, String>, String> {
      @TimerId("event")
      private final TimerSpec eventTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

      private final TupleTag<String> additionalOutput;

      private TestTimerTaggedOutputDoFn(TupleTag<String> additionalOutput) {
        this.additionalOutput = additionalOutput;
      }

      @ProcessElement
      public void processElement(ProcessContext context, @TimerId("event") Timer eventTimeTimer) {
        eventTimeTimer.withOutputTimestamp(context.timestamp()).set(context.timestamp());
      }

      @OnTimer("event")
      public void eventTimer(
          OnTimerContext context, @Key String key, MultiOutputReceiver receiver) {
        context.output("main:" + key);
        context.output(additionalOutput, "output:" + key);
        context.outputWindowedValue(
            additionalOutput,
            "outputWindowedValue:" + key,
            context.timestamp(),
            Collections.singletonList(GlobalWindow.INSTANCE),
            PaneInfo.NO_FIRING);
        receiver.get(additionalOutput).output("receiver:" + key);
      }
    }

    @Test
    public void testTimerTaggedOutputs() throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<KV<String, String>> valuePCollection =
          p.apply(Create.of(KV.of("unused", "unused")));
      TupleTag<String> mainOutput = new TupleTag<String>("main") {};
      TupleTag<String> additionalOutput = new TupleTag<String>("additional") {};
      PCollectionTuple outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new TestTimerTaggedOutputDoFn(additionalOutput))
                  .withOutputTags(mainOutput, TupleTagList.of(additionalOutput)));

      SdkComponents sdkComponents = SdkComponents.create();
      sdkComponents.registerEnvironment(Environment.getDefaultInstance());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String outputPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(mainOutput));
      String additionalPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(additionalOutput));
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(TEST_TRANSFORM_ID);

      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      List<WindowedValue<String>> additionalOutputValues = new ArrayList<>();
      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(new FakeBeamFnStateClient(StringUtf8Coder.of(), ImmutableMap.of()))
              .processBundleInstructionId("57L")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .outboundAggregators(
                  ImmutableMap.of(
                      ApiServiceDescriptor.getDefaultInstance(),
                      new TestBeamFnDataOutboundAggregator(() -> "57L")))
              .timerApiServiceDescriptor(ApiServiceDescriptor.getDefaultInstance())
              .build();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);
      context.addPCollectionConsumer(
          additionalPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) additionalOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);
      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();

      context
          .getIncomingTimerEndpoint("ts-event")
          .getReceiver()
          .accept(timerInGlobalWindow("A", new Instant(1400L), new Instant(2400L)));

      assertThat(mainOutputValues, contains(isValueInGlobalWindow("main:A", new Instant(1400L))));
      assertThat(
          additionalOutputValues,
          contains(
              isValueInGlobalWindow("output:A", new Instant(1400L)),
              isValueInGlobalWindow("outputWindowedValue:A", new Instant(1400L)),
              isValueInGlobalWindow("receiver:A", new Instant(1400L))));

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
    }

    private static final Schema ROW_SCHEMA =
        Schema.of(Schema.Field.of("field", Schema.FieldType.STRING));

    private static Row row(String value) {
      return Row.withSchema(ROW_SCHEMA).addValue(value).build();
    }

    private static class TestTimerRowOutputDoFn extends DoFn<KV<String, String>, Row> {
      @TimerId("event")
      private final TimerSpec eventTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

      private final TupleTag<Row> mainOutput;
      private final TupleTag<Row> additionalOutput;

      private TestTimerRowOutputDoFn(TupleTag<Row> mainOutput, TupleTag<Row> additionalOutput) {
        this.mainOutput = mainOutput;
        this.additionalOutput = additionalOutput;
      }

      @ProcessElement
      public void processElement(ProcessContext context, @TimerId("event") Timer eventTimeTimer) {
        eventTimeTimer.withOutputTimestamp(context.timestamp()).set(context.timestamp());
      }

      @OnTimer("event")
      public void eventTimer(@Key String key, MultiOutputReceiver receiver) {
        receiver.getRowReceiver(mainOutput).output(row("mainRow:" + key));
        receiver.getRowReceiver(additionalOutput).output(row("taggedRow:" + key));
      }
    }

    @Test
    public void testTimerRowOutputReceivers() throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<KV<String, String>> valuePCollection =
          p.apply(Create.of(KV.of("unused", "unused")));
      TupleTag<Row> mainOutput = new TupleTag<Row>("main") {};
      TupleTag<Row> additionalOutput = new TupleTag<Row>("additional") {};
      PCollectionTuple outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new TestTimerRowOutputDoFn(mainOutput, additionalOutput))
                  .withOutputTags(mainOutput, TupleTagList.of(additionalOutput)));
      outputPCollection.get(mainOutput).setRowSchema(ROW_SCHEMA);
      outputPCollection.get(additionalOutput).setRowSchema(ROW_SCHEMA);

      SdkComponents sdkComponents = SdkComponents.create();
      sdkComponents.registerEnvironment(Environment.getDefaultInstance());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String outputPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(mainOutput));
      String additionalPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(additionalOutput));
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(TEST_TRANSFORM_ID);

      List<WindowedValue<Row>> mainOutputValues = new ArrayList<>();
      List<WindowedValue<Row>> additionalOutputValues = new ArrayList<>();
      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(new FakeBeamFnStateClient(StringUtf8Coder.of(), ImmutableMap.of()))
              .processBundleInstructionId("57L")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .outboundAggregators(
                  ImmutableMap.of(
                      ApiServiceDescriptor.getDefaultInstance(),
                      new TestBeamFnDataOutboundAggregator(() -> "57L")))
              .timerApiServiceDescriptor(ApiServiceDescriptor.getDefaultInstance())
              .build();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<Row>>) mainOutputValues::add);
      context.addPCollectionConsumer(
          additionalPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<Row>>) additionalOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);
      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();

      context
          .getIncomingTimerEndpoint("ts-event")
          .getReceiver()
          .accept(timerInGlobalWindow("A", new Instant(1400L), new Instant(2400L)));

      assertThat(
          mainOutputValues, contains(isValueInGlobalWindow(row("mainRow:A"), new Instant(1400L))));
      assertThat(
          additionalOutputValues,
          contains(isValueInGlobalWindow(row("taggedRow:A"), new Instant(1400L))));

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
    }

    private static class TestWindowExpirationDoFn extends DoFn<KV<String, String>, String> {
      @StateId("bag")
      private final StateSpec<BagState<String>> bagStateSpec = StateSpecs.bag(StringUtf8Coder.of());

      private final TupleTag<String> additionalOutput;

      private TestWindowExpirationDoFn(TupleTag<String> additionalOutput) {
        this.additionalOutput = additionalOutput;
      }

      @ProcessElement
      public void processElement(
          ProcessContext context, @StateId("bag") BagState<String> bagState) {
        bagState.add(context.element().getValue());
      }

      @OnWindowExpiration
      public void onWindowExpiration(OnWindowExpirationContext context, @Key String key) {
        context.output("main:" + key);
        context.output(additionalOutput, "output:" + key);
      }
    }

    @Test
    public void testOnWindowExpirationTaggedOutputs() throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<KV<String, String>> valuePCollection =
          p.apply(Create.of(KV.of("unused", "unused")));
      TupleTag<String> mainOutput = new TupleTag<String>("main") {};
      TupleTag<String> additionalOutput = new TupleTag<String>("additional") {};
      PCollectionTuple outputPCollection =
          valuePCollection.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new TestWindowExpirationDoFn(additionalOutput))
                  .withOutputTags(mainOutput, TupleTagList.of(additionalOutput)));

      SdkComponents sdkComponents = SdkComponents.create();
      sdkComponents.registerEnvironment(Environment.getDefaultInstance());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String outputPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(mainOutput));
      String additionalPCollectionId =
          sdkComponents.registerPCollection(outputPCollection.get(additionalOutput));
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(TEST_TRANSFORM_ID);
      String onWindowExpirationFamilyId =
          RunnerApi.ParDoPayload.parseFrom(pTransform.getSpec().getPayload())
              .getOnWindowExpirationTimerFamilySpec();

      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      List<WindowedValue<String>> additionalOutputValues = new ArrayList<>();
      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(new FakeBeamFnStateClient(StringUtf8Coder.of(), ImmutableMap.of()))
              .processBundleInstructionId("57L")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .outboundAggregators(
                  ImmutableMap.of(
                      ApiServiceDescriptor.getDefaultInstance(),
                      new TestBeamFnDataOutboundAggregator(() -> "57L")))
              .timerApiServiceDescriptor(ApiServiceDescriptor.getDefaultInstance())
              .build();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);
      context.addPCollectionConsumer(
          additionalPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) additionalOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);
      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();

      context
          .getIncomingTimerEndpoint(onWindowExpirationFamilyId)
          .getReceiver()
          .accept(timerInGlobalWindow("A", new Instant(1400L), new Instant(2400L)));

      assertThat(mainOutputValues, contains(isValueInGlobalWindow("main:A", new Instant(1400L))));
      assertThat(
          additionalOutputValues, contains(isValueInGlobalWindow("output:A", new Instant(1400L))));

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
    }

    private <K> org.apache.beam.sdk.util.construction.Timer<K> timerInGlobalWindow(
        K userKey, Instant holdTimestamp, Instant fireTimestamp) {
      return dynamicTimerInGlobalWindow(userKey, "", holdTimestamp, fireTimestamp);
    }

    private <K> org.apache.beam.sdk.util.construction.Timer<K> clearedTimerInGlobalWindow(
        K userKey) {
      return clearedTimerInGlobalWindow(userKey, "");
    }

    private <K> org.apache.beam.sdk.util.construction.Timer<K> clearedTimerInGlobalWindow(
        K userKey, String dynamicTimerTag) {
      return org.apache.beam.sdk.util.construction.Timer.cleared(
          userKey, dynamicTimerTag, Collections.singletonList(GlobalWindow.INSTANCE));
    }

    private <K> org.apache.beam.sdk.util.construction.Timer<K> dynamicTimerInGlobalWindow(
        K userKey, String dynamicTimerTag, Instant holdTimestamp, Instant fireTimestamp) {
      return org.apache.beam.sdk.util.construction.Timer.of(
          userKey,
          dynamicTimerTag,
          Collections.singletonList(GlobalWindow.INSTANCE),
          fireTimestamp,
          holdTimestamp,
          PaneInfo.NO_FIRING,
          CausedByDrain.NORMAL);
    }

    private <T> WindowedValue<T> valueInWindows(
        T value, BoundedWindow window, BoundedWindow... windows) {
      return WindowedValues.of(
          value,
          window.maxTimestamp(),
          ImmutableList.<BoundedWindow>builder().add(window).add(windows).build(),
          PaneInfo.NO_FIRING);
    }

    private static class TestTimerfulDoFn extends DoFn<KV<String, String>, String> {
      public static final String USER_COUNTER_TIMERS_NAME = "userCountedTimers";
      public static final String USER_COUNTER_ELEMS_NAME = "userCountedElements";

      private final Counter counterTimers =
          Metrics.counter(TestTimerfulDoFn.class, USER_COUNTER_TIMERS_NAME);
      private final Counter counterElems =
          Metrics.counter(TestTimerfulDoFn.class, USER_COUNTER_ELEMS_NAME);

      @StateId("bag")
      private final StateSpec<BagState<String>> bagStateSpec = StateSpecs.bag(StringUtf8Coder.of());

      @TimerId("event")
      private final TimerSpec eventTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

      @TimerId("processing")
      private final TimerSpec processingTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

      @TimerFamily("event-family")
      private final TimerSpec eventTimerFamilySpec = TimerSpecs.timerMap(TimeDomain.EVENT_TIME);

      @TimerFamily("processing-family")
      private final TimerSpec processingTimerFamilySpec =
          TimerSpecs.timerMap(TimeDomain.PROCESSING_TIME);

      @ProcessElement
      public void processElement(
          ProcessContext context,
          @StateId("bag") BagState<String> bagState,
          @TimerId("event") Timer eventTimeTimer,
          @TimerId("processing") Timer processingTimeTimer,
          @TimerFamily("event-family") TimerMap eventTimerFamily,
          @TimerFamily("processing-family") TimerMap processingTimerFamily) {
        counterElems.inc();
        context.output(
            "key:"
                + context.element().getKey()
                + " main"
                + context.element().getKey()
                + Iterables.toString(bagState.read()));
        bagState.add(context.element().getValue());

        eventTimeTimer
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(1L)));
        eventTimeTimer.clear();
        processingTimeTimer.offset(Duration.millis(2L));
        processingTimeTimer.setRelative();
        processingTimeTimer.clear();
        eventTimerFamily
            .get("event-timer1")
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(3L)));
        eventTimerFamily.get("to-delete-event").set(context.timestamp().plus(Duration.millis(5L)));
        eventTimerFamily.get("to-delete-event").clear();
        processingTimerFamily.get("processing-timer1").offset(Duration.millis(4L)).setRelative();
        processingTimerFamily.get("to-delete-processing").offset(Duration.millis(4L)).setRelative();
        processingTimerFamily.get("to-delete-processing").clear();
      }

      @OnTimer("event")
      public void eventTimer(
          OnTimerContext context,
          @Key String key,
          @StateId("bag") BagState<String> bagState,
          @TimerId("event") Timer eventTimeTimer,
          @TimerId("processing") Timer processingTimeTimer,
          @TimerFamily("event-family") TimerMap eventTimerFamily,
          @TimerFamily("processing-family") TimerMap processingTimerFamily) {
        counterTimers.inc();

        context.output("key:" + key + " event" + Iterables.toString(bagState.read()));
        bagState.add("event");
        eventTimeTimer
            .withOutputTimestamp(context.timestamp())
            .set(context.fireTimestamp().plus(Duration.millis(31L)));
        processingTimeTimer.offset(Duration.millis(32L));
        processingTimeTimer.setRelative();
        eventTimerFamily
            .get("event-timer1")
            .withOutputTimestamp(context.timestamp())
            .set(context.fireTimestamp().plus(Duration.millis(33L)));

        processingTimerFamily.get("processing-timer1").offset(Duration.millis(34L)).setRelative();
      }

      @OnTimer("processing")
      public void processingTimer(
          OnTimerContext context,
          @Key String key,
          @StateId("bag") BagState<String> bagState,
          @TimerId("event") Timer eventTimeTimer,
          @TimerId("processing") Timer processingTimeTimer,
          @TimerFamily("event-family") TimerMap eventTimerFamily,
          @TimerFamily("processing-family") TimerMap processingTimerFamily) {
        counterTimers.inc();

        context.output("key:" + key + " processing" + Iterables.toString(bagState.read()));
        bagState.add("processing");

        eventTimeTimer
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(61L)));
        processingTimeTimer.offset(Duration.millis(62L));
        processingTimeTimer.setRelative();
        eventTimerFamily
            .get("event-timer1")
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(63L)));

        processingTimerFamily.get("processing-timer1").offset(Duration.millis(64L)).setRelative();
      }

      @OnTimerFamily("event-family")
      public void eventFamilyOnTimer(
          OnTimerContext context,
          @Key String key,
          @Timestamp Instant ts,
          @StateId("bag") BagState<String> bagState,
          @TimerId("event") Timer eventTimeTimer,
          @TimerId("processing") Timer processingTimeTimer,
          @TimerFamily("event-family") TimerMap eventTimerFamily,
          @TimerFamily("processing-family") TimerMap processingTimerFamily) {
        counterTimers.inc();

        context.output("key:" + key + " event-family" + Iterables.toString(bagState.read()));
        bagState.add("event-family");

        eventTimeTimer
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(71L)));
        processingTimeTimer.offset(Duration.millis(72L));
        processingTimeTimer.setRelative();
        eventTimerFamily
            .get("event-timer1")
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(73L)));

        processingTimerFamily.get("processing-timer1").offset(Duration.millis(74L)).setRelative();
      }

      @OnTimerFamily("processing-family")
      public void processingFamilyOnTimer(
          OnTimerContext context,
          @Key String key,
          @StateId("bag") BagState<String> bagState,
          @TimerId("event") Timer eventTimeTimer,
          @TimerId("processing") Timer processingTimeTimer,
          @TimerFamily("event-family") TimerMap eventTimerFamily,
          @TimerFamily("processing-family") TimerMap processingTimerFamily) {
        counterTimers.inc();

        context.output("key:" + key + " processing-family" + Iterables.toString(bagState.read()));
        bagState.add("processing-family");

        eventTimeTimer
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(81L)));
        processingTimeTimer.offset(Duration.millis(82L));
        processingTimeTimer.setRelative();
        eventTimerFamily
            .get("event-timer1")
            .withOutputTimestamp(context.timestamp())
            .set(context.timestamp().plus(Duration.millis(83L)));

        processingTimerFamily.get("processing-timer1").offset(Duration.millis(84L)).setRelative();
      }
    }

    /**
     * Produces an iterable side input {@link StateKey} for the test PTransform id in the global
     * window.
     */
    private StateKey iterableSideInputKey(String sideInputId) throws IOException {
      return iterableSideInputKey(
          sideInputId,
          ByteString.copyFrom(
              CoderUtils.encodeToByteArray(GlobalWindow.Coder.INSTANCE, GlobalWindow.INSTANCE)));
    }

    /**
     * Produces an iterable side input {@link StateKey} for the test PTransform id in the supplied
     * window.
     */
    private StateKey iterableSideInputKey(String sideInputId, ByteString windowKey) {
      return StateKey.newBuilder()
          .setIterableSideInput(
              StateKey.IterableSideInput.newBuilder()
                  .setTransformId(TEST_TRANSFORM_ID)
                  .setSideInputId(sideInputId)
                  .setWindow(windowKey))
          .build();
    }

    private ByteString encode(String... values) throws IOException {
      ByteStringOutputStream out = new ByteStringOutputStream();
      for (String value : values) {
        StringUtf8Coder.of().encode(value, out);
      }
      return out.toByteString();
    }

    @Test
    public void testRegistration() {
      for (PTransformRunnerFactory.Registrar registrar :
          ServiceLoader.load(PTransformRunnerFactory.Registrar.class)) {
        if (registrar instanceof FnApiDoFnRunner.Registrar) {
          assertThat(
              registrar.getPTransformRunnerFactories(),
              IsMapContaining.hasKey(PTransformTranslation.PAR_DO_TRANSFORM_URN));
          return;
        }
      }
      fail("Expected registrar not found.");
    }

    @Test
    public void testProcessElementForSizedElementAndRestriction() throws Exception {
      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection = p.apply(Create.of("unused"));
      PCollectionView<String> singletonSideInputView = valuePCollection.apply(View.asSingleton());
      WindowObservingTestSplittableDoFn doFn =
          new WindowObservingTestSplittableDoFn(singletonSideInputView);
      valuePCollection.apply(
          TEST_TRANSFORM_ID, ParDo.of(doFn).withSideInputs(singletonSideInputView));

      RunnerApi.Pipeline pProto =
          ProtoOverrides.updateTransform(
              PTransformTranslation.PAR_DO_TRANSFORM_URN,
              PipelineTranslation.toProto(p, SdkComponents.create(p.getOptions()), true),
              SplittableParDoExpander.createSizedReplacement());
      String expandedTransformId =
          Iterables.find(
                  pProto.getComponents().getTransformsMap().entrySet(),
                  entry ->
                      entry
                              .getValue()
                              .getSpec()
                              .getUrn()
                              .equals(
                                  PTransformTranslation
                                      .SPLITTABLE_PROCESS_SIZED_ELEMENTS_AND_RESTRICTIONS_URN)
                          && entry.getValue().getUniqueName().contains(TEST_TRANSFORM_ID))
              .getKey();
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(expandedTransformId);
      String inputPCollectionId =
          pTransform.getInputsOrThrow(ParDoTranslation.getMainInputName(pTransform));
      RunnerApi.PCollection inputPCollection =
          pProto.getComponents().getPcollectionsOrThrow(inputPCollectionId);
      RehydratedComponents rehydratedComponents =
          RehydratedComponents.forComponents(pProto.getComponents());
      Coder<WindowedValue> inputCoder =
          WindowedValues.getFullCoder(
              CoderTranslation.fromProto(
                  pProto.getComponents().getCodersOrThrow(inputPCollection.getCoderId()),
                  rehydratedComponents,
                  TranslationContext.DEFAULT),
              (Coder)
                  CoderTranslation.fromProto(
                      pProto
                          .getComponents()
                          .getCodersOrThrow(
                              pProto
                                  .getComponents()
                                  .getWindowingStrategiesOrThrow(
                                      inputPCollection.getWindowingStrategyId())
                                  .getWindowCoderId()),
                      rehydratedComponents,
                      TranslationContext.DEFAULT));
      String outputPCollectionId = pTransform.getOutputsOrThrow("output");

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(
                  singletonSideInputView.getTagInternal().getId(), ByteString.EMPTY),
              asList("8"));

      FakeBeamFnStateClient fakeClient = new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData);

      BundleSplitListener.InMemory splitListener = BundleSplitListener.InMemory.create();

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .splitListener(splitListener)
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      assertThat(mainInput, instanceOf(HandlesSplits.class));

      {
        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        mainInput.accept(
            valueInGlobalWindow(
                KV.of(
                    KV.of("5", KV.of(new OffsetRange(5, 10), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    5.0)));
        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        // Since the side input upperBound is 8 we will process 5, 6, and 7 then checkpoint.
        // We expect that the watermark advances to MIN + 7 and that the primary represents [5, 8)
        // with
        // the original watermark while the residual represents [8, 10) with the new MIN + 7
        // watermark.
        BundleApplication primaryRoot = Iterables.getOnlyElement(splitListener.getPrimaryRoots());
        DelayedBundleApplication residualRoot =
            Iterables.getOnlyElement(splitListener.getResidualRoots());
        assertEquals(ParDoTranslation.getMainInputName(pTransform), primaryRoot.getInputId());
        assertEquals(TEST_TRANSFORM_ID, primaryRoot.getTransformId());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRoot.getApplication().getInputId());
        assertEquals(TEST_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of("5", KV.of(new OffsetRange(5, 8), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    3.0)),
            inputCoder.decode(primaryRoot.getElement().newInput()));
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of(
                        "5",
                        KV.of(
                            new OffsetRange(8, 10),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(7)))),
                    2.0)),
            inputCoder.decode(residualRoot.getApplication().getElement().newInput()));
        Instant expectedOutputWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(7));
        assertEquals(
            ImmutableMap.of(
                "output",
                org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                    .setSeconds(expectedOutputWatermark.getMillis() / 1000)
                    .setNanos((int) (expectedOutputWatermark.getMillis() % 1000) * 1000000)
                    .build()),
            residualRoot.getApplication().getOutputWatermarksMap());
        assertEquals(
            org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Duration.newBuilder()
                .setSeconds(54)
                .setNanos(321000000)
                .build(),
            residualRoot.getRequestedTimeDelay());
        splitListener.clear();

        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        mainInput.accept(
            valueInGlobalWindow(
                KV.of(
                    KV.of("2", KV.of(new OffsetRange(0, 2), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    2.0)));
        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        assertThat(
            mainOutputValues,
            contains(
                timestampedValueInGlobalWindow(
                    "5:5", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(5))),
                timestampedValueInGlobalWindow(
                    "5:6", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(6))),
                timestampedValueInGlobalWindow(
                    "5:7", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(7))),
                timestampedValueInGlobalWindow(
                    "2:0", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(0))),
                timestampedValueInGlobalWindow(
                    "2:1", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))));
        assertTrue(splitListener.getPrimaryRoots().isEmpty());
        assertTrue(splitListener.getResidualRoots().isEmpty());
        mainOutputValues.clear();
      }

      {
        // Setup and launch the trySplit thread.
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<HandlesSplits.SplitResult> trySplitFuture =
            executorService.submit(
                () -> {
                  try {
                    doFn.waitForSplitElementToBeProcessed();
                    // Currently processing "3" out of range [0, 5) elements.
                    assertEquals(0.6, ((HandlesSplits) mainInput).getProgress(), 0.01);

                    // Check that during progressing of an element we report progress
                    assertReportedProgressEquals(
                        context.getShortIdMap(), context.getBundleProgressReporters(), 3.0, 2.0);

                    return ((HandlesSplits) mainInput).trySplit(0);
                  } finally {
                    doFn.trySplitPerformed();
                  }
                });

        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        mainInput.accept(
            valueInGlobalWindow(
                KV.of(
                    KV.of("7", KV.of(new OffsetRange(0, 5), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    2.0)));
        HandlesSplits.SplitResult trySplitResult = trySplitFuture.get();

        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        // Since the SPLIT_ELEMENT is 3 we will process 0, 1, 2, 3 then be split.
        // We expect that the watermark advances to MIN + 2 since the manual watermark estimator
        // has yet to be invoked for the split element and that the primary represents [0, 4) with
        // the original watermark while the residual represents [4, 5) with the new MIN + 2
        // watermark.
        assertThat(
            mainOutputValues,
            contains(
                timestampedValueInGlobalWindow(
                    "7:0", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(0))),
                timestampedValueInGlobalWindow(
                    "7:1", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1))),
                timestampedValueInGlobalWindow(
                    "7:2", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2))),
                timestampedValueInGlobalWindow(
                    "7:3", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(3)))));

        BundleApplication primaryRoot = Iterables.getOnlyElement(trySplitResult.getPrimaryRoots());
        DelayedBundleApplication residualRoot =
            Iterables.getOnlyElement(trySplitResult.getResidualRoots());
        assertEquals(ParDoTranslation.getMainInputName(pTransform), primaryRoot.getInputId());
        assertEquals(TEST_TRANSFORM_ID, primaryRoot.getTransformId());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRoot.getApplication().getInputId());
        assertEquals(TEST_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of("7", KV.of(new OffsetRange(0, 4), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    4.0)),
            inputCoder.decode(primaryRoot.getElement().newInput()));
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of(
                        "7",
                        KV.of(
                            new OffsetRange(4, 5),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2)))),
                    1.0)),
            inputCoder.decode(residualRoot.getApplication().getElement().newInput()));
        Instant expectedOutputWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2));
        assertEquals(
            ImmutableMap.of(
                "output",
                org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                    .setSeconds(expectedOutputWatermark.getMillis() / 1000)
                    .setNanos((int) (expectedOutputWatermark.getMillis() % 1000) * 1000000)
                    .build()),
            residualRoot.getApplication().getOutputWatermarksMap());
        // We expect 0 resume delay.
        assertEquals(
            residualRoot.getRequestedTimeDelay().getDefaultInstanceForType(),
            residualRoot.getRequestedTimeDelay());
        // We don't expect the outputs to goto the SDK initiated checkpointing listener.
        assertTrue(splitListener.getPrimaryRoots().isEmpty());
        assertTrue(splitListener.getResidualRoots().isEmpty());
        mainOutputValues.clear();
        executorService.shutdown();
      }

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      // Assert that state data did not change
      assertEquals(
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData).getData(),
          fakeClient.getData());
    }

    @Test
    public void testProcessElementForSizedElementAndRestrictionSplitBeforeTryClaim()
        throws Exception {
      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection = p.apply(Create.of("unused"));
      PCollectionView<String> singletonSideInputView = valuePCollection.apply(View.asSingleton());
      WindowObservingTestSplittableDoFn doFn =
          new WindowObservingTestSplittableDoFn(singletonSideInputView);
      valuePCollection.apply(
          TEST_TRANSFORM_ID, ParDo.of(doFn).withSideInputs(singletonSideInputView));

      RunnerApi.Pipeline pProto =
          ProtoOverrides.updateTransform(
              PTransformTranslation.PAR_DO_TRANSFORM_URN,
              PipelineTranslation.toProto(p, SdkComponents.create(p.getOptions()), true),
              SplittableParDoExpander.createSizedReplacement());
      String expandedTransformId =
          Iterables.find(
                  pProto.getComponents().getTransformsMap().entrySet(),
                  entry ->
                      entry
                              .getValue()
                              .getSpec()
                              .getUrn()
                              .equals(
                                  PTransformTranslation
                                      .SPLITTABLE_PROCESS_SIZED_ELEMENTS_AND_RESTRICTIONS_URN)
                          && entry.getValue().getUniqueName().contains(TEST_TRANSFORM_ID))
              .getKey();
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(expandedTransformId);
      String inputPCollectionId =
          pTransform.getInputsOrThrow(ParDoTranslation.getMainInputName(pTransform));
      RunnerApi.PCollection inputPCollection =
          pProto.getComponents().getPcollectionsOrThrow(inputPCollectionId);
      RehydratedComponents rehydratedComponents =
          RehydratedComponents.forComponents(pProto.getComponents());
      Coder<WindowedValue> inputCoder =
          WindowedValues.getFullCoder(
              CoderTranslation.fromProto(
                  pProto.getComponents().getCodersOrThrow(inputPCollection.getCoderId()),
                  rehydratedComponents,
                  TranslationContext.DEFAULT),
              (Coder)
                  CoderTranslation.fromProto(
                      pProto
                          .getComponents()
                          .getCodersOrThrow(
                              pProto
                                  .getComponents()
                                  .getWindowingStrategiesOrThrow(
                                      inputPCollection.getWindowingStrategyId())
                                  .getWindowCoderId()),
                      rehydratedComponents,
                      TranslationContext.DEFAULT));
      String outputPCollectionId = pTransform.getOutputsOrThrow("output");

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(
                  singletonSideInputView.getTagInternal().getId(), ByteString.EMPTY),
              asList("8"));

      FakeBeamFnStateClient fakeClient = new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData);

      BundleSplitListener.InMemory splitListener = BundleSplitListener.InMemory.create();

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .splitListener(splitListener)
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      assertThat(mainInput, instanceOf(HandlesSplits.class));

      doFn.setupBlockProcess();
      {
        // Setup and launch the trySplit thread.
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<HandlesSplits.SplitResult> trySplitFuture =
            executorService.submit(
                () -> {
                  try {
                    // Verify that a split before anything is claimed is ignored.
                    doFn.waitForProcessEntered();
                    Assert.assertNull(((HandlesSplits) mainInput).trySplit(0));
                    doFn.unblockProcess();

                    doFn.waitForSplitElementToBeProcessed();
                    // Currently processing "3" out of range [0, 5) elements.
                    assertEquals(0.6, ((HandlesSplits) mainInput).getProgress(), 0.01);

                    // Check that during progressing of an element we report progress
                    assertReportedProgressEquals(
                        context.getShortIdMap(), context.getBundleProgressReporters(), 3.0, 2.0);

                    return ((HandlesSplits) mainInput).trySplit(0);
                  } finally {
                    doFn.trySplitPerformed();
                  }
                });

        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        mainInput.accept(
            valueInGlobalWindow(
                KV.of(
                    KV.of("7", KV.of(new OffsetRange(0, 5), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    2.0)));
        HandlesSplits.SplitResult trySplitResult = trySplitFuture.get();

        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        // Since the SPLIT_ELEMENT is 3 we will process 0, 1, 2, 3 then be split.
        // We expect that the watermark advances to MIN + 2 since the manual watermark estimator
        // has yet to be invoked for the split element and that the primary represents [0, 4) with
        // the original watermark while the residual represents [4, 5) with the new MIN + 2
        // watermark.
        assertThat(
            mainOutputValues,
            contains(
                timestampedValueInGlobalWindow(
                    "7:0", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(0))),
                timestampedValueInGlobalWindow(
                    "7:1", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1))),
                timestampedValueInGlobalWindow(
                    "7:2", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2))),
                timestampedValueInGlobalWindow(
                    "7:3", GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(3)))));

        BundleApplication primaryRoot = Iterables.getOnlyElement(trySplitResult.getPrimaryRoots());
        DelayedBundleApplication residualRoot =
            Iterables.getOnlyElement(trySplitResult.getResidualRoots());
        assertEquals(ParDoTranslation.getMainInputName(pTransform), primaryRoot.getInputId());
        assertEquals(TEST_TRANSFORM_ID, primaryRoot.getTransformId());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRoot.getApplication().getInputId());
        assertEquals(TEST_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of("7", KV.of(new OffsetRange(0, 4), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    4.0)),
            inputCoder.decode(primaryRoot.getElement().newInput()));
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of(
                        "7",
                        KV.of(
                            new OffsetRange(4, 5),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2)))),
                    1.0)),
            inputCoder.decode(residualRoot.getApplication().getElement().newInput()));
        Instant expectedOutputWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2));
        assertEquals(
            ImmutableMap.of(
                "output",
                org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                    .setSeconds(expectedOutputWatermark.getMillis() / 1000)
                    .setNanos((int) (expectedOutputWatermark.getMillis() % 1000) * 1000000)
                    .build()),
            residualRoot.getApplication().getOutputWatermarksMap());
        // We expect 0 resume delay.
        assertEquals(
            residualRoot.getRequestedTimeDelay().getDefaultInstanceForType(),
            residualRoot.getRequestedTimeDelay());
        // We don't expect the outputs to goto the SDK initiated checkpointing listener.
        assertTrue(splitListener.getPrimaryRoots().isEmpty());
        assertTrue(splitListener.getResidualRoots().isEmpty());
        mainOutputValues.clear();
        executorService.shutdown();
      }

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      // Assert that state data did not change
      assertEquals(
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData).getData(),
          fakeClient.getData());
    }

    @Test
    public void testProcessElementForSizedElementAndRestrictionNoTryClaim() throws Exception {
      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection = p.apply(Create.of("unused"));
      PCollectionView<String> singletonSideInputView = valuePCollection.apply(View.asSingleton());
      WindowObservingTestSplittableDoFn doFn =
          new WindowObservingTestSplittableDoFn(singletonSideInputView);
      doFn.setAbortProcessing();
      valuePCollection.apply(
          TEST_TRANSFORM_ID, ParDo.of(doFn).withSideInputs(singletonSideInputView));

      RunnerApi.Pipeline pProto =
          ProtoOverrides.updateTransform(
              PTransformTranslation.PAR_DO_TRANSFORM_URN,
              PipelineTranslation.toProto(p, SdkComponents.create(p.getOptions()), true),
              SplittableParDoExpander.createSizedReplacement());
      String expandedTransformId =
          Iterables.find(
                  pProto.getComponents().getTransformsMap().entrySet(),
                  entry ->
                      entry
                              .getValue()
                              .getSpec()
                              .getUrn()
                              .equals(
                                  PTransformTranslation
                                      .SPLITTABLE_PROCESS_SIZED_ELEMENTS_AND_RESTRICTIONS_URN)
                          && entry.getValue().getUniqueName().contains(TEST_TRANSFORM_ID))
              .getKey();
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(expandedTransformId);
      String inputPCollectionId =
          pTransform.getInputsOrThrow(ParDoTranslation.getMainInputName(pTransform));
      RunnerApi.PCollection inputPCollection =
          pProto.getComponents().getPcollectionsOrThrow(inputPCollectionId);
      RehydratedComponents rehydratedComponents =
          RehydratedComponents.forComponents(pProto.getComponents());
      Coder<WindowedValue> inputCoder =
          WindowedValues.getFullCoder(
              CoderTranslation.fromProto(
                  pProto.getComponents().getCodersOrThrow(inputPCollection.getCoderId()),
                  rehydratedComponents,
                  TranslationContext.DEFAULT),
              (Coder)
                  CoderTranslation.fromProto(
                      pProto
                          .getComponents()
                          .getCodersOrThrow(
                              pProto
                                  .getComponents()
                                  .getWindowingStrategiesOrThrow(
                                      inputPCollection.getWindowingStrategyId())
                                  .getWindowCoderId()),
                      rehydratedComponents,
                      TranslationContext.DEFAULT));
      String outputPCollectionId = pTransform.getOutputsOrThrow("output");

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(
                  singletonSideInputView.getTagInternal().getId(), ByteString.EMPTY),
              asList("8"));

      FakeBeamFnStateClient fakeClient = new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData);

      BundleSplitListener.InMemory splitListener = BundleSplitListener.InMemory.create();

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .splitListener(splitListener)
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      assertThat(mainInput, instanceOf(HandlesSplits.class));

      {
        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        mainInput.accept(
            valueInGlobalWindow(
                KV.of(
                    KV.of("5", KV.of(new OffsetRange(5, 10), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    5.0)));
        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        // Since we set abort processing above, we expect the input restriction to be output with a
        // resume
        // delay.
        BundleApplication primaryRoot = Iterables.getOnlyElement(splitListener.getPrimaryRoots());
        DelayedBundleApplication residualRoot =
            Iterables.getOnlyElement(splitListener.getResidualRoots());
        assertEquals(ParDoTranslation.getMainInputName(pTransform), primaryRoot.getInputId());
        assertEquals(TEST_TRANSFORM_ID, primaryRoot.getTransformId());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRoot.getApplication().getInputId());
        assertEquals(TEST_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of("5", KV.of(new OffsetRange(5, 5), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    0.0)),
            inputCoder.decode(primaryRoot.getElement().newInput()));
        assertEquals(
            valueInGlobalWindow(
                KV.of(
                    KV.of("5", KV.of(new OffsetRange(5, 10), GlobalWindow.TIMESTAMP_MIN_VALUE)),
                    5.0)),
            inputCoder.decode(residualRoot.getApplication().getElement().newInput()));
        assertThat(residualRoot.getApplication().getOutputWatermarksMap(), anEmptyMap());
        assertEquals(
            org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Duration.newBuilder()
                .setSeconds(54)
                .setNanos(321000000)
                .build(),
            residualRoot.getRequestedTimeDelay());
        splitListener.clear();
      }
    }

    private static final MonitoringInfo WORK_COMPLETED_MI =
        MonitoringInfo.newBuilder()
            .setUrn(MonitoringInfoConstants.Urns.WORK_COMPLETED)
            .setType(MonitoringInfoConstants.TypeUrns.PROGRESS_TYPE)
            .putLabels(MonitoringInfoConstants.Labels.PTRANSFORM, TEST_TRANSFORM_ID)
            .build();

    private static final MonitoringInfo WORK_REMAINING_MI =
        MonitoringInfo.newBuilder()
            .setUrn(MonitoringInfoConstants.Urns.WORK_REMAINING)
            .setType(MonitoringInfoConstants.TypeUrns.PROGRESS_TYPE)
            .putLabels(MonitoringInfoConstants.Labels.PTRANSFORM, TEST_TRANSFORM_ID)
            .build();

    private static void assertNoReportedProgress(List<BundleProgressReporter> reporters) {
      Map<String, ByteString> monitoringData = new HashMap<>();
      for (BundleProgressReporter reporter : reporters) {
        reporter.updateIntermediateMonitoringData(monitoringData);
      }
      assertThat(monitoringData.entrySet(), empty());
    }

    private static void assertReportedProgressEquals(
        ShortIdMap shortIdMap,
        List<BundleProgressReporter> reporters,
        double expectedWorkCompleted,
        double expectedWorkRemaining)
        throws Exception {
      Map<String, ByteString> monitoringData = new HashMap<>();
      for (BundleProgressReporter reporter : reporters) {
        reporter.updateIntermediateMonitoringData(monitoringData);
      }
      String workCompletedShortId = shortIdMap.getOrCreateShortId(WORK_COMPLETED_MI);
      String workRemainingShortId = shortIdMap.getOrCreateShortId(WORK_REMAINING_MI);
      assertTrue(monitoringData.containsKey(workCompletedShortId));
      assertTrue(monitoringData.containsKey(workRemainingShortId));
      assertEquals(
          ByteString.copyFrom(
              CoderUtils.encodeToByteArray(
                  IterableCoder.of(DoubleCoder.of()),
                  Collections.singletonList(expectedWorkCompleted))),
          monitoringData.get(workCompletedShortId));

      assertEquals(
          ByteString.copyFrom(
              CoderUtils.encodeToByteArray(
                  IterableCoder.of(DoubleCoder.of()),
                  Collections.singletonList(expectedWorkRemaining))),
          monitoringData.get(workRemainingShortId));
    }

    @Test
    public void testProcessElementForWindowedSizedElementAndRestriction() throws Exception {
      Pipeline p = Pipeline.create();
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "beam_fn_api");
      // TODO(BEAM-10097): Remove experiment once all portable runners support this view type
      addExperiment(p.getOptions().as(ExperimentalOptions.class), "use_runner_v2");
      PCollection<String> valuePCollection = p.apply(Create.of("unused"));
      PCollectionView<String> singletonSideInputView = valuePCollection.apply(View.asSingleton());
      WindowObservingTestSplittableDoFn doFn =
          new WindowObservingTestSplittableDoFn(singletonSideInputView);

      valuePCollection
          .apply(Window.into(SlidingWindows.of(Duration.standardSeconds(1))))
          .apply(TEST_TRANSFORM_ID, ParDo.of(doFn).withSideInputs(singletonSideInputView));

      RunnerApi.Pipeline pProto =
          ProtoOverrides.updateTransform(
              PTransformTranslation.PAR_DO_TRANSFORM_URN,
              PipelineTranslation.toProto(p, SdkComponents.create(p.getOptions()), true),
              SplittableParDoExpander.createSizedReplacement());
      String expandedTransformId =
          Iterables.find(
                  pProto.getComponents().getTransformsMap().entrySet(),
                  entry ->
                      entry
                              .getValue()
                              .getSpec()
                              .getUrn()
                              .equals(
                                  PTransformTranslation
                                      .SPLITTABLE_PROCESS_SIZED_ELEMENTS_AND_RESTRICTIONS_URN)
                          && entry.getValue().getUniqueName().contains(TEST_TRANSFORM_ID))
              .getKey();
      RunnerApi.PTransform pTransform =
          pProto.getComponents().getTransformsOrThrow(expandedTransformId);
      String inputPCollectionId =
          pTransform.getInputsOrThrow(ParDoTranslation.getMainInputName(pTransform));
      RunnerApi.PCollection inputPCollection =
          pProto.getComponents().getPcollectionsOrThrow(inputPCollectionId);
      RehydratedComponents rehydratedComponents =
          RehydratedComponents.forComponents(pProto.getComponents());
      Coder<WindowedValue> inputCoder =
          WindowedValues.getFullCoder(
              CoderTranslation.fromProto(
                  pProto.getComponents().getCodersOrThrow(inputPCollection.getCoderId()),
                  rehydratedComponents,
                  TranslationContext.DEFAULT),
              (Coder)
                  CoderTranslation.fromProto(
                      pProto
                          .getComponents()
                          .getCodersOrThrow(
                              pProto
                                  .getComponents()
                                  .getWindowingStrategiesOrThrow(
                                      inputPCollection.getWindowingStrategyId())
                                  .getWindowCoderId()),
                      rehydratedComponents,
                      TranslationContext.DEFAULT));
      String outputPCollectionId = pTransform.getOutputsOrThrow("output");

      ImmutableMap<StateKey, List<String>> stateData =
          ImmutableMap.of(
              iterableSideInputKey(
                  singletonSideInputView.getTagInternal().getId(), ByteString.EMPTY),
              asList("8"));

      FakeBeamFnStateClient fakeClient = new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData);

      BundleSplitListener.InMemory splitListener = BundleSplitListener.InMemory.create();
      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .beamFnStateClient(fakeClient)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .build())
              .splitListener(splitListener)
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) mainOutputValues::add);

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      Iterables.getOnlyElement(context.getStartBundleFunctions()).run();
      mainOutputValues.clear();

      assertThat(
          context.getPCollectionConsumers().keySet(),
          containsInAnyOrder(inputPCollectionId, outputPCollectionId));

      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      assertThat(mainInput, instanceOf(HandlesSplits.class));

      BoundedWindow window1 = new IntervalWindow(new Instant(5), new Instant(10));
      BoundedWindow window2 = new IntervalWindow(new Instant(6), new Instant(11));
      {
        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        WindowedValue<?> firstValue =
            valueInWindows(
                KV.of(
                    KV.of(
                        "5",
                        KV.of(
                            new OffsetRange(5, 10),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    5.0),
                window1,
                window2);
        mainInput.accept(firstValue);
        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        // Since the side input upperBound is 8 we will process 5, 6, and 7 then checkpoint.
        // We expect that the watermark advances to MIN + 7 and that the primary represents [5, 8)
        // with the original watermark while the residual represents [8, 10) with the new MIN + 7
        // watermark.
        //
        // Since we were on the first window, we expect only a single primary root and two residual
        // roots (the split + the unprocessed window).
        BundleApplication primaryRoot = Iterables.getOnlyElement(splitListener.getPrimaryRoots());
        assertEquals(2, splitListener.getResidualRoots().size());
        DelayedBundleApplication residualRoot = splitListener.getResidualRoots().get(1);
        DelayedBundleApplication residualRootForUnprocessedWindows =
            splitListener.getResidualRoots().get(0);
        assertEquals(ParDoTranslation.getMainInputName(pTransform), primaryRoot.getInputId());
        assertEquals(TEST_TRANSFORM_ID, primaryRoot.getTransformId());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRoot.getApplication().getInputId());
        assertEquals(TEST_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
        Instant expectedOutputWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(7));
        Map<String, org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp>
            expectedOutputWatmermarkMap =
                ImmutableMap.of(
                    "output",
                    org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(expectedOutputWatermark.getMillis() / 1000)
                        .setNanos((int) (expectedOutputWatermark.getMillis() % 1000) * 1000000)
                        .build());
        Instant initialWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1));
        Map<String, org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp>
            expectedOutputWatmermarkMapForUnprocessedWindows =
                ImmutableMap.of(
                    "output",
                    org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(initialWatermark.getMillis() / 1000)
                        .setNanos((int) (initialWatermark.getMillis() % 1000) * 1000000)
                        .build());
        assertEquals(
            expectedOutputWatmermarkMap, residualRoot.getApplication().getOutputWatermarksMap());
        assertEquals(
            org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Duration.newBuilder()
                .setSeconds(54)
                .setNanos(321000000)
                .build(),
            residualRoot.getRequestedTimeDelay());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRootForUnprocessedWindows.getApplication().getInputId());
        assertEquals(
            TEST_TRANSFORM_ID, residualRootForUnprocessedWindows.getApplication().getTransformId());
        assertEquals(
            residualRootForUnprocessedWindows.getRequestedTimeDelay().getDefaultInstanceForType(),
            residualRootForUnprocessedWindows.getRequestedTimeDelay());
        assertEquals(
            expectedOutputWatmermarkMapForUnprocessedWindows,
            residualRootForUnprocessedWindows.getApplication().getOutputWatermarksMap());

        assertEquals(
            decode(inputCoder, primaryRoot.getElement()),
            WindowedValues.of(
                KV.of(
                    KV.of(
                        "5",
                        KV.of(
                            new OffsetRange(5, 8),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    3.0),
                firstValue.getTimestamp(),
                window1,
                firstValue.getPaneInfo()));
        assertEquals(
            decode(inputCoder, residualRoot.getApplication().getElement()),
            WindowedValues.of(
                KV.of(
                    KV.of(
                        "5",
                        KV.of(
                            new OffsetRange(8, 10),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(7)))),
                    2.0),
                firstValue.getTimestamp(),
                window1,
                firstValue.getPaneInfo()));
        assertEquals(
            decode(inputCoder, residualRootForUnprocessedWindows.getApplication().getElement()),
            WindowedValues.of(
                KV.of(
                    KV.of(
                        "5",
                        KV.of(
                            new OffsetRange(5, 10),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    5.0),
                firstValue.getTimestamp(),
                window2,
                firstValue.getPaneInfo()));
        splitListener.clear();

        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        WindowedValue<?> secondValue =
            valueInWindows(
                KV.of(
                    KV.of(
                        "2",
                        KV.of(
                            new OffsetRange(0, 2),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    2.0),
                window1,
                window2);
        mainInput.accept(secondValue);
        // Check that after processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());

        assertThat(
            mainOutputValues,
            contains(
                WindowedValues.of(
                    "5:5",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(5)),
                    window1,
                    firstValue.getPaneInfo()),
                WindowedValues.of(
                    "5:6",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(6)),
                    window1,
                    firstValue.getPaneInfo()),
                WindowedValues.of(
                    "5:7",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(7)),
                    window1,
                    firstValue.getPaneInfo()),
                WindowedValues.of(
                    "2:0",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(0)),
                    window1,
                    firstValue.getPaneInfo()),
                WindowedValues.of(
                    "2:1",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)),
                    window1,
                    firstValue.getPaneInfo()),
                WindowedValues.of(
                    "2:0",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(0)),
                    window2,
                    firstValue.getPaneInfo()),
                WindowedValues.of(
                    "2:1",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)),
                    window2,
                    firstValue.getPaneInfo())));
        assertTrue(splitListener.getPrimaryRoots().isEmpty());
        assertTrue(splitListener.getResidualRoots().isEmpty());
        mainOutputValues.clear();
      }

      {
        // Setup and launch the trySplit thread.
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<HandlesSplits.SplitResult> trySplitFuture =
            executorService.submit(
                () -> {
                  try {
                    doFn.waitForSplitElementToBeProcessed();
                    // Currently processing "3" out of range [0, 5) elements for the first window.
                    assertEquals(0.3, ((HandlesSplits) mainInput).getProgress(), 0.01);

                    // Check that during progressing of an element we report progress
                    assertReportedProgressEquals(
                        context.getShortIdMap(), context.getBundleProgressReporters(), 3.0, 7.0);

                    return ((HandlesSplits) mainInput).trySplit(0);
                  } finally {
                    doFn.trySplitPerformed();
                  }
                });

        // Check that before processing an element we don't report progress
        assertNoReportedProgress(context.getBundleProgressReporters());
        WindowedValue<?> splitValue =
            valueInWindows(
                KV.of(
                    KV.of(
                        "7",
                        KV.of(
                            new OffsetRange(0, 5),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    2.0),
                window1,
                window2);
        mainInput.accept(splitValue);
        HandlesSplits.SplitResult trySplitResult = trySplitFuture.get();

        // Check that after processing an element we don't report progress

        assertNoReportedProgress(context.getBundleProgressReporters());

        // Since the SPLIT_ELEMENT is 3 we will process 0, 1, 2, 3 then be split on the first
        // window.
        // We expect that the watermark advances to MIN + 2 since the manual watermark estimator
        // has yet to be invoked for the split element and that the primary represents [0, 4) with
        // the original watermark while the residual represents [4, 5) with the new MIN + 2
        // watermark.
        //
        // We expect to see none of the output for the second window.
        assertThat(
            mainOutputValues,
            contains(
                WindowedValues.of(
                    "7:0",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(0)),
                    window1,
                    splitValue.getPaneInfo()),
                WindowedValues.of(
                    "7:1",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)),
                    window1,
                    splitValue.getPaneInfo()),
                WindowedValues.of(
                    "7:2",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2)),
                    window1,
                    splitValue.getPaneInfo()),
                WindowedValues.of(
                    "7:3",
                    GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(3)),
                    window1,
                    splitValue.getPaneInfo())));

        BundleApplication primaryRoot = Iterables.getOnlyElement(trySplitResult.getPrimaryRoots());
        assertEquals(2, trySplitResult.getResidualRoots().size());
        DelayedBundleApplication residualRoot = trySplitResult.getResidualRoots().get(1);
        DelayedBundleApplication residualRootInUnprocessedWindows =
            trySplitResult.getResidualRoots().get(0);
        assertEquals(ParDoTranslation.getMainInputName(pTransform), primaryRoot.getInputId());
        assertEquals(TEST_TRANSFORM_ID, primaryRoot.getTransformId());
        assertEquals(
            ParDoTranslation.getMainInputName(pTransform),
            residualRoot.getApplication().getInputId());
        assertEquals(TEST_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
        assertEquals(
            TEST_TRANSFORM_ID, residualRootInUnprocessedWindows.getApplication().getTransformId());
        assertEquals(
            residualRootInUnprocessedWindows.getRequestedTimeDelay().getDefaultInstanceForType(),
            residualRootInUnprocessedWindows.getRequestedTimeDelay());
        Instant initialWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1));
        Instant expectedOutputWatermark = GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2));
        Map<String, org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp>
            expectedOutputWatermarkMapInUnprocessedResiduals =
                ImmutableMap.of(
                    "output",
                    org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(initialWatermark.getMillis() / 1000)
                        .setNanos((int) (initialWatermark.getMillis() % 1000) * 1000000)
                        .build());
        Map<String, org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp>
            expectedOutputWatermarkMap =
                ImmutableMap.of(
                    "output",
                    org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
                        .setSeconds(expectedOutputWatermark.getMillis() / 1000)
                        .setNanos((int) (expectedOutputWatermark.getMillis() % 1000) * 1000000)
                        .build());
        assertEquals(
            expectedOutputWatermarkMapInUnprocessedResiduals,
            residualRootInUnprocessedWindows.getApplication().getOutputWatermarksMap());
        assertEquals(
            valueInWindows(
                KV.of(
                    KV.of(
                        "7",
                        KV.of(
                            new OffsetRange(0, 4),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    4.0),
                window1),
            inputCoder.decode(primaryRoot.getElement().newInput()));
        assertEquals(
            valueInWindows(
                KV.of(
                    KV.of(
                        "7",
                        KV.of(
                            new OffsetRange(4, 5),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(2)))),
                    1.0),
                window1),
            inputCoder.decode(residualRoot.getApplication().getElement().newInput()));
        assertEquals(
            expectedOutputWatermarkMap, residualRoot.getApplication().getOutputWatermarksMap());
        assertEquals(
            WindowedValues.of(
                KV.of(
                    KV.of(
                        "7",
                        KV.of(
                            new OffsetRange(0, 5),
                            GlobalWindow.TIMESTAMP_MIN_VALUE.plus(Duration.millis(1)))),
                    5.0),
                splitValue.getTimestamp(),
                window2,
                splitValue.getPaneInfo()),
            inputCoder.decode(
                residualRootInUnprocessedWindows.getApplication().getElement().newInput()));

        // We expect 0 resume delay.
        assertEquals(
            residualRoot.getRequestedTimeDelay().getDefaultInstanceForType(),
            residualRoot.getRequestedTimeDelay());
        // We don't expect the outputs to goto the SDK initiated checkpointing listener.
        assertTrue(splitListener.getPrimaryRoots().isEmpty());
        assertTrue(splitListener.getResidualRoots().isEmpty());
        mainOutputValues.clear();
        executorService.shutdown();
      }

      Iterables.getOnlyElement(context.getFinishBundleFunctions()).run();
      assertThat(mainOutputValues, empty());

      Iterables.getOnlyElement(context.getTearDownFunctions()).run();
      assertThat(mainOutputValues, empty());

      // Assert that state data did not change
      assertEquals(
          new FakeBeamFnStateClient(StringUtf8Coder.of(), stateData).getData(),
          fakeClient.getData());
    }

    private static <T> T decode(Coder<T> coder, ByteString value) {
      try {
        return coder.decode(value.newInput());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }

    private static SplitResult createSplitResult(double fractionOfRemainder) {
      ByteStringOutputStream primaryBytes = new ByteStringOutputStream();
      ByteStringOutputStream residualBytes = new ByteStringOutputStream();
      try {
        DoubleCoder.of().encode(fractionOfRemainder, primaryBytes);
        DoubleCoder.of().encode(1 - fractionOfRemainder, residualBytes);
      } catch (Exception e) {
        // No-op.
      }
      return SplitResult.of(
          ImmutableList.of(
              BundleApplication.newBuilder()
                  .setElement(primaryBytes.toByteString())
                  .setInputId("mainInputId-process")
                  .setTransformId("processPTransfromId")
                  .build()),
          ImmutableList.of(
              DelayedBundleApplication.newBuilder()
                  .setApplication(
                      BundleApplication.newBuilder()
                          .setElement(residualBytes.toByteString())
                          .setInputId("mainInputId-process")
                          .setTransformId("processPTransfromId")
                          .build())
                  .build()));
    }

    private static class SplittableFnDataReceiver
        implements HandlesSplits, FnDataReceiver<WindowedValue> {
      SplittableFnDataReceiver(
          List<WindowedValue<KV<KV<String, OffsetRange>, Double>>> mainOutputValues) {
        this.mainOutputValues = mainOutputValues;
      }

      private final List<WindowedValue<KV<KV<String, OffsetRange>, Double>>> mainOutputValues;

      @Override
      public SplitResult trySplit(double fractionOfRemainder) {
        return createSplitResult(fractionOfRemainder);
      }

      @Override
      public double getProgress() {
        return 0.7;
      }

      @Override
      public void accept(WindowedValue input) throws Exception {
        mainOutputValues.add(input);
      }
    }

    /**
     * A {@link DoFn} that outputs elements with timestamp equal to the input timestamp minus the
     * input element.
     */
    private static class SkewingDoFn extends DoFn<String, String> {
      private final Duration allowedSkew;

      private SkewingDoFn(Duration allowedSkew) {
        this.allowedSkew = allowedSkew;
      }

      @ProcessElement
      public void processElement(ProcessContext context) {
        Duration duration = Duration.millis(Long.valueOf(context.element()));
        context.outputWithTimestamp(context.element(), context.timestamp().minus(duration));
      }

      @Override
      public Duration getAllowedTimestampSkew() {
        return allowedSkew;
      }
    }

    private static class OutputFnDataReceiver implements FnDataReceiver<WindowedValue> {
      OutputFnDataReceiver(List<WindowedValue<String>> mainOutputValues) {
        this.mainOutputValues = mainOutputValues;
      }

      private final List<WindowedValue<String>> mainOutputValues;

      @Override
      public void accept(WindowedValue input) throws Exception {
        mainOutputValues.add(input);
      }
    }

    private static final ContextKey<String> INLINE_OTEL_KEY = ContextKey.named("inline-otel-test");

    private static RunnerApi.PTransform findParDoProducing(
        RunnerApi.Pipeline pProto, String outputPCollectionId) {
      for (RunnerApi.PTransform t : pProto.getComponents().getTransformsMap().values()) {
        if (PTransformTranslation.PAR_DO_TRANSFORM_URN.equals(t.getSpec().getUrn())
            && t.getOutputsMap().containsValue(outputPCollectionId)) {
          return t;
        }
      }
      throw new AssertionError("No ParDo transform producing " + outputPCollectionId);
    }

    @Test
    public void testInlineableMapAndFilterFastPath() throws Exception {
      // Inline MAP: preserves metadata, activates element OTel context, wraps exceptions.
      Pipeline mapPipeline = Pipeline.create();
      PCollection<String> mapIn = mapPipeline.apply(Create.of("a"));
      PCollection<String> mapOut =
          mapIn.apply(
              TEST_TRANSFORM_ID,
              MapElements.into(TypeDescriptors.strings())
                  .via(
                      s -> {
                        if ("boom".equals(s)) {
                          throw new IllegalStateException("map failure");
                        }
                        return s + ":" + Context.current().get(INLINE_OTEL_KEY);
                      }));

      SdkComponents mapComponents = SdkComponents.create(mapPipeline.getOptions());
      RunnerApi.Pipeline mapProto = PipelineTranslation.toProto(mapPipeline, mapComponents);
      String mapInId = mapComponents.registerPCollection(mapIn);
      String mapOutId = mapComponents.registerPCollection(mapOut);
      PTransformRunnerFactoryTestContext mapCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(mapProto, mapOutId))
              .processBundleInstructionId("57")
              .components(mapProto.getComponents())
              .build();
      List<WindowedValue<String>> mapResults = new ArrayList<>();
      mapCtx.addPCollectionConsumer(
          mapOutId, (FnDataReceiver) new OutputFnDataReceiver(mapResults));

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(mapCtx);
      // Direct inline path bypasses FnApiDoFnRunner start/finish bundle registration.
      assertThat(mapCtx.getStartBundleFunctions(), empty());
      assertThat(mapCtx.getFinishBundleFunctions(), empty());

      Context outer = Context.current();
      Context elemOtel = Context.root().with(INLINE_OTEL_KEY, "trace-123");
      WindowedValue<String> inputElem =
          WindowedValues.of(
              "hi",
              new Instant(42L),
              GlobalWindow.INSTANCE,
              PaneInfo.NO_FIRING,
              "rec-1",
              99L,
              CausedByDrain.CAUSED_BY_DRAIN,
              elemOtel,
              ValueKind.INSERT);
      FnDataReceiver<WindowedValue<?>> mapConsumer = mapCtx.getPCollectionConsumer(mapInId);
      mapConsumer.accept(inputElem);
      assertEquals(outer, Context.current());
      assertThat(mapResults, hasSize(1));
      WindowedValue<String> mapped = mapResults.get(0);
      assertEquals("hi:trace-123", mapped.getValue());
      assertEquals(new Instant(42L), mapped.getTimestamp());
      assertEquals("rec-1", mapped.getRecordId());
      assertEquals(Long.valueOf(99L), mapped.getRecordOffset());
      assertEquals(CausedByDrain.CAUSED_BY_DRAIN, mapped.causedByDrain());
      assertEquals(elemOtel, mapped.getOpenTelemetryContext());

      UserCodeException mapEx =
          assertThrows(
              UserCodeException.class, () -> mapConsumer.accept(valueInGlobalWindow("boom")));
      assertThat(mapEx.getCause(), instanceOf(IllegalStateException.class));

      // Inline FILTER: keeps matching elements with metadata, drops non-matching, wraps throws.
      Pipeline filterPipeline = Pipeline.create();
      PCollection<String> filterIn = filterPipeline.apply(Create.of("a"));
      PCollection<String> filterOut =
          filterIn.apply(
              TEST_TRANSFORM_ID,
              Filter.by(
                  s -> {
                    if ("boom".equals(s)) {
                      throw new IllegalArgumentException("filter failure");
                    }
                    return "keep".equals(s)
                        && "trace-123".equals(Context.current().get(INLINE_OTEL_KEY));
                  }));

      SdkComponents filterComponents = SdkComponents.create(filterPipeline.getOptions());
      RunnerApi.Pipeline filterProto =
          PipelineTranslation.toProto(filterPipeline, filterComponents);
      String filterInId = filterComponents.registerPCollection(filterIn);
      String filterOutId = filterComponents.registerPCollection(filterOut);
      PTransformRunnerFactoryTestContext filterCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(filterProto, filterOutId))
              .processBundleInstructionId("58")
              .components(filterProto.getComponents())
              .build();
      List<WindowedValue<String>> filterResults = new ArrayList<>();
      filterCtx.addPCollectionConsumer(
          filterOutId, (FnDataReceiver) new OutputFnDataReceiver(filterResults));

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(filterCtx);
      assertThat(filterCtx.getStartBundleFunctions(), empty());
      assertThat(filterCtx.getFinishBundleFunctions(), empty());

      FnDataReceiver<WindowedValue<?>> filterConsumer =
          filterCtx.getPCollectionConsumer(filterInId);
      filterConsumer.accept(inputElem.withValue("drop"));
      filterConsumer.accept(inputElem.withValue("keep"));
      assertEquals(outer, Context.current());
      assertThat(filterResults, hasSize(1));
      assertEquals("keep", filterResults.get(0).getValue());
      assertEquals("rec-1", filterResults.get(0).getRecordId());
      assertEquals(elemOtel, filterResults.get(0).getOpenTelemetryContext());

      UserCodeException filterEx =
          assertThrows(
              UserCodeException.class, () -> filterConsumer.accept(valueInGlobalWindow("boom")));
      assertThat(filterEx.getCause(), instanceOf(IllegalArgumentException.class));

      // MapKeys and MapValues bypass Contextful and use the direct element fast path too.
      Pipeline kvPipeline = Pipeline.create();
      PCollection<KV<String, String>> kvIn = kvPipeline.apply(Create.of(KV.of("k", "v")));
      PCollection<KV<String, String>> mappedKeys =
          kvIn.apply("MapKeys", MapKeys.into(TypeDescriptors.strings()).via((String k) -> k + "!"))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
      PCollection<KV<String, String>> mappedVals =
          mappedKeys
              .apply(
                  "MapValues", MapValues.into(TypeDescriptors.strings()).via((String v) -> v + "?"))
              .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));
      SdkComponents kvComponents = SdkComponents.create(kvPipeline.getOptions());
      RunnerApi.Pipeline kvProto = PipelineTranslation.toProto(kvPipeline, kvComponents);
      String kvInId = kvComponents.registerPCollection(kvIn);
      String mappedKeysId = kvComponents.registerPCollection(mappedKeys);
      String mappedValsId = kvComponents.registerPCollection(mappedVals);

      PTransformRunnerFactoryTestContext mkCtx =
          PTransformRunnerFactoryTestContext.builder(
                  "MapKeys", findParDoProducing(kvProto, mappedKeysId))
              .processBundleInstructionId("61")
              .components(kvProto.getComponents())
              .build();
      List<WindowedValue<KV<String, String>>> mkResults = new ArrayList<>();
      mkCtx.addPCollectionConsumer(
          mappedKeysId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<KV<String, String>>>) mkResults::add);
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(mkCtx);
      assertThat(mkCtx.getStartBundleFunctions(), empty());
      assertThat(mkCtx.getFinishBundleFunctions(), empty());
      mkCtx.getPCollectionConsumer(kvInId).accept(valueInGlobalWindow(KV.of("a", "b")));
      assertEquals(KV.of("a!", "b"), Iterables.getOnlyElement(mkResults).getValue());

      PTransformRunnerFactoryTestContext mvCtx =
          PTransformRunnerFactoryTestContext.builder(
                  "MapValues", findParDoProducing(kvProto, mappedValsId))
              .processBundleInstructionId("62")
              .components(kvProto.getComponents())
              .build();
      List<WindowedValue<KV<String, String>>> mvResults = new ArrayList<>();
      mvCtx.addPCollectionConsumer(
          mappedValsId,
          (FnDataReceiver) (FnDataReceiver<WindowedValue<KV<String, String>>>) mvResults::add);
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(mvCtx);
      assertThat(mvCtx.getStartBundleFunctions(), empty());
      assertThat(mvCtx.getFinishBundleFunctions(), empty());
      mvCtx.getPCollectionConsumer(mappedKeysId).accept(valueInGlobalWindow(KV.of("a!", "b")));
      assertEquals(KV.of("a!", "b?"), Iterables.getOnlyElement(mvResults).getValue());
    }

    @Test
    public void testInlineableFunctionSkipsSchemaCoderAndSideOnlyOutput() throws Exception {
      // SchemaCoder output must fall back to full FnApiDoFnRunner.
      Schema schema = Schema.builder().addStringField("f").build();
      Pipeline schemaPipeline = Pipeline.create();
      PCollection<String> schemaIn = schemaPipeline.apply(Create.of("x"));
      PCollection<Row> schemaOut =
          schemaIn
              .apply(
                  TEST_TRANSFORM_ID,
                  MapElements.into(TypeDescriptors.rows())
                      .via(s -> Row.withSchema(schema).addValue(s).build()))
              .setRowSchema(schema);

      SdkComponents schemaComponents = SdkComponents.create(schemaPipeline.getOptions());
      RunnerApi.Pipeline schemaProto =
          PipelineTranslation.toProto(schemaPipeline, schemaComponents);
      String schemaOutId = schemaComponents.registerPCollection(schemaOut);
      PTransformRunnerFactoryTestContext schemaCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(schemaProto, schemaOutId))
              .processBundleInstructionId("59")
              .components(schemaProto.getComponents())
              .build();
      schemaCtx.addPCollectionConsumer(
          schemaOutId, (FnDataReceiver) new OutputFnDataReceiver(new ArrayList<>()));
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(schemaCtx);
      assertThat(schemaCtx.getFinishBundleFunctions(), hasSize(1));

      // Single output wired only to a non-main tag must fall back without NPE.
      Pipeline sidePipeline = Pipeline.create();
      PCollection<String> sideIn = sidePipeline.apply(Create.of("x"));
      PCollection<String> sideOut =
          sideIn.apply(TEST_TRANSFORM_ID, MapElements.into(TypeDescriptors.strings()).via(s -> s));
      SdkComponents sideComponents = SdkComponents.create(sidePipeline.getOptions());
      RunnerApi.Pipeline sideProto = PipelineTranslation.toProto(sidePipeline, sideComponents);
      String sideOutId = sideComponents.registerPCollection(sideOut);
      RunnerApi.PTransform sideOnlyTransform =
          findParDoProducing(sideProto, sideOutId).toBuilder()
              .clearOutputs()
              .putOutputs("side", sideOutId)
              .build();
      PTransformRunnerFactoryTestContext sideCtx =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, sideOnlyTransform)
              .processBundleInstructionId("60")
              .components(sideProto.getComponents())
              .build();
      sideCtx.addPCollectionConsumer(
          sideOutId, (FnDataReceiver) new OutputFnDataReceiver(new ArrayList<>()));
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(sideCtx);
      assertThat(sideCtx.getFinishBundleFunctions(), hasSize(1));
    }

    private static final Context CHILD_OTEL = Context.root().with(INLINE_OTEL_KEY, "child-trace");
    private static final ThreadLocal<@Nullable Scope> LEAKED_OTEL_SCOPE = new ThreadLocal<>();

    @SuppressWarnings("MustBeClosedChecker")
    private static Scope openScopeUnchecked(Context context) {
      return context.makeCurrent();
    }

    private static void closeLeakedOtelScope() {
      Scope scope = LEAKED_OTEL_SCOPE.get();
      if (scope != null) {
        LEAKED_OTEL_SCOPE.remove();
        scope.close();
      }
    }

    private static final class EmptyWindowedValue<T> implements WindowedValue<T> {
      private final WindowedValue<T> delegate;

      EmptyWindowedValue(WindowedValue<T> delegate) {
        this.delegate = delegate;
      }

      @Override
      public T getValue() {
        return delegate.getValue();
      }

      @Override
      public Instant getTimestamp() {
        return delegate.getTimestamp();
      }

      @Override
      public Collection<? extends BoundedWindow> getWindows() {
        return Collections.emptyList();
      }

      @Override
      public PaneInfo getPaneInfo() {
        return delegate.getPaneInfo();
      }

      @Override
      public @Nullable String getRecordId() {
        return delegate.getRecordId();
      }

      @Override
      public @Nullable Context getOpenTelemetryContext() {
        return delegate.getOpenTelemetryContext();
      }

      @Override
      public @Nullable Long getRecordOffset() {
        return delegate.getRecordOffset();
      }

      @Override
      public CausedByDrain causedByDrain() {
        return delegate.causedByDrain();
      }

      @Override
      public ValueKind getValueKind() {
        return delegate.getValueKind();
      }

      @Override
      public Iterable<? extends WindowedValue<T>> explodeWindows() {
        return Collections.emptyList();
      }

      @Override
      public <OtherT> WindowedValue<OtherT> withValue(OtherT value) {
        return new EmptyWindowedValue<>(delegate.withValue(value));
      }
    }

    private static class ContextChangingDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        Context next = "to-root".equals(elem.getValue()) ? Context.root() : CHILD_OTEL;
        LEAKED_OTEL_SCOPE.set(openScopeUnchecked(next));
        return elem.withValue(elem.getValue() + ":ok");
      }
    }

    private static class OomDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        throw new OutOfMemoryError("direct-oom");
      }
    }

    private static class StartBundleDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @StartBundle
      public void startBundle() {}

      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        return elem;
      }
    }

    private static class SetupDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @Setup
      public void setup() {}

      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        return elem;
      }
    }

    private static class FinishBundleDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @FinishBundle
      public void finishBundle() {}

      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        return elem;
      }
    }

    private static class TeardownDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @Teardown
      public void teardown() {}

      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        return elem;
      }
    }

    private static class WindowObservingDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @ProcessElement
      public void processElement(
          @Element String elem, BoundedWindow window, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        return elem;
      }
    }

    private static class IdentityDirectDoFn extends DoFn<String, String>
        implements DirectWindowedElementFn<String, String> {
      @ProcessElement
      public void processElement(@Element String elem, OutputReceiver<String> out) {
        out.output(elem);
      }

      @Override
      public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
        return elem;
      }
    }

    private static PTransformRunnerFactoryTestContext registerStringDoFn(
        DoFn<String, String> doFn,
        String instructionId,
        List<WindowedValue<String>> results,
        String[] inOutIds)
        throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<String> in = p.apply(Create.of("a"));
      PCollection<String> out =
          in.apply(TEST_TRANSFORM_ID, ParDo.of(doFn)).setCoder(StringUtf8Coder.of());
      SdkComponents components = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline proto = PipelineTranslation.toProto(p, components);
      inOutIds[0] = components.registerPCollection(in);
      inOutIds[1] = components.registerPCollection(out);
      PTransformRunnerFactoryTestContext ctx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(proto, inOutIds[1]))
              .processBundleInstructionId(instructionId)
              .components(proto.getComponents())
              .build();
      ctx.addPCollectionConsumer(
          inOutIds[1], (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) results::add);
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(ctx);
      return ctx;
    }

    @Test
    @SuppressWarnings("nullness")
    public void testDirectElementNullValueAndOtelSemantics() throws Exception {
      // Null user-value emission delivers a non-null WindowedValue with null value (unlike drop).
      Pipeline nullPipeline = Pipeline.create();
      PCollection<String> nullIn = nullPipeline.apply(Create.of("a"));
      PCollection<String> nullOut =
          nullIn.apply(
              TEST_TRANSFORM_ID, MapElements.into(TypeDescriptors.strings()).via(s -> null));
      SdkComponents nullComponents = SdkComponents.create(nullPipeline.getOptions());
      RunnerApi.Pipeline nullProto = PipelineTranslation.toProto(nullPipeline, nullComponents);
      String nullInId = nullComponents.registerPCollection(nullIn);
      String nullOutId = nullComponents.registerPCollection(nullOut);
      PTransformRunnerFactoryTestContext nullCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(nullProto, nullOutId))
              .processBundleInstructionId("63")
              .components(nullProto.getComponents())
              .build();
      List<WindowedValue<String>> nullResults = new ArrayList<>();
      nullCtx.addPCollectionConsumer(
          nullOutId, (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) nullResults::add);
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(nullCtx);
      assertThat(nullCtx.getStartBundleFunctions(), empty());
      assertThat(nullCtx.getFinishBundleFunctions(), empty());
      nullCtx
          .getPCollectionConsumer(nullInId)
          .accept(timestampedValueInGlobalWindow("x", new Instant(42L)));
      assertThat(nullResults, hasSize(1));
      assertNull(nullResults.get(0).getValue());
      assertEquals(new Instant(42L), nullResults.get(0).getTimestamp());

      // Untraced element (null OTel context) must isolate against non-root ambient context.
      Pipeline isoPipeline = Pipeline.create();
      PCollection<String> isoIn = isoPipeline.apply(Create.of("a"));
      PCollection<String> isoOut =
          isoIn.apply(
              TEST_TRANSFORM_ID,
              MapElements.into(TypeDescriptors.strings())
                  .via(s -> String.valueOf(Context.current().get(INLINE_OTEL_KEY))));
      SdkComponents isoComponents = SdkComponents.create(isoPipeline.getOptions());
      RunnerApi.Pipeline isoProto = PipelineTranslation.toProto(isoPipeline, isoComponents);
      String isoInId = isoComponents.registerPCollection(isoIn);
      String isoOutId = isoComponents.registerPCollection(isoOut);
      PTransformRunnerFactoryTestContext isoCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(isoProto, isoOutId))
              .processBundleInstructionId("64")
              .components(isoProto.getComponents())
              .build();
      List<WindowedValue<String>> isoResults = new ArrayList<>();
      isoCtx.addPCollectionConsumer(
          isoOutId, (FnDataReceiver) (FnDataReceiver<WindowedValue<String>>) isoResults::add);
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(isoCtx);
      Context ambient = Context.root().with(INLINE_OTEL_KEY, "ambient-trace");
      try (Scope ignored = ambient.makeCurrent()) {
        isoCtx.getPCollectionConsumer(isoInId).accept(valueInGlobalWindow("u"));
        assertEquals(ambient, Context.current());
      }
      assertThat(isoResults, hasSize(1));
      assertEquals("null", isoResults.get(0).getValue());
      assertNull(isoResults.get(0).getOpenTelemetryContext());

      // Changed OTel context propagates to output (including reset to root and empty windows).
      List<WindowedValue<String>> otelResults = new ArrayList<>();
      String[] otelIds = new String[2];
      PTransformRunnerFactoryTestContext otelCtx =
          registerStringDoFn(new ContextChangingDirectDoFn(), "65", otelResults, otelIds);
      assertThat(otelCtx.getFinishBundleFunctions(), empty());
      FnDataReceiver<WindowedValue<?>> otelConsumer = otelCtx.getPCollectionConsumer(otelIds[0]);
      try {
        otelConsumer.accept(valueInGlobalWindow("a"));
      } finally {
        closeLeakedOtelScope();
      }
      assertEquals("a:ok", otelResults.get(0).getValue());
      assertEquals(CHILD_OTEL, otelResults.get(0).getOpenTelemetryContext());

      Context initialOtel = Context.root().with(INLINE_OTEL_KEY, "initial-trace");
      WindowedValue<String> tracedElem =
          WindowedValues.of(
              "to-root",
              Instant.EPOCH,
              GlobalWindow.INSTANCE,
              PaneInfo.NO_FIRING,
              null,
              null,
              CausedByDrain.NORMAL,
              initialOtel,
              ValueKind.INSERT);
      try (Scope ignored = initialOtel.makeCurrent()) {
        try {
          otelConsumer.accept(tracedElem);
        } finally {
          closeLeakedOtelScope();
        }
      }
      assertEquals("to-root:ok", otelResults.get(1).getValue());
      assertNull(otelResults.get(1).getOpenTelemetryContext());

      try {
        otelConsumer.accept(new EmptyWindowedValue<>(valueInGlobalWindow("empty")));
      } finally {
        closeLeakedOtelScope();
      }
      assertThat(otelResults, hasSize(3));
      assertEquals("empty:ok", otelResults.get(2).getValue());
      assertThat(otelResults.get(2).getWindows(), empty());
    }

    @Test
    public void testDirectElementExceptionSemanticsAndMalformedPayload() throws Exception {
      // OutOfMemoryError from user code propagates unwrapped.
      String[] oomIds = new String[2];
      PTransformRunnerFactoryTestContext oomCtx =
          registerStringDoFn(new OomDirectDoFn(), "66", new ArrayList<>(), oomIds);
      assertThat(oomCtx.getFinishBundleFunctions(), empty());
      FnDataReceiver<WindowedValue<?>> oomConsumer = oomCtx.getPCollectionConsumer(oomIds[0]);
      OutOfMemoryError oom =
          assertThrows(
              OutOfMemoryError.class, () -> oomConsumer.accept(valueInGlobalWindow("boom")));
      assertEquals("direct-oom", oom.getMessage());

      // Downstream IOException is not wrapped in UserCodeException.
      Pipeline ioPipeline = Pipeline.create();
      PCollection<String> ioIn = ioPipeline.apply(Create.of("a"));
      PCollection<String> ioOut =
          ioIn.apply(TEST_TRANSFORM_ID, MapElements.into(TypeDescriptors.strings()).via(s -> s));
      SdkComponents ioComponents = SdkComponents.create(ioPipeline.getOptions());
      RunnerApi.Pipeline ioProto = PipelineTranslation.toProto(ioPipeline, ioComponents);
      String ioInId = ioComponents.registerPCollection(ioIn);
      String ioOutId = ioComponents.registerPCollection(ioOut);
      PTransformRunnerFactoryTestContext ioCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(ioProto, ioOutId))
              .processBundleInstructionId("67")
              .components(ioProto.getComponents())
              .build();
      IOException downstreamFailure = new IOException("downstream boom");
      ioCtx.addPCollectionConsumer(
          ioOutId,
          (FnDataReceiver)
              (FnDataReceiver<WindowedValue<String>>)
                  elem -> {
                    throw downstreamFailure;
                  });
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(ioCtx);
      assertThat(ioCtx.getFinishBundleFunctions(), empty());
      FnDataReceiver<WindowedValue<?>> ioConsumer = ioCtx.getPCollectionConsumer(ioInId);
      IOException thrown =
          assertThrows(IOException.class, () -> ioConsumer.accept(valueInGlobalWindow("x")));
      assertSame(downstreamFailure, thrown);

      // Malformed ParDoPayload delegates to the default Factory/FnApiStateAccessor path.
      RunnerApi.PTransform malformed =
          findParDoProducing(ioProto, ioOutId).toBuilder()
              .setSpec(
                  RunnerApi.FunctionSpec.newBuilder()
                      .setUrn(PTransformTranslation.PAR_DO_TRANSFORM_URN)
                      .setPayload(ByteString.copyFromUtf8("not-a-valid-proto")))
              .build();
      PTransformRunnerFactoryTestContext malformedCtx =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, malformed)
              .processBundleInstructionId("68")
              .components(ioProto.getComponents())
              .build();
      malformedCtx.addPCollectionConsumer(
          ioOutId, (FnDataReceiver) new OutputFnDataReceiver(new ArrayList<>()));
      assertThrows(
          InvalidProtocolBufferException.class,
          () -> new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(malformedCtx));
    }

    @Test
    public void testDirectElementFallsBackForLifecycleWindowSideInputAndMultiOutput()
        throws Exception {
      String[] ids = new String[2];
      assertThat(
          registerStringDoFn(new StartBundleDirectDoFn(), "69", new ArrayList<>(), ids)
              .getFinishBundleFunctions(),
          hasSize(1));
      assertThat(
          registerStringDoFn(new SetupDirectDoFn(), "70", new ArrayList<>(), ids)
              .getFinishBundleFunctions(),
          hasSize(1));
      assertThat(
          registerStringDoFn(new FinishBundleDirectDoFn(), "71", new ArrayList<>(), ids)
              .getFinishBundleFunctions(),
          hasSize(1));
      assertThat(
          registerStringDoFn(new TeardownDirectDoFn(), "72", new ArrayList<>(), ids)
              .getFinishBundleFunctions(),
          hasSize(1));
      assertThat(
          registerStringDoFn(new WindowObservingDirectDoFn(), "73", new ArrayList<>(), ids)
              .getFinishBundleFunctions(),
          hasSize(1));

      // Side input (also inputsCount != 1) falls back.
      Pipeline sidePipeline = Pipeline.create();
      PCollectionView<String> view =
          sidePipeline.apply("Side", Create.of("s")).apply(View.asSingleton());
      PCollection<String> sideIn = sidePipeline.apply("Main", Create.of("a"));
      PCollection<String> sideOut =
          sideIn.apply(TEST_TRANSFORM_ID, ParDo.of(new IdentityDirectDoFn()).withSideInputs(view));
      SdkComponents sideComponents = SdkComponents.create(sidePipeline.getOptions());
      RunnerApi.Pipeline sideProto = PipelineTranslation.toProto(sidePipeline, sideComponents);
      String sideOutId = sideComponents.registerPCollection(sideOut);
      PTransformRunnerFactoryTestContext sideCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(sideProto, sideOutId))
              .processBundleInstructionId("74")
              .components(sideProto.getComponents())
              .build();
      sideCtx.addPCollectionConsumer(
          sideOutId, (FnDataReceiver) new OutputFnDataReceiver(new ArrayList<>()));
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(sideCtx);
      assertThat(sideCtx.getFinishBundleFunctions(), hasSize(1));

      // Multiple outputs (outputsCount != 1) falls back.
      TupleTag<String> mainTag = new TupleTag<String>("main") {};
      TupleTag<String> extraTag = new TupleTag<String>("extra") {};
      Pipeline multiPipeline = Pipeline.create();
      PCollection<String> multiIn = multiPipeline.apply(Create.of("a"));
      PCollectionTuple multiOut =
          multiIn.apply(
              TEST_TRANSFORM_ID,
              ParDo.of(new IdentityDirectDoFn())
                  .withOutputTags(mainTag, TupleTagList.of(extraTag)));
      multiOut.get(mainTag).setCoder(StringUtf8Coder.of());
      multiOut.get(extraTag).setCoder(StringUtf8Coder.of());
      SdkComponents multiComponents = SdkComponents.create(multiPipeline.getOptions());
      RunnerApi.Pipeline multiProto = PipelineTranslation.toProto(multiPipeline, multiComponents);
      String mainOutId = multiComponents.registerPCollection(multiOut.get(mainTag));
      String extraOutId = multiComponents.registerPCollection(multiOut.get(extraTag));
      PTransformRunnerFactoryTestContext multiCtx =
          PTransformRunnerFactoryTestContext.builder(
                  TEST_TRANSFORM_ID, findParDoProducing(multiProto, mainOutId))
              .processBundleInstructionId("75")
              .components(multiProto.getComponents())
              .build();
      multiCtx.addPCollectionConsumer(
          mainOutId, (FnDataReceiver) new OutputFnDataReceiver(new ArrayList<>()));
      multiCtx.addPCollectionConsumer(
          extraOutId, (FnDataReceiver) new OutputFnDataReceiver(new ArrayList<>()));
      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(multiCtx);
      assertThat(multiCtx.getFinishBundleFunctions(), hasSize(1));
    }

    @Test
    public void testDoFnSkewNotAllowed() throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<String> valuePCollection = p.apply(Create.of("0", "1"));
      PCollection<String> outputPCollection =
          valuePCollection.apply(TEST_TRANSFORM_ID, ParDo.of(new SkewingDoFn(Duration.ZERO)));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId = sdkComponents.registerPCollection(outputPCollection);
      RunnerApi.PTransform pTransform =
          pProto
              .getComponents()
              .getTransformsOrThrow(
                  pProto
                      .getComponents()
                      .getTransformsOrThrow(TEST_TRANSFORM_ID)
                      .getSubtransforms(0));

      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      context.addPCollectionConsumer(
          outputPCollectionId, (FnDataReceiver) new OutputFnDataReceiver(mainOutputValues));

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      mainOutputValues.clear();
      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(valueInGlobalWindow("0"));

      String message =
          assertThrows(
                  UserCodeException.class,
                  () -> {
                    mainInput.accept(timestampedValueInGlobalWindow("1", new Instant(0L)));
                  })
              .getMessage();

      assertThat(
          message,
          allOf(
              containsString(
                  String.format("timestamp %s", new Instant(0).minus(Duration.millis(1L)))),
              containsString(
                  String.format(
                      "allowed skew (%s)",
                      PeriodFormat.getDefault().print(Duration.ZERO.toPeriod())))));
    }

    @Test
    public void testDoFnSkewAllowed() throws Exception {
      Pipeline p = Pipeline.create();
      PCollection<String> valuePCollection = p.apply(Create.of("0", "3"));
      PCollection<String> outputPCollection =
          valuePCollection.apply(TEST_TRANSFORM_ID, ParDo.of(new SkewingDoFn(Duration.millis(5L))));

      SdkComponents sdkComponents = SdkComponents.create(p.getOptions());
      RunnerApi.Pipeline pProto = PipelineTranslation.toProto(p, sdkComponents);
      String inputPCollectionId = sdkComponents.registerPCollection(valuePCollection);
      String outputPCollectionId = sdkComponents.registerPCollection(outputPCollection);
      RunnerApi.PTransform pTransform =
          pProto
              .getComponents()
              .getTransformsOrThrow(
                  pProto
                      .getComponents()
                      .getTransformsOrThrow(TEST_TRANSFORM_ID)
                      .getSubtransforms(0));

      List<WindowedValue<String>> mainOutputValues = new ArrayList<>();
      PTransformRunnerFactoryTestContext context =
          PTransformRunnerFactoryTestContext.builder(TEST_TRANSFORM_ID, pTransform)
              .processBundleInstructionId("57")
              .components(
                  RunnerApi.Components.newBuilder()
                      .putAllCoders(pProto.getComponents().getCodersMap())
                      .putAllEnvironments(Collections.emptyMap())
                      .putAllWindowingStrategies(pProto.getComponents().getWindowingStrategiesMap())
                      .putAllPcollections(pProto.getComponentsOrBuilder().getPcollectionsMap())
                      .build())
              .build();
      context.addPCollectionConsumer(
          outputPCollectionId, (FnDataReceiver) new OutputFnDataReceiver(mainOutputValues));

      new FnApiDoFnRunner.Factory<>().addRunnerForPTransform(context);

      mainOutputValues.clear();

      FnDataReceiver<WindowedValue<?>> mainInput =
          context.getPCollectionConsumer(inputPCollectionId);
      mainInput.accept(valueInGlobalWindow("0"));
      mainInput.accept(timestampedValueInGlobalWindow("3", new Instant(0L)));
    }
  }

  @RunWith(JUnit4.class)
  public static class SplitTest {
    @Rule public final ExpectedException expected = ExpectedException.none();
    private IntervalWindow window1;
    private IntervalWindow window2;
    private IntervalWindow window3;
    private WindowedValue<String> currentElement;
    private OffsetRange currentRestriction;
    private Instant currentWatermarkEstimatorState;
    private Instant initialWatermark;
    KV<Instant, Instant> watermarkAndState;

    private static final String PROCESS_TRANSFORM_ID = "processPTransformId";
    private static final String TRUNCATE_TRANSFORM_ID = "truncatePTransformId";
    private static final String PROCESS_INPUT_ID = "processInputId";
    private static final String TRUNCATE_INPUT_ID = "truncateInputId";
    private static final String PROCESS_OUTPUT_ID = "processOutputId";

    private KV<WindowedValue, WindowedValue> createSplitInWindow(
        OffsetRange primaryRestriction, OffsetRange residualRestriction, BoundedWindow window) {
      return KV.of(
          WindowedValues.of(
              KV.of(
                  currentElement.getValue(),
                  KV.of(primaryRestriction, currentWatermarkEstimatorState)),
              currentElement.getTimestamp(),
              window,
              currentElement.getPaneInfo()),
          WindowedValues.of(
              KV.of(
                  currentElement.getValue(),
                  KV.of(residualRestriction, watermarkAndState.getValue())),
              currentElement.getTimestamp(),
              window,
              currentElement.getPaneInfo()));
    }

    private KV<WindowedValue, WindowedValue> createSplitAcrossWindows(
        List<BoundedWindow> primaryWindows, List<BoundedWindow> residualWindows) {
      return KV.of(
          primaryWindows.isEmpty()
              ? null
              : WindowedValues.of(
                  KV.of(
                      currentElement.getValue(),
                      KV.of(currentRestriction, currentWatermarkEstimatorState)),
                  currentElement.getTimestamp(),
                  primaryWindows,
                  currentElement.getPaneInfo()),
          residualWindows.isEmpty()
              ? null
              : WindowedValues.of(
                  KV.of(
                      currentElement.getValue(),
                      KV.of(currentRestriction, currentWatermarkEstimatorState)),
                  currentElement.getTimestamp(),
                  residualWindows,
                  currentElement.getPaneInfo()));
    }

    private KV<WindowedValue, WindowedValue> createSplitWithSizeInWindow(
        OffsetRange primaryRestriction, OffsetRange residualRestriction, BoundedWindow window) {
      return KV.of(
          WindowedValues.of(
              KV.of(
                  KV.of(
                      currentElement.getValue(),
                      KV.of(primaryRestriction, currentWatermarkEstimatorState)),
                  (double) (primaryRestriction.getTo() - primaryRestriction.getFrom())),
              currentElement.getTimestamp(),
              window,
              currentElement.getPaneInfo()),
          WindowedValues.of(
              KV.of(
                  KV.of(
                      currentElement.getValue(),
                      KV.of(residualRestriction, watermarkAndState.getValue())),
                  (double) (residualRestriction.getTo() - residualRestriction.getFrom())),
              currentElement.getTimestamp(),
              window,
              currentElement.getPaneInfo()));
    }

    private KV<WindowedValue, WindowedValue> createSplitWithSizeAcrossWindows(
        List<BoundedWindow> primaryWindows, List<BoundedWindow> residualWindows) {
      return KV.of(
          primaryWindows.isEmpty()
              ? null
              : WindowedValues.of(
                  KV.of(
                      KV.of(
                          currentElement.getValue(),
                          KV.of(currentRestriction, currentWatermarkEstimatorState)),
                      (double) (currentRestriction.getTo() - currentRestriction.getFrom())),
                  currentElement.getTimestamp(),
                  primaryWindows,
                  currentElement.getPaneInfo()),
          residualWindows.isEmpty()
              ? null
              : WindowedValues.of(
                  KV.of(
                      KV.of(
                          currentElement.getValue(),
                          KV.of(currentRestriction, currentWatermarkEstimatorState)),
                      (double) (currentRestriction.getTo() - currentRestriction.getFrom())),
                  currentElement.getTimestamp(),
                  residualWindows,
                  currentElement.getPaneInfo()));
    }

    @Before
    public void setUp() {
      window1 = new IntervalWindow(Instant.ofEpochMilli(0), Instant.ofEpochMilli(10));
      window2 = new IntervalWindow(Instant.ofEpochMilli(10), Instant.ofEpochMilli(20));
      window3 = new IntervalWindow(Instant.ofEpochMilli(20), Instant.ofEpochMilli(30));
      currentElement =
          WindowedValues.of(
              "a",
              Instant.ofEpochMilli(57),
              ImmutableList.of(window1, window2, window3),
              PaneInfo.NO_FIRING);
      currentRestriction = new OffsetRange(0L, 100L);
      currentWatermarkEstimatorState = Instant.ofEpochMilli(21);
      initialWatermark = Instant.ofEpochMilli(25);
      watermarkAndState = KV.of(Instant.ofEpochMilli(42), Instant.ofEpochMilli(42));
    }

    @Test
    public void testComputeSplitForProcessWithNullTrackerAndSplitDelegate() throws Exception {
      expected.expect(IllegalArgumentException.class);
      FnApiDoFnRunner.computeSplitForProcess(
          currentElement,
          currentRestriction,
          window1,
          ImmutableList.copyOf(currentElement.getWindows()),
          currentWatermarkEstimatorState,
          0.0,
          null,
          null,
          null,
          0,
          3);
    }

    @Test
    public void testComputeSplitForProcessWithNotNullTrackerAndDelegate() throws Exception {
      expected.expect(IllegalArgumentException.class);
      FnApiDoFnRunner.computeSplitForProcess(
          currentElement,
          currentRestriction,
          window1,
          ImmutableList.copyOf(currentElement.getWindows()),
          currentWatermarkEstimatorState,
          0.0,
          new OffsetRangeTracker(currentRestriction),
          createSplitDelegate(0.3, 0.0, null),
          null,
          0,
          3);
    }

    @Test
    public void testComputeSplitForProcessWithInvalidWatermarkAndState() throws Exception {
      expected.expect(NullPointerException.class);
      FnApiDoFnRunner.computeSplitForProcess(
          currentElement,
          currentRestriction,
          window1,
          ImmutableList.copyOf(currentElement.getWindows()),
          currentWatermarkEstimatorState,
          0.0,
          new OffsetRangeTracker(currentRestriction),
          null,
          null,
          0,
          3);
    }

    @Test
    public void testTrySplitForProcessCheckpointOnFirstWindow() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.<Instant>computeSplitForProcess(
              currentElement,
              currentRestriction,
              window1,
              windows,
              currentWatermarkEstimatorState,
              0.0,
              tracker,
              null,
              watermarkAndState,
              0,
              3);
      assertEquals(1, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedElementSplit =
          createSplitInWindow(new OffsetRange(0, 31), new OffsetRange(31, 100), window1);
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(), ImmutableList.of(window2, window3));
      assertEquals(expectedElementSplit.getKey(), result.getWindowSplit().getPrimarySplitRoot());
      assertEquals(expectedElementSplit.getValue(), result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessCheckpointOnFirstWindowAfterOneSplit() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.<Instant>computeSplitForProcess(
              currentElement,
              currentRestriction,
              window1,
              windows,
              currentWatermarkEstimatorState,
              0.0,
              tracker,
              null,
              watermarkAndState,
              0,
              2);
      assertEquals(1, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedElementSplit =
          createSplitInWindow(new OffsetRange(0, 31), new OffsetRange(31, 100), window1);
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(), ImmutableList.of(window2));
      assertEquals(expectedElementSplit.getKey(), result.getWindowSplit().getPrimarySplitRoot());
      assertEquals(expectedElementSplit.getValue(), result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessSplitOnFirstWindow() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.<Instant>computeSplitForProcess(
              currentElement,
              currentRestriction,
              window1,
              windows,
              currentWatermarkEstimatorState,
              0.2,
              tracker,
              null,
              watermarkAndState,
              0,
              3);
      assertEquals(1, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedElementSplit =
          createSplitInWindow(new OffsetRange(0, 84), new OffsetRange(84, 100), window1);
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(), ImmutableList.of(window2, window3));
      assertEquals(expectedElementSplit.getKey(), result.getWindowSplit().getPrimarySplitRoot());
      assertEquals(expectedElementSplit.getValue(), result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessSplitOnMiddleWindow() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window2,
              windows,
              currentWatermarkEstimatorState,
              0.2,
              tracker,
              null,
              watermarkAndState,
              1,
              3);
      assertEquals(2, result.getNewWindowStopIndex());
      // Java uses BigDecimal so 0.2 * 170 = 63.9...
      // BigDecimal.longValue() will round down to 63 instead of the expected 64
      KV<WindowedValue, WindowedValue> expectedElementSplit =
          createSplitInWindow(new OffsetRange(0, 63), new OffsetRange(63, 100), window2);
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(window1), ImmutableList.of(window3));
      assertEquals(expectedElementSplit.getKey(), result.getWindowSplit().getPrimarySplitRoot());
      assertEquals(expectedElementSplit.getValue(), result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessSplitOnLastWindow() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window3,
              windows,
              currentWatermarkEstimatorState,
              0.2,
              tracker,
              null,
              watermarkAndState,
              2,
              3);
      assertEquals(3, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedElementSplit =
          createSplitInWindow(new OffsetRange(0, 44), new OffsetRange(44, 100), window3);
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(window1, window2), ImmutableList.of());
      assertEquals(expectedElementSplit.getKey(), result.getWindowSplit().getPrimarySplitRoot());
      assertEquals(expectedElementSplit.getValue(), result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessSplitOnFirstWindowFallback() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(100L);
      assertNull(tracker.trySplit(0.0));
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window3,
              windows,
              currentWatermarkEstimatorState,
              0,
              tracker,
              null,
              watermarkAndState,
              0,
              3);
      assertEquals(1, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(window1), ImmutableList.of(window2, window3));
      assertNull(result.getWindowSplit().getPrimarySplitRoot());
      assertNull(result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessSplitOnLastWindowWhenNoElementSplit() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(100L);
      assertNull(tracker.trySplit(0.0));
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window3,
              windows,
              currentWatermarkEstimatorState,
              0,
              tracker,
              null,
              watermarkAndState,
              2,
              3);
      assertNull(result);
    }

    @Test
    public void testTrySplitForProcessOnWindowBoundaryRoundUp() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window2,
              windows,
              currentWatermarkEstimatorState,
              0.6,
              tracker,
              null,
              watermarkAndState,
              0,
              3);
      assertEquals(2, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(window1, window2), ImmutableList.of(window3));
      assertNull(result.getWindowSplit().getPrimarySplitRoot());
      assertNull(result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessOnWindowBoundaryRoundDown() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window2,
              windows,
              currentWatermarkEstimatorState,
              0.3,
              tracker,
              null,
              watermarkAndState,
              0,
              3);
      assertEquals(1, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(window1), ImmutableList.of(window2, window3));
      assertNull(result.getWindowSplit().getPrimarySplitRoot());
      assertNull(result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    @Test
    public void testTrySplitForProcessOnWindowBoundaryRoundDownOnLastWindow() throws Exception {
      List<BoundedWindow> windows = ImmutableList.copyOf(currentElement.getWindows());
      OffsetRangeTracker tracker = new OffsetRangeTracker(currentRestriction);
      tracker.tryClaim(30L);
      SplitResultsWithStopIndex result =
          FnApiDoFnRunner.computeSplitForProcess(
              currentElement,
              currentRestriction,
              window2,
              windows,
              currentWatermarkEstimatorState,
              0.9,
              tracker,
              null,
              watermarkAndState,
              0,
              3);
      assertEquals(2, result.getNewWindowStopIndex());
      KV<WindowedValue, WindowedValue> expectedWindowSplit =
          createSplitAcrossWindows(ImmutableList.of(window1, window2), ImmutableList.of(window3));
      assertNull(result.getWindowSplit().getPrimarySplitRoot());
      assertNull(result.getWindowSplit().getResidualSplitRoot());
      assertEquals(
          expectedWindowSplit.getKey(),
          result.getWindowSplit().getPrimaryInFullyProcessedWindowsRoot());
      assertEquals(
          expectedWindowSplit.getValue(),
          result.getWindowSplit().getResidualInUnprocessedWindowsRoot());
    }

    private HandlesSplits createSplitDelegate(
        double progress, double expectedFraction, HandlesSplits.SplitResult result) {
      return new HandlesSplits() {
        @Override
        public SplitResult trySplit(double fractionOfRemainder) {
          checkArgument(fractionOfRemainder == expectedFraction);
          return result;
        }

        @Override
        public double getProgress() {
          return progress;
        }
      };
    }

    @Test
    public void testConstructSplitResultWithInvalidElementSplits() throws Exception {
      expected.expect(IllegalArgumentException.class);
      FnApiDoFnRunner.constructSplitResult(
          WindowedSplitResult.forRoots(
              null,
              valueInGlobalWindow("elementPrimary"),
              valueInGlobalWindow("elementResidual"),
              null),
          HandlesSplits.SplitResult.of(
              ImmutableList.of(BundleApplication.getDefaultInstance()),
              ImmutableList.of(DelayedBundleApplication.getDefaultInstance())),
          WindowedValues.getFullCoder(VoidCoder.of(), GlobalWindow.Coder.INSTANCE),
          Instant.now(),
          null,
          "ptransformId",
          "inputId",
          ImmutableList.of("outputId"),
          null);
    }

    private Coder getFullInputCoder(
        Coder elementCoder, Coder restrictionCoder, Coder watermarkStateCoder, Coder windowCoder) {
      Coder inputCoder =
          KvCoder.of(
              KvCoder.of(elementCoder, KvCoder.of(restrictionCoder, watermarkStateCoder)),
              DoubleCoder.of());
      return WindowedValues.getFullCoder(inputCoder, windowCoder);
    }

    private org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp toTimestamp(
        Instant time) {
      return org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Timestamp.newBuilder()
          .setSeconds(time.getMillis() / 1000)
          .setNanos((int) (time.getMillis() % 1000) * 1000000)
          .build();
    }

    @Test
    public void testConstructSplitResultWithElementSplitFromTracker() throws Exception {
      Coder fullInputCoder =
          getFullInputCoder(
              StringUtf8Coder.of(),
              OffsetRange.Coder.of(),
              InstantCoder.of(),
              IntervalWindow.getCoder());
      KV<WindowedValue, WindowedValue> elementSplit =
          createSplitWithSizeInWindow(new OffsetRange(0, 31), new OffsetRange(31, 100), window1);
      HandlesSplits.SplitResult result =
          FnApiDoFnRunner.constructSplitResult(
              WindowedSplitResult.forRoots(
                  null, elementSplit.getKey(), elementSplit.getValue(), null),
              null,
              fullInputCoder,
              null,
              watermarkAndState,
              PROCESS_TRANSFORM_ID,
              PROCESS_INPUT_ID,
              ImmutableList.of(PROCESS_OUTPUT_ID),
              Duration.millis(100L));
      assertEquals(1, result.getPrimaryRoots().size());
      BundleApplication primaryRoot = result.getPrimaryRoots().get(0);
      assertEquals(PROCESS_TRANSFORM_ID, primaryRoot.getTransformId());
      assertEquals(PROCESS_INPUT_ID, primaryRoot.getInputId());
      assertEquals(
          elementSplit.getKey(), fullInputCoder.decode(primaryRoot.getElement().newInput()));

      assertEquals(1, result.getResidualRoots().size());
      DelayedBundleApplication residualRoot = result.getResidualRoots().get(0);
      assertEquals(Durations.fromMillis(100L), residualRoot.getRequestedTimeDelay());
      assertEquals(PROCESS_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
      assertEquals(PROCESS_INPUT_ID, residualRoot.getApplication().getInputId());
      assertEquals(
          toTimestamp(watermarkAndState.getValue()),
          residualRoot.getApplication().getOutputWatermarksMap().get(PROCESS_OUTPUT_ID));
      assertEquals(
          elementSplit.getValue(),
          fullInputCoder.decode(residualRoot.getApplication().getElement().newInput()));
    }

    @Test
    public void testConstructSplitResultWithOnlyWindowSplits() throws Exception {
      Coder fullInputCoder =
          getFullInputCoder(
              StringUtf8Coder.of(),
              OffsetRange.Coder.of(),
              InstantCoder.of(),
              IntervalWindow.getCoder());
      KV<WindowedValue, WindowedValue> windowSplit =
          createSplitWithSizeAcrossWindows(
              ImmutableList.of(window1), ImmutableList.of(window2, window3));
      HandlesSplits.SplitResult result =
          FnApiDoFnRunner.constructSplitResult(
              WindowedSplitResult.forRoots(
                  windowSplit.getKey(), null, null, windowSplit.getValue()),
              null,
              fullInputCoder,
              initialWatermark,
              watermarkAndState,
              PROCESS_TRANSFORM_ID,
              PROCESS_INPUT_ID,
              ImmutableList.of(PROCESS_OUTPUT_ID),
              Duration.millis(100L));
      assertEquals(1, result.getPrimaryRoots().size());
      BundleApplication primaryRoot = result.getPrimaryRoots().get(0);
      assertEquals(PROCESS_TRANSFORM_ID, primaryRoot.getTransformId());
      assertEquals(PROCESS_INPUT_ID, primaryRoot.getInputId());
      assertEquals(
          windowSplit.getKey(), fullInputCoder.decode(primaryRoot.getElement().newInput()));

      assertEquals(1, result.getResidualRoots().size());
      DelayedBundleApplication residualRoot = result.getResidualRoots().get(0);
      assertEquals(
          org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Duration.getDefaultInstance(),
          residualRoot.getRequestedTimeDelay());
      assertEquals(PROCESS_TRANSFORM_ID, residualRoot.getApplication().getTransformId());
      assertEquals(PROCESS_INPUT_ID, residualRoot.getApplication().getInputId());
      assertEquals(
          toTimestamp(initialWatermark),
          residualRoot.getApplication().getOutputWatermarksMap().get(PROCESS_OUTPUT_ID));
      assertEquals(
          windowSplit.getValue(),
          fullInputCoder.decode(residualRoot.getApplication().getElement().newInput()));
    }

    @Test
    public void testConstructSplitResultWithElementAndWindowSplitFromProcess() throws Exception {
      Coder fullInputCoder =
          getFullInputCoder(
              StringUtf8Coder.of(),
              OffsetRange.Coder.of(),
              InstantCoder.of(),
              IntervalWindow.getCoder());
      KV<WindowedValue, WindowedValue> windowSplit =
          createSplitWithSizeAcrossWindows(ImmutableList.of(window1), ImmutableList.of(window3));
      KV<WindowedValue, WindowedValue> elementSplit =
          createSplitWithSizeInWindow(new OffsetRange(0, 31), new OffsetRange(31, 100), window2);
      HandlesSplits.SplitResult result =
          FnApiDoFnRunner.constructSplitResult(
              WindowedSplitResult.forRoots(
                  windowSplit.getKey(),
                  elementSplit.getKey(),
                  elementSplit.getValue(),
                  windowSplit.getValue()),
              null,
              fullInputCoder,
              initialWatermark,
              watermarkAndState,
              PROCESS_TRANSFORM_ID,
              PROCESS_INPUT_ID,
              ImmutableList.of(PROCESS_OUTPUT_ID),
              Duration.millis(100L));
      assertEquals(2, result.getPrimaryRoots().size());
      BundleApplication windowPrimary = result.getPrimaryRoots().get(0);
      BundleApplication elementPrimary = result.getPrimaryRoots().get(1);
      assertEquals(PROCESS_TRANSFORM_ID, windowPrimary.getTransformId());
      assertEquals(PROCESS_INPUT_ID, windowPrimary.getInputId());
      assertEquals(
          windowSplit.getKey(), fullInputCoder.decode(windowPrimary.getElement().newInput()));
      assertEquals(PROCESS_TRANSFORM_ID, elementPrimary.getTransformId());
      assertEquals(PROCESS_INPUT_ID, elementPrimary.getInputId());
      assertEquals(
          elementSplit.getKey(), fullInputCoder.decode(elementPrimary.getElement().newInput()));

      assertEquals(2, result.getResidualRoots().size());
      DelayedBundleApplication windowResidual = result.getResidualRoots().get(0);
      DelayedBundleApplication elementResidual = result.getResidualRoots().get(1);
      assertEquals(
          org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.Duration.getDefaultInstance(),
          windowResidual.getRequestedTimeDelay());
      assertEquals(PROCESS_TRANSFORM_ID, windowResidual.getApplication().getTransformId());
      assertEquals(PROCESS_INPUT_ID, windowResidual.getApplication().getInputId());
      assertEquals(
          toTimestamp(initialWatermark),
          windowResidual.getApplication().getOutputWatermarksMap().get(PROCESS_OUTPUT_ID));
      assertEquals(
          windowSplit.getValue(),
          fullInputCoder.decode(windowResidual.getApplication().getElement().newInput()));
      assertEquals(Durations.fromMillis(100L), elementResidual.getRequestedTimeDelay());
      assertEquals(PROCESS_TRANSFORM_ID, elementResidual.getApplication().getTransformId());
      assertEquals(PROCESS_INPUT_ID, elementResidual.getApplication().getInputId());
      assertEquals(
          toTimestamp(watermarkAndState.getValue()),
          elementResidual.getApplication().getOutputWatermarksMap().get(PROCESS_OUTPUT_ID));
      assertEquals(
          elementSplit.getValue(),
          fullInputCoder.decode(elementResidual.getApplication().getElement().newInput()));
    }
  }
}
