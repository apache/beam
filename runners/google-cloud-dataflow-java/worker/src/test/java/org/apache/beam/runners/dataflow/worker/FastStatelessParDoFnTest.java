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
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.graph.MutableNetwork;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.runners.core.metrics.ExecutionStateTracker;
import org.apache.beam.runners.core.metrics.MetricsContainerImpl;
import org.apache.beam.runners.dataflow.options.DataflowPipelineDebugOptions;
import org.apache.beam.runners.dataflow.util.CloudObject;
import org.apache.beam.runners.dataflow.util.CloudObjects;
import org.apache.beam.runners.dataflow.util.PropertyNames;
import org.apache.beam.runners.dataflow.util.Structs;
import org.apache.beam.runners.dataflow.worker.counters.Counter;
import org.apache.beam.runners.dataflow.worker.counters.CounterFactory.CounterDistribution;
import org.apache.beam.runners.dataflow.worker.counters.CounterName;
import org.apache.beam.runners.dataflow.worker.counters.CounterSet;
import org.apache.beam.runners.dataflow.worker.counters.NameContext;
import org.apache.beam.runners.dataflow.worker.graph.Edges.Edge;
import org.apache.beam.runners.dataflow.worker.graph.MapTaskToNetworkFunction;
import org.apache.beam.runners.dataflow.worker.graph.Nodes.Node;
import org.apache.beam.runners.dataflow.worker.util.ValueInEmptyWindows;
import org.apache.beam.runners.dataflow.worker.util.common.worker.FlattenOperation;
import org.apache.beam.runners.dataflow.worker.util.common.worker.NativeReader;
import org.apache.beam.runners.dataflow.worker.util.common.worker.OutputReceiver;
import org.apache.beam.runners.dataflow.worker.util.common.worker.ParDoOperation;
import org.apache.beam.runners.dataflow.worker.util.common.worker.Receiver;
import org.apache.beam.runners.dataflow.worker.util.common.worker.Sink;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.gcp.util.Transport;
import org.apache.beam.sdk.fn.IdGenerators;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerMap;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DirectWindowedElementFn;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFnSchemaInformation;
import org.apache.beam.sdk.transforms.ProcessFunction;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.util.DoFnInfo;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.util.StringUtils;
import org.apache.beam.sdk.util.UserCodeException;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link FastStatelessParDoFn}. */
@RunWith(JUnit4.class)
@SuppressWarnings({"rawtypes", "unchecked", "SameNameButDifferent"})
public class FastStatelessParDoFnTest {

  private static final TupleTag<String> MAIN_TAG = new TupleTag<>("main");
  private static final ContextKey<String> OTEL_TEST_KEY = ContextKey.named("beam-fusion-test-key");

  private static ParDoOperation createStatelessOp(
      PipelineOptions options,
      CounterSet counters,
      String name,
      DoFn<String, String> fn,
      OutputReceiver out) {
    DataflowOperationContext opCtx =
        TestOperationContext.create(counters, NameContext.create("stage", name, name, name));
    BatchModeExecutionContext.StepContext stepCtx =
        BatchModeExecutionContext.forTesting(options, counters, "stage").getStepContext(opCtx);
    DoFnInfo<String, String> info =
        DoFnInfo.forFn(
            fn,
            WindowingStrategy.globalDefault(),
            null,
            StringUtf8Coder.of(),
            Collections.singletonMap(MAIN_TAG, StringUtf8Coder.of()),
            MAIN_TAG,
            DoFnSchemaInformation.create(),
            Collections.emptyMap());
    FastStatelessParDoFn<String, String> parDoFn =
        new FastStatelessParDoFn<>(
            options,
            DoFnInstanceManagers.cloningPool(info, options),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            stepCtx,
            opCtx,
            DoFnSchemaInformation.create());
    return new ParDoOperation(parDoFn, new OutputReceiver[] {out}, opCtx);
  }

  private static final class InlineMapTestDoFn extends DoFn<String, String>
      implements DirectWindowedElementFn<String, String> {
    private final ProcessFunction<String, String> fn;

    InlineMapTestDoFn(ProcessFunction<String, String> fn) {
      this.fn = fn;
    }

    @ProcessElement
    public void process(@Element String e, DoFn.OutputReceiver<String> out) throws Exception {
      out.output(fn.apply(e));
    }

    @Override
    public WindowedValue<String> processElementDirect(WindowedValue<String> elem) throws Exception {
      return elem.withValue(fn.apply(elem.getValue()));
    }
  }

  private static final class ChildSpanStepDoFn extends DoFn<String, String> {
    @ProcessElement
    public void process(@Element String elem, DoFn.OutputReceiver<String> out) {
      String upstreamVal = Context.current().get(OTEL_TEST_KEY);
      Context child = Context.current().with(OTEL_TEST_KEY, upstreamVal + "/child");
      try (Scope ignored = child.makeCurrent()) {
        out.output(elem + "-step1");
      }
    }
  }

  private static final class StackDepthProbeDoFn extends DoFn<String, String> {
    static final AtomicInteger LAST_FRAMES = new AtomicInteger();
    static final AtomicInteger LAST_FLATTEN_FRAMES = new AtomicInteger();

    @ProcessElement
    public void process(@Element String elem, DoFn.OutputReceiver<String> out) {
      long frames =
          StackWalker.getInstance()
              .walk(
                  stream ->
                      stream
                          .takeWhile(
                              f ->
                                  !f.getClassName()
                                      .equals(FastStatelessParDoFnTest.class.getName()))
                          .count());
      LAST_FRAMES.set((int) frames);
      long flattenFrames =
          StackWalker.getInstance()
              .walk(
                  s ->
                      s.filter(f -> f.getClassName().equals(FlattenOperation.class.getName()))
                          .count());
      LAST_FLATTEN_FRAMES.set((int) flattenFrames);
      out.output(elem);
    }
  }

  @Test
  public void testPreservesAllWindowedValueMetadataAndChildOtelSpans() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    List<WindowedValue<String>> captured = new ArrayList<>();
    Receiver sink = elem -> captured.add((WindowedValue<String>) elem);

    OutputReceiver out3 = new OutputReceiver();
    out3.addOutput(sink);

    // Step 3: Pass-through FlattenOperation
    FlattenOperation flatten =
        new FlattenOperation(
            out3,
            TestOperationContext.create(
                counters, NameContext.create("stage", "flat", "flat", "flat")));

    OutputReceiver out2 = new OutputReceiver();
    out2.addOutput(flatten);

    // Step 2: DirectWindowedElementFn MAP
    ParDoOperation mapOp =
        createStatelessOp(
            options, counters, "map2", new InlineMapTestDoFn(s -> s + "-mapped"), out2);

    OutputReceiver out1 = new OutputReceiver();
    out1.addOutput(mapOp);

    // Step 1: Arbitrary DoFn opening a child OpenTelemetry Context around out.output(...)
    ParDoOperation step1Op =
        createStatelessOp(options, counters, "step1", new ChildSpanStepDoFn(), out1);

    flatten.start();
    mapOp.start();
    step1Op.start();

    Context initialOtel = Context.root().with(OTEL_TEST_KEY, "rootSpan");
    Instant ts = new Instant(123456789L);
    PaneInfo pane = PaneInfo.createPane(true, false, PaneInfo.Timing.ON_TIME, 3, 2);
    WindowedValue<String> input =
        WindowedValues.of(
            "hello",
            ts,
            GlobalWindow.INSTANCE,
            pane,
            "rec-42",
            999L,
            CausedByDrain.CAUSED_BY_DRAIN,
            initialOtel,
            ValueKind.UPDATE_AFTER);

    step1Op.process(input);

    step1Op.finish();
    mapOp.finish();
    flatten.finish();

    assertEquals(1, captured.size());
    WindowedValue<String> result = captured.get(0);
    assertEquals("hello-step1-mapped", result.getValue());
    assertEquals(ts, result.getTimestamp());
    assertEquals(
        Collections.singletonList(GlobalWindow.INSTANCE), new ArrayList<>(result.getWindows()));
    assertEquals(pane, result.getPaneInfo());
    assertEquals("rec-42", result.getRecordId());
    assertEquals(Long.valueOf(999L), result.getRecordOffset());
    assertEquals(CausedByDrain.CAUSED_BY_DRAIN, result.causedByDrain());
    assertEquals(ValueKind.UPDATE_AFTER, result.getValueKind());
    assertEquals("rootSpan/child", result.getOpenTelemetryContext().get(OTEL_TEST_KEY));
  }

  @Test
  public void testStackDepthCollapsedWithFlattenPreserved() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    StackDepthProbeDoFn.LAST_FRAMES.set(0);

    OutputReceiver leafOut = new OutputReceiver();
    ParDoOperation leafOp =
        createStatelessOp(options, counters, "leaf", new StackDepthProbeDoFn(), leafOut);

    OutputReceiver flatOut = new OutputReceiver();
    flatOut.addOutput(leafOp);
    FlattenOperation flatten =
        new FlattenOperation(
            flatOut,
            TestOperationContext.create(
                counters, NameContext.create("stage", "flat", "flat", "flat")));

    OutputReceiver rootOut = new OutputReceiver();
    rootOut.addOutput(flatten);
    ParDoOperation rootOp =
        createStatelessOp(options, counters, "root", new InlineMapTestDoFn(s -> s), rootOut);

    leafOp.start();
    flatten.start();
    rootOp.start();

    rootOp.process(WindowedValues.valueInGlobalWindow("x"));

    rootOp.finish();
    flatten.finish();
    leafOp.finish();

    // rootOp (ParDoOperation + FastStatelessParDoFn + processDirect) -> OutputReceiver ->
    // FlattenOperation -> OutputReceiver -> leafOp <= 12 frames total
    assertEquals(1, StackDepthProbeDoFn.LAST_FLATTEN_FRAMES.get());
    assertThat(StackDepthProbeDoFn.LAST_FRAMES.get(), lessThanOrEqualTo(12));
  }

  private static final class InlineFilterTestDoFn extends DoFn<String, String>
      implements DirectWindowedElementFn<String, String> {
    private final ProcessFunction<String, Boolean> pred;

    InlineFilterTestDoFn(ProcessFunction<String, Boolean> pred) {
      this.pred = pred;
    }

    @ProcessElement
    public void process(@Element String e, DoFn.OutputReceiver<String> out) throws Exception {
      if (pred.apply(e)) {
        out.output(e);
      }
    }

    @Override
    public WindowedValue<String> processElementDirect(WindowedValue<String> elem) throws Exception {
      return pred.apply(elem.getValue()) ? elem : null;
    }
  }

  private static com.google.api.services.dataflow.model.ParallelInstruction makeParDoInstr(
      int prodIdx, String name, DoFn<String, String> fn, CloudObject wvCoder) {
    com.google.api.services.dataflow.model.InstructionInput in =
        new com.google.api.services.dataflow.model.InstructionInput();
    in.setProducerInstructionIndex(prodIdx);
    in.setOutputNum(0);

    DoFnInfo<String, String> info =
        DoFnInfo.forFn(
            fn,
            WindowingStrategy.globalDefault(),
            null,
            StringUtf8Coder.of(),
            Collections.singletonMap(MAIN_TAG, StringUtf8Coder.of()),
            MAIN_TAG,
            DoFnSchemaInformation.create(),
            Collections.emptyMap());
    CloudObject userFn = CloudObject.forClassName("DoFn");
    Structs.addString(
        userFn,
        PropertyNames.SERIALIZED_FN,
        StringUtils.byteArrayToJsonString(SerializableUtils.serializeToByteArray(info)));

    com.google.api.services.dataflow.model.MultiOutputInfo moi =
        new com.google.api.services.dataflow.model.MultiOutputInfo();
    moi.setTag(MAIN_TAG.getId());

    com.google.api.services.dataflow.model.ParDoInstruction parDo =
        new com.google.api.services.dataflow.model.ParDoInstruction();
    parDo.setInput(in);
    parDo.setNumOutputs(1);
    parDo.setMultiOutputInfos(Collections.singletonList(moi));
    parDo.setUserFn(userFn);

    com.google.api.services.dataflow.model.InstructionOutput out =
        new com.google.api.services.dataflow.model.InstructionOutput();
    out.setName(name + "_out");
    out.setOriginalName(name + ".out");
    out.setSystemName(name + "_out");
    out.setCodec(wvCoder);

    com.google.api.services.dataflow.model.ParallelInstruction instr =
        new com.google.api.services.dataflow.model.ParallelInstruction();
    instr.setParDo(parDo);
    instr.setOutputs(Collections.singletonList(out));
    instr.setName(name);
    instr.setOriginalName(name);
    instr.setSystemName(name);
    return instr;
  }

  @Test
  public void testFastStatelessChainViaExecutorFactoryPreservesCounters() throws Exception {
    CloudObject wvCoder =
        CloudObjects.asCloudObject(
            WindowedValues.getFullCoder(StringUtf8Coder.of(), GlobalWindow.Coder.INSTANCE), null);

    com.google.api.services.dataflow.model.Source cloudSource =
        new com.google.api.services.dataflow.model.Source();
    cloudSource.setSpec(CloudObject.forClassName("MemSource"));
    cloudSource.setCodec(wvCoder);
    com.google.api.services.dataflow.model.ReadInstruction readInstr =
        new com.google.api.services.dataflow.model.ReadInstruction();
    readInstr.setSource(cloudSource);
    com.google.api.services.dataflow.model.InstructionOutput readOut =
        new com.google.api.services.dataflow.model.InstructionOutput();
    readOut.setName("read_out");
    readOut.setOriginalName("read.out");
    readOut.setSystemName("read_out");
    readOut.setCodec(wvCoder);
    com.google.api.services.dataflow.model.ParallelInstruction readPi =
        new com.google.api.services.dataflow.model.ParallelInstruction();
    readPi.setRead(readInstr);
    readPi.setOutputs(Collections.singletonList(readOut));
    readPi.setName("Read");
    readPi.setOriginalName("Read");
    readPi.setSystemName("Read");

    com.google.api.services.dataflow.model.InstructionInput writeIn =
        new com.google.api.services.dataflow.model.InstructionInput();
    writeIn.setProducerInstructionIndex(4);
    writeIn.setOutputNum(0);
    com.google.api.services.dataflow.model.Sink cloudSink =
        new com.google.api.services.dataflow.model.Sink();
    cloudSink.setSpec(CloudObject.forClassName("MemSink"));
    cloudSink.setCodec(wvCoder);
    com.google.api.services.dataflow.model.WriteInstruction writeInstr =
        new com.google.api.services.dataflow.model.WriteInstruction();
    writeInstr.setInput(writeIn);
    writeInstr.setSink(cloudSink);
    com.google.api.services.dataflow.model.ParallelInstruction writePi =
        new com.google.api.services.dataflow.model.ParallelInstruction();
    writePi.setWrite(writeInstr);
    writePi.setName("Write");
    writePi.setOriginalName("Write");
    writePi.setSystemName("Write");

    List<com.google.api.services.dataflow.model.ParallelInstruction> instructions =
        Arrays.asList(
            readPi,
            makeParDoInstr(0, "s1", new ChildSpanStepDoFn(), wvCoder),
            makeParDoInstr(1, "s2", new InlineFilterTestDoFn(s -> !s.startsWith("drop")), wvCoder),
            makeParDoInstr(2, "s3", new InlineMapTestDoFn(s -> s + "!"), wvCoder),
            makeParDoInstr(3, "s4", new StackDepthProbeDoFn(), wvCoder),
            writePi);

    com.google.api.services.dataflow.model.MapTask mapTask =
        new com.google.api.services.dataflow.model.MapTask();
    mapTask.setStageName("CompiledStage");
    mapTask.setSystemName("CompiledStage");
    mapTask.setInstructions(instructions);
    mapTask.setFactory(Transport.getJsonFactory());

    List<String> written = new ArrayList<>();
    ReaderFactory readerFactory =
        (spec, coder, opts, execCtx, opCtx) ->
            new NativeReader<WindowedValue<String>>() {
              @Override
              public NativeReaderIterator<WindowedValue<String>> iterator() {
                final List<WindowedValue<String>> items =
                    Arrays.asList(
                        WindowedValues.valueInGlobalWindow("keep1"),
                        WindowedValues.valueInGlobalWindow("drop2"),
                        WindowedValues.valueInGlobalWindow("keep3"));
                return new NativeReaderIterator<WindowedValue<String>>() {
                  int i = -1;

                  @Override
                  public boolean start() {
                    i = 0;
                    return true;
                  }

                  @Override
                  public boolean advance() {
                    return ++i < items.size();
                  }

                  @Override
                  public WindowedValue<String> getCurrent() {
                    return items.get(i);
                  }
                };
              }

              @Override
              public boolean supportsRestart() {
                return true;
              }
            };
    SinkFactory sinkFactory =
        (spec, coder, opts, execCtx, opCtx) ->
            new Sink<WindowedValue<String>>() {
              @Override
              public SinkWriter<WindowedValue<String>> writer() {
                return new SinkWriter<WindowedValue<String>>() {
                  @Override
                  public long add(WindowedValue<String> value) {
                    written.add(value.getValue());
                    return 8L;
                  }

                  @Override
                  public void close() {}

                  @Override
                  public void abort() {}
                };
              }

              @Override
              public boolean supportsRestart() {
                return true;
              }
            };

    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counterSet = new CounterSet();
    BatchModeExecutionContext execCtx =
        BatchModeExecutionContext.forTesting(options, counterSet, "FusedStage");
    MutableNetwork<Node, Edge> net1 =
        new MapTaskToNetworkFunction(IdGenerators.decrementingLongs()).apply(mapTask);
    DataflowMapTaskExecutor exec1 =
        IntrinsicMapTaskExecutorFactory.defaultFactory()
            .create(
                net1,
                options,
                "FusedStage",
                readerFactory,
                sinkFactory,
                execCtx,
                counterSet,
                IdGenerators.decrementingLongs());

    exec1.getReadOperation().setProgressUpdatePeriodMs(-1L);
    exec1.execute();
    // Execute a second bundle on the same executor and a fresh executor to verify reuse
    exec1.execute();
    MutableNetwork<Node, Edge> net2 =
        new MapTaskToNetworkFunction(IdGenerators.decrementingLongs()).apply(mapTask);
    DataflowMapTaskExecutor exec2 =
        IntrinsicMapTaskExecutorFactory.defaultFactory()
            .create(
                net2,
                options,
                "FusedStage",
                readerFactory,
                sinkFactory,
                execCtx,
                counterSet,
                IdGenerators.decrementingLongs());
    exec2.execute();

    // 3 bundles * 2 kept elements/bundle = 6 outputs
    assertEquals(
        Arrays.asList(
            "keep1-step1!",
            "keep3-step1!",
            "keep1-step1!",
            "keep3-step1!",
            "keep1-step1!",
            "keep3-step1!"),
        written);

    // Verify per-edge ElementCount counters across all 3 bundles:
    // s1_out = 9 (3*3), s2_out = 6 (filtered), s3_out = 6, s4_out = 6
    Counter<Long, ?> s1Count =
        (Counter<Long, ?>) counterSet.getExistingCounter(CounterName.named("s1_out-ElementCount"));
    Counter<Long, ?> s2Count =
        (Counter<Long, ?>) counterSet.getExistingCounter(CounterName.named("s2_out-ElementCount"));
    Counter<Long, ?> s3Count =
        (Counter<Long, ?>) counterSet.getExistingCounter(CounterName.named("s3_out-ElementCount"));
    Counter<Long, ?> s4Count =
        (Counter<Long, ?>) counterSet.getExistingCounter(CounterName.named("s4_out-ElementCount"));
    assertEquals(Long.valueOf(9L), (Long) s1Count.getAggregate());
    assertEquals(Long.valueOf(6L), (Long) s2Count.getAggregate());
    assertEquals(Long.valueOf(6L), (Long) s3Count.getAggregate());
    assertEquals(Long.valueOf(6L), (Long) s4Count.getAggregate());
  }

  private static final class TagValidationDoFn extends DoFn<String, String> {
    private final TupleTag<String> sideTag;

    TagValidationDoFn(TupleTag<String> sideTag) {
      this.sideTag = sideTag;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      c.outputWindowedValue(
          "main-unconsumed",
          c.timestamp(),
          Collections.singleton(GlobalWindow.INSTANCE),
          PaneInfo.NO_FIRING);
      c.output(sideTag, "side:" + c.element());
    }

    @FinishBundle
    public void finish(FinishBundleContext c) {
      c.output(MAIN_TAG, "finish-main", Instant.EPOCH, GlobalWindow.INSTANCE);
    }
  }

  @Test
  public void testOutputTagValidationAndDirectExceptionWrapping() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    TupleTag<String> sideTag = new TupleTag<>("side");

    // 1. Unconsumed mainOutputTag (only sideTag wired) must still accept mainOutputTag outputs
    List<WindowedValue<String>> sideCaptured = new ArrayList<>();
    OutputReceiver sideOut = new OutputReceiver();
    sideOut.addOutput(e -> sideCaptured.add((WindowedValue<String>) e));
    DataflowOperationContext opCtx =
        TestOperationContext.create(counters, NameContext.create("stage", "tags", "tags", "tags"));
    BatchModeExecutionContext.StepContext stepCtx =
        BatchModeExecutionContext.forTesting(options, counters, "stage").getStepContext(opCtx);
    DoFn<String, String> tagFn = new TagValidationDoFn(sideTag);
    DoFnInfo<String, String> info =
        DoFnInfo.forFn(
            tagFn,
            WindowingStrategy.globalDefault(),
            null,
            StringUtf8Coder.of(),
            Collections.singletonMap(sideTag, StringUtf8Coder.of()),
            MAIN_TAG,
            DoFnSchemaInformation.create(),
            Collections.emptyMap());
    FastStatelessParDoFn<String, String> parDoFn =
        new FastStatelessParDoFn<>(
            options,
            DoFnInstanceManagers.cloningPool(info, options),
            MAIN_TAG,
            Collections.singletonMap(sideTag, 0),
            stepCtx,
            opCtx,
            DoFnSchemaInformation.create());
    ParDoOperation op = new ParDoOperation(parDoFn, new OutputReceiver[] {sideOut}, opCtx);
    op.start();
    op.process(WindowedValues.valueInGlobalWindow("v"));
    op.finish();
    assertEquals(1, sideCaptured.size());
    assertEquals("side:v", sideCaptured.get(0).getValue());

    // 2. Direct MAP downstream checked IOException must wrap in RuntimeException, not
    // UserCodeException
    OutputReceiver throwingOut = new OutputReceiver();
    throwingOut.addOutput(
        elem -> {
          throw new IOException("sink-io-fail");
        });
    ParDoOperation mapOp =
        createStatelessOp(options, counters, "mapIO", new InlineMapTestDoFn(s -> s), throwingOut);
    mapOp.start();
    RuntimeException ex =
        assertThrows(
            RuntimeException.class, () -> mapOp.process(WindowedValues.valueInGlobalWindow("x")));
    assertFalse(ex instanceof UserCodeException);
    assertTrue(ex.getCause() instanceof IOException);
    mapOp.abort();

    // 3. FlattenOperation must enter its own ExecutionState when invoked through OutputReceiver
    ExecutionStateTracker tracker = ExecutionStateTracker.newForTest();
    TestOperationContext flatCtx =
        TestOperationContext.create(
            counters,
            NameContext.create("stage", "flatStep", "flatStep", "flatStep"),
            new MetricsContainerImpl("flatStep"),
            tracker);
    AtomicInteger sawFlatState = new AtomicInteger();
    OutputReceiver flatDown = new OutputReceiver();
    flatDown.addOutput(
        elem -> {
          if (flatCtx.getProcessState().equals(tracker.getCurrentState())) {
            sawFlatState.incrementAndGet();
          }
        });
    FlattenOperation flatOp = new FlattenOperation(flatDown, flatCtx);
    OutputReceiver upOut = new OutputReceiver();
    upOut.addOutput(flatOp);
    flatOp.start();
    upOut.process(WindowedValues.valueInGlobalWindow("y"));
    flatOp.finish();
    assertEquals(1, sawFlatState.get());

    // 4. Non-OOM Error (AssertionError) from direct MAP/FILTER must wrap in UserCodeException
    OutputReceiver errOut = new OutputReceiver();
    ParDoOperation errMapOp =
        createStatelessOp(
            options,
            counters,
            "mapAssertErr",
            new InlineMapTestDoFn(
                s -> {
                  throw new AssertionError("map-assert-boom");
                }),
            errOut);
    errMapOp.start();
    UserCodeException mapErr =
        assertThrows(
            UserCodeException.class,
            () -> errMapOp.process(WindowedValues.valueInGlobalWindow("x")));
    assertTrue(mapErr.getCause() instanceof AssertionError);
    assertEquals("map-assert-boom", mapErr.getCause().getMessage());
    errMapOp.abort();

    ParDoOperation errFilterOp =
        createStatelessOp(
            options,
            counters,
            "filterAssertErr",
            new InlineFilterTestDoFn(
                s -> {
                  throw new AssertionError("filter-assert-boom");
                }),
            errOut);
    errFilterOp.start();
    UserCodeException filterErr =
        assertThrows(
            UserCodeException.class,
            () -> errFilterOp.process(WindowedValues.valueInGlobalWindow("x")));
    assertTrue(filterErr.getCause() instanceof AssertionError);
    assertEquals("filter-assert-boom", filterErr.getCause().getMessage());
    errFilterOp.abort();
  }

  private static <InT, OutT> DoFnInfo<InT, OutT> simpleInfo(
      DoFn<InT, OutT> fn,
      Coder<InT> inCoder,
      Map<TupleTag<?>, Coder<?>> outCoders,
      TupleTag<OutT> mainTag) {
    return DoFnInfo.forFn(
        fn,
        WindowingStrategy.globalDefault(),
        null,
        inCoder,
        outCoders,
        mainTag,
        DoFnSchemaInformation.create(),
        Collections.emptyMap());
  }

  private static DoFnInfo<String, String> stringInfo(DoFn<String, String> fn) {
    return simpleInfo(
        fn,
        StringUtf8Coder.of(),
        Collections.singletonMap(MAIN_TAG, StringUtf8Coder.of()),
        MAIN_TAG);
  }

  private static <InT, OutT> FastStatelessParDoFn<InT, OutT> newParDoFn(
      PipelineOptions options,
      TestOperationContext opCtx,
      CounterSet counters,
      DoFnInstanceManager manager,
      TupleTag<OutT> mainTag,
      Map<TupleTag<?>, Integer> tagToIdx,
      DoFnSchemaInformation schemaInfo) {
    BatchModeExecutionContext.StepContext stepCtx =
        BatchModeExecutionContext.forTesting(options, counters, "stage").getStepContext(opCtx);
    return new FastStatelessParDoFn<>(
        options, manager, mainTag, tagToIdx, stepCtx, opCtx, schemaInfo);
  }

  private static final class SimpleStatelessDoFn extends DoFn<String, String> {
    @ProcessElement
    public void process(@Element String e, DoFn.OutputReceiver<String> out) {
      out.output(e);
    }
  }

  @SuppressWarnings("unused")
  private static final class StatefulDoFn extends DoFn<KV<String, String>, String> {
    @StateId("s")
    private final StateSpec<ValueState<String>> spec = StateSpecs.value(StringUtf8Coder.of());

    @ProcessElement
    public void process(@Element KV<String, String> e, @StateId("s") ValueState<String> state) {}
  }

  @SuppressWarnings("unused")
  private static final class TimerDoFn extends DoFn<KV<String, String>, String> {
    @TimerId("t")
    private final TimerSpec spec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void process(@Element KV<String, String> e, @TimerId("t") Timer timer) {}

    @OnTimer("t")
    public void onTimer() {}
  }

  @SuppressWarnings("unused")
  private static final class TimerFamilyDoFn extends DoFn<KV<String, String>, String> {
    @TimerFamily("tf")
    private final TimerSpec spec = TimerSpecs.timerMap(TimeDomain.EVENT_TIME);

    @ProcessElement
    public void process(@Element KV<String, String> e, @TimerFamily("tf") TimerMap timers) {}

    @OnTimerFamily("tf")
    public void onTimer() {}
  }

  @SuppressWarnings("unused")
  private static final class SplittableDoFn extends DoFn<String, String> {
    @GetInitialRestriction
    public OffsetRange initialRestriction(@Element String e) {
      return new OffsetRange(0, 1);
    }

    @ProcessElement
    public void process(@Element String e, RestrictionTracker<OffsetRange, Long> tracker) {}
  }

  @SuppressWarnings("unused")
  private static final class WindowObservingDoFn extends DoFn<String, String> {
    @ProcessElement
    public void process(@Element String e, BoundedWindow window) {}
  }

  @SuppressWarnings("unused")
  private static final class WindowExpirationDoFn extends DoFn<KV<String, String>, String> {
    @ProcessElement
    public void process(@Element KV<String, String> e) {}

    @OnWindowExpiration
    public void onWindowExpiration() {}
  }

  @Test
  public void testCanUseEligibility() {
    PipelineOptions options = PipelineOptionsFactory.create();
    DoFnInfo<String, String> validInfo = stringInfo(new SimpleStatelessDoFn());

    assertTrue(
        FastStatelessParDoFn.canUse(options, validInfo, false, SimpleDoFnRunnerFactory.INSTANCE));
    assertFalse(
        FastStatelessParDoFn.canUse(options, validInfo, true, SimpleDoFnRunnerFactory.INSTANCE));
    DoFnRunnerFactory<?, ?> customFactory =
        (fn, opts, main, sides, views, sir, inC, outC, ws, sc, usc, om, si, sim) -> null;
    assertFalse(FastStatelessParDoFn.canUse(options, validInfo, false, customFactory));

    PipelineOptions disabledOpts = PipelineOptionsFactory.create();
    disabledOpts
        .as(DataflowPipelineDebugOptions.class)
        .setExperiments(Collections.singletonList("disable_fast_fused_execution"));
    assertFalse(
        FastStatelessParDoFn.canUse(
            disabledOpts, validInfo, false, SimpleDoFnRunnerFactory.INSTANCE));

    DoFnInfo<?, ?> stateful =
        simpleInfo(new StatefulDoFn(), null, Collections.emptyMap(), MAIN_TAG);
    DoFnInfo<?, ?> timer = simpleInfo(new TimerDoFn(), null, Collections.emptyMap(), MAIN_TAG);
    DoFnInfo<?, ?> timerFamily =
        simpleInfo(new TimerFamilyDoFn(), null, Collections.emptyMap(), MAIN_TAG);
    DoFnInfo<?, ?> splittable =
        simpleInfo(new SplittableDoFn(), null, Collections.emptyMap(), MAIN_TAG);
    DoFnInfo<?, ?> windowObs = stringInfo(new WindowObservingDoFn());
    DoFnInfo<?, ?> windowExp =
        simpleInfo(new WindowExpirationDoFn(), null, Collections.emptyMap(), MAIN_TAG);

    for (DoFnInfo<?, ?> ineligible :
        Arrays.asList(stateful, timer, timerFamily, splittable, windowObs, windowExp)) {
      assertFalse(
          FastStatelessParDoFn.canUse(
              options, ineligible, false, SimpleDoFnRunnerFactory.INSTANCE));
    }
  }

  private static final class MultiOutDoFn extends DoFn<String, String> {
    private final TupleTag<String> sideTag;

    MultiOutDoFn(TupleTag<String> sideTag) {
      this.sideTag = sideTag;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      c.output("m:" + c.element());
      c.output(sideTag, "s:" + c.element());
    }
  }

  @Test
  public void testOutputsPerElementCounterAndUnconsumedMainOutput() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    options
        .as(DataflowPipelineDebugOptions.class)
        .setExperiments(
            Collections.singletonList(SimpleParDoFnHelpers.OUTPUTS_PER_ELEMENT_EXPERIMENT));
    TupleTag<String> sideTag = new TupleTag<>("side");

    // 1. Both main and side consumed: 1 main + 1 side = 2 outputs per element.
    CounterSet c1 = new CounterSet();
    TestOperationContext opCtx1 =
        TestOperationContext.create(c1, NameContext.create("stage", "both", "both", "both"));
    FastStatelessParDoFn<String, String> bothFn =
        newParDoFn(
            options,
            opCtx1,
            c1,
            DoFnInstanceManagers.singleInstance(stringInfo(new MultiOutDoFn(sideTag))),
            MAIN_TAG,
            ImmutableMap.of(MAIN_TAG, 0, sideTag, 1),
            DoFnSchemaInformation.create());
    bothFn.startBundle(new OutputReceiver(), new OutputReceiver());
    bothFn.processElement(WindowedValues.valueInGlobalWindow("a"));
    bothFn.processElement(WindowedValues.valueInGlobalWindow("b"));
    bothFn.finishBundle();
    Counter<Long, CounterDistribution> dist1 =
        (Counter<Long, CounterDistribution>)
            c1.getExistingCounter(
                CounterName.named("per-element-output-count")
                    .withOriginalName(opCtx1.nameContext()));
    assertEquals(2L, dist1.getAggregate().getCount());
    assertEquals(4L, dist1.getAggregate().getSum());

    // 2. Main unconsumed (only side wired): must count 2 per element (not 3 from double-counting).
    CounterSet c2 = new CounterSet();
    TestOperationContext opCtx2 =
        TestOperationContext.create(c2, NameContext.create("stage", "uncon", "uncon", "uncon"));
    FastStatelessParDoFn<String, String> unconFn =
        newParDoFn(
            options,
            opCtx2,
            c2,
            DoFnInstanceManagers.singleInstance(stringInfo(new MultiOutDoFn(sideTag))),
            MAIN_TAG,
            Collections.singletonMap(sideTag, 0),
            DoFnSchemaInformation.create());
    unconFn.startBundle(new OutputReceiver());
    unconFn.processElement(WindowedValues.valueInGlobalWindow("a"));
    unconFn.finishBundle();
    Counter<Long, CounterDistribution> dist2 =
        (Counter<Long, CounterDistribution>)
            c2.getExistingCounter(
                CounterName.named("per-element-output-count")
                    .withOriginalName(opCtx2.nameContext()));
    assertEquals(1L, dist2.getAggregate().getCount());
    assertEquals(2L, dist2.getAggregate().getSum());
  }

  private static final Schema STR_SCHEMA = Schema.builder().addStringField("s").build();

  private static SchemaCoder<String> stringSchemaCoder() {
    return SchemaCoder.of(
        STR_SCHEMA,
        TypeDescriptors.strings(),
        s -> Row.withSchema(STR_SCHEMA).addValue(s).build(),
        r -> r.getString("s"));
  }

  private static final class SchemaRowAndFieldDoFn extends DoFn<String, String> {
    @ProcessElement
    public void process(@Element Row converted, DoFn.OutputReceiver<Row> out) {
      out.output(Row.withSchema(STR_SCHEMA).addValue("row:" + converted.getString("s")).build());
    }
  }

  private static final class SchemaMultiRowDoFn extends DoFn<String, String> {
    private final TupleTag<String> sideTag;

    SchemaMultiRowDoFn(TupleTag<String> sideTag) {
      this.sideTag = sideTag;
    }

    @ProcessElement
    public void process(@Element String elem, MultiOutputReceiver out) {
      out.getRowReceiver(MAIN_TAG)
          .output(Row.withSchema(STR_SCHEMA).addValue("mr:" + elem).build());
      out.getRowReceiver(sideTag).output(Row.withSchema(STR_SCHEMA).addValue("sr:" + elem).build());
    }
  }

  private static final class DirectWithSchemaFlagDoFn extends DoFn<String, String>
      implements DirectWindowedElementFn<String, String> {
    final AtomicBoolean directCalled = new AtomicBoolean();

    @ProcessElement
    public void process(@Element String e, DoFn.OutputReceiver<String> out) {
      out.output("invoker:" + e);
    }

    @Override
    public WindowedValue<String> processElementDirect(WindowedValue<String> elem) {
      directCalled.set(true);
      return elem.withValue("direct:" + elem.getValue());
    }
  }

  @Test
  public void testSchemaCoderRowReceiversSchemaElementAndDisablesDirectFn() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    SchemaCoder<String> schemaCoder = stringSchemaCoder();
    Map<TupleTag<?>, Coder<?>> coders = Collections.singletonMap(MAIN_TAG, schemaCoder);

    // 1. outputRowReceiver + schemaElement(0)
    DoFnSchemaInformation schemaInfo = mock(DoFnSchemaInformation.class);
    when(schemaInfo.getElementConverters())
        .thenReturn(
            Collections.singletonList(
                (SerializableFunction<String, Object>)
                    s -> Row.withSchema(STR_SCHEMA).addValue(s.toUpperCase()).build()));
    TestOperationContext opCtx =
        TestOperationContext.create(counters, NameContext.create("stage", "sc1", "sc1", "sc1"));
    FastStatelessParDoFn<String, String> rowFn =
        newParDoFn(
            options,
            opCtx,
            counters,
            DoFnInstanceManagers.singleInstance(
                simpleInfo(new SchemaRowAndFieldDoFn(), schemaCoder, coders, MAIN_TAG)),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            schemaInfo);
    List<String> out1 = new ArrayList<>();
    OutputReceiver rec1 = new OutputReceiver();
    rec1.addOutput(e -> out1.add(((WindowedValue<String>) e).getValue()));
    rowFn.startBundle(rec1);
    rowFn.processElement(WindowedValues.valueInGlobalWindow("abc"));
    rowFn.finishBundle();
    assertEquals(Collections.singletonList("row:ABC"), out1);

    // 2. MultiOutputReceiver.getRowReceiver
    TupleTag<String> sideTag = new TupleTag<>("side");
    Map<TupleTag<?>, Coder<?>> multiCoders =
        ImmutableMap.of(MAIN_TAG, schemaCoder, sideTag, schemaCoder);
    TestOperationContext opCtx2 =
        TestOperationContext.create(counters, NameContext.create("stage", "sc2", "sc2", "sc2"));
    FastStatelessParDoFn<String, String> multiRowFn =
        newParDoFn(
            options,
            opCtx2,
            counters,
            DoFnInstanceManagers.singleInstance(
                simpleInfo(new SchemaMultiRowDoFn(sideTag), schemaCoder, multiCoders, MAIN_TAG)),
            MAIN_TAG,
            ImmutableMap.of(MAIN_TAG, 0, sideTag, 1),
            DoFnSchemaInformation.create());
    List<String> mainOut = new ArrayList<>();
    List<String> sideOut = new ArrayList<>();
    OutputReceiver mRec = new OutputReceiver();
    mRec.addOutput(e -> mainOut.add(((WindowedValue<String>) e).getValue()));
    OutputReceiver sRec = new OutputReceiver();
    sRec.addOutput(e -> sideOut.add(((WindowedValue<String>) e).getValue()));
    multiRowFn.startBundle(mRec, sRec);
    multiRowFn.processElement(WindowedValues.valueInGlobalWindow("x"));
    multiRowFn.finishBundle();
    assertEquals(Collections.singletonList("mr:x"), mainOut);
    assertEquals(Collections.singletonList("sr:x"), sideOut);

    // 3. DirectWindowedElementFn must be disabled when mainOutputSchemaCoder != null
    DirectWithSchemaFlagDoFn flagged = new DirectWithSchemaFlagDoFn();
    TestOperationContext opCtx3 =
        TestOperationContext.create(counters, NameContext.create("stage", "sc3", "sc3", "sc3"));
    FastStatelessParDoFn<String, String> noDirectFn =
        newParDoFn(
            options,
            opCtx3,
            counters,
            DoFnInstanceManagers.singleInstance(simpleInfo(flagged, schemaCoder, coders, MAIN_TAG)),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            DoFnSchemaInformation.create());
    List<String> out3 = new ArrayList<>();
    OutputReceiver rec3 = new OutputReceiver();
    rec3.addOutput(e -> out3.add(((WindowedValue<String>) e).getValue()));
    noDirectFn.startBundle(rec3);
    noDirectFn.processElement(WindowedValues.valueInGlobalWindow("z"));
    noDirectFn.finishBundle();
    assertFalse(flagged.directCalled.get());
    assertEquals(Collections.singletonList("invoker:z"), out3);
  }

  private static final class NullEmitDoFn extends DoFn<String, String> {
    private final TupleTag<String> sideTag;

    NullEmitDoFn(TupleTag<String> sideTag) {
      this.sideTag = sideTag;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      c.output(null);
      c.output(sideTag, null);
    }
  }

  @Test
  public void testNullElementValues() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();

    // DirectWindowedElementFn emitting elem.withValue(null)
    List<WindowedValue<String>> directOut = new ArrayList<>();
    OutputReceiver dRec = new OutputReceiver();
    dRec.addOutput(e -> directOut.add((WindowedValue<String>) e));
    ParDoOperation directOp =
        createStatelessOp(options, counters, "nullDirect", new InlineMapTestDoFn(s -> null), dRec);
    directOp.start();
    directOp.process(WindowedValues.valueInGlobalWindow(null));
    directOp.finish();
    assertEquals(1, directOut.size());
    assertNull(directOut.get(0).getValue());

    // ProcessContext emitting null to main and side outputs
    TupleTag<String> sideTag = new TupleTag<>("side");
    TestOperationContext opCtx =
        TestOperationContext.create(
            counters, NameContext.create("stage", "nullCtx", "nullCtx", "nullCtx"));
    FastStatelessParDoFn<String, String> ctxFn =
        newParDoFn(
            options,
            opCtx,
            counters,
            DoFnInstanceManagers.singleInstance(stringInfo(new NullEmitDoFn(sideTag))),
            MAIN_TAG,
            ImmutableMap.of(MAIN_TAG, 0, sideTag, 1),
            DoFnSchemaInformation.create());
    List<WindowedValue<String>> mainOut = new ArrayList<>();
    List<WindowedValue<String>> sideOut = new ArrayList<>();
    OutputReceiver mRec = new OutputReceiver();
    mRec.addOutput(e -> mainOut.add((WindowedValue<String>) e));
    OutputReceiver sRec = new OutputReceiver();
    sRec.addOutput(e -> sideOut.add((WindowedValue<String>) e));
    ctxFn.startBundle(mRec, sRec);
    ctxFn.processElement(WindowedValues.valueInGlobalWindow(null));
    ctxFn.finishBundle();
    assertEquals(1, mainOut.size());
    assertNull(mainOut.get(0).getValue());
    assertEquals(1, sideOut.size());
    assertNull(sideOut.get(0).getValue());
  }

  private static final class SkewDoFn extends DoFn<String, String> {
    private final @Nullable Duration initialSkew;
    private final @Nullable Duration startBundleSkew;
    private @Nullable Duration currentSkew;
    private final long shiftMillis;
    private final boolean useDirectOutput;
    private final @Nullable TupleTag<String> sideTag;

    SkewDoFn(
        @Nullable Duration initialSkew,
        @Nullable Duration startBundleSkew,
        long shiftMillis,
        boolean useDirectOutput,
        @Nullable TupleTag<String> sideTag) {
      this.initialSkew = initialSkew;
      this.startBundleSkew = startBundleSkew;
      this.currentSkew = initialSkew;
      this.shiftMillis = shiftMillis;
      this.useDirectOutput = useDirectOutput;
      this.sideTag = sideTag;
    }

    @Override
    @SuppressWarnings("deprecation")
    public Duration getAllowedTimestampSkew() {
      return currentSkew;
    }

    @StartBundle
    public void startBundle() {
      currentSkew = startBundleSkew != null ? startBundleSkew : initialSkew;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      if (useDirectOutput) {
        if (sideTag != null) {
          c.output(sideTag, c.element());
        } else {
          c.output(c.element());
        }
      } else {
        Instant target = c.timestamp().plus(Duration.millis(shiftMillis));
        if (sideTag != null) {
          c.outputWithTimestamp(sideTag, c.element(), target);
        } else {
          c.outputWithTimestamp(c.element(), target);
        }
      }
    }
  }

  private static void runSkew(
      DoFn<String, String> fn, Instant elemTs, @Nullable TupleTag<String> sideTag)
      throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    TestOperationContext opCtx =
        TestOperationContext.create(counters, NameContext.create("stage", "skew", "skew", "skew"));
    Map<TupleTag<?>, Integer> tags =
        sideTag != null
            ? ImmutableMap.of(MAIN_TAG, 0, sideTag, 1)
            : Collections.singletonMap(MAIN_TAG, 0);
    FastStatelessParDoFn<String, String> parDoFn =
        newParDoFn(
            options,
            opCtx,
            counters,
            DoFnInstanceManagers.singleInstance(stringInfo(fn)),
            MAIN_TAG,
            tags,
            DoFnSchemaInformation.create());
    Receiver[] recs =
        sideTag != null
            ? new Receiver[] {new OutputReceiver(), new OutputReceiver()}
            : new Receiver[] {new OutputReceiver()};
    parDoFn.startBundle(recs);
    try {
      parDoFn.processElement(WindowedValues.timestampedValueInGlobalWindow("v", elemTs));
      parDoFn.finishBundle();
    } catch (Exception e) {
      parDoFn.abort();
      throw e;
    }
  }

  @Test
  public void testTimestampSkewValidationAndNullSkew() throws Exception {
    Instant base = new Instant(10_000L);
    TupleTag<String> sideTag = new TupleTag<>("side");

    // Valid backward shift within allowed skew (refreshed in @StartBundle).
    runSkew(new SkewDoFn(Duration.ZERO, Duration.millis(500), -500, false, null), base, null);
    runSkew(new SkewDoFn(Duration.millis(500), null, -200, false, sideTag), base, sideTag);

    // Out-of-bounds backward shift rejected with IllegalArgumentException.
    UserCodeException tooEarly =
        assertThrows(
            UserCodeException.class,
            () -> runSkew(new SkewDoFn(Duration.millis(100), null, -101, false, null), base, null));
    assertTrue(tooEarly.getCause() instanceof IllegalArgumentException);

    // Null skew normalized to Duration.ZERO (throws IllegalArgumentException, not NPE).
    UserCodeException nullSkewErr =
        assertThrows(
            UserCodeException.class,
            () -> runSkew(new SkewDoFn(null, null, -1, false, null), base, null));
    assertTrue(nullSkewErr.getCause() instanceof IllegalArgumentException);

    // Negative skew rejected even on output(OutputT) and output(sideTag, T) with unchanged OTel.
    UserCodeException negMain =
        assertThrows(
            UserCodeException.class,
            () -> runSkew(new SkewDoFn(Duration.millis(-1), null, 0, true, null), base, null));
    assertTrue(negMain.getCause() instanceof IllegalArgumentException);

    UserCodeException negSide =
        assertThrows(
            UserCodeException.class,
            () ->
                runSkew(new SkewDoFn(Duration.millis(-1), null, 0, true, sideTag), base, sideTag));
    assertTrue(negSide.getCause() instanceof IllegalArgumentException);

    // Timestamp past TIMESTAMP_MAX_VALUE rejected on output(OutputT) and outputWithTimestamp.
    Instant pastMax = BoundedWindow.TIMESTAMP_MAX_VALUE.plus(Duration.millis(1L));
    UserCodeException pastMaxErr =
        assertThrows(
            UserCodeException.class,
            () -> runSkew(new SkewDoFn(Duration.ZERO, null, 0, true, null), pastMax, null));
    assertTrue(pastMaxErr.getCause() instanceof IllegalArgumentException);
  }

  private static final class BadTagDoFn extends DoFn<String, String> {
    enum Mode {
      UNKNOWN_OUTPUT,
      NULL_OUTPUT,
      NULL_WINDOWED,
      NULL_FINISH_BUNDLE
    }

    private final Mode mode;
    private final TupleTag<String> unknownTag = new TupleTag<>("unknown");

    BadTagDoFn(Mode mode) {
      this.mode = mode;
    }

    @ProcessElement
    public void process(ProcessContext c) {
      switch (mode) {
        case UNKNOWN_OUTPUT:
          c.output(unknownTag, "x");
          break;
        case NULL_OUTPUT:
          c.output((TupleTag<String>) null, "x");
          break;
        case NULL_WINDOWED:
          c.outputWindowedValue((TupleTag<String>) null, WindowedValues.valueInGlobalWindow("x"));
          break;
        case NULL_FINISH_BUNDLE:
          break;
      }
    }

    @FinishBundle
    public void finish(FinishBundleContext c) {
      if (mode == Mode.NULL_FINISH_BUNDLE) {
        c.output((TupleTag<String>) null, "x", Instant.EPOCH, GlobalWindow.INSTANCE);
      }
    }
  }

  @Test
  public void testUnknownAndNullOutputTagsWithNullHostileMap() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    Map<TupleTag<?>, Integer> nullHostile = new ConcurrentHashMap<>();
    nullHostile.put(MAIN_TAG, 0);

    for (BadTagDoFn.Mode mode : BadTagDoFn.Mode.values()) {
      TestOperationContext opCtx =
          TestOperationContext.create(
              counters, NameContext.create("stage", "tag-" + mode, "tag-" + mode, "tag-" + mode));
      FastStatelessParDoFn<String, String> fn =
          newParDoFn(
              options,
              opCtx,
              counters,
              DoFnInstanceManagers.singleInstance(stringInfo(new BadTagDoFn(mode))),
              MAIN_TAG,
              nullHostile,
              DoFnSchemaInformation.create());
      fn.startBundle(new OutputReceiver());
      UserCodeException err;
      if (mode == BadTagDoFn.Mode.NULL_FINISH_BUNDLE) {
        fn.processElement(WindowedValues.valueInGlobalWindow("v"));
        err = assertThrows(UserCodeException.class, fn::finishBundle);
      } else {
        err =
            assertThrows(
                UserCodeException.class,
                () -> fn.processElement(WindowedValues.valueInGlobalWindow("v")));
      }
      fn.abort();
      if (mode == BadTagDoFn.Mode.NULL_OUTPUT) {
        assertTrue(err.getCause() instanceof NullPointerException);
      } else {
        assertTrue(
            "Expected IllegalArgumentException for " + mode + ", got " + err.getCause(),
            err.getCause() instanceof IllegalArgumentException);
        assertThat(err.getCause().getMessage(), containsString("Unknown output tag"));
      }
    }
  }

  private static final class LifecycleFinalizerDoFn extends DoFn<String, String> {
    private final TupleTag<String> sideTag;
    final AtomicInteger startCount = new AtomicInteger();
    final AtomicInteger finishCount = new AtomicInteger();
    final AtomicReference<ExecutionStateTracker.ExecutionState> startState =
        new AtomicReference<>();
    final AtomicReference<ExecutionStateTracker.ExecutionState> processState =
        new AtomicReference<>();
    private final @Nullable ExecutionStateTracker tracker;

    LifecycleFinalizerDoFn(TupleTag<String> sideTag, @Nullable ExecutionStateTracker tracker) {
      this.sideTag = sideTag;
      this.tracker = tracker;
    }

    @StartBundle
    public void start(StartBundleContext c, BundleFinalizer finalizer) {
      startCount.incrementAndGet();
      assertTrue(c.getPipelineOptions() != null);
      if (tracker != null) {
        startState.set(tracker.getCurrentState());
      }
      finalizer.afterBundleCommit(Instant.EPOCH, () -> {});
    }

    @ProcessElement
    public void process(
        @Element String element, DoFn.OutputReceiver<String> out, BundleFinalizer finalizer) {
      if (tracker != null) {
        processState.set(tracker.getCurrentState());
      }
      finalizer.afterBundleCommit(Instant.EPOCH, () -> {});
      out.builder("built:" + element).output();
    }

    @FinishBundle
    public void finish(FinishBundleContext c, BundleFinalizer finalizer) {
      finishCount.incrementAndGet();
      finalizer.afterBundleCommit(Instant.EPOCH, () -> {});
      c.output("fin-main", Instant.EPOCH, GlobalWindow.INSTANCE);
      c.output(sideTag, "fin-side", Instant.EPOCH, GlobalWindow.INSTANCE);
    }
  }

  private static final class TrackingInstanceManager implements DoFnInstanceManager {
    private final DoFnInfo<?, ?> info;
    private final @Nullable ExecutionStateTracker tracker;
    final AtomicInteger getCount = new AtomicInteger();
    final AtomicInteger completeCount = new AtomicInteger();
    final AtomicInteger abortCount = new AtomicInteger();
    final AtomicReference<ExecutionStateTracker.ExecutionState> getState = new AtomicReference<>();
    final AtomicBoolean throwOnAbort = new AtomicBoolean();

    TrackingInstanceManager(DoFnInfo<?, ?> info, @Nullable ExecutionStateTracker tracker) {
      this.info = info;
      this.tracker = tracker;
    }

    @Override
    public DoFnInfo<?, ?> peek() {
      return info;
    }

    @Override
    public DoFnInfo<?, ?> get() {
      getCount.incrementAndGet();
      if (tracker != null) {
        getState.set(tracker.getCurrentState());
      }
      return info;
    }

    @Override
    public void complete(DoFnInfo<?, ?> fnInfo) {
      completeCount.incrementAndGet();
    }

    @Override
    public void abort(@Nullable DoFnInfo<?, ?> fnInfo) {
      abortCount.incrementAndGet();
      if (throwOnAbort.get()) {
        throw new RuntimeException("teardown-boom");
      }
    }
  }

  @Test
  public void testEmptyBundleLazyInitStartStateAndBundleFinalizer() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    ExecutionStateTracker tracker = ExecutionStateTracker.newForTest();
    TupleTag<String> sideTag = new TupleTag<>("side");

    // 1. Empty bundle must NOT call doFnInstanceManager.get() even when !hasBundleLifecycle.
    TrackingInstanceManager statelessMgr =
        new TrackingInstanceManager(stringInfo(new SimpleStatelessDoFn()), tracker);
    TestOperationContext emptyCtx =
        TestOperationContext.create(
            counters,
            NameContext.create("stage", "empty", "empty", "empty"),
            new MetricsContainerImpl("empty"),
            tracker);
    FastStatelessParDoFn<String, String> emptyFn =
        newParDoFn(
            options,
            emptyCtx,
            counters,
            statelessMgr,
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            DoFnSchemaInformation.create());
    emptyFn.startBundle(new OutputReceiver());
    emptyFn.finishBundle();
    assertEquals(0, statelessMgr.getCount.get());

    // 2. Lazy init wraps both doFnInstanceManager.get() and @StartBundle in start state,
    // and passes BundleFinalizer + emits FinishBundle main/side outputs.
    LifecycleFinalizerDoFn lifecycleDoFn = new LifecycleFinalizerDoFn(sideTag, tracker);
    TrackingInstanceManager lifecycleMgr =
        new TrackingInstanceManager(stringInfo(lifecycleDoFn), tracker);
    TestOperationContext lcCtx =
        TestOperationContext.create(
            counters,
            NameContext.create("stage", "lc", "lc", "lc"),
            new MetricsContainerImpl("lc"),
            tracker);
    AtomicInteger finalized = new AtomicInteger();
    DataflowExecutionContext.DataflowStepContext realStep =
        BatchModeExecutionContext.forTesting(options, counters, "stage").getStepContext(lcCtx);
    DataflowExecutionContext.DataflowStepContext userStep =
        mock(
            DataflowExecutionContext.DataflowStepContext.class,
            inv -> {
              if (inv.getMethod().getName().equals("bundleFinalizer")) {
                return (DoFn.BundleFinalizer) (expiry, cb) -> finalized.incrementAndGet();
              }
              return inv.getMethod().invoke(realStep, inv.getArguments());
            });
    DataflowExecutionContext.DataflowStepContext wrappedStep =
        mock(
            DataflowExecutionContext.DataflowStepContext.class,
            inv ->
                inv.getMethod().getName().equals("namespacedToUser")
                    ? userStep
                    : inv.getMethod().invoke(realStep, inv.getArguments()));

    FastStatelessParDoFn<String, String> lcFn =
        new FastStatelessParDoFn<>(
            options,
            lifecycleMgr,
            MAIN_TAG,
            ImmutableMap.of(MAIN_TAG, 0, sideTag, 1),
            wrappedStep,
            lcCtx,
            DoFnSchemaInformation.create());
    List<String> mainOut = new ArrayList<>();
    List<String> sideOut = new ArrayList<>();
    OutputReceiver mRec = new OutputReceiver();
    mRec.addOutput(e -> mainOut.add(((WindowedValue<String>) e).getValue()));
    OutputReceiver sRec = new OutputReceiver();
    sRec.addOutput(e -> sideOut.add(((WindowedValue<String>) e).getValue()));
    ParDoOperation op = new ParDoOperation(lcFn, new OutputReceiver[] {mRec, sRec}, lcCtx);
    op.start();
    assertEquals(0, lifecycleMgr.getCount.get());
    op.process(WindowedValues.valueInGlobalWindow("hi"));
    op.finish();

    assertEquals(1, lifecycleMgr.getCount.get());
    assertEquals(1, lifecycleDoFn.startCount.get());
    assertEquals(1, lifecycleDoFn.finishCount.get());
    assertEquals(lcCtx.getStartState(), lifecycleMgr.getState.get());
    assertEquals(lcCtx.getStartState(), lifecycleDoFn.startState.get());
    assertEquals(lcCtx.getProcessState(), lifecycleDoFn.processState.get());
    assertEquals(3, finalized.get());
    assertEquals(Arrays.asList("built:hi", "fin-main"), mainOut);
    assertEquals(Collections.singletonList("fin-side"), sideOut);
  }

  @Test
  public void testAbortResetsStateWhenInstanceManagerThrowsAndPreventsDoubleStart()
      throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    TupleTag<String> sideTag = new TupleTag<>("side");

    for (boolean withLifecycle : new boolean[] {false, true}) {
      LifecycleFinalizerDoFn lcDoFn = new LifecycleFinalizerDoFn(sideTag, null);
      DoFn<String, String> doFn = withLifecycle ? lcDoFn : new SimpleStatelessDoFn();
      TrackingInstanceManager mgr = new TrackingInstanceManager(stringInfo(doFn), null);
      mgr.throwOnAbort.set(true);
      TestOperationContext opCtx =
          TestOperationContext.create(
              counters,
              NameContext.create(
                  "stage", "abort-" + withLifecycle, "abort-" + withLifecycle, "abort"));
      DataflowExecutionContext.DataflowStepContext realStep =
          BatchModeExecutionContext.forTesting(options, counters, "stage").getStepContext(opCtx);
      DataflowExecutionContext.DataflowStepContext userStep =
          mock(
              DataflowExecutionContext.DataflowStepContext.class,
              inv ->
                  inv.getMethod().getName().equals("bundleFinalizer")
                      ? (DoFn.BundleFinalizer) (expiry, cb) -> {}
                      : inv.getMethod().invoke(realStep, inv.getArguments()));
      DataflowExecutionContext.DataflowStepContext wrappedStep =
          mock(
              DataflowExecutionContext.DataflowStepContext.class,
              inv ->
                  inv.getMethod().getName().equals("namespacedToUser")
                      ? userStep
                      : inv.getMethod().invoke(realStep, inv.getArguments()));
      FastStatelessParDoFn<String, String> parDoFn =
          new FastStatelessParDoFn<>(
              options,
              mgr,
              MAIN_TAG,
              ImmutableMap.of(MAIN_TAG, 0, sideTag, 1),
              wrappedStep,
              opCtx,
              DoFnSchemaInformation.create());

      parDoFn.startBundle(new OutputReceiver(), new OutputReceiver());
      parDoFn.processElement(WindowedValues.valueInGlobalWindow("first"));
      assertThrows(
          IllegalStateException.class,
          () -> parDoFn.startBundle(new OutputReceiver(), new OutputReceiver()));

      RuntimeException abortErr = assertThrows(RuntimeException.class, parDoFn::abort);
      assertEquals("teardown-boom", abortErr.getMessage());

      // State must be reset so reusing the operation acquires a fresh instance and runs
      // @StartBundle.
      mgr.throwOnAbort.set(false);
      parDoFn.startBundle(new OutputReceiver(), new OutputReceiver());
      parDoFn.processElement(WindowedValues.valueInGlobalWindow("second"));
      parDoFn.finishBundle();
      assertEquals(2, mgr.getCount.get());
      assertEquals(1, mgr.completeCount.get());
      if (withLifecycle) {
        assertEquals(2, lcDoFn.startCount.get());
      }
    }
  }

  private static final class OtelObserveDoFn extends DoFn<String, String> {
    final AtomicReference<Context> observed = new AtomicReference<>();

    @ProcessElement
    public void process(@Element String e, DoFn.OutputReceiver<String> out) {
      observed.set(Context.current());
      out.output(e);
    }
  }

  @Test
  public void testAmbientOtelContextIsolatedOnUntracedElements() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    Context ambient = Context.root().with(OTEL_TEST_KEY, "leaked-ambient");

    // 1. FastProcessContext path
    OtelObserveDoFn obsFn = new OtelObserveDoFn();
    List<WindowedValue<String>> ctxOut = new ArrayList<>();
    OutputReceiver ctxRec = new OutputReceiver();
    ctxRec.addOutput(e -> ctxOut.add((WindowedValue<String>) e));
    TestOperationContext opCtx =
        TestOperationContext.create(
            counters, NameContext.create("stage", "otel1", "otel1", "otel1"));
    FastStatelessParDoFn<String, String> parDoFn =
        newParDoFn(
            options,
            opCtx,
            counters,
            DoFnInstanceManagers.singleInstance(stringInfo(obsFn)),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            DoFnSchemaInformation.create());
    parDoFn.startBundle(ctxRec);
    try (Scope ignored = ambient.makeCurrent()) {
      parDoFn.processElement(WindowedValues.valueInGlobalWindow("untraced"));
    }
    parDoFn.finishBundle();
    assertEquals(Context.root(), obsFn.observed.get());
    assertNull(ctxOut.get(0).getOpenTelemetryContext());
    assertEquals("leaked-ambient", ambient.get(OTEL_TEST_KEY));

    // 2. DirectWindowedElementFn path
    AtomicReference<Context> directObserved = new AtomicReference<>();
    List<WindowedValue<String>> directOut = new ArrayList<>();
    OutputReceiver dRec = new OutputReceiver();
    dRec.addOutput(e -> directOut.add((WindowedValue<String>) e));
    InlineMapTestDoFn directFn =
        new InlineMapTestDoFn(
            s -> {
              directObserved.set(Context.current());
              return s;
            });
    TestOperationContext opCtx2 =
        TestOperationContext.create(
            counters, NameContext.create("stage", "otel2", "otel2", "otel2"));
    FastStatelessParDoFn<String, String> directParDo =
        newParDoFn(
            options,
            opCtx2,
            counters,
            DoFnInstanceManagers.singleInstance(stringInfo(directFn)),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            DoFnSchemaInformation.create());
    directParDo.startBundle(dRec);
    try (Scope ignored = ambient.makeCurrent()) {
      directParDo.processElement(WindowedValues.valueInGlobalWindow("untraced"));
    }
    directParDo.finishBundle();
    assertEquals(Context.root(), directObserved.get());
    assertNull(directOut.get(0).getOpenTelemetryContext());
  }

  private static final class EmptyWindowEmitDoFn extends DoFn<String, String> {
    private final TupleTag<String> sideTag;
    private final boolean changeOtel;

    EmptyWindowEmitDoFn(TupleTag<String> sideTag, boolean changeOtel) {
      this.sideTag = sideTag;
      this.changeOtel = changeOtel;
    }

    @ProcessElement
    public void process(ProcessContext c, MultiOutputReceiver multi) {
      Runnable emit =
          () -> {
            c.output("m:" + c.element());
            c.output(sideTag, "s:" + c.element());
            multi.get(sideTag).output("ms:" + c.element());
          };
      if (changeOtel) {
        try (Scope ignored = Context.root().with(OTEL_TEST_KEY, "child").makeCurrent()) {
          emit.run();
        }
      } else {
        emit.run();
      }
    }
  }

  @SuppressWarnings("MustBeClosedChecker")
  private static Scope openChildOtelScope() {
    return Context.root().with(OTEL_TEST_KEY, "child").makeCurrent();
  }

  @Test
  public void testValueInEmptyWindowsPreservedAcrossOutputPaths() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    CounterSet counters = new CounterSet();
    TupleTag<String> sideTag = new TupleTag<>("side");

    for (boolean changeOtel : new boolean[] {false, true}) {
      TestOperationContext opCtx =
          TestOperationContext.create(
              counters, NameContext.create("stage", "ew-" + changeOtel, "ew", "ew"));
      FastStatelessParDoFn<String, String> fn =
          newParDoFn(
              options,
              opCtx,
              counters,
              DoFnInstanceManagers.singleInstance(
                  stringInfo(new EmptyWindowEmitDoFn(sideTag, changeOtel))),
              MAIN_TAG,
              ImmutableMap.of(MAIN_TAG, 0, sideTag, 1),
              DoFnSchemaInformation.create());
      List<WindowedValue<String>> mainOut = new ArrayList<>();
      List<WindowedValue<String>> sideOut = new ArrayList<>();
      OutputReceiver mRec = new OutputReceiver();
      mRec.addOutput(e -> mainOut.add((WindowedValue<String>) e));
      OutputReceiver sRec = new OutputReceiver();
      sRec.addOutput(e -> sideOut.add((WindowedValue<String>) e));
      fn.startBundle(mRec, sRec);
      fn.processElement(new ValueInEmptyWindows<>("x"));
      fn.finishBundle();
      assertEquals(1, mainOut.size());
      assertTrue(mainOut.get(0).getWindows().isEmpty());
      assertEquals("m:x", mainOut.get(0).getValue());
      assertEquals(2, sideOut.size());
      assertTrue(sideOut.get(0).getWindows().isEmpty());
      assertTrue(sideOut.get(1).getWindows().isEmpty());
    }

    // outputRowReceiver on ValueInEmptyWindows
    SchemaCoder<String> schemaCoder = stringSchemaCoder();
    DoFnSchemaInformation rowSchemaInfo = mock(DoFnSchemaInformation.class);
    when(rowSchemaInfo.getElementConverters())
        .thenReturn(
            Collections.singletonList(
                (SerializableFunction<String, Object>)
                    s -> Row.withSchema(STR_SCHEMA).addValue(s).build()));
    TestOperationContext rowCtx =
        TestOperationContext.create(counters, NameContext.create("stage", "ewr", "ewr", "ewr"));
    FastStatelessParDoFn<String, String> rowParDo =
        newParDoFn(
            options,
            rowCtx,
            counters,
            DoFnInstanceManagers.singleInstance(
                simpleInfo(
                    new SchemaRowAndFieldDoFn(),
                    schemaCoder,
                    Collections.singletonMap(MAIN_TAG, schemaCoder),
                    MAIN_TAG)),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            rowSchemaInfo);
    List<WindowedValue<String>> rOut = new ArrayList<>();
    OutputReceiver rRec = new OutputReceiver();
    rRec.addOutput(e -> rOut.add((WindowedValue<String>) e));
    rowParDo.startBundle(rRec);
    rowParDo.processElement(new ValueInEmptyWindows<>("z"));
    rowParDo.finishBundle();
    assertEquals(1, rOut.size());
    assertTrue(rOut.get(0).getWindows().isEmpty());
    assertEquals("row:z", rOut.get(0).getValue());

    // DirectWindowedElementFn on ValueInEmptyWindows (including when OTel changes during direct
    // invocation)
    TestOperationContext opCtx =
        TestOperationContext.create(counters, NameContext.create("stage", "ewd", "ewd", "ewd"));
    AtomicReference<Scope> leakedScope = new AtomicReference<>();
    DoFn<String, String> directEmptyFn =
        new InlineMapTestDoFn(
            s -> {
              leakedScope.set(openChildOtelScope());
              return s + "-d";
            });
    FastStatelessParDoFn<String, String> directParDo =
        newParDoFn(
            options,
            opCtx,
            counters,
            DoFnInstanceManagers.singleInstance(stringInfo(directEmptyFn)),
            MAIN_TAG,
            Collections.singletonMap(MAIN_TAG, 0),
            DoFnSchemaInformation.create());
    List<WindowedValue<String>> dOut = new ArrayList<>();
    OutputReceiver dRec = new OutputReceiver();
    dRec.addOutput(e -> dOut.add((WindowedValue<String>) e));
    directParDo.startBundle(dRec);
    try {
      directParDo.processElement(new ValueInEmptyWindows<>("y"));
    } finally {
      if (leakedScope.get() != null) {
        leakedScope.get().close();
      }
    }
    directParDo.finishBundle();
    assertEquals(1, dOut.size());
    assertTrue(dOut.get(0).getWindows().isEmpty());
    assertEquals("y-d", dOut.get(0).getValue());
  }

  @Test
  public void testStackTraceUtilTruncatesAtFastStatelessParDoFn() {
    StackTraceElement[] trace =
        new StackTraceElement[] {
          new StackTraceElement("com.example.UserFn", "process", "UserFn.java", 42),
          new StackTraceElement(
              FastStatelessParDoFn.class.getName(),
              "processElement",
              "FastStatelessParDoFn.java",
              250),
          new StackTraceElement(
              ParDoOperation.class.getName(), "process", "ParDoOperation.java", 50),
        };
    String formatted = StackTraceUtil.getStackTraceForLullMessage(trace);
    assertThat(formatted, containsString("com.example.UserFn.process"));
    assertThat(formatted, not(containsString(FastStatelessParDoFn.class.getName())));
    assertThat(formatted, not(containsString(ParDoOperation.class.getName())));
  }
}
