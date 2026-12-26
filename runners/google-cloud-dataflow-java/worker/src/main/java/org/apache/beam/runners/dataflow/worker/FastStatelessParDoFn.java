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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.io.Closeable;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.runners.dataflow.options.DataflowPipelineDebugOptions;
import org.apache.beam.runners.dataflow.worker.counters.Counter;
import org.apache.beam.runners.dataflow.worker.counters.CounterFactory;
import org.apache.beam.runners.dataflow.worker.counters.CounterName;
import org.apache.beam.runners.dataflow.worker.util.common.worker.ElementCounter;
import org.apache.beam.runners.dataflow.worker.util.common.worker.OutputReceiver;
import org.apache.beam.runners.dataflow.worker.util.common.worker.ParDoFn;
import org.apache.beam.runners.dataflow.worker.util.common.worker.Receiver;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.state.State;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerMap;
import org.apache.beam.sdk.transforms.DirectWindowedElementFn;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.BundleFinalizer;
import org.apache.beam.sdk.transforms.DoFn.MultiOutputReceiver;
import org.apache.beam.sdk.transforms.DoFnOutputReceivers;
import org.apache.beam.sdk.transforms.DoFnSchemaInformation;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.reflect.DoFnInvoker;
import org.apache.beam.sdk.transforms.reflect.DoFnInvokers;
import org.apache.beam.sdk.transforms.reflect.DoFnSignature;
import org.apache.beam.sdk.transforms.reflect.DoFnSignatures;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.transforms.splittabledofn.WatermarkEstimator;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.util.DoFnInfo;
import org.apache.beam.sdk.util.OutputBuilderSupplier;
import org.apache.beam.sdk.util.SystemDoFnInternal;
import org.apache.beam.sdk.util.UserCodeException;
import org.apache.beam.sdk.util.WindowedValueReceiver;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.joda.time.format.PeriodFormat;

/**
 * Specialized flat-stack {@link ParDoFn} for stateless, non-side-input, non-window-observing {@link
 * DoFn}s. Collapses the 12-to-16-frame {@code SimpleParDoFn -> SimpleDoFnRunner ->
 * DoFnProcessContext -> WindowedContextOutputReceiver -> SimpleParDoFnHelpers} adapter chain down
 * to a reusable context with direct receiver dispatch (and direct element invocation for pure
 * {@link DirectWindowedElementFn} {@code MapElements}/{@code Filter} transforms).
 *
 * <p>Rather than delegate through the usual chain of classes, here we directly invoke the elements
 * as we don't need much of the functionality in those classes for such simple functions.
 */
@SuppressWarnings({"rawtypes", "unchecked", "nullness"})
final class FastStatelessParDoFn<InputT, OutputT>
    extends SimpleParDoFn<InputT, OutputT, BoundedWindow> {
  private static final String COUNTER_NAME = "per-element-output-count";
  private static final long MIN_TIMESTAMP_MILLIS = BoundedWindow.TIMESTAMP_MIN_VALUE.getMillis();
  private static final long MAX_TIMESTAMP_MILLIS = BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis();

  private final PipelineOptions options;
  private final DoFnInstanceManager doFnInstanceManager;
  private final TupleTag<OutputT> mainOutputTag;
  private final Map<TupleTag<?>, Integer> outputTupleTagsToReceiverIndices;
  private final DataflowExecutionContext.DataflowStepContext stepContext;
  private final DataflowExecutionContext.DataflowStepContext userStepContext;
  private final DataflowOperationContext operationContext;
  private final DoFnSchemaInformation doFnSchemaInformation;
  private final boolean isStreaming;
  private final boolean hasBundleLifecycle;
  private final @Nullable Counter<Long, CounterFactory.CounterDistribution> outputsPerElemCounter;
  private long currentElemOutputs;

  // Per-bundle state
  private Receiver @Nullable [] receivers;
  private @Nullable Receiver mainReceiver;
  private @Nullable Map<TupleTag<?>, OutputReceiver> undeclaredOutputs;
  private @Nullable DoFnInfo<InputT, OutputT> fnInfo;
  private @Nullable DoFn<InputT, OutputT> fn;
  private @Nullable DoFnInvoker<InputT, OutputT> invoker;
  private boolean isSystemDoFn;
  private boolean bundleStarted;
  private @Nullable SchemaCoder<OutputT> mainOutputSchemaCoder;
  private @Nullable DirectWindowedElementFn<InputT, OutputT> directFn;
  private @Nullable FastProcessContext processContext;
  // Cached on bundle initialization and refreshed after @StartBundle (matching SimpleDoFnRunner).
  private Duration allowedTimestampSkew = Duration.ZERO;
  private long allowedTimestampSkewMillis;

  static boolean canUse(
      PipelineOptions options,
      DoFnInfo<?, ?> doFnInfo,
      boolean hasSideInputs,
      DoFnRunnerFactory runnerFactory) {
    if (hasSideInputs || runnerFactory != SimpleDoFnRunnerFactory.INSTANCE) {
      return false;
    }
    List<String> experiments = options.as(DataflowPipelineDebugOptions.class).getExperiments();
    if (experiments != null && experiments.contains("disable_fast_fused_execution")) {
      return false;
    }
    DoFn<?, ?> fn = doFnInfo.getDoFn();
    DoFnSignature sig = DoFnSignatures.getSignature(fn.getClass());
    return sig.stateDeclarations().isEmpty()
        && sig.timerDeclarations().isEmpty()
        && sig.timerFamilyDeclarations().isEmpty()
        && !sig.processElement().isSplittable()
        && !sig.processElement().observesWindow()
        && sig.onWindowExpiration() == null;
  }

  FastStatelessParDoFn(
      PipelineOptions options,
      DoFnInstanceManager doFnInstanceManager,
      TupleTag<OutputT> mainOutputTag,
      Map<TupleTag<?>, Integer> outputTupleTagsToReceiverIndices,
      DataflowExecutionContext.DataflowStepContext stepContext,
      DataflowOperationContext operationContext,
      DoFnSchemaInformation doFnSchemaInformation) {
    super();
    checkArgument(!outputTupleTagsToReceiverIndices.isEmpty(), "expected at least one output");
    this.options = options;
    this.doFnInstanceManager = doFnInstanceManager;
    this.mainOutputTag = mainOutputTag;
    this.outputTupleTagsToReceiverIndices = outputTupleTagsToReceiverIndices;
    this.stepContext = stepContext;
    this.userStepContext = stepContext.namespacedToUser();
    this.operationContext = operationContext;
    this.doFnSchemaInformation = doFnSchemaInformation;
    this.isStreaming = options.as(StreamingOptions.class).isStreaming();

    DoFnInfo<?, ?> peekInfo;
    try {
      peekInfo = doFnInstanceManager.peek();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    DoFnSignature sig = DoFnSignatures.getSignature(peekInfo.getDoFn().getClass());
    this.hasBundleLifecycle = sig.startBundle() != null || sig.finishBundle() != null;

    List<String> experiments = options.as(DataflowPipelineDebugOptions.class).getExperiments();
    if (experiments != null
        && experiments.contains(SimpleParDoFnHelpers.OUTPUTS_PER_ELEMENT_EXPERIMENT)) {
      this.outputsPerElemCounter =
          operationContext
              .counterFactory()
              .distribution(
                  CounterName.named(COUNTER_NAME).withOriginalName(stepContext.getNameContext()));
    } else {
      this.outputsPerElemCounter = null;
    }
  }

  @Override
  public void startBundle(Receiver... receivers) throws Exception {
    checkState(
        fnInfo == null && !bundleStarted, "bundle already started (or not properly finished)");
    checkArgument(
        receivers.length == outputTupleTagsToReceiverIndices.size(),
        "unexpected number of receivers for DoFn");
    this.receivers = receivers;
    Integer mainIdx = outputTupleTagsToReceiverIndices.get(mainOutputTag);
    this.mainReceiver = mainIdx != null ? receivers[mainIdx] : null;
  }

  private void lazyStartBundle() throws Exception {
    try (Closeable start = operationContext.enterStart()) {
      initializeBundleState();
    }
  }

  private void initializeBundleState() throws Exception {
    checkState(fnInfo == null, "bundle already started (or not properly finished)");
    fnInfo = (DoFnInfo<InputT, OutputT>) doFnInstanceManager.get();
    fn = fnInfo.getDoFn();
    invoker = DoFnInvokers.invokerFor(fn);
    isSystemDoFn = invoker.getClass().isAnnotationPresent(SystemDoFnInternal.class);
    refreshAllowedTimestampSkew();

    Map<TupleTag<?>, Coder<?>> outputCoders = fnInfo.getOutputCoders();
    if (outputCoders != null && !outputCoders.isEmpty()) {
      Coder<OutputT> outCoder = (Coder<OutputT>) outputCoders.get(mainOutputTag);
      mainOutputSchemaCoder =
          (outCoder instanceof SchemaCoder) ? (SchemaCoder<OutputT>) outCoder : null;
    } else {
      mainOutputSchemaCoder = null;
    }

    directFn =
        (fn instanceof DirectWindowedElementFn && mainOutputSchemaCoder == null)
            ? (DirectWindowedElementFn<InputT, OutputT>) fn
            : null;
    if (directFn == null) {
      processContext = new FastProcessContext();
    }

    if (hasBundleLifecycle) {
      invokeStartBundle();
      refreshAllowedTimestampSkew();
    }
    bundleStarted = true;
  }

  @SuppressWarnings("deprecation") // Allowed skew is deprecated for users, but must be respected.
  private void refreshAllowedTimestampSkew() {
    Duration rawSkew = fn.getAllowedTimestampSkew();
    this.allowedTimestampSkew = rawSkew != null ? rawSkew : Duration.ZERO;
    this.allowedTimestampSkewMillis = this.allowedTimestampSkew.getMillis();
  }

  private void invokeStartBundle() {
    try {
      invoker.invokeStartBundle(new StartBundleContextProvider());
    } catch (Exception e) {
      throw UserCodeException.wrapIf(!isSystemDoFn, e);
    }
  }

  @Override
  public void processElement(Object untypedElem) throws Exception {
    if (!bundleStarted) {
      lazyStartBundle();
    }
    if (outputsPerElemCounter != null) {
      currentElemOutputs = 0;
    }

    WindowedValue<InputT> elem = (WindowedValue<InputT>) untypedElem;
    Context otel = elem.getOpenTelemetryContext();
    Context desiredOtel = otel != null ? otel : Context.root();
    if (desiredOtel != Context.current()) {
      processElementWithOtel(elem, desiredOtel);
    } else if (directFn != null) {
      processDirect(elem);
    } else {
      FastProcessContext ctx = processContext;
      WindowedValue<InputT> prev = ctx.elem;
      ctx.elem = elem;
      try {
        invoker.invokeProcessElement(ctx);
      } catch (Exception e) {
        throw UserCodeException.wrapIf(!isSystemDoFn, e);
      } finally {
        ctx.elem = prev;
      }
    }

    if (outputsPerElemCounter != null) {
      outputsPerElemCounter.addValue(currentElemOutputs);
    }
  }

  private static boolean hasChangedOtel(WindowedValue<?> elem) {
    Context currentOtel = Context.current();
    Context elemOtel = elem.getOpenTelemetryContext();
    return currentOtel != elemOtel && !(currentOtel == Context.root() && elemOtel == null);
  }

  private static <T> WindowedValue<T> outputValueWithCurrentContext(
      WindowedValue<?> template, T output) {
    // Preserve ValueInEmptyWindows / legacy zero-window elements without triggering non-empty
    // window validation (matching SimpleDoFnRunner.DoFnProcessContext).
    return (WindowedValues.singleWindowOrNull(template) == null && template.getWindows().isEmpty())
        ? template.withValue(output)
        : WindowedValues.ofWithCurrentContext(template, output);
  }

  private boolean isValidOutputTag(@Nullable TupleTag<?> tag) {
    return tag != null
        && (mainOutputTag.equals(tag) || outputTupleTagsToReceiverIndices.containsKey(tag));
  }

  private void processElementWithOtel(WindowedValue<InputT> elem, Context otel) throws Exception {
    try (Scope ignore = otel.makeCurrent()) {
      if (directFn != null) {
        processDirect(elem);
      } else {
        FastProcessContext ctx = processContext;
        WindowedValue<InputT> prev = ctx.elem;
        ctx.elem = elem;
        try {
          invoker.invokeProcessElement(ctx);
        } catch (Exception e) {
          throw UserCodeException.wrapIf(!isSystemDoFn, e);
        } finally {
          ctx.elem = prev;
        }
      }
    }
  }

  private void processDirect(WindowedValue<InputT> elem) throws Exception {
    WindowedValue<OutputT> outVal;
    try {
      outVal = directFn.processElementDirect(elem);
    } catch (OutOfMemoryError oom) {
      throw oom;
    } catch (Throwable t) {
      if (t instanceof Error && isSystemDoFn) {
        throw (Error) t;
      }
      throw UserCodeException.wrapIf(!isSystemDoFn, t);
    }
    if (outVal == null) {
      return;
    }
    if (hasChangedOtel(elem)) {
      outVal = outputValueWithCurrentContext(outVal, outVal.getValue());
    }
    dispatchMain(outVal);
  }

  @Override
  public void processTimers() {}

  @Override
  public void finishKey(Object key) {}

  @Override
  public void finishBundle() throws Exception {
    if (bundleStarted) {
      if (hasBundleLifecycle) {
        try {
          invoker.invokeFinishBundle(new FinishBundleContextProvider());
        } catch (Exception e) {
          throw UserCodeException.wrapIf(!isSystemDoFn, e);
        }
      }
      doFnInstanceManager.complete(fnInfo);
      resetBundleState();
    }
  }

  @Override
  public void abort() throws Exception {
    try {
      if (fnInfo != null) {
        doFnInstanceManager.abort(fnInfo);
      }
    } finally {
      resetBundleState();
    }
  }

  @Override
  public DoFnInfo<?, ?> getDoFnInfo() throws Exception {
    DoFnInfo<InputT, OutputT> current = fnInfo;
    return current != null ? current : doFnInstanceManager.peek();
  }

  private void resetBundleState() {
    receivers = null;
    mainReceiver = null;
    fnInfo = null;
    fn = null;
    invoker = null;
    mainOutputSchemaCoder = null;
    processContext = null;
    directFn = null;
    undeclaredOutputs = null;
    allowedTimestampSkew = Duration.ZERO;
    allowedTimestampSkewMillis = 0L;
    bundleStarted = false;
  }

  private void dispatchMain(WindowedValue<OutputT> output) {
    Receiver r = mainReceiver;
    if (r == null) {
      dispatchTagged(mainOutputTag, output);
      return;
    }
    if (outputsPerElemCounter != null) {
      currentElemOutputs++;
    }
    try {
      r.process(output);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private <TagT> void dispatchTagged(TupleTag<TagT> tag, WindowedValue<TagT> output) {
    if (outputsPerElemCounter != null) {
      currentElemOutputs++;
    }
    Integer idx = outputTupleTagsToReceiverIndices.get(tag);
    Receiver r;
    if (idx != null && receivers != null) {
      r = receivers[idx];
    } else {
      if (receivers == null) {
        // Test invocation without startBundle(receivers)
        if (!isValidOutputTag(tag)) {
          throw new IllegalArgumentException(String.format("Unknown output tag %s", tag));
        }
        return;
      }
      if (undeclaredOutputs == null) {
        undeclaredOutputs = new HashMap<>();
      }
      OutputReceiver undeclared = undeclaredOutputs.get(tag);
      if (undeclared == null) {
        String outputName = "implicit-" + tag.getId();
        undeclared = new OutputReceiver();
        ElementCounter outputCounter =
            DataflowOutputCounter.create(
                outputName,
                operationContext.counterFactory(),
                stepContext.getNameContext(),
                isStreaming);
        undeclared.addOutputCounter(outputCounter);
        undeclaredOutputs.put(tag, undeclared);
      }
      r = undeclared;
    }
    if (r != null) {
      try {
        r.process(output);
      } catch (RuntimeException | Error e) {
        throw e;
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  private void checkCurrentElementTimestamp(Instant elemTimestamp) {
    if (allowedTimestampSkewMillis < 0L || elemTimestamp.getMillis() > MAX_TIMESTAMP_MILLIS) {
      checkTimestampSlowPath(elemTimestamp, elemTimestamp);
    }
  }

  private void checkTimestamp(Instant elemTimestamp, Instant timestamp) {
    long tsMillis = timestamp.getMillis();
    long skewMillis = allowedTimestampSkewMillis;
    if (skewMillis >= 0L) {
      long elemMillis = elemTimestamp.getMillis();
      long lowerBoundMillis =
          elemMillis < Long.MIN_VALUE + skewMillis ? MIN_TIMESTAMP_MILLIS : elemMillis - skewMillis;
      if (tsMillis >= lowerBoundMillis && tsMillis <= MAX_TIMESTAMP_MILLIS) {
        return;
      }
    }
    checkTimestampSlowPath(elemTimestamp, timestamp);
  }

  private void checkTimestampSlowPath(Instant elemTimestamp, Instant timestamp) {
    Instant lowerBound;
    try {
      lowerBound = elemTimestamp.minus(allowedTimestampSkew);
    } catch (ArithmeticException e) {
      lowerBound = BoundedWindow.TIMESTAMP_MIN_VALUE;
    }
    if (timestamp.isBefore(lowerBound) || timestamp.isAfter(BoundedWindow.TIMESTAMP_MAX_VALUE)) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot output with timestamp %s. Output timestamps must be no earlier than the "
                  + "timestamp of the current input or timer (%s) minus the allowed skew (%s) and "
                  + "no later than %s. See the DoFn#getAllowedTimestampSkew() Javadoc for details "
                  + "on changing the allowed skew.",
              timestamp,
              elemTimestamp,
              allowedTimestampSkewMillis >= Integer.MAX_VALUE
                  ? allowedTimestampSkew
                  : PeriodFormat.getDefault().print(allowedTimestampSkew.toPeriod()),
              BoundedWindow.TIMESTAMP_MAX_VALUE));
    }
  }

  private final class FastStartBundleContext extends DoFn<InputT, OutputT>.StartBundleContext {
    FastStartBundleContext() {
      fn.super();
    }

    @Override
    public PipelineOptions getPipelineOptions() {
      return options;
    }
  }

  private final class StartBundleContextProvider
      extends DoFnInvoker.BaseArgumentProvider<InputT, OutputT> {
    private final DoFn<InputT, OutputT>.StartBundleContext ctx = new FastStartBundleContext();

    @Override
    public PipelineOptions pipelineOptions() {
      return options;
    }

    @Override
    public DoFn<InputT, OutputT>.StartBundleContext startBundleContext(DoFn<InputT, OutputT> doFn) {
      return ctx;
    }

    @Override
    public BundleFinalizer bundleFinalizer() {
      return userStepContext.bundleFinalizer();
    }

    @Override
    public String getErrorContext() {
      return "FastStatelessParDoFn/StartBundle";
    }
  }

  private final class FastFinishBundleContext extends DoFn<InputT, OutputT>.FinishBundleContext {
    FastFinishBundleContext() {
      fn.super();
    }

    @Override
    public PipelineOptions getPipelineOptions() {
      return options;
    }

    @Override
    public void output(OutputT output, Instant timestamp, BoundedWindow window) {
      dispatchMain(WindowedValues.of(output, timestamp, window, PaneInfo.NO_FIRING));
    }

    @Override
    public <T> void output(TupleTag<T> tag, T output, Instant timestamp, BoundedWindow window) {
      checkArgument(isValidOutputTag(tag), "Unknown output tag %s", tag);
      dispatchTagged(tag, WindowedValues.of(output, timestamp, window, PaneInfo.NO_FIRING));
    }
  }

  private final class FinishBundleContextProvider
      extends DoFnInvoker.BaseArgumentProvider<InputT, OutputT> {
    private final DoFn<InputT, OutputT>.FinishBundleContext ctx = new FastFinishBundleContext();

    @Override
    public PipelineOptions pipelineOptions() {
      return options;
    }

    @Override
    public DoFn<InputT, OutputT>.FinishBundleContext finishBundleContext(
        DoFn<InputT, OutputT> doFn) {
      return ctx;
    }

    @Override
    public BundleFinalizer bundleFinalizer() {
      return userStepContext.bundleFinalizer();
    }

    @Override
    public String getErrorContext() {
      return "FastStatelessParDoFn/FinishBundle";
    }
  }

  private final class FastProcessContext extends DoFn<InputT, OutputT>.ProcessContext
      implements DoFnInvoker.ArgumentProvider<InputT, OutputT>,
          DoFn.OutputReceiver<OutputT>,
          WindowedValueReceiver<OutputT> {

    WindowedValue<InputT> elem;
    private final OutputBuilderSupplier dynamicBuilderSupplier =
        new OutputBuilderSupplier() {
          @Override
          public <T> WindowedValues.Builder<T> builder(T value) {
            return WindowedValues.builder(elem, value);
          }

          @Override
          public <T> WindowedValue<T> build(T value) {
            return outputValueWithCurrentContext(elem, value);
          }

          @Override
          public <T> WindowedValue<T> buildWithTimestamp(T value, Instant timestamp) {
            return WindowedValues.ofWithCurrentContext(elem, value, timestamp);
          }

          @Override
          public <T> WindowedValue<T> buildWindowedValue(
              T value,
              Instant timestamp,
              Collection<? extends BoundedWindow> windows,
              PaneInfo paneInfo) {
            return WindowedValues.ofWithCurrentContext(elem, value, timestamp, windows, paneInfo);
          }

          @Override
          public <T> WindowedValue<T> buildWindowedValue(
              T value,
              Instant timestamp,
              Collection<? extends BoundedWindow> windows,
              PaneInfo paneInfo,
              ValueKind valueKind) {
            return WindowedValues.ofWithCurrentContext(
                elem, value, timestamp, windows, paneInfo, valueKind);
          }
        };
    private DoFn.@Nullable OutputReceiver<Row> cachedRowReceiver;
    private @Nullable MultiOutputReceiver cachedMultiReceiver;

    FastProcessContext() {
      fn.super();
    }

    @Override
    public PipelineOptions getPipelineOptions() {
      return options;
    }

    @Override
    public PipelineOptions pipelineOptions() {
      return options;
    }

    @Override
    public InputT element() {
      return elem.getValue();
    }

    @Override
    public InputT element(DoFn<InputT, OutputT> doFn) {
      return elem.getValue();
    }

    @Override
    public Instant timestamp() {
      return elem.getTimestamp();
    }

    @Override
    public Instant timestamp(DoFn<InputT, OutputT> doFn) {
      return elem.getTimestamp();
    }

    @Override
    public PaneInfo pane() {
      return elem.getPaneInfo();
    }

    @Override
    public PaneInfo paneInfo(DoFn<InputT, OutputT> doFn) {
      return elem.getPaneInfo();
    }

    @Override
    public CausedByDrain causedByDrain() {
      return elem.causedByDrain();
    }

    @Override
    public CausedByDrain causedByDrain(DoFn<InputT, OutputT> doFn) {
      return elem.causedByDrain();
    }

    @Override
    public @Nullable String currentRecordId() {
      return elem.getRecordId();
    }

    @Override
    public @Nullable String currentRecordId(DoFn<InputT, OutputT> doFn) {
      return elem.getRecordId();
    }

    @Override
    public @Nullable Long currentRecordOffset() {
      return elem.getRecordOffset();
    }

    @Override
    public @Nullable Long currentRecordOffset(DoFn<InputT, OutputT> doFn) {
      return elem.getRecordOffset();
    }

    @Override
    public ValueKind valueKind() {
      return elem.getValueKind();
    }

    @Override
    public ValueKind valueKind(DoFn<InputT, OutputT> doFn) {
      return elem.getValueKind();
    }

    @Override
    public <T> T sideInput(PCollectionView<T> view) {
      throw new IllegalArgumentException("calling sideInput() with unknown view");
    }

    @Override
    public Object sideInput(String tagId) {
      throw new IllegalArgumentException("calling sideInput() with unknown tag " + tagId);
    }

    @Override
    public OutputBuilder<OutputT> builder(OutputT value) {
      return WindowedValues.builder(elem, value).setReceiver(this);
    }

    @Override
    public void output(OutputT output) {
      checkCurrentElementTimestamp(elem.getTimestamp());
      if (hasChangedOtel(elem)) {
        dispatchMain(outputValueWithCurrentContext(elem, output));
        return;
      }
      dispatchMain(elem.withValue(output));
    }

    @Override
    public void outputWithTimestamp(OutputT output, Instant timestamp) {
      checkTimestamp(elem.getTimestamp(), timestamp);
      dispatchMain(WindowedValues.ofWithCurrentContext(elem, output, timestamp));
    }

    @Override
    public void output(WindowedValue<OutputT> windowedValue) {
      outputWindowedValue(windowedValue);
    }

    @Override
    public void outputWindowedValue(WindowedValue<OutputT> windowedValue) {
      checkTimestamp(elem.getTimestamp(), windowedValue.getTimestamp());
      dispatchMain(windowedValue);
    }

    @Override
    public void outputWindowedValue(
        OutputT output,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo) {
      outputWindowedValue(mainOutputTag, output, timestamp, windows, paneInfo);
    }

    @Override
    public <T> void output(TupleTag<T> tag, T output) {
      checkNotNull(tag, "Tag passed to output cannot be null");
      if (mainOutputTag.equals(tag)) {
        output((OutputT) output);
        return;
      }
      checkArgument(isValidOutputTag(tag), "Unknown output tag %s", tag);
      checkCurrentElementTimestamp(elem.getTimestamp());
      if (hasChangedOtel(elem)) {
        dispatchTagged(tag, outputValueWithCurrentContext(elem, output));
        return;
      }
      dispatchTagged(tag, elem.withValue(output));
    }

    @Override
    public <T> void outputWithTimestamp(TupleTag<T> tag, T output, Instant timestamp) {
      checkNotNull(tag, "Tag passed to outputWithTimestamp cannot be null");
      if (mainOutputTag.equals(tag)) {
        outputWithTimestamp((OutputT) output, timestamp);
        return;
      }
      checkArgument(isValidOutputTag(tag), "Unknown output tag %s", tag);
      checkTimestamp(elem.getTimestamp(), timestamp);
      dispatchTagged(tag, WindowedValues.ofWithCurrentContext(elem, output, timestamp));
    }

    @Override
    public <T> void outputWindowedValue(TupleTag<T> tag, WindowedValue<T> windowedValue) {
      checkArgument(isValidOutputTag(tag), "Unknown output tag %s", tag);
      checkTimestamp(elem.getTimestamp(), windowedValue.getTimestamp());
      dispatchTagged(tag, windowedValue);
    }

    @Override
    public <T> void outputWindowedValue(
        TupleTag<T> tag,
        T output,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo) {
      checkArgument(isValidOutputTag(tag), "Unknown output tag %s", tag);
      checkTimestamp(elem.getTimestamp(), timestamp);
      dispatchTagged(
          tag, WindowedValues.ofWithCurrentContext(elem, output, timestamp, windows, paneInfo));
    }

    @Override
    public DoFn<InputT, OutputT>.ProcessContext processContext(DoFn<InputT, OutputT> doFn) {
      return this;
    }

    @Override
    public DoFn.OutputReceiver<OutputT> outputReceiver(DoFn<InputT, OutputT> doFn) {
      return this;
    }

    @Override
    public DoFn.OutputReceiver<Row> outputRowReceiver(DoFn<InputT, OutputT> doFn) {
      checkStateNotNull(mainOutputSchemaCoder, "cannot provide row receiver without schema coder");
      if (cachedRowReceiver == null) {
        cachedRowReceiver =
            DoFnOutputReceivers.rowReceiver(
                this, dynamicBuilderSupplier, null, mainOutputSchemaCoder);
      }
      return cachedRowReceiver;
    }

    @Override
    public MultiOutputReceiver taggedOutputReceiver(DoFn<InputT, OutputT> doFn) {
      if (cachedMultiReceiver == null) {
        cachedMultiReceiver =
            DoFnOutputReceivers.windowedMultiReceiver(
                this, dynamicBuilderSupplier, fnInfo.getOutputCoders());
      }
      return cachedMultiReceiver;
    }

    @Override
    public Object schemaElement(int index) {
      checkStateNotNull(
          doFnSchemaInformation,
          "attempt to access element via schema when no schema information provided");
      SerializableFunction<InputT, Object> converter =
          (SerializableFunction<InputT, Object>)
              doFnSchemaInformation.getElementConverters().get(index);
      return converter.apply(elem.getValue());
    }

    @Override
    public BundleFinalizer bundleFinalizer() {
      return userStepContext.bundleFinalizer();
    }

    @Override
    public BoundedWindow window() {
      throw new UnsupportedOperationException("Window parameter not supported in non-windowed fn");
    }

    @Override
    public DoFn<InputT, OutputT>.StartBundleContext startBundleContext(DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException("StartBundleContext parameters are not supported.");
    }

    @Override
    public DoFn<InputT, OutputT>.FinishBundleContext finishBundleContext(
        DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException("FinishBundleContext parameters are not supported.");
    }

    @Override
    public DoFn<InputT, OutputT>.OnTimerContext onTimerContext(DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException("OnTimerContext parameters are not supported.");
    }

    @Override
    public DoFn<InputT, OutputT>.OnWindowExpirationContext onWindowExpirationContext(
        DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException(
          "OnWindowExpirationContext parameters are not supported.");
    }

    @Override
    public Object key() {
      throw new UnsupportedOperationException("Key parameter not supported outside @OnTimer.");
    }

    @Override
    public Instant fireTimestamp(DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException("fireTimestamp not supported outside @OnTimer.");
    }

    @Override
    public String timerId(DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException("timerId not supported outside @OnTimer.");
    }

    @Override
    public TimeDomain timeDomain(DoFn<InputT, OutputT> doFn) {
      throw new UnsupportedOperationException("timeDomain not supported outside @OnTimer.");
    }

    @Override
    public Object restriction() {
      throw new UnsupportedOperationException("Restriction parameter not supported.");
    }

    @Override
    public RestrictionTracker<?, ?> restrictionTracker() {
      throw new UnsupportedOperationException("RestrictionTracker parameter not supported.");
    }

    @Override
    public Object watermarkEstimatorState() {
      throw new UnsupportedOperationException("WatermarkEstimatorState parameter not supported.");
    }

    @Override
    public WatermarkEstimator<?> watermarkEstimator() {
      throw new UnsupportedOperationException("WatermarkEstimator parameter not supported.");
    }

    @Override
    public State state(String stateId, boolean alwaysFetched) {
      throw new UnsupportedOperationException("State not supported in stateless DoFn.");
    }

    @Override
    public Timer timer(String timerId) {
      throw new UnsupportedOperationException("Timer not supported in stateless DoFn.");
    }

    @Override
    public TimerMap timerFamily(String timerFamilyId) {
      throw new UnsupportedOperationException("TimerFamily not supported in stateless DoFn.");
    }
  }
}
