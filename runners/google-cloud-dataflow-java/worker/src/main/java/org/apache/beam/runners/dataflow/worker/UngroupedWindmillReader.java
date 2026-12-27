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

import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkNotNull;

import com.google.auto.service.AutoService;
import io.opentelemetry.context.Context;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.runners.dataflow.options.DataflowStreamingPipelineOptions;
import org.apache.beam.runners.dataflow.util.CloudObject;
import org.apache.beam.runners.dataflow.worker.util.common.worker.NativeReader;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowedValues.FullWindowedValueCoder;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * A Reader that receives input data from a Windmill server, and returns it as individual elements.
 */
class UngroupedWindmillReader<T> extends NativeReader<WindowedValue<T>> {
  private final Coder<T> valueCoder;
  private final Coder<Collection<? extends BoundedWindow>> windowsCoder;
  private final StreamingModeExecutionContext context;
  private final ValueProvider<Boolean> skipUndecodableElements;

  UngroupedWindmillReader(
      Coder<WindowedValue<T>> coder,
      StreamingModeExecutionContext context,
      ValueProvider<Boolean> skipUndecodableElements) {
    FullWindowedValueCoder<T> inputCoder = (FullWindowedValueCoder<T>) coder;
    this.valueCoder = inputCoder.getValueCoder();
    this.windowsCoder = inputCoder.getWindowsCoder();
    this.context = context;
    this.skipUndecodableElements = skipUndecodableElements;
  }

  /** A {@link ReaderFactory.Registrar} for ungrouped windmill sources. */
  @AutoService(ReaderFactory.Registrar.class)
  public static class Registrar implements ReaderFactory.Registrar {

    @Override
    public Map<String, ReaderFactory> factories() {
      Factory factory = new Factory();
      return ImmutableMap.of(
          "UngroupedWindmillReader", factory,
          "org.apache.beam.runners.dataflow.worker.UngroupedWindmillSource", factory,
          "org.apache.beam.runners.dataflow.worker.UngroupedWindmillReader", factory);
    }
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static class Factory implements ReaderFactory {
    @Override
    public NativeReader<?> create(
        CloudObject spec,
        @Nullable Coder<?> coder,
        @Nullable PipelineOptions options,
        @Nullable DataflowExecutionContext executionContext,
        DataflowOperationContext operationContext)
        throws Exception {
      Coder<WindowedValue<Object>> typedCoder =
          (Coder<WindowedValue<Object>>) checkArgumentNotNull(coder);
      @Nullable ValueProvider<Boolean> skipUndecodableElements =
          options != null
              ? options
                  .as(DataflowStreamingPipelineOptions.class)
                  .getSkipInputElementsWithDecodingExceptions()
              : null;
      return new UngroupedWindmillReader<>(
          typedCoder,
          (StreamingModeExecutionContext) checkArgumentNotNull(executionContext),
          skipUndecodableElements != null
              ? skipUndecodableElements
              : ValueProvider.StaticValueProvider.of(false));
    }
  }

  @Override
  public NativeReaderIterator<WindowedValue<T>> iterator() throws IOException {
    return new UngroupedWindmillReaderIterator();
  }

  class UngroupedWindmillReaderIterator extends WindmillReaderIteratorBase<T> {
    UngroupedWindmillReaderIterator() {
      super(context, skipUndecodableElements);
    }

    @Override
    protected WindowedValue<T> decodeMessage(Windmill.Message message) throws IOException {
      Instant timestampMillis =
          WindmillTimeUtils.windmillToHarnessTimestamp(message.getTimestamp());
      InputStream data = message.getData().newInput();
      int metadataSize = message.getMetadata().size();
      Collection<? extends BoundedWindow> windows;
      PaneInfo paneInfo;
      if (metadataSize == 0) {
        windows = Collections.singletonList(GlobalWindow.INSTANCE);
        paneInfo = PaneInfo.NO_FIRING;
      } else {
        InputStream metadataStream = message.getMetadata().newInput();
        paneInfo = PaneInfo.PaneInfoCoder.INSTANCE.decode(metadataStream);
        if (paneInfo.isElementMetadata()) {
          return decodeMessageWithElementMetadata(
              message, timestampMillis, data, metadataSize, metadataStream, paneInfo);
        }
        windows = windowsCoder.decode(metadataStream, Coder.Context.OUTER);
      }
      return decodePayload(
          data,
          metadataSize,
          timestampMillis,
          windows,
          paneInfo,
          CausedByDrain.NORMAL,
          null,
          ValueKind.INSERT);
    }

    private WindowedValue<T> decodeMessageWithElementMetadata(
        Windmill.Message message,
        Instant timestampMillis,
        InputStream data,
        int metadataSize,
        InputStream metadataStream,
        PaneInfo paneInfo)
        throws IOException {
      Collection<? extends BoundedWindow> windows =
          windowsCoder.decode(metadataStream, Coder.Context.NESTED);
      /**
       * https://s.apache.org/beam-drain-mode - propagate drain bit if aggregation/expiry induced by
       * drain happened upstream
       */
      CausedByDrain drainingValueFromUpstream = CausedByDrain.NORMAL;
      ValueKind valueKind = ValueKind.INSERT;
      @Nullable Context openTelemetryContext = null;
      PaneInfo effectivePaneInfo = paneInfo;
      if (WindowedValues.WindowedValueCoder.isMetadataSupported()) {
        BeamFnApi.Elements.ElementMetadata elementMetadata =
            WindmillMetadataCodec.parseTrailingElementMetadata(
                message.getMetadata(), metadataStream);
        drainingValueFromUpstream =
            elementMetadata.getDrainValue() == BeamFnApi.Elements.DrainMode.Enum.DRAINING_VALUE
                ? CausedByDrain.CAUSED_BY_DRAIN
                : CausedByDrain.NORMAL;
        valueKind = WindmillValueKindHelper.fromProto(elementMetadata.getValueKind());
        openTelemetryContext = WindmillMetadataCodec.extractOpenTelemetryContext(elementMetadata);
      } else {
        effectivePaneInfo = paneInfo.withElementMetadata(false);
      }
      return decodePayload(
          data,
          metadataSize,
          timestampMillis,
          windows,
          effectivePaneInfo,
          drainingValueFromUpstream,
          openTelemetryContext,
          valueKind);
    }

    private WindowedValue<T> decodePayload(
        InputStream data,
        int metadataSize,
        Instant timestampMillis,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo,
        CausedByDrain drainingValueFromUpstream,
        @Nullable Context openTelemetryContext,
        ValueKind valueKind)
        throws IOException {
      if (valueCoder instanceof KvCoder) {
        KvCoder<?, ?> kvCoder = (KvCoder<?, ?>) valueCoder;
        InputStream key = checkNotNull(context.getSerializedKey()).newInput();
        notifyElementRead(key.available() + data.available() + metadataSize);

        @SuppressWarnings("unchecked")
        T result =
            (T) KV.of(decode(kvCoder.getKeyCoder(), key), decode(kvCoder.getValueCoder(), data));
        // todo #37030 parse context from previous stage
        return WindowedValues.of(
            result,
            timestampMillis,
            windows,
            paneInfo,
            null,
            null,
            drainingValueFromUpstream,
            openTelemetryContext,
            valueKind);
      } else {
        notifyElementRead(data.available() + metadataSize);
        // todo #37030 parse context from previous stage
        return WindowedValues.of(
            decode(valueCoder, data),
            timestampMillis,
            windows,
            paneInfo,
            null,
            null,
            drainingValueFromUpstream,
            openTelemetryContext,
            valueKind);
      }
    }

    private <X> X decode(Coder<X> coder, InputStream input) throws IOException {
      return coder.decode(input, Coder.Context.OUTER);
    }
  }

  @Override
  public boolean supportsRestart() {
    return true;
  }
}
