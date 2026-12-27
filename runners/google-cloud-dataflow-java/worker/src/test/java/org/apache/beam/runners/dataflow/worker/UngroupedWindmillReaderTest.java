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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.runners.dataflow.util.CloudObject;
import org.apache.beam.runners.dataflow.util.PropertyNames;
import org.apache.beam.runners.dataflow.worker.util.common.worker.NativeReader;
import org.apache.beam.runners.dataflow.worker.util.common.worker.Sink;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow.IntervalWindowCoder;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.PaneInfoCoder;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link UngroupedWindmillReader}. */
@RunWith(JUnit4.class)
public class UngroupedWindmillReaderTest {
  private StreamingModeExecutionContext mockContext;

  @Before
  public void setUp() {
    mockContext = mock(StreamingModeExecutionContext.class);
  }

  @After
  public void tearDown() {
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
  }

  private static ByteString encodeMetadata(List<IntervalWindow> windows) throws IOException {
    ByteStringOutputStream stream = new ByteStringOutputStream();
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, stream);
    ListCoder.of(IntervalWindowCoder.of()).encode(windows, stream);
    return stream.toByteString();
  }

  @Test
  public void testReadWithEmptyMetadataForImpulse() throws Exception {
    when(mockContext.getWorkItem())
        .thenReturn(
            Windmill.WorkItem.newBuilder()
                .setKey(ByteString.copyFromUtf8("key"))
                .setWorkToken(0)
                .addMessageBundles(
                    Windmill.InputMessageBundle.newBuilder()
                        .setSourceComputationId("in_memory")
                        .addMessages(
                            Windmill.Message.newBuilder()
                                .setTimestamp(0)
                                .setData(ByteString.EMPTY)
                                .setMetadata(ByteString.EMPTY)))
                .build());

    Map<String, Object> spec = new HashMap<>();
    spec.put(PropertyNames.OBJECT_TYPE_NAME, "UngroupedWindmillReader");
    CloudObject cloudSourceSpec = CloudObject.fromSpec(spec);
    UngroupedWindmillReader.Factory factory = new UngroupedWindmillReader.Factory();
    @SuppressWarnings("unchecked")
    UngroupedWindmillReader<byte[]> reader =
        (UngroupedWindmillReader<byte[]>)
            factory.create(
                cloudSourceSpec,
                WindowedValues.getFullCoder(ByteArrayCoder.of(), GlobalWindow.Coder.INSTANCE),
                null,
                mockContext,
                null);

    NativeReader.NativeReaderIterator<WindowedValue<byte[]>> iter = reader.iterator();
    assertTrue(iter.start());
    WindowedValue<byte[]> current = iter.getCurrent();
    assertArrayEquals(new byte[0], current.getValue());
    assertEquals(new Instant(0), current.getTimestamp());
    assertEquals(
        ImmutableList.of(GlobalWindow.INSTANCE), ImmutableList.copyOf(current.getWindows()));
    assertEquals(PaneInfo.NO_FIRING, current.getPaneInfo());
    assertFalse(iter.advance());
  }

  @Test
  public void testReadWithMetadata() throws Exception {
    IntervalWindow window = new IntervalWindow(new Instant(0), new Instant(10000));
    when(mockContext.getWorkItem())
        .thenReturn(
            Windmill.WorkItem.newBuilder()
                .setKey(ByteString.copyFromUtf8("key"))
                .setWorkToken(0)
                .addMessageBundles(
                    Windmill.InputMessageBundle.newBuilder()
                        .setSourceComputationId("stream")
                        .addMessages(
                            Windmill.Message.newBuilder()
                                .setTimestamp(1000)
                                .setData(ByteString.copyFromUtf8("hello"))
                                .setMetadata(encodeMetadata(ImmutableList.of(window)))))
                .build());

    Map<String, Object> spec = new HashMap<>();
    spec.put(PropertyNames.OBJECT_TYPE_NAME, "UngroupedWindmillReader");
    CloudObject cloudSourceSpec = CloudObject.fromSpec(spec);
    UngroupedWindmillReader.Factory factory = new UngroupedWindmillReader.Factory();
    @SuppressWarnings("unchecked")
    UngroupedWindmillReader<String> reader =
        (UngroupedWindmillReader<String>)
            factory.create(
                cloudSourceSpec,
                WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder()),
                null,
                mockContext,
                null);

    NativeReader.NativeReaderIterator<WindowedValue<String>> iter = reader.iterator();
    assertTrue(iter.start());
    assertEquals(
        WindowedValues.of("hello", new Instant(1), window, PaneInfo.NO_FIRING), iter.getCurrent());
    assertFalse(iter.advance());
  }

  @Test
  public void testReadWithAdditionalMetadata() throws Exception {
    WindowedValues.WindowedValueCoder.setMetadataSupported();
    try {
      IntervalWindow window = new IntervalWindow(new Instant(0), new Instant(10000));
      WindowedValues.FullWindowedValueCoder<String> windowedValueCoder =
          WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());
      ByteString metadata =
          WindmillMetadataCodec.encodeMetadata(
              windowedValueCoder.getWindowsCoder(),
              ImmutableList.of(window),
              PaneInfo.NO_FIRING,
              BeamFnApi.Elements.ElementMetadata.newBuilder()
                  .setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING)
                  .setValueKind(BeamFnApi.Elements.ValueKind.Enum.DELETE)
                  .build());
      when(mockContext.getWorkItem())
          .thenReturn(
              Windmill.WorkItem.newBuilder()
                  .setKey(ByteString.copyFromUtf8("key"))
                  .setWorkToken(0)
                  .addMessageBundles(
                      Windmill.InputMessageBundle.newBuilder()
                          .setSourceComputationId("stream")
                          .addMessages(
                              Windmill.Message.newBuilder()
                                  .setTimestamp(1000)
                                  .setData(ByteString.copyFromUtf8("hello"))
                                  .setMetadata(metadata)))
                  .build());

      Map<String, Object> spec = new HashMap<>();
      spec.put(PropertyNames.OBJECT_TYPE_NAME, "UngroupedWindmillReader");
      CloudObject cloudSourceSpec = CloudObject.fromSpec(spec);
      UngroupedWindmillReader.Factory factory = new UngroupedWindmillReader.Factory();
      @SuppressWarnings("unchecked")
      UngroupedWindmillReader<String> reader =
          (UngroupedWindmillReader<String>)
              factory.create(cloudSourceSpec, windowedValueCoder, null, mockContext, null);

      NativeReader.NativeReaderIterator<WindowedValue<String>> iter = reader.iterator();
      assertTrue(iter.start());
      WindowedValue<String> current = iter.getCurrent();
      assertEquals("hello", current.getValue());
      assertEquals(new Instant(1), current.getTimestamp());
      assertEquals(ImmutableList.of(window), ImmutableList.copyOf(current.getWindows()));
      assertEquals(PaneInfo.NO_FIRING.withElementMetadata(true), current.getPaneInfo());
      assertEquals(CausedByDrain.CAUSED_BY_DRAIN, current.causedByDrain());
      assertEquals(ValueKind.DELETE, current.getValueKind());
      assertFalse(iter.advance());
    } finally {
      WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    }
  }

  @Test
  public void testDefaultElementMetadataOmittedOnWire() throws Exception {
    IntervalWindow window = new IntervalWindow(new Instant(0), new Instant(10000));
    WindowedValues.FullWindowedValueCoder<String> windowedValueCoder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());

    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    ByteString legacyMetadata =
        WindmillMetadataCodec.encodeMetadata(
            windowedValueCoder.getWindowsCoder(),
            ImmutableList.of(window),
            PaneInfo.NO_FIRING,
            null);

    WindowedValues.WindowedValueCoder.setMetadataSupported();
    try {
      ByteString defaultMetadata =
          WindmillMetadataCodec.encodeMetadata(
              windowedValueCoder.getWindowsCoder(),
              ImmutableList.of(window),
              PaneInfo.NO_FIRING,
              BeamFnApi.Elements.ElementMetadata.newBuilder()
                  .setDrain(BeamFnApi.Elements.DrainMode.Enum.NOT_DRAINING)
                  .setValueKind(BeamFnApi.Elements.ValueKind.Enum.INSERT)
                  .build());
      assertEquals(legacyMetadata, defaultMetadata);

      when(mockContext.getWorkItem())
          .thenReturn(
              Windmill.WorkItem.newBuilder()
                  .setKey(ByteString.copyFromUtf8("key"))
                  .setWorkToken(0)
                  .addMessageBundles(
                      Windmill.InputMessageBundle.newBuilder()
                          .setSourceComputationId("stream")
                          .addMessages(
                              Windmill.Message.newBuilder()
                                  .setTimestamp(1000)
                                  .setData(ByteString.copyFromUtf8("hello"))
                                  .setMetadata(defaultMetadata)))
                  .build());

      Map<String, Object> spec = new HashMap<>();
      spec.put(PropertyNames.OBJECT_TYPE_NAME, "UngroupedWindmillReader");
      CloudObject cloudSourceSpec = CloudObject.fromSpec(spec);
      UngroupedWindmillReader.Factory factory = new UngroupedWindmillReader.Factory();
      @SuppressWarnings("unchecked")
      UngroupedWindmillReader<String> reader =
          (UngroupedWindmillReader<String>)
              factory.create(cloudSourceSpec, windowedValueCoder, null, mockContext, null);

      NativeReader.NativeReaderIterator<WindowedValue<String>> iter = reader.iterator();
      assertTrue(iter.start());
      WindowedValue<String> current = iter.getCurrent();
      assertEquals("hello", current.getValue());
      assertEquals(new Instant(1), current.getTimestamp());
      assertEquals(ImmutableList.of(window), ImmutableList.copyOf(current.getWindows()));
      assertEquals(PaneInfo.NO_FIRING, current.getPaneInfo());
      assertFalse(current.getPaneInfo().isElementMetadata());
      assertEquals(CausedByDrain.NORMAL, current.causedByDrain());
      assertEquals(ValueKind.INSERT, current.getValueKind());
      assertNull(current.getOpenTelemetryContext());
      assertFalse(iter.advance());
    } finally {
      WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    }
  }

  @Test
  public void testWindmillSinkAddEndToEndRoundTripAndOmission() throws Exception {
    IntervalWindow window = new IntervalWindow(new Instant(0), new Instant(10000));
    WindowedValues.FullWindowedValueCoder<String> coder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());
    Windmill.WorkItemCommitRequest.Builder commitBuilder =
        Windmill.WorkItemCommitRequest.newBuilder();
    when(mockContext.getSerializedKey()).thenReturn(ByteString.copyFromUtf8("key"));
    when(mockContext.getMaxOutputKeyBytes()).thenReturn(1024 * 1024L);
    when(mockContext.getMaxOutputValueBytes()).thenReturn(1024 * 1024L);
    when(mockContext.getKeyOutputBuilder()).thenReturn(commitBuilder);

    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    ByteString expectedDefaultMeta =
        WindmillMetadataCodec.encodeMetadata(
            coder.getWindowsCoder(), ImmutableList.of(window), PaneInfo.NO_FIRING, null);

    WindowedValues.WindowedValueCoder.setMetadataSupported();
    WindmillSink<String> sink = new WindmillSink<>("stream", coder, mockContext);
    Context validTrace =
        Context.root()
            .with(
                Span.wrap(
                    SpanContext.create(
                        "ff000000000000000000000000000051",
                        "ff00000000000051",
                        TraceFlags.getSampled(),
                        TraceState.builder().put("k", "v").build())));
    // Oversized tracestate (>128 B scratch fallback)
    StringBuilder bigStateVal = new StringBuilder();
    for (int i = 0; i < 160; i++) {
      bigStateVal.append('a');
    }
    Context largeTrace =
        Context.root()
            .with(
                Span.wrap(
                    SpanContext.create(
                        "ff000000000000000000000000000052",
                        "ff00000000000052",
                        TraceFlags.getSampled(),
                        TraceState.builder().put("big", bigStateVal.toString()).build())));
    Context nonRootWithoutSpan = Context.root().with(ContextKey.named("bag"), "v");

    List<WindowedValue<String>> inputs =
        ImmutableList.of(
            WindowedValues.of("default-null", new Instant(1), window, PaneInfo.NO_FIRING),
            WindowedValues.of(
                "default-root",
                new Instant(2),
                window,
                PaneInfo.NO_FIRING,
                null,
                null,
                CausedByDrain.NORMAL,
                Context.root(),
                ValueKind.INSERT),
            WindowedValues.of(
                "default-nonroot-nospan",
                new Instant(3),
                window,
                PaneInfo.NO_FIRING,
                null,
                null,
                CausedByDrain.NORMAL,
                nonRootWithoutSpan,
                ValueKind.INSERT),
            WindowedValues.of(
                "drain-only",
                new Instant(4),
                window,
                PaneInfo.NO_FIRING,
                null,
                null,
                CausedByDrain.CAUSED_BY_DRAIN,
                null,
                ValueKind.INSERT),
            WindowedValues.of(
                "cdc-only",
                new Instant(5),
                window,
                PaneInfo.NO_FIRING,
                null,
                null,
                CausedByDrain.NORMAL,
                null,
                ValueKind.UPDATE_BEFORE),
            WindowedValues.of(
                "traced-small",
                new Instant(6),
                window,
                PaneInfo.NO_FIRING,
                null,
                null,
                CausedByDrain.NORMAL,
                validTrace,
                ValueKind.INSERT),
            WindowedValues.of(
                "traced-large-combined",
                new Instant(7),
                window,
                PaneInfo.NO_FIRING,
                null,
                null,
                CausedByDrain.CAUSED_BY_DRAIN,
                largeTrace,
                ValueKind.DELETE));

    try (Sink.SinkWriter<WindowedValue<String>> writer = sink.writer()) {
      for (WindowedValue<String> input : inputs) {
        writer.add(input);
      }
    }

    List<Windmill.Message> messages =
        commitBuilder.getOutputMessages(0).getBundles(0).getMessagesList();
    assertEquals(inputs.size(), messages.size());
    // First three default variants must omit metadata bytes completely on the wire.
    assertEquals(expectedDefaultMeta, messages.get(0).getMetadata());
    assertEquals(expectedDefaultMeta, messages.get(1).getMetadata());
    assertEquals(expectedDefaultMeta, messages.get(2).getMetadata());
    // Remaining four must include metadata bytes.
    for (int i = 3; i < inputs.size(); i++) {
      assertTrue(messages.get(i).getMetadata().size() > expectedDefaultMeta.size());
    }

    when(mockContext.getWorkItem())
        .thenReturn(
            Windmill.WorkItem.newBuilder()
                .setKey(ByteString.copyFromUtf8("key"))
                .setWorkToken(0)
                .addMessageBundles(
                    Windmill.InputMessageBundle.newBuilder()
                        .setSourceComputationId("stream")
                        .addAllMessages(messages))
                .build());

    Map<String, Object> spec = new HashMap<>();
    spec.put(PropertyNames.OBJECT_TYPE_NAME, "UngroupedWindmillReader");
    @SuppressWarnings("unchecked")
    UngroupedWindmillReader<String> reader =
        (UngroupedWindmillReader<String>)
            new UngroupedWindmillReader.Factory()
                .create(CloudObject.fromSpec(spec), coder, null, mockContext, null);

    List<WindowedValue<String>> decoded = new ArrayList<>();
    try (NativeReader.NativeReaderIterator<WindowedValue<String>> iter = reader.iterator()) {
      for (boolean more = iter.start(); more; more = iter.advance()) {
        decoded.add(iter.getCurrent());
      }
    }
    assertEquals(inputs.size(), decoded.size());
    for (int i = 0; i < 3; i++) {
      assertEquals(CausedByDrain.NORMAL, decoded.get(i).causedByDrain());
      assertEquals(ValueKind.INSERT, decoded.get(i).getValueKind());
      assertNull(decoded.get(i).getOpenTelemetryContext());
      assertFalse(decoded.get(i).getPaneInfo().isElementMetadata());
    }
    assertEquals(CausedByDrain.CAUSED_BY_DRAIN, decoded.get(3).causedByDrain());
    assertEquals(ValueKind.INSERT, decoded.get(3).getValueKind());
    assertNull(decoded.get(3).getOpenTelemetryContext());

    assertEquals(CausedByDrain.NORMAL, decoded.get(4).causedByDrain());
    assertEquals(ValueKind.UPDATE_BEFORE, decoded.get(4).getValueKind());
    assertNull(decoded.get(4).getOpenTelemetryContext());

    assertNotNull(decoded.get(5).getOpenTelemetryContext());
    SpanContext sc5 = Span.fromContext(decoded.get(5).getOpenTelemetryContext()).getSpanContext();
    assertEquals("ff000000000000000000000000000051", sc5.getTraceId());
    assertEquals("v", sc5.getTraceState().get("k"));

    assertEquals(CausedByDrain.CAUSED_BY_DRAIN, decoded.get(6).causedByDrain());
    assertEquals(ValueKind.DELETE, decoded.get(6).getValueKind());
    assertNotNull(decoded.get(6).getOpenTelemetryContext());
    SpanContext sc6 = Span.fromContext(decoded.get(6).getOpenTelemetryContext()).getSpanContext();
    assertEquals("ff000000000000000000000000000052", sc6.getTraceId());
    assertEquals(bigStateVal.toString(), sc6.getTraceState().get("big"));
  }

  @Test
  public void testRopeByteStringAndLegacy0x80AndRollback() throws Exception {
    WindowedValues.WindowedValueCoder.setMetadataSupported();
    WindowedValues.FullWindowedValueCoder<String> coder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());
    // 10 windows (>160 bytes) forces ByteStringOutputStream to emit a multi-leaf RopeByteString.
    List<IntervalWindow> manyWindows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      manyWindows.add(new IntervalWindow(new Instant(i * 1000L), new Instant((i + 1) * 1000L)));
    }
    BeamFnApi.Elements.ElementMetadata drainMeta =
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING)
            .setValueKind(BeamFnApi.Elements.ValueKind.Enum.DELETE)
            .build();
    ByteString ropeMeta =
        WindmillMetadataCodec.encodeMetadata(
            coder.getWindowsCoder(), manyWindows, PaneInfo.NO_FIRING, drainMeta);
    // Split across an explicit ByteString.concat boundary inside the metadata payload too.
    int split = ropeMeta.size() - 2;
    ByteString explicitRope = ropeMeta.substring(0, split).concat(ropeMeta.substring(split));

    // Legacy 0x80 default payload (old producer wrote NOT_DRAINING + INSERT with 0x80 bit set).
    ByteStringOutputStream legacyOut = new ByteStringOutputStream();
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, true, legacyOut);
    coder
        .getWindowsCoder()
        .encode(ImmutableList.of(manyWindows.get(0)), legacyOut, Coder.Context.NESTED);
    legacyOut.write(
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setDrain(BeamFnApi.Elements.DrainMode.Enum.NOT_DRAINING)
            .setValueKind(BeamFnApi.Elements.ValueKind.Enum.INSERT)
            .build()
            .toByteArray());
    ByteString legacy0x80Meta = legacyOut.toByteStringAndReset();

    // Empty trailing metadata with 0x80 set.
    ByteStringOutputStream emptyTrailingOut = new ByteStringOutputStream();
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, true, emptyTrailingOut);
    coder
        .getWindowsCoder()
        .encode(ImmutableList.of(manyWindows.get(0)), emptyTrailingOut, Coder.Context.NESTED);
    ByteString emptyTrailingMeta = emptyTrailingOut.toByteStringAndReset();

    assertEquals(
        drainMeta,
        WindmillMetadataCodec.decodeAdditionalMetadata(coder.getWindowsCoder(), explicitRope));
    assertEquals(
        BeamFnApi.Elements.ElementMetadata.getDefaultInstance(),
        WindmillMetadataCodec.decodeAdditionalMetadata(coder.getWindowsCoder(), emptyTrailingMeta));
    assertEquals(
        manyWindows,
        ImmutableList.copyOf(
            WindmillMetadataCodec.decodeMetadataWindows(coder.getWindowsCoder(), explicitRope)));

    when(mockContext.getWorkItem())
        .thenReturn(
            Windmill.WorkItem.newBuilder()
                .setKey(ByteString.copyFromUtf8("key"))
                .setWorkToken(0)
                .addMessageBundles(
                    Windmill.InputMessageBundle.newBuilder()
                        .setSourceComputationId("stream")
                        .addMessages(
                            Windmill.Message.newBuilder()
                                .setTimestamp(1000)
                                .setData(ByteString.copyFromUtf8("rope"))
                                .setMetadata(explicitRope))
                        .addMessages(
                            Windmill.Message.newBuilder()
                                .setTimestamp(2000)
                                .setData(ByteString.copyFromUtf8("legacy"))
                                .setMetadata(legacy0x80Meta))
                        .addMessages(
                            Windmill.Message.newBuilder()
                                .setTimestamp(3000)
                                .setData(ByteString.copyFromUtf8("empty-trailing"))
                                .setMetadata(emptyTrailingMeta)))
                .build());

    Map<String, Object> spec = new HashMap<>();
    spec.put(PropertyNames.OBJECT_TYPE_NAME, "UngroupedWindmillReader");
    @SuppressWarnings("unchecked")
    UngroupedWindmillReader<String> reader =
        (UngroupedWindmillReader<String>)
            new UngroupedWindmillReader.Factory()
                .create(CloudObject.fromSpec(spec), coder, null, mockContext, null);

    try (NativeReader.NativeReaderIterator<WindowedValue<String>> iter = reader.iterator()) {
      assertTrue(iter.start());
      WindowedValue<String> ropeElem = iter.getCurrent();
      assertEquals("rope", ropeElem.getValue());
      assertEquals(manyWindows, ImmutableList.copyOf(ropeElem.getWindows()));
      assertEquals(CausedByDrain.CAUSED_BY_DRAIN, ropeElem.causedByDrain());
      assertEquals(ValueKind.DELETE, ropeElem.getValueKind());
      assertNull(ropeElem.getOpenTelemetryContext());

      assertTrue(iter.advance());
      WindowedValue<String> legacyElem = iter.getCurrent();
      assertEquals("legacy", legacyElem.getValue());
      assertEquals(CausedByDrain.NORMAL, legacyElem.causedByDrain());
      assertEquals(ValueKind.INSERT, legacyElem.getValueKind());
      assertNull(legacyElem.getOpenTelemetryContext());

      assertTrue(iter.advance());
      WindowedValue<String> emptyElem = iter.getCurrent();
      assertEquals("empty-trailing", emptyElem.getValue());
      assertEquals(CausedByDrain.NORMAL, emptyElem.causedByDrain());
      assertEquals(ValueKind.INSERT, emptyElem.getValueKind());
      assertNull(emptyElem.getOpenTelemetryContext());
      assertFalse(iter.advance());
    }

    // Rollback check: decode 0x80-flagged RopeByteString when metadata support is disabled.
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    try (NativeReader.NativeReaderIterator<WindowedValue<String>> iter = reader.iterator()) {
      assertTrue(iter.start());
      WindowedValue<String> rolledBack = iter.getCurrent();
      assertEquals("rope", rolledBack.getValue());
      assertEquals(manyWindows, ImmutableList.copyOf(rolledBack.getWindows()));
      assertFalse(rolledBack.getPaneInfo().isElementMetadata());
      assertEquals(CausedByDrain.NORMAL, rolledBack.causedByDrain());
      assertEquals(ValueKind.INSERT, rolledBack.getValueKind());
    }
  }
}
