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
import static org.junit.Assert.assertTrue;

import com.google.common.collect.Iterables;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.runners.core.KeyedWorkItem;
import org.apache.beam.runners.core.StateNamespace;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.TimerInternals.TimerData;
import org.apache.beam.runners.dataflow.worker.WindmillKeyedWorkItem.FakeKeyedWorkItemCoder;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillTagEncoding;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillTagEncodingV1;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CollectionCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.testing.CoderProperties;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.PaneInfoCoder;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.Timing;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.hamcrest.Matchers;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.MockitoAnnotations;

/** Tests for {@link WindmillKeyedWorkItem}. */
@RunWith(JUnit4.class)
public class WindmillKeyedWorkItemTest {

  private static final String STATE_FAMILY = "state";
  private static final String KEY = "key";
  private static final ByteString SERIALIZED_KEY = ByteString.copyFromUtf8(KEY);

  private static final Coder<IntervalWindow> WINDOW_CODER = IntervalWindow.getCoder();

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static final Coder<Collection<? extends BoundedWindow>> WINDOWS_CODER =
      (Coder) CollectionCoder.of(WINDOW_CODER);

  private static final Coder<String> VALUE_CODER = StringUtf8Coder.of();
  private static final IntervalWindow WINDOW_1 =
      new IntervalWindow(new Instant(0), new Instant(10));
  private static final StateNamespace STATE_NAMESPACE_1 =
      StateNamespaces.window(WINDOW_CODER, WINDOW_1);
  private static final IntervalWindow WINDOW_2 =
      new IntervalWindow(new Instant(10), new Instant(20));
  private static final StateNamespace STATE_NAMESPACE_2 =
      StateNamespaces.window(WINDOW_CODER, WINDOW_2);

  public WindmillTagEncoding windmillTagEncoding;

  @Before
  public void setUp() {
    MockitoAnnotations.initMocks(this);
    windmillTagEncoding = WindmillTagEncodingV1.instance();
  }

  @After
  public void tearDown() {
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
  }

  @Test
  public void testElementIteration() throws Exception {
    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder().setKey(SERIALIZED_KEY).setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk1 = workItem.addMessageBundlesBuilder();
    chunk1.setSourceComputationId("computation");
    addElement(chunk1, 5, "hello", WINDOW_1, paneInfo(0));
    addElement(chunk1, 7, "world", WINDOW_2, paneInfo(2));
    Windmill.InputMessageBundle.Builder chunk2 = workItem.addMessageBundlesBuilder();
    chunk2.setSourceComputationId("computation");
    addElement(chunk2, 6, "earth", WINDOW_1, paneInfo(1));

    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            workItem.build(),
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            false);

    assertThat(
        keyedWorkItem.elementsIterable(),
        Matchers.contains(
            WindowedValues.of("hello", new Instant(5), WINDOW_1, paneInfo(0)),
            WindowedValues.of("world", new Instant(7), WINDOW_2, paneInfo(2)),
            WindowedValues.of("earth", new Instant(6), WINDOW_1, paneInfo(1))));
  }

  @Test
  public void testElementIterationWithSkipEnabled() throws Exception {
    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder().setKey(SERIALIZED_KEY).setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk1 = workItem.addMessageBundlesBuilder();
    chunk1.setSourceComputationId("computation");
    addElement(chunk1, 5, "hello", WINDOW_1, paneInfo(0));
    addElement(chunk1, 7, "world", WINDOW_2, paneInfo(2));
    Windmill.InputMessageBundle.Builder chunk2 = workItem.addMessageBundlesBuilder();
    chunk2.setSourceComputationId("computation");
    addElement(chunk2, 6, "earth", WINDOW_1, paneInfo(1));

    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            workItem.build(),
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            false,
            true);

    assertThat(
        keyedWorkItem.elementsIterable(),
        Matchers.contains(
            WindowedValues.of("hello", new Instant(5), WINDOW_1, paneInfo(0)),
            WindowedValues.of("world", new Instant(7), WINDOW_2, paneInfo(2)),
            WindowedValues.of("earth", new Instant(6), WINDOW_1, paneInfo(1))));
  }

  @Test
  public void testElementIterationSkips() throws Exception {
    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder().setKey(SERIALIZED_KEY).setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk1 = workItem.addMessageBundlesBuilder();
    chunk1.setSourceComputationId("computation");
    addElement(chunk1, 5, "hello", WINDOW_1, paneInfo(0));
    addCorruptedElement(chunk1);
    Windmill.InputMessageBundle.Builder chunk2 = workItem.addMessageBundlesBuilder();
    chunk2.setSourceComputationId("computation");
    addElement(chunk2, 6, "earth", WINDOW_1, paneInfo(1));

    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            workItem.build(),
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            false,
            true);

    assertThat(
        keyedWorkItem.elementsIterable(),
        Matchers.contains(
            WindowedValues.of("hello", new Instant(5), WINDOW_1, paneInfo(0)),
            WindowedValues.of("earth", new Instant(6), WINDOW_1, paneInfo(1))));
  }

  @Test
  public void testElementIterationAllSkips() throws Exception {
    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder().setKey(SERIALIZED_KEY).setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk1 = workItem.addMessageBundlesBuilder();
    chunk1.setSourceComputationId("computation");
    addCorruptedElement(chunk1);
    addCorruptedElement(chunk1);
    Windmill.InputMessageBundle.Builder chunk2 = workItem.addMessageBundlesBuilder();
    chunk2.setSourceComputationId("computation");
    addCorruptedElement(chunk2);

    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            workItem.build(),
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            false,
            true);

    assertTrue(Iterables.isEmpty(keyedWorkItem.elementsIterable()));
  }

  private void addElement(
      Windmill.InputMessageBundle.Builder chunk,
      long timestamp,
      String value,
      IntervalWindow window,
      PaneInfo pane)
      throws IOException {
    ByteString encodedMetadata =
        WindmillMetadataCodec.encodeMetadata(
            WINDOWS_CODER,
            Collections.singletonList(window),
            pane,
            BeamFnApi.Elements.ElementMetadata.newBuilder().build());
    chunk
        .addMessagesBuilder()
        .setTimestamp(WindmillTimeUtils.harnessToWindmillTimestamp(new Instant(timestamp)))
        .setData(ByteString.copyFromUtf8(value))
        .setMetadata(encodedMetadata);
  }

  private void addElementWithMetadata(
      Windmill.InputMessageBundle.Builder chunk,
      long timestamp,
      String value,
      IntervalWindow window,
      PaneInfo pane,
      BeamFnApi.Elements.ElementMetadata metadata)
      throws IOException {
    ByteString encodedMetadata =
        WindmillMetadataCodec.encodeMetadata(
            WINDOWS_CODER, Collections.singletonList(window), pane, metadata);
    chunk
        .addMessagesBuilder()
        .setTimestamp(WindmillTimeUtils.harnessToWindmillTimestamp(new Instant(timestamp)))
        .setData(ByteString.copyFromUtf8(value))
        .setMetadata(encodedMetadata);
  }

  private void addCorruptedElement(Windmill.InputMessageBundle.Builder chunk) {
    chunk
        .addMessagesBuilder()
        .setTimestamp(1)
        .setData(ByteString.copyFromUtf8("bad data"))
        .setMetadata(ByteString.copyFromUtf8("bad metadata"));
  }

  private PaneInfo paneInfo(int index) {
    return PaneInfo.createPane(false, false, Timing.EARLY, index, -1);
  }

  /** Make sure that event time timers are processed before other timers. */
  @Test
  public void testTimerOrdering() throws Exception {
    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(SERIALIZED_KEY)
            .setWorkToken(17)
            .setTimers(
                Windmill.TimerBundle.newBuilder()
                    .addTimers(
                        makeSerializedTimer(STATE_NAMESPACE_1, 0, Windmill.Timer.Type.REALTIME))
                    .addTimers(
                        makeSerializedTimer(STATE_NAMESPACE_1, 1, Windmill.Timer.Type.WATERMARK))
                    .addTimers(
                        makeSerializedTimer(STATE_NAMESPACE_1, 2, Windmill.Timer.Type.REALTIME))
                    .addTimers(
                        makeSerializedTimer(STATE_NAMESPACE_2, 3, Windmill.Timer.Type.WATERMARK))
                    .build())
            .build();

    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY, workItem, WINDOW_CODER, WINDOWS_CODER, VALUE_CODER, windmillTagEncoding, false);

    assertThat(
        keyedWorkItem.timersIterable(),
        Matchers.contains(
            makeTimer(STATE_NAMESPACE_1, 1, TimeDomain.EVENT_TIME),
            makeTimer(STATE_NAMESPACE_2, 3, TimeDomain.EVENT_TIME),
            makeTimer(STATE_NAMESPACE_1, 0, TimeDomain.PROCESSING_TIME),
            makeTimer(STATE_NAMESPACE_1, 2, TimeDomain.PROCESSING_TIME)));
  }

  private Windmill.Timer makeSerializedTimer(
      StateNamespace ns, long timestamp, Windmill.Timer.Type type) {
    return Windmill.Timer.newBuilder()
        .setTag(
            windmillTagEncoding.timerTag(
                WindmillTimerType.SYSTEM_TIMER,
                TimerData.of(
                    ns,
                    new Instant(timestamp),
                    new Instant(timestamp),
                    timerTypeToTimeDomain(type),
                    CausedByDrain.NORMAL)))
        .setTimestamp(WindmillTimeUtils.harnessToWindmillTimestamp(new Instant(timestamp)))
        .setType(type)
        .setStateFamily(STATE_FAMILY)
        .build();
  }

  private static TimerData makeTimer(StateNamespace ns, long timestamp, TimeDomain domain) {
    return TimerData.of(
        ns, new Instant(timestamp), new Instant(timestamp), domain, CausedByDrain.NORMAL);
  }

  private static TimerData makeDrainingTimer(StateNamespace ns, long timestamp, TimeDomain domain) {
    return TimerData.of(
        ns, new Instant(timestamp), new Instant(timestamp), domain, CausedByDrain.CAUSED_BY_DRAIN);
  }

  @Test
  public void testCoderIsSerializableWithWellKnownCoderType() {
    CoderProperties.coderSerializable(
        FakeKeyedWorkItemCoder.of(
            KvCoder.of(GlobalWindow.Coder.INSTANCE, GlobalWindow.Coder.INSTANCE)));
  }

  @Test
  public void testDrainPropagated() throws Exception {
    WindowedValues.FullWindowedValueCoder.setMetadataSupported();
    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(SERIALIZED_KEY)
            .setTimers(
                Windmill.TimerBundle.newBuilder()
                    .addTimers(
                        makeSerializedTimer(STATE_NAMESPACE_2, 3, Windmill.Timer.Type.WATERMARK))
                    .build())
            .setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk1 = workItem.addMessageBundlesBuilder();
    chunk1.setSourceComputationId("computation");
    addElementWithMetadata(
        chunk1,
        5,
        "hello",
        WINDOW_1,
        paneInfo(0),
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING)
            .build());
    addElementWithMetadata(
        chunk1,
        7,
        "world",
        WINDOW_2,
        paneInfo(2),
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setDrain(BeamFnApi.Elements.DrainMode.Enum.NOT_DRAINING)
            .build());
    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            workItem.build(),
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            true);

    Iterator<WindowedValue<String>> iterator = keyedWorkItem.elementsIterable().iterator();
    Assert.assertEquals(CausedByDrain.CAUSED_BY_DRAIN, iterator.next().causedByDrain());
    Assert.assertEquals(CausedByDrain.NORMAL, iterator.next().causedByDrain());

    assertThat(
        keyedWorkItem.timersIterable(),
        Matchers.contains(makeDrainingTimer(STATE_NAMESPACE_2, 3, TimeDomain.EVENT_TIME)));
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
  }

  @Test
  public void testValueKindPropagated() throws Exception {
    WindowedValues.WindowedValueCoder.setMetadataSupported();
    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder().setKey(SERIALIZED_KEY).setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk1 = workItem.addMessageBundlesBuilder();
    chunk1.setSourceComputationId("computation");
    addElementWithMetadata(
        chunk1,
        5,
        "hello",
        WINDOW_1,
        paneInfo(0),
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setValueKind(BeamFnApi.Elements.ValueKind.Enum.UPDATE_AFTER)
            .build());
    addElementWithMetadata(
        chunk1,
        7,
        "world",
        WINDOW_2,
        paneInfo(2),
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setValueKind(BeamFnApi.Elements.ValueKind.Enum.DELETE)
            .build());
    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            workItem.build(),
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            true);

    Iterator<WindowedValue<String>> iterator = keyedWorkItem.elementsIterable().iterator();
    Assert.assertEquals(ValueKind.UPDATE_AFTER, iterator.next().getValueKind());
    Assert.assertEquals(ValueKind.DELETE, iterator.next().getValueKind());
  }

  @Test
  public void testElementMetadataOmissionTraceRopeAndRollback() throws Exception {
    WindowedValues.WindowedValueCoder.setMetadataSupported();
    Context traceCtx =
        Context.root()
            .with(
                Span.wrap(
                    SpanContext.create(
                        "ff000000000000000000000000000061",
                        "ff00000000000061",
                        TraceFlags.getSampled(),
                        TraceState.builder().put("k", "v").build())));
    BeamFnApi.Elements.ElementMetadata.Builder tracedProto =
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING);
    WindmillOpenTelemetryContextPropagator.set(traceCtx, tracedProto);

    List<BoundedWindow> manyWindows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      manyWindows.add(new IntervalWindow(new Instant(i * 10L), new Instant((i + 1) * 10L)));
    }
    ByteString ropeTracedMeta =
        WindmillMetadataCodec.encodeMetadata(
            WINDOWS_CODER, manyWindows, PaneInfo.NO_FIRING, tracedProto.build());
    int split = ropeTracedMeta.size() - 5;
    ByteString explicitRope =
        ropeTracedMeta.substring(0, split).concat(ropeTracedMeta.substring(split));

    // Legacy 0x80 default metadata bytes.
    ByteStringOutputStream legacyOut = new ByteStringOutputStream();
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, true, legacyOut);
    WINDOWS_CODER.encode(Collections.singletonList(WINDOW_1), legacyOut, Coder.Context.NESTED);
    legacyOut.write(
        BeamFnApi.Elements.ElementMetadata.newBuilder()
            .setDrain(BeamFnApi.Elements.DrainMode.Enum.NOT_DRAINING)
            .setValueKind(BeamFnApi.Elements.ValueKind.Enum.INSERT)
            .build()
            .toByteArray());
    ByteString legacy0x80Meta = legacyOut.toByteStringAndReset();

    Windmill.WorkItem.Builder workItem =
        Windmill.WorkItem.newBuilder().setKey(SERIALIZED_KEY).setWorkToken(17);
    Windmill.InputMessageBundle.Builder chunk = workItem.addMessageBundlesBuilder();
    chunk.setSourceComputationId("computation");
    // 1) Default metadata (omitted on wire)
    addElementWithMetadata(
        chunk,
        5,
        "default",
        WINDOW_1,
        PaneInfo.NO_FIRING,
        BeamFnApi.Elements.ElementMetadata.getDefaultInstance());
    // 2) RopeByteString with traced + drain metadata
    chunk
        .addMessagesBuilder()
        .setTimestamp(6000)
        .setData(ByteString.copyFromUtf8("rope-traced"))
        .setMetadata(explicitRope);
    // 3) Legacy 0x80 default metadata
    chunk
        .addMessagesBuilder()
        .setTimestamp(7000)
        .setData(ByteString.copyFromUtf8("legacy-0x80"))
        .setMetadata(legacy0x80Meta);

    Windmill.WorkItem builtWorkItem = workItem.build();
    KeyedWorkItem<String, String> keyedWorkItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            builtWorkItem,
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            true);

    Iterator<WindowedValue<String>> it = keyedWorkItem.elementsIterable().iterator();
    WindowedValue<String> defaultElem = it.next();
    Assert.assertEquals("default", defaultElem.getValue());
    Assert.assertFalse(defaultElem.getPaneInfo().isElementMetadata());
    Assert.assertEquals(CausedByDrain.NORMAL, defaultElem.causedByDrain());
    Assert.assertEquals(ValueKind.INSERT, defaultElem.getValueKind());
    Assert.assertNull(defaultElem.getOpenTelemetryContext());

    WindowedValue<String> ropeElem = it.next();
    Assert.assertEquals("rope-traced", ropeElem.getValue());
    Assert.assertEquals(manyWindows, new ArrayList<>(ropeElem.getWindows()));
    Assert.assertEquals(CausedByDrain.CAUSED_BY_DRAIN, ropeElem.causedByDrain());
    Assert.assertNotNull(ropeElem.getOpenTelemetryContext());
    Assert.assertEquals(
        "ff000000000000000000000000000061",
        Span.fromContext(ropeElem.getOpenTelemetryContext()).getSpanContext().getTraceId());

    WindowedValue<String> legacyElem = it.next();
    Assert.assertEquals("legacy-0x80", legacyElem.getValue());
    Assert.assertEquals(CausedByDrain.NORMAL, legacyElem.causedByDrain());
    Assert.assertEquals(ValueKind.INSERT, legacyElem.getValueKind());
    Assert.assertNull(legacyElem.getOpenTelemetryContext());
    Assert.assertFalse(it.hasNext());

    // Rollback check: decode 0x80 RopeByteString when metadata support is disabled.
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    KeyedWorkItem<String, String> rollbackItem =
        new WindmillKeyedWorkItem<>(
            KEY,
            builtWorkItem,
            WINDOW_CODER,
            WINDOWS_CODER,
            VALUE_CODER,
            windmillTagEncoding,
            true);
    Iterator<WindowedValue<String>> rbIt = rollbackItem.elementsIterable().iterator();
    rbIt.next();
    WindowedValue<String> rbRope = rbIt.next();
    Assert.assertEquals("rope-traced", rbRope.getValue());
    Assert.assertEquals(manyWindows, new ArrayList<>(rbRope.getWindows()));
    Assert.assertFalse(rbRope.getPaneInfo().isElementMetadata());
    Assert.assertEquals(CausedByDrain.NORMAL, rbRope.causedByDrain());
    Assert.assertNull(rbRope.getOpenTelemetryContext());
  }

  private static TimeDomain timerTypeToTimeDomain(Windmill.Timer.Type type) {
    switch (type) {
      case REALTIME:
        return TimeDomain.PROCESSING_TIME;
      case DEPENDENT_REALTIME:
        return TimeDomain.SYNCHRONIZED_PROCESSING_TIME;
      case WATERMARK:
        return TimeDomain.EVENT_TIME;
      default:
        throw new IllegalArgumentException("Unsupported timer type " + type);
    }
  }
}
