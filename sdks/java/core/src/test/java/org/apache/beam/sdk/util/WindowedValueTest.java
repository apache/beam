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
package org.apache.beam.sdk.util;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.Collections;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.InstantCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.CoderProperties;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.PaneInfoCoder;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.Timing;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Iterables;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test case for {@link WindowedValue}. */
@RunWith(JUnit4.class)
public class WindowedValueTest {

  @After
  public void tearDown() {
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
  }

  @Rule public ExpectedException thrown = ExpectedException.none();

  @Test
  public void testWindowedValueCoder() throws CoderException {
    Instant timestamp = new Instant(1234);
    WindowedValue<String> value =
        WindowedValues.of(
            "abc",
            new Instant(1234),
            Arrays.asList(
                new IntervalWindow(timestamp, timestamp.plus(Duration.millis(1000))),
                new IntervalWindow(
                    timestamp.plus(Duration.millis(1000)), timestamp.plus(Duration.millis(2000)))),
            PaneInfo.NO_FIRING);

    Coder<WindowedValue<String>> windowedValueCoder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());

    byte[] encodedValue = CoderUtils.encodeToByteArray(windowedValueCoder, value);
    WindowedValue<String> decodedValue =
        CoderUtils.decodeFromByteArray(windowedValueCoder, encodedValue);

    Assert.assertEquals(value.getValue(), decodedValue.getValue());
    Assert.assertEquals(value.getTimestamp(), decodedValue.getTimestamp());
    Assert.assertArrayEquals(value.getWindows().toArray(), decodedValue.getWindows().toArray());
  }

  @Test
  public void testWindowedValueWithElementMetadataCoder() throws CoderException {
    WindowedValues.WindowedValueCoder.setMetadataSupported();

    Context context =
        Context.current()
            .with(
                Span.wrap(
                    SpanContext.create(
                        "ff000000000000000000000000000041",
                        "ff00000000000041",
                        TraceFlags.getSampled(),
                        TraceState.builder().put("foo", "bar").put("bar", "baz").build())));

    Instant timestamp = new Instant(1234);
    WindowedValue<String> value =
        WindowedValues.of(
            "abc",
            new Instant(1234),
            Arrays.asList(
                new IntervalWindow(timestamp, timestamp.plus(Duration.millis(1000))),
                new IntervalWindow(
                    timestamp.plus(Duration.millis(1000)), timestamp.plus(Duration.millis(2000)))),
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.CAUSED_BY_DRAIN,
            context,
            ValueKind.DELETE); // drain is persisted as part of metadata

    Coder<WindowedValue<String>> windowedValueCoder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());

    byte[] encodedValue = CoderUtils.encodeToByteArray(windowedValueCoder, value);

    WindowedValue<String> decodedValue =
        CoderUtils.decodeFromByteArray(windowedValueCoder, encodedValue);

    Assert.assertEquals(value.getValue(), decodedValue.getValue());
    Assert.assertEquals(value.getTimestamp(), decodedValue.getTimestamp());
    Assert.assertArrayEquals(value.getWindows().toArray(), decodedValue.getWindows().toArray());
    Assert.assertEquals(CausedByDrain.CAUSED_BY_DRAIN, value.causedByDrain());
    Assert.assertNotNull(value.getOpenTelemetryContext());
    Assert.assertEquals(ValueKind.DELETE, value.getValueKind());
  }

  @Test
  public void testWindowedValueWithValueKindCoder() throws CoderException {
    WindowedValues.WindowedValueCoder.setMetadataSupported();
    Instant timestamp = new Instant(1234);
    WindowedValue<String> value =
        WindowedValues.<String>builder()
            .setValue("abc")
            .setTimestamp(timestamp)
            .setWindows(
                Arrays.asList(new IntervalWindow(timestamp, timestamp.plus(Duration.millis(1000)))))
            .setPaneInfo(PaneInfo.NO_FIRING)
            .setValueKind(ValueKind.UPDATE_BEFORE)
            .build();

    Coder<WindowedValue<String>> windowedValueCoder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());

    byte[] encodedValue = CoderUtils.encodeToByteArray(windowedValueCoder, value);
    WindowedValue<String> decodedValue =
        CoderUtils.decodeFromByteArray(windowedValueCoder, encodedValue);

    Assert.assertEquals(value.getValue(), decodedValue.getValue());
    Assert.assertEquals(value.getTimestamp(), decodedValue.getTimestamp());
    Assert.assertArrayEquals(value.getWindows().toArray(), decodedValue.getWindows().toArray());
    Assert.assertEquals(value.getValueKind(), decodedValue.getValueKind());
  }

  @Test
  public void testFullWindowedValueCoderIsSerializableWithWellKnownCoderType() {
    CoderProperties.coderSerializable(
        WindowedValues.getFullCoder(GlobalWindow.Coder.INSTANCE, GlobalWindow.Coder.INSTANCE));
  }

  @Test
  public void testParamWindowedValueCoderIsSerializableWithWellKnownCoderType() {
    CoderProperties.coderSerializable(
        WindowedValues.getParamWindowedValueCoder(GlobalWindow.Coder.INSTANCE));
  }

  @Test
  public void testValueOnlyWindowedValueCoderIsSerializableWithWellKnownCoderType() {
    CoderProperties.coderSerializable(
        WindowedValues.getValueOnlyCoder(GlobalWindow.Coder.INSTANCE));
  }

  @Test
  public void testExplodeWindowsInNoWindowsCrash() {
    thrown.expect(IllegalArgumentException.class);
    WindowedValues.of("foo", Instant.now(), ImmutableList.of(), PaneInfo.NO_FIRING);
  }

  @Test
  public void testExplodeWindowsInOneWindowEquals() {
    Instant now = Instant.now();
    BoundedWindow window =
        new IntervalWindow(now.minus(Duration.millis(1000L)), now.plus(Duration.millis(1000L)));
    WindowedValue<String> value =
        WindowedValues.of("foo", now, window, PaneInfo.ON_TIME_AND_ONLY_FIRING);

    assertThat(Iterables.getOnlyElement(value.explodeWindows()), equalTo(value));
  }

  @Test
  public void testExplodeWindowsManyWindowsMultipleWindowedValues() {
    Instant now = Instant.now();
    BoundedWindow centerWindow =
        new IntervalWindow(now.minus(Duration.millis(1000L)), now.plus(Duration.millis(1000L)));
    BoundedWindow pastWindow =
        new IntervalWindow(now.minus(Duration.millis(1500L)), now.plus(Duration.millis(500L)));
    BoundedWindow futureWindow =
        new IntervalWindow(now.minus(Duration.millis(500L)), now.plus(Duration.millis(1500L)));
    BoundedWindow futureFutureWindow = new IntervalWindow(now, now.plus(Duration.millis(2000L)));
    PaneInfo paneInfo = PaneInfo.createPane(false, false, Timing.ON_TIME, 3L, 0L);
    WindowedValue<String> value =
        WindowedValues.of(
            "foo",
            now,
            ImmutableList.of(pastWindow, centerWindow, futureWindow, futureFutureWindow),
            paneInfo);

    assertThat(
        value.explodeWindows(),
        containsInAnyOrder(
            WindowedValues.of("foo", now, futureFutureWindow, paneInfo),
            WindowedValues.of("foo", now, futureWindow, paneInfo),
            WindowedValues.of("foo", now, centerWindow, paneInfo),
            WindowedValues.of("foo", now, pastWindow, paneInfo)));

    assertThat(value, not(instanceOf(WindowedValues.SingleWindowedValue.class)));
  }

  @Test
  public void testSingleWindowedValueInGlobalWindow() {
    WindowedValue<Integer> value =
        WindowedValues.of(1, Instant.now(), GlobalWindow.INSTANCE, PaneInfo.NO_FIRING);
    assertThat(value, instanceOf(WindowedValues.SingleWindowedValue.class));
    assertThat(
        ((WindowedValues.SingleWindowedValue) value).getWindow(), equalTo(GlobalWindow.INSTANCE));
  }

  @Test
  public void testSingleWindowedValueInFixedWindow() {
    Instant now = Instant.now();
    BoundedWindow w = new IntervalWindow(now, now.plus(Duration.millis(1)));
    WindowedValue<Integer> value = WindowedValues.of(1, now, w, PaneInfo.NO_FIRING);
    assertThat(value, instanceOf(WindowedValues.SingleWindowedValue.class));
    assertThat(((WindowedValues.SingleWindowedValue) value).getWindow(), equalTo(w));
  }

  @Test
  public void testFullWindowedValueCoderOmitsDefaultElementMetadata() throws Exception {
    Instant timestamp = new Instant(1234);
    IntervalWindow window = new IntervalWindow(timestamp, timestamp.plus(Duration.millis(1000)));
    WindowedValues.FullWindowedValueCoder<String> coder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());

    WindowedValue<String> defaultNullCtx =
        WindowedValues.of("abc", timestamp, window, PaneInfo.NO_FIRING);
    WindowedValue<String> defaultRootCtxWithFlaggedPane =
        WindowedValues.of(
            "abc",
            timestamp,
            window,
            PaneInfo.NO_FIRING.withElementMetadata(true),
            null,
            null,
            CausedByDrain.NORMAL,
            Context.root(),
            ValueKind.INSERT);
    Context nonRootWithoutSpan = Context.root().with(ContextKey.named("custom"), "val");
    WindowedValue<String> defaultNonRootNoSpan =
        WindowedValues.of(
            "abc",
            timestamp,
            window,
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.NORMAL,
            nonRootWithoutSpan,
            ValueKind.INSERT);
    WindowedValue<String> defaultInvalidSpan =
        WindowedValues.of(
            "abc",
            timestamp,
            window,
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.NORMAL,
            Context.root().with(Span.getInvalid()),
            ValueKind.INSERT);

    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    byte[] legacyBytes = CoderUtils.encodeToByteArray(coder, defaultNullCtx);

    WindowedValues.WindowedValueCoder.setMetadataSupported();
    byte[] supportedBytes = CoderUtils.encodeToByteArray(coder, defaultNullCtx);
    byte[] rootCtxBytes = CoderUtils.encodeToByteArray(coder, defaultRootCtxWithFlaggedPane);
    byte[] nonRootNoSpanBytes = CoderUtils.encodeToByteArray(coder, defaultNonRootNoSpan);
    byte[] invalidSpanBytes = CoderUtils.encodeToByteArray(coder, defaultInvalidSpan);
    Assert.assertArrayEquals(legacyBytes, supportedBytes);
    Assert.assertArrayEquals(legacyBytes, rootCtxBytes);
    Assert.assertArrayEquals(legacyBytes, nonRootNoSpanBytes);
    Assert.assertArrayEquals(legacyBytes, invalidSpanBytes);

    WindowedValue<String> decoded = CoderUtils.decodeFromByteArray(coder, supportedBytes);
    Assert.assertEquals("abc", decoded.getValue());
    Assert.assertEquals(timestamp, decoded.getTimestamp());
    Assert.assertEquals(CausedByDrain.NORMAL, decoded.causedByDrain());
    Assert.assertNull(decoded.getOpenTelemetryContext());
    Assert.assertEquals(ValueKind.INSERT, decoded.getValueKind());
    Assert.assertFalse(decoded.getPaneInfo().isElementMetadata());

    // Byte-size observer must match encoded byte count for default, drain/CDC, and traced values.
    Context tracedCtx =
        Context.root()
            .with(
                Span.wrap(
                    SpanContext.create(
                        "ff000000000000000000000000000041",
                        "ff00000000000041",
                        TraceFlags.getSampled(),
                        TraceState.builder().put("foo", "bar").build())));
    WindowedValue<String> drainOnly =
        WindowedValues.of(
            "abc",
            timestamp,
            window,
            PaneInfo.createPane(false, false, Timing.ON_TIME, 3, 2),
            null,
            null,
            CausedByDrain.CAUSED_BY_DRAIN,
            null,
            ValueKind.INSERT);
    WindowedValue<String> tracedOnly =
        WindowedValues.of(
            "abc",
            timestamp,
            window,
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.NORMAL,
            tracedCtx,
            ValueKind.INSERT);
    CoderProperties.testByteCount(
        coder, Coder.Context.NESTED, new WindowedValue[] {defaultNullCtx, drainOnly, tracedOnly});

    WindowedValue<String> decodedTraced =
        CoderUtils.decodeFromByteArray(coder, CoderUtils.encodeToByteArray(coder, tracedOnly));
    Assert.assertNotNull(decodedTraced.getOpenTelemetryContext());
    SpanContext decodedSpan =
        Span.fromContext(decodedTraced.getOpenTelemetryContext()).getSpanContext();
    Assert.assertEquals("ff000000000000000000000000000041", decodedSpan.getTraceId());
    Assert.assertEquals("ff00000000000041", decodedSpan.getSpanId());
    Assert.assertTrue(decodedSpan.isSampled());
    Assert.assertEquals("bar", decodedSpan.getTraceState().get("foo"));
    Assert.assertEquals(CausedByDrain.NORMAL, decodedTraced.causedByDrain());
    Assert.assertEquals(ValueKind.INSERT, decodedTraced.getValueKind());
  }

  @Test
  public void testFullWindowedValueCoderLegacyMetadataAndRollbackFraming() throws Exception {
    Instant timestamp = new Instant(1234);
    IntervalWindow window = new IntervalWindow(timestamp, timestamp.plus(Duration.millis(1000)));
    WindowedValues.FullWindowedValueCoder<String> coder =
        WindowedValues.getFullCoder(StringUtf8Coder.of(), IntervalWindow.getCoder());

    // Build legacy wire bytes: 0x80 bit set with all-default proto, empty proto, and invalid trace.
    ByteArrayOutputStream legacyDefaultStream = new ByteArrayOutputStream();
    InstantCoder.of().encode(timestamp, legacyDefaultStream);
    coder.getWindowsCoder().encode(Collections.singletonList(window), legacyDefaultStream);
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, true, legacyDefaultStream);
    ByteArrayCoder.of()
        .encode(
            BeamFnApi.Elements.ElementMetadata.newBuilder()
                .setDrain(BeamFnApi.Elements.DrainMode.Enum.NOT_DRAINING)
                .setValueKind(BeamFnApi.Elements.ValueKind.Enum.INSERT)
                .build()
                .toByteArray(),
            legacyDefaultStream);
    StringUtf8Coder.of().encode("legacy", legacyDefaultStream, Coder.Context.OUTER);

    ByteArrayOutputStream emptyMetaStream = new ByteArrayOutputStream();
    InstantCoder.of().encode(timestamp, emptyMetaStream);
    coder.getWindowsCoder().encode(Collections.singletonList(window), emptyMetaStream);
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, true, emptyMetaStream);
    ByteArrayCoder.of().encode(new byte[0], emptyMetaStream);
    StringUtf8Coder.of().encode("empty-meta", emptyMetaStream, Coder.Context.OUTER);

    ByteArrayOutputStream malformedTraceStream = new ByteArrayOutputStream();
    InstantCoder.of().encode(timestamp, malformedTraceStream);
    coder.getWindowsCoder().encode(Collections.singletonList(window), malformedTraceStream);
    PaneInfoCoder.INSTANCE.encode(PaneInfo.NO_FIRING, true, malformedTraceStream);
    ByteArrayCoder.of()
        .encode(
            BeamFnApi.Elements.ElementMetadata.newBuilder()
                .setTraceparent("not-a-valid-traceparent")
                .build()
                .toByteArray(),
            malformedTraceStream);
    StringUtf8Coder.of().encode("bad-trace", malformedTraceStream, Coder.Context.OUTER);

    WindowedValues.WindowedValueCoder.setMetadataSupported();
    WindowedValue<String> decodedLegacy =
        CoderUtils.decodeFromByteArray(coder, legacyDefaultStream.toByteArray());
    Assert.assertEquals("legacy", decodedLegacy.getValue());
    Assert.assertEquals(CausedByDrain.NORMAL, decodedLegacy.causedByDrain());
    Assert.assertNull(decodedLegacy.getOpenTelemetryContext());
    Assert.assertEquals(ValueKind.INSERT, decodedLegacy.getValueKind());

    WindowedValue<String> decodedEmpty =
        CoderUtils.decodeFromByteArray(coder, emptyMetaStream.toByteArray());
    Assert.assertEquals("empty-meta", decodedEmpty.getValue());
    Assert.assertNull(decodedEmpty.getOpenTelemetryContext());

    WindowedValue<String> decodedBadTrace =
        CoderUtils.decodeFromByteArray(coder, malformedTraceStream.toByteArray());
    Assert.assertEquals("bad-trace", decodedBadTrace.getValue());
    Assert.assertNull(decodedBadTrace.getOpenTelemetryContext());

    // Encode two elements with metadata ON (first has 0x80 + payload), then decode with metadata
    // OFF (simulating rollback) to verify stream framing stays synchronized across elements.
    ByteArrayOutputStream multiElem = new ByteArrayOutputStream();
    WindowedValue<String> first =
        WindowedValues.of(
            "first-drain",
            timestamp,
            window,
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.CAUSED_BY_DRAIN,
            null,
            ValueKind.DELETE);
    WindowedValue<String> second =
        WindowedValues.of("second-normal", timestamp, window, PaneInfo.NO_FIRING);
    coder.encode(first, multiElem);
    coder.encode(second, multiElem);

    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    ByteArrayInputStream multiIn = new ByteArrayInputStream(multiElem.toByteArray());
    WindowedValue<String> rolledBackFirst = coder.decode(multiIn);
    WindowedValue<String> rolledBackSecond = coder.decode(multiIn);
    Assert.assertEquals("first-drain", rolledBackFirst.getValue());
    Assert.assertFalse(rolledBackFirst.getPaneInfo().isElementMetadata());
    Assert.assertEquals(CausedByDrain.NORMAL, rolledBackFirst.causedByDrain());
    Assert.assertEquals(ValueKind.INSERT, rolledBackFirst.getValueKind());
    Assert.assertEquals("second-normal", rolledBackSecond.getValue());
    Assert.assertEquals(0, multiIn.available());
  }

  @Test
  public void testValueInSingleWindowCoderOmitsDefaultElementMetadataAndHandlesRollback()
      throws Exception {
    Instant timestamp = new Instant(1234);
    IntervalWindow window = new IntervalWindow(timestamp, timestamp.plus(Duration.millis(1000)));
    ValueInSingleWindow.Coder<String> coder =
        ValueInSingleWindow.Coder.of(StringUtf8Coder.of(), IntervalWindow.getCoder());

    ValueInSingleWindow<String> defaultVal =
        ValueInSingleWindow.of("abc", timestamp, window, PaneInfo.NO_FIRING);
    ValueInSingleWindow<String> nonRootNoSpan =
        ValueInSingleWindow.of(
            "abc",
            timestamp,
            window,
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.NORMAL,
            Context.root().with(ContextKey.named("k"), "v"),
            ValueKind.INSERT);
    Context tracedCtx =
        Context.root()
            .with(
                Span.wrap(
                    SpanContext.create(
                        "ff000000000000000000000000000042",
                        "ff00000000000042",
                        TraceFlags.getSampled(),
                        TraceState.getDefault())));
    ValueInSingleWindow<String> drainTracedVal =
        ValueInSingleWindow.of(
            "abc",
            timestamp,
            window,
            PaneInfo.NO_FIRING,
            null,
            null,
            CausedByDrain.CAUSED_BY_DRAIN,
            tracedCtx,
            ValueKind.DELETE);

    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    byte[] legacyBytes = CoderUtils.encodeToByteArray(coder, defaultVal);

    WindowedValues.WindowedValueCoder.setMetadataSupported();
    byte[] supportedBytes = CoderUtils.encodeToByteArray(coder, defaultVal);
    byte[] nonRootNoSpanBytes = CoderUtils.encodeToByteArray(coder, nonRootNoSpan);
    Assert.assertArrayEquals(legacyBytes, supportedBytes);
    Assert.assertArrayEquals(legacyBytes, nonRootNoSpanBytes);

    ValueInSingleWindow<String> decodedDefault =
        CoderUtils.decodeFromByteArray(coder, supportedBytes);
    Assert.assertEquals("abc", decodedDefault.getValue());
    Assert.assertEquals(CausedByDrain.NORMAL, decodedDefault.getCausedByDrain());
    Assert.assertNull(decodedDefault.getOpenTelemetryContext());
    Assert.assertEquals(ValueKind.INSERT, decodedDefault.getValueKind());
    Assert.assertFalse(decodedDefault.getPaneInfo().isElementMetadata());

    byte[] nonDefaultBytes = CoderUtils.encodeToByteArray(coder, drainTracedVal);
    Assert.assertTrue(nonDefaultBytes.length > legacyBytes.length);
    ValueInSingleWindow<String> decodedDrain =
        CoderUtils.decodeFromByteArray(coder, nonDefaultBytes);
    Assert.assertEquals(CausedByDrain.CAUSED_BY_DRAIN, decodedDrain.getCausedByDrain());
    Assert.assertNotNull(decodedDrain.getOpenTelemetryContext());
    Assert.assertEquals(
        "ff000000000000000000000000000042",
        Span.fromContext(decodedDrain.getOpenTelemetryContext()).getSpanContext().getTraceId());
    Assert.assertEquals(ValueKind.DELETE, decodedDrain.getValueKind());

    CoderProperties.testByteCount(
        coder, Coder.Context.NESTED, new ValueInSingleWindow[] {defaultVal, drainTracedVal});

    // Verify rollback framing across two elements in the same stream when metadata is disabled.
    ByteArrayOutputStream multiElem = new ByteArrayOutputStream();
    coder.encode(drainTracedVal, multiElem);
    coder.encode(defaultVal, multiElem);
    WindowedValues.WindowedValueCoder.setMetadataNotSupported();
    ByteArrayInputStream multiIn = new ByteArrayInputStream(multiElem.toByteArray());
    ValueInSingleWindow<String> first = coder.decode(multiIn);
    ValueInSingleWindow<String> second = coder.decode(multiIn);
    Assert.assertEquals("abc", first.getValue());
    Assert.assertFalse(first.getPaneInfo().isElementMetadata());
    Assert.assertEquals(CausedByDrain.NORMAL, first.getCausedByDrain());
    Assert.assertEquals(ValueKind.INSERT, first.getValueKind());
    Assert.assertEquals("abc", second.getValue());
    Assert.assertEquals(0, multiIn.available());
  }
}
