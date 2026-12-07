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
package org.apache.beam.sdk.values;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkNotNull;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkState;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CollectionCoder;
import org.apache.beam.sdk.coders.InstantCoder;
import org.apache.beam.sdk.coders.StructuredCoder;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.PaneInfoCoder;
import org.apache.beam.sdk.util.VarInt;
import org.apache.beam.sdk.util.WindowedValueReceiver;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.MoreObjects;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Iterables;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.io.ByteStreams;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.dataflow.qual.Pure;
import org.joda.time.Instant;

/**
 * Implementations of {@link org.apache.beam.sdk.values.WindowedValue} and static utility methods.
 *
 * <p>These are primarily intended for internal use by Beam SDK developers and runner developers.
 * Backwards incompatible changes will likely occur.
 */
@Internal
public class WindowedValues {
  private WindowedValues() {} // non-instantiable utility class

  public static <T> Builder<T> builder() {
    return new Builder<>();
  }

  /** Create a Builder that takes element metadata from the provideed delegate. */
  public static <T> Builder<T> builder(WindowedValue<T> template) {
    return new Builder<T>()
        .setValue(template.getValue())
        .setTimestamp(template.getTimestamp())
        .setWindows(template.getWindows())
        .setPaneInfo(template.getPaneInfo())
        .setRecordOffset(template.getRecordOffset())
        .setRecordId(template.getRecordId())
        .setCausedByDrain(template.causedByDrain())
        .setOpenTelemetryContext(template.getOpenTelemetryContext())
        .setValueKind(template.getValueKind());
  }

  public static class Builder<T> implements OutputBuilder<T> {

    // Because T itself can be nullable, checking `maybeValue == null` cannot determine if it is set
    // or
    // not.
    //
    // Note also that JDK Optional class is written in such a way that it cannot have a nullable
    // type
    // for T (rendering it largely useless for its one reason for existing - composable
    // presence/absence).
    private @Nullable T maybeValue;
    private boolean hasValue = false;

    private @MonotonicNonNull WindowedValueReceiver<T> receiver;
    private @MonotonicNonNull PaneInfo paneInfo;
    private @MonotonicNonNull Instant timestamp;
    private @MonotonicNonNull Collection<? extends BoundedWindow> windows;
    private @Nullable String recordId;
    private @Nullable Long recordOffset;
    private CausedByDrain causedByDrain = CausedByDrain.NORMAL;
    private ValueKind valueKind = ValueKind.INSERT;

    @Override
    public Builder<T> setValue(T value) {
      this.hasValue = true;
      this.maybeValue = value;
      return this;
    }

    @Override
    public Builder<T> setTimestamp(Instant timestamp) {
      this.timestamp = timestamp;
      return this;
    }

    @Override
    public Builder<T> setWindows(Collection<? extends BoundedWindow> windows) {
      this.windows = windows;
      return this;
    }

    @Override
    public Builder<T> setPaneInfo(PaneInfo paneInfo) {
      this.paneInfo = paneInfo;
      return this;
    }

    @Override
    public Builder<T> setWindow(BoundedWindow window) {
      return setWindows(Collections.singleton(window));
    }

    @Override
    public Builder<T> setRecordId(@Nullable String recordId) {
      this.recordId = recordId;
      return this;
    }

    @Override
    public Builder<T> setRecordOffset(@Nullable Long recordOffset) {
      this.recordOffset = recordOffset;
      return this;
    }

    @Override
    public Builder<T> setCausedByDrain(CausedByDrain causedByDrain) {
      checkStateNotNull(causedByDrain, "CausedByDrain is null");
      this.causedByDrain = causedByDrain;
      return this;
    }

    @Override
    public Builder<T> setOpenTelemetryContext(@Nullable Context ignored) {
      return this;
    }

    @Override
    public Builder<T> setValueKind(ValueKind valueKind) {
      checkStateNotNull(valueKind, "ValueKind is null");
      this.valueKind = valueKind;
      return this;
    }

    public Builder<T> setReceiver(WindowedValueReceiver<T> receiver) {
      this.receiver = receiver;
      return this;
    }

    @Override
    public T getValue() {
      // If T is itself a nullable type, then this checkState ensures it is set, whether or not it
      // is null.
      // If T is a non-nullable type, this checkState ensures it is not null.
      checkState(hasValue, "Value not set");
      return getValueIgnoringNullness();
    }

    // This method is a way to @Nullable T to polymorphic-in-nullness T
    @SuppressWarnings("nullness")
    T getValueIgnoringNullness() {
      return maybeValue;
    }

    @Override
    public Instant getTimestamp() {
      checkStateNotNull(timestamp, "Timestamp not set");
      return timestamp;
    }

    @Override
    public @Nullable Context getOpenTelemetryContext() {
      // builder may have different context set at the beginning of parDo
      // when building WindowedValue we should take current context from storage.
      return Context.current();
    }

    @Override
    public Collection<? extends BoundedWindow> getWindows() {
      checkStateNotNull(windows, "Windows not set");
      return windows;
    }

    @Override
    public PaneInfo getPaneInfo() {
      checkStateNotNull(paneInfo, "PaneInfo not set");
      return paneInfo;
    }

    @Override
    public @Nullable String getRecordId() {
      return recordId;
    }

    @Override
    public @Nullable Long getRecordOffset() {
      return recordOffset;
    }

    @Override
    public CausedByDrain causedByDrain() {
      checkStateNotNull(causedByDrain, "CausedByDrain not set");
      return causedByDrain;
    }

    @Override
    public ValueKind getValueKind() {
      checkStateNotNull(valueKind, "ValueKind not set");
      return valueKind;
    }

    @Override
    public Collection<Builder<T>> explodeWindows() {
      throw new UnsupportedOperationException(
          "Cannot explodeWindows() on WindowedValue builder; use build().explodeWindows()");
    }

    @Override
    @Pure
    public <OtherT> Builder<OtherT> withValue(OtherT newValue) {
      // because of erasure, this type system lie is safe
      return ((Builder<OtherT>) builder(this)).setValue(newValue);
    }

    @Override
    public void output() {
      try {
        checkStateNotNull(receiver, "A WindowedValueReceiver must be set via setReceiver()")
            .output(build());
      } catch (Exception exc) {
        if (exc instanceof RuntimeException) {
          throw (RuntimeException) exc;
        } else {
          throw new RuntimeException("Exception thrown when outputting WindowedValue", exc);
        }
      }
    }

    public WindowedValue<T> build() {
      return WindowedValues.of(
          getValue(),
          getTimestamp(),
          getWindows(),
          getPaneInfo(),
          getRecordId(),
          getRecordOffset(),
          causedByDrain(),
          getOpenTelemetryContext(),
          getValueKind());
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this)
          .add("value", getValue())
          .add("timestamp", getTimestamp())
          .add("windows", getWindows())
          .add("paneInfo", getPaneInfo())
          .add("causedByDrain", causedByDrain())
          .add("valueKind", getValueKind())
          .add("receiver", receiver)
          .toString();
    }
  }

  public static <T> WindowedValue<T> of(
      T value, Instant timestamp, Collection<? extends BoundedWindow> windows, PaneInfo paneInfo) {
    return of(
        value,
        timestamp,
        windows,
        paneInfo,
        null,
        null,
        CausedByDrain.NORMAL,
        null,
        ValueKind.INSERT);
  }

  /** Returns a {@code WindowedValue} with the given value, timestamp, and windows. */
  public static <T> WindowedValue<T> of(
      T value,
      Instant timestamp,
      Collection<? extends BoundedWindow> windows,
      PaneInfo paneInfo,
      @Nullable String currentRecordId,
      @Nullable Long currentRecordOffset,
      CausedByDrain causedByDrain,
      @Nullable Context openTelemetryContext,
      ValueKind valueKind) {
    checkArgument(paneInfo != null, "WindowedValue requires PaneInfo, but it was null");
    checkArgument(windows.size() > 0, "WindowedValue requires windows, but there were none");
    checkArgument(causedByDrain != null, "WindowedValue requires CausedByDrain, but it was null");
    checkArgument(valueKind != null, "WindowedValue requires ValueKind, but it was null");
    if (windows.size() == 1) {
      return of(
          value,
          timestamp,
          windows.iterator().next(),
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    } else {
      return new TimestampedValueInMultipleWindows<>(
          value,
          timestamp,
          windows,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    }
  }

  /**
   * @deprecated for use only in compatibility with old broken code
   */
  @Deprecated
  static <T> WindowedValue<T> createWithoutValidation(
      T value,
      Instant timestamp,
      Collection<? extends BoundedWindow> windows,
      PaneInfo paneInfo,
      CausedByDrain causedByDrain,
      @Nullable Context openTelemetryContext,
      ValueKind valueKind) {
    if (windows.size() == 1) {
      return of(
          value,
          timestamp,
          windows.iterator().next(),
          paneInfo,
          null,
          null,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    } else {
      return new TimestampedValueInMultipleWindows<>(
          value,
          timestamp,
          windows,
          paneInfo,
          null,
          null,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    }
  }

  /** Returns a {@code WindowedValue} with the given value, timestamp, and window. */
  public static <T> WindowedValue<T> of(
      T value, Instant timestamp, BoundedWindow window, PaneInfo paneInfo) {
    checkArgument(paneInfo != null, "WindowedValue requires PaneInfo, but it was null");

    return of(
        value,
        timestamp,
        window,
        paneInfo,
        null,
        null,
        CausedByDrain.NORMAL,
        null,
        ValueKind.INSERT);
  }

  public static <T> WindowedValue<T> of(
      T value,
      Instant timestamp,
      BoundedWindow window,
      PaneInfo paneInfo,
      @Nullable String currentRecordId,
      @Nullable Long currentRecordOffset,
      CausedByDrain causedByDrain,
      @Nullable Context openTelemetryContext,
      ValueKind valueKind) {
    checkArgument(paneInfo != null, "WindowedValue requires PaneInfo, but it was null");
    checkArgument(causedByDrain != null, "WindowedValue requires CausedByDrain, but it was null");
    checkArgument(valueKind != null, "WindowedValue requires ValueKind, but it was null");

    boolean isGlobal = GlobalWindow.INSTANCE.equals(window);
    if (isGlobal && BoundedWindow.TIMESTAMP_MIN_VALUE.equals(timestamp)) {
      return new ValueInGlobalWindow<>(
          value,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    } else if (isGlobal) {
      return new TimestampedValueInGlobalWindow<>(
          value,
          timestamp,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    } else {
      return new TimestampedValueInSingleWindow<>(
          value,
          timestamp,
          window,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    }
  }

  /**
   * Returns a {@code WindowedValue} with the given value in the {@link GlobalWindow} using the
   * default timestamp and pane.
   */
  public static <T> WindowedValue<T> valueInGlobalWindow(T value) {
    return new ValueInGlobalWindow<>(
        value, PaneInfo.NO_FIRING, null, null, CausedByDrain.NORMAL, null, ValueKind.INSERT);
  }

  /**
   * Returns a {@code WindowedValue} with the given value in the {@link GlobalWindow} using the
   * default timestamp and the specified pane.
   */
  public static <T> WindowedValue<T> valueInGlobalWindow(T value, PaneInfo paneInfo) {
    return new ValueInGlobalWindow<>(
        value, paneInfo, null, null, CausedByDrain.NORMAL, null, ValueKind.INSERT);
  }

  /**
   * Returns a {@code WindowedValue} with the given value and timestamp, {@code GlobalWindow} and
   * default pane.
   */
  public static <T> WindowedValue<T> timestampedValueInGlobalWindow(T value, Instant timestamp) {
    if (BoundedWindow.TIMESTAMP_MIN_VALUE.equals(timestamp)) {
      return valueInGlobalWindow(value);
    } else {
      return new TimestampedValueInGlobalWindow<>(
          value,
          timestamp,
          PaneInfo.NO_FIRING,
          null,
          null,
          CausedByDrain.NORMAL,
          null,
          ValueKind.INSERT);
    }
  }

  /**
   * Returns a {@code WindowedValue} with the given value, timestamp, and pane in the {@code
   * GlobalWindow}.
   */
  public static <T> WindowedValue<T> timestampedValueInGlobalWindow(
      T value, Instant timestamp, PaneInfo paneInfo) {
    if (paneInfo.equals(PaneInfo.NO_FIRING)) {
      return timestampedValueInGlobalWindow(value, timestamp);
    } else {
      return new TimestampedValueInGlobalWindow<>(
          value, timestamp, paneInfo, null, null, CausedByDrain.NORMAL, null, ValueKind.INSERT);
    }
  }

  /**
   * Returns a new {@code WindowedValue} that is a copy of this one, but with a different value,
   * which may have a new type {@code NewT}.
   */
  public static <OldT, NewT> WindowedValue<NewT> withValue(
      WindowedValue<OldT> windowedValue, NewT newValue) {
    return WindowedValues.of(
        newValue,
        windowedValue.getTimestamp(),
        windowedValue.getWindows(),
        windowedValue.getPaneInfo(),
        windowedValue.getRecordId(),
        windowedValue.getRecordOffset(),
        windowedValue.causedByDrain(),
        windowedValue.getOpenTelemetryContext(),
        windowedValue.getValueKind());
  }

  public static <T> boolean equals(
      @Nullable WindowedValue<T> left, @Nullable WindowedValue<T> right) {
    if (left == null) {
      return right == null;
    }

    if (right == null) {
      return false;
    }

    // Compare timestamps first as they are most likely to differ.
    // Also compare timestamps according to millis-since-epoch because otherwise expensive
    // comparisons are made on their Chronology objects.
    return left.getTimestamp().isEqual(right.getTimestamp())
        && Objects.equals(left.getValue(), right.getValue())
        && Iterables.elementsEqual(left.getWindows(), right.getWindows())
        && Objects.equals(left.getPaneInfo(), right.getPaneInfo())
        && Objects.equals(left.getValueKind(), right.getValueKind());
  }

  public static <T> int hashCode(WindowedValue<T> windowedValue) {
    // Hash only the millis of the timestamp to be consistent with equals
    return Objects.hash(
        windowedValue.getValue(),
        windowedValue.getTimestamp().getMillis(),
        windowedValue.getWindows(),
        windowedValue.getPaneInfo(),
        windowedValue.getValueKind());
  }

  private static final Collection<? extends BoundedWindow> GLOBAL_WINDOWS =
      Collections.singletonList(GlobalWindow.INSTANCE);

  /** A {@link WindowedValues} which holds exactly single window per value. */
  public interface SingleWindowedValue {

    /** Returns the single window associated with this value. */
    BoundedWindow getWindow();
  }

  /**
   * An abstract superclass for implementations of {@link WindowedValues} that stores the value and
   * pane info.
   */
  private abstract static class SimpleWindowedValue<T> implements WindowedValue<T> {

    private final T value;
    private final PaneInfo paneInfo;
    private final @Nullable String currentRecordId;
    private final @Nullable Long currentRecordOffset;
    private final CausedByDrain causedByDrain;
    private final @Nullable Context context;
    private final ValueKind valueKind;

    @Override
    public @Nullable String getRecordId() {
      return currentRecordId;
    }

    @Override
    public @Nullable Long getRecordOffset() {
      return currentRecordOffset;
    }

    @Override
    public CausedByDrain causedByDrain() {
      return causedByDrain;
    }

    @Override
    public ValueKind getValueKind() {
      return valueKind;
    }

    protected SimpleWindowedValue(
        T value,
        PaneInfo paneInfo,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context context,
        ValueKind valueKind) {
      this.value = value;
      this.paneInfo = checkNotNull(paneInfo);
      this.currentRecordId = currentRecordId;
      this.currentRecordOffset = currentRecordOffset;
      this.causedByDrain = causedByDrain;
      this.context = context;
      this.valueKind = checkNotNull(valueKind, "ValueKind is null");
    }

    @Override
    public PaneInfo getPaneInfo() {
      return paneInfo;
    }

    @Override
    public T getValue() {
      return value;
    }

    @Override
    public @Nullable Context getOpenTelemetryContext() {
      return context;
    }

    @Override
    public Iterable<WindowedValue<T>> explodeWindows() {
      if (this.getWindows().size() == 1) {
        return ImmutableList.of(this);
      }
      ImmutableList.Builder<WindowedValue<T>> windowedValues = ImmutableList.builder();
      for (BoundedWindow w : this.getWindows()) {
        windowedValues.add(
            WindowedValues.of(this.getValue(), this.getTimestamp(), w, this.getPaneInfo()));
      }
      return windowedValues.build();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (!(other instanceof WindowedValue)) {
        return false;
      }

      return WindowedValues.equals(this, (WindowedValue<T>) other);
    }

    @Override
    public int hashCode() {
      return WindowedValues.hashCode(this);
    }
  }

  /** The abstract superclass of WindowedValue representations where timestamp == MIN. */
  private abstract static class MinTimestampWindowedValue<T> extends SimpleWindowedValue<T> {

    public MinTimestampWindowedValue(
        T value,
        PaneInfo pane,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context context,
        ValueKind valueKind) {
      super(value, pane, currentRecordId, currentRecordOffset, causedByDrain, context, valueKind);
    }

    @Override
    public Instant getTimestamp() {
      return BoundedWindow.TIMESTAMP_MIN_VALUE;
    }
  }

  /** The representation of a WindowedValue where timestamp == MIN and windows == {GlobalWindow}. */
  private static class ValueInGlobalWindow<T> extends MinTimestampWindowedValue<T>
      implements SingleWindowedValue {

    public ValueInGlobalWindow(
        T value,
        PaneInfo paneInfo,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context context,
        ValueKind valueKind) {
      super(
          value, paneInfo, currentRecordId, currentRecordOffset, causedByDrain, context, valueKind);
    }

    @Override
    public Collection<? extends BoundedWindow> getWindows() {
      return GLOBAL_WINDOWS;
    }

    @Override
    public BoundedWindow getWindow() {
      return GlobalWindow.INSTANCE;
    }

    @Override
    public <NewT> WindowedValue<NewT> withValue(NewT newValue) {
      return new ValueInGlobalWindow<>(
          newValue,
          getPaneInfo(),
          getRecordId(),
          getRecordOffset(),
          causedByDrain(),
          getOpenTelemetryContext(),
          getValueKind());
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (o instanceof ValueInGlobalWindow) {
        ValueInGlobalWindow<?> that = (ValueInGlobalWindow<?>) o;
        return Objects.equals(that.getPaneInfo(), this.getPaneInfo())
            && Objects.equals(that.getValue(), this.getValue());
      } else {
        return super.equals(o);
      }
    }

    @Override
    public int hashCode() {
      return Objects.hash(getValue(), getPaneInfo());
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(getClass())
          .add("value", getValue())
          .add("paneInfo", getPaneInfo())
          .add("causedByDrain", causedByDrain())
          .toString();
    }
  }

  /** The abstract superclass of WindowedValue representations where timestamp is arbitrary. */
  private abstract static class TimestampedWindowedValue<T> extends SimpleWindowedValue<T> {
    private final Instant timestamp;

    public TimestampedWindowedValue(
        T value,
        Instant timestamp,
        PaneInfo paneInfo,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context context,
        ValueKind valueKind) {
      super(
          value, paneInfo, currentRecordId, currentRecordOffset, causedByDrain, context, valueKind);
      this.timestamp = checkNotNull(timestamp);
    }

    @Override
    public Instant getTimestamp() {
      return timestamp;
    }
  }

  /**
   * The representation of a WindowedValue where timestamp {@code >} MIN and windows ==
   * {GlobalWindow}.
   */
  private static class TimestampedValueInGlobalWindow<T> extends TimestampedWindowedValue<T>
      implements SingleWindowedValue {

    public TimestampedValueInGlobalWindow(
        T value,
        Instant timestamp,
        PaneInfo paneInfo,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context context,
        ValueKind valueKind) {
      super(
          value,
          timestamp,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          context,
          valueKind);
    }

    @Override
    public Collection<? extends BoundedWindow> getWindows() {
      return GLOBAL_WINDOWS;
    }

    @Override
    public BoundedWindow getWindow() {
      return GlobalWindow.INSTANCE;
    }

    @Override
    public <NewT> WindowedValue<NewT> withValue(NewT newValue) {
      return new TimestampedValueInGlobalWindow<>(
          newValue,
          getTimestamp(),
          getPaneInfo(),
          getRecordId(),
          getRecordOffset(),
          causedByDrain(),
          getOpenTelemetryContext(),
          getValueKind());
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (o instanceof TimestampedValueInGlobalWindow) {
        TimestampedValueInGlobalWindow<?> that = (TimestampedValueInGlobalWindow<?>) o;
        // Compare timestamps first as they are most likely to differ.
        // Also compare timestamps according to millis-since-epoch because otherwise expensive
        // comparisons are made on their Chronology objects.
        return this.getTimestamp().isEqual(that.getTimestamp())
            && Objects.equals(that.getPaneInfo(), this.getPaneInfo())
            && Objects.equals(that.getValue(), this.getValue());
      } else {
        return super.equals(o);
      }
    }

    @Override
    public int hashCode() {
      // Hash only the millis of the timestamp to be consistent with equals
      return Objects.hash(getValue(), getPaneInfo(), getTimestamp().getMillis());
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(getClass())
          .add("value", getValue())
          .add("timestamp", getTimestamp())
          .add("paneInfo", getPaneInfo())
          .add("causedByDrain", causedByDrain())
          .toString();
    }
  }

  /**
   * The representation of a WindowedValue where timestamp is arbitrary and windows == a single
   * non-Global window.
   */
  private static class TimestampedValueInSingleWindow<T> extends TimestampedWindowedValue<T>
      implements SingleWindowedValue {

    private final BoundedWindow window;

    public TimestampedValueInSingleWindow(
        T value,
        Instant timestamp,
        BoundedWindow window,
        PaneInfo paneInfo,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context openTelemetryContext,
        ValueKind valueKind) {
      super(
          value,
          timestamp,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
      this.window = checkNotNull(window);
    }

    @Override
    public <NewT> WindowedValue<NewT> withValue(NewT newValue) {
      return new TimestampedValueInSingleWindow<>(
          newValue,
          getTimestamp(),
          window,
          getPaneInfo(),
          getRecordId(),
          getRecordOffset(),
          causedByDrain(),
          getOpenTelemetryContext(),
          getValueKind());
    }

    @Override
    public Collection<? extends BoundedWindow> getWindows() {
      return Collections.singletonList(window);
    }

    @Override
    public BoundedWindow getWindow() {
      return window;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (o instanceof TimestampedValueInSingleWindow) {
        TimestampedValueInSingleWindow<?> that = (TimestampedValueInSingleWindow<?>) o;
        // Compare timestamps first as they are most likely to differ.
        // Also compare timestamps according to millis-since-epoch because otherwise expensive
        // comparisons are made on their Chronology objects.
        return this.getTimestamp().isEqual(that.getTimestamp())
            && Objects.equals(that.getValue(), this.getValue())
            && Objects.equals(that.getPaneInfo(), this.getPaneInfo())
            && Objects.equals(that.window, this.window);
      } else {
        return super.equals(o);
      }
    }

    @Override
    public int hashCode() {
      // Hash only the millis of the timestamp to be consistent with equals
      return Objects.hash(getValue(), getTimestamp().getMillis(), getPaneInfo(), window);
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(getClass())
          .add("value", getValue())
          .add("timestamp", getTimestamp())
          .add("window", window)
          .add("paneInfo", getPaneInfo())
          .add("causedByDrain", causedByDrain())
          .toString();
    }
  }

  /** The representation of a WindowedValue, excluding the special cases captured above. */
  private static class TimestampedValueInMultipleWindows<T> extends TimestampedWindowedValue<T> {
    private Collection<? extends BoundedWindow> windows;

    public TimestampedValueInMultipleWindows(
        T value,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo,
        @Nullable String currentRecordId,
        @Nullable Long currentRecordOffset,
        CausedByDrain causedByDrain,
        @Nullable Context openTelemetryContext,
        ValueKind valueKind) {
      super(
          value,
          timestamp,
          paneInfo,
          currentRecordId,
          currentRecordOffset,
          causedByDrain,
          openTelemetryContext,
          valueKind);
      this.windows = checkNotNull(windows);
    }

    @Override
    public Collection<? extends BoundedWindow> getWindows() {
      return windows;
    }

    @Override
    public <NewT> WindowedValue<NewT> withValue(NewT newValue) {
      return new TimestampedValueInMultipleWindows<>(
          newValue,
          getTimestamp(),
          getWindows(),
          getPaneInfo(),
          getRecordId(),
          getRecordOffset(),
          causedByDrain(),
          getOpenTelemetryContext(),
          getValueKind());
    }

    @Override
    @SuppressWarnings("UndefinedEquals")
    public boolean equals(@Nullable Object o) {
      if (o instanceof TimestampedValueInMultipleWindows) {
        TimestampedValueInMultipleWindows<?> that = (TimestampedValueInMultipleWindows<?>) o;
        // Compare timestamps first as they are most likely to differ.
        // Also compare timestamps according to millis-since-epoch because otherwise expensive
        // comparisons are made on their Chronology objects.
        if (this.getTimestamp().isEqual(that.getTimestamp())
            && Objects.equals(that.getValue(), this.getValue())
            && Objects.equals(that.getPaneInfo(), this.getPaneInfo())) {
          ensureWindowsAreASet();
          that.ensureWindowsAreASet();
          return that.windows.equals(this.windows);
        } else {
          return false;
        }
      } else {
        return super.equals(o);
      }
    }

    @Override
    public int hashCode() {
      // Hash only the millis of the timestamp to be consistent with equals
      ensureWindowsAreASet();
      return Objects.hash(getValue(), getTimestamp().getMillis(), getPaneInfo(), windows);
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(getClass())
          .add("value", getValue())
          .add("timestamp", getTimestamp())
          .add("windows", windows)
          .add("paneInfo", getPaneInfo())
          .add("causedByDrain", causedByDrain())
          .toString();
    }

    private void ensureWindowsAreASet() {
      if (!(windows instanceof Set)) {
        windows = new LinkedHashSet<>(windows);
      }
    }
  }

  /////////////////////////////////////////////////////////////////////////////

  /**
   * Returns the {@code Coder} to use for a {@code WindowedValue<T>}, using the given valueCoder and
   * windowCoder.
   */
  public static <T> FullWindowedValueCoder<T> getFullCoder(
      Coder<T> valueCoder, Coder<? extends BoundedWindow> windowCoder) {
    return FullWindowedValueCoder.of(valueCoder, windowCoder);
  }

  /** Returns the {@code ValueOnlyCoder} from the given valueCoder. */
  public static <T> ValueOnlyWindowedValueCoder<T> getValueOnlyCoder(Coder<T> valueCoder) {
    return ValueOnlyWindowedValueCoder.of(valueCoder);
  }

  /** Returns the {@code ParamWindowedValueCoder} from the given valueCoder. */
  public static <T> ParamWindowedValueCoder<T> getParamWindowedValueCoder(Coder<T> valueCoder) {
    return ParamWindowedValueCoder.of(valueCoder);
  }

  /** Abstract class for {@code WindowedValue} coder. */
  public abstract static class WindowedValueCoder<T> extends StructuredCoder<WindowedValue<T>> {
    final Coder<T> valueCoder;
    private static volatile boolean metadataSupported = false;

    public static void setMetadataSupported() {
      metadataSupported = true;
    }

    public static void setMetadataNotSupported() {
      metadataSupported = false;
    }

    public static boolean isMetadataSupported() {
      return metadataSupported;
    }

    WindowedValueCoder(Coder<T> valueCoder) {
      this.valueCoder = checkNotNull(valueCoder);
    }

    /** Returns the value coder. */
    public Coder<T> getValueCoder() {
      return valueCoder;
    }

    /**
     * Returns a new {@code WindowedValueCoder} that is a copy of this one, but with a different
     * value coder.
     */
    public abstract <NewT> WindowedValueCoder<NewT> withValueCoder(Coder<NewT> valueCoder);
  }

  /** Coder for {@code WindowedValue}. */
  public static class FullWindowedValueCoder<T> extends WindowedValueCoder<T> {
    private final Coder<? extends BoundedWindow> windowCoder;
    // Precompute and cache the coder for a list of windows.
    private final Coder<Collection<? extends BoundedWindow>> windowsCoder;

    public static <T> FullWindowedValueCoder<T> of(
        Coder<T> valueCoder, Coder<? extends BoundedWindow> windowCoder) {
      return new FullWindowedValueCoder<>(valueCoder, windowCoder);
    }

    FullWindowedValueCoder(Coder<T> valueCoder, Coder<? extends BoundedWindow> windowCoder) {
      super(valueCoder);
      this.windowCoder = checkNotNull(windowCoder);
      // It's not possible to statically type-check correct use of the
      // windowCoder (we have to ensure externally that we only get
      // windows of the class handled by windowCoder), so type
      // windowsCoder in a way that makes encode() and decode() work
      // right, and cast the window type away here.
      @SuppressWarnings({"unchecked", "rawtypes"})
      Coder<Collection<? extends BoundedWindow>> collectionCoder =
          (Coder) CollectionCoder.of(this.windowCoder);
      this.windowsCoder = collectionCoder;
    }

    public Coder<? extends BoundedWindow> getWindowCoder() {
      return windowCoder;
    }

    public Coder<Collection<? extends BoundedWindow>> getWindowsCoder() {
      return windowsCoder;
    }

    @Override
    public <NewT> WindowedValueCoder<NewT> withValueCoder(Coder<NewT> valueCoder) {
      return new FullWindowedValueCoder<>(valueCoder, windowCoder);
    }

    private static final int VALUE_KIND_COUNT = ValueKind.values().length;

    private static final byte[] @Nullable [] NON_TRACED_LENGTH_PREFIXED_METADATA =
        buildNonTracedLengthPrefixedMetadata();

    private static byte[] @Nullable [] buildNonTracedLengthPrefixedMetadata() {
      ValueKind[] valueKinds = ValueKind.values();
      byte[] @Nullable [] table = new byte[VALUE_KIND_COUNT * 2][];
      for (int drainBit = 0; drainBit <= 1; drainBit++) {
        CausedByDrain drain = drainBit == 1 ? CausedByDrain.CAUSED_BY_DRAIN : CausedByDrain.NORMAL;
        for (ValueKind vk : valueKinds) {
          if (drain == CausedByDrain.NORMAL && vk == ValueKind.INSERT) {
            continue;
          }
          BeamFnApi.Elements.ElementMetadata.Builder builder =
              BeamFnApi.Elements.ElementMetadata.newBuilder();
          if (drain == CausedByDrain.CAUSED_BY_DRAIN) {
            builder.setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING);
          }
          if (vk != ValueKind.INSERT) {
            builder.setValueKind(ValueKindUtil.toProto(vk));
          }
          ByteArrayOutputStream baos = new ByteArrayOutputStream(8);
          try {
            ByteArrayCoder.of().encode(builder.buildPartial().toByteArray(), baos);
          } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
          }
          table[nonTracedMetadataIndex(drain, vk)] = baos.toByteArray();
        }
      }
      return table;
    }

    private static int nonTracedMetadataIndex(CausedByDrain causedByDrain, ValueKind valueKind) {
      return (causedByDrain == CausedByDrain.CAUSED_BY_DRAIN ? VALUE_KIND_COUNT : 0)
          + valueKind.ordinal();
    }

    /**
     * Returns whether {@code openTelemetryContext} carries a valid W3C trace {@link Span} that
     * {@link OpenTelemetryContextPropagator} will serialize.
     */
    @Internal
    public static boolean hasValidTraceContext(
        io.opentelemetry.context.@Nullable Context openTelemetryContext) {
      return openTelemetryContext != null
          && openTelemetryContext != io.opentelemetry.context.Context.root()
          && Span.fromContext(openTelemetryContext).getSpanContext().isValid();
    }

    /**
     * Returns whether any {@code ElementMetadata} field differs from its wire default ({@link
     * CausedByDrain#NORMAL}, no valid OpenTelemetry trace {@link Span}, {@link ValueKind#INSERT}).
     * When {@code false}, encoders omit the {@code ElementMetadata} payload and clear the {@code
     * 0x80} metadata bit in {@link PaneInfo} per {@code beam:coder:windowed_value:v2}.
     */
    @Internal
    public static boolean hasNonDefaultElementMetadata(
        CausedByDrain causedByDrain,
        io.opentelemetry.context.@Nullable Context openTelemetryContext,
        ValueKind valueKind) {
      return causedByDrain == CausedByDrain.CAUSED_BY_DRAIN
          || valueKind != ValueKind.INSERT
          || hasValidTraceContext(openTelemetryContext);
    }

    static void encodeElementMetadata(
        CausedByDrain causedByDrain,
        io.opentelemetry.context.@Nullable Context openTelemetryContext,
        ValueKind valueKind,
        OutputStream outStream)
        throws IOException {
      boolean hasNonDefaultDrainOrKind =
          causedByDrain == CausedByDrain.CAUSED_BY_DRAIN || valueKind != ValueKind.INSERT;
      // Callers already verified hasNonDefaultElementMetadata(...), so if drain and valueKind are
      // both default, openTelemetryContext is guaranteed to carry a valid trace context.
      boolean hasValidTrace =
          !hasNonDefaultDrainOrKind || hasValidTraceContext(openTelemetryContext);
      if (!hasValidTrace) {
        byte @Nullable [] precomputed =
            NON_TRACED_LENGTH_PREFIXED_METADATA[nonTracedMetadataIndex(causedByDrain, valueKind)];
        if (precomputed != null) {
          outStream.write(precomputed);
          return;
        }
      }
      BeamFnApi.Elements.ElementMetadata.Builder builder =
          BeamFnApi.Elements.ElementMetadata.newBuilder();
      if (hasValidTrace && openTelemetryContext != null) {
        OpenTelemetryContextPropagator.set(openTelemetryContext, builder);
      }
      if (causedByDrain == CausedByDrain.CAUSED_BY_DRAIN) {
        builder.setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING);
      }
      if (valueKind != ValueKind.INSERT) {
        builder.setValueKind(ValueKindUtil.toProto(valueKind));
      }
      BeamFnApi.Elements.ElementMetadata metadata = builder.buildPartial();
      VarInt.encode(metadata.getSerializedSize(), outStream);
      metadata.writeTo(outStream);
    }

    private static int getEncodedElementMetadataByteSize(
        CausedByDrain causedByDrain,
        io.opentelemetry.context.@Nullable Context openTelemetryContext,
        ValueKind valueKind) {
      boolean hasNonDefaultDrainOrKind =
          causedByDrain == CausedByDrain.CAUSED_BY_DRAIN || valueKind != ValueKind.INSERT;
      boolean hasValidTrace =
          !hasNonDefaultDrainOrKind || hasValidTraceContext(openTelemetryContext);
      if (!hasValidTrace) {
        byte @Nullable [] precomputed =
            NON_TRACED_LENGTH_PREFIXED_METADATA[nonTracedMetadataIndex(causedByDrain, valueKind)];
        if (precomputed != null) {
          return precomputed.length;
        }
      }
      BeamFnApi.Elements.ElementMetadata.Builder builder =
          BeamFnApi.Elements.ElementMetadata.newBuilder();
      if (hasValidTrace && openTelemetryContext != null) {
        OpenTelemetryContextPropagator.set(openTelemetryContext, builder);
      }
      if (causedByDrain == CausedByDrain.CAUSED_BY_DRAIN) {
        builder.setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING);
      }
      if (valueKind != ValueKind.INSERT) {
        builder.setValueKind(ValueKindUtil.toProto(valueKind));
      }
      int serializedSize = builder.buildPartial().getSerializedSize();
      return VarInt.getLength(serializedSize) + serializedSize;
    }

    static BeamFnApi.Elements.@Nullable ElementMetadata decodeElementMetadata(
        InputStream inStream, boolean metadataSupported) throws IOException {
      int length = VarInt.decodeInt(inStream);
      if (length < 0) {
        throw new CoderException("Invalid negative ElementMetadata length: " + length);
      }
      if (length == 0) {
        return null;
      }
      if (!metadataSupported) {
        // Always consume framed metadata bytes even when metadata support is disabled so
        // stream framing remains synchronized across rollbacks.
        ByteStreams.skipFully(inStream, length);
        return null;
      }
      byte[] bytes = new byte[length];
      ByteStreams.readFully(inStream, bytes);
      return BeamFnApi.Elements.ElementMetadata.parseFrom(bytes);
    }

    static io.opentelemetry.context.@Nullable Context extractOpenTelemetryContext(
        BeamFnApi.Elements.ElementMetadata elementMetadata) {
      if ((elementMetadata.hasTraceparent() && !elementMetadata.getTraceparent().isEmpty())
          || (elementMetadata.hasTracestate() && !elementMetadata.getTracestate().isEmpty())) {
        io.opentelemetry.context.Context extracted =
            OpenTelemetryContextPropagator.read(elementMetadata);
        return extracted == io.opentelemetry.context.Context.root() ? null : extracted;
      }
      return null;
    }

    @Override
    public void encode(WindowedValue<T> windowedElem, OutputStream outStream)
        throws CoderException, IOException {
      encode(windowedElem, outStream, Coder.Context.NESTED);
    }

    @Override
    public void encode(WindowedValue<T> windowedElem, OutputStream outStream, Coder.Context context)
        throws CoderException, IOException {
      InstantCoder.of().encode(windowedElem.getTimestamp(), outStream);
      windowsCoder.encode(windowedElem.getWindows(), outStream);
      boolean writeMetadata =
          isMetadataSupported()
              && hasNonDefaultElementMetadata(
                  windowedElem.causedByDrain(),
                  windowedElem.getOpenTelemetryContext(),
                  windowedElem.getValueKind());
      PaneInfoCoder.INSTANCE.encode(windowedElem.getPaneInfo(), writeMetadata, outStream);
      if (writeMetadata) {
        encodeElementMetadata(
            windowedElem.causedByDrain(),
            windowedElem.getOpenTelemetryContext(),
            windowedElem.getValueKind(),
            outStream);
      }
      valueCoder.encode(windowedElem.getValue(), outStream, context);
    }

    @Override
    public WindowedValue<T> decode(InputStream inStream) throws CoderException, IOException {
      return decode(inStream, Coder.Context.NESTED);
    }

    @Override
    public WindowedValue<T> decode(InputStream inStream, Coder.Context context)
        throws CoderException, IOException {
      Instant timestamp = InstantCoder.of().decode(inStream);
      Collection<? extends BoundedWindow> windows = windowsCoder.decode(inStream);
      PaneInfo paneInfo = PaneInfoCoder.INSTANCE.decode(inStream);
      // Fast path checks plain paneInfo field with zero volatile loads or metadata locals.
      if (paneInfo.isElementMetadata()) {
        return decodeWithElementMetadata(inStream, context, timestamp, windows, paneInfo);
      }
      T value = valueCoder.decode(inStream, context);
      // Because there are some remaining (incorrect) uses of WindowedValue with no windows,
      // we call this deprecated no-validation path when decoding
      return WindowedValues.createWithoutValidation(
          value, timestamp, windows, paneInfo, CausedByDrain.NORMAL, null, ValueKind.INSERT);
    }

    private WindowedValue<T> decodeWithElementMetadata(
        InputStream inStream,
        Coder.Context context,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo)
        throws IOException {
      boolean metadataSupported = isMetadataSupported();
      BeamFnApi.Elements.@Nullable ElementMetadata elementMetadata =
          decodeElementMetadata(inStream, metadataSupported);
      PaneInfo effectivePaneInfo =
          metadataSupported ? paneInfo : paneInfo.withElementMetadata(false);
      CausedByDrain causedByDrain = CausedByDrain.NORMAL;
      io.opentelemetry.context.@Nullable Context openTelemetryContext = null;
      ValueKind valueKind = ValueKind.INSERT;
      if (elementMetadata != null) {
        causedByDrain =
            elementMetadata.getDrainValue() == BeamFnApi.Elements.DrainMode.Enum.DRAINING_VALUE
                ? CausedByDrain.CAUSED_BY_DRAIN
                : CausedByDrain.NORMAL;
        openTelemetryContext = extractOpenTelemetryContext(elementMetadata);
        valueKind = ValueKindUtil.fromProto(elementMetadata.getValueKind());
      }
      T value = valueCoder.decode(inStream, context);
      return WindowedValues.createWithoutValidation(
          value,
          timestamp,
          windows,
          effectivePaneInfo,
          causedByDrain,
          openTelemetryContext,
          valueKind);
    }

    @Override
    public void verifyDeterministic() throws NonDeterministicException {
      verifyDeterministic(
          this, "FullWindowedValueCoder requires a deterministic valueCoder", valueCoder);
      verifyDeterministic(
          this, "FullWindowedValueCoder requires a deterministic windowCoder", windowCoder);
    }

    @Override
    public void registerByteSizeObserver(WindowedValue<T> value, ElementByteSizeObserver observer)
        throws Exception {
      InstantCoder.of().registerByteSizeObserver(value.getTimestamp(), observer);
      windowsCoder.registerByteSizeObserver(value.getWindows(), observer);
      PaneInfoCoder.INSTANCE.registerByteSizeObserver(value.getPaneInfo(), observer);
      if (isMetadataSupported()
          && hasNonDefaultElementMetadata(
              value.causedByDrain(), value.getOpenTelemetryContext(), value.getValueKind())) {
        observer.update(
            getEncodedElementMetadataByteSize(
                value.causedByDrain(), value.getOpenTelemetryContext(), value.getValueKind()));
      }
      valueCoder.registerByteSizeObserver(value.getValue(), observer);
    }

    /**
     * {@inheritDoc}.
     *
     * @return a singleton list containing the {@code valueCoder} of this {@link
     *     FullWindowedValueCoder}.
     */
    @Override
    public List<? extends Coder<?>> getCoderArguments() {
      // The value type is the only generic type parameter exposed by this coder. The component
      // coders include the window coder as well
      return Collections.singletonList(valueCoder);
    }

    @Override
    public List<? extends Coder<?>> getComponents() {
      return Arrays.asList(valueCoder, windowCoder);
    }
  }

  /**
   * Coder for {@code WindowedValue}.
   *
   * <p>A {@code ValueOnlyWindowedValueCoder} only encodes and decodes the value. It drops timestamp
   * and windows for encoding, and uses defaults timestamp, and windows for decoding.
   *
   * @deprecated Use ParamWindowedValueCoder instead, it is a general purpose implementation of the
   *     same concept but makes timestamp, windows and pane info configurable.
   */
  @Deprecated
  public static class ValueOnlyWindowedValueCoder<T> extends WindowedValueCoder<T> {
    public static <T> ValueOnlyWindowedValueCoder<T> of(Coder<T> valueCoder) {
      return new ValueOnlyWindowedValueCoder<>(valueCoder);
    }

    ValueOnlyWindowedValueCoder(Coder<T> valueCoder) {
      super(valueCoder);
    }

    @Override
    public <NewT> WindowedValueCoder<NewT> withValueCoder(Coder<NewT> valueCoder) {
      return new ValueOnlyWindowedValueCoder<>(valueCoder);
    }

    @Override
    public void encode(WindowedValue<T> windowedElem, OutputStream outStream)
        throws CoderException, IOException {
      encode(windowedElem, outStream, Coder.Context.NESTED);
    }

    @Override
    public void encode(WindowedValue<T> windowedElem, OutputStream outStream, Coder.Context context)
        throws CoderException, IOException {
      valueCoder.encode(windowedElem.getValue(), outStream, context);
    }

    @Override
    public WindowedValue<T> decode(InputStream inStream) throws CoderException, IOException {
      return decode(inStream, Coder.Context.NESTED);
    }

    @Override
    public WindowedValue<T> decode(InputStream inStream, Coder.Context context)
        throws CoderException, IOException {
      T value = valueCoder.decode(inStream, context);
      return WindowedValues.valueInGlobalWindow(value);
    }

    @Override
    public void verifyDeterministic() throws NonDeterministicException {
      verifyDeterministic(
          this, "ValueOnlyWindowedValueCoder requires a deterministic valueCoder", valueCoder);
    }

    @Override
    public void registerByteSizeObserver(WindowedValue<T> value, ElementByteSizeObserver observer)
        throws Exception {
      valueCoder.registerByteSizeObserver(value.getValue(), observer);
    }

    @Override
    public List<? extends Coder<?>> getCoderArguments() {
      return Collections.singletonList(valueCoder);
    }
  }

  /**
   * A parameterized coder for {@code WindowedValue}.
   *
   * <p>A {@code ParamWindowedValueCoder} only encodes and decodes the value. It drops timestamp,
   * windows, and pane info during encoding, and uses the supplied parameterized timestamp, windows
   * and pane info values during decoding when reconstructing the windowed value.
   */
  public static class ParamWindowedValueCoder<T> extends FullWindowedValueCoder<T> {

    private static final long serialVersionUID = 1L;

    private transient WindowedValue<byte[]> windowedValuePrototype;

    private static final byte[] EMPTY_BYTES = new byte[0];

    /**
     * Returns the {@link ParamWindowedValueCoder} for the given valueCoder and windowCoder using
     * the supplied parameterized timestamp, windows and pane info for {@link WindowedValues}.
     */
    public static <T> ParamWindowedValueCoder<T> of(
        Coder<T> valueCoder,
        Coder<? extends BoundedWindow> windowCoder,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo) {
      return of(valueCoder, windowCoder, timestamp, windows, paneInfo, ValueKind.INSERT);
    }

    public static <T> ParamWindowedValueCoder<T> of(
        Coder<T> valueCoder,
        Coder<? extends BoundedWindow> windowCoder,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo,
        ValueKind valueKind) {
      return new ParamWindowedValueCoder<>(
          valueCoder, windowCoder, timestamp, windows, paneInfo, valueKind);
    }

    /**
     * Returns the {@link ParamWindowedValueCoder} for the given valueCoder and windowCoder using
     * {@link BoundedWindow#TIMESTAMP_MIN_VALUE} as the timestamp, {@link #GLOBAL_WINDOWS} as the
     * window and {@link PaneInfo#NO_FIRING} as the pane info for parameters.
     */
    public static <T> ParamWindowedValueCoder<T> of(
        Coder<T> valueCoder, Coder<? extends BoundedWindow> windowCoder) {
      return ParamWindowedValueCoder.of(
          valueCoder,
          windowCoder,
          BoundedWindow.TIMESTAMP_MIN_VALUE,
          GLOBAL_WINDOWS,
          PaneInfo.NO_FIRING,
          ValueKind.INSERT);
    }

    /**
     * Returns the {@link ParamWindowedValueCoder} for the given valueCoder and {@link
     * GlobalWindow.Coder#INSTANCE} using {@link BoundedWindow#TIMESTAMP_MIN_VALUE} as the
     * timestamp, {@link #GLOBAL_WINDOWS} as the window and {@link PaneInfo#NO_FIRING} as the pane
     * info for parameters.
     */
    public static <T> ParamWindowedValueCoder<T> of(Coder<T> valueCoder) {
      return ParamWindowedValueCoder.of(valueCoder, GlobalWindow.Coder.INSTANCE);
    }

    ParamWindowedValueCoder(
        Coder<T> valueCoder,
        Coder<? extends BoundedWindow> windowCoder,
        Instant timestamp,
        Collection<? extends BoundedWindow> windows,
        PaneInfo paneInfo,
        ValueKind valueKind) {
      super(valueCoder, windowCoder);
      this.windowedValuePrototype =
          WindowedValues.of(
              EMPTY_BYTES,
              timestamp,
              windows,
              paneInfo,
              null,
              null,
              CausedByDrain.NORMAL,
              null,
              valueKind);
    }

    @Override
    public <NewT> WindowedValueCoder<NewT> withValueCoder(Coder<NewT> valueCoder) {
      return new ParamWindowedValueCoder<>(
          valueCoder,
          getWindowCoder(),
          getTimestamp(),
          getWindows(),
          getPaneInfo(),
          getValueKind());
    }

    @Override
    public void encode(WindowedValue<T> windowedElem, OutputStream outStream)
        throws CoderException, IOException {
      encode(windowedElem, outStream, Coder.Context.NESTED);
    }

    @Override
    public void encode(WindowedValue<T> windowedElem, OutputStream outStream, Coder.Context context)
        throws CoderException, IOException {
      valueCoder.encode(windowedElem.getValue(), outStream, context);
    }

    @Override
    public WindowedValue<T> decode(InputStream inStream) throws CoderException, IOException {
      return decode(inStream, Coder.Context.NESTED);
    }

    @Override
    public WindowedValue<T> decode(InputStream inStream, Coder.Context context)
        throws CoderException, IOException {
      return WindowedValues.withValue(windowedValuePrototype, valueCoder.decode(inStream, context));
    }

    @Override
    public void verifyDeterministic() throws NonDeterministicException {
      verifyDeterministic(
          this, "ParamWindowedValueCoder requires a deterministic valueCoder", valueCoder);
    }

    @Override
    public void registerByteSizeObserver(WindowedValue<T> value, ElementByteSizeObserver observer)
        throws Exception {
      valueCoder.registerByteSizeObserver(value.getValue(), observer);
    }

    public ValueKind getValueKind() {
      return windowedValuePrototype.getValueKind();
    }

    public Instant getTimestamp() {
      return windowedValuePrototype.getTimestamp();
    }

    public Collection<? extends BoundedWindow> getWindows() {
      return windowedValuePrototype.getWindows();
    }

    public PaneInfo getPaneInfo() {
      return windowedValuePrototype.getPaneInfo();
    }

    /** Returns the serialized payload that will be provided when deserializing this coder. */
    public static byte[] getPayload(ParamWindowedValueCoder<?> from) {
      // Use FullWindowedValueCoder to encode the constant members(timestamp, window, pane) in
      // ParamWindowedValueCoder
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      WindowedValue<byte[]> windowedValue =
          WindowedValues.of(
              EMPTY_BYTES,
              from.getTimestamp(),
              from.getWindows(),
              from.getPaneInfo(),
              null,
              null,
              CausedByDrain.NORMAL,
              null,
              from.getValueKind());
      WindowedValues.FullWindowedValueCoder<byte[]> windowedValueCoder =
          WindowedValues.FullWindowedValueCoder.of(ByteArrayCoder.of(), from.getWindowCoder());
      try {
        windowedValueCoder.encode(windowedValue, baos);
      } catch (IOException e) {
        throw new RuntimeException(
            "Unable to encode constant members of ParamWindowedValueCoder: ", e);
      }
      return baos.toByteArray();
    }

    /** Create a {@link Coder} from its component {@link Coder coders}. */
    public static WindowedValues.ParamWindowedValueCoder<?> fromComponents(
        List<Coder<?>> components, byte[] payload) {
      Coder<? extends BoundedWindow> windowCoder =
          (Coder<? extends BoundedWindow>) components.get(1);
      WindowedValues.FullWindowedValueCoder<byte[]> windowedValueCoder =
          WindowedValues.FullWindowedValueCoder.of(ByteArrayCoder.of(), windowCoder);

      try {
        ByteArrayInputStream bais = new ByteArrayInputStream(payload);
        WindowedValue<byte[]> windowedValue = windowedValueCoder.decode(bais);
        return WindowedValues.ParamWindowedValueCoder.of(
            components.get(0),
            windowCoder,
            windowedValue.getTimestamp(),
            windowedValue.getWindows(),
            windowedValue.getPaneInfo(),
            windowedValue.getValueKind());
      } catch (IOException e) {
        throw new RuntimeException(
            "Unable to decode constant members from payload for ParamWindowedValueCoder: ", e);
      }
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
      out.defaultWriteObject();
      out.writeObject(getPayload(this));
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
      in.defaultReadObject();
      byte[] payload = (byte[]) in.readObject();
      ParamWindowedValueCoder<?> paramWindowedValueCoder =
          fromComponents(Arrays.asList(valueCoder, getWindowCoder()), payload);
      this.windowedValuePrototype = paramWindowedValueCoder.windowedValuePrototype;
    }
  }
}
