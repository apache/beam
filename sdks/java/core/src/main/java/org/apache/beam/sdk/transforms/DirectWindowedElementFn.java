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
package org.apache.beam.sdk.transforms;

import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.values.WindowedValue;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Internal marker implemented by pure 0-or-1-output stateless {@link DoFn}s (such as stateless
 * {@link MapElements} and {@link Filter}) so runners can invoke element processing directly without
 * {@link org.apache.beam.sdk.transforms.reflect.DoFnInvoker} or {@link DoFn.OutputReceiver}
 * dispatch frames.
 *
 * <p>Implementations must not rely on side inputs, state or timers, window observation
 * (multi-window {@link WindowedValue}s are passed unexploded), or lifecycle hooks ({@code @Setup},
 * {@code @StartBundle}, {@code @FinishBundle}, {@code @Teardown}, {@code @OnWindowExpiration}), as
 * runners invoking {@link #processElementDirect} may bypass {@code DoFnInvoker} and bundle
 * lifecycle dispatch.
 */
@Internal
public interface DirectWindowedElementFn<InputT, OutputT> {
  /**
   * Processes {@code elem} directly and returns the output {@link WindowedValue}, or {@code null}
   * to drop the element (for example, in {@link Filter}).
   *
   * <p>Implementations must preserve all windowing and element metadata ({@code timestamp}, {@code
   * windows}, {@code paneInfo}, {@code recordId}, {@code recordOffset}, {@code causedByDrain},
   * {@code openTelemetryContext}, and {@code valueKind}) — for example by calling {@link
   * WindowedValue#withValue} or returning {@code elem} unchanged. Returning {@code null} drops the
   * element; emitting a {@code null} user value must return a non-null {@code elem.withValue(null)}
   * wrapper.
   *
   * <p>The caller ensures {@code elem.getOpenTelemetryContext()} is active before invoking this
   * method, updates the returned {@link WindowedValue} if the active OpenTelemetry context changed,
   * wraps thrown exceptions appropriately (e.g. {@link
   * org.apache.beam.sdk.util.UserCodeException}), and dispatches non-null results downstream.
   */
  @Nullable WindowedValue<OutputT> processElementDirect(WindowedValue<InputT> elem)
      throws Exception;
}
