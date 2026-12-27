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
package org.apache.beam.runners.core;

import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.transforms.windowing.AfterEach;
import org.apache.beam.sdk.transforms.windowing.AfterFirst;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.Trigger;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.beam.sdk.values.WindowingStrategy.AccumulationMode;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Iterables;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests how early firings batch elements of a session window when the early trigger is a composite
 * ({@code AfterFirst}) rather than a single leaf trigger.
 *
 * <p>Each test replays the same input through {@link ReduceFnRunner}: one key receives 62 events at
 * 2 events/s for 31s, delivered in bundles of 4 every 2s, while the input watermark trails
 * processing time by 35s (longer than the 10s session gap, so no window closes mid-burst).
 *
 * <p>{@link #afterFirstEarlyFirings_batchesByCount} is the regression test for a composite early
 * trigger. The other cases are controls: the same input with a count-only early trigger, with
 * {@code Repeatedly.forever(AfterFirst.of(...))}, and with a session too small to reach the count.
 */
@RunWith(JUnit4.class)
public class SessionCompositeEarlyFiringsTest {
  private static final long BASE_MS = 1_000_000L;
  private static final long WATERMARK_LAG_MS = 35_000L;
  private static final int NUM_EVENTS = 62;
  private static final int SMALL_SESSION_EVENTS = 6;
  private static final int BUNDLE_SIZE = 4;
  private static final int MAX_EVENTS = 10;
  private static final Duration GAP = Duration.standardSeconds(10);
  private static final Duration EARLY_DELAY = Duration.standardMinutes(2);

  /**
   * Five count-triggered panes while the burst flows, then the remainder when the window closes.
   */
  private static final ImmutableList<String> BATCHED_BY_COUNT =
      ImmutableList.of(
          "12:EARLY@+6s",
          "12:EARLY@+12s",
          "12:EARLY@+18s",
          "12:EARLY@+24s",
          "12:EARLY@+30s",
          "2:ON_TIME@+77s");

  private static Trigger countOnlyEarlyFirings() {
    return AfterWatermark.pastEndOfWindow()
        .withEarlyFirings(AfterPane.elementCountAtLeast(MAX_EVENTS))
        .withLateFirings(AfterPane.elementCountAtLeast(1));
  }

  private static Trigger afterFirstEarlyFirings() {
    return AfterWatermark.pastEndOfWindow()
        .withEarlyFirings(
            AfterFirst.of(
                AfterProcessingTime.pastFirstElementInPane().plusDelayOf(EARLY_DELAY),
                AfterPane.elementCountAtLeast(MAX_EVENTS)))
        .withLateFirings(AfterPane.elementCountAtLeast(1));
  }

  private static Trigger repeatedlyAfterFirst() {
    return Repeatedly.forever(
        AfterFirst.of(
            AfterWatermark.pastEndOfWindow(),
            AfterProcessingTime.pastFirstElementInPane().plusDelayOf(EARLY_DELAY),
            AfterPane.elementCountAtLeast(MAX_EVENTS)));
  }

  private static Trigger afterEachOrFinally() {
    return AfterEach.inOrder(
        Repeatedly.forever(
                AfterFirst.of(
                    AfterProcessingTime.pastFirstElementInPane().plusDelayOf(EARLY_DELAY),
                    AfterPane.elementCountAtLeast(MAX_EVENTS)))
            .orFinally(AfterWatermark.pastEndOfWindow()),
        Repeatedly.forever(AfterPane.elementCountAtLeast(1)));
  }

  private static ReduceFnTester<Integer, Iterable<Integer>, IntervalWindow> newTester(
      Trigger trigger) throws Exception {
    WindowingStrategy<?, IntervalWindow> strategy =
        WindowingStrategy.of(Sessions.withGapDuration(GAP))
            .withTrigger(trigger)
            .withMode(AccumulationMode.DISCARDING_FIRED_PANES)
            .withAllowedLateness(Duration.standardMinutes(60))
            .withOnTimeBehavior(Window.OnTimeBehavior.FIRE_IF_NON_EMPTY);
    return ReduceFnTester.nonCombining(strategy);
  }

  /** Renders each newly emitted pane as {@code <size>:<timing>@+<seconds since burst start>s}. */
  private static List<String> drain(
      ReduceFnTester<Integer, Iterable<Integer>, IntervalWindow> tester, long nowMs) {
    List<String> panes = new ArrayList<>();
    for (WindowedValue<Iterable<Integer>> output : tester.extractOutput()) {
      panes.add(
          String.format(
              "%d:%s@+%ds",
              Iterables.size(output.getValue()),
              output.getPaneInfo().getTiming(),
              (nowMs - BASE_MS) / 1000));
    }
    return panes;
  }

  /**
   * Replays the burst followed by five idle minutes and returns the emitted panes in order.
   *
   * @param freezeWatermark if true, the input watermark stays at its initial value for the whole
   *     run, as it does while the source holds an unacknowledged message
   */
  private static List<String> replayBurst(
      ReduceFnTester<Integer, Iterable<Integer>, IntervalWindow> tester, boolean freezeWatermark)
      throws Exception {
    return replayBurst(tester, NUM_EVENTS, freezeWatermark);
  }

  /** As {@link #replayBurst(ReduceFnTester, boolean)}, for a burst of {@code numEvents} events. */
  private static List<String> replayBurst(
      ReduceFnTester<Integer, Iterable<Integer>, IntervalWindow> tester,
      int numEvents,
      boolean freezeWatermark)
      throws Exception {
    List<String> panes = new ArrayList<>();
    long nowMs = BASE_MS;
    tester.advanceInputWatermark(new Instant(nowMs - WATERMARK_LAG_MS));

    int next = 0;
    while (next < numEvents) {
      nowMs += 2_000;
      tester.advanceProcessingTime(new Instant(nowMs));
      if (!freezeWatermark) {
        tester.advanceInputWatermark(new Instant(nowMs - WATERMARK_LAG_MS));
      }
      List<TimestampedValue<Integer>> bundle = new ArrayList<>();
      for (int i = 0; i < BUNDLE_SIZE && next < numEvents; i++, next++) {
        bundle.add(TimestampedValue.of(next, new Instant(BASE_MS + next * 500L)));
      }
      tester.injectElements(bundle);
      panes.addAll(drain(tester, nowMs));
    }

    // Offset by 1ms so that processing-time timers are strictly in the past when they are fired.
    nowMs += 1;
    for (int step = 0; step < 60; step++) {
      nowMs += 5_000;
      tester.advanceProcessingTime(new Instant(nowMs));
      if (!freezeWatermark) {
        tester.advanceInputWatermark(new Instant(nowMs - WATERMARK_LAG_MS));
      }
      panes.addAll(drain(tester, nowMs));
    }
    return panes;
  }

  @Test
  public void countOnlyEarlyFirings_batchesByCount() throws Exception {
    assertEquals(BATCHED_BY_COUNT, replayBurst(newTester(countOnlyEarlyFirings()), false));
  }

  @Test
  public void countOnlyEarlyFirings_holdsRemainderWhileWatermarkIsFrozen() throws Exception {
    assertEquals(
        BATCHED_BY_COUNT.subList(0, 5), replayBurst(newTester(countOnlyEarlyFirings()), true));
  }

  /**
   * Asserts the behavior documented on {@link AfterWatermark.FromEndOfWindow#withEarlyFirings}: the
   * early trigger "fires repeatedly whenever the given {@code Trigger} fires". The 120s delay never
   * expires before the window closes at +77s, so the count alone should decide each early pane,
   * exactly as in {@link #countOnlyEarlyFirings_batchesByCount}.
   *
   * <p>Before the early trigger was reset as a whole after each firing, each bundle after the first
   * count firing at +6s was emitted as its own pane: {@code [12:EARLY@+6s, 4:EARLY@+8s, ...,
   * 4:EARLY@+30s, 2:EARLY@+32s]}.
   */
  @Test
  public void afterFirstEarlyFirings_batchesByCount() throws Exception {
    assertEquals(BATCHED_BY_COUNT, replayBurst(newTester(afterFirstEarlyFirings()), false));
  }

  @Test
  public void repeatedlyAfterFirst_batchesByCount() throws Exception {
    assertEquals(BATCHED_BY_COUNT, replayBurst(newTester(repeatedlyAfterFirst()), false));
  }

  @Test
  public void repeatedlyAfterFirst_emitsRemainderAfterDelayWhileWatermarkIsFrozen()
      throws Exception {
    ImmutableList<String> expected =
        ImmutableList.<String>builder()
            .addAll(BATCHED_BY_COUNT.subList(0, 5))
            // The remainder pane starts at +32s, so the 120s processing-time delay expires at
            // +152s.
            .add("2:EARLY@+152s")
            .build();

    assertEquals(expected, replayBurst(newTester(repeatedlyAfterFirst()), true));
  }

  @Test
  public void repeatedlyAfterFirst_emitsLateElementImmediately() throws Exception {
    ReduceFnTester<Integer, Iterable<Integer>, IntervalWindow> tester =
        newTester(repeatedlyAfterFirst());
    replayBurst(tester, false);

    tester.injectElements(TimestampedValue.of(1000, new Instant(BASE_MS + 35_000)));

    assertEquals(ImmutableList.of("1:LATE@+0s"), drain(tester, BASE_MS));
  }

  @Test
  public void afterEachOrFinally_batchesByCount() throws Exception {
    assertEquals(BATCHED_BY_COUNT, replayBurst(newTester(afterEachOrFinally()), false));
  }

  // The remaining cases replay a session of 6 events, which never reaches the count threshold.

  @Test
  public void smallSession_countOnlyEarlyFirings_waitsForWatermark() throws Exception {
    assertEquals(
        ImmutableList.of("6:ON_TIME@+49s"),
        replayBurst(newTester(countOnlyEarlyFirings()), SMALL_SESSION_EVENTS, false));
  }

  @Test
  public void smallSession_countOnlyEarlyFirings_emitsNothingWhileWatermarkIsFrozen()
      throws Exception {
    assertEquals(
        ImmutableList.of(),
        replayBurst(newTester(countOnlyEarlyFirings()), SMALL_SESSION_EVENTS, true));
  }

  @Test
  public void smallSession_afterFirstEarlyFirings_waitsForWatermark() throws Exception {
    assertEquals(
        ImmutableList.of("6:ON_TIME@+49s"),
        replayBurst(newTester(afterFirstEarlyFirings()), SMALL_SESSION_EVENTS, false));
  }

  @Test
  public void smallSession_afterFirstEarlyFirings_emitsAfterDelayWhileWatermarkIsFrozen()
      throws Exception {
    // The first bundle is processed at +2s, so the 120s processing-time delay expires at +122s.
    assertEquals(
        ImmutableList.of("6:EARLY@+124s"),
        replayBurst(newTester(afterFirstEarlyFirings()), SMALL_SESSION_EVENTS, true));
  }

  @Test
  public void smallSession_repeatedlyAfterFirst_waitsForWatermark() throws Exception {
    assertEquals(
        ImmutableList.of("6:ON_TIME@+49s"),
        replayBurst(newTester(repeatedlyAfterFirst()), SMALL_SESSION_EVENTS, false));
  }

  @Test
  public void smallSession_repeatedlyAfterFirst_emitsAfterDelayWhileWatermarkIsFrozen()
      throws Exception {
    assertEquals(
        ImmutableList.of("6:EARLY@+124s"),
        replayBurst(newTester(repeatedlyAfterFirst()), SMALL_SESSION_EVENTS, true));
  }
}
