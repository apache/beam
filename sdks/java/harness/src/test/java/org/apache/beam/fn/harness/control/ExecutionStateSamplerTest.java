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
package org.apache.beam.fn.harness.control;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.apache.beam.fn.harness.control.ExecutionStateSampler.ExecutionState;
import org.apache.beam.fn.harness.control.ExecutionStateSampler.ExecutionStateTracker;
import org.apache.beam.fn.harness.control.ExecutionStateSampler.ExecutionStateTrackerStatus;
import org.apache.beam.fn.harness.logging.BeamFnLoggingMDC;
import org.apache.beam.runners.core.metrics.MetricsContainerStepMap;
import org.apache.beam.runners.core.metrics.MonitoringInfoEncodings;
import org.apache.beam.sdk.metrics.BoundedTrie;
import org.apache.beam.sdk.metrics.BoundedTrieResult;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.DelegatingHistogram;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Gauge;
import org.apache.beam.sdk.metrics.GaugeResult;
import org.apache.beam.sdk.metrics.Histogram;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsEnvironment;
import org.apache.beam.sdk.metrics.StringSet;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.ExpectedLogs;
import org.apache.beam.sdk.util.HistogramData;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.DateTimeUtils.MillisProvider;
import org.joda.time.Duration;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

/** Tests for {@link ExecutionStateSampler}. */
@RunWith(JUnit4.class)
public class ExecutionStateSamplerTest {

  private static final Counter TEST_USER_COUNTER = Metrics.counter("foo", "counter");
  private static final Distribution TEST_USER_DISTRIBUTION =
      Metrics.distribution("foo", "distribution");
  private static final Gauge TEST_USER_GAUGE = Metrics.gauge("foo", "gauge");

  private static final StringSet TEST_USER_STRING_SET = Metrics.stringSet("foo", "stringset");
  private static final BoundedTrie TEST_USER_BOUNDED_TRIE =
      Metrics.boundedTrie("foo", "boundedtrie");
  private static final Histogram TEST_USER_HISTOGRAM =
      new DelegatingHistogram(
          MetricName.named("foo", "histogram"), HistogramData.LinearBuckets.of(0, 100, 1), false);
  private final Consumer<String> mockOnTimeoutExceededCallback = mock(Consumer.class);

  @Rule public ExpectedLogs expectedLogs = ExpectedLogs.none(ExecutionStateSampler.class);

  @After
  public void tearDown() {
    MetricsEnvironment.setCurrentContainer(null);
  }

  @Test
  public void testSamplingProducesCorrectFinalResults() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker1 = sampler.create();
    ExecutionState state1 =
        tracker1.create("shortId1", "ptransformId1", "ptransformIdName1", "process");

    ExecutionStateTracker tracker2 = sampler.create();
    ExecutionState state2 =
        tracker2.create("shortId2", "ptransformId2", "ptransformIdName2", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitTillIntermediateReport = new CountDownLatch(1);
    CountDownLatch waitTillStatesDeactivated = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(1);
    CountDownLatch waitForMoreSamples = new CountDownLatch(1);
    CountDownLatch waitForEvenMoreSamples = new CountDownLatch(1);
    Thread testThread = Thread.currentThread();
    Mockito.when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 1L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  if (currentTime < 1000L) {
                    waitTillActive.await();
                    currentTime += 100L;
                  } else if (currentTime < 1500L) {
                    waitForSamples.countDown();
                    waitTillIntermediateReport.await();
                    currentTime += 100L;
                  } else if (currentTime == 1500L) {
                    waitForMoreSamples.countDown();
                    waitTillStatesDeactivated.await();
                    currentTime = 1600L;
                  } else if (currentTime == 1600L) {
                    waitForEvenMoreSamples.countDown();
                  }
                  return currentTime;
                }
              }
            });

    // No active PTransform
    assertNull(tracker1.getCurrentThreadsPTransformId());
    assertNull(tracker2.getCurrentThreadsPTransformId());

    // No tracked thread
    assertNull(tracker1.getStatus());
    assertNull(tracker2.getStatus());

    tracker1.start("bundleId1");
    tracker2.start("bundleId2");

    ExecutionStateTrackerStatus activeStateStatus1, activeStateStatus2;
    try (ExecutionState.ActiveState activeState = state1.scopedActivate()) {
      state2.activate();

      // Check that the current threads PTransform id is available
      assertEquals("ptransformId1", tracker1.getCurrentThreadsPTransformId());
      assertEquals("ptransformId2", tracker2.getCurrentThreadsPTransformId());

      // Check that the status returns a value as soon as it is activated.
      ExecutionStateTrackerStatus activeBundleStatus1 = tracker1.getStatus();
      ExecutionStateTrackerStatus activeBundleStatus2 = tracker2.getStatus();
      assertEquals("ptransformId1", activeBundleStatus1.getPTransformId());
      assertEquals("ptransformId2", activeBundleStatus2.getPTransformId());
      assertEquals("ptransformIdName1", activeBundleStatus1.getPTransformUniqueName());
      assertEquals("ptransformIdName2", activeBundleStatus2.getPTransformUniqueName());
      assertEquals(Thread.currentThread(), activeBundleStatus1.getTrackedThread());
      assertEquals(Thread.currentThread(), activeBundleStatus2.getTrackedThread());
      assertThat(activeBundleStatus1.getStartTime().getMillis(), equalTo(1L));
      assertThat(activeBundleStatus2.getStartTime().getMillis(), equalTo(1L));
      assertThat(
          activeBundleStatus1.getLastTransitionTime().getMillis(),
          // Because we are using lazySet, we aren't guaranteed to see the latest value
          // but we should definitely be seeing a value that isn't zero
          equalTo(1L));
      assertThat(
          activeBundleStatus2.getLastTransitionTime().getMillis(),
          // Internal implementation has this be equal to the second value we return (2 * 100L)
          equalTo(1L));

      waitTillActive.countDown();
      waitForSamples.await();

      // Check that the current threads PTransform id is available
      assertEquals("ptransformId1", tracker1.getCurrentThreadsPTransformId());
      assertEquals("ptransformId2", tracker2.getCurrentThreadsPTransformId());

      // Check that we get additional data about the active PTransform.
      activeStateStatus1 = tracker1.getStatus();
      activeStateStatus2 = tracker2.getStatus();
      assertEquals("ptransformId1", activeStateStatus1.getPTransformId());
      assertEquals("ptransformId2", activeStateStatus2.getPTransformId());
      assertEquals("ptransformIdName1", activeStateStatus1.getPTransformUniqueName());
      assertEquals("ptransformIdName2", activeStateStatus2.getPTransformUniqueName());
      assertEquals(Thread.currentThread(), activeStateStatus1.getTrackedThread());
      assertEquals(Thread.currentThread(), activeStateStatus2.getTrackedThread());
      assertThat(
          activeStateStatus1.getLastTransitionTime(),
          greaterThan(activeBundleStatus1.getLastTransitionTime()));
      assertThat(
          activeStateStatus2.getLastTransitionTime(),
          greaterThan(activeBundleStatus2.getLastTransitionTime()));

      // Validate intermediate monitoring data
      Map<String, ByteString> intermediateResults1 = new HashMap<>();
      Map<String, ByteString> intermediateResults2 = new HashMap<>();
      tracker1.updateIntermediateMonitoringData(intermediateResults1);
      tracker2.updateIntermediateMonitoringData(intermediateResults2);
      assertThat(
          MonitoringInfoEncodings.decodeInt64Counter(intermediateResults1.get("shortId1")),
          // Because we are using lazySet, we aren't guaranteed to see the latest value.
          // The CountDownLatch ensures that we will see either the prior value or
          // the latest value.
          anyOf(equalTo(900L), equalTo(1000L)));
      assertThat(
          MonitoringInfoEncodings.decodeInt64Counter(intermediateResults2.get("shortId2")),
          // Because we are using lazySet, we aren't guaranteed to see the latest value.
          // The CountDownLatch ensures that we will see either the prior value or
          // the latest value.
          anyOf(equalTo(900L), equalTo(1000L)));

      waitTillIntermediateReport.countDown();
      waitForMoreSamples.await();
      state2.deactivate();
    }
    state1.deactivate();

    waitTillStatesDeactivated.countDown();
    waitForEvenMoreSamples.await();

    // Check that the current threads PTransform id is not available
    assertNull(tracker1.getCurrentThreadsPTransformId());
    assertNull(tracker2.getCurrentThreadsPTransformId());

    // Check the status once the states are deactivated but the bundle is still active
    ExecutionStateTrackerStatus inactiveStateStatus1 = tracker1.getStatus();
    ExecutionStateTrackerStatus inactiveStateStatus2 = tracker2.getStatus();
    assertNull(inactiveStateStatus1.getPTransformId());
    assertNull(inactiveStateStatus2.getPTransformId());
    assertNull(inactiveStateStatus1.getPTransformUniqueName());
    assertNull(inactiveStateStatus2.getPTransformUniqueName());
    assertEquals(Thread.currentThread(), inactiveStateStatus1.getTrackedThread());
    assertEquals(Thread.currentThread(), inactiveStateStatus2.getTrackedThread());
    assertEquals(inactiveStateStatus1.getStartTime(), activeStateStatus1.getStartTime());
    assertEquals(inactiveStateStatus2.getStartTime(), activeStateStatus2.getStartTime());
    assertThat(
        inactiveStateStatus1.getLastTransitionTime(),
        greaterThan(activeStateStatus1.getLastTransitionTime()));
    assertThat(
        inactiveStateStatus2.getLastTransitionTime(),
        greaterThan(activeStateStatus1.getLastTransitionTime()));

    // Validate the final monitoring data
    Map<String, ByteString> finalResults1 = new HashMap<>();
    Map<String, ByteString> finalResults2 = new HashMap<>();
    tracker1.updateFinalMonitoringData(finalResults1);
    tracker2.updateFinalMonitoringData(finalResults2);
    assertThat(
        MonitoringInfoEncodings.decodeInt64Counter(finalResults1.get("shortId1")),
        // Because we are using lazySet, we aren't guaranteed to see the latest value.
        // The CountDownLatch ensures that we will see either the prior value or
        // the latest value.
        anyOf(equalTo(1400L), equalTo(1500L)));
    assertThat(
        MonitoringInfoEncodings.decodeInt64Counter(finalResults2.get("shortId2")),
        // Because we are using lazySet, we aren't guaranteed to see the latest value.
        // The CountDownLatch ensures that we will see either the prior value or
        // the latest value.
        anyOf(equalTo(1400L), equalTo(1500L)));

    tracker1.reset();
    tracker2.reset();

    // Shouldn't have a status or pt ransform id returned since there is no active bundle.
    assertNull(tracker1.getCurrentThreadsPTransformId());
    assertNull(tracker2.getCurrentThreadsPTransformId());
    assertNull(tracker1.getStatus());
    assertNull(tracker2.getStatus());

    sampler.stop();
    expectedLogs.verifyNotLogged("Operation ongoing");
  }

  @Test
  public void testSamplingDoesntReportDuplicateFinalResults() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker1 = sampler.create();
    ExecutionState state1 =
        tracker1.create("shortId1", "ptransformId1", "ptransformIdName1", "process");

    ExecutionStateTracker tracker2 = sampler.create();
    ExecutionState state2 =
        tracker2.create("shortId2", "ptransformId2", "ptransformIdName2", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(1);
    Thread testThread = Thread.currentThread();
    Mockito.when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  waitTillActive.await();
                  if (currentTime < 1000L) {
                    currentTime += 100L;
                  } else {
                    waitForSamples.countDown();
                  }
                  return currentTime;
                }
              }
            });

    tracker1.start("bundleId1");
    tracker2.start("bundleId2");

    state1.activate();
    state2.activate();
    waitTillActive.countDown();
    waitForSamples.await();
    state1.deactivate();
    state2.deactivate();

    Map<String, ByteString> intermediateResults1 = new HashMap<>();
    Map<String, ByteString> intermediateResults2 = new HashMap<>();
    tracker1.updateIntermediateMonitoringData(intermediateResults1);
    tracker2.updateIntermediateMonitoringData(intermediateResults2);
    assertThat(
        MonitoringInfoEncodings.decodeInt64Counter(intermediateResults1.get("shortId1")),
        // Because we are using lazySet, we aren't guaranteed to see the latest value.
        // The CountDownLatch ensures that we will see either the prior value or
        // the latest value.
        anyOf(equalTo(900L), equalTo(1000L)));
    assertThat(
        MonitoringInfoEncodings.decodeInt64Counter(intermediateResults2.get("shortId2")),
        // Because we are using lazySet, we aren't guaranteed to see the latest value.
        // The CountDownLatch ensures that we will see either the prior value or
        // the latest value.
        anyOf(equalTo(900L), equalTo(1000L)));

    state1.deactivate();
    state2.deactivate();

    Map<String, ByteString> finalResults1 = new HashMap<>();
    Map<String, ByteString> finalResults2 = new HashMap<>();
    tracker1.updateFinalMonitoringData(finalResults1);
    tracker2.updateFinalMonitoringData(finalResults2);

    assertTrue(finalResults1.isEmpty());
    assertTrue(finalResults2.isEmpty());

    tracker1.reset();
    tracker2.reset();

    sampler.stop();
    expectedLogs.verifyNotLogged("Operation ongoing");
  }

  @Test
  public void testCountersReturnedAreBasedUponCurrentExecutionState() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    MetricsEnvironment.setCurrentContainer(tracker.getMetricsContainer());
    ExecutionState state = tracker.create("shortId", "ptransformId", "uniqueName", "state");

    state.activate();
    TEST_USER_COUNTER.inc();
    TEST_USER_DISTRIBUTION.update(2);
    TEST_USER_GAUGE.set(3);
    TEST_USER_STRING_SET.add("ab");
    TEST_USER_BOUNDED_TRIE.add("bt_ab");
    TEST_USER_HISTOGRAM.update(4);
    state.deactivate();

    TEST_USER_COUNTER.inc(11);
    TEST_USER_DISTRIBUTION.update(12);
    TEST_USER_GAUGE.set(13);
    TEST_USER_STRING_SET.add("cd");
    TEST_USER_BOUNDED_TRIE.add("bt_cd");
    TEST_USER_HISTOGRAM.update(14);
    TEST_USER_HISTOGRAM.update(14);

    // Verify the execution state was updated
    assertEquals(
        1L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getContainer("ptransformId")
                .getCounter(TEST_USER_COUNTER.getName())
                .getCumulative());
    assertEquals(
        2L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getContainer("ptransformId")
                .getDistribution(TEST_USER_DISTRIBUTION.getName())
                .getCumulative()
                .sum());
    assertEquals(
        3L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getContainer("ptransformId")
                .getGauge(TEST_USER_GAUGE.getName())
                .getCumulative()
                .value());
    assertEquals(
        ImmutableSet.of("ab"),
        tracker
            .getMetricsContainerRegistry()
            .getContainer("ptransformId")
            .getStringSet(TEST_USER_STRING_SET.getName())
            .getCumulative()
            .stringSet());
    assertEquals(
        BoundedTrieResult.create(ImmutableSet.of(ImmutableList.of("bt_ab", String.valueOf(false)))),
        tracker
            .getMetricsContainerRegistry()
            .getContainer("ptransformId")
            .getBoundedTrie(TEST_USER_BOUNDED_TRIE.getName())
            .getCumulative()
            .extractResult());
    assertEquals(
        1L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getContainer("ptransformId")
                .getHistogram(
                    TEST_USER_HISTOGRAM.getName(), HistogramData.LinearBuckets.of(0, 100, 1))
                .getCumulative()
                .getCount(0));

    // Verify the unbound container
    assertEquals(
        11L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getUnboundContainer()
                .getCounter(TEST_USER_COUNTER.getName())
                .getCumulative());
    assertEquals(
        12L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getUnboundContainer()
                .getDistribution(TEST_USER_DISTRIBUTION.getName())
                .getCumulative()
                .sum());
    assertEquals(
        13L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getUnboundContainer()
                .getGauge(TEST_USER_GAUGE.getName())
                .getCumulative()
                .value());
    assertEquals(
        ImmutableSet.of("cd"),
        tracker
            .getMetricsContainerRegistry()
            .getUnboundContainer()
            .getStringSet(TEST_USER_STRING_SET.getName())
            .getCumulative()
            .stringSet());
    assertEquals(
        BoundedTrieResult.create(ImmutableSet.of(ImmutableList.of("bt_cd", String.valueOf(false)))),
        tracker
            .getMetricsContainerRegistry()
            .getUnboundContainer()
            .getBoundedTrie(TEST_USER_BOUNDED_TRIE.getName())
            .getCumulative()
            .extractResult());
    assertEquals(
        2L,
        (long)
            tracker
                .getMetricsContainerRegistry()
                .getUnboundContainer()
                .getHistogram(
                    TEST_USER_HISTOGRAM.getName(), HistogramData.LinearBuckets.of(0, 100, 1))
                .getCumulative()
                .getCount(0));
  }

  @Test
  public void testTrackerReuse() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    MetricsEnvironment.setCurrentContainer(tracker.getMetricsContainer());
    ExecutionState state = tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitTillSecondStateActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(1);
    CountDownLatch waitForMoreSamples = new CountDownLatch(1);
    Thread testThread = Thread.currentThread();
    Mockito.when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  if (currentTime < 1000L) {
                    waitTillActive.await();
                    currentTime += 100L;
                  } else if (currentTime < 1500L) {
                    waitForSamples.countDown();
                    waitTillSecondStateActive.await();
                    currentTime += 100L;
                  } else {
                    waitForMoreSamples.countDown();
                  }
                  return currentTime;
                }
              }
            });

    {
      tracker.start("bundleId1");
      state.activate();
      waitTillActive.countDown();
      waitForSamples.await();
      TEST_USER_COUNTER.inc();
      state.deactivate();
      Map<String, ByteString> finalResults = new HashMap<>();
      tracker.updateFinalMonitoringData(finalResults);
      assertThat(
          MonitoringInfoEncodings.decodeInt64Counter(finalResults.get("shortId")),
          // Because we are using lazySet, we aren't guaranteed to see the latest value.
          // The CountDownLatch ensures that we will see either the prior value or
          // the latest value.
          anyOf(equalTo(900L), equalTo(1000L)));
      assertEquals(
          1L,
          (long)
              tracker
                  .getMetricsContainerRegistry()
                  .getContainer("ptransformId")
                  .getCounter(TEST_USER_COUNTER.getName())
                  .getCumulative());
      tracker.reset();
    }

    {
      tracker.start("bundleId2");
      state.activate();
      waitTillSecondStateActive.countDown();
      waitForMoreSamples.await();
      TEST_USER_COUNTER.inc();
      state.deactivate();
      Map<String, ByteString> finalResults = new HashMap<>();
      tracker.updateFinalMonitoringData(finalResults);
      assertThat(
          MonitoringInfoEncodings.decodeInt64Counter(finalResults.get("shortId")),
          // Because we are using lazySet, we aren't guaranteed to see the latest value.
          // The CountDownLatch ensures that we will see either the prior value or
          // the latest value.
          anyOf(equalTo(400L), equalTo(500L)));
      assertEquals(
          1L,
          (long)
              tracker
                  .getMetricsContainerRegistry()
                  .getContainer("ptransformId")
                  .getCounter(TEST_USER_COUNTER.getName())
                  .getCumulative());
      tracker.reset();
    }

    expectedLogs.verifyNotLogged("Operation ongoing");
  }

  @Test
  public void testLullDetectionOccursInActiveBundle() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(10);
    Thread testThread = Thread.currentThread();
    Mockito.when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the bundle is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  waitTillActive.await();
                  waitForSamples.countDown();
                  currentTime += Duration.standardMinutes(1).getMillis();
                  return currentTime;
                }
              }
            });

    tracker.start("bundleId");
    waitTillActive.countDown();
    waitForSamples.await();
    tracker.reset();

    sampler.stop();
    expectedLogs.verifyWarn("Operation ongoing in bundle bundleId for at least");
  }

  @Test
  public void testLullDetectionOccursInActiveState() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    ExecutionState state = tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(10);
    Thread testThread = Thread.currentThread();
    Mockito.when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  waitTillActive.await();
                  waitForSamples.countDown();
                  currentTime += Duration.standardMinutes(1).getMillis();
                  return currentTime;
                }
              }
            });

    tracker.start("bundleId");
    state.activate();
    waitTillActive.countDown();
    waitForSamples.await();
    state.deactivate();
    tracker.reset();

    sampler.stop();
    expectedLogs.verifyWarn("Operation ongoing in bundle bundleId for PTransform");
  }

  @Test
  public void testErrorState() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=10")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    ExecutionState state1 =
        tracker.create("shortId1", "ptransformId1", "ptransformIdName1", "process");
    ExecutionState state2 =
        tracker.create("shortId2", "ptransformId2", "ptransformIdName2", "process");

    state1.activate();
    state2.activate();
    assertTrue(state2.error());
    assertFalse(state2.error());
    state2.deactivate();
    assertFalse(state2.error());
    tracker.reset();
    assertTrue(state1.error());
  }

  @Test
  public void testDefaultElementProcessingTimeoutMinutesHasNoTimeout() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.create(), clock, mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    ExecutionState state = tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(10);
    Thread testThread = Thread.currentThread();
    Mockito.when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  waitTillActive.await();
                  waitForSamples.countDown();
                  currentTime += Duration.standardMinutes(100000).getMillis();
                  return currentTime;
                }
              }
            });

    tracker.start("bundleId");
    state.activate();
    waitTillActive.countDown();
    waitForSamples.await();
    state.deactivate();
    tracker.reset();
    sampler.stop();
    verifyNoInteractions(mockOnTimeoutExceededCallback);
  }

  @Test
  public void testUserSpecifiedElementProcessingTimeoutNotExceeded() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--elementProcessingTimeoutMinutes=20").create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    ExecutionState state = tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(10);
    Thread testThread = Thread.currentThread();
    when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  waitTillActive.await();
                  // Freeze time after the desired number of samples to avoid races where
                  // the sampling loop spins and exceeds the timeout before we deactivate.
                  if (waitForSamples.getCount() > 0) {
                    waitForSamples.countDown();
                    currentTime += Duration.standardMinutes(1).getMillis();
                  }
                  return currentTime;
                }
              }
            });

    tracker.start("bundleId");
    state.activate();
    waitTillActive.countDown();
    waitForSamples.await();
    state.deactivate();
    tracker.reset();
    sampler.stop();
    verifyNoInteractions(mockOnTimeoutExceededCallback);
  }

  @Test
  public void testUserSpecifiedElementProcessingTimeoutExceeded() throws Exception {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--elementProcessingTimeoutMinutes=20").create(),
            clock,
            mockOnTimeoutExceededCallback);
    ExecutionStateTracker tracker = sampler.create();
    ExecutionState state = tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSamples = new CountDownLatch(10);
    Thread testThread = Thread.currentThread();
    when(clock.getMillis())
        .thenAnswer(
            new Answer<Long>() {
              private long currentTime;

              @Override
              public Long answer(InvocationOnMock invocation) throws Throwable {
                if (Thread.currentThread().equals(testThread)) {
                  return 0L;
                } else {
                  // Block the state sampling thread till the state is active
                  // and unblock the state transition once a certain number of samples
                  // have been taken.
                  waitTillActive.await();
                  waitForSamples.countDown();
                  currentTime += Duration.standardMinutes(100).getMillis();
                  return currentTime;
                }
              }
            });

    tracker.start("bundleId");
    state.activate();
    waitTillActive.countDown();
    waitForSamples.await();
    state.deactivate();
    tracker.reset();
    sampler.stop();
    verify(mockOnTimeoutExceededCallback, atLeastOnce()).accept(anyString());
  }

  @Test
  public void testUserSpecifiedElementProcessingTimeoutMinutes() {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--elementProcessingTimeoutMinutes=2").create(),
            clock,
            mockOnTimeoutExceededCallback);
    assertThat(
        sampler.getUserSpecifiedLullTimeMsForRestart(), equalTo(TimeUnit.MINUTES.toMillis(2)));
  }

  @Test
  public void testDefaultElementProcessingTimeoutMinutes() {
    MillisProvider clock = mock(MillisProvider.class);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.create(), clock, mockOnTimeoutExceededCallback);
    assertThat(sampler.getUserSpecifiedLullTimeMsForRestart(), equalTo(0L));
    assertThat(sampler.getUserSpecifiedTimeoutForRestart(), equalTo(false));
  }

  @Test
  public void testConcurrentStartResetAndSampling() throws Exception {
    Thread testThread = Thread.currentThread();
    AtomicLong clockMillis = new AtomicLong(1_000L);
    AtomicInteger sampleTicks = new AtomicInteger();
    CountDownLatch samplingStarted = new CountDownLatch(1);
    MillisProvider clock =
        () -> {
          Thread current = Thread.currentThread();
          if (!current.equals(testThread)
              && !current.getName().startsWith("sampler-test-worker-")) {
            sampleTicks.incrementAndGet();
            samplingStarted.countDown();
          }
          return clockMillis.addAndGet(5L);
        };
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=1")
                .create(),
            clock,
            mockOnTimeoutExceededCallback);
    int numThreads = 8;
    int iterations = 100;
    AtomicInteger workerId = new AtomicInteger();
    ExecutorService executor =
        Executors.newFixedThreadPool(
            numThreads, r -> new Thread(r, "sampler-test-worker-" + workerId.incrementAndGet()));
    try {
      assertTrue(samplingStarted.await(10, TimeUnit.SECONDS));
      List<Future<?>> futures = new ArrayList<>(numThreads);
      for (int t = 0; t < numThreads; t++) {
        final int threadId = t;
        futures.add(
            executor.submit(
                () -> {
                  ExecutionStateTracker tracker = sampler.create();
                  ExecutionState state =
                      tracker.create(
                          "short-" + threadId,
                          "transform-" + threadId,
                          "unique-" + threadId,
                          "process");
                  Map<String, ByteString> monitoringData = new HashMap<>();
                  int ticksAtStart = sampleTicks.get();
                  for (int i = 0; i < iterations; i++) {
                    tracker.start("bundle-" + threadId + "-" + i);
                    state.activate();
                    if (i % 10 == 0) {
                      try {
                        Thread.sleep(2);
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                      }
                    }
                    state.deactivate();
                    monitoringData.clear();
                    tracker.updateFinalMonitoringData(monitoringData);
                    if (monitoringData.containsKey("short-" + threadId)) {
                      long reported =
                          MonitoringInfoEncodings.decodeInt64Counter(
                              monitoringData.get("short-" + threadId));
                      assertTrue("Reported msecs must be non-negative", reported >= 0L);
                    }
                    tracker.reset();
                    assertNull(tracker.getStatus());

                    // Immediately after reset, an idle bundle must not inherit prior sampled msecs.
                    monitoringData.clear();
                    tracker.updateFinalMonitoringData(monitoringData);
                    if (monitoringData.containsKey("short-" + threadId)) {
                      assertEquals(
                          0L,
                          MonitoringInfoEncodings.decodeInt64Counter(
                              monitoringData.get("short-" + threadId)));
                    }
                  }
                  assertThat(sampleTicks.get(), greaterThan(ticksAtStart));
                }));
      }
      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      sampler.stop();
      executor.shutdownNow();
    }
  }

  @Test
  public void testResetClearsSampledMsecsWithoutPriorMonitoringUpdate() throws Exception {
    Thread testThread = Thread.currentThread();
    CountDownLatch waitTillActive = new CountDownLatch(1);
    CountDownLatch waitForSample = new CountDownLatch(1);
    CountDownLatch waitTillReset = new CountDownLatch(1);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.fromArgs("--experiments=state_sampling_period_millis=5")
                .create(),
            new MillisProvider() {
              private long currentTime = 1_000L;
              private int sampleCall = 0;

              @Override
              public long getMillis() {
                if (Thread.currentThread().equals(testThread)) {
                  return currentTime;
                }
                try {
                  if (sampleCall == 0) {
                    sampleCall++;
                    return currentTime;
                  } else if (sampleCall == 1) {
                    waitTillActive.await();
                    sampleCall++;
                    currentTime += 250L;
                    return currentTime;
                  } else {
                    waitForSample.countDown();
                    waitTillReset.await();
                    return currentTime;
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  return currentTime;
                }
              }
            },
            mockOnTimeoutExceededCallback);
    try {
      ExecutionStateTracker tracker = sampler.create();
      ExecutionState state =
          tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

      // Bundle 1: gets sampled, then reset WITHOUT calling updateFinalMonitoringData().
      tracker.start("bundle1");
      state.activate();
      waitTillActive.countDown();
      assertTrue(waitForSample.await(10, TimeUnit.SECONDS));
      state.deactivate();
      tracker.reset();

      // Bundle 2: untouched state must report 0 msecs, not the 250ms sampled during bundle 1.
      Map<String, ByteString> bundle2Data = new HashMap<>();
      tracker.updateFinalMonitoringData(bundle2Data);
      assertEquals(0L, MonitoringInfoEncodings.decodeInt64Counter(bundle2Data.get("shortId")));
      waitTillReset.countDown();
    } finally {
      waitTillActive.countDown();
      waitTillReset.countDown();
      sampler.stop();
    }
  }

  @Test
  public void testRepeatedResetAndReuse() {
    AtomicLong currentTimeMillis = new AtomicLong(100L);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.create(),
            () -> currentTimeMillis.getAndAdd(10L),
            mockOnTimeoutExceededCallback);
    try {
      ExecutionStateTracker tracker = sampler.create();
      ExecutionState state =
          tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

      // Repeated reset before start should be a safe no-op.
      tracker.reset();
      tracker.reset();
      assertNull(tracker.getStatus());
      assertNull(BeamFnLoggingMDC.getStateTracker());

      // First bundle lifecycle + redundant reset calls (as done by ProcessBundleHandler).
      tracker.start("bundle1");
      assertSame(tracker, BeamFnLoggingMDC.getStateTracker());
      state.activate();
      assertEquals("ptransformId", tracker.getCurrentThreadsPTransformId());
      Counter counter = tracker.getMetricsContainer().getCounter(MetricName.named("ns", "c"));
      counter.inc(7L);
      state.deactivate();
      Map<String, ByteString> finalData = new HashMap<>();
      tracker.updateFinalMonitoringData(finalData);
      assertTrue(finalData.containsKey("shortId"));
      assertEquals(
          7L,
          tracker
              .getMetricsContainerRegistry()
              .getContainer("ptransformId")
              .getCounter(MetricName.named("ns", "c"))
              .getCumulative()
              .longValue());

      tracker.reset();
      tracker.reset();
      tracker.reset();
      assertNull(tracker.getStatus());
      assertNull(tracker.getCurrentThreadsPTransformId());
      assertNull(BeamFnLoggingMDC.getStateTracker());
      assertEquals(
          0L,
          tracker
              .getMetricsContainerRegistry()
              .getContainer("ptransformId")
              .getCounter(MetricName.named("ns", "c"))
              .getCumulative()
              .longValue());

      // Second bundle lifecycle on the same tracker should work identically.
      tracker.start("bundle2");
      state.activate();
      assertEquals("ptransformId", tracker.getCurrentThreadsPTransformId());
      state.deactivate();
      tracker.reset();
      assertNull(tracker.getStatus());
      assertNull(BeamFnLoggingMDC.getStateTracker());
    } finally {
      sampler.stop();
    }
  }

  @Test
  public void testResetWithRetainedMetricHandlesAndRegistry() {
    AtomicLong clockMillis = new AtomicLong(100L);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.create(), clockMillis::get, mockOnTimeoutExceededCallback);
    try {
      ExecutionStateTracker tracker = sampler.create();
      ExecutionState state =
          tracker.create("shortId", "ptransformId", "ptransformIdName", "process");
      MetricsContainerStepMap registry = tracker.getMetricsContainerRegistry();

      state.activate();
      Counter retainedCounter =
          tracker.getMetricsContainer().getCounter(MetricName.named("ns", "retained"));
      Distribution retainedDist =
          tracker.getMetricsContainer().getDistribution(MetricName.named("ns", "dist"));
      Gauge retainedGauge = tracker.getMetricsContainer().getGauge(MetricName.named("ns", "gauge"));
      StringSet retainedSet =
          tracker.getMetricsContainer().getStringSet(MetricName.named("ns", "set"));
      BoundedTrie retainedTrie =
          tracker.getMetricsContainer().getBoundedTrie(MetricName.named("ns", "trie"));
      HistogramData.BucketType bucketType = HistogramData.LinearBuckets.of(0, 1, 5);
      Histogram retainedHist =
          tracker.getMetricsContainer().getHistogram(MetricName.named("ns", "hist"), bucketType);
      state.deactivate();

      retainedCounter.inc(10L);
      tracker.reset();
      assertEquals(
          0L,
          registry
              .getContainer("ptransformId")
              .getCounter(MetricName.named("ns", "retained"))
              .getCumulative()
              .longValue());

      // Mutate retained handles directly AFTER reset() without calling getCounter()/getRegistry().
      // Because MetricsContainerImpl resets cells in place, these handles refer to the same cells
      // returned by registry.getContainer(...).
      retainedCounter.inc(42L);
      retainedDist.update(5L);
      retainedGauge.set(9L);
      retainedSet.add("x");
      retainedTrie.add("a");
      retainedHist.update(1.0);
      registry.getUnboundContainer().getCounter(MetricName.named("ns", "unbound")).inc(99L);

      assertEquals(
          42L,
          registry
              .getContainer("ptransformId")
              .getCounter(MetricName.named("ns", "retained"))
              .getCumulative()
              .longValue());
      assertEquals(
          1L,
          registry
              .getContainer("ptransformId")
              .getDistribution(MetricName.named("ns", "dist"))
              .getCumulative()
              .count());
      assertEquals(
          9L,
          registry
              .getContainer("ptransformId")
              .getGauge(MetricName.named("ns", "gauge"))
              .getCumulative()
              .extractResult()
              .getValue());
      assertEquals(
          1,
          registry
              .getContainer("ptransformId")
              .getStringSet(MetricName.named("ns", "set"))
              .getCumulative()
              .stringSet()
              .size());
      assertEquals(
          1,
          registry
              .getContainer("ptransformId")
              .getBoundedTrie(MetricName.named("ns", "trie"))
              .getCumulative()
              .toProto()
              .getSingletonList()
              .size());
      assertEquals(
          1L,
          registry
              .getContainer("ptransformId")
              .getHistogram(MetricName.named("ns", "hist"), bucketType)
              .getCumulative()
              .getTotalCount());
      assertEquals(
          99L,
          registry
              .getUnboundContainer()
              .getCounter(MetricName.named("ns", "unbound"))
              .getCumulative()
              .longValue());

      tracker.reset();
      assertEquals(
          0L,
          registry
              .getContainer("ptransformId")
              .getCounter(MetricName.named("ns", "retained"))
              .getCumulative()
              .longValue());
      assertEquals(
          0L,
          registry
              .getContainer("ptransformId")
              .getDistribution(MetricName.named("ns", "dist"))
              .getCumulative()
              .count());
      assertEquals(
          GaugeResult.empty(),
          registry
              .getContainer("ptransformId")
              .getGauge(MetricName.named("ns", "gauge"))
              .getCumulative()
              .extractResult());
      assertEquals(
          0,
          registry
              .getContainer("ptransformId")
              .getStringSet(MetricName.named("ns", "set"))
              .getCumulative()
              .stringSet()
              .size());
      assertTrue(
          registry
              .getContainer("ptransformId")
              .getBoundedTrie(MetricName.named("ns", "trie"))
              .getCumulative()
              .toProto()
              .getSingletonList()
              .isEmpty());
      assertEquals(
          0L,
          registry
              .getContainer("ptransformId")
              .getHistogram(MetricName.named("ns", "hist"), bucketType)
              .getCumulative()
              .getTotalCount());
      assertEquals(
          0L,
          registry
              .getUnboundContainer()
              .getCounter(MetricName.named("ns", "unbound"))
              .getCumulative()
              .longValue());
    } finally {
      sampler.stop();
    }
  }

  @Test
  public void testResetInactiveMonitoringErrorAndDirectMdc() {
    AtomicLong clockMillis = new AtomicLong(100L);
    ExecutionStateSampler sampler =
        new ExecutionStateSampler(
            PipelineOptionsFactory.create(), clockMillis::get, mockOnTimeoutExceededCallback);
    try {
      ExecutionStateTracker tracker = sampler.create();
      ExecutionState state =
          tracker.create("shortId", "ptransformId", "ptransformIdName", "process");

      // Error flag set without calling start() must clear on reset().
      assertTrue(state.error());
      assertFalse(state.error());
      tracker.reset();
      assertTrue(state.error());
      tracker.reset();

      // Direct MDC binding without start() must still be cleared by reset().
      BeamFnLoggingMDC.setStateTracker(tracker);
      tracker.reset();
      assertNull(BeamFnLoggingMDC.getStateTracker());

      // Monitoring update without start() must still reset state reporting on reset().
      Map<String, ByteString> data = new HashMap<>();
      tracker.updateIntermediateMonitoringData(data);
      assertTrue(data.containsKey("shortId"));
      tracker.reset();

      // Activation without start() clears error/transition state safely.
      state.activate();
      state.deactivate();
      tracker.reset();
      assertNull(tracker.getStatus());
    } finally {
      sampler.stop();
    }
  }
}
