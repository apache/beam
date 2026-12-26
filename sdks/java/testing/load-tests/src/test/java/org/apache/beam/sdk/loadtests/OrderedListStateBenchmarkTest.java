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
package org.apache.beam.sdk.loadtests;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** DirectRunner verification tests for {@link OrderedListStateBenchmark}. */
@RunWith(JUnit4.class)
public class OrderedListStateBenchmarkTest {

  private static long getCounter(PipelineResult result, String name) {
    MetricQueryResults metrics =
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(
                        MetricNameFilter.named(OrderedListStateBenchmark.METRICS_NAMESPACE, name))
                    .build());
    long total = 0L;
    for (MetricResult<Long> counter : metrics.getCounters()) {
      total += counter.getAttempted();
    }
    return total;
  }

  private static PipelineResult runWorkload(String workload, long maxRecords) {
    OrderedListStateBenchmark.Options options =
        PipelineOptionsFactory.fromArgs(
                "--workload=" + workload,
                "--eventsPerSecond=200",
                "--numKeys=5",
                "--keyDistribution=SKEWED",
                "--payloadBytes=128",
                "--jitterMs=150",
                "--drainIntervalMs=50",
                "--lookbackMs=20",
                "--farLookbackMs=40",
                "--farWindowWidthMs=15",
                "--retentionMs=60",
                "--gcIntervalMs=20",
                "--coldReadPercent=20",
                "--maxRecords=" + maxRecords)
            .withValidation()
            .as(OrderedListStateBenchmark.Options.class);
    Pipeline pipeline = OrderedListStateBenchmark.buildPipeline(options);
    PipelineResult result = pipeline.run();
    assertEquals(PipelineResult.State.DONE, result.waitUntilFinish());
    return result;
  }

  /**
   * Drives a GC-based benchmark {@link DoFn} with {@link TestStream#advanceProcessingTime} so
   * processing-time {@code onGcTimer} pruning executes deterministically without wall-clock races.
   */
  private static void assertGcTimerPrunesExpiredHistory(
      DoFn<KV<Integer, byte[]>, KV<Integer, Long>> doFn) {
    Instant base = Instant.ofEpochMilli(1_000_000L);
    KvCoder<Integer, byte[]> coder = KvCoder.of(VarIntCoder.of(), ByteArrayCoder.of());
    TestStream.Builder<KV<Integer, byte[]>> stream =
        TestStream.create(coder).advanceWatermarkTo(base);
    for (long seq = 0; seq < 12; seq++) {
      Instant ts = base.plus(Duration.millis(seq * 25L));
      stream =
          stream.addElements(
              TimestampedValue.of(
                  KV.of(0, OrderedListStateBenchmark.encodePayload(0, seq, 128)), ts));
    }
    TestStream<KV<Integer, byte[]>> input =
        stream
            .advanceProcessingTime(Duration.millis(100L))
            .addElements(
                TimestampedValue.of(
                    KV.of(0, OrderedListStateBenchmark.encodePayload(0, 12L, 128)),
                    base.plus(Duration.millis(400L))))
            .advanceProcessingTime(Duration.millis(100L))
            .advanceWatermarkToInfinity();

    Pipeline pipeline = Pipeline.create();
    pipeline.apply(input).apply(ParDo.of(doFn));
    PipelineResult result = pipeline.run();
    assertEquals(PipelineResult.State.DONE, result.waitUntilFinish());
    assertEquals(13L, getCounter(result, "elements_processed"));
    assertTrue(getCounter(result, "timer_firings") > 0L);
    assertTrue(getCounter(result, "ordered_list_clear_range_calls") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));
  }

  @Test
  public void testFifoEventSortingWorkload() {
    long maxRecords = 80L;
    PipelineResult result = runWorkload("FIFO_EVENT_SORTING", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_entries_read"));
    assertTrue(getCounter(result, "ordered_list_read_range_calls") > 0L);
    assertTrue(getCounter(result, "ordered_list_clear_range_calls") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));
  }

  @Test
  public void testSlidingWindowJoinWorkload() {
    long maxRecords = 80L;
    PipelineResult result = runWorkload("SLIDING_WINDOW_JOIN", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_read_range_calls"));
    assertEquals(maxRecords, getCounter(result, "elements_emitted"));
    assertTrue(getCounter(result, "ordered_list_entries_read") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));

    assertGcTimerPrunesExpiredHistory(
        new OrderedListStateBenchmark.SlidingWindowJoinDoFn(10L, 20L, 60L, 20L));
  }

  @Test
  public void testTemporalAsOfLookupWorkload() {
    long maxRecords = 80L;
    PipelineResult result = runWorkload("TEMPORAL_AS_OF_LOOKUP", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords * 2L, getCounter(result, "ordered_list_read_range_calls"));
    assertEquals(maxRecords, getCounter(result, "elements_emitted"));
    assertTrue(getCounter(result, "ordered_list_entries_read") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));

    assertGcTimerPrunesExpiredHistory(
        new OrderedListStateBenchmark.TemporalAsOfLookupDoFn(10L, 20L, 40L, 15L, 60L, 20L));
  }

  @Test
  public void testLargeStateEdgeTrimWorkload() {
    long maxRecords = 80L;
    PipelineResult result = runWorkload("LARGE_STATE_EDGE_TRIM", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_read_range_calls"));
    assertTrue(getCounter(result, "hot_tail_read_calls") > 0L);
    assertTrue(getCounter(result, "cold_history_read_calls") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));

    assertGcTimerPrunesExpiredHistory(
        new OrderedListStateBenchmark.LargeStateEdgeTrimDoFn(10L, 20L, 40L, 15L, 60L, 20L, 20));
  }

  @Test
  public void testMultiRangeCacheGapWorkload() {
    long maxRecords = 100L;
    PipelineResult result = runWorkload("MULTI_RANGE_CACHE_GAP", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertTrue(getCounter(result, "wide_multi_range_reads") > 0L);
    assertTrue(getCounter(result, "ordered_list_read_range_calls") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));

    assertGcTimerPrunesExpiredHistory(
        new OrderedListStateBenchmark.MultiRangeCacheGapDoFn(10L, 40L, 15L, 60L, 20L));

    // Deterministic TestStream run with explicit gapMarginMs > 0 verifying non-zero left/right
    // gap reads and total read entries (as well as negative gapMarginMs defaulting cleanly).
    assertEquals(
        PipelineResult.State.DONE,
        runWorkloadWithGapMargin("MULTI_RANGE_CACHE_GAP", 60L, -1L).waitUntilFinish());
    Instant base = Instant.ofEpochMilli(2_000_000L);
    KvCoder<Integer, byte[]> coder = KvCoder.of(VarIntCoder.of(), ByteArrayCoder.of());
    TestStream.Builder<KV<Integer, byte[]>> gapStream =
        TestStream.create(coder).advanceWatermarkTo(base);
    // Emit 120 dense elements (1 ms apart) for key 0 so when phase == 0 triggers a wide probe
    // spanning [islandStart - 10ms, islandLimit + 10ms), both left and right flanking gaps have
    // entries.
    for (long seq = 0; seq < 120; seq++) {
      Instant ts = base.plus(Duration.millis(seq));
      gapStream =
          gapStream.addElements(
              TimestampedValue.of(
                  KV.of(0, OrderedListStateBenchmark.encodePayload(0, seq, 128)), ts));
    }
    Pipeline gapPipeline = Pipeline.create();
    gapPipeline
        .apply(gapStream.advanceWatermarkToInfinity())
        .apply(
            ParDo.of(
                new OrderedListStateBenchmark.MultiRangeCacheGapDoFn(
                    1L, 40L, 15L, 10L, 200L, 50L)));
    PipelineResult gapResult = gapPipeline.run();
    assertEquals(PipelineResult.State.DONE, gapResult.waitUntilFinish());
    assertTrue(getCounter(gapResult, "wide_multi_range_reads") > 0L);
    assertTrue(getCounter(gapResult, "ordered_list_entries_read") > 0L);
    assertTrue(getCounter(gapResult, "multi_range_left_gap_entries") > 0L);
    assertTrue(getCounter(gapResult, "multi_range_right_gap_entries") > 0L);
    assertEquals(0L, getCounter(gapResult, "correctness_violations"));
  }

  private static PipelineResult runWorkloadWithGapMargin(
      String workload, long maxRecords, long gapMarginMs) {
    OrderedListStateBenchmark.Options options =
        PipelineOptionsFactory.fromArgs(
                "--workload=" + workload,
                "--eventsPerSecond=200",
                "--numKeys=3",
                "--payloadBytes=128",
                "--jitterMs=10",
                "--farLookbackMs=40",
                "--farWindowWidthMs=15",
                "--gapMarginMs=" + gapMarginMs,
                "--retentionMs=80",
                "--gcIntervalMs=20",
                "--maxRecords=" + maxRecords)
            .withValidation()
            .as(OrderedListStateBenchmark.Options.class);
    return OrderedListStateBenchmark.buildPipeline(options).run();
  }

  @Test
  public void testPayloadVerificationAndConstructorGuards() {
    byte[] valid = OrderedListStateBenchmark.encodePayload(7, 42L, 128);
    assertTrue(OrderedListStateBenchmark.verifyPayload(7, valid));
    // Cross-key contamination must be rejected.
    assertFalse(OrderedListStateBenchmark.verifyPayload(8, valid));
    // Trailing byte corruption must be rejected.
    byte[] corruptedTail = Arrays.copyOf(valid, valid.length);
    corruptedTail[corruptedTail.length - 1] ^= 0x01;
    assertFalse(OrderedListStateBenchmark.verifyPayload(7, corruptedTail));
    // Truncated / null payloads must be rejected.
    assertFalse(OrderedListStateBenchmark.verifyPayload(7, null));
    assertFalse(OrderedListStateBenchmark.verifyPayload(7, Arrays.copyOf(valid, 8)));

    // Verify scanAndVerify counts out-of-order, out-of-bounds, and wrong-key violations.
    java.util.concurrent.atomic.AtomicLong violationCount =
        new java.util.concurrent.atomic.AtomicLong();
    org.apache.beam.sdk.metrics.Counter violations =
        new org.apache.beam.sdk.metrics.Counter() {
          @Override
          public void inc() {
            violationCount.incrementAndGet();
          }

          @Override
          public void inc(long n) {
            violationCount.addAndGet(n);
          }

          @Override
          public void dec() {
            violationCount.decrementAndGet();
          }

          @Override
          public void dec(long n) {
            violationCount.addAndGet(-n);
          }

          @Override
          public org.apache.beam.sdk.metrics.MetricName getName() {
            return org.apache.beam.sdk.metrics.MetricName.named("test", "violations");
          }
        };
    Instant t10 = Instant.ofEpochMilli(10);
    Instant t20 = Instant.ofEpochMilli(20);
    Instant t30 = Instant.ofEpochMilli(30);
    byte[] wrongKeyPayload = OrderedListStateBenchmark.encodePayload(99, 1L, 64);
    OrderedListStateBenchmark.scanAndVerify(
        7,
        Arrays.asList(
            TimestampedValue.of(valid, t20),
            TimestampedValue.of(valid, t10), // out of order
            TimestampedValue.of(wrongKeyPayload, t20), // wrong key
            TimestampedValue.of(valid, t30)), // >= limit t30
        t10,
        t30,
        violations);
    assertEquals(3L, violationCount.get());
    assertThrows(
        IllegalArgumentException.class,
        () -> new OrderedListStateBenchmark.FifoEventSortingDoFn(0L, 50L));
    assertThrows(
        IllegalArgumentException.class,
        () -> new OrderedListStateBenchmark.SlidingWindowJoinDoFn(0L, 20L, 60L, 20L));
    assertThrows(
        IllegalArgumentException.class,
        () -> new OrderedListStateBenchmark.TemporalAsOfLookupDoFn(0L, 20L, 40L, 15L, 60L, 20L));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new OrderedListStateBenchmark.LargeStateEdgeTrimDoFn(0L, 20L, 40L, 15L, 60L, 20L, 20));
    assertThrows(
        IllegalArgumentException.class,
        () -> new OrderedListStateBenchmark.MultiRangeCacheGapDoFn(0L, 40L, 15L, 60L, 20L));
  }
}
