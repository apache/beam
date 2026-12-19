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
import static org.junit.Assert.assertTrue;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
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
                "--eventsPerSecond=2000",
                "--numKeys=10",
                "--keyDistribution=SKEWED",
                "--payloadBytes=128",
                "--jitterMs=150",
                "--drainIntervalMs=100",
                "--lookbackMs=500",
                "--farLookbackMs=1500",
                "--farWindowWidthMs=300",
                "--retentionMs=2000",
                "--gcIntervalMs=500",
                "--coldReadPercent=20",
                "--maxRecords=" + maxRecords)
            .withValidation()
            .as(OrderedListStateBenchmark.Options.class);
    Pipeline pipeline = OrderedListStateBenchmark.buildPipeline(options);
    PipelineResult result = pipeline.run();
    assertEquals(PipelineResult.State.DONE, result.waitUntilFinish());
    return result;
  }

  @Test
  public void testFifoEventSortingWorkload() {
    long maxRecords = 120L;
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
    long maxRecords = 120L;
    PipelineResult result = runWorkload("SLIDING_WINDOW_JOIN", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_read_range_calls"));
    assertEquals(maxRecords, getCounter(result, "elements_emitted"));
    assertTrue(getCounter(result, "ordered_list_entries_read") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));
  }

  @Test
  public void testTemporalAsOfLookupWorkload() {
    long maxRecords = 120L;
    PipelineResult result = runWorkload("TEMPORAL_AS_OF_LOOKUP", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords * 2L, getCounter(result, "ordered_list_read_range_calls"));
    assertEquals(maxRecords, getCounter(result, "elements_emitted"));
    assertTrue(getCounter(result, "ordered_list_entries_read") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));
  }

  @Test
  public void testLargeStateEdgeTrimWorkload() {
    long maxRecords = 120L;
    PipelineResult result = runWorkload("LARGE_STATE_EDGE_TRIM", maxRecords);
    assertEquals(maxRecords, getCounter(result, "elements_processed"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_add_calls"));
    assertEquals(maxRecords, getCounter(result, "ordered_list_read_range_calls"));
    assertTrue(getCounter(result, "hot_tail_read_calls") > 0L);
    assertTrue(getCounter(result, "cold_history_read_calls") > 0L);
    assertEquals(0L, getCounter(result, "correctness_violations"));
  }
}
