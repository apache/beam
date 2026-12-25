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
package org.apache.beam.runners.dataflow.worker.streaming.harness;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.services.dataflow.model.StreamingScalingReportResponse;
import com.google.api.services.dataflow.model.WorkerMessageResponse;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.Collections;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.beam.runners.dataflow.worker.WorkUnitClient;
import org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor;
import org.apache.beam.runners.dataflow.worker.util.MemoryMonitor;
import org.apache.beam.runners.dataflow.worker.windmill.work.processing.failures.FailureTracker;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

@RunWith(JUnit4.class)
public class StreamingWorkerStatusReporterTest {
  private static final long DEFAULT_HARNESS_REPORTING_PERIOD = 10000;
  private static final long DEFAULT_PER_WORKER_METRICS_PERIOD = 30000;

  private BoundedQueueExecutor mockExecutor;
  private WorkUnitClient mockWorkUnitClient;
  private FailureTracker mockFailureTracker;
  private MemoryMonitor mockMemoryMonitor;
  private StreamingWorkerStatusReporter reporter;

  @Before
  public void setUp() {
    this.mockExecutor = mock(BoundedQueueExecutor.class);
    this.mockWorkUnitClient = mock(WorkUnitClient.class);
    this.mockFailureTracker = mock(FailureTracker.class);
    this.mockMemoryMonitor = mock(MemoryMonitor.class);
    this.reporter = buildWorkerStatusReporterForTest(mockExecutor);
  }

  @Test
  public void testOverrideMaximumThreadCount() throws Exception {
    StreamingScalingReportResponse streamingScalingReportResponse =
        new StreamingScalingReportResponse().setMaximumThreadCount(10);
    WorkerMessageResponse workerMessageResponse =
        new WorkerMessageResponse()
            .setStreamingScalingReportResponse(streamingScalingReportResponse);
    when(mockWorkUnitClient.reportWorkerMessage(any()))
        .thenReturn(Collections.singletonList(workerMessageResponse));
    reporter.reportPeriodicWorkerMessage();
    verify(mockExecutor).setMaximumPoolSize(10, 110);
  }

  @Test
  public void testHandleEmptyWorkerMessageResponse() throws Exception {
    when(mockWorkUnitClient.reportWorkerMessage(any()))
        .thenReturn(Collections.singletonList(new WorkerMessageResponse()));
    reporter.reportPeriodicWorkerMessage();
    verify(mockExecutor, Mockito.times(0)).setMaximumPoolSize(anyInt(), anyInt());
  }

  @Test
  public void testOverrideMaximumThreadCount_keepsExecutorMinTargetElements() throws Exception {
    BoundedQueueExecutor executor =
        new BoundedQueueExecutor(
            4,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 104,
            /* targetBytesOutstanding= */ 1000,
            /* hardItemLimitFactor= */ 1,
            /* hardByteLimitFactor= */ 1,
            new ThreadFactoryBuilder().setDaemon(true).build(),
            /* useFairMonitor= */ false,
            /* multiKeyBundleEnabled= */ false);
    StreamingWorkerStatusReporter realExecutorReporter = buildWorkerStatusReporterForTest(executor);

    // With a minimum elements target (DirectPath with GetWork budgeting), a thread override and
    // clearing it both keep the minimum.
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 10_000,
        /* targetBytesOutstanding= */ 1000,
        /* hardItemLimitFactor= */ 2,
        /* hardByteLimitFactor= */ 2);
    reportWithMaximumThreadCount(realExecutorReporter, 10);
    assertEquals(10, executor.getMaximumPoolSize());
    assertEquals(10_000, executor.targetElementsOutstanding());
    reportWithMaximumThreadCount(realExecutorReporter, 0);
    assertEquals(4, executor.getMaximumPoolSize());
    assertEquals(10_000, executor.targetElementsOutstanding());

    // Without a minimum (CloudPath), the override gives threads + 100 and clearing it restores the
    // initial target.
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 0,
        /* targetBytesOutstanding= */ 1000,
        /* hardItemLimitFactor= */ 1,
        /* hardByteLimitFactor= */ 1);
    reportWithMaximumThreadCount(realExecutorReporter, 10);
    assertEquals(10, executor.getMaximumPoolSize());
    assertEquals(110, executor.targetElementsOutstanding());
    reportWithMaximumThreadCount(realExecutorReporter, 0);
    assertEquals(4, executor.getMaximumPoolSize());
    assertEquals(104, executor.targetElementsOutstanding());
    executor.shutdown();
  }

  /** Reports to a backend that responds with {@code maximumThreadCount}; 0 clears the override. */
  private void reportWithMaximumThreadCount(
      StreamingWorkerStatusReporter statusReporter, int maximumThreadCount) throws Exception {
    when(mockWorkUnitClient.reportWorkerMessage(any()))
        .thenReturn(
            Collections.singletonList(
                new WorkerMessageResponse()
                    .setStreamingScalingReportResponse(
                        new StreamingScalingReportResponse()
                            .setMaximumThreadCount(maximumThreadCount))));
    statusReporter.reportPeriodicWorkerMessage();
  }

  private StreamingWorkerStatusReporter buildWorkerStatusReporterForTest(
      BoundedQueueExecutor workExecutor) {
    return StreamingWorkerStatusReporter.builder()
        .setPublishCounters(true)
        .setDataflowServiceClient(mockWorkUnitClient)
        .setAllStageInfo(Collections::emptyList)
        .setFailureTracker(mockFailureTracker)
        .setStreamingCounters(StreamingCounters.create())
        .setMemoryMonitor(mockMemoryMonitor)
        .setWorkExecutor(workExecutor)
        .setExecutorFactory((threadName) -> Executors.newSingleThreadScheduledExecutor())
        .setWindmillHarnessUpdateReportingPeriodMillis(DEFAULT_HARNESS_REPORTING_PERIOD)
        .setPerWorkerMetricsUpdateReportingPeriodMillis(DEFAULT_PER_WORKER_METRICS_PERIOD)
        .build();
  }
}
