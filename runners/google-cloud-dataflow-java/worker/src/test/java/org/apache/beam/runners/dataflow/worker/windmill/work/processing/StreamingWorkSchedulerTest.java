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
package org.apache.beam.runners.dataflow.worker.windmill.work.processing;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.google.common.collect.ImmutableList;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.beam.runners.dataflow.options.DataflowWorkerHarnessOptions;
import org.apache.beam.runners.dataflow.worker.DataflowExecutionStateSampler;
import org.apache.beam.runners.dataflow.worker.DataflowMapTaskExecutorFactory;
import org.apache.beam.runners.dataflow.worker.HotKeyLogger;
import org.apache.beam.runners.dataflow.worker.MultiKeyBundleOptions;
import org.apache.beam.runners.dataflow.worker.ReaderCache;
import org.apache.beam.runners.dataflow.worker.streaming.ComputationState;
import org.apache.beam.runners.dataflow.worker.streaming.ExecutableWork;
import org.apache.beam.runners.dataflow.worker.streaming.Watermarks;
import org.apache.beam.runners.dataflow.worker.streaming.Work;
import org.apache.beam.runners.dataflow.worker.streaming.config.StreamingGlobalConfigHandleImpl;
import org.apache.beam.runners.dataflow.worker.streaming.harness.StreamingCounters;
import org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.GetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.work.processing.failures.FailureTracker;
import org.apache.beam.runners.dataflow.worker.windmill.work.processing.failures.WorkFailureProcessor;
import org.apache.beam.runners.dataflow.worker.windmill.work.refresh.HeartbeatSender;
import org.apache.beam.sdk.fn.IdGenerators;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class StreamingWorkSchedulerTest {

  private static StreamingWorkScheduler createDirectPathScheduler(boolean getWorkBudgeting) {
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.fromArgs(
                getWorkBudgeting
                    ? "--experiments=enable_streaming_engine,streaming_engine_getwork_budgeting"
                    : "--experiments=enable_streaming_engine")
            .as(DataflowWorkerHarnessOptions.class);
    options.setEnableStreamingEngine(true);
    options.setIsWindmillServiceDirectPathEnabled(true);
    BoundedQueueExecutor workExecutor = mock(BoundedQueueExecutor.class);
    return StreamingWorkScheduler.create(
        options,
        MultiKeyBundleOptions.fromOptions(options),
        Instant::now,
        mock(ReaderCache.class),
        mock(DataflowMapTaskExecutorFactory.class),
        workExecutor,
        mock(ScheduledExecutorService.class),
        computationId -> null,
        mock(FailureTracker.class),
        WorkFailureProcessor.forTesting(
            workExecutor, mock(FailureTracker.class), Optional::empty, Instant::now, 0),
        StreamingCounters.create(),
        mock(HotKeyLogger.class),
        DataflowExecutionStateSampler.instance(),
        IdGenerators.decrementingLongs(),
        new StreamingGlobalConfigHandleImpl(),
        new ConcurrentHashMap<>());
  }

  private static Work.ProcessingContext processingContext(String backendWorkerToken) {
    return Work.createProcessingContext(
        "computation",
        mock(GetDataClient.class),
        ignored -> {},
        mock(HeartbeatSender.class),
        backendWorkerToken);
  }

  private static void scheduleWork(
      StreamingWorkScheduler scheduler,
      ComputationState computationState,
      Work.ProcessingContext processingContext) {
    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("key"))
            .setWorkToken(1)
            .setShardingKey(1)
            .setCacheToken(1)
            .build();
    scheduler.scheduleWork(
        computationState,
        workItem,
        workItem.getSerializedSize(),
        Watermarks.builder().setInputDataWatermark(Instant.EPOCH).build(),
        processingContext,
        /* drainMode= */ false,
        /* getWorkStreamLatencies= */ ImmutableList.of());
  }

  @Test
  public void testScheduleWork_reservesOnlyWorkFromDirectPathBackendStreams() {
    StreamingWorkScheduler scheduler = createDirectPathScheduler(/* getWorkBudgeting= */ true);
    Work.ProcessingContext backendStreamContext = processingContext("backendWorkerToken");
    // Work fetched through the dispatcher endpoint has no backend worker token.
    Work.ProcessingContext dispatcherStreamContext = processingContext("");
    assertThat(scheduler.usesWorkReservation(backendStreamContext)).isTrue();
    assertThat(scheduler.usesWorkReservation(dispatcherStreamContext)).isFalse();

    ComputationState backendComputationState = mock(ComputationState.class);
    scheduleWork(scheduler, backendComputationState, backendStreamContext);
    verify(backendComputationState).tryActivateWork(any(ExecutableWork.class));
    verify(backendComputationState, never()).activateWork(any(ExecutableWork.class));

    ComputationState dispatcherComputationState = mock(ComputationState.class);
    scheduleWork(scheduler, dispatcherComputationState, dispatcherStreamContext);
    verify(dispatcherComputationState).activateWork(any(ExecutableWork.class));
    verify(dispatcherComputationState, never()).tryActivateWork(any(ExecutableWork.class));
  }

  @Test
  public void testScheduleWork_withoutGetWorkBudgeting_neverReserves() {
    StreamingWorkScheduler scheduler = createDirectPathScheduler(/* getWorkBudgeting= */ false);
    Work.ProcessingContext backendStreamContext = processingContext("backendWorkerToken");
    assertThat(scheduler.usesWorkReservation(backendStreamContext)).isFalse();

    ComputationState computationState = mock(ComputationState.class);
    scheduleWork(scheduler, computationState, backendStreamContext);
    verify(computationState).activateWork(any(ExecutableWork.class));
    verify(computationState, never()).tryActivateWork(any(ExecutableWork.class));
  }
}
