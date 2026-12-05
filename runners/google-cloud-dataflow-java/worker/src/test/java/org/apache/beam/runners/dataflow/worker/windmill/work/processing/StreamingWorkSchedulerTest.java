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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.runners.dataflow.options.DataflowWorkerHarnessOptions;
import org.apache.beam.runners.dataflow.worker.DataflowExecutionStateSampler;
import org.apache.beam.runners.dataflow.worker.DataflowMapTaskExecutorFactory;
import org.apache.beam.runners.dataflow.worker.HotKeyLogger;
import org.apache.beam.runners.dataflow.worker.MultiKeyBundleOptions;
import org.apache.beam.runners.dataflow.worker.ReaderCache;
import org.apache.beam.runners.dataflow.worker.streaming.ComputationState;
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
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class StreamingWorkSchedulerTest {

  @Test
  public void testFailedWorkHandler_completesWorkAndRunsOnWorkFailed() {
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.create().as(DataflowWorkerHarnessOptions.class);
    BoundedQueueExecutor workExecutor = mock(BoundedQueueExecutor.class);
    AtomicInteger workFailedCalls = new AtomicInteger();
    StreamingWorkScheduler scheduler =
        StreamingWorkScheduler.create(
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
            new ConcurrentHashMap<>(),
            workFailedCalls::incrementAndGet);
    ComputationState computationState = mock(ComputationState.class);
    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("key"))
            .setWorkToken(1)
            .setShardingKey(1)
            .setCacheToken(1)
            .build();
    Work work =
        Work.create(
            workItem,
            workItem.getSerializedSize(),
            Watermarks.builder().setInputDataWatermark(Instant.EPOCH).build(),
            Work.createProcessingContext(
                "computation",
                mock(GetDataClient.class),
                ignored -> {},
                mock(HeartbeatSender.class)),
            /* drainMode= */ false,
            Instant::now,
            ImmutableList.of());

    scheduler.getFailedWorkHandler(computationState).onFailedWork(work);

    verify(computationState).completeWorkAndScheduleNextWorkForKey(work.getShardedKey(), work.id());
    assertThat(workFailedCalls.get()).isEqualTo(1);
  }
}
