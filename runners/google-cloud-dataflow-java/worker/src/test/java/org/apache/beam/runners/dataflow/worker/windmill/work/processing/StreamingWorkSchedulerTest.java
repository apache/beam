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

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.services.dataflow.model.MapTask;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.beam.runners.core.StateNamespaces;
import org.apache.beam.runners.core.metrics.ExecutionStateTracker;
import org.apache.beam.runners.dataflow.options.DataflowWorkerHarnessOptions;
import org.apache.beam.runners.dataflow.worker.DataflowExecutionStateSampler;
import org.apache.beam.runners.dataflow.worker.DataflowMapTaskExecutorFactory;
import org.apache.beam.runners.dataflow.worker.DataflowWorkExecutor;
import org.apache.beam.runners.dataflow.worker.HotKeyLogger;
import org.apache.beam.runners.dataflow.worker.MultiKeyBundleOptions;
import org.apache.beam.runners.dataflow.worker.ReaderCache;
import org.apache.beam.runners.dataflow.worker.StreamingModeExecutionContext;
import org.apache.beam.runners.dataflow.worker.WindmillComputationKey;
import org.apache.beam.runners.dataflow.worker.streaming.BoundedQueueExecutorWorkHandle;
import org.apache.beam.runners.dataflow.worker.streaming.ComputationState;
import org.apache.beam.runners.dataflow.worker.streaming.ComputationWorkExecutor;
import org.apache.beam.runners.dataflow.worker.streaming.ExecutableWork;
import org.apache.beam.runners.dataflow.worker.streaming.Watermarks;
import org.apache.beam.runners.dataflow.worker.streaming.Work;
import org.apache.beam.runners.dataflow.worker.streaming.harness.StreamingCounters;
import org.apache.beam.runners.dataflow.worker.streaming.sideinput.SideInputStateFetcherFactory;
import org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor;
import org.apache.beam.runners.dataflow.worker.util.common.worker.InternedByteString;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItemCommitRequest;
import org.apache.beam.runners.dataflow.worker.windmill.client.commits.Commit;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.GetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateCache;
import org.apache.beam.runners.dataflow.worker.windmill.work.processing.failures.FailureTracker;
import org.apache.beam.runners.dataflow.worker.windmill.work.processing.failures.HeapDumper;
import org.apache.beam.runners.dataflow.worker.windmill.work.processing.failures.WorkFailureProcessor;
import org.apache.beam.runners.dataflow.worker.windmill.work.refresh.HeartbeatSender;
import org.apache.beam.sdk.fn.IdGenerators;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.state.State;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link StreamingWorkScheduler}. */
@RunWith(JUnit4.class)
public class StreamingWorkSchedulerTest {

  @Test
  public void testPostFlushCommitFailureInvalidatesStateAndReaderCache() throws Exception {
    String computationId = "comp";
    ByteString keyBytes = ByteString.copyFromUtf8("key1");
    long shardingKey = 7L;
    long cacheToken = 11L;
    WindmillComputationKey compKey =
        WindmillComputationKey.create(computationId, keyBytes, shardingKey);
    InternedByteString tag = InternedByteString.of(ByteString.copyFromUtf8("tag"));
    State dummyState = mock(State.class);

    WindmillStateCache stateCache = WindmillStateCache.builder().setSizeMb(4).build();
    WindmillStateCache.ForComputation forComp = stateCache.forComputation(computationId);
    ReaderCache readerCache = mock(ReaderCache.class);

    // Populate cache entry as flushStateAndReset() would.
    WindmillStateCache.ForKeyAndFamily family =
        forComp.forKey(compKey, cacheToken, 1L).forFamily("fam");
    family.put(StateNamespaces.global(), tag, dummyState, 16L);
    family.persist();
    assertNotNull(
        forComp
            .forKey(compKey, cacheToken, 2L)
            .forFamily("fam")
            .get(StateNamespaces.global(), tag));

    BoundedQueueExecutor workExecutor = mock(BoundedQueueExecutor.class);
    doAnswer(
            inv -> {
              ExecutableWork ew = inv.getArgument(0);
              BoundedQueueExecutorWorkHandle handle = mock(BoundedQueueExecutorWorkHandle.class);
              when(handle.getWorkBatch()).thenReturn(Collections.singletonList(ew.work()));
              ew.run(handle);
              return null;
            })
        .when(workExecutor)
        .execute(any(ExecutableWork.class), anyLong());

    StreamingModeExecutionContext context = mock(StreamingModeExecutionContext.class);
    when(context.workIsFailed()).thenReturn(false);
    when(context.flushStateAndReset())
        .thenReturn(
            ExecuteWorkResult.create(
                ImmutableList.of(WorkItemCommitRequest.getDefaultInstance()),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableMap.of(),
                0L));
    DataflowWorkExecutor mapTaskExecutor = mock(DataflowWorkExecutor.class);
    doNothing().when(mapTaskExecutor).execute();
    ComputationWorkExecutor cwe =
        ComputationWorkExecutor.builder()
            .setContext(context)
            .setWorkExecutor(mapTaskExecutor)
            .setExecutionStateTracker(ExecutionStateTracker.newForTest())
            .build();

    MapTask mapTask = new MapTask().setStageName(computationId).setSystemName("sys");
    ComputationState computationState =
        new ComputationState(computationId, mapTask, workExecutor, Collections.emptyMap(), forComp);
    computationState.releaseComputationWorkExecutor(cwe);

    FailureTracker failureTracker =
        new FailureTracker(10, 10) {
          @Override
          protected boolean reportFailureInternal(String compId, Windmill.WorkItem wi) {
            return false; // DO_NOT_RETRY
          }
        };
    WorkFailureProcessor failureProcessor =
        WorkFailureProcessor.forTesting(
            workExecutor, failureTracker, mock(HeapDumper.class), () -> Instant.EPOCH, 0);

    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.as(DataflowWorkerHarnessOptions.class);
    StreamingCounters counters = StreamingCounters.create();
    ComputationWorkExecutorFactory factory =
        new ComputationWorkExecutorFactory(
            options,
            mock(DataflowMapTaskExecutorFactory.class),
            readerCache,
            id -> forComp,
            DataflowExecutionStateSampler.instance(),
            counters,
            failureTracker,
            IdGenerators.incrementingLongs(),
            mock(
                org.apache.beam.runners.dataflow.worker.streaming.config.StreamingGlobalConfigHandle
                    .class),
            mock(HotKeyLogger.class),
            SideInputStateFetcherFactory.fromOptions(options),
            MultiKeyBundleOptions.fromOptions(options));
    StreamingCommitFinalizer commitFinalizer =
        StreamingCommitFinalizer.create(
            workExecutor, mock(java.util.concurrent.ScheduledExecutorService.class));

    StreamingWorkScheduler scheduler =
        new StreamingWorkScheduler(
            () -> Instant.EPOCH,
            workExecutor,
            factory,
            failureProcessor,
            commitFinalizer,
            counters,
            new ConcurrentHashMap<>(),
            DataflowExecutionStateSampler.instance(),
            MultiKeyBundleOptions.fromOptions(options));

    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(keyBytes)
            .setShardingKey(shardingKey)
            .setCacheToken(cacheToken)
            .setWorkToken(3L)
            .build();
    Work.ProcessingContext processingContext =
        Work.createProcessingContext(
            computationId,
            mock(GetDataClient.class),
            (Commit c) -> {
              throw new RuntimeException("boom after flush");
            },
            mock(HeartbeatSender.class));

    scheduler.scheduleWork(
        computationState,
        workItem,
        16L,
        Watermarks.builder().setInputDataWatermark(Instant.EPOCH).build(),
        processingContext,
        false,
        ImmutableList.of());

    // A subsequent work item with a higher workToken must NOT see the uncommitted cached state.
    assertNull(
        forComp
            .forKey(compKey, cacheToken, 4L)
            .forFamily("fam")
            .get(StateNamespaces.global(), tag));
    verify(readerCache).invalidateReader(compKey);
  }
}
