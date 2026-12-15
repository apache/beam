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
package org.apache.beam.runners.dataflow.worker.streaming;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.api.services.dataflow.model.MapTask;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.Collections;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.FakeGetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.state.WindmillStateCache;
import org.apache.beam.runners.dataflow.worker.windmill.work.refresh.HeartbeatSender;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ComputationStateTest {

  private final BoundedQueueExecutor mockExecutor = mock(BoundedQueueExecutor.class);
  private final WindmillStateCache.ForComputation mockStateCache =
      mock(WindmillStateCache.ForComputation.class);
  private final HeartbeatSender mockHeartbeatSender = mock(HeartbeatSender.class);

  private ComputationState computationState;

  private static ShardedKey shardedKey(String str, long shardKey) {
    return ShardedKey.create(ByteString.copyFromUtf8(str), shardKey);
  }

  private ExecutableWork createWork(Windmill.WorkItem workItem) {
    return ExecutableWork.create(
        Work.create(
            workItem,
            workItem.getSerializedSize(),
            Watermarks.builder().setInputDataWatermark(Instant.EPOCH).build(),
            Work.createProcessingContext(
                "computationId", new FakeGetDataClient(), ignored -> {}, mockHeartbeatSender),
            false,
            Instant::now,
            ImmutableList.of()),
        (work, handle) -> {});
  }

  private static Windmill.WorkItem createWorkItem(
      long workToken, long cacheToken, ShardedKey shardedKey) {
    return Windmill.WorkItem.newBuilder()
        .setShardingKey(shardedKey.shardingKey())
        .setKey(shardedKey.key())
        .setWorkToken(workToken)
        .setCacheToken(cacheToken)
        .build();
  }

  @Before
  public void setUp() {
    MapTask mapTask = new MapTask();
    mapTask.setStageName("stage");
    mapTask.setSystemName("system");
    when(mockExecutor.tryReserve(any(Work.class))).thenReturn(true);
    computationState =
        new ComputationState(
            "computationId", mapTask, mockExecutor, Collections.emptyMap(), mockStateCache);
  }

  @Test
  public void testReexecuteActiveWork_workNotActive() {
    ShardedKey shardedKey = shardedKey("key", 1L);
    WorkId workId = WorkId.builder().setWorkToken(1L).setCacheToken(1L).build();

    computationState.reexecuteActiveWork(shardedKey, workId);

    verifyNoInteractions(mockExecutor);
  }

  @Test
  public void testReexecuteActiveWork_workActive() {
    ShardedKey shardedKey = shardedKey("key", 1L);
    Windmill.WorkItem workItem = createWorkItem(1L, 1L, shardedKey);
    ExecutableWork work = createWork(workItem);

    // Activate work first. This will execute it once.
    assertTrue(computationState.activateWork(work));
    verify(mockExecutor).execute(work, work.work().getSerializedWorkItemSize());

    // Now re-execute
    computationState.reexecuteActiveWork(shardedKey, work.id());
    verify(mockExecutor).forceExecute(work, work.work().getSerializedWorkItemSize());

    verifyNoMoreInteractions(mockExecutor);
  }

  @Test
  public void testTryActivateWork_executorFullDropsWork() {
    when(mockExecutor.tryReserve(any(Work.class))).thenReturn(false);
    ShardedKey shardedKey = shardedKey("key", 1L);
    Windmill.WorkItem workItem = createWorkItem(1L, 1L, shardedKey);
    ExecutableWork work = createWork(workItem);

    // Activation fails because executor is full
    assertFalse(computationState.tryActivateWork(work));
    verify(mockExecutor).tryReserve(work.work());

    // Verify it is not in active work state (no refreshable work)
    assertThat(computationState.getRefreshableWork(Instant.now().plus(Duration.standardDays(1))))
        .isEmpty();
    verifyNoMoreInteractions(mockExecutor);
  }

  @Test
  public void testTryActivateWork_subsequentWorkForSameKeyQueued() {
    when(mockExecutor.tryReserve(any(Work.class))).thenReturn(true);
    ShardedKey shardedKey = shardedKey("key", 1L);
    Windmill.WorkItem workItem1 = createWorkItem(1L, 1L, shardedKey);
    ExecutableWork work1 = createWork(workItem1);

    Windmill.WorkItem workItem2 = createWorkItem(2L, 2L, shardedKey);
    ExecutableWork work2 = createWork(workItem2);

    // First work item executes
    assertTrue(computationState.tryActivateWork(work1));
    verify(mockExecutor).tryReserve(work1.work());
    verify(mockExecutor).executeReserved(work1);

    // Second work item for same key reserves space and gets QUEUED in activeWorkState without
    // invoking executeReserved yet
    assertTrue(computationState.tryActivateWork(work2));
    verify(mockExecutor).tryReserve(work2.work());
    verifyNoMoreInteractions(mockExecutor);

    // Completing work1 triggers executeReserved on work2
    computationState.completeWorkAndScheduleNextWorkForKey(shardedKey, work1.id());
    verify(mockExecutor).executeReserved(work2);
  }

  @Test
  public void testTryActivateWork_staleOrDuplicateReleasesReservation() {
    when(mockExecutor.tryReserve(any(Work.class))).thenReturn(true);
    ShardedKey shardedKey = shardedKey("key", 1L);
    Windmill.WorkItem workItem = createWorkItem(1L, 1L, shardedKey);
    ExecutableWork work = createWork(workItem);

    assertTrue(computationState.tryActivateWork(work));
    verify(mockExecutor).tryReserve(work.work());
    verify(mockExecutor).executeReserved(work);

    // Activating the exact same work is DUPLICATE; it should cancel its reservation
    assertFalse(computationState.tryActivateWork(work));
    verify(mockExecutor, times(2)).tryReserve(work.work());
    verify(mockExecutor).cancelReserve(work.work());
  }

  @Test
  public void testTryActivateWork_newerTokenPurgesQueuedWorkAndCancelsReservation() {
    when(mockExecutor.tryReserve(any(Work.class))).thenReturn(true);
    ShardedKey shardedKey = shardedKey("key", 1L);
    // Active work: workToken = 1, cacheToken = 100
    Windmill.WorkItem workItem1 = createWorkItem(1L, 100L, shardedKey);
    ExecutableWork work1 = createWork(workItem1);

    // Queued work: workToken = 2, cacheToken = 100
    Windmill.WorkItem workItem2 = createWorkItem(2L, 100L, shardedKey);
    ExecutableWork work2 = createWork(workItem2);

    // Newer work arriving for same cacheToken with higher workToken = 3
    Windmill.WorkItem workItem3 = createWorkItem(3L, 100L, shardedKey);
    ExecutableWork work3 = createWork(workItem3);

    assertTrue(computationState.tryActivateWork(work1));
    assertTrue(computationState.tryActivateWork(work2));

    // When work3 is activated, it purges queued work2 from ActiveWorkState and cancels work2's
    // reservation
    assertTrue(computationState.tryActivateWork(work3));

    // verify that work2's reservation was cancelled
    verify(mockExecutor).cancelReserve(work2.work());
  }

  @Test
  public void testActivateWork_newerTokenPurgesReservedQueuedWorkAndCancelsReservation() {
    ShardedKey shardedKey = shardedKey("key", 1L);
    ExecutableWork work1 = createWork(createWorkItem(1L, 100L, shardedKey));
    ExecutableWork work2 = createWork(createWorkItem(2L, 100L, shardedKey));
    ExecutableWork work3 = createWork(createWorkItem(3L, 100L, shardedKey));
    assertTrue(computationState.tryActivateWork(work1));
    assertTrue(computationState.tryActivateWork(work2));

    // A newer token arriving through activateWork still releases queued work2's reservation.
    assertTrue(computationState.activateWork(work3));

    verify(mockExecutor).cancelReserve(work2.work());
  }

  @Test
  public void testFailWork_releasesReservationOfFailedQueuedWork() {
    ShardedKey shardedKey = shardedKey("key", 1L);
    ExecutableWork work1 = createWork(createWorkItem(1L, 1L, shardedKey));
    ExecutableWork work2 = createWork(createWorkItem(2L, 2L, shardedKey));
    ExecutableWork work3 = createWork(createWorkItem(3L, 3L, shardedKey));
    assertTrue(computationState.tryActivateWork(work1));
    assertTrue(computationState.tryActivateWork(work2));
    assertTrue(computationState.tryActivateWork(work3));

    // Heartbeats fail the active work1 and the queued work2.
    computationState.failWork(
        ImmutableList.of(
            WorkIdWithShardingKey.create(shardedKey.shardingKey(), work1.id()),
            WorkIdWithShardingKey.create(shardedKey.shardingKey(), work2.id())));

    // Only the queued work2 is dropped and releases its reservation.
    verify(mockExecutor).cancelReserve(work2.work());
    verify(mockExecutor, never()).cancelReserve(work1.work());
    assertThat(computationState.getActiveWorkBudget().items()).isEqualTo(2L);

    // Completing work1 schedules work3, skipping the dropped work2.
    computationState.completeWorkAndScheduleNextWorkForKey(shardedKey, work1.id());
    verify(mockExecutor).executeReserved(work3);
    verify(mockExecutor, never()).executeReserved(work2);
  }

  @Test
  public void testFailWork_unreservedQueuedWorkStaysQueued() {
    ShardedKey shardedKey = shardedKey("key", 1L);
    ExecutableWork work1 = createWork(createWorkItem(1L, 1L, shardedKey));
    ExecutableWork work2 = createWork(createWorkItem(2L, 2L, shardedKey));
    assertTrue(computationState.activateWork(work1));
    assertTrue(computationState.activateWork(work2));

    computationState.failWork(
        ImmutableList.of(WorkIdWithShardingKey.create(shardedKey.shardingKey(), work2.id())));

    // Without a reservation, failed work2 still runs (and fails) once work1 completes.
    computationState.completeWorkAndScheduleNextWorkForKey(shardedKey, work1.id());
    verify(mockExecutor).forceExecute(work2, work2.work().getSerializedWorkItemSize());
    verify(mockExecutor, never()).cancelReserve(any());
  }

  @Test
  public void testTryActivateWork_shutdownReleasesReservation() throws Exception {
    BoundedQueueExecutor realExecutor =
        new BoundedQueueExecutor(
            1,
            60,
            TimeUnit.SECONDS,
            2,
            1000L,
            /* hardItemLimitFactor= */ 2,
            /* hardByteLimitFactor= */ 2,
            new ThreadFactoryBuilder().setDaemon(true).build(),
            /* useFairMonitor= */ false,
            /* multiKeyBundleEnabled= */ false);
    realExecutor.shutdown();

    MapTask mapTask = new MapTask();
    mapTask.setStageName("stage");
    mapTask.setSystemName("system");
    ComputationState state =
        new ComputationState(
            "computationId", mapTask, realExecutor, Collections.emptyMap(), mockStateCache);
    ExecutableWork work = createWork(createWorkItem(1L, 1L, shardedKey("key", 1L)));

    assertThrows(RejectedExecutionException.class, () -> state.tryActivateWork(work));
    assertThat(realExecutor.elementsOutstanding()).isEqualTo(0);
    assertThat(realExecutor.bytesOutstanding()).isEqualTo(0L);
  }
}
