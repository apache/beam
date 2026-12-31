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
package org.apache.beam.runners.dataflow.worker;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.services.dataflow.model.MapTask;
import com.google.api.services.dataflow.model.ParallelInstruction;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.beam.runners.dataflow.options.DataflowWorkerHarnessOptions;
import org.apache.beam.runners.dataflow.worker.streaming.ComputationState;
import org.apache.beam.runners.dataflow.worker.streaming.ExecutableWork;
import org.apache.beam.runners.dataflow.worker.streaming.RefreshableWork;
import org.apache.beam.runners.dataflow.worker.streaming.Watermarks;
import org.apache.beam.runners.dataflow.worker.streaming.Work;
import org.apache.beam.runners.dataflow.worker.streaming.config.StreamingGlobalConfigHandleImpl;
import org.apache.beam.runners.dataflow.worker.streaming.harness.StreamingCounters;
import org.apache.beam.runners.dataflow.worker.streaming.harness.StreamingWorkerHarness;
import org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor;
import org.apache.beam.runners.dataflow.worker.util.MemoryMonitor;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillServerStub;
import org.apache.beam.runners.dataflow.worker.windmill.client.commits.CompleteCommit;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.GetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.stubs.WindmillChannels;
import org.apache.beam.runners.dataflow.worker.windmill.testing.FakeWindmillStubFactory;
import org.apache.beam.runners.dataflow.worker.windmill.testing.FakeWindmillStubFactoryFactory;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudget;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetDistributor;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetRefresher;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetSpender;
import org.apache.beam.runners.dataflow.worker.windmill.work.refresh.HeartbeatSender;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.testing.GrpcCleanupRule;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * End-to-end verification tests for GetWork budget replenishment against active and queued work in
 * {@link StreamingDataflowWorker}.
 */
@RunWith(JUnit4.class)
public class StreamingDataflowWorkerBudgetTest {
  // Disables the Windmill health check timer, whose non-daemon thread would outlive the test.
  private static final int NO_HEALTH_CHECKS = -1;

  @Rule public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();

  /** Single-stream harness that records every budget the worker's distributor assigns to it. */
  private static class FakeStreamingWorkerHarness
      implements StreamingWorkerHarness, GetWorkBudgetSpender {
    private final List<GetWorkBudget> budgets = Collections.synchronizedList(new ArrayList<>());
    private final GetWorkBudgetDistributor distributor;
    private final GetWorkBudget totalGetWorkBudget;

    FakeStreamingWorkerHarness(GetWorkBudget totalGetWorkBudget, StreamingDataflowWorker worker) {
      this.totalGetWorkBudget = totalGetWorkBudget;
      this.distributor = worker.createActiveWorkAwareBudgetDistributor();
    }

    @Override
    public void start() {}

    @Override
    public void shutdown() {}

    @Override
    public void refreshBudget() {
      distributor.distributeBudget(ImmutableList.of(this), totalGetWorkBudget);
    }

    @Override
    public void setBudget(long items, long bytes) {
      budgets.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());
    }
  }

  private StreamingDataflowWorker createTestWorker(int targetBundles, long targetBytes) {
    return createTestWorker(targetBundles, targetBytes, /* memoryMonitor= */ null);
  }

  private StreamingDataflowWorker createTestWorker(
      int targetBundles, long targetBytes, @Nullable MemoryMonitor memoryMonitor) {
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.fromArgs(
                "--experiments=enable_streaming_engine,streaming_engine_getwork_budgeting",
                "--maxBundlesFromWindmillOutstanding=" + targetBundles,
                "--maxBytesFromWindmillOutstanding=" + targetBytes,
                "--numberOfWorkerHarnessThreads=1")
            .as(DataflowWorkerHarnessOptions.class);
    options.setAppName("StreamingDataflowWorkerBudgetTest");
    options.setJobId("test_job");
    options.setProject("test_project");
    options.setWorkerId("test_worker");
    options.setStreaming(true);
    options.setEnableStreamingEngine(true);
    options.setIsWindmillServiceDirectPathEnabled(true);
    options.setWindmillServiceStreamingRpcHealthCheckPeriodMs(NO_HEALTH_CHECKS);

    MapTask mapTask =
        new MapTask()
            .setStageName("computation_1")
            .setSystemName("system_1")
            .setInstructions(ImmutableList.<ParallelInstruction>of());

    StreamingGlobalConfigHandleImpl globalConfigHandle = new StreamingGlobalConfigHandleImpl();

    return StreamingDataflowWorker.forTesting(
        ImmutableMap.of(),
        mock(WindmillServerStub.class),
        ImmutableList.of(mapTask),
        IntrinsicMapTaskExecutorFactory.defaultFactory(),
        mock(WorkUnitClient.class),
        options,
        /* publishCounters= */ false,
        mock(HotKeyLogger.class),
        Instant::now,
        name -> Executors.newSingleThreadScheduledExecutor(),
        globalConfigHandle,
        /* localRetryTimeoutMs= */ 1000,
        StreamingCounters.create(),
        new FakeWindmillStubFactoryFactory(
            new FakeWindmillStubFactory(
                () ->
                    grpcCleanup.register(
                        WindmillChannels.inProcessChannel(
                            "StreamingDataflowWorkerBudgetTestChannel")))),
        memoryMonitor != null ? memoryMonitor : MemoryMonitor.fromOptions(options));
  }

  private static ExecutableWork createBlockingWork(
      long token, CountDownLatch latch, ComputationState computationState) {
    return ExecutableWork.create(
        createWork("key_" + token, token, token),
        (w, handle) -> {
          try {
            latch.await(30, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            computationState.completeWorkAndScheduleNextWorkForKey(w.getShardedKey(), w.id());
          }
        });
  }

  private static Work createWork(String key, long shardingKey, long workToken) {
    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8(key))
            .setWorkToken(workToken)
            .setShardingKey(shardingKey)
            .setCacheToken(shardingKey)
            .build();
    return Work.create(
        workItem,
        (long) workItem.getSerializedSize(),
        Watermarks.builder().setInputDataWatermark(Instant.EPOCH).build(),
        Work.createProcessingContext(
            "computation_1", mock(GetDataClient.class), ignored -> {}, mock(HeartbeatSender.class)),
        /* drainMode= */ false,
        Instant::now,
        ImmutableList.of());
  }

  private static long totalBytes(List<ExecutableWork> works) {
    return works.stream().mapToLong(work -> work.work().getSerializedWorkItemSize()).sum();
  }

  /**
   * Waits until exactly {@code remaining} is outstanding in the executor. Bytes are read without
   * the executor lock and drop after elements, so both counters are checked.
   */
  private static void awaitOutstanding(
      BoundedQueueExecutor executor, List<ExecutableWork> remaining) throws InterruptedException {
    int expectedElements = remaining.size();
    long expectedBytes = totalBytes(remaining);
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (executor.elementsOutstanding() != expectedElements
        || executor.bytesOutstanding() != expectedBytes) {
      if (System.nanoTime() - deadlineNanos > 0) {
        fail(
            String.format(
                "Timed out waiting for %d elements and %d bytes outstanding, found %d and %d.",
                expectedElements,
                expectedBytes,
                executor.elementsOutstanding(),
                executor.bytesOutstanding()));
      }
      Thread.sleep(5);
    }
  }

  @Test
  public void testUnifiedBudgetReplenishment_endToEndLifecycle() throws Exception {
    // Target = 10 items, refill threshold = 5 items, hard max = 20 items.
    StreamingDataflowWorker worker = createTestWorker(10, 100_000L);
    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();

    assertThat(executor.targetElementsOutstanding()).isEqualTo(10);
    assertThat(executor.hardMaxElementsOutstanding()).isEqualTo(20);

    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();

    FakeStreamingWorkerHarness fakeHarness =
        new FakeStreamingWorkerHarness(
            GetWorkBudget.builder().setItems(10).setBytes(100_000L).build(), worker);
    worker.setStreamingWorkerHarnessForTesting(fakeHarness);

    List<CountDownLatch> itemLatches = new ArrayList<>();
    List<ExecutableWork> admittedWorkItems = new ArrayList<>();
    try {
      // Simulate 20 items arriving from Windmill, up to hardMax = 20.
      for (int i = 0; i < 20; i++) {
        CountDownLatch latch = new CountDownLatch(1);
        itemLatches.add(latch);
        ExecutableWork work = createBlockingWork(i + 1L, latch, computationState);
        admittedWorkItems.add(work);
        boolean admitted = computationState.tryActivateWork(work);
        assertThat(admitted).isTrue();
      }

      // Verify all 20 items are in the executor (1 active thread + 19 queued = 20 outstanding).
      // The load is at or above the refill threshold (5), so a refresh clamps the stream.
      assertThat(executor.elementsOutstanding()).isEqualTo(20);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // 21st item arrives when queue is at hardMax (20) -> must be dropped without blocking!
      ExecutableWork droppedWork = createBlockingWork(21L, new CountDownLatch(1), computationState);
      boolean admittedAtHardMax = computationState.tryActivateWork(droppedWork);

      // 1. Must be rejected (dropped).
      assertThat(admittedAtHardMax).isFalse();
      // 2. Must NOT be present in ActiveWorkState (will not be heartbeated).
      assertThat(computationState.getRefreshableWork(Instant.now().plus(Duration.millis(100000))))
          .doesNotContain(droppedWork.work());
      // 3. Must NOT change the load, so the stream stays clamped.
      assertThat(executor.elementsOutstanding()).isEqualTo(20);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // Now drain items from 20 down to 5 (releasing 15 items).
      // At a load of 5 (not strictly < refill threshold 5), the stream stays clamped.
      for (int i = 0; i < 15; i++) {
        itemLatches.get(i).countDown();
      }
      awaitOutstanding(executor, admittedWorkItems.subList(15, 20));
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // Release the 16th item -> the load drops from 5 to 4 (strictly below refill threshold 5),
      // so the stream gets (target - activeAndQueued) = (10 - 4) = 6 items and the unused bytes.
      itemLatches.get(15).countDown();
      List<ExecutableWork> remainingWork = admittedWorkItems.subList(16, 20);
      awaitOutstanding(executor, remainingWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets))
          .isEqualTo(
              GetWorkBudget.builder()
                  .setItems(6)
                  .setBytes(100_000L - totalBytes(remainingWork))
                  .build());

      // Releasing another item (load 3) raises the budget to (10 - 3) = 7 items. The stream only
      // requests the part that is not already in flight (see GrpcDirectGetWorkStreamTest).
      itemLatches.get(16).countDown();
      remainingWork = admittedWorkItems.subList(17, 20);
      awaitOutstanding(executor, remainingWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets))
          .isEqualTo(
              GetWorkBudget.builder()
                  .setItems(7)
                  .setBytes(100_000L - totalBytes(remainingWork))
                  .build());
    } finally {
      itemLatches.forEach(CountDownLatch::countDown);
    }
  }

  @Test
  public void testUnifiedBudgetReplenishment_burstOverloadAndRecoveryRefill() throws Exception {
    // Target = 20 items, refill threshold = 10 items, hard max = 40 items.
    StreamingDataflowWorker worker = createTestWorker(20, 500_000L);
    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();

    assertThat(executor.targetElementsOutstanding()).isEqualTo(20);
    assertThat(executor.hardMaxElementsOutstanding()).isEqualTo(40);

    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();

    FakeStreamingWorkerHarness fakeHarness =
        new FakeStreamingWorkerHarness(
            GetWorkBudget.builder().setItems(20).setBytes(500_000L).build(), worker);
    worker.setStreamingWorkerHarnessForTesting(fakeHarness);

    // Outstanding work in executor order, with the latch that releases each item.
    List<ExecutableWork> activeWork = new ArrayList<>();
    List<CountDownLatch> activeLatches = new ArrayList<>();
    long nextToken = 1L;
    try {
      // Phase 1: Deliver initial 20 items; the load is at target, so the stream is clamped.
      for (int i = 0; i < 20; i++) {
        CountDownLatch latch = new CountDownLatch(1);
        ExecutableWork work = createBlockingWork(nextToken++, latch, computationState);
        assertThat(computationState.tryActivateWork(work)).isTrue();
        activeWork.add(work);
        activeLatches.add(latch);
      }
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // Drain 10 items (20 -> 10, at threshold 10) -> still clamped.
      for (int i = 0; i < 10; i++) {
        activeWork.remove(0);
        activeLatches.remove(0).countDown();
      }
      awaitOutstanding(executor, activeWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // Drain 11th item (10 -> 9, strictly below threshold 10) -> refill #1 of (20 - 9) = 11 items.
      activeWork.remove(0);
      activeLatches.remove(0).countDown();
      awaitOutstanding(executor, activeWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets))
          .isEqualTo(
              GetWorkBudget.builder()
                  .setItems(11)
                  .setBytes(500_000L - totalBytes(activeWork))
                  .build());

      // Drain 3 more items (9 -> 6) -> the budget grows to (20 - 6) = 14 items. The stream only
      // requests the part that is not already in flight.
      for (int i = 0; i < 3; i++) {
        activeWork.remove(0);
        activeLatches.remove(0).countDown();
      }
      awaitOutstanding(executor, activeWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets))
          .isEqualTo(
              GetWorkBudget.builder()
                  .setItems(14)
                  .setBytes(500_000L - totalBytes(activeWork))
                  .build());

      // Phase 2: Burst of 34 items (in-flight refills + retry/skew) fills queue up to hardMax = 40.
      for (int i = 0; i < 34; i++) {
        CountDownLatch latch = new CountDownLatch(1);
        ExecutableWork work = createBlockingWork(nextToken++, latch, computationState);
        assertThat(computationState.tryActivateWork(work)).isTrue();
        activeWork.add(work);
        activeLatches.add(latch);
      }
      assertThat(executor.elementsOutstanding()).isEqualTo(40);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // Phase 3: Overload items at hardMax = 40 are rejected and excluded from heartbeats.
      List<ExecutableWork> droppedWorks = new ArrayList<>();
      for (int i = 0; i < 8; i++) {
        ExecutableWork droppedWork =
            createBlockingWork(1000L + i, new CountDownLatch(1), computationState);
        assertThat(computationState.tryActivateWork(droppedWork)).isFalse();
        droppedWorks.add(droppedWork);
      }
      ImmutableList<RefreshableWork> refreshable =
          computationState.getRefreshableWork(Instant.now().plus(Duration.millis(100000)));
      assertThat(refreshable).hasSize(40);
      for (ExecutableWork dropped : droppedWorks) {
        assertThat(refreshable).doesNotContain(dropped.work());
      }
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      // Phase 4: Drain from hardMax (40) to threshold (10) -> clamped; drop to 9 -> refill #2.
      for (int i = 0; i < 30; i++) {
        activeWork.remove(0);
        activeLatches.remove(0).countDown();
      }
      awaitOutstanding(executor, activeWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

      activeWork.remove(0);
      activeLatches.remove(0).countDown();
      awaitOutstanding(executor, activeWork);
      worker.refreshGetWorkBudget();
      assertThat(Iterables.getLast(fakeHarness.budgets))
          .isEqualTo(
              GetWorkBudget.builder()
                  .setItems(11)
                  .setBytes(500_000L - totalBytes(activeWork))
                  .build());

      while (!activeLatches.isEmpty()) {
        activeWork.remove(0);
        activeLatches.remove(0).countDown();
      }
      awaitOutstanding(executor, ImmutableList.of());
    } finally {
      activeLatches.forEach(CountDownLatch::countDown);
    }
  }

  @Test
  public void testDefaultBudgetSizing_usesTenPercentHeapAndHardMaxOffsets() {
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.fromArgs(
                "--experiments=enable_streaming_engine,streaming_engine_getwork_budgeting",
                "--numberOfWorkerHarnessThreads=4")
            .as(DataflowWorkerHarnessOptions.class);
    options.setAppName("StreamingDataflowWorkerBudgetTest");
    options.setJobId("test_job");
    options.setProject("test_project");
    options.setWorkerId("test_worker");
    options.setStreaming(true);
    options.setEnableStreamingEngine(true);
    options.setIsWindmillServiceDirectPathEnabled(true);
    options.setWindmillServiceStreamingRpcHealthCheckPeriodMs(NO_HEALTH_CHECKS);

    StreamingDataflowWorker worker =
        StreamingDataflowWorker.forTesting(
            ImmutableMap.of(),
            mock(WindmillServerStub.class),
            ImmutableList.of(),
            IntrinsicMapTaskExecutorFactory.defaultFactory(),
            mock(WorkUnitClient.class),
            options,
            /* publishCounters= */ false,
            mock(HotKeyLogger.class),
            Instant::now,
            name -> Executors.newSingleThreadScheduledExecutor(),
            new StreamingGlobalConfigHandleImpl(),
            /* localRetryTimeoutMs= */ 1000,
            StreamingCounters.create(),
            new FakeWindmillStubFactoryFactory(
                new FakeWindmillStubFactory(
                    () ->
                        grpcCleanup.register(
                            WindmillChannels.inProcessChannel(
                                "StreamingDataflowWorkerDefaultSizingChannel")))),
            mock(MemoryMonitor.class));

    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();
    int expectedTargetElements = 4 + 100;
    long expectedTargetBytes =
        Math.max(64L << 20, Math.min(Runtime.getRuntime().maxMemory() / 10, 2L << 30));

    assertThat(executor.targetElementsOutstanding()).isEqualTo(expectedTargetElements);
    assertThat(executor.hardMaxElementsOutstanding()).isEqualTo(expectedTargetElements * 2);
    assertThat(executor.targetBytesOutstanding()).isEqualTo(expectedTargetBytes);
    assertThat(executor.hardMaxBytesOutstanding()).isEqualTo(expectedTargetBytes * 2);

    // Never below one 64 MiB GetWork fetch; otherwise 10% of the heap, up to 2 GiB.
    assertThat(StreamingDataflowWorker.chooseMaxBytesOutstanding(options, 100L << 20))
        .isEqualTo(64L << 20);
    assertThat(StreamingDataflowWorker.chooseMaxBytesOutstanding(options, 10L << 30))
        .isEqualTo(1L << 30);
    assertThat(StreamingDataflowWorker.chooseMaxBytesOutstanding(options, 100L << 30))
        .isEqualTo(2L << 30);
    // Budget refreshes replace the per-response auto-extension.
    assertThat(
            StreamingDataflowWorker.createGrpcwindmillStreamFactoryBuilder(options, 1)
                .build()
                .autoExtendDirectGetWorkBudgetOnReceive())
        .isFalse();
    // The DirectPath total budget tracks the executor's current targets, including resizes.
    assertThat(StreamingDataflowWorker.totalDirectPathGetWorkBudget(options, executor))
        .isEqualTo(
            GetWorkBudget.builder()
                .setItems(expectedTargetElements)
                .setBytes(expectedTargetBytes)
                .build());
    executor.setMaximumPoolSize(4, expectedTargetElements + 10);
    assertThat(StreamingDataflowWorker.totalDirectPathGetWorkBudget(options, executor).items())
        .isEqualTo(expectedTargetElements + 10);
  }

  @Test
  public void testHardMaxBytes_saturatesOnLargeOverride() {
    StreamingDataflowWorker worker = createTestWorker(10, Long.MAX_VALUE);
    assertThat(worker.getWorkUnitExecutor().hardMaxBytesOutstanding()).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  public void testMemoryMonitor_gcThrashingUsesResizedTargetElements() {
    MemoryMonitor mockMemoryMonitor = mock(MemoryMonitor.class);
    when(mockMemoryMonitor.isThrashing()).thenReturn(true);
    StreamingDataflowWorker worker = createTestWorker(10, 100_000L, mockMemoryMonitor);

    // Upscale target elements from 10 to 40 (threshold rises from 5 to 20).
    worker.getWorkUnitExecutor().setMaximumPoolSize(4, 40);

    GetWorkBudget thrashingBudget = worker.activeAndQueuedGetWorkBudget();
    assertThat(thrashingBudget.items()).isEqualTo(40L);
    assertThat(thrashingBudget.bytes()).isEqualTo(100_000L);

    List<GetWorkBudget> assigned = new ArrayList<>();
    GetWorkBudgetSpender spender =
        (items, bytes) ->
            assigned.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());
    worker
        .createActiveWorkAwareBudgetDistributor()
        .distributeBudget(
            ImmutableList.of(spender),
            GetWorkBudget.builder().setItems(40).setBytes(100_000L).build());
    assertThat(assigned).containsExactly(GetWorkBudget.noBudget());
  }

  @Test
  public void testExperimentDisabled_preservesLegacySizingAndSkipsBudgetRefresh() {
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.fromArgs(
                "--experiments=enable_streaming_engine", "--numberOfWorkerHarnessThreads=4")
            .as(DataflowWorkerHarnessOptions.class);
    options.setAppName("StreamingDataflowWorkerBudgetTest");
    options.setJobId("test_job");
    options.setProject("test_project");
    options.setWorkerId("test_worker");
    options.setStreaming(true);
    options.setEnableStreamingEngine(true);
    options.setIsWindmillServiceDirectPathEnabled(true);
    options.setWindmillServiceStreamingRpcHealthCheckPeriodMs(NO_HEALTH_CHECKS);

    StreamingDataflowWorker worker =
        StreamingDataflowWorker.forTesting(
            ImmutableMap.of(),
            mock(WindmillServerStub.class),
            ImmutableList.of(),
            IntrinsicMapTaskExecutorFactory.defaultFactory(),
            mock(WorkUnitClient.class),
            options,
            /* publishCounters= */ false,
            mock(HotKeyLogger.class),
            Instant::now,
            name -> Executors.newSingleThreadScheduledExecutor(),
            new StreamingGlobalConfigHandleImpl(),
            /* localRetryTimeoutMs= */ 1000,
            StreamingCounters.create(),
            new FakeWindmillStubFactoryFactory(
                new FakeWindmillStubFactory(
                    () ->
                        grpcCleanup.register(
                            WindmillChannels.inProcessChannel(
                                "StreamingDataflowWorkerLegacySizingChannel")))),
            mock(MemoryMonitor.class));

    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();
    int expectedTargetElements = 4 + 100;
    long expectedTargetBytes = Runtime.getRuntime().maxMemory() / 2;

    assertThat(executor.targetElementsOutstanding()).isEqualTo(expectedTargetElements);
    assertThat(executor.hardMaxElementsOutstanding()).isEqualTo(expectedTargetElements);
    assertThat(executor.targetBytesOutstanding()).isEqualTo(expectedTargetBytes);
    assertThat(executor.hardMaxBytesOutstanding()).isEqualTo(expectedTargetBytes);

    FakeStreamingWorkerHarness fakeHarness =
        new FakeStreamingWorkerHarness(
            GetWorkBudget.builder().setItems(10).setBytes(100_000L).build(), worker);
    worker.setStreamingWorkerHarnessForTesting(fakeHarness);
    worker.refreshGetWorkBudget();
    assertThat(fakeHarness.budgets).isEmpty();
    assertThat(worker.getWorkBudgetRefresher()).isNull();
    assertThat(StreamingDataflowWorker.chooseMaxBytesOutstanding(options, 1000L)).isEqualTo(500L);
    // Without budgeting, DirectPath keeps the fixed legacy total budget even after a resize.
    executor.setMaximumPoolSize(4, expectedTargetElements + 10);
    assertThat(StreamingDataflowWorker.totalDirectPathGetWorkBudget(options, executor))
        .isEqualTo(
            GetWorkBudget.builder().setItems(expectedTargetElements).setBytes(120L << 20).build());
    assertThat(
            StreamingDataflowWorker.createGrpcwindmillStreamFactoryBuilder(options, 1)
                .build()
                .autoExtendDirectGetWorkBudgetOnReceive())
        .isTrue();
  }

  @Test
  public void testCloudPath_withExperimentEnabled_preservesLegacySizingAndSkipsBudgetRefresh() {
    DataflowWorkerHarnessOptions options =
        PipelineOptionsFactory.fromArgs(
                "--experiments=enable_streaming_engine,streaming_engine_getwork_budgeting",
                "--numberOfWorkerHarnessThreads=4")
            .as(DataflowWorkerHarnessOptions.class);
    options.setAppName("StreamingDataflowWorkerBudgetTest");
    options.setJobId("test_job");
    options.setProject("test_project");
    options.setWorkerId("test_worker");
    options.setStreaming(true);
    options.setEnableStreamingEngine(true);
    options.setIsWindmillServiceDirectPathEnabled(false);
    options.setWindmillServiceStreamingRpcHealthCheckPeriodMs(NO_HEALTH_CHECKS);

    StreamingDataflowWorker worker =
        StreamingDataflowWorker.forTesting(
            ImmutableMap.of(),
            mock(WindmillServerStub.class),
            ImmutableList.of(),
            IntrinsicMapTaskExecutorFactory.defaultFactory(),
            mock(WorkUnitClient.class),
            options,
            /* publishCounters= */ false,
            mock(HotKeyLogger.class),
            Instant::now,
            name -> Executors.newSingleThreadScheduledExecutor(),
            new StreamingGlobalConfigHandleImpl(),
            /* localRetryTimeoutMs= */ 1000,
            StreamingCounters.create(),
            new FakeWindmillStubFactoryFactory(
                new FakeWindmillStubFactory(
                    () ->
                        grpcCleanup.register(
                            WindmillChannels.inProcessChannel(
                                "StreamingDataflowWorkerCloudPathSizingChannel")))),
            mock(MemoryMonitor.class));

    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();
    int expectedTargetElements = 4 + 100;
    long expectedTargetBytes = Runtime.getRuntime().maxMemory() / 2;

    assertThat(executor.targetElementsOutstanding()).isEqualTo(expectedTargetElements);
    assertThat(executor.hardMaxElementsOutstanding()).isEqualTo(expectedTargetElements);
    assertThat(executor.targetBytesOutstanding()).isEqualTo(expectedTargetBytes);
    assertThat(executor.hardMaxBytesOutstanding()).isEqualTo(expectedTargetBytes);

    FakeStreamingWorkerHarness fakeHarness =
        new FakeStreamingWorkerHarness(
            GetWorkBudget.builder().setItems(10).setBytes(100_000L).build(), worker);
    worker.setStreamingWorkerHarnessForTesting(fakeHarness);
    worker.refreshGetWorkBudget();
    assertThat(fakeHarness.budgets).isEmpty();
    assertThat(worker.getWorkBudgetRefresher()).isNull();
    assertThat(StreamingDataflowWorker.chooseMaxBytesOutstanding(options, 1000L)).isEqualTo(500L);
    assertThat(
            StreamingDataflowWorker.createGrpcwindmillStreamFactoryBuilder(options, 1)
                .build()
                .autoExtendDirectGetWorkBudgetOnReceive())
        .isTrue();
  }

  @Test
  public void testLoad_excludesWorkAwaitingCommit() throws Exception {
    StreamingDataflowWorker worker = createTestWorker(2, 100_000L);
    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();
    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();

    // Activate 2 items whose work callbacks finish immediately WITHOUT completing ActiveWorkState,
    // simulating work waiting on async CommitWorkStream responses after executor slots drained.
    for (int i = 1; i <= 2; i++) {
      Work work = createWork("commit_key_" + i, i, i);
      assertThat(computationState.tryActivateWork(ExecutableWork.create(work, (w, handle) -> {})))
          .isTrue();
    }

    awaitOutstanding(executor, ImmutableList.of());
    // Both items remain active awaiting their commits, but they no longer count as load.
    assertThat(computationState.getActiveWorkBudget().items()).isEqualTo(2);
    assertThat(worker.activeAndQueuedGetWorkBudget()).isEqualTo(GetWorkBudget.noBudget());

    // So the full budget is offered again before either commit completes.
    List<GetWorkBudget> assigned = new ArrayList<>();
    GetWorkBudgetSpender spender =
        (items, bytes) ->
            assigned.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());
    GetWorkBudget totalBudget = GetWorkBudget.builder().setItems(2).setBytes(100_000L).build();
    worker
        .createActiveWorkAwareBudgetDistributor()
        .distributeBudget(ImmutableList.of(spender), totalBudget);
    assertThat(assigned).containsExactly(totalBudget);
  }

  @Test
  public void testLoad_includesWorkQueuedBehindKey() throws Exception {
    StreamingDataflowWorker worker = createTestWorker(10, 100_000L);
    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();
    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();

    // The first item blocks in the executor; the second, for the same key, waits behind it.
    CountDownLatch releaseFirst = new CountDownLatch(1);
    Work first = createWork("queued_key", 1, 1);
    Work second = createWork("queued_key", 1, 2);
    assertThat(
            computationState.tryActivateWork(
                ExecutableWork.create(
                    first,
                    (w, handle) -> {
                      try {
                        releaseFirst.await(30, TimeUnit.SECONDS);
                      } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                      } finally {
                        computationState.completeWorkAndScheduleNextWorkForKey(
                            w.getShardedKey(), w.id());
                      }
                    })))
        .isTrue();
    assertThat(
            computationState.tryActivateWork(
                ExecutableWork.create(
                    second,
                    (w, handle) ->
                        computationState.completeWorkAndScheduleNextWorkForKey(
                            w.getShardedKey(), w.id()))))
        .isTrue();

    try {
      assertThat(worker.activeAndQueuedGetWorkBudget())
          .isEqualTo(
              GetWorkBudget.builder()
                  .setItems(2)
                  .setBytes(first.getSerializedWorkItemSize() + second.getSerializedWorkItemSize())
                  .build());
    } finally {
      releaseFirst.countDown();
    }
    awaitOutstanding(executor, ImmutableList.of());
    assertThat(worker.activeAndQueuedGetWorkBudget()).isEqualTo(GetWorkBudget.noBudget());
  }

  @Test
  public void testBudgetRefresh_requestedWhenExecutorDrains_notWhenCommitCompletes()
      throws Exception {
    StreamingDataflowWorker worker = createTestWorker(2, 100_000L);
    BoundedQueueExecutor executor = worker.getWorkUnitExecutor();
    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();
    GetWorkBudgetRefresher refresher = worker.getWorkBudgetRefresher();
    assertThat(refresher).isNotNull();
    refresher.start();
    try {
      // The work finishes processing, but its commit has not completed yet.
      Work work = createWork("drain_key", 1, 1);
      assertThat(computationState.tryActivateWork(ExecutableWork.create(work, (w, handle) -> {})))
          .isTrue();

      // Releasing the executor slot requests a refresh without waiting for the commit.
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (refresher.refreshRequests() == 0 && System.nanoTime() - deadlineNanos < 0) {
        Thread.sleep(5);
      }
      assertThat(refresher.refreshRequests()).isEqualTo(1);
      assertThat(executor.elementsOutstanding()).isEqualTo(0);
      assertThat(computationState.getActiveWorkBudget().items()).isEqualTo(1);

      // Completing the commit frees no executor capacity, so it requests no refresh.
      worker.onCompleteCommit(
          CompleteCommit.create(
              "computation_1",
              work.getShardedKey(),
              work.id(),
              Windmill.CommitStatus.OK,
              /* retryableFailure= */ false));
      assertThat(computationState.getActiveWorkBudget().items()).isEqualTo(0);
      assertThat(refresher.refreshRequests()).isEqualTo(1);
    } finally {
      refresher.stop();
    }
  }

  @Test
  public void testMemoryMonitor_gcThrashingSuppressesBudgetRefillAndRefillsAfterClear()
      throws Exception {
    MemoryMonitor mockMemoryMonitor = mock(MemoryMonitor.class);
    when(mockMemoryMonitor.isThrashing()).thenReturn(false);
    StreamingDataflowWorker worker = createTestWorker(10, 100_000L, mockMemoryMonitor);

    GetWorkBudget totalBudget = GetWorkBudget.builder().setItems(10).setBytes(100_000L).build();
    FakeStreamingWorkerHarness fakeHarness = new FakeStreamingWorkerHarness(totalBudget, worker);
    worker.setStreamingWorkerHarnessForTesting(fakeHarness);

    // Initial state: no GC thrashing, worker is empty.
    GetWorkBudget initialBudget = worker.activeAndQueuedGetWorkBudget();
    assertThat(initialBudget.items()).isEqualTo(0);
    assertThat(initialBudget.bytes()).isEqualTo(0);

    // Refreshing budget grants the full target budget.
    worker.refreshGetWorkBudget();
    assertThat(fakeHarness.budgets).containsExactly(totalBudget);

    // Trigger GC thrashing.
    when(mockMemoryMonitor.isThrashing()).thenReturn(true);

    // activeAndQueuedGetWorkBudget should now report the 100% target capacity ceiling.
    GetWorkBudget thrashingBudget = worker.activeAndQueuedGetWorkBudget();
    assertThat(thrashingBudget.items()).isEqualTo(10L);
    assertThat(thrashingBudget.bytes()).isEqualTo(100_000L);

    // Refreshing budget while thrashing clamps the stream to no budget.
    worker.refreshGetWorkBudget();
    assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(GetWorkBudget.noBudget());

    // Clear GC thrashing: the next refresh grants the full target budget again.
    when(mockMemoryMonitor.isThrashing()).thenReturn(false);
    worker.refreshGetWorkBudget();
    assertThat(Iterables.getLast(fakeHarness.budgets)).isEqualTo(totalBudget);
  }

  @Test
  public void testActiveWorkAwareDistributor_clampsToZeroAtHalfAndSplitsRemainingEvenly()
      throws Exception {
    StreamingDataflowWorker worker = createTestWorker(10, 100_000L);
    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();
    GetWorkBudgetDistributor distributor = worker.createActiveWorkAwareBudgetDistributor();
    GetWorkBudget totalBudget = GetWorkBudget.builder().setItems(10).setBytes(100_000L).build();

    List<GetWorkBudget> streamABudgets = new ArrayList<>();
    List<GetWorkBudget> streamBBudgets = new ArrayList<>();
    GetWorkBudgetSpender streamA =
        (items, bytes) ->
            streamABudgets.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());
    GetWorkBudgetSpender streamB =
        (items, bytes) ->
            streamBBudgets.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());

    List<CountDownLatch> latches = new ArrayList<>();
    List<ExecutableWork> works = new ArrayList<>();
    try {
      // Activate 5 items (== 50% threshold): both streams clamped to (0, 0).
      for (int i = 0; i < 5; i++) {
        CountDownLatch latch = new CountDownLatch(1);
        latches.add(latch);
        ExecutableWork work = createBlockingWork(i + 1L, latch, computationState);
        works.add(work);
        assertThat(computationState.tryActivateWork(work)).isTrue();
      }
      distributor.distributeBudget(ImmutableList.of(streamA, streamB), totalBudget);
      assertThat(Iterables.getLast(streamABudgets)).isEqualTo(GetWorkBudget.noBudget());
      assertThat(Iterables.getLast(streamBBudgets)).isEqualTo(GetWorkBudget.noBudget());

      // Release 2 items (active = 3 < 5): remaining 7 items split evenly -> ceil(7 / 2) = 4 each.
      latches.get(0).countDown();
      latches.get(1).countDown();
      List<ExecutableWork> remainingWork = works.subList(2, 5);
      awaitOutstanding(worker.getWorkUnitExecutor(), remainingWork);
      long remainingBytes = totalBudget.bytes() - totalBytes(remainingWork);
      long expectedPerStreamBytes = (remainingBytes + 1) / 2;

      distributor.distributeBudget(ImmutableList.of(streamA, streamB), totalBudget);
      GetWorkBudget expected =
          GetWorkBudget.builder().setItems(4).setBytes(expectedPerStreamBytes).build();
      assertThat(Iterables.getLast(streamABudgets)).isEqualTo(expected);
      assertThat(Iterables.getLast(streamBBudgets)).isEqualTo(expected);
    } finally {
      for (CountDownLatch latch : latches) {
        latch.countDown();
      }
    }
  }

  @Test
  public void testActiveWorkAwareDistributor_clampsOnBytesAloneAndSplitsAfterBytesDrain()
      throws Exception {
    // Items with single-digit tokens have equal sizes. With a byte target of 8 items, 4 items reach
    // half the byte target while staying below half the item target (5).
    long itemBytes = createWork("key_1", 1, 1).getSerializedWorkItemSize();
    StreamingDataflowWorker worker = createTestWorker(10, 8 * itemBytes);
    ComputationState computationState =
        worker.getComputationStateCache().get("computation_1").get();
    GetWorkBudgetDistributor distributor = worker.createActiveWorkAwareBudgetDistributor();
    GetWorkBudget totalBudget =
        GetWorkBudget.builder().setItems(10).setBytes(8 * itemBytes).build();

    List<GetWorkBudget> streamABudgets = new ArrayList<>();
    List<GetWorkBudget> streamBBudgets = new ArrayList<>();
    GetWorkBudgetSpender streamA =
        (items, bytes) ->
            streamABudgets.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());
    GetWorkBudgetSpender streamB =
        (items, bytes) ->
            streamBBudgets.add(GetWorkBudget.builder().setItems(items).setBytes(bytes).build());

    List<CountDownLatch> latches = new ArrayList<>();
    List<ExecutableWork> works = new ArrayList<>();
    try {
      for (int i = 0; i < 4; i++) {
        CountDownLatch latch = new CountDownLatch(1);
        latches.add(latch);
        ExecutableWork work = createBlockingWork(i + 1L, latch, computationState);
        assertThat(work.work().getSerializedWorkItemSize()).isEqualTo(itemBytes);
        works.add(work);
        assertThat(computationState.tryActivateWork(work)).isTrue();
      }
      // 4 items are below half the items (5) but reach half the bytes: both streams are clamped.
      distributor.distributeBudget(ImmutableList.of(streamA, streamB), totalBudget);
      assertThat(Iterables.getLast(streamABudgets)).isEqualTo(GetWorkBudget.noBudget());
      assertThat(Iterables.getLast(streamBBudgets)).isEqualTo(GetWorkBudget.noBudget());

      // Draining one item drops the bytes below half, so the remaining (10 - 3) = 7 items and
      // (8 - 3) = 5 items' worth of bytes are split evenly.
      latches.get(0).countDown();
      awaitOutstanding(worker.getWorkUnitExecutor(), works.subList(1, 4));
      distributor.distributeBudget(ImmutableList.of(streamA, streamB), totalBudget);
      GetWorkBudget expected =
          GetWorkBudget.builder().setItems(4).setBytes((5 * itemBytes + 1) / 2).build();
      assertThat(Iterables.getLast(streamABudgets)).isEqualTo(expected);
      assertThat(Iterables.getLast(streamBBudgets)).isEqualTo(expected);
    } finally {
      for (CountDownLatch latch : latches) {
        latch.countDown();
      }
    }
  }
}
