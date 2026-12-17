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
package org.apache.beam.runners.dataflow.worker.util;

import static org.hamcrest.Matchers.greaterThan;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.apache.beam.runners.dataflow.worker.streaming.BoundedQueueExecutorWorkHandle;
import org.apache.beam.runners.dataflow.worker.streaming.ExecutableWork;
import org.apache.beam.runners.dataflow.worker.streaming.FailedWorkHandler;
import org.apache.beam.runners.dataflow.worker.streaming.Watermarks;
import org.apache.beam.runners.dataflow.worker.streaming.Work;
import org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor.BoundedQueueExecutorWorkHandleImpl;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItem;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.FakeGetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.work.refresh.HeartbeatSender;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.joda.time.Instant;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Unit tests for {@link org.apache.beam.runners.dataflow.worker.util.BoundedQueueExecutor}. */
@RunWith(Parameterized.class)
// TODO(https://github.com/apache/beam/issues/21230): Remove when new version of errorprone is
// released (2.11.0)
@SuppressWarnings("unused")
public class BoundedQueueExecutorTest {

  @Parameterized.Parameter public boolean useFairMonitor;

  @Parameterized.Parameters(name = "useFairMonitor = {0}")
  public static Collection<Object[]> useFairMonitor() {
    return Arrays.asList(new Object[][] {{false}, {true}});
  }

  private static final FailedWorkHandler FAILING_FAILED_WORK_HANDLER =
      ignored -> {
        Assert.fail();
      };
  private static final long MAXIMUM_BYTES_OUTSTANDING = 10000000;
  private static final int DEFAULT_MAX_THREADS = 2;
  private static final int DEFAULT_THREAD_EXPIRATION_SEC = 60;
  @Rule public transient Timeout globalTimeout = Timeout.seconds(300);
  private BoundedQueueExecutor executor;

  private static final Work.KeyGroup DEFAULT_KEY_GROUP = Work.KeyGroup.create(1, 2);

  private static ExecutableWork createWork(Consumer<Work> executeWorkFn) {
    return createWorkWithCompId("computationId", executeWorkFn);
  }

  private static ExecutableWork createWorkWithCompId(
      String computationId, Consumer<Work> executeWorkFn) {
    return createWorkWithCompIdAndKeyGroup(computationId, DEFAULT_KEY_GROUP, executeWorkFn);
  }

  private static ExecutableWork createWorkWithCompIdAndKeyGroup(
      String computationId, Work.KeyGroup keyGroup, Consumer<Work> executeWorkFn) {
    return createWorkWithHandle(
        computationId, keyGroup, (work, handle) -> executeWorkFn.accept(work));
  }

  private static ExecutableWork createWorkWithCompIdAndKeyGroupAndWorkToken(
      String computationId, Work.KeyGroup keyGroup, long workToken, Consumer<Work> executeWorkFn) {
    return createWork(
        createProcessingContext(computationId),
        keyGroup,
        workToken,
        (work, handle) -> executeWorkFn.accept(work));
  }

  private static ExecutableWork createWorkWithHandle(
      String computationId,
      Work.KeyGroup keyGroup,
      BiConsumer<Work, BoundedQueueExecutorWorkHandle> executeWorkFn) {
    return createWork(
        createProcessingContext(computationId), keyGroup, /* workToken= */ 33, executeWorkFn);
  }

  private static Work.ProcessingContext createProcessingContext(String computationId) {
    return Work.createProcessingContext(
        computationId, new FakeGetDataClient(), ignored -> {}, mock(HeartbeatSender.class));
  }

  private static ExecutableWork createWork(
      Work.ProcessingContext processingContext,
      Work.KeyGroup keyGroup,
      long workToken,
      BiConsumer<Work, BoundedQueueExecutorWorkHandle> executeWorkFn) {
    WorkItem workItem =
        WorkItem.newBuilder()
            .setKey(ByteString.EMPTY)
            .setShardingKey(1)
            .setWorkToken(workToken)
            .setCacheToken(1)
            .setKeyGroup(
                Windmill.Uint128Proto.newBuilder()
                    .setHigh(keyGroup.high())
                    .setLow(keyGroup.low())
                    .build())
            .build();
    return ExecutableWork.create(
        Work.create(
            workItem,
            workItem.getSerializedSize(),
            Watermarks.builder().setInputDataWatermark(Instant.now()).build(),
            processingContext,
            false,
            Instant::now,
            ImmutableList.of()),
        executeWorkFn);
  }

  /** Creates work that the executor accounts as {@code workBytes} bytes. */
  private static ExecutableWork createWorkWithBytes(long workBytes, Consumer<Work> executeWorkFn) {
    return ExecutableWork.create(
        Work.create(
            WorkItem.newBuilder()
                .setKey(ByteString.EMPTY)
                .setShardingKey(1)
                .setWorkToken(33)
                .setCacheToken(1)
                .build(),
            workBytes,
            Watermarks.builder().setInputDataWatermark(Instant.now()).build(),
            createProcessingContext("computationId"),
            false,
            Instant::now,
            ImmutableList.of()),
        (work, handle) -> executeWorkFn.accept(work));
  }

  private static ExecutableWork workWithBytes(long workBytes) {
    return createWorkWithBytes(workBytes, ignored -> {});
  }

  private ExecutableWork createSleepProcessWork(CountDownLatch start, CountDownLatch stop) {
    return createWork(
        ignored -> {
          start.countDown();
          try {
            stop.await();
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Before
  public void setUp() {
    this.executor =
        new BoundedQueueExecutor(
            DEFAULT_MAX_THREADS,
            DEFAULT_THREAD_EXPIRATION_SEC,
            TimeUnit.SECONDS,
            DEFAULT_MAX_THREADS + 100,
            MAXIMUM_BYTES_OUTSTANDING,
            /* hardItemLimitFactor= */ 1,
            /* hardByteLimitFactor= */ 1,
            new ThreadFactoryBuilder()
                .setNameFormat("DataflowWorkUnits-%d")
                .setDaemon(true)
                .build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);
  }

  @Test
  public void testScheduleWorkWhenExceedMaximumPoolSize() throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStop1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch processStop2 = new CountDownLatch(1);
    CountDownLatch processStart3 = new CountDownLatch(1);
    CountDownLatch processStop3 = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, processStop1);
    ExecutableWork m2 = createSleepProcessWork(processStart2, processStop2);
    ExecutableWork m3 = createSleepProcessWork(processStart3, processStop3);

    executor.execute(m1, 1);
    processStart1.await();
    executor.execute(m2, 1);
    processStart2.await();
    // m1 and m2 have started and all threads are occupied so m3 will be queued and not executed.
    executor.execute(m3, 1);
    assertFalse(processStart3.await(1000, TimeUnit.MILLISECONDS));
    assertFalse(executor.executorQueueIsEmptyForTesting());

    // Stop m1 so there is an available thread for m3 to run.
    processStop1.countDown();
    processStart3.await();
    // m3 started.
    assertTrue(executor.executorQueueIsEmptyForTesting());
    processStop2.countDown();
    processStop3.countDown();
    executor.shutdown();
  }

  @Test
  public void testScheduleWorkWhenExceedMaximumBytesOutstanding() throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStop1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch processStop2 = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, processStop1);
    ExecutableWork m2 = createSleepProcessWork(processStart2, processStop2);

    executor.execute(m1, 10000000);
    processStart1.await();
    // m1 has started and reached the maximumBytesOutstanding. Though the executor has available
    // threads, the new task will be blocked until the bytes are available.
    // Start a new thread since executor.execute() is a blocking function.
    Thread m2Runner =
        new Thread(
            () -> {
              executor.execute(m2, 1000);
            });
    m2Runner.start();
    assertFalse(processStart2.await(1000, TimeUnit.MILLISECONDS));
    // m2 will wait for monitor instead of being queued.
    assertEquals(Thread.State.WAITING, m2Runner.getState());
    assertTrue(executor.executorQueueIsEmptyForTesting());

    // Stop m1 so there are available bytes for m2 to run.
    processStop1.countDown();
    // m2 should be able to start execution
    processStart2.await();
    // ensure that the execute() call scheduling m2 returns even if the completion of m2 is blocked.
    m2Runner.join();
    processStop2.countDown();
    executor.shutdown();
  }

  @Test
  public void testOverrideMaximumPoolSize() throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch processStart3 = new CountDownLatch(1);
    CountDownLatch stop = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, stop);
    ExecutableWork m2 = createSleepProcessWork(processStart2, stop);
    ExecutableWork m3 = createSleepProcessWork(processStart3, stop);

    // Initial state.
    assertEquals(0, executor.activeCount());
    assertEquals(2, executor.getMaximumPoolSize());

    // m1 and m2 are accepted.
    executor.execute(m1, 1);
    processStart1.await();
    assertEquals(1, executor.activeCount());
    executor.execute(m2, 1);
    processStart2.await();
    assertEquals(2, executor.activeCount());

    // Max pool size was reached so new work is queued.
    executor.execute(m3, 1);
    assertFalse(processStart3.await(1000, TimeUnit.MILLISECONDS));

    // Increase the max thread count
    executor.setMaximumPoolSize(3, 103);
    assertEquals(3, executor.getMaximumPoolSize());

    // m3 is accepted
    processStart3.await();
    assertEquals(3, executor.activeCount());

    stop.countDown();
    executor.shutdown();
  }

  @Test
  public void testRecordTotalTimeMaxActiveThreadsUsed() throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch processStart3 = new CountDownLatch(1);
    CountDownLatch stop = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, stop);
    ExecutableWork m2 = createSleepProcessWork(processStart2, stop);
    ExecutableWork m3 = createSleepProcessWork(processStart3, stop);

    // Initial state.
    assertEquals(0, executor.activeCount());
    assertEquals(2, executor.getMaximumPoolSize());

    // m1 and m2 are accepted.
    executor.execute(m1, 1);
    processStart1.await();
    assertEquals(1, executor.activeCount());
    executor.execute(m2, 1);
    processStart2.await();
    assertEquals(2, executor.activeCount());

    // Max pool size was reached so no new work is accepted.
    executor.execute(m3, 1);
    assertFalse(processStart3.await(1000, TimeUnit.MILLISECONDS));

    assertEquals(0L, executor.allThreadsActiveTime());
    stop.countDown();
    while (executor.activeCount() != 0) {
      // Waiting for all threads to be ended.
      Thread.sleep(200);
    }
    // Max pool size was reached so the allThreadsActiveTime() was updated.
    assertThat(executor.allThreadsActiveTime(), greaterThan(0L));

    executor.shutdown();
  }

  @Test
  public void testRecordTotalTimeMaxActiveThreadsUsedWhenMaximumPoolSizeIsIncreased()
      throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch processStart3 = new CountDownLatch(1);
    CountDownLatch stop = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, stop);
    ExecutableWork m2 = createSleepProcessWork(processStart2, stop);
    ExecutableWork m3 = createSleepProcessWork(processStart3, stop);

    // Initial state.
    assertEquals(0, executor.activeCount());
    assertEquals(2, executor.getMaximumPoolSize());

    // m1 and m2 are accepted.
    executor.execute(m1, 1);
    processStart1.await();
    assertEquals(1, executor.activeCount());
    executor.execute(m2, 1);
    processStart2.await();
    assertEquals(2, executor.activeCount());

    // Max pool size was reached so no new work is accepted.
    executor.execute(m3, 1);
    assertFalse(processStart3.await(1000, TimeUnit.MILLISECONDS));

    assertEquals(0L, executor.allThreadsActiveTime());
    // Increase the max thread count
    executor.setMaximumPoolSize(5, 105);
    stop.countDown();
    while (executor.activeCount() != 0) {
      // Waiting for all threads to be ended.
      Thread.sleep(200);
    }
    // Max pool size was updated during execution but allThreadsActiveTime() was still recorded
    // for the thread which reached the old max pool size.
    assertThat(executor.allThreadsActiveTime(), greaterThan(0L));

    executor.shutdown();
  }

  @Test
  public void testRecordTotalTimeMaxActiveThreadsUsedWhenMaximumPoolSizeIsReduced()
      throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStop1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch processStop2 = new CountDownLatch(1);
    CountDownLatch processStart3 = new CountDownLatch(1);
    CountDownLatch processStop3 = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, processStop1);
    ExecutableWork m2 = createSleepProcessWork(processStart2, processStop2);
    ExecutableWork m3 = createSleepProcessWork(processStart3, processStop3);

    // Initial state.
    assertEquals(0, executor.activeCount());
    assertEquals(2, executor.getMaximumPoolSize());

    // m1 is accepted.
    executor.execute(m1, 1);
    processStart1.await();
    assertEquals(1, executor.activeCount());
    assertEquals(2, executor.getMaximumPoolSize());
    assertEquals(0L, executor.allThreadsActiveTime());

    processStop1.countDown();
    while (executor.activeCount() != 0) {
      // Waiting for all threads to be ended.
      Thread.sleep(200);
    }

    // Reduce max pool size to 1
    executor.setMaximumPoolSize(1, 105);

    assertEquals(0, executor.activeCount());
    executor.execute(m2, 1);
    processStart2.await();
    Thread.sleep(100);
    assertEquals(1, executor.activeCount());
    assertEquals(1, executor.getMaximumPoolSize());
    processStop2.countDown();

    while (executor.activeCount() != 0) {
      // Waiting for all threads to be ended.
      Thread.sleep(200);
    }

    // allThreadsActiveTime() should be recorded
    // since when the second task was running it reached the new max pool size.
    assertThat(executor.allThreadsActiveTime(), greaterThan(0L));
    executor.shutdown();
  }

  @Test
  public void testRunnableExceptionPropagationDecrementsCounters() throws Exception {
    CountDownLatch processStart = new CountDownLatch(1);
    CountDownLatch processStop = new CountDownLatch(1);

    Runnable work =
        () -> {
          processStart.countDown();
          try {
            processStop.await();
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
          throw new RuntimeException("Simulated finalizer processing exception");
        };

    executor.forceExecute(work);
    processStart.await();

    assertEquals(1, executor.elementsOutstanding());

    processStop.countDown();

    // Wait until outstanding elements are released
    while (executor.elementsOutstanding() != 0) {
      Thread.sleep(10);
    }

    assertEquals(0, executor.elementsOutstanding());
  }

  @Test
  public void testHandleMerge() throws Exception {
    Work work1 = createWork(ignored -> {}).work();
    Work work2 = createWork(ignored -> {}).work();
    Work work3 = createWork(ignored -> {}).work();
    BoundedQueueExecutorWorkHandleImpl handle1 = executor.createBudgetHandle(work1, 100L);
    BoundedQueueExecutorWorkHandleImpl handle2 = executor.createBudgetHandle(work2, 200L);
    handle2.merge(executor.createBudgetHandle(work3, 0L));

    handle1.merge(handle2);

    // Verify that handle2 has 0 budget and is closed.
    assertEquals(0, handle2.getWorkBatch().size());
    assertEquals(0, handle2.bytes());
    assertTrue(handle2.isClosed());

    // Verify that handle1 has the combined budget and is not closed.
    assertEquals(3, handle1.getWorkBatch().size());
    assertTrue(handle1.getWorkBatch().contains(work1));
    assertTrue(handle1.getWorkBatch().contains(work2));
    assertTrue(handle1.getWorkBatch().contains(work3));
    assertEquals(300L, handle1.bytes());
    assertFalse(handle1.isClosed());
  }

  @Test
  public void testRenderSummaryHtml() {
    String expectedSummaryHtml =
        "Worker Threads: 0/2<br>/n"
            + "Active Threads: 0<br>/n"
            + "Work Queue Size: 0/102<br>/n"
            + "Work Queue Bytes: 0/10000000<br>/n"
            + "Rejected Reservations: 0<br>/n";
    assertEquals(expectedSummaryHtml, executor.summaryHtml());
  }

  @Test
  public void testPollWork() throws Exception {
    // Create separate BoundedQueueExecutor with 1 thread so we can block it easily
    BoundedQueueExecutor testExecutor = createMultiKeyBundleExecutor(1, 100);

    // 1. Create blocker task to occupy the worker thread
    CountDownLatch blockerStop = new CountDownLatch(1);
    BoundedQueueExecutorWorkHandleImpl stealHandle = occupyThread(testExecutor, blockerStop);

    // 2. Create two distinct key groups
    Work.KeyGroup keyGroup1 = Work.KeyGroup.create(1, 1);
    Work.KeyGroup keyGroup2 = Work.KeyGroup.create(1, 2);

    // Create executable tasks
    AtomicInteger work1Runs = new AtomicInteger();
    AtomicInteger work2Runs = new AtomicInteger();
    ExecutableWork work1 =
        createWorkWithCompIdAndKeyGroup("compA", keyGroup1, ignored -> work1Runs.incrementAndGet());
    ExecutableWork work2 =
        createWorkWithCompIdAndKeyGroup("compA", keyGroup2, ignored -> work2Runs.incrementAndGet());

    // Enqueue tasks (they will wait in the queue because the thread is blocked)
    testExecutor.execute(work1, 100);
    testExecutor.execute(work2, 150);

    // Total outstanding elements must be 3 (blocker + work1 + work2)
    assertEquals(3, testExecutor.elementsOutstanding());
    assertFalse(testExecutor.executorQueueIsEmptyForTesting());

    // Steal work2 using pollWork with compA and keyGroup2
    ExecutableWork stolen =
        testExecutor.pollWork("compA", keyGroup2, stealHandle, FAILING_FAILED_WORK_HANDLER);
    assertEquals(work2, stolen);

    // Run the stolen task
    stolen.run(stealHandle);
    assertEquals(1, work2Runs.get());

    // Steal work1 using pollWork with compA and keyGroup1
    ExecutableWork stolen1 =
        testExecutor.pollWork("compA", keyGroup1, stealHandle, FAILING_FAILED_WORK_HANDLER);
    assertEquals(work1, stolen1);
    stolen1.run(stealHandle);
    assertEquals(1, work1Runs.get());

    // All queued work was stolen; only stale shells remain in the executor queue
    assertTrue(testExecutor.keyGroupWorkIndexIsEmpty());
    assertTrue(testExecutor.executorQueueIsEmptyForTesting());
    assertEquals(2, testExecutor.rawQueueSizeForTesting());
    assertEquals(3, testExecutor.elementsOutstanding());
    assertEquals(250, testExecutor.bytesOutstanding());

    // Closing the merged handle releases the budget for the blocker and both stolen tasks
    stealHandle.close();
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());

    // Unblock the blocker and shut down; dequeued stale shells are no-ops
    blockerStop.countDown();
    testExecutor.shutdown();
    assertEquals(1, work1Runs.get());
    assertEquals(1, work2Runs.get());
    assertEquals(0, testExecutor.rawQueueSizeForTesting());
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
  }

  @Test
  public void testPollWork_multiKeyBundleDisabled() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            1,
            DEFAULT_THREAD_EXPIRATION_SEC,
            TimeUnit.SECONDS,
            100,
            MAXIMUM_BYTES_OUTSTANDING,
            /* hardItemLimitFactor= */ 1,
            /* hardByteLimitFactor= */ 1,
            new ThreadFactoryBuilder().setNameFormat("testDisabled-%d").setDaemon(true).build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);
    CountDownLatch blockerStop = new CountDownLatch(1);
    BoundedQueueExecutorWorkHandleImpl stealHandle = occupyThread(testExecutor, blockerStop);

    Work.KeyGroup keyGroup = Work.KeyGroup.create(1, 1);
    ExecutableWork work = createWorkWithCompIdAndKeyGroup("compA", keyGroup, ignored -> {});
    testExecutor.execute(work, 100);

    assertNull(testExecutor.pollWork("compA", keyGroup, stealHandle, FAILING_FAILED_WORK_HANDLER));

    blockerStop.countDown();
    testExecutor.shutdown();
  }

  @Test
  public void testPollWork_skipsFailedWorkAndCallsOnFailedWorkHandler() throws Exception {
    BoundedQueueExecutor testExecutor = createMultiKeyBundleExecutor(1, 100);
    CountDownLatch blockerStop = new CountDownLatch(1);
    BoundedQueueExecutorWorkHandleImpl stealHandle =
        occupyThread(testExecutor, blockerStop, /* bytes= */ 10);

    Work.KeyGroup keyGroup = Work.KeyGroup.create(1, 1);
    FailedWorkHandler onFailedWorkHandler = mock(FailedWorkHandler.class);

    ExecutableWork work1 =
        createWorkWithCompIdAndKeyGroupAndWorkToken("compA", keyGroup, 101, ignored -> {});
    ExecutableWork work2 =
        createWorkWithCompIdAndKeyGroupAndWorkToken("compA", keyGroup, 102, ignored -> {});
    ExecutableWork work3 =
        createWorkWithCompIdAndKeyGroupAndWorkToken("compA", keyGroup, 103, ignored -> {});

    // Enqueue tasks (they will wait in the queue because the thread is blocked).
    testExecutor.execute(work1, 100);
    testExecutor.execute(work2, 150);
    testExecutor.execute(work3, 200);

    assertEquals(4, testExecutor.elementsOutstanding());
    assertEquals(460, testExecutor.bytesOutstanding());

    // Mark work1, work3 as failed while waiting in the queue.
    work1.work().setFailed();
    work3.work().setFailed();

    // pollWork should skip work1, close work1's handle, invoke
    // onFailedWorkHandler callback, and return work2.
    ExecutableWork stolen =
        testExecutor.pollWork("compA", keyGroup, stealHandle, onFailedWorkHandler);
    assertEquals(work2, stolen);
    verify(onFailedWorkHandler).onFailedWork(work1.work());

    // Verify stealHandle merged (blockerWork: 10 bytes, work2: 150 bytes).
    assertEquals(160, stealHandle.bytes());

    stolen = testExecutor.pollWork("compA", keyGroup, stealHandle, onFailedWorkHandler);
    assertNull(stolen);
    verify(onFailedWorkHandler).onFailedWork(work3.work());

    // Still 160, nothing should be merged in.
    assertEquals(160, stealHandle.bytes());

    // Polling again should return null since no more tasks exist for keyGroup.
    assertNull(testExecutor.pollWork("compA", keyGroup, stealHandle, onFailedWorkHandler));

    blockerStop.countDown();
    testExecutor.shutdown();
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
  }

  @Test
  public void testPollWork_doesNotStealWorkStartedByExecutor() throws Exception {
    BoundedQueueExecutor testExecutor = createMultiKeyBundleExecutor(1, 1000);
    Work.KeyGroup keyGroup = Work.KeyGroup.create(1, 1);
    CountDownLatch release = new CountDownLatch(1);
    BoundedQueueExecutorWorkHandleImpl handle =
        occupyThread(testExecutor, "compA", keyGroup, release, /* bytes= */ 100);

    assertTrue(testExecutor.keyGroupWorkIndexIsEmpty());
    assertNull(testExecutor.pollWork("compA", keyGroup, handle, FAILING_FAILED_WORK_HANDLER));

    release.countDown();
    testExecutor.shutdown();
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
  }

  @Test
  public void testPollWork_doesNotStealWorkWithMultiKeyBatchingDisabled() throws Exception {
    BoundedQueueExecutor testExecutor = createMultiKeyBundleExecutor(1, 1000);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    BoundedQueueExecutorWorkHandleImpl stealHandle = occupyThread(testExecutor, releaseBlocker);

    Work.KeyGroup keyGroup = Work.KeyGroup.create(1, 1);
    AtomicBoolean disabledWorkRan = new AtomicBoolean();
    ExecutableWork disabledWork =
        createWorkWithCompIdAndKeyGroup("compA", keyGroup, ignored -> disabledWorkRan.set(true));
    disabledWork.work().setMultiKeyBatchingDisabled(true);
    ExecutableWork enabledWork = createWorkWithCompIdAndKeyGroup("compA", keyGroup, ignored -> {});
    testExecutor.execute(disabledWork, 100);
    testExecutor.execute(enabledWork, 100);

    assertEquals(
        enabledWork,
        testExecutor.pollWork("compA", keyGroup, stealHandle, FAILING_FAILED_WORK_HANDLER));
    assertNull(testExecutor.pollWork("compA", keyGroup, stealHandle, FAILING_FAILED_WORK_HANDLER));

    releaseBlocker.countDown();
    testExecutor.shutdown();
    assertTrue(disabledWorkRan.get());
    assertEquals(0, testExecutor.elementsOutstanding());
  }

  @Test
  public void testPollWork_purgesStaleShellsToBoundExecutorQueue() throws Exception {
    int maximumElementsOutstanding = 4;
    BoundedQueueExecutor testExecutor = createMultiKeyBundleExecutor(2, maximumElementsOutstanding);
    CountDownLatch releaseBundles = new CountDownLatch(1);
    BoundedQueueExecutorWorkHandleImpl bundle1 = occupyThread(testExecutor, releaseBundles);
    BoundedQueueExecutorWorkHandleImpl bundle2 = occupyThread(testExecutor, releaseBundles);

    Work.KeyGroup keyGroup = Work.KeyGroup.create(1, 1);
    int numWorks = 20;
    for (int i = 0; i < numWorks; i++) {
      testExecutor.forceExecute(
          createWorkWithCompIdAndKeyGroup("compA", keyGroup, ignored -> {}), 10);
    }

    // Each steal leaves a stale shell in the executor queue. While bundle1 is open, its stolen
    // work is still counted in elementsOutstanding, so there is nothing to purge.
    int numStolenByBundle1 = maximumElementsOutstanding + 2;
    for (int i = 0; i < numStolenByBundle1; i++) {
      assertNotNull(testExecutor.pollWork("compA", keyGroup, bundle1, FAILING_FAILED_WORK_HANDLER));
    }
    // 2 = bundle1 + bundle2.
    assertEquals(2 + numWorks, testExecutor.elementsOutstanding());
    assertEquals(numWorks, testExecutor.rawQueueSizeForTesting());

    // Closing bundle1 leaves its 6 stale shells uncounted. The executor queue now exceeds
    // elementsOutstanding (bundle2 + unstarted work) by more than maximumElementsOutstanding, so
    // the next steal purges every stale shell.
    bundle1.close();
    int numStolenByBundle2 = 1;
    assertNotNull(testExecutor.pollWork("compA", keyGroup, bundle2, FAILING_FAILED_WORK_HANDLER));
    // 1 = bundle2.
    assertEquals(1 + numWorks - numStolenByBundle1, testExecutor.elementsOutstanding());
    assertEquals(
        numWorks - numStolenByBundle1 - numStolenByBundle2, testExecutor.rawQueueSizeForTesting());

    releaseBundles.countDown();
    testExecutor.shutdown();
    assertEquals(0, testExecutor.rawQueueSizeForTesting());
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
  }

  @Test
  public void testConcurrentExecuteAndPollWork_processesEachWorkExactlyOnce() throws Exception {
    int numThreads = 4;
    int numWorks = 4000;
    int maxStolenPerBundle = 10;
    BoundedQueueExecutor testExecutor =
        createMultiKeyBundleExecutor(numThreads, /* maximumElementsOutstanding= */ 8);
    Work.ProcessingContext processingContext = createProcessingContext("compA");
    ImmutableList<Work.KeyGroup> keyGroups =
        ImmutableList.of(
            Work.KeyGroup.create(1, 1),
            Work.KeyGroup.create(1, 2),
            Work.KeyGroup.create(2, 1),
            Work.KeyGroup.create(2, 2));

    AtomicIntegerArray processedCounts = new AtomicIntegerArray(numWorks);
    AtomicInteger numStolen = new AtomicInteger();
    CountDownLatch allProcessed = new CountDownLatch(numWorks);
    BiConsumer<Work, BoundedQueueExecutorWorkHandle> bundleFn =
        (work, handle) -> {
          processedCounts.incrementAndGet((int) work.getWorkItem().getWorkToken());
          allProcessed.countDown();
          for (int i = 0; i < maxStolenPerBundle; i++) {
            ExecutableWork stolen =
                testExecutor.pollWork(
                    work.getComputationId(),
                    work.getKeyGroup(),
                    handle,
                    FAILING_FAILED_WORK_HANDLER);
            if (stolen == null) {
              break;
            }
            numStolen.incrementAndGet();
            processedCounts.incrementAndGet((int) stolen.work().getWorkItem().getWorkToken());
            allProcessed.countDown();
          }
        };

    // Hold all threads until half of the work is queued so bundles steal from a backlog.
    CountDownLatch releaseBlockers = new CountDownLatch(1);
    for (int i = 0; i < numThreads; i++) {
      occupyThread(testExecutor, releaseBlockers);
    }
    for (int workToken = 0; workToken < numWorks; workToken++) {
      if (workToken == numWorks / 2) {
        releaseBlockers.countDown();
      }
      testExecutor.forceExecute(
          createWork(
              processingContext, keyGroups.get(workToken % keyGroups.size()), workToken, bundleFn),
          1);
    }
    allProcessed.await();
    testExecutor.shutdown();

    for (int workToken = 0; workToken < numWorks; workToken++) {
      assertEquals("work token " + workToken, 1, processedCounts.get(workToken));
    }
    assertThat(numStolen.get(), greaterThan(0));
    assertEquals(0, testExecutor.rawQueueSizeForTesting());
    assertTrue(testExecutor.keyGroupWorkIndexIsEmpty());
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
  }

  @Test
  public void testExecuteAfterShutdown_rejectedWorkIsNotStealable() throws Exception {
    BoundedQueueExecutor testExecutor = createMultiKeyBundleExecutor(1, 1000);
    testExecutor.shutdown();

    ExecutableWork work =
        createWorkWithCompIdAndKeyGroup(
            "compA", Work.KeyGroup.create(1, 1), ignored -> Assert.fail());
    assertThrows(RuntimeException.class, () -> testExecutor.execute(work, 100));

    assertTrue(testExecutor.keyGroupWorkIndexIsEmpty());
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
  }

  private BoundedQueueExecutor createMultiKeyBundleExecutor(
      int maxThreads, int maximumElementsOutstanding) {
    return new BoundedQueueExecutor(
        maxThreads,
        DEFAULT_THREAD_EXPIRATION_SEC,
        TimeUnit.SECONDS,
        maximumElementsOutstanding,
        MAXIMUM_BYTES_OUTSTANDING,
        /* hardItemLimitFactor= */ 1,
        /* hardByteLimitFactor= */ 1,
        new ThreadFactoryBuilder().setNameFormat("testMultiKeyBundle-%d").setDaemon(true).build(),
        useFairMonitor,
        /* multiKeyBundleEnabled= */ true);
  }

  private static BoundedQueueExecutorWorkHandleImpl occupyThread(
      BoundedQueueExecutor testExecutor, CountDownLatch release) throws InterruptedException {
    return occupyThread(testExecutor, release, /* bytes= */ 0);
  }

  private static BoundedQueueExecutorWorkHandleImpl occupyThread(
      BoundedQueueExecutor testExecutor, CountDownLatch release, long bytes)
      throws InterruptedException {
    return occupyThread(testExecutor, "blockerComp", Work.KeyGroup.DEFAULT, release, bytes);
  }

  private static BoundedQueueExecutorWorkHandleImpl occupyThread(
      BoundedQueueExecutor testExecutor,
      String computationId,
      Work.KeyGroup keyGroup,
      CountDownLatch release,
      long bytes)
      throws InterruptedException {
    CountDownLatch started = new CountDownLatch(1);
    AtomicReference<BoundedQueueExecutorWorkHandle> handle = new AtomicReference<>();
    testExecutor.execute(
        createWorkWithHandle(
            computationId,
            keyGroup,
            (work, workHandle) -> {
              handle.set(workHandle);
              started.countDown();
              awaitUninterruptibly(release);
            }),
        bytes);
    started.await();
    return (BoundedQueueExecutorWorkHandleImpl) handle.get();
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testTryReserve_admitsAboveTargetUpToHardLimits_elements() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            1,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 2,
            /* targetBytesOutstanding= */ 1000,
            /* hardItemLimitFactor= */ 2,
            /* hardByteLimitFactor= */ 1,
            new ThreadFactoryBuilder()
                .setNameFormat("testTryReserveHardElements-%d")
                .setDaemon(true)
                .build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);
    assertTrue(testExecutor.summaryHtml().contains("Work Queue Size: 0/2 (hard max 4)<br>"));
    assertTrue(testExecutor.summaryHtml().contains("Work Queue Bytes: 0/1000<br>"));

    CountDownLatch blockerStart = new CountDownLatch(1);
    CountDownLatch blockerStop = new CountDownLatch(1);
    ExecutableWork blockerWork =
        createWorkWithBytes(
            10,
            w -> {
              blockerStart.countDown();
              try {
                blockerStop.await();
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            });

    assertTrue(testExecutor.tryReserve(blockerWork));
    assertTrue(blockerWork.isReserved());
    testExecutor.executeReserved(blockerWork);
    assertTrue(blockerStart.await(5, TimeUnit.SECONDS));

    // Reserve elements 2, 3, 4 (above target 2, up to hard limit 4).
    ExecutableWork work2 = workWithBytes(10);
    ExecutableWork work3 = workWithBytes(10);
    ExecutableWork work4 = workWithBytes(10);
    assertTrue(testExecutor.tryReserve(work2));
    assertTrue(testExecutor.tryReserve(work3));
    assertTrue(testExecutor.tryReserve(work4));
    assertTrue(work2.isReserved());
    assertEquals(4, testExecutor.elementsOutstanding());
    assertEquals(40, testExecutor.bytesOutstanding());

    // Element 5 rejected at hard limit 4.
    ExecutableWork rejectedWork = workWithBytes(10);
    assertFalse(testExecutor.tryReserve(rejectedWork));
    assertFalse(rejectedWork.isReserved());
    assertEquals(1, testExecutor.rejectedReservations());
    assertTrue(testExecutor.summaryHtml().contains("Rejected Reservations: 1<br>"));

    // Cancelling reservations frees capacity immediately, without double-counting on
    // executeReserved.
    testExecutor.cancelReserve(work2);
    testExecutor.cancelReserve(work3);
    testExecutor.cancelReserve(work4);
    assertFalse(work2.isReserved());
    assertEquals(1, testExecutor.elementsOutstanding());
    assertEquals(10, testExecutor.bytesOutstanding());

    blockerStop.countDown();
    while (testExecutor.elementsOutstanding() != 0 || testExecutor.bytesOutstanding() != 0) {
      Thread.sleep(10);
    }
    testExecutor.shutdown();
  }

  @Test
  public void testTryReserve_admitsAboveTargetUpToHardLimits_bytes() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            1,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 10,
            /* targetBytesOutstanding= */ 100,
            /* hardItemLimitFactor= */ 1,
            /* hardByteLimitFactor= */ 2,
            new ThreadFactoryBuilder()
                .setNameFormat("testTryReserveHardBytes-%d")
                .setDaemon(true)
                .build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);

    // The status page shows hard limits only where they differ from the targets.
    assertTrue(testExecutor.summaryHtml().contains("Work Queue Size: 0/10<br>"));
    assertTrue(testExecutor.summaryHtml().contains("Work Queue Bytes: 0/100 (hard max 200)<br>"));

    // First item must be admitted when empty even if workBytes (250) > hardMaxBytes (200).
    ExecutableWork oversizedWork = workWithBytes(250);
    assertTrue(testExecutor.tryReserve(oversizedWork));
    testExecutor.cancelReserve(oversizedWork);
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());

    CountDownLatch blockerStart = new CountDownLatch(1);
    CountDownLatch blockerStop = new CountDownLatch(1);
    ExecutableWork blockerWork =
        createWorkWithBytes(
            60,
            w -> {
              blockerStart.countDown();
              try {
                blockerStop.await();
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            });

    assertTrue(testExecutor.tryReserve(blockerWork));
    testExecutor.executeReserved(blockerWork);
    assertTrue(blockerStart.await(5, TimeUnit.SECONDS));

    // 50 bytes pushes total to 110 bytes (above target 100, <= hard limit 200).
    ExecutableWork work50 = workWithBytes(50);
    assertTrue(testExecutor.tryReserve(work50));
    // Additional 100 bytes pushes total to 210 bytes (> hard limit 200).
    assertFalse(testExecutor.tryReserve(workWithBytes(100)));
    assertEquals(1, testExecutor.rejectedReservations());
    // 90 bytes pushes total to 200 bytes (exact hard limit 200).
    ExecutableWork work90 = workWithBytes(90);
    assertTrue(testExecutor.tryReserve(work90));

    testExecutor.cancelReserve(work50);
    testExecutor.cancelReserve(work90);
    blockerStop.countDown();
    while (testExecutor.elementsOutstanding() != 0 || testExecutor.bytesOutstanding() != 0) {
      Thread.sleep(10);
    }
    testExecutor.shutdown();
  }

  @Test
  public void testCancelReserve_rejectsUnderCount() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            1,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 10,
            /* targetBytesOutstanding= */ 100,
            /* hardItemLimitFactor= */ 1,
            /* hardByteLimitFactor= */ 1,
            new ThreadFactoryBuilder()
                .setNameFormat("testCancelReserveUnderCount-%d")
                .setDaemon(true)
                .build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);

    // Nothing is outstanding, so there is no reservation to cancel.
    Assert.assertThrows(
        IllegalStateException.class, () -> testExecutor.cancelReserve(workWithBytes(10)));

    // Cancelling more bytes than are outstanding is rejected and leaves the counters unchanged.
    ExecutableWork reservedWork = workWithBytes(10);
    assertTrue(testExecutor.tryReserve(reservedWork));
    Assert.assertThrows(
        IllegalStateException.class, () -> testExecutor.cancelReserve(workWithBytes(20)));
    assertEquals(1, testExecutor.elementsOutstanding());
    assertEquals(10, testExecutor.bytesOutstanding());

    testExecutor.cancelReserve(reservedWork);
    assertEquals(0, testExecutor.elementsOutstanding());
    assertEquals(0, testExecutor.bytesOutstanding());
    testExecutor.shutdown();
  }

  @Test
  public void testConstructor_validatesLimits() {
    // Hard limit factors must be finite and >= 1.
    for (double invalidFactor : new double[] {0, Double.POSITIVE_INFINITY, Double.NaN}) {
      Assert.assertThrows(
          IllegalArgumentException.class,
          () ->
              new BoundedQueueExecutor(
                  1,
                  60,
                  TimeUnit.SECONDS,
                  /* targetElementsOutstanding= */ 10,
                  /* targetBytesOutstanding= */ 100,
                  /* hardItemLimitFactor= */ invalidFactor,
                  /* hardByteLimitFactor= */ 1,
                  new ThreadFactoryBuilder().build(),
                  useFairMonitor,
                  /* multiKeyBundleEnabled= */ false));
      Assert.assertThrows(
          IllegalArgumentException.class,
          () ->
              new BoundedQueueExecutor(
                  1,
                  60,
                  TimeUnit.SECONDS,
                  /* targetElementsOutstanding= */ 10,
                  /* targetBytesOutstanding= */ 100,
                  /* hardItemLimitFactor= */ 1,
                  /* hardByteLimitFactor= */ invalidFactor,
                  new ThreadFactoryBuilder().build(),
                  useFairMonitor,
                  /* multiKeyBundleEnabled= */ false));
    }
    // Non-positive target elements or bytes.
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            new BoundedQueueExecutor(
                1,
                60,
                TimeUnit.SECONDS,
                /* targetElementsOutstanding= */ -5,
                /* targetBytesOutstanding= */ 100L,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ 2,
                new ThreadFactoryBuilder().build(),
                useFairMonitor,
                /* multiKeyBundleEnabled= */ false));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            new BoundedQueueExecutor(
                1,
                60,
                TimeUnit.SECONDS,
                /* targetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100L,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ 2,
                new ThreadFactoryBuilder().build(),
                useFairMonitor,
                /* multiKeyBundleEnabled= */ false));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            new BoundedQueueExecutor(
                1,
                60,
                TimeUnit.SECONDS,
                /* targetElementsOutstanding= */ 10,
                /* targetBytesOutstanding= */ -100L,
                /* hardItemLimitFactor= */ 2,
                /* hardByteLimitFactor= */ 1,
                new ThreadFactoryBuilder().build(),
                useFairMonitor,
                /* multiKeyBundleEnabled= */ false));
  }

  @Test
  public void testSetMaximumPoolSize_scalesHardMaxByFactor() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            10,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 20,
            /* targetBytesOutstanding= */ 100_000L,
            /* hardItemLimitFactor= */ 2,
            /* hardByteLimitFactor= */ 2,
            new ThreadFactoryBuilder().setDaemon(true).build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);

    testExecutor.setMaximumPoolSize(2, 4);
    assertEquals(4, testExecutor.targetElementsOutstanding());
    assertEquals(8, testExecutor.hardMaxElementsOutstanding());

    // Overflow saturates at Integer.MAX_VALUE.
    testExecutor.setMaximumPoolSize(10, Integer.MAX_VALUE);
    assertEquals(Integer.MAX_VALUE, testExecutor.targetElementsOutstanding());
    assertEquals(Integer.MAX_VALUE, testExecutor.hardMaxElementsOutstanding());

    testExecutor.setMaximumPoolSize(10, 20);
    assertEquals(20, testExecutor.targetElementsOutstanding());
    assertEquals(40, testExecutor.hardMaxElementsOutstanding());

    // Non-positive pool size or target is rejected.
    Assert.assertThrows(
        IllegalArgumentException.class, () -> testExecutor.setMaximumPoolSize(0, 10));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> testExecutor.setMaximumPoolSize(2, 0));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> testExecutor.setMaximumPoolSize(2, -4));
    testExecutor.shutdown();
  }

  @Test
  public void testHardLimitFactors_fractional() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            1,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 4,
            /* targetBytesOutstanding= */ 100,
            /* hardItemLimitFactor= */ 1.5,
            /* hardByteLimitFactor= */ 1.5,
            new ThreadFactoryBuilder().setDaemon(true).build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);

    assertEquals(6, testExecutor.hardMaxElementsOutstanding());
    assertEquals(150, testExecutor.hardMaxBytesOutstanding());

    // Fractional hard limits round down.
    testExecutor.setMaximumPoolSize(1, 3);
    assertEquals(4, testExecutor.hardMaxElementsOutstanding());
    testExecutor.shutdown();
  }

  @Test
  public void testSetLimits_updatesTargetsAndHardLimits() {
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 1000,
        /* targetBytesOutstanding= */ 500,
        /* hardItemLimitFactor= */ 2,
        /* hardByteLimitFactor= */ 3);
    assertEquals(1000, executor.targetElementsOutstanding());
    assertEquals(2000, executor.hardMaxElementsOutstanding());
    assertEquals(500, executor.targetBytesOutstanding());
    assertEquals(1500, executor.hardMaxBytesOutstanding());
    assertTrue(executor.summaryHtml().contains("Work Queue Size: 0/1000 (hard max 2000)<br>"));
    assertTrue(executor.summaryHtml().contains("Work Queue Bytes: 0/500 (hard max 1500)<br>"));

    // Without a minimum, the elements target is the one the executor was created with.
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 0,
        /* targetBytesOutstanding= */ 700,
        /* hardItemLimitFactor= */ 1,
        /* hardByteLimitFactor= */ 1);
    assertEquals(DEFAULT_MAX_THREADS + 100, executor.targetElementsOutstanding());
    assertEquals(DEFAULT_MAX_THREADS + 100, executor.hardMaxElementsOutstanding());
    assertEquals(700, executor.targetBytesOutstanding());
    assertEquals(700, executor.hardMaxBytesOutstanding());
  }

  @Test
  public void testSetLimits_minTargetElementsOutlivesSetMaximumPoolSize() {
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 1000,
        MAXIMUM_BYTES_OUTSTANDING,
        /* hardItemLimitFactor= */ 2,
        /* hardByteLimitFactor= */ 1);

    // A requested target below the minimum keeps the minimum.
    executor.setMaximumPoolSize(4, 104);
    assertEquals(4, executor.getMaximumPoolSize());
    assertEquals(1000, executor.targetElementsOutstanding());
    assertEquals(2000, executor.hardMaxElementsOutstanding());

    // A requested target above the minimum is used.
    executor.setMaximumPoolSize(4, 1500);
    assertEquals(1500, executor.targetElementsOutstanding());
    assertEquals(3000, executor.hardMaxElementsOutstanding());

    // Dropping the minimum brings back the target last requested.
    executor.setMaximumPoolSize(4, 104);
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 0,
        MAXIMUM_BYTES_OUTSTANDING,
        /* hardItemLimitFactor= */ 1,
        /* hardByteLimitFactor= */ 1);
    assertEquals(104, executor.targetElementsOutstanding());
    assertEquals(104, executor.hardMaxElementsOutstanding());
  }

  @Test
  public void testSetLimits_unblocksExecuteWaitingOnBytes() throws Exception {
    CountDownLatch processStart1 = new CountDownLatch(1);
    CountDownLatch processStart2 = new CountDownLatch(1);
    CountDownLatch stop = new CountDownLatch(1);
    ExecutableWork m1 = createSleepProcessWork(processStart1, stop);
    ExecutableWork m2 = createSleepProcessWork(processStart2, stop);
    Thread m2Runner = new Thread(() -> executor.execute(m2, 1000));
    try {
      executor.execute(m1, MAXIMUM_BYTES_OUTSTANDING);
      processStart1.await();
      // m1 uses all of the target bytes, so execute(m2) parks on the monitor without starting m2.
      m2Runner.start();
      while (m2Runner.getState() != Thread.State.WAITING) {
        assertFalse(processStart2.await(5, TimeUnit.MILLISECONDS));
      }
      assertEquals(1, executor.elementsOutstanding());

      // Raising the bytes target admits m2 while m1 is still running.
      executor.setLimits(
          /* minTargetElementsOutstanding= */ 0,
          MAXIMUM_BYTES_OUTSTANDING + 1000,
          /* hardItemLimitFactor= */ 1,
          /* hardByteLimitFactor= */ 1);
      assertTrue(processStart2.await(10, TimeUnit.SECONDS));
      assertEquals(2, executor.elementsOutstanding());
    } finally {
      stop.countDown();
    }
    m2Runner.join();
    executor.shutdown();
  }

  @Test
  public void testSetLimits_tryReserveFollowsNewHardLimits() throws Exception {
    BoundedQueueExecutor testExecutor =
        new BoundedQueueExecutor(
            1,
            60,
            TimeUnit.SECONDS,
            /* targetElementsOutstanding= */ 2,
            /* targetBytesOutstanding= */ 100,
            /* hardItemLimitFactor= */ 1,
            /* hardByteLimitFactor= */ 1,
            new ThreadFactoryBuilder().setDaemon(true).build(),
            useFairMonitor,
            /* multiKeyBundleEnabled= */ false);
    ExecutableWork work1 = workWithBytes(10);
    ExecutableWork work2 = workWithBytes(10);
    assertTrue(testExecutor.tryReserve(work1));
    assertTrue(testExecutor.tryReserve(work2));
    // The hard limits equal the targets, so a third element is rejected.
    assertFalse(testExecutor.tryReserve(workWithBytes(10)));

    // Elements: target 2, hard max 4. Bytes: target 100, hard max 150.
    testExecutor.setLimits(
        /* minTargetElementsOutstanding= */ 0,
        /* targetBytesOutstanding= */ 100,
        /* hardItemLimitFactor= */ 2,
        /* hardByteLimitFactor= */ 1.5);
    ExecutableWork work3 = workWithBytes(10);
    ExecutableWork work4 = workWithBytes(10);
    assertTrue(testExecutor.tryReserve(work3));
    assertTrue(testExecutor.tryReserve(work4));
    // Element 5 is rejected at the hard max of 4, with only 40 bytes outstanding.
    assertFalse(testExecutor.tryReserve(workWithBytes(10)));

    // With 2 elements and 20 bytes outstanding, 130 more bytes reach the hard max of 150 bytes.
    testExecutor.cancelReserve(work3);
    testExecutor.cancelReserve(work4);
    ExecutableWork work130 = workWithBytes(130);
    assertTrue(testExecutor.tryReserve(work130));
    // One more byte is rejected, with only 3 elements outstanding.
    assertFalse(testExecutor.tryReserve(workWithBytes(1)));
    assertEquals(3, testExecutor.rejectedReservations());

    testExecutor.cancelReserve(work1);
    testExecutor.cancelReserve(work2);
    testExecutor.cancelReserve(work130);
    testExecutor.shutdown();
  }

  @Test
  public void testSetLimits_validatesArguments() {
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ -1,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ 1));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 0,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ 1));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ 0.5,
                /* hardByteLimitFactor= */ 1));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ 0.5));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ Double.POSITIVE_INFINITY,
                /* hardByteLimitFactor= */ 1));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ Double.POSITIVE_INFINITY));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ Double.NaN,
                /* hardByteLimitFactor= */ 1));
    Assert.assertThrows(
        IllegalArgumentException.class,
        () ->
            executor.setLimits(
                /* minTargetElementsOutstanding= */ 0,
                /* targetBytesOutstanding= */ 100,
                /* hardItemLimitFactor= */ 1,
                /* hardByteLimitFactor= */ Double.NaN));
    // Rejected limits are not applied.
    assertEquals(DEFAULT_MAX_THREADS + 100, executor.targetElementsOutstanding());
    assertEquals(MAXIMUM_BYTES_OUTSTANDING, executor.targetBytesOutstanding());
  }

  @Test
  public void testSetLimits_preservesExactHardMaxBytesAboveDoublePrecision() {
    // Converting this to a double rounds it up to (1L << 53) + 4.
    long largeTargetBytes = (1L << 53) + 3;
    executor.setLimits(
        /* minTargetElementsOutstanding= */ 0,
        largeTargetBytes,
        /* hardItemLimitFactor= */ 1,
        /* hardByteLimitFactor= */ 1);
    assertEquals(largeTargetBytes, executor.targetBytesOutstanding());
    assertEquals(largeTargetBytes, executor.hardMaxBytesOutstanding());
  }

  @Test
  public void testOnCountersDecremented_runsAfterCountersDrop() throws Exception {
    List<Integer> elementsSeen = Collections.synchronizedList(new ArrayList<>());
    CountDownLatch called = new CountDownLatch(2);
    executor.setOnCountersDecremented(
        () -> {
          elementsSeen.add(executor.elementsOutstanding());
          called.countDown();
        });

    // A cancelled reservation.
    ExecutableWork cancelled = workWithBytes(10);
    assertTrue(executor.tryReserve(cancelled));
    executor.cancelReserve(cancelled);

    // Reserved work that runs and closes its handle.
    ExecutableWork executed = createWorkWithBytes(10, ignored -> {});
    assertTrue(executor.tryReserve(executed));
    executor.executeReserved(executed);

    assertTrue(called.await(10, TimeUnit.SECONDS));
    assertEquals(ImmutableList.of(0, 0), ImmutableList.copyOf(elementsSeen));
    assertEquals(0, executor.bytesOutstanding());
  }

  @Test
  public void testOnCountersDecremented_runsOutsideExecutorLocks() throws Exception {
    ExecutorService otherThread = Executors.newSingleThreadExecutor();
    AtomicBoolean checkLocks = new AtomicBoolean();
    AtomicInteger lockFreeCallbacks = new AtomicInteger();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    executor.setOnCountersDecremented(
        () -> {
          if (!checkLocks.getAndSet(false)) {
            return;
          }
          try {
            // Both calls block until the timeout if this runs while the monitor or the decrement
            // drain lock is held.
            ExecutableWork other = workWithBytes(10);
            boolean reserved =
                otherThread.submit(() -> executor.tryReserve(other)).get(10, TimeUnit.SECONDS);
            otherThread
                .submit(() -> executor.createBudgetHandle(other.work(), 10).close())
                .get(10, TimeUnit.SECONDS);
            if (reserved) {
              lockFreeCallbacks.incrementAndGet();
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure.compareAndSet(null, e);
          } catch (ExecutionException | TimeoutException e) {
            failure.compareAndSet(null, e);
          }
        });

    try {
      ExecutableWork work = workWithBytes(10);
      assertTrue(executor.tryReserve(work));
      checkLocks.set(true);
      executor.createBudgetHandle(work.work(), 10).close();

      assertTrue(executor.tryReserve(work));
      checkLocks.set(true);
      executor.cancelReserve(work);
    } finally {
      otherThread.shutdownNow();
    }

    Throwable t = failure.get();
    if (t != null) {
      throw new AssertionError("Callback ran while holding an executor lock", t);
    }
    assertEquals(2, lockFreeCallbacks.get());
    assertEquals(0, executor.elementsOutstanding());
    assertEquals(0, executor.bytesOutstanding());
  }
}
