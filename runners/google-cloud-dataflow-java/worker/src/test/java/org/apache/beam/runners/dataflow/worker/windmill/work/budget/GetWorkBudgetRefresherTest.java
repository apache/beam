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
package org.apache.beam.runners.dataflow.worker.windmill.work.budget;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Deterministic unit tests for {@link GetWorkBudgetRefresher}. */
@RunWith(JUnit4.class)
public class GetWorkBudgetRefresherTest {

  private ScheduledExecutorService mockExecutor;
  private ScheduledFuture<?> mockPeriodicFuture;
  private final Queue<Runnable> queuedTasks = new ArrayDeque<>();
  private final AtomicReference<Runnable> periodicTask = new AtomicReference<>();

  @Before
  public void setUp() {
    mockExecutor = mock(ScheduledExecutorService.class);
    mockPeriodicFuture = mock(ScheduledFuture.class);
    doAnswer(
            invocation -> {
              queuedTasks.add(invocation.getArgument(0));
              return null;
            })
        .when(mockExecutor)
        .execute(any(Runnable.class));
    when(mockExecutor.scheduleWithFixedDelay(
            any(Runnable.class), eq(100L), eq(100L), eq(TimeUnit.MILLISECONDS)))
        .thenAnswer(
            invocation -> {
              periodicTask.set(invocation.getArgument(0));
              return mockPeriodicFuture;
            });
  }

  private void drainQueuedTasks() {
    while (!queuedTasks.isEmpty()) {
      queuedTasks.poll().run();
    }
  }

  @Test
  public void testRequestRefresh_coalescesConcurrentRequests() {
    AtomicInteger runs = new AtomicInteger();
    GetWorkBudgetRefresher refresher =
        new GetWorkBudgetRefresher(mockExecutor, runs::incrementAndGet, Duration.ofMillis(100));

    // Requests before start() are ignored.
    refresher.requestRefresh();
    assertThat(queuedTasks).isEmpty();
    assertThat(refresher.refreshRequests()).isEqualTo(0);

    refresher.start();
    refresher.requestRefresh();
    refresher.requestRefresh();
    refresher.requestRefresh();
    assertThat(queuedTasks).hasSize(1);
    assertThat(refresher.refreshRequests()).isEqualTo(3);

    drainQueuedTasks();
    assertThat(runs.get()).isEqualTo(1);
  }

  @Test
  public void testRequestRefresh_duringExecutionQueuesSingleFollowUp() {
    AtomicInteger runs = new AtomicInteger();
    AtomicReference<GetWorkBudgetRefresher> refresherRef = new AtomicReference<>();
    GetWorkBudgetRefresher refresher =
        new GetWorkBudgetRefresher(
            mockExecutor,
            () -> {
              if (runs.incrementAndGet() == 1) {
                // Multiple requests arriving while running coalesce into one follow-up task.
                refresherRef.get().requestRefresh();
                refresherRef.get().requestRefresh();
              }
            },
            Duration.ofMillis(100));
    refresherRef.set(refresher);
    refresher.start();

    refresher.requestRefresh();
    assertThat(queuedTasks).hasSize(1);
    queuedTasks.poll().run();
    assertThat(runs.get()).isEqualTo(1);
    assertThat(queuedTasks).hasSize(1);

    drainQueuedTasks();
    assertThat(runs.get()).isEqualTo(2);
  }

  @Test
  public void testPeriodicRefresh_survivesRuntimeException() {
    AtomicInteger runs = new AtomicInteger();
    GetWorkBudgetRefresher refresher =
        new GetWorkBudgetRefresher(
            mockExecutor,
            () -> {
              if (runs.incrementAndGet() == 1) {
                throw new IllegalStateException("boom");
              }
            },
            Duration.ofMillis(100));
    refresher.start();

    periodicTask.get().run();
    periodicTask.get().run();
    assertThat(runs.get()).isEqualTo(2);
  }

  @Test
  public void testPeriodicRefresh_errorReachesUncaughtHandlerAndRefreshContinues()
      throws InterruptedException {
    Error error = new Error("boom");
    AtomicReference<Throwable> uncaught = new AtomicReference<>();
    ScheduledExecutorService executor =
        Executors.newSingleThreadScheduledExecutor(
            new ThreadFactoryBuilder()
                .setDaemon(true)
                .setUncaughtExceptionHandler((thread, e) -> uncaught.set(e))
                .build());
    AtomicInteger runs = new AtomicInteger();
    CountDownLatch ranAfterError = new CountDownLatch(1);
    GetWorkBudgetRefresher refresher =
        new GetWorkBudgetRefresher(
            executor,
            () -> {
              if (runs.incrementAndGet() == 1) {
                throw error;
              }
              ranAfterError.countDown();
            },
            Duration.ofMillis(1));
    refresher.start();
    try {
      // The periodic refresh runs again after the Error, which went to the thread's handler.
      assertThat(ranAfterError.await(10, TimeUnit.SECONDS)).isTrue();
      assertThat(uncaught.get()).isSameInstanceAs(error);
    } finally {
      refresher.stop();
    }
  }

  @Test
  public void testStop_cancelsPeriodicAndSkipsQueuedRefresh() {
    AtomicInteger runs = new AtomicInteger();
    GetWorkBudgetRefresher refresher =
        new GetWorkBudgetRefresher(mockExecutor, runs::incrementAndGet, Duration.ofMillis(100));
    refresher.start();
    refresher.requestRefresh();
    assertThat(queuedTasks).hasSize(1);

    refresher.stop();
    verify(mockPeriodicFuture).cancel(false);
    verify(mockExecutor).shutdownNow();

    // Any already-queued task or subsequent request must be a no-op.
    drainQueuedTasks();
    refresher.requestRefresh();
    assertThat(runs.get()).isEqualTo(0);
    assertThat(queuedTasks).isEmpty();
  }

  @Test
  public void testPauseAndResume_suspendsAndRestoresRefreshes() {
    AtomicInteger runs = new AtomicInteger();
    GetWorkBudgetRefresher refresher =
        new GetWorkBudgetRefresher(mockExecutor, runs::incrementAndGet, Duration.ofMillis(100));
    refresher.start();
    refresher.requestRefresh();
    assertThat(queuedTasks).hasSize(1);

    // Pause cancels the periodic timer without shutting down the executor and skips queued work.
    refresher.pause();
    refresher.pause();
    verify(mockPeriodicFuture, times(1)).cancel(false);
    verify(mockExecutor, never()).shutdownNow();
    drainQueuedTasks();
    refresher.requestRefresh();
    assertThat(runs.get()).isEqualTo(0);
    assertThat(queuedTasks).isEmpty();

    // Resume re-schedules the periodic timer once and re-enables on-demand refreshes.
    refresher.resume();
    refresher.resume();
    verify(mockExecutor, times(2))
        .scheduleWithFixedDelay(any(Runnable.class), eq(100L), eq(100L), eq(TimeUnit.MILLISECONDS));
    refresher.requestRefresh();
    assertThat(queuedTasks).hasSize(1);
    drainQueuedTasks();
    assertThat(runs.get()).isEqualTo(1);

    // Resume after stop must remain a no-op.
    refresher.stop();
    refresher.resume();
    verify(mockExecutor, times(2))
        .scheduleWithFixedDelay(any(Runnable.class), eq(100L), eq(100L), eq(TimeUnit.MILLISECONDS));
  }
}
