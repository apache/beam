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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.beam.sdk.annotations.Internal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs {@code GetWork} budget refreshes on a single background daemon thread, coalescing concurrent
 * {@link #requestRefresh()} calls and running a periodic backstop every {@link
 * #DEFAULT_REFRESH_PERIOD}.
 */
@Internal
@ThreadSafe
public final class GetWorkBudgetRefresher {
  public static final Duration DEFAULT_REFRESH_PERIOD = Duration.ofMillis(100);
  private static final String THREAD_NAME = "GetWorkBudgetRefreshThread";
  private static final Logger LOG = LoggerFactory.getLogger(GetWorkBudgetRefresher.class);

  private final ScheduledExecutorService executor;
  private final Runnable refreshBudget;
  private final Duration refreshPeriod;
  private final AtomicBoolean refreshPending = new AtomicBoolean(false);
  private final AtomicLong refreshRequests = new AtomicLong();
  private volatile boolean started = false;
  private volatile boolean paused = false;
  private volatile boolean stopped = false;

  @GuardedBy("this")
  private @Nullable ScheduledFuture<?> periodicFuture;

  public static GetWorkBudgetRefresher create(Runnable refreshBudget) {
    return new GetWorkBudgetRefresher(
        Executors.newSingleThreadScheduledExecutor(
            new ThreadFactoryBuilder().setNameFormat(THREAD_NAME).setDaemon(true).build()),
        refreshBudget,
        DEFAULT_REFRESH_PERIOD);
  }

  @VisibleForTesting
  GetWorkBudgetRefresher(
      ScheduledExecutorService executor, Runnable refreshBudget, Duration refreshPeriod) {
    checkArgument(!refreshPeriod.isNegative() && !refreshPeriod.isZero(), "period must be > 0");
    this.executor = checkNotNull(executor);
    this.refreshBudget = checkNotNull(refreshBudget);
    this.refreshPeriod = refreshPeriod;
  }

  public synchronized void start() {
    if (started || stopped) {
      return;
    }
    started = true;
    if (!paused) {
      schedulePeriodic();
    }
  }

  /**
   * Temporarily suspends periodic and on-demand refreshes without shutting down the executor. Use
   * {@link #resume()} to re-enable refreshing (for example, when switching back to DirectPath).
   */
  public synchronized void pause() {
    if (paused || stopped) {
      return;
    }
    paused = true;
    cancelPeriodic();
  }

  /** Resumes periodic and on-demand refreshes after a {@link #pause()}. */
  public synchronized void resume() {
    if (!paused || stopped) {
      return;
    }
    paused = false;
    if (started) {
      schedulePeriodic();
    }
  }

  /** Schedules an asynchronous budget refresh if one is not already queued. */
  public void requestRefresh() {
    if (!started || paused || stopped) {
      return;
    }
    refreshRequests.incrementAndGet();
    if (refreshPending.compareAndSet(false, true)) {
      try {
        executor.execute(this::runRefresh);
      } catch (RejectedExecutionException e) {
        refreshPending.set(false);
      }
    }
  }

  public synchronized void stop() {
    if (stopped) {
      return;
    }
    stopped = true;
    cancelPeriodic();
    executor.shutdownNow();
  }

  private synchronized void schedulePeriodic() {
    long periodMillis = Math.max(1L, refreshPeriod.toMillis());
    periodicFuture =
        executor.scheduleWithFixedDelay(
            this::runRefresh, periodMillis, periodMillis, TimeUnit.MILLISECONDS);
  }

  private synchronized void cancelPeriodic() {
    if (periodicFuture != null) {
      periodicFuture.cancel(false);
      periodicFuture = null;
    }
  }

  private void runRefresh() {
    // Clear before running so a request arriving mid-refresh queues one follow-up run.
    refreshPending.set(false);
    if (paused || stopped) {
      return;
    }
    try {
      refreshBudget.run();
    } catch (RuntimeException e) {
      LOG.warn("Failed to refresh GetWork budget.", e);
    } catch (Error e) {
      // A periodic task that throws is silently never run again, so report the Error instead.
      Thread.UncaughtExceptionHandler handler =
          Thread.currentThread().getUncaughtExceptionHandler();
      if (handler == null) {
        throw e;
      }
      handler.uncaughtException(Thread.currentThread(), e);
    }
  }

  /** Number of {@link #requestRefresh()} calls accepted while running, including coalesced ones. */
  @VisibleForTesting
  public long refreshRequests() {
    return refreshRequests.get();
  }
}
