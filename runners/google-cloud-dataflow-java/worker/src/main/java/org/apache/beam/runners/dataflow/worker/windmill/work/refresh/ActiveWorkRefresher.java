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
package org.apache.beam.runners.dataflow.worker.windmill.work.refresh;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap.toImmutableMap;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.beam.runners.dataflow.worker.DataflowExecutionStateSampler;
import org.apache.beam.runners.dataflow.worker.streaming.ComputationState;
import org.apache.beam.runners.dataflow.worker.streaming.RefreshableWork;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Asynchronously GetData requests to Streaming Engine for all sufficiently old active work.
 *
 * <p>This informs Windmill that processing is ongoing and the work should not be retried. The age
 * threshold is determined by {@link #activeWorkRefreshPeriodMillis}
 */
@ThreadSafe
@Internal
public final class ActiveWorkRefresher {
  private static final Logger LOG = LoggerFactory.getLogger(ActiveWorkRefresher.class);
  private static final String FAN_OUT_REFRESH_WORK_EXECUTOR_NAME =
      "FanOutActiveWorkRefreshExecutor-%d";

  private final Supplier<Instant> clock;
  private final int activeWorkRefreshPeriodMillis;
  private final Supplier<Collection<ComputationState>> computations;
  private final DataflowExecutionStateSampler sampler;
  private final HeartbeatTracker heartbeatTracker;
  private final ScheduledExecutorService activeWorkRefreshExecutor;
  private final ExecutorService fanOutActiveWorkRefreshExecutor;
  private final Set<HeartbeatSender> inFlightSenders = ConcurrentHashMap.newKeySet();

  public ActiveWorkRefresher(
      Supplier<Instant> clock,
      int activeWorkRefreshPeriodMillis,
      Supplier<Collection<ComputationState>> computations,
      DataflowExecutionStateSampler sampler,
      ScheduledExecutorService activeWorkRefreshExecutor,
      HeartbeatTracker heartbeatTracker) {
    this(
        clock,
        activeWorkRefreshPeriodMillis,
        computations,
        sampler,
        activeWorkRefreshExecutor,
        heartbeatTracker,
        Executors.newCachedThreadPool(
            new ThreadFactoryBuilder()
                .setNameFormat(FAN_OUT_REFRESH_WORK_EXECUTOR_NAME)
                .setDaemon(true)
                .build()));
  }

  @VisibleForTesting
  public ActiveWorkRefresher(
      Supplier<Instant> clock,
      int activeWorkRefreshPeriodMillis,
      Supplier<Collection<ComputationState>> computations,
      DataflowExecutionStateSampler sampler,
      ScheduledExecutorService activeWorkRefreshExecutor,
      HeartbeatTracker heartbeatTracker,
      ExecutorService fanOutActiveWorkRefreshExecutor) {
    this.clock = clock;
    this.activeWorkRefreshPeriodMillis = activeWorkRefreshPeriodMillis;
    this.computations = computations;
    this.sampler = sampler;
    this.activeWorkRefreshExecutor = activeWorkRefreshExecutor;
    this.heartbeatTracker = heartbeatTracker;
    this.fanOutActiveWorkRefreshExecutor = fanOutActiveWorkRefreshExecutor;
  }

  @SuppressWarnings("FutureReturnValueIgnored")
  public void start() {
    if (activeWorkRefreshPeriodMillis > 0) {
      activeWorkRefreshExecutor.scheduleWithFixedDelay(
          () -> {
            try {
              refreshActiveWork();
            } catch (RuntimeException e) {
              LOG.warn("Failed to refresh active work: ", e);
            }
          },
          activeWorkRefreshPeriodMillis,
          activeWorkRefreshPeriodMillis,
          TimeUnit.MILLISECONDS);
    }
  }

  public void stop() {
    if (activeWorkRefreshPeriodMillis > 0) {
      shutdownExecutor(activeWorkRefreshExecutor, 300, TimeUnit.SECONDS);
    }
    shutdownExecutor(fanOutActiveWorkRefreshExecutor, 5, TimeUnit.SECONDS);
  }

  private static void shutdownExecutor(ExecutorService executor, long timeout, TimeUnit unit) {
    executor.shutdown();
    try {
      if (!executor.awaitTermination(timeout, unit)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    }
  }

  private void refreshActiveWork() {
    Instant refreshDeadline = clock.get().minus(Duration.millis(activeWorkRefreshPeriodMillis));
    for (Map.Entry<HeartbeatSender, Heartbeats> heartbeat :
        aggregateHeartbeatsBySender(refreshDeadline).entrySet()) {
      HeartbeatSender sender = heartbeat.getKey();
      // Skip senders still busy from a prior cycle so a stalled blade cannot block or pile up
      // threads.
      if (!inFlightSenders.add(sender)) {
        LOG.warn(
            "Previous heartbeat refresh for {} is still in flight; skipping {} heartbeats.",
            sender,
            heartbeat.getValue().heartbeatRequests().size());
        continue;
      }
      // Only remove on failed submission so an accepted task always owns its cleanup.
      boolean submitted = false;
      try {
        fanOutActiveWorkRefreshExecutor.execute(
            () -> {
              try {
                sendHeartbeatSafely(heartbeat);
              } finally {
                inFlightSenders.remove(sender);
              }
            });
        submitted = true;
      } catch (RejectedExecutionException e) {
        LOG.debug(
            "Fan-out heartbeat executor shut down while submitting refresh for {}.", sender, e);
        return;
      } finally {
        if (!submitted) {
          inFlightSenders.remove(sender);
        }
      }
    }
  }

  /** Aggregate the heartbeats across computations by HeartbeatSender for correct fan out. */
  private Map<HeartbeatSender, Heartbeats> aggregateHeartbeatsBySender(Instant refreshDeadline) {
    Map<HeartbeatSender, Heartbeats.Builder> heartbeatsBySender = new HashMap<>();

    // Aggregate the heartbeats across computations by HeartbeatSender for correct fan out.
    for (ComputationState computationState : computations.get()) {
      for (RefreshableWork work : computationState.getRefreshableWork(refreshDeadline)) {
        heartbeatsBySender
            .computeIfAbsent(work.heartbeatSender(), ignored -> Heartbeats.builder())
            .add(computationState.getComputationId(), work, sampler);
      }
    }

    return heartbeatsBySender.entrySet().stream()
        .collect(toImmutableMap(Map.Entry::getKey, e -> e.getValue().build()));
  }

  /**
   * Send the {@link Heartbeats} using the {@link HeartbeatSender}. Safe since exceptions are caught
   * and logged.
   */
  private void sendHeartbeatSafely(Map.Entry<HeartbeatSender, Heartbeats> heartbeat) {
    try (AutoCloseable ignored = heartbeatTracker.trackHeartbeats(heartbeat.getValue().size())) {
      HeartbeatSender sender = heartbeat.getKey();
      Heartbeats heartbeats = heartbeat.getValue();
      sender.sendHeartbeats(heartbeats);
    } catch (Exception e) {
      LOG.error(
          "Unable to send {} heartbeats to {}.",
          heartbeat.getValue().size(),
          heartbeat.getKey(),
          e);
    }
  }

  @FunctionalInterface
  public interface HeartbeatTracker {
    AutoCloseable trackHeartbeats(int numHeartbeats);
  }
}
