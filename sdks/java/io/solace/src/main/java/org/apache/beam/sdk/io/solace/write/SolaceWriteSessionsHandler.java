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
package org.apache.beam.sdk.io.solace.write;

import static org.apache.beam.sdk.io.solace.SolaceIO.DEFAULT_WRITER_CLIENTS_PER_WORKER;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.common.annotations.VisibleForTesting;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.io.solace.SolaceIO.SubmissionMode;
import org.apache.beam.sdk.io.solace.broker.SessionService;
import org.apache.beam.sdk.io.solace.broker.SessionServiceFactory;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages shared write {@link SessionService} pools per worker to bound the number of concurrent
 * Solace client connections and avoid broker quota and limit issues.
 *
 * <p>This class maintains a static map of open {@link SessionPool}s keyed by {@link
 * SessionServiceFactory} and writer transform UUID, and reference-counts active writer {@link
 * org.apache.beam.sdk.transforms.DoFn} instances per pool. Sessions stay open across individual
 * {@code @Teardown} calls while sibling instances remain active, and are closed once the last
 * writer instance tears down or upon JVM shutdown.
 */
final class SolaceWriteSessionsHandler {

  private static final Logger LOG = LoggerFactory.getLogger(SolaceWriteSessionsHandler.class);

  private static final ConcurrentHashMap<PoolKey, SessionPool> pools = new ConcurrentHashMap<>();

  static {
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                SolaceWriteSessionsHandler::closeAllSessions,
                "solace-write-sessions-shutdown-hook"));
  }

  static SessionPool acquire(
      SessionServiceFactory sessionServiceFactory, UUID writerTransformUuid) {
    PoolKey poolKey = new PoolKey(sessionServiceFactory, writerTransformUuid);
    SessionPool acquired =
        pools.compute(
            poolKey,
            (k, pool) -> {
              SessionPool target = pool != null ? pool : new SessionPool(poolKey);
              target.activeDoFnCount++;
              return target;
            });
    return checkStateNotNull(acquired);
  }

  static void release(SessionPool expectedPool) {
    SessionPool closedPool = decrementAndUnlinkIfZero(expectedPool);
    if (closedPool != null) {
      closedPool.closeAll();
    }
  }

  @SuppressWarnings(
      "return") // ConcurrentHashMap.computeIfPresent removes entry when returning null.
  private static @Nullable SessionPool decrementAndUnlinkIfZero(SessionPool expectedPool) {
    AtomicReference<@Nullable SessionPool> poolToClose = new AtomicReference<>();
    pools.computeIfPresent(
        expectedPool.key,
        (k, pool) -> {
          if (pool != expectedPool) {
            return pool;
          }
          if (pool.activeDoFnCount <= 0) {
            LOG.warn(
                "SolaceIO.Write: Unexpected non-positive active writer count ({}) during release"
                    + " for transform {}.",
                pool.activeDoFnCount,
                expectedPool.key.writerTransformUuid);
            poolToClose.set(pool);
            return null;
          }
          pool.activeDoFnCount--;
          if (pool.activeDoFnCount == 0) {
            poolToClose.set(pool);
            return null;
          }
          return pool;
        });
    return poolToClose.get();
  }

  private static SessionService createSessionAndStartProducer(SessionServiceFactory factory) {
    SessionService sessionService = factory.create();
    try {
      // Start the producer now that the initialization is locked for other threads
      SubmissionMode mode = factory.getSubmissionMode();
      checkStateNotNull(
          mode,
          "SolaceIO.Write: Submission mode is not set. You need to set it to create write"
              + " sessions.");
      sessionService.getInitializedProducer(mode);
      return sessionService;
    } catch (RuntimeException | Error e) {
      try {
        sessionService.close();
      } catch (RuntimeException | Error closeException) {
        e.addSuppressed(closeException);
      }
      throw e;
    }
  }

  @VisibleForTesting
  static void closeAllSessions() {
    for (PoolKey key : pools.keySet()) {
      SessionPool pool = pools.remove(key);
      if (pool != null) {
        pool.closeAll();
      }
    }
  }

  @VisibleForTesting
  static int activePoolCount() {
    return pools.size();
  }

  static final class SessionPool {
    private final PoolKey key;
    // Guarded by pools CHM bin lock for this pool's PoolKey.
    private int activeDoFnCount;
    private volatile boolean closed;
    private final ConcurrentHashMap<Integer, SessionService> sessions =
        new ConcurrentHashMap<>(DEFAULT_WRITER_CLIENTS_PER_WORKER);

    private SessionPool(PoolKey key) {
      this.key = key;
    }

    boolean isClosed() {
      return closed;
    }

    SessionService getOrCreateSession(int producerIndex, SessionServiceFactory factory) {
      if (closed) {
        throw new IllegalStateException("SolaceIO.Write: Session pool is already closed.");
      }
      SessionService existing = sessions.get(producerIndex);
      if (existing != null) {
        if (closed) {
          closeAll();
          throw new IllegalStateException("SolaceIO.Write: Session pool is already closed.");
        }
        return existing;
      }
      SessionService created =
          sessions.computeIfAbsent(producerIndex, idx -> createSessionAndStartProducer(factory));
      if (closed) {
        closeAll();
        throw new IllegalStateException("SolaceIO.Write: Session pool is already closed.");
      }
      return created;
    }

    void closeAll() {
      closed = true;
      for (Integer producerIndex : sessions.keySet()) {
        SessionService sessionService = sessions.remove(producerIndex);
        if (sessionService != null) {
          try {
            sessionService.close();
          } catch (Exception e) {
            LOG.warn("SolaceIO.Write: Failed to close Solace session.", e);
          }
        }
      }
    }
  }

  private static final class PoolKey {
    private final SessionServiceFactory sessionServiceFactory;
    private final UUID writerTransformUuid;
    private final int hashCode;

    private PoolKey(SessionServiceFactory sessionServiceFactory, UUID writerTransformUuid) {
      this.sessionServiceFactory = sessionServiceFactory;
      this.writerTransformUuid = writerTransformUuid;
      this.hashCode = Objects.hash(sessionServiceFactory, writerTransformUuid);
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof PoolKey)) {
        return false;
      }
      PoolKey that = (PoolKey) other;
      return sessionServiceFactory.equals(that.sessionServiceFactory)
          && writerTransformUuid.equals(that.writerTransformUuid);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }
  }
}
