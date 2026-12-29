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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.solacesystems.jcsmp.DeliveryMode;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSendMultipleEntry;
import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.XMLMessageProducer;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.beam.sdk.io.solace.SolaceIO.SubmissionMode;
import org.apache.beam.sdk.io.solace.broker.MessageProducer;
import org.apache.beam.sdk.io.solace.broker.MessageReceiver;
import org.apache.beam.sdk.io.solace.broker.PublishResultHandler;
import org.apache.beam.sdk.io.solace.broker.SessionService;
import org.apache.beam.sdk.io.solace.broker.SessionServiceFactory;
import org.apache.beam.sdk.io.solace.broker.SolaceMessageProducer;
import org.apache.beam.sdk.io.solace.data.Solace;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Real Beam writers, producer wrapper and ACK handler; only the JCSMP transport is faked. */
@RunWith(JUnit4.class)
public class SolaceAckTimeoutReproTest {
  @Before
  public void setUpSessions() {
    SolaceWriteSessionsHandler.closeAllSessions();
  }

  @After
  public void tearDownSessions() {
    SolaceWriteSessionsHandler.closeAllSessions();
  }

  @Test(timeout = 30000)
  public void acknowledgedMessagesMustNotTimeOutWhenBundlesShareASession() throws Exception {
    UnboundedBatchedSolaceWriter a =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/ack-routing"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            6,
            false);
    UnboundedBatchedSolaceWriter b = SerializableUtils.clone(a);
    a.startBundle();
    // Advance the worker-local round-robin index without acquiring extra DoFn pool references.
    // Bundle B reuses A's producer slot.
    for (int i = 0; i < 5; i++) {
      SerializableUtils.clone(a).updateProducerIndex();
    }
    b.startBundle();
    TestSession session = (TestSession) a.solaceSessionServiceWithProducer();
    assertSame(session, b.solaceSessionServiceWithProducer());
    a.addToCurrentBundle(record("A"));
    b.addToCurrentBundle(record("B"));
    List<String> resultsA = new ArrayList<>();
    List<String> resultsB = new ArrayList<>();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Future<?> finishingB =
        executor.submit(
            () -> {
              try {
                b.finishBundle(context(b, resultsB));
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    try {
      assertTrue("B's ACK must arrive first", session.bAcked.await(5, TimeUnit.SECONDS));
      a.finishBundle(context(a, resultsA));
      session.aFinished.countDown();
      finishingB.get(15, TimeUnit.SECONDS);
      assertEquals(Collections.singletonList("A"), resultsA);
      assertEquals(Collections.singletonList("B"), resultsB);
    } finally {
      try {
        session.aFinished.countDown();
        finishingB.cancel(true);
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        a.teardown();
        b.teardown();
      }
    }
    assertTrue(session.closed.get());
    assertEquals(1, session.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void streamingWriterMustNotTimeOutWhenBundlesShareASession() throws Exception {
    UnboundedStreamingSolaceWriter a =
        new UnboundedStreamingSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/ack-routing"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            6,
            false);
    UnboundedStreamingSolaceWriter b = SerializableUtils.clone(a);
    a.startBundle();
    for (int i = 0; i < 5; i++) {
      SerializableUtils.clone(a).updateProducerIndex();
    }
    b.startBundle();
    TestSession session = (TestSession) a.solaceSessionServiceWithProducer();
    assertSame(session, b.solaceSessionServiceWithProducer());

    List<String> resultsA = new ArrayList<>();
    List<String> resultsB = new ArrayList<>();
    ValueState<Integer> dummyState = dummyValueState();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Future<?> runningB =
        executor.submit(
            () -> {
              b.processElement(KV.of(0, record("B")), Instant.EPOCH, dummyState);
              b.finishBundle(context(b, resultsB));
            });
    try {
      assertTrue("B's ACK must arrive first", session.bAcked.await(5, TimeUnit.SECONDS));
      a.processElement(KV.of(0, record("A")), Instant.EPOCH, dummyState);
      a.finishBundle(context(a, resultsA));
      session.aFinished.countDown();
      runningB.get(15, TimeUnit.SECONDS);
      assertEquals(Collections.singletonList("A"), resultsA);
      assertEquals(Collections.singletonList("B"), resultsB);
    } finally {
      try {
        session.aFinished.countDown();
        runningB.cancel(true);
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        a.teardown();
        b.teardown();
      }
    }
    assertTrue(session.closed.get());
    assertEquals(1, session.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void duplicateMessageIdsInSameBundleMustWaitForAllAcks() throws Exception {
    UnboundedBatchedSolaceWriter writer =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/ack-routing"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    writer.startBundle();
    writer.addToCurrentBundle(record("dup"));
    writer.addToCurrentBundle(record("dup"));
    List<String> results = new ArrayList<>();
    try {
      writer.finishBundle(context(writer, results));
      assertEquals(Arrays.asList("dup", "dup"), results);
    } finally {
      writer.teardown();
    }
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void teardownOfOneDoFnInstanceDuringRebalanceMustNotCloseSharedSessions()
      throws Exception {
    UnboundedBatchedSolaceWriter a =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/rebalance"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    UnboundedBatchedSolaceWriter b = SerializableUtils.clone(a);
    a.startBundle();
    b.startBundle();
    TestSession sessionA = (TestSession) a.solaceSessionServiceWithProducer();
    TestSession sessionB = (TestSession) b.solaceSessionServiceWithProducer();
    assertNotSame(sessionA, sessionB);

    b.addToCurrentBundle(record("B_REBALANCE"));
    List<String> resultsB = new ArrayList<>();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Future<?> finishingB =
        executor.submit(
            () -> {
              try {
                b.finishBundle(context(b, resultsB));
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    try {
      assertTrue(
          "B must send its message before A tears down", sessionB.bSent.await(5, TimeUnit.SECONDS));
      // Simulate DoFn instance A being torn down during rebalancing (e.g.
      // WorkItemCancelledException
      // or BundleProcessor cache eviction) while B is waiting for its in-flight ACK.
      a.teardown();
      assertFalse("Tearing down one DoFn instance must not close session A", sessionA.closed.get());
      assertFalse("Tearing down one DoFn instance must not close session B", sessionB.closed.get());

      sessionB.aFinished.countDown();
      finishingB.get(15, TimeUnit.SECONDS);
      assertEquals(Collections.singletonList("B_REBALANCE"), resultsB);
    } finally {
      try {
        sessionB.aFinished.countDown();
        finishingB.cancel(true);
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        b.teardown();
      }
    }
    assertTrue("Closing the last DoFn instance must close session A", sessionA.closed.get());
    assertTrue("Closing the last DoFn instance must close session B", sessionB.closed.get());
    assertEquals(1, sessionA.closeCount.get());
    assertEquals(1, sessionB.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void streamingTeardownOfOneDoFnInstanceDuringRebalanceMustNotCloseSharedSessions()
      throws Exception {
    UnboundedStreamingSolaceWriter a =
        new UnboundedStreamingSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/rebalance-streaming"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    UnboundedStreamingSolaceWriter b = SerializableUtils.clone(a);
    a.startBundle();
    b.startBundle();
    TestSession sessionA = (TestSession) a.solaceSessionServiceWithProducer();
    TestSession sessionB = (TestSession) b.solaceSessionServiceWithProducer();
    assertNotSame(sessionA, sessionB);

    List<String> resultsB = new ArrayList<>();
    ValueState<Integer> dummyState = dummyValueState();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    Future<?> runningB =
        executor.submit(
            () -> {
              b.processElement(KV.of(0, record("B_REBALANCE")), Instant.EPOCH, dummyState);
              b.finishBundle(context(b, resultsB));
            });
    try {
      assertTrue(
          "B must send its message before A tears down", sessionB.bSent.await(5, TimeUnit.SECONDS));
      a.teardown();
      assertFalse("Tearing down one DoFn instance must not close session A", sessionA.closed.get());
      assertFalse("Tearing down one DoFn instance must not close session B", sessionB.closed.get());

      sessionB.aFinished.countDown();
      runningB.get(15, TimeUnit.SECONDS);
      assertEquals(Collections.singletonList("B_REBALANCE"), resultsB);
    } finally {
      try {
        sessionB.aFinished.countDown();
        runningB.cancel(true);
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        b.teardown();
      }
    }
    assertTrue(sessionA.closed.get());
    assertTrue(sessionB.closed.get());
    assertEquals(1, sessionA.closeCount.get());
    assertEquals(1, sessionB.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void setupCloneAndDoubleTeardownAreIdempotentAndCloseWhenLastInstanceTearsDown() {
    UnboundedBatchedSolaceWriter a =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/idempotent"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    verifySetupCloneAndDoubleTeardown(a);
  }

  @Test(timeout = 30000)
  public void streamingSetupCloneAndDoubleTeardownAreIdempotentAndCloseWhenLastInstanceTearsDown() {
    UnboundedStreamingSolaceWriter a =
        new UnboundedStreamingSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/idempotent-streaming"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    verifySetupCloneAndDoubleTeardown(a);
  }

  private static void verifySetupCloneAndDoubleTeardown(UnboundedSolaceWriter a) {
    a.setup();
    a.startBundle();
    TestSession sessionA = (TestSession) a.solaceSessionServiceWithProducer();

    // Cloning after setup()/startBundle() must reset transient acquiredPool on the clone.
    UnboundedSolaceWriter b = SerializableUtils.clone(a);
    UnboundedSolaceWriter unusedClone = SerializableUtils.clone(a);
    b.setup();
    b.startBundle();
    TestSession sessionB = (TestSession) b.solaceSessionServiceWithProducer();
    assertNotSame(sessionA, sessionB);

    // Tearing down a clone that never acquired a session is a safe no-op.
    unusedClone.teardown();
    assertFalse(sessionA.closed.get());
    assertFalse(sessionB.closed.get());
    assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

    // Double teardown of A must only release A's single reference.
    a.teardown();
    a.teardown();
    assertFalse(sessionA.closed.get());
    assertFalse(sessionB.closed.get());
    assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

    // Tearing down the last active DoFn instance B closes all sessions in the pool.
    b.teardown();
    assertTrue(sessionA.closed.get());
    assertTrue(sessionB.closed.get());
    assertEquals(1, sessionA.closeCount.get());
    assertEquals(1, sessionB.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());

    // A second teardown of B after pool removal is a safe no-op.
    b.teardown();
    assertEquals(1, sessionA.closeCount.get());
    assertEquals(1, sessionB.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void multiBundleSingleDoFnClosesAllProducerSlotsAndSupportsReuseAfterTeardown() {
    UnboundedBatchedSolaceWriter writer =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/multi-bundle"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    writer.setup();
    writer.startBundle();
    TestSession session0 = (TestSession) writer.solaceSessionServiceWithProducer();
    writer.startBundle();
    TestSession session1 = (TestSession) writer.solaceSessionServiceWithProducer();
    assertNotSame(session0, session1);
    assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

    // Single teardown must release the DoFn's single refcount and close both producer slots.
    writer.teardown();
    assertTrue(session0.closed.get());
    assertTrue(session1.closed.get());
    assertEquals(1, session0.closeCount.get());
    assertEquals(1, session1.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());

    // Runners such as Spark Classic reuse a DoFn across @Teardown -> @StartBundle.
    writer.startBundle();
    TestSession sessionAfterReuse = (TestSession) writer.solaceSessionServiceWithProducer();
    assertNotSame(session0, sessionAfterReuse);
    assertNotSame(session1, sessionAfterReuse);
    assertFalse(sessionAfterReuse.closed.get());
    assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

    writer.teardown();
    assertTrue(sessionAfterReuse.closed.get());
    assertEquals(1, sessionAfterReuse.closeCount.get());
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void multiPoolIsolationByWriterTransformUuid() throws Exception {
    TestFactory sharedFactory = new TestFactory();
    UnboundedBatchedSolaceWriter writer1 =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/pool-1"),
            sharedFactory,
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    UnboundedBatchedSolaceWriter writer2 =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/pool-2"),
            sharedFactory,
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    try {
      writer1.setup();
      writer1.startBundle();
      TestSession session1 = (TestSession) writer1.solaceSessionServiceWithProducer();

      writer2.setup();
      writer2.startBundle();
      TestSession session2 = (TestSession) writer2.solaceSessionServiceWithProducer();

      assertNotSame(session1, session2);
      assertEquals(2, SolaceWriteSessionsHandler.activePoolCount());

      // Tearing down transform 1 closes its pool (2 -> 1) without interrupting transform 2.
      writer1.teardown();
      assertTrue(session1.closed.get());
      assertEquals(1, session1.closeCount.get());
      assertFalse(session2.closed.get());
      assertEquals(0, session2.closeCount.get());
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      writer2.addToCurrentBundle(record("W2"));
      List<String> results2 = new ArrayList<>();
      writer2.finishBundle(context(writer2, results2));
      assertEquals(Collections.singletonList("W2"), results2);

      // Tearing down transform 2 closes the remaining pool (1 -> 0).
      writer2.teardown();
      assertTrue(session2.closed.get());
      assertEquals(1, session2.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
    } finally {
      writer1.teardown();
      writer2.teardown();
    }
  }

  @Test(timeout = 30000)
  public void concurrentReleaseToZeroAndAcquireDoesNotCloseNewlyAcquiredSession() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      for (int i = 0; i < 200; i++) {
        UnboundedBatchedSolaceWriter a =
            new UnboundedBatchedSolaceWriter(
                r -> JCSMPFactory.onlyInstance().createTopic("test/race"),
                new TestFactory(),
                DeliveryMode.PERSISTENT,
                SubmissionMode.HIGHER_THROUGHPUT,
                1,
                false);
        UnboundedBatchedSolaceWriter b = SerializableUtils.clone(a);
        a.setup();
        a.startBundle();
        TestSession initialSession = (TestSession) a.solaceSessionServiceWithProducer();
        assertFalse(initialSession.closed.get());

        CyclicBarrier barrier = new CyclicBarrier(2);
        AtomicReference<@Nullable TestSession> sessionBRef = new AtomicReference<>();
        Future<?> acquiringB =
            executor.submit(
                () -> {
                  try {
                    barrier.await(5, TimeUnit.SECONDS);
                    b.setup();
                    b.startBundle();
                    sessionBRef.set((TestSession) b.solaceSessionServiceWithProducer());
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                });
        try {
          barrier.await(5, TimeUnit.SECONDS);
          a.teardown();
          acquiringB.get(5, TimeUnit.SECONDS);
          TestSession sessionB = sessionBRef.get();
          assertNotNull(sessionB);
          assertFalse(
              "Releasing A must never close newly acquired session B at iteration " + i,
              sessionB.closed.get());
          if (!sessionB.equals(initialSession)) {
            assertTrue(
                "Previous pool's session must be closed when B acquired a new pool at iteration "
                    + i,
                initialSession.closed.get());
            assertEquals(1, initialSession.closeCount.get());
          }
          assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());
        } finally {
          try {
            acquiringB.cancel(true);
            try {
              acquiringB.get(5, TimeUnit.SECONDS);
            } catch (Exception ignored) {
              // Ensure the worker thread exits before tearing down b.
            }
          } finally {
            a.teardown();
            b.teardown();
          }
        }
        assertTrue(initialSession.closed.get());
        assertEquals(1, initialSession.closeCount.get());
        TestSession sessionB = sessionBRef.get();
        if (sessionB != null && !sessionB.equals(initialSession)) {
          assertTrue(sessionB.closed.get());
          assertEquals(1, sessionB.closeCount.get());
        }
        assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
      }
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test(timeout = 30000)
  public void slowCloseDuringReleaseDoesNotBlockOrCloseNewlyAcquiredPool() throws Exception {
    CountDownLatch closeStarted = new CountDownLatch(1);
    CountDownLatch allowCloseToFinish = new CountDownLatch(1);
    AtomicInteger createdIndex = new AtomicInteger();

    UUID hookId = UUID.randomUUID();
    HookedFactory.HOOKS.put(
        hookId,
        () -> {
          if (createdIndex.getAndIncrement() == 0) {
            return new TestSession() {
              @Override
              public void close() {
                closeStarted.countDown();
                try {
                  assertTrue(allowCloseToFinish.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
                super.close();
              }
            };
          }
          return new TestSession();
        });

    ExecutorService executor = Executors.newSingleThreadExecutor();
    UnboundedBatchedSolaceWriter a =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/slow-close"),
            new HookedFactory(hookId),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    UnboundedBatchedSolaceWriter b = SerializableUtils.clone(a);
    Future<?> tearingDownA = null;
    try {
      a.setup();
      a.startBundle();
      TestSession session1 = (TestSession) a.solaceSessionServiceWithProducer();

      tearingDownA = executor.submit(a::teardown);
      assertTrue("A must enter slow session close", closeStarted.await(5, TimeUnit.SECONDS));

      // B must be able to acquire a fresh pool without blocking on A's slow closeAll().
      b.setup();
      b.startBundle();
      TestSession session2 = (TestSession) b.solaceSessionServiceWithProducer();
      assertNotSame(session1, session2);
      assertFalse(session2.closed.get());
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      allowCloseToFinish.countDown();
      tearingDownA.get(5, TimeUnit.SECONDS);

      assertTrue(session1.closed.get());
      assertEquals(1, session1.closeCount.get());
      assertFalse("A's slow close must never close B's new session", session2.closed.get());
      assertEquals(0, session2.closeCount.get());
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      b.teardown();
      assertTrue(session2.closed.get());
      assertEquals(1, session2.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
    } finally {
      allowCloseToFinish.countDown();
      if (tearingDownA != null) {
        tearingDownA.cancel(true);
      }
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      a.teardown();
      b.teardown();
      HookedFactory.HOOKS.remove(hookId);
    }
  }

  @Test(timeout = 30000)
  public void closeAllSessionsWhileFactoryCreateBlocksDoesNotOrphanSession() throws Exception {
    CountDownLatch createEntered = new CountDownLatch(1);
    CountDownLatch allowCreateToFinish = new CountDownLatch(1);
    AtomicReference<@Nullable TestSession> createdSessionRef = new AtomicReference<>();

    UUID hookId = UUID.randomUUID();
    HookedFactory.HOOKS.put(
        hookId,
        () -> {
          createEntered.countDown();
          try {
            assertTrue(allowCreateToFinish.await(5, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
          TestSession session = new TestSession();
          createdSessionRef.set(session);
          return session;
        });

    ExecutorService executor = Executors.newSingleThreadExecutor();
    UnboundedBatchedSolaceWriter a =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/create-race"),
            new HookedFactory(hookId),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    Future<?> creatingSession = null;
    try {
      a.setup();
      a.startBundle();
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      creatingSession = executor.submit(a::solaceSessionServiceWithProducer);
      assertTrue("Worker must enter factory.create()", createEntered.await(5, TimeUnit.SECONDS));

      // Close all sessions while factory.create() is still blocked inside computeIfAbsent.
      SolaceWriteSessionsHandler.closeAllSessions();
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());

      allowCreateToFinish.countDown();
      Future<?> futureToAwait = creatingSession;
      ExecutionException thrown =
          assertThrows(ExecutionException.class, () -> futureToAwait.get(5, TimeUnit.SECONDS));
      assertTrue(
          "Expected IllegalStateException for closed pool, got: " + thrown.getCause(),
          thrown.getCause() instanceof IllegalStateException);

      TestSession createdSession = createdSessionRef.get();
      assertNotNull(createdSession);
      assertTrue(
          "Session created while pool was closing must be drained and closed",
          createdSession.closed.get());
      assertEquals(1, createdSession.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
    } finally {
      allowCreateToFinish.countDown();
      if (creatingSession != null) {
        creatingSession.cancel(true);
      }
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      a.teardown();
      HookedFactory.HOOKS.remove(hookId);
    }
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void staleDoFnTeardownAfterCloseAllSessionsDoesNotCloseSiblingNewPool() {
    UnboundedBatchedSolaceWriter a =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/stale-teardown"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    UnboundedBatchedSolaceWriter b = SerializableUtils.clone(a);
    try {
      a.setup();
      a.startBundle();
      TestSession sessionA = (TestSession) a.solaceSessionServiceWithProducer();
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      SolaceWriteSessionsHandler.closeAllSessions();
      assertTrue(sessionA.closed.get());
      assertEquals(1, sessionA.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());

      b.setup();
      b.startBundle();
      TestSession sessionB = (TestSession) b.solaceSessionServiceWithProducer();
      assertNotSame(sessionA, sessionB);
      assertFalse(sessionB.closed.get());
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      // Stale teardown of A must not release or close B's new pool.
      a.teardown();
      assertFalse(sessionB.closed.get());
      assertEquals(0, sessionB.closeCount.get());
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      b.teardown();
      assertTrue(sessionB.closed.get());
      assertEquals(1, sessionB.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
    } finally {
      a.teardown();
      b.teardown();
    }
  }

  @Test(timeout = 30000)
  public void getInitializedProducerFailureClosesCreatedSessionAndTeardownCleansPool() {
    AtomicReference<@Nullable TestSession> createdSessionRef = new AtomicReference<>();
    UUID hookId = UUID.randomUUID();
    HookedFactory.HOOKS.put(
        hookId,
        () -> {
          TestSession failingSession =
              new TestSession() {
                @Override
                public MessageProducer getInitializedProducer(SubmissionMode mode) {
                  throw new IllegalStateException("producer init failed");
                }

                @Override
                public void close() {
                  super.close();
                  throw new RuntimeException("close secondary failure");
                }
              };
          createdSessionRef.set(failingSession);
          return failingSession;
        });

    UnboundedBatchedSolaceWriter writer =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/producer-init-fail"),
            new HookedFactory(hookId),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    try {
      writer.setup();
      writer.startBundle();
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      IllegalStateException thrown =
          assertThrows(IllegalStateException.class, writer::solaceSessionServiceWithProducer);
      assertEquals("producer init failed", thrown.getMessage());
      assertEquals(1, thrown.getSuppressed().length);
      assertEquals("close secondary failure", thrown.getSuppressed()[0].getMessage());

      TestSession createdSession = createdSessionRef.get();
      assertNotNull(createdSession);
      assertTrue(createdSession.closed.get());
      assertEquals(1, createdSession.closeCount.get());
    } finally {
      writer.teardown();
      HookedFactory.HOOKS.remove(hookId);
    }
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void factoryCreateFailureLeavesEmptyPoolCleanedUpOnTeardown() {
    UUID hookId = UUID.randomUUID();
    HookedFactory.HOOKS.put(
        hookId,
        () -> {
          throw new IllegalStateException("factory create failed");
        });
    UnboundedBatchedSolaceWriter writer =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/factory-create-fail"),
            new HookedFactory(hookId),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    try {
      writer.setup();
      writer.startBundle();
      assertEquals(1, SolaceWriteSessionsHandler.activePoolCount());

      IllegalStateException thrown =
          assertThrows(IllegalStateException.class, writer::solaceSessionServiceWithProducer);
      assertEquals("factory create failed", thrown.getMessage());
    } finally {
      writer.teardown();
      HookedFactory.HOOKS.remove(hookId);
    }
    assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
  }

  @Test(timeout = 30000)
  public void sessionPoolCloseAllResilienceWhenOneSessionCloseThrows() {
    AtomicInteger createdIndex = new AtomicInteger();
    UUID hookId = UUID.randomUUID();
    HookedFactory.HOOKS.put(
        hookId,
        () -> {
          if (createdIndex.getAndIncrement() == 0) {
            return new TestSession() {
              @Override
              public void close() {
                super.close();
                throw new RuntimeException("close boom");
              }
            };
          }
          return new TestSession();
        });

    UnboundedBatchedSolaceWriter writer =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/close-resilience"),
            new HookedFactory(hookId),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    try {
      writer.setup();
      writer.startBundle();
      TestSession session0 = (TestSession) writer.solaceSessionServiceWithProducer();
      writer.startBundle();
      TestSession session1 = (TestSession) writer.solaceSessionServiceWithProducer();
      assertNotSame(session0, session1);

      writer.teardown();
      assertTrue(session0.closed.get());
      assertTrue(session1.closed.get());
      assertEquals(1, session0.closeCount.get());
      assertEquals(1, session1.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
    } finally {
      writer.teardown();
      HookedFactory.HOOKS.remove(hookId);
    }
  }

  @Test(timeout = 30000)
  public void closeAllSessionsClosesAllPoolsResilientlyAndMakesSubsequentTeardownNoOp() {
    AtomicInteger createdIndex = new AtomicInteger();
    UUID hookId = UUID.randomUUID();
    HookedFactory.HOOKS.put(
        hookId,
        () -> {
          if (createdIndex.getAndIncrement() == 0) {
            return new TestSession() {
              @Override
              public void close() {
                super.close();
                throw new RuntimeException("closeAllSessions boom");
              }
            };
          }
          return new TestSession();
        });

    UnboundedBatchedSolaceWriter writer1 =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/close-all-1"),
            new HookedFactory(hookId),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            2,
            false);
    UnboundedBatchedSolaceWriter writer2 =
        new UnboundedBatchedSolaceWriter(
            r -> JCSMPFactory.onlyInstance().createTopic("test/close-all-2"),
            new TestFactory(),
            DeliveryMode.PERSISTENT,
            SubmissionMode.HIGHER_THROUGHPUT,
            1,
            false);
    try {
      writer1.setup();
      writer1.startBundle();
      TestSession w1s0 = (TestSession) writer1.solaceSessionServiceWithProducer();
      writer1.startBundle();
      TestSession w1s1 = (TestSession) writer1.solaceSessionServiceWithProducer();

      writer2.setup();
      writer2.startBundle();
      TestSession w2s0 = (TestSession) writer2.solaceSessionServiceWithProducer();

      assertEquals(2, SolaceWriteSessionsHandler.activePoolCount());

      SolaceWriteSessionsHandler.closeAllSessions();
      assertTrue(w1s0.closed.get());
      assertTrue(w1s1.closed.get());
      assertTrue(w2s0.closed.get());
      assertEquals(1, w1s0.closeCount.get());
      assertEquals(1, w1s1.closeCount.get());
      assertEquals(1, w2s0.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());

      writer1.teardown();
      writer2.teardown();
      assertEquals(1, w1s0.closeCount.get());
      assertEquals(1, w1s1.closeCount.get());
      assertEquals(1, w2s0.closeCount.get());
      assertEquals(0, SolaceWriteSessionsHandler.activePoolCount());
    } finally {
      writer1.teardown();
      writer2.teardown();
      HookedFactory.HOOKS.remove(hookId);
    }
  }

  @SuppressWarnings("nullness")
  private static ValueState<Integer> dummyValueState() {
    return new ValueState<Integer>() {
      private Integer value;

      @Override
      public void write(Integer input) {
        this.value = input;
      }

      @Override
      public Integer read() {
        return value;
      }

      @Override
      public ValueState<Integer> readLater() {
        return this;
      }

      @Override
      public void clear() {
        this.value = null;
      }
    };
  }

  private static Solace.Record record(String id) {
    return Solace.Record.builder().setMessageId(id).setPayload(new byte[0]).build();
  }

  @SuppressWarnings("nullness")
  private static DoFn<KV<Integer, Solace.Record>, Solace.PublishResult>.FinishBundleContext context(
      UnboundedSolaceWriter writer, List<String> results) {
    DoFn<KV<Integer, Solace.Record>, Solace.PublishResult> fn = writer;
    return fn.new FinishBundleContext() {
      @Override
      public PipelineOptions getPipelineOptions() {
        return null;
      }

      @Override
      public void output(Solace.PublishResult value, Instant timestamp, BoundedWindow window) {
        results.add(value.getMessageId());
      }

      @Override
      public <T> void output(TupleTag<T> tag, T value, Instant timestamp, BoundedWindow window) {
        results.add(((Solace.PublishResult) value).getMessageId());
      }
    };
  }

  private static class HookedFactory extends SessionServiceFactory {
    static final ConcurrentHashMap<UUID, Supplier<SessionService>> HOOKS =
        new ConcurrentHashMap<>();

    private final UUID hookId;

    HookedFactory(UUID hookId) {
      this.hookId = hookId;
    }

    @Override
    public SessionService create() {
      Supplier<SessionService> hook = HOOKS.get(hookId);
      if (hook == null) {
        throw new IllegalStateException("Missing hook for " + hookId);
      }
      return hook.get();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return other instanceof HookedFactory && hookId.equals(((HookedFactory) other).hookId);
    }

    @Override
    public int hashCode() {
      return hookId.hashCode();
    }
  }

  private static class TestFactory extends SessionServiceFactory {
    @Override
    public SessionService create() {
      return new TestSession();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return other instanceof TestFactory;
    }

    @Override
    public int hashCode() {
      return TestFactory.class.hashCode();
    }
  }

  private static class TestSession extends SessionService {
    final PublishResultHandler handler = new PublishResultHandler();
    final CountDownLatch bSent = new CountDownLatch(1);
    final CountDownLatch bAcked = new CountDownLatch(1);
    final CountDownLatch aFinished = new CountDownLatch(1);
    final AtomicBoolean closed = new AtomicBoolean(false);
    final AtomicInteger closeCount = new AtomicInteger();
    final List<String> ackedIds = new CopyOnWriteArrayList<>();
    final MessageProducer producer =
        new SolaceMessageProducer(
            (XMLMessageProducer)
                Proxy.newProxyInstance(
                    XMLMessageProducer.class.getClassLoader(),
                    new Class<?>[] {XMLMessageProducer.class},
                    (proxy, method, args) -> {
                      if (method.getName().equals("sendMultiple")) {
                        if (closed.get()) {
                          throw new JCSMPException("Session is closed");
                        }
                        JCSMPSendMultipleEntry[] entries = (JCSMPSendMultipleEntry[]) args[0];
                        int offset = (Integer) args[1];
                        int length = (Integer) args[2];
                        for (int i = offset; i < offset + length; i++) {
                          XMLMessage message = entries[i].getMessage();
                          String id = message.getApplicationMessageId();
                          if (id.equals("B_REBALANCE")) {
                            bSent.countDown();
                            assertTrue(aFinished.await(5, TimeUnit.SECONDS));
                            if (!closed.get()) {
                              handler.responseReceivedEx(message.getCorrelationKey());
                              ackedIds.add(id);
                            }
                          } else {
                            if (!closed.get()) {
                              handler.responseReceivedEx(message.getCorrelationKey());
                              ackedIds.add(id);
                            }
                            if (id.equals("B")) {
                              bAcked.countDown();
                              assertTrue(aFinished.await(5, TimeUnit.SECONDS));
                            }
                          }
                        }
                        return length;
                      }
                      if (method.getName().equals("send")) {
                        if (closed.get()) {
                          throw new JCSMPException("Session is closed");
                        }
                        XMLMessage message = (XMLMessage) args[0];
                        String id = message.getApplicationMessageId();
                        if (id.equals("B_REBALANCE")) {
                          bSent.countDown();
                          assertTrue(aFinished.await(5, TimeUnit.SECONDS));
                          if (!closed.get()) {
                            handler.responseReceivedEx(message.getCorrelationKey());
                            ackedIds.add(id);
                          }
                        } else {
                          if (!closed.get()) {
                            handler.responseReceivedEx(message.getCorrelationKey());
                            ackedIds.add(id);
                          }
                          if (id.equals("B")) {
                            bAcked.countDown();
                            assertTrue(aFinished.await(5, TimeUnit.SECONDS));
                          }
                        }
                        return null;
                      }
                      if (method.getName().equals("isClosed")) {
                        return closed.get();
                      }
                      if (method.getName().equals("close")) {
                        closed.set(true);
                        return null;
                      }
                      throw new UnsupportedOperationException(method.getName());
                    }));

    @Override
    public void connect() {}

    @Override
    public void close() {
      closed.set(true);
      closeCount.incrementAndGet();
    }

    @Override
    public MessageReceiver getReceiver() {
      throw new UnsupportedOperationException();
    }

    @Override
    public MessageProducer getInitializedProducer(SubmissionMode mode) {
      return producer;
    }

    @Override
    public JCSMPProperties getSessionProperties() {
      return new JCSMPProperties();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return this == other;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }
  }
}
