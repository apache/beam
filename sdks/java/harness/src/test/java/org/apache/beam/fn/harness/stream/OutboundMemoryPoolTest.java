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
package org.apache.beam.fn.harness.stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.beam.fn.harness.stream.OutboundMemoryPool.StreamHandle;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.Elements;
import org.apache.beam.model.fnexecution.v1.BeamFnDataGrpc;
import org.apache.beam.sdk.fn.stream.AdvancingPhaser;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.CallOptions;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Channel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientInterceptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Metadata;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.MethodDescriptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link OutboundMemoryPool}. */
@RunWith(JUnit4.class)
public class OutboundMemoryPoolTest {

  private static final int MIB = 1024 * 1024;

  @Test
  public void testSingleStreamPoolAccountingAndPartialRelease() {
    OutboundMemoryPool pool = new OutboundMemoryPool(100L * MIB);
    assertEquals(MIB, pool.getPerStreamReservedBytes());

    AtomicInteger wakeups = new AtomicInteger();
    StreamHandle s1 = pool.newStreamHandle(wakeups::incrementAndGet);
    s1.register();

    assertEquals(1, pool.getActiveStreamCount());
    assertEquals(99L * MIB, pool.getCommonPoolCapacity());
    assertEquals(49L * MIB, pool.getSoftReservePerStream());
    assertEquals(50L * MIB, pool.getSlopCapacity());

    // Single stream can borrow the full 99 MiB (49 MiB soft-reserve + 50 MiB slop).
    long borrowed = drainAcquireAll(s1);
    assertEquals(99L * MIB, borrowed);
    assertEquals(99L * MIB, pool.getTotalBorrowed());
    assertEquals(50L * MIB, pool.getSlopUsed());
    assertEquals(0L, s1.tryAcquireChunk());

    // Partial release of 10 MiB reduces slopUsed from 50 MiB to 40 MiB and wakes s1.
    s1.releaseBytes(10L * MIB);
    assertEquals(89L * MIB, pool.getTotalBorrowed());
    assertEquals(40L * MIB, pool.getSlopUsed());
    assertEquals(1, wakeups.get());

    // Release 60 MiB crossing below softReservePerStream (49 MiB) zeroes slopUsed cleanly.
    s1.releaseBytes(60L * MIB);
    assertEquals(29L * MIB, pool.getTotalBorrowed());
    assertEquals(0L, pool.getSlopUsed());

    // Remaining release returns to 0.
    s1.releaseBytes(29L * MIB);
    assertEquals(0L, pool.getTotalBorrowed());
    assertEquals(0L, pool.getSlopUsed());
    assertEquals(0L, s1.getBorrowedBytes());
  }

  @Test
  public void testTwoStreamsSoftReserveProtectedFromSlopTaker() {
    OutboundMemoryPool pool = new OutboundMemoryPool(100L * MIB);
    AtomicInteger wakeups1 = new AtomicInteger();
    AtomicInteger wakeups2 = new AtomicInteger();
    StreamHandle s1 = pool.newStreamHandle(wakeups1::incrementAndGet);
    StreamHandle s2 = pool.newStreamHandle(wakeups2::incrementAndGet);
    s1.register();
    s2.register();

    // N=2: 2 MiB reserved, 98 MiB common pool -> 24 MiB soft-reserve each (25 MiB total), 50 MiB
    // slop.
    assertEquals(98L * MIB, pool.getCommonPoolCapacity());
    assertEquals(24L * MIB, pool.getSoftReservePerStream());
    assertEquals(50L * MIB, pool.getSlopCapacity());

    // Stream 1 takes its 24 MiB soft-reserve + all 50 MiB slop = 74 MiB, then blocks.
    assertEquals(74L * MIB, drainAcquireAll(s1));
    assertEquals(0L, s1.tryAcquireChunk());
    assertEquals(50L * MIB, pool.getSlopUsed());

    // Stream 2 still gets its full 24 MiB soft-reserve even though Stream 1 took all slop.
    assertEquals(24L * MIB, drainAcquireAll(s2));
    assertEquals(98L * MIB, pool.getTotalBorrowed());
    // Stream 2 now blocks waiting for slop.
    assertEquals(0L, s2.tryAcquireChunk());

    // When Stream 1 incrementally releases 10 MiB (out of its 50 MiB slop), Stream 2 is woken
    // immediately and can claim that 10 MiB without waiting for Stream 1 to drain completely!
    s1.releaseBytes(10L * MIB);
    assertEquals(1, wakeups2.get());
    assertEquals(88L * MIB, pool.getTotalBorrowed());
    assertEquals(40L * MIB, pool.getSlopUsed());
    assertEquals(10L * MIB, drainAcquireAll(s2));

    // Releasing the rest of Stream 1 frees the remaining 40 MiB slop for Stream 2.
    s1.releaseBytes(64L * MIB);
    assertEquals(34L * MIB, pool.getTotalBorrowed());
    assertEquals(10L * MIB, pool.getSlopUsed());
    assertEquals(40L * MIB, drainAcquireAll(s2));
    assertEquals(74L * MIB, s2.getBorrowedBytes());
  }

  @Test
  public void testManyStreamsExceedingTotalStillReservePerStreamAndZeroPool() {
    OutboundMemoryPool pool = new OutboundMemoryPool(100L * MIB);
    List<StreamHandle> handles = new ArrayList<>();
    for (int i = 0; i < 150; i++) {
      StreamHandle handle = pool.newStreamHandle(() -> {});
      handle.register();
      handles.add(handle);
    }

    assertEquals(150, pool.getActiveStreamCount());
    assertEquals(MIB, pool.getPerStreamReservedBytes());
    assertEquals(0L, pool.getCommonPoolCapacity());
    assertEquals(0L, pool.getSoftReservePerStream());
    assertEquals(0L, pool.getSlopCapacity());
    assertEquals(0L, handles.get(0).tryAcquireChunk());

    // Unregistering 101 streams (back down to N=50) restores 50 MiB slop and wakes waiters.
    AtomicInteger woken = new AtomicInteger();
    StreamHandle waiter = pool.newStreamHandle(woken::incrementAndGet);
    waiter.register();
    assertEquals(0L, waiter.tryAcquireChunk());

    for (int i = 0; i < 101; i++) {
      handles.get(i).unregister();
    }
    assertEquals(50, pool.getActiveStreamCount());
    assertEquals(50L * MIB, pool.getCommonPoolCapacity());
    assertEquals(0L, pool.getSoftReservePerStream());
    assertEquals(50L * MIB, pool.getSlopCapacity());
    assertTrue(woken.get() >= 1);
    assertEquals(50L * MIB, drainAcquireAll(waiter));
  }

  @Test
  public void testDynamicStreamJoinAndUnregisterReleasesMemoryAndWakesWaiter() {
    OutboundMemoryPool pool = new OutboundMemoryPool(100L * MIB);
    StreamHandle s1 = pool.newStreamHandle(() -> {});
    s1.register();
    assertEquals(99L * MIB, drainAcquireAll(s1));

    // Second stream joins while Stream 1 already holds 99 MiB (> new 98 MiB common pool).
    AtomicInteger wakeups2 = new AtomicInteger();
    StreamHandle s2 = pool.newStreamHandle(wakeups2::incrementAndGet);
    s2.register();
    assertEquals(98L * MIB, pool.getCommonPoolCapacity());
    assertEquals(0L, s2.tryAcquireChunk());

    // Stream 1 closes/cancels -> releases 99 MiB, N drops back to 1, wakes Stream 2.
    s1.unregister();
    assertEquals(1, pool.getActiveStreamCount());
    assertEquals(0L, pool.getTotalBorrowed());
    assertEquals(1, wakeups2.get());
    assertEquals(99L * MIB, drainAcquireAll(s2));
  }

  @Test
  public void testPoolExceedingMaxIntUsesLongAccounting() {
    long threeGiB = 3L * 1024 * MIB;
    OutboundMemoryPool pool = new OutboundMemoryPool(threeGiB);
    StreamHandle s1 = pool.newStreamHandle(() -> {});
    s1.register();

    // A single stream can borrow the entire common pool (3 GiB - 1 MiB) using long accounting.
    long expectedCommonPool = threeGiB - MIB;
    assertEquals(expectedCommonPool, drainAcquireAll(s1));
    assertEquals(0L, s1.tryAcquireChunk());

    // Releasing s1 and registering a second stream splits soft-reserves + slop across 3 GiB.
    s1.releaseBytes(expectedCommonPool);
    StreamHandle s2 = pool.newStreamHandle(() -> {});
    s2.register();
    assertEquals(threeGiB - 2L * MIB, pool.getCommonPoolCapacity());
    assertEquals(threeGiB / 4L - MIB, pool.getSoftReservePerStream());
    assertEquals(threeGiB / 2L, pool.getSlopCapacity());
  }

  @Test
  public void testSmallTotalAtOrBelowReservedReturnsUnwrappedDelegate() {
    OutboundMemoryPool pool = new OutboundMemoryPool(512L * 1024);
    assertEquals(512 * 1024, pool.getPerStreamReservedBytes());
    ClientInterceptor interceptor = pool.newInterceptor();

    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    assertEquals(1, createdCalls.size());
    assertTrue(
        "Expected bare delegate without PooledClientCall wrapper when total <= reserved",
        call == createdCalls.get(0));
    assertEquals(
        Integer.valueOf(512 * 1024), createdCalls.get(0).callOptions.getOnReadyThreshold());
  }

  @Test
  public void testPooledClientCallFastPathBackpressureAndCleanup() {
    OutboundMemoryPool pool = new OutboundMemoryPool(6L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();

    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    // Unstarted call must not register in pool.
    interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    assertEquals(0, pool.getActiveStreamCount());
    assertEquals(Integer.valueOf(MIB), createdCalls.get(0).callOptions.getOnReadyThreshold());

    // Start two streams (total=6 MiB, R=1 MiB -> commonPool=4 MiB, softReserve=0.5 MiB each,
    // slop=3 MiB).
    ClientCall<Elements, Elements> call1 =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake1 = createdCalls.get(1);
    AtomicInteger call1OnReady = new AtomicInteger();
    call1.start(countingListener(call1OnReady), new Metadata());

    ClientCall<Elements, Elements> call2 =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake2 = createdCalls.get(2);
    AtomicInteger call2OnReady = new AtomicInteger();
    call2.start(countingListener(call2OnReady), new Metadata());

    assertEquals(2, pool.getActiveStreamCount());

    // Before initial onReady / delegate ready, isReady must be false (waits for stream allocation).
    fake1.ready = false;
    assertFalse(call1.isReady());

    // Simulate HTTP/2 stream allocation ready callback.
    fake1.ready = true;
    fake1.listener.onReady();
    fake2.ready = true;
    fake2.listener.onReady();

    // Fast path: while delegate is ready, sending small messages goes directly to delegate and
    // borrows nothing from the pool.
    Elements smallMsg = createElements("fast", 1024);
    assertTrue(call1.isReady());
    call1.sendMessage(smallMsg);
    assertEquals(1, fake1.sentMessages.size());
    assertEquals(0L, pool.getTotalBorrowed());

    // Backpressure path on call1: delegate becomes not-ready (> 1 MiB queued in gRPC).
    // Call 1 buffers into overflowQueue up to its 0.5 MiB soft-reserve + 3 MiB slop = 3.5 MiB.
    fake1.ready = false;
    int call1Queued = 0;
    while (call1.isReady()) {
      call1.sendMessage(createElements("c1-" + call1Queued, 512 * 1024));
      call1Queued++;
      assertTrue("Expected call1 to eventually block", call1Queued < 20);
    }
    assertTrue("Expected call1 to buffer ~3.5 MiB (at least 6 x 512 KiB)", call1Queued >= 6);
    assertEquals(
        "Queued messages must not be pushed to non-ready delegate", 1, fake1.sentMessages.size());
    assertTrue(pool.getTotalBorrowed() >= 3L * MIB);

    // Call 2 still gets its 0.5 MiB soft-reserve while call1 is blocked!
    fake2.ready = false;
    assertTrue(call2.isReady());
    call2.sendMessage(createElements("c2-0", 512 * 1024));
    assertFalse(call2.isReady());
    assertEquals(0, fake2.sentMessages.size());

    // When call1 drains below 1 MiB, onReady flushes call1's overflowQueue in FIFO order, releases
    // its borrowed bytes, and wakes call2!
    int call2WakeupsBefore = call2OnReady.get();
    fake1.ready = true;
    fake1.listener.onReady();
    assertEquals(1 + call1Queued, fake1.sentMessages.size());
    for (int i = 0; i < call1Queued; i++) {
      assertEquals("c1-" + i, fake1.sentMessages.get(1 + i).getData(0).getInstructionId());
    }
    assertTrue(call2OnReady.get() > call2WakeupsBefore);
    assertTrue(call2.isReady());

    // Closing/cancelling unregisters both streams and clears all borrowed bytes.
    call1.cancel("done", null);
    fake2.listener.onClose(Status.OK, new Metadata());
    assertEquals(0, pool.getActiveStreamCount());
    assertEquals(0L, pool.getTotalBorrowed());
    assertFalse(call1.isReady());
    assertFalse(call2.isReady());
  }

  @Test
  public void testIncrementalDrainFifoOrderingAndDeferredHalfClose() {
    // Verify that when a stream is full at pool capacity and the transport drains only 1 message
    // at a time (toggling delegate.isReady() true for 1 message then false again), pool bytes are
    // released incrementally without waiting for the entire buffer to drain down to 1 MiB.
    OutboundMemoryPool pool = new OutboundMemoryPool(3L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();

    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake = createdCalls.get(0);
    AtomicInteger onReadyCount = new AtomicInteger();
    call.start(countingListener(onReadyCount), new Metadata());

    fake.ready = true;
    fake.listener.onReady();

    // Fill the 2 MiB common pool with 512 KiB messages (4 messages) while delegate is not ready.
    fake.ready = false;
    int sent = 0;
    while (call.isReady()) {
      call.sendMessage(createElements("m-" + sent, 512 * 1024));
      sent++;
      assertTrue(sent < 10);
    }
    assertEquals(4, sent);
    assertFalse(call.isReady());
    assertEquals(0, fake.sentMessages.size());

    // Simulate gRPC draining just enough for ONE 512 KiB message before turning not-ready again.
    fake.notReadyAfterNextSend = true;
    fake.ready = true;
    int wakeupsBefore = onReadyCount.get();
    fake.listener.onReady();

    // Exactly 1 message drained in FIFO order, freeing ~512 KiB and immediately unblocking sender!
    assertEquals(1, fake.sentMessages.size());
    assertEquals("m-0", fake.sentMessages.get(0).getData(0).getInstructionId());
    assertTrue(onReadyCount.get() > wakeupsBefore);
    assertTrue("Expected sender to unblock immediately after 1 message drained", call.isReady());

    // Sender queues one more message ("m-4"), then calls halfClose() while overflow is non-empty.
    call.sendMessage(createElements("m-4", 512 * 1024));
    call.halfClose();
    assertFalse(
        "halfClose() must be deferred until overflowQueue finishes draining", fake.halfClosed);

    // Draining the remaining queued messages delivers them in strict FIFO order and then
    // invokes delegate.halfClose() and returns all borrowed bytes to 0.
    fake.notReadyAfterNextSend = false;
    fake.ready = true;
    fake.listener.onReady();

    assertEquals(5, fake.sentMessages.size());
    for (int i = 0; i < 5; i++) {
      assertEquals("m-" + i, fake.sentMessages.get(i).getData(0).getInstructionId());
    }
    assertTrue("Expected deferred halfClose() after overflowQueue drained", fake.halfClosed);
    assertEquals(0L, pool.getTotalBorrowed());
  }

  @Test
  public void testOversizedFastPathMessageAccountedUntilDelegateReady() {
    OutboundMemoryPool pool = new OutboundMemoryPool(6L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake = createdCalls.get(0);
    call.start(countingListener(new AtomicInteger()), new Metadata());

    fake.ready = true;
    fake.listener.onReady();

    // A 1 MiB payload whose serialized framing exceeds 1 MiB by only a few bytes (<
    // MIN_CHUNK_BYTES)
    // stays on the fast path without borrowing from the pool.
    fake.notReadyAfterNextSend = true;
    assertTrue(call.isReady());
    call.sendMessage(createElements("one-mib", MIB));
    assertEquals(1, fake.sentMessages.size());
    assertEquals(0L, pool.getTotalBorrowed());

    // Send a 3 MiB message while delegate is ready; delegate immediately turns not-ready.
    fake.ready = true;
    fake.listener.onReady();
    assertTrue(call.isReady());
    call.sendMessage(createElements("big", 3 * MIB));
    assertEquals(2, fake.sentMessages.size());
    // Excess over 1 MiB reserved (~2 MiB) must be accounted in the pool while in flight.
    assertTrue(pool.getTotalBorrowed() >= 2L * MIB);

    // Once delegate drains and becomes ready again, the oversized excess is released.
    fake.notReadyAfterNextSend = false;
    fake.ready = true;
    fake.listener.onReady();
    assertEquals(0L, pool.getTotalBorrowed());
  }

  @Test
  public void testLargeMessagesPipelineIntoDelegateAndAccountPoolBytes() {
    // 1 MiB messages exceed 75% of the 1 MiB per-stream threshold, so up to
    // MAX_PIPELINED_LARGE_MESSAGES extra messages pipeline directly into delegate while accounted
    // in the pool, and overflow beyond that queues.
    int maxPipelined = OutboundMemoryPool.MAX_PIPELINED_LARGE_MESSAGES;
    OutboundMemoryPool pool = new OutboundMemoryPool((maxPipelined + 5L) * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake = createdCalls.get(0);
    call.start(countingListener(new AtomicInteger()), new Metadata());

    fake.ready = true;
    fake.listener.onReady();

    // Message 0 sent on fast path while ready; delegate turns not-ready.
    fake.notReadyAfterNextSend = true;
    assertTrue(call.isReady());
    call.sendMessage(createElements("lg-0", MIB));
    assertEquals(1, fake.sentMessages.size());

    // Messages 1..maxPipelined pipeline directly into delegate.
    for (int i = 1; i <= maxPipelined; i++) {
      assertTrue(call.isReady());
      call.sendMessage(createElements("lg-" + i, MIB));
    }
    assertEquals(1 + maxPipelined, fake.sentMessages.size());
    assertTrue(pool.getTotalBorrowed() >= (long) maxPipelined * MIB);

    // Next message exceeds the pipeline cap and queues in overflowQueue without pushing to
    // delegate.
    assertTrue(call.isReady());
    call.sendMessage(createElements("lg-" + (maxPipelined + 1), MIB));
    assertEquals(1 + maxPipelined, fake.sentMessages.size());

    // Once delegate becomes ready, queued message drains in order and all borrowed bytes return to
    // 0.
    fake.notReadyAfterNextSend = false;
    fake.ready = true;
    fake.listener.onReady();
    assertEquals(2 + maxPipelined, fake.sentMessages.size());
    for (int i = 0; i < 2 + maxPipelined; i++) {
      assertEquals("lg-" + i, fake.sentMessages.get(i).getData(0).getInstructionId());
    }
    assertEquals(0L, pool.getTotalBorrowed());
  }

  @Test
  public void testConcurrentOnReadyAndCrossStreamWakeupsSerializeAdvancingPhaser()
      throws Exception {
    // Regression test: AdvancingPhaser(1) throws IllegalStateException if arrive() is called
    // concurrently from two threads (e.g., stream A's gRPC onReady() racing with a cross-stream
    // pool wakeup triggered by stream B draining). Verify PooledClientCall serializes all
    // listener.onReady() invocations.
    OutboundMemoryPool pool = new OutboundMemoryPool(4L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    int numStreams = 4;
    List<ClientCall<Elements, Elements>> calls = new ArrayList<>();
    List<FakeClientCall> fakes = new ArrayList<>();
    AtomicReference<Throwable> errorRef = new AtomicReference<>();

    for (int i = 0; i < numStreams; i++) {
      AdvancingPhaser phaser = new AdvancingPhaser(1);
      ClientCall<Elements, Elements> call =
          interceptor.interceptCall(
              BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
      FakeClientCall fake = createdCalls.get(i);
      call.start(
          new ClientCall.Listener<Elements>() {
            @Override
            public void onReady() {
              try {
                phaser.arrive();
              } catch (Throwable t) {
                errorRef.compareAndSet(null, t);
              }
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
              phaser.forceTermination();
            }
          },
          new Metadata());
      fake.ready = true;
      fake.listener.onReady();
      calls.add(call);
      fakes.add(fake);
    }

    Elements chunk = createElements("stress", 512 * 1024);
    CountDownLatch startLatch = new CountDownLatch(1);
    List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < numStreams; i++) {
      final int idx = i;
      Thread sender =
          new Thread(
              () -> {
                try {
                  startLatch.await();
                  FakeClientCall fake = fakes.get(idx);
                  ClientCall<Elements, Elements> call = calls.get(idx);
                  for (int iter = 0; iter < 500 && errorRef.get() == null; iter++) {
                    fake.ready = false;
                    if (call.isReady()) {
                      call.sendMessage(chunk);
                    }
                    fake.ready = true;
                    fake.listener.onReady();
                  }
                } catch (Throwable t) {
                  errorRef.compareAndSet(null, t);
                }
              });
      Thread onReadySpammer =
          new Thread(
              () -> {
                try {
                  startLatch.await();
                  FakeClientCall fake = fakes.get(idx);
                  for (int iter = 0; iter < 2000 && errorRef.get() == null; iter++) {
                    fake.listener.onReady();
                  }
                } catch (Throwable t) {
                  errorRef.compareAndSet(null, t);
                }
              });
      threads.add(sender);
      threads.add(onReadySpammer);
      sender.start();
      onReadySpammer.start();
    }
    startLatch.countDown();
    for (Thread t : threads) {
      t.join(TimeUnit.SECONDS.toMillis(15));
    }
    for (int i = 0; i < numStreams; i++) {
      fakes.get(i).listener.onClose(Status.OK, new Metadata());
    }
    if (errorRef.get() != null) {
      throw new AssertionError("Concurrent onReady failed", errorRef.get());
    }
    assertEquals(0, pool.getActiveStreamCount());
    assertEquals(0L, pool.getTotalBorrowed());
  }

  @Test
  public void testMultiBatchDrainNeverStrandsMessagesWhenSenderAcquiresSendLock() {
    // Regression test: when more than MAX_DRAIN_BATCH_MESSAGES (1024) small messages are queued
    // and delegate becomes ready, a sender calling isReady()/sendMessage() must continue draining
    // via drainRequested instead of leaving remaining messages stranded while delegate.isReady()
    // stays true.
    OutboundMemoryPool pool = new OutboundMemoryPool(10L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake = createdCalls.get(0);
    call.start(countingListener(new AtomicInteger()), new Metadata());

    fake.ready = true;
    fake.listener.onReady();

    // Queue 1500 small messages (> 1024 batch limit) while delegate is not ready.
    fake.ready = false;
    int queuedCount = 1500;
    for (int i = 0; i < queuedCount; i++) {
      assertTrue(call.isReady());
      call.sendMessage(createElements("q-" + i, 64));
    }
    assertEquals(0, fake.sentMessages.size());

    // Delegate becomes ready, and sender calls sendMessage() directly (as if it stole sendLock
    // between tryDrainOverflow() batches). All queued messages plus the new message must drain.
    fake.ready = true;
    call.sendMessage(createElements("q-" + queuedCount, 64));
    assertEquals(queuedCount + 1, fake.sentMessages.size());
    for (int i = 0; i <= queuedCount; i++) {
      assertEquals("q-" + i, fake.sentMessages.get(i).getData(0).getInstructionId());
    }
    assertEquals(0L, pool.getTotalBorrowed());
  }

  @Test
  public void testHalfCloseReleasesLocalCreditAndPostHalfCloseInFlightBytes() {
    // Regression test: real gRPC ClientCallImpl.isReady() permanently returns false once
    // halfClose() is called. Verify both unused localCreditRemaining and inFlightPoolBytes are
    // still released back to the pool and waiting streams are woken.
    OutboundMemoryPool pool = new OutboundMemoryPool(6L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call1 =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake1 = createdCalls.get(0);
    call1.start(countingListener(new AtomicInteger()), new Metadata());
    fake1.ready = true;
    fake1.listener.onReady();

    ClientCall<Elements, Elements> call2 =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake2 = createdCalls.get(1);
    AtomicInteger call2Wakeups = new AtomicInteger();
    call2.start(countingListener(call2Wakeups), new Metadata());
    fake2.ready = true;
    fake2.listener.onReady();

    // Send an oversized 3 MiB message on call1 while delegate is ready (delegate turns not-ready,
    // leaving ~2 MiB in inFlightPoolBytes), then lease local credit for another message.
    fake1.notReadyAfterNextSend = true;
    assertTrue(call1.isReady());
    call1.sendMessage(createElements("big", 3 * MIB));
    assertTrue(call1.isReady());
    assertTrue(pool.getTotalBorrowed() >= 2L * MIB);

    // Fill call2 until it blocks waiting on the pool.
    fake2.ready = false;
    while (call2.isReady()) {
      call2.sendMessage(createElements("c2", 512 * 1024));
    }
    assertFalse(call2.isReady());
    long borrowedBeforeHalfClose = pool.getTotalBorrowed();

    // Half-close call1 while delegate is still not ready: delegate.halfClose() runs immediately
    // (making fake1.isReady() permanently false), unused localCreditRemaining is released right
    // away (waking call2), call1.isReady() returns false, and sendMessage() rejects further writes.
    int wakeupsBeforeHalfClose = call2Wakeups.get();
    call1.halfClose();
    assertTrue(fake1.halfClosed);
    assertFalse(fake1.isReady());
    assertFalse(call1.isReady());
    assertThrows(
        IllegalStateException.class, () -> call1.sendMessage(createElements("after-hc", 64)));
    assertTrue(
        "Expected unused localCreditRemaining to be released on halfClose()",
        pool.getTotalBorrowed() < borrowedBeforeHalfClose);
    assertTrue(call2Wakeups.get() > wakeupsBeforeHalfClose);

    // Let call2 consume the newly freed credit until it blocks waiting on call1's
    // inFlightPoolBytes.
    while (call2.isReady()) {
      call2.sendMessage(createElements("c2-more", 512 * 1024));
    }
    assertFalse(call2.isReady());

    // When transport finishes flushing call1's in-flight 3 MiB message, gRPC fires onReady() even
    // though delegate.isReady() remains false due to halfClosed. Verify inFlightPoolBytes is
    // released and call2 is woken.
    int call2WakeupsBefore = call2Wakeups.get();
    fake1.notReadyAfterNextSend = false;
    fake1.ready = true;
    assertFalse("FakeClientCall.isReady() must remain false after halfClose()", fake1.isReady());
    fake1.listener.onReady();
    assertTrue(call2Wakeups.get() > call2WakeupsBefore);
    assertTrue(call2.isReady());

    // Unregister call2 and verify call1 retained zero borrowed bytes even before onClose().
    fake2.listener.onClose(Status.OK, new Metadata());
    assertEquals(0L, pool.getTotalBorrowed());
    fake1.listener.onClose(Status.OK, new Metadata());
    assertEquals(0, pool.getActiveStreamCount());
  }

  @Test
  public void testReentrantDirectExecutorOnReadyAndOnClosePreserveOrderingAndAccounting() {
    // Regression test: under directExecutor()/InProcessTransport, delegate.sendMessage() can
    // synchronously invoke Listener.onReady() or Listener.onClose() on the same thread while
    // sendLock is held.
    OutboundMemoryPool pool = new OutboundMemoryPool(12L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake = createdCalls.get(0);
    call.start(countingListener(new AtomicInteger()), new Metadata());
    fake.ready = true;
    fake.listener.onReady();

    // Queue 10 large (1 MiB) messages while delegate is not ready (7 pipeline, 3 queue).
    fake.ready = false;
    for (int i = 0; i < 10; i++) {
      assertTrue(call.isReady());
      call.sendMessage(createElements("re-" + i, MIB));
    }
    assertEquals(OutboundMemoryPool.MAX_PIPELINED_LARGE_MESSAGES, fake.sentMessages.size());

    // Simulate synchronous re-entrant onReady() inside delegate.sendMessage() during drain.
    AtomicInteger reentrantCalls = new AtomicInteger();
    fake.onSendHook =
        msg -> {
          if (reentrantCalls.getAndIncrement() < 3) {
            fake.ready = true;
            fake.listener.onReady();
          }
        };
    fake.ready = true;
    fake.listener.onReady();

    assertEquals(10, fake.sentMessages.size());
    for (int i = 0; i < 10; i++) {
      assertEquals("re-" + i, fake.sentMessages.get(i).getData(0).getInstructionId());
    }
    assertEquals(0L, pool.getTotalBorrowed());

    // Now test synchronous onClose() triggered inside delegate.sendMessage() during drain.
    fake.onSendHook = null;
    fake.ready = false;
    assertTrue(call.isReady());
    call.sendMessage(createElements("close-trigger", 256 * 1024));
    assertTrue(pool.getTotalBorrowed() > 0L);

    fake.onSendHook = msg -> fake.listener.onClose(Status.OK, new Metadata());
    fake.ready = true;
    fake.listener.onReady();

    assertEquals(0, pool.getActiveStreamCount());
    assertEquals(0L, pool.getTotalBorrowed());
    assertFalse(call.isReady());
  }

  @Test
  public void testDrainExceptionStillReleasesEarlierBytesAndWakesWaiters() {
    OutboundMemoryPool pool = new OutboundMemoryPool(3L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call1 =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake1 = createdCalls.get(0);
    call1.start(countingListener(new AtomicInteger()), new Metadata());
    fake1.ready = true;
    fake1.listener.onReady();

    ClientCall<Elements, Elements> call2 =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake2 = createdCalls.get(1);
    AtomicInteger call2Wakeups = new AtomicInteger();
    call2.start(countingListener(call2Wakeups), new Metadata());
    fake2.ready = true;
    fake2.listener.onReady();

    // Fill call1's pool capacity (commonPool=1 MiB across 2 streams).
    fake1.ready = false;
    assertTrue(call1.isReady());
    call1.sendMessage(createElements("ok-0", 512 * 1024));
    assertTrue(call1.isReady());
    call1.sendMessage(createElements("fail-1", 512 * 1024));

    fake2.ready = false;
    assertFalse(call2.isReady());

    // Fail on the second message during drain; first message and failed message bytes must still
    // be released and call2 must be woken.
    fake1.onSendHook =
        msg -> {
          if ("fail-1".equals(msg.getData(0).getInstructionId())) {
            throw new IllegalStateException("boom");
          }
        };
    int wakeupsBefore = call2Wakeups.get();
    fake1.ready = true;
    assertThrows(IllegalStateException.class, () -> fake1.listener.onReady());
    assertEquals(0L, pool.getTotalBorrowed());
    assertTrue(call2Wakeups.get() > wakeupsBefore);
    assertTrue(call2.isReady());
  }

  @Test
  public void testCancelWaitsForInProgressDrainEvenWhenOnCloseWonCloseRace() throws Exception {
    OutboundMemoryPool pool = new OutboundMemoryPool(4L * MIB, MIB);
    ClientInterceptor interceptor = pool.newInterceptor();
    List<FakeClientCall> createdCalls = new ArrayList<>();
    Channel fakeChannel = createFakeChannel(createdCalls);

    ClientCall<Elements, Elements> call =
        interceptor.interceptCall(BeamFnDataGrpc.getDataMethod(), CallOptions.DEFAULT, fakeChannel);
    FakeClientCall fake = createdCalls.get(0);
    call.start(countingListener(new AtomicInteger()), new Metadata());
    fake.ready = true;
    fake.listener.onReady();

    fake.ready = false;
    assertTrue(call.isReady());
    call.sendMessage(createElements("in-drain", 256 * 1024));

    CountDownLatch enteredSend = new CountDownLatch(1);
    CountDownLatch releaseSend = new CountDownLatch(1);
    AtomicBoolean cancelledWhileSending = new AtomicBoolean();
    fake.onSendHook =
        msg -> {
          enteredSend.countDown();
          try {
            assertTrue(releaseSend.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          if (fake.cancelled) {
            cancelledWhileSending.set(true);
          }
        };

    Thread drainThread =
        new Thread(
            () -> {
              fake.ready = true;
              fake.listener.onReady();
            });
    drainThread.start();
    assertTrue(enteredSend.await(10, TimeUnit.SECONDS));

    // Thread A calls onClose() (wins closed.compareAndSet, blocks on sendLock).
    Thread onCloseThread =
        new Thread(() -> fake.listener.onClose(Status.CANCELLED, new Metadata()));
    onCloseThread.start();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline && onCloseThread.getState() != Thread.State.WAITING) {
      Thread.sleep(5);
    }

    // Thread B calls cancel() while onClose() is blocked on sendLock; cancel() must also wait for
    // drainBatchLocked() to exit before invoking delegate.cancel().
    Thread cancelThread = new Thread(() -> call.cancel("abort", null));
    cancelThread.start();
    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline && cancelThread.getState() != Thread.State.WAITING) {
      Thread.sleep(5);
    }
    assertFalse(
        "delegate.cancel() must not run while drainBatchLocked() is in sendMessage()",
        fake.cancelled);

    releaseSend.countDown();
    drainThread.join(TimeUnit.SECONDS.toMillis(10));
    onCloseThread.join(TimeUnit.SECONDS.toMillis(10));
    cancelThread.join(TimeUnit.SECONDS.toMillis(10));

    assertFalse(cancelledWhileSending.get());
    assertTrue(fake.cancelled);
    assertEquals(0, pool.getActiveStreamCount());
    assertEquals(0L, pool.getTotalBorrowed());
  }

  @Test
  public void testThrowingNotifierStillWakesRemainingWaitersAndLongMaxPoolDoesNotOverflow() {
    OutboundMemoryPool pool = new OutboundMemoryPool(4L * MIB, MIB);
    StreamHandle holder = pool.newStreamHandle(() -> {});
    AtomicInteger wokenAfterThrow = new AtomicInteger();
    StreamHandle badWaiter =
        pool.newStreamHandle(
            () -> {
              throw new IllegalStateException("listener failure");
            });
    StreamHandle goodWaiter = pool.newStreamHandle(wokenAfterThrow::incrementAndGet);
    holder.register();
    badWaiter.register();
    goodWaiter.register();

    // commonPool = 1 MiB across 3 streams (softReserve = 0, slop = 1 MiB).
    assertEquals(1L * MIB, drainAcquireAll(holder));
    assertEquals(0L, badWaiter.tryAcquireChunk());
    assertEquals(0L, goodWaiter.tryAcquireChunk());

    assertThrows(IllegalStateException.class, () -> holder.releaseBytes(1L * MIB));
    assertEquals(
        "Subsequent waiter must still be woken even when an earlier notifier throws",
        1,
        wokenAfterThrow.get());

    // Extreme totalBytes near Long.MAX_VALUE must not overflow availableForBorrowedBytesLocked().
    OutboundMemoryPool hugePool = new OutboundMemoryPool(Long.MAX_VALUE);
    StreamHandle hugeStream = hugePool.newStreamHandle(() -> {});
    hugeStream.register();
    assertTrue(hugeStream.tryAcquireChunk() > 0L);
    hugeStream.unregister();
  }

  private static Channel createFakeChannel(List<FakeClientCall> createdCalls) {
    return new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> method, CallOptions callOptions) {
        FakeClientCall call = new FakeClientCall(callOptions);
        createdCalls.add(call);
        @SuppressWarnings("unchecked")
        ClientCall<ReqT, RespT> typed = (ClientCall<ReqT, RespT>) call;
        return typed;
      }

      @Override
      public String authority() {
        return "test";
      }
    };
  }

  private static ClientCall.Listener<Elements> countingListener(AtomicInteger onReadyCount) {
    return new ClientCall.Listener<Elements>() {
      @Override
      public void onReady() {
        onReadyCount.incrementAndGet();
      }
    };
  }

  private static long drainAcquireAll(StreamHandle handle) {
    long total = 0L;
    while (true) {
      long granted = handle.tryAcquireChunk();
      assertTrue(granted >= 0L);
      if (granted == 0L) {
        return total;
      }
      total += granted;
    }
  }

  private static Elements createElements(String instructionId, int payloadBytes) {
    return Elements.newBuilder()
        .addData(
            Elements.Data.newBuilder()
                .setInstructionId(instructionId)
                .setTransformId("tx")
                .setData(ByteString.copyFrom(new byte[payloadBytes]))
                .build())
        .build();
  }

  private static final class FakeClientCall extends ClientCall<Elements, Elements> {
    final CallOptions callOptions;
    final List<Elements> sentMessages = Collections.synchronizedList(new ArrayList<>());
    volatile boolean ready;
    volatile boolean notReadyAfterNextSend;
    volatile boolean halfClosed;
    volatile boolean cancelled;
    volatile @Nullable Consumer<Elements> onSendHook;
    Listener<Elements> listener;

    FakeClientCall(CallOptions callOptions) {
      this.callOptions = callOptions;
    }

    @Override
    public void start(Listener<Elements> responseListener, Metadata headers) {
      this.listener = responseListener;
    }

    @Override
    public void request(int numMessages) {}

    @Override
    public void cancel(@Nullable String message, @Nullable Throwable cause) {
      this.cancelled = true;
    }

    @Override
    public void halfClose() {
      this.halfClosed = true;
    }

    @Override
    public void sendMessage(Elements message) {
      if (cancelled) {
        throw new IllegalStateException("call was cancelled");
      }
      if (halfClosed) {
        throw new IllegalStateException("call was half-closed");
      }
      @Nullable Consumer<Elements> hook = onSendHook;
      if (hook != null) {
        hook.accept(message);
      }
      sentMessages.add(message);
      if (notReadyAfterNextSend) {
        ready = false;
      }
    }

    @Override
    public boolean isReady() {
      return ready && !halfClosed;
    }
  }
}
