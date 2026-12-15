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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.MessageLite;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.CallOptions;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Channel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientInterceptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ForwardingClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ForwardingClientCallListener;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Metadata;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.MethodDescriptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Shared outbound memory pool coordinating gRPC streaming backpressure across multiple streams of
 * the same stream type (e.g., named data streams).
 *
 * <p>Each stream receives a dedicated per-stream reservation ({@link
 * #DEFAULT_PER_STREAM_RESERVED_BYTES} = 1 MiB, or {@code totalBytes} if configured smaller)
 * enforced directly via gRPC's {@code onReadyThreshold}, even if {@code N * perStreamReservedBytes}
 * exceeds {@code totalBytes}. When a stream stays within its dedicated reservation ({@code
 * !overflowActive && delegate.isReady()}), {@link ClientCall#isReady()} and {@link
 * ClientCall#sendMessage} delegate directly with zero pool locking or queuing.
 *
 * <p>Once a stream exceeds its dedicated reservation ({@code delegate.isReady() == false}),
 * additional messages are buffered in a per-stream FIFO overflow queue backed by byte-credit chunks
 * leased from the common pool ({@code max(0, totalBytes - N * perStreamReservedBytes)}). For {@code
 * N} active streams:
 *
 * <ul>
 *   <li>Each stream has a soft-reserved total target of {@code totalBytes / (2 * N)} bytes
 *       (corresponding to {@code max(0, totalBytes / (2 * N) - perStreamReservedBytes)} in the
 *       common pool), protected from being consumed by other streams.
 *   <li>The remaining common pool capacity (typically {@code totalBytes / 2} slop when {@code N *
 *       perStreamReservedBytes <= totalBytes / 2}) is allocated first-come, first-served.
 * </ul>
 *
 * <p>Whenever gRPC invokes {@link ClientCall.Listener#onReady()} (signaling queued bytes in gRPC
 * dropped below the 1 MiB reservation), messages drain incrementally from the overflow queue into
 * the delegate, immediately releasing those exact drained bytes back to the pool and waking
 * eligible waiting streams.
 */
@ThreadSafe
final class OutboundMemoryPool {
  /** Default solely-reserved outbound buffer per stream (1 MiB). */
  static final long DEFAULT_PER_STREAM_RESERVED_BYTES = 1024L * 1024;

  /** Maximum credit chunk leased from the pool per acquisition (2 MiB). */
  private static final long MAX_CHUNK_BYTES = 2L * 1024 * 1024;

  /** Minimum credit chunk leased from the pool (capped by per-stream reservation and available). */
  private static final long MIN_CHUNK_BYTES = 64L * 1024;

  /**
   * Maximum messages drained per {@code sendLock} acquisition so a deep overflow queue cannot
   * starve the sender thread or delay returning drained memory to the pool.
   */
  private static final int MAX_DRAIN_BATCH_MESSAGES = 1024;

  /** Maximum bytes drained per {@code sendLock} acquisition during background {@code onReady}. */
  private static final long MAX_DRAIN_BATCH_BYTES = 8L * 1024 * 1024;

  /**
   * Maximum messages drained per {@code sendLock} acquisition during sender-thread writes so the
   * overflow queue shrinks smoothly without frequent global pool lock acquisitions on small
   * messages or long sender stalls.
   */
  private static final int SENDER_DRAIN_BATCH_MESSAGES = 128;

  /** Maximum bytes drained per {@code sendLock} acquisition during sender-thread writes. */
  private static final long SENDER_DRAIN_BATCH_BYTES = 1024L * 1024;

  /**
   * High-water mark above which an emptied {@link ArrayDeque} is replaced so multi-MB spikes are
   * reclaimed without reallocating on normal bursts.
   */
  private static final int SHRINK_OVERFLOW_QUEUE_HIGH_WATER_MARK = 16 * 1024;

  /**
   * Maximum additional large messages (above 75% of {@code perStreamReservedBytes}, where 1 MiB
   * holds only a single message) allowed to pipeline into gRPC while {@code delegate.isReady()} is
   * {@code false}. Prevents stop-and-wait stalls on 1 MiB chunks while keeping in-flight gRPC bytes
   * tightly bounded and accounted in the pool.
   */
  @VisibleForTesting static final int MAX_PIPELINED_LARGE_MESSAGES = 7;

  /** Upper bound on pipelined large-message bytes beyond {@code perStreamReservedBytes}. */
  private static final long MAX_PIPELINED_LARGE_BYTES = 8L * 1024 * 1024;

  /**
   * Per-message framing and JVM object overhead (5-byte gRPC frame header plus queued entry/proto
   * overhead) so tiny messages cannot amplify heap usage far beyond the configured byte budget.
   */
  private static final long PER_MESSAGE_OVERHEAD_BYTES = 64L;

  private static final int WAITER_KEEP = 0;
  private static final int WAITER_STALE = 1;
  private static final int WAITER_WAKE = 2;

  private final long totalBytes;
  private final long perStreamReservedBytes;

  @GuardedBy("this")
  private final Set<StreamHandle> activeStreams =
      Collections.newSetFromMap(new IdentityHashMap<>());

  @GuardedBy("this")
  private final Set<StreamHandle> waitingStreams = new LinkedHashSet<>();

  @GuardedBy("this")
  private long commonPoolCapacity;

  @GuardedBy("this")
  private long softReservePerStream;

  @GuardedBy("this")
  private long slopCapacity;

  @GuardedBy("this")
  private long totalBorrowed;

  @GuardedBy("this")
  private long slopUsed;

  @GuardedBy("this")
  private long chunkSizeBytes;

  OutboundMemoryPool(long totalBytes) {
    this(totalBytes, Math.min(DEFAULT_PER_STREAM_RESERVED_BYTES, totalBytes));
  }

  @VisibleForTesting
  OutboundMemoryPool(long totalBytes, long perStreamReservedBytes) {
    checkArgument(totalBytes > 0, "totalBytes must be positive: %s", totalBytes);
    checkArgument(
        perStreamReservedBytes > 0 && perStreamReservedBytes <= Integer.MAX_VALUE,
        "perStreamReservedBytes must be in (0, %s]: %s",
        Integer.MAX_VALUE,
        perStreamReservedBytes);
    this.totalBytes = totalBytes;
    this.perStreamReservedBytes = perStreamReservedBytes;
    this.commonPoolCapacity = totalBytes;
  }

  /** Creates a {@link ClientInterceptor} backed by this shared memory pool. */
  ClientInterceptor newInterceptor() {
    return new SharedOutboundBufferInterceptor(this);
  }

  @VisibleForTesting
  long getPerStreamReservedBytes() {
    return perStreamReservedBytes;
  }

  @VisibleForTesting
  synchronized int getActiveStreamCount() {
    return activeStreams.size();
  }

  @VisibleForTesting
  synchronized long getCommonPoolCapacity() {
    return commonPoolCapacity;
  }

  @VisibleForTesting
  synchronized long getSoftReservePerStream() {
    return softReservePerStream;
  }

  @VisibleForTesting
  synchronized long getSlopCapacity() {
    return slopCapacity;
  }

  @VisibleForTesting
  synchronized long getTotalBorrowed() {
    return totalBorrowed;
  }

  @VisibleForTesting
  synchronized long getSlopUsed() {
    return slopUsed;
  }

  @VisibleForTesting
  StreamHandle newStreamHandle(Runnable readyNotifier) {
    return new StreamHandle(readyNotifier);
  }

  /** Per-stream accounting state tracked by the owning {@link OutboundMemoryPool}. */
  @VisibleForTesting
  final class StreamHandle {
    private final Runnable readyNotifier;

    @GuardedBy("OutboundMemoryPool.this")
    private long borrowedBytes;

    @GuardedBy("OutboundMemoryPool.this")
    private boolean registered;

    @GuardedBy("OutboundMemoryPool.this")
    private boolean closed;

    @GuardedBy("OutboundMemoryPool.this")
    private boolean waiting;

    private StreamHandle(Runnable readyNotifier) {
      this.readyNotifier = readyNotifier;
    }

    @VisibleForTesting
    long getBorrowedBytes() {
      synchronized (OutboundMemoryPool.this) {
        return borrowedBytes;
      }
    }

    private int pollWaiterStatus() {
      synchronized (OutboundMemoryPool.this) {
        if (closed || !registered) {
          waiting = false;
          return WAITER_STALE;
        }
        if (availableForBorrowedBytesLocked(borrowedBytes) > 0) {
          waiting = false;
          return WAITER_WAKE;
        }
        return WAITER_KEEP;
      }
    }

    @VisibleForTesting
    void register() {
      synchronized (OutboundMemoryPool.this) {
        if (closed || registered) {
          return;
        }
        registered = true;
        activeStreams.add(this);
        recalculateLimitsLocked();
      }
    }

    @VisibleForTesting
    void unregister() {
      runNotifiers(unregisterCollectWaiters());
    }

    private @Nullable List<Runnable> unregisterCollectWaiters() {
      synchronized (OutboundMemoryPool.this) {
        if (closed) {
          return null;
        }
        closed = true;
        if (waiting) {
          waitingStreams.remove(this);
          waiting = false;
        }
        if (!registered) {
          return null;
        }
        registered = false;
        activeStreams.remove(this);
        if (borrowedBytes > 0) {
          totalBorrowed -= borrowedBytes;
          borrowedBytes = 0L;
        }
        recalculateLimitsLocked();
        return drainWakeableWaitersLocked();
      }
    }

    @VisibleForTesting
    long tryAcquireChunk() {
      synchronized (OutboundMemoryPool.this) {
        if (closed || !registered) {
          return 0L;
        }
        long desired = Math.min(chunkSizeBytes, availableForBorrowedBytesLocked(borrowedBytes));
        if (desired > 0) {
          adjustBorrowedLocked(desired);
          if (waiting) {
            waitingStreams.remove(this);
            waiting = false;
          }
          return desired;
        }
        if (!waiting) {
          waitingStreams.add(this);
          waiting = true;
        }
        return 0L;
      }
    }

    private void recordOverdraft(long extraBytes) {
      if (extraBytes <= 0) {
        return;
      }
      synchronized (OutboundMemoryPool.this) {
        if (closed || !registered) {
          return;
        }
        adjustBorrowedLocked(extraBytes);
      }
    }

    @VisibleForTesting
    void releaseBytes(long bytes) {
      runNotifiers(releaseBytesCollectWaiters(bytes));
    }

    private @Nullable List<Runnable> releaseBytesCollectWaiters(long bytes) {
      if (bytes <= 0) {
        return null;
      }
      synchronized (OutboundMemoryPool.this) {
        if (closed || !registered) {
          return null;
        }
        long released = Math.min(bytes, borrowedBytes);
        if (released <= 0) {
          return null;
        }
        adjustBorrowedLocked(-released);
        return drainWakeableWaitersLocked();
      }
    }

    @GuardedBy("OutboundMemoryPool.this")
    private void adjustBorrowedLocked(long deltaBytes) {
      long oldBorrowed = borrowedBytes;
      borrowedBytes = oldBorrowed + deltaBytes;
      recordPoolDeltaLocked(oldBorrowed, borrowedBytes);
    }
  }

  private synchronized long availableForBorrowedBytesLocked(long streamBorrowedBytes) {
    if (commonPoolCapacity <= 0) {
      return 0L;
    }
    long ownAvail = Math.max(0L, softReservePerStream - streamBorrowedBytes);
    long slopAvail = Math.max(0L, slopCapacity - slopUsed);
    long poolRemaining = Math.max(0L, commonPoolCapacity - totalBorrowed);
    if (ownAvail >= poolRemaining) {
      return poolRemaining;
    }
    return Math.min(slopAvail, poolRemaining - ownAvail) + ownAvail;
  }

  private synchronized void recordPoolDeltaLocked(long oldStreamBorrowed, long newStreamBorrowed) {
    long oldSlop = Math.max(0L, oldStreamBorrowed - softReservePerStream);
    long newSlop = Math.max(0L, newStreamBorrowed - softReservePerStream);
    totalBorrowed += (newStreamBorrowed - oldStreamBorrowed);
    slopUsed += (newSlop - oldSlop);
  }

  private synchronized @Nullable List<Runnable> drainWakeableWaitersLocked() {
    if (waitingStreams.isEmpty()
        || commonPoolCapacity <= 0
        || totalBorrowed >= commonPoolCapacity) {
      return null;
    }
    List<Runnable> toWake = null;
    Iterator<StreamHandle> iterator = waitingStreams.iterator();
    while (iterator.hasNext()) {
      StreamHandle waiter = iterator.next();
      int status = waiter.pollWaiterStatus();
      if (status == WAITER_KEEP) {
        continue;
      }
      iterator.remove();
      if (status == WAITER_WAKE) {
        if (toWake == null) {
          toWake = new ArrayList<>();
        }
        toWake.add(waiter.readyNotifier);
      }
    }
    return toWake;
  }

  private synchronized void recalculateLimitsLocked() {
    int n = activeStreams.size();
    if (n == 0) {
      commonPoolCapacity = totalBytes;
      softReservePerStream = 0L;
      slopCapacity = 0L;
      slopUsed = 0L;
      chunkSizeBytes = 0L;
      return;
    }
    long totalReserved = n * perStreamReservedBytes;
    commonPoolCapacity = Math.max(0L, totalBytes - totalReserved);
    long totalSoftTargetPerStream = totalBytes / (2L * n);
    softReservePerStream = Math.max(0L, totalSoftTargetPerStream - perStreamReservedBytes);
    slopCapacity = commonPoolCapacity - (long) n * softReservePerStream;
    long newSlopUsed = 0L;
    for (StreamHandle stream : activeStreams) {
      long streamBorrowed = stream.getBorrowedBytes();
      if (streamBorrowed > softReservePerStream) {
        newSlopUsed += streamBorrowed - softReservePerStream;
      }
    }
    slopUsed = newSlopUsed;
    chunkSizeBytes = computeChunkSizeBytesLocked(n);
  }

  private synchronized long computeChunkSizeBytesLocked(int n) {
    if (n <= 0 || commonPoolCapacity <= 0) {
      return 0L;
    }
    long target = commonPoolCapacity / (4L * n);
    long minChunk = Math.min(MIN_CHUNK_BYTES, perStreamReservedBytes);
    return Math.max(minChunk, Math.min(MAX_CHUNK_BYTES, target));
  }

  private static void runNotifiers(@Nullable List<Runnable> notifiers) {
    if (notifiers == null) {
      return;
    }
    @Nullable Throwable firstFailure = null;
    for (int i = 0, size = notifiers.size(); i < size; i++) {
      try {
        notifiers.get(i).run();
      } catch (Throwable t) {
        if (firstFailure == null) {
          firstFailure = t;
        } else {
          firstFailure.addSuppressed(t);
        }
      }
    }
    if (firstFailure != null) {
      if (firstFailure instanceof Error) {
        throw (Error) firstFailure;
      }
      if (firstFailure instanceof RuntimeException) {
        throw (RuntimeException) firstFailure;
      }
      throw new RuntimeException(firstFailure);
    }
  }

  private static long estimateMessageSizeBytes(@Nullable Object message) {
    if (message instanceof MessageLite) {
      return ((MessageLite) message).getSerializedSize() + PER_MESSAGE_OVERHEAD_BYTES;
    }
    return PER_MESSAGE_OVERHEAD_BYTES;
  }

  private static final class SharedOutboundBufferInterceptor implements ClientInterceptor {
    private final OutboundMemoryPool pool;

    private SharedOutboundBufferInterceptor(OutboundMemoryPool pool) {
      this.pool = pool;
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
      if (method.getType().clientSendsOneMessage() || callOptions.getOnReadyThreshold() != null) {
        return next.newCall(method, callOptions);
      }
      ClientCall<ReqT, RespT> delegate =
          next.newCall(method, callOptions.withOnReadyThreshold((int) pool.perStreamReservedBytes));
      if (pool.totalBytes <= pool.perStreamReservedBytes) {
        // Common pool capacity is always 0 when total <= per-stream reservation; no wrapper needed.
        return delegate;
      }
      return new PooledClientCall<>(delegate, pool);
    }
  }

  /**
   * Leaf-locked gate serializing {@link ClientCall.Listener#onReady()} invocations across gRPC's
   * stream callback thread and cross-stream pool wakeups, and preventing {@code onReady()} from
   * racing with or running after {@link ClientCall.Listener#onClose}.
   */
  @ThreadSafe
  private static final class ReadyGate<RespT> {
    private final Object lock = new Object();

    @GuardedBy("lock")
    private ClientCall.@Nullable Listener<RespT> listener;

    @GuardedBy("lock")
    private boolean closed;

    void setListener(ClientCall.Listener<RespT> listener) {
      synchronized (lock) {
        this.listener = listener;
      }
    }

    void notifyReady() {
      synchronized (lock) {
        if (listener != null && !closed) {
          listener.onReady();
        }
      }
    }

    void markClosed() {
      synchronized (lock) {
        closed = true;
        listener = null;
      }
    }
  }

  /**
   * Per-stream {@link ClientCall} wrapper coordinating a 1 MiB direct gRPC fast path with a shared
   * {@link OutboundMemoryPool}-backed FIFO overflow queue.
   *
   * <p>Lock hierarchy (strict DAG, deadlock-free):
   *
   * <ol>
   *   <li>{@code DirectStreamObserver.lock} (external caller)
   *   <li>{@code sendLock} -> {@code OutboundMemoryPool} monitor / {@code delegate.isReady()} /
   *       {@code delegate.sendMessage()}
   *   <li>{@code readyGate.lock} (leaf lock serializing {@code Listener.onReady()} against
   *       cross-stream pool wakeups and {@code Listener.onClose()}; never acquired while holding
   *       {@code sendLock} or the pool monitor)
   * </ol>
   *
   * <p>Accounting invariant (whenever {@code sendLock} is unlocked): {@code handle.borrowedBytes ==
   * sum(overflowQueue message sizes) + localCreditRemaining + inFlightPoolBytes}.
   */
  private static final class PooledClientCall<ReqT, RespT>
      extends ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT> {
    private final long perStreamReservedBytes;
    private final long oversizedExcessThreshold;
    private final long largeMsgPipelineThreshold;
    private final long maxPipelinedLargeBytes;
    private final ReadyGate<RespT> readyGate;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final StreamHandle handle;

    private final ReentrantLock sendLock = new ReentrantLock();

    @GuardedBy("sendLock")
    private ArrayDeque<@NonNull ReqT> overflowQueue = new ArrayDeque<>();

    @GuardedBy("sendLock")
    private int overflowHighWaterMark;

    @GuardedBy("sendLock")
    private long localCreditRemaining;

    /**
     * Pool-borrowed bytes currently in flight inside gRPC beyond {@code perStreamReservedBytes}
     * (either oversized messages >= {@code perStreamReservedBytes + oversizedExcessThreshold} or up
     * to {@link #MAX_PIPELINED_LARGE_MESSAGES} pipelined large messages). Released once {@code
     * delegate().isReady()} turns {@code true} (or on {@code Listener.onReady()} after {@code
     * halfClose()}).
     */
    @GuardedBy("sendLock")
    private long inFlightPoolBytes;

    @GuardedBy("sendLock")
    private int inFlightPipelinedMessages;

    @GuardedBy("sendLock")
    private boolean halfClosePending;

    @GuardedBy("sendLock")
    private boolean halfClosed;

    @GuardedBy("sendLock")
    private @Nullable List<Runnable> pendingNotifiers;

    private volatile boolean startedReady;

    /**
     * True while this stream has queued overflow, unused leased chunk credit, or in-flight pool
     * bytes. When false, {@code isReady()}, {@code sendMessage()}, and {@code onReady()} bypass
     * {@code sendLock} and the pool entirely. Cleared under {@code sendLock} only after the last
     * queued message has finished {@code delegate().sendMessage(...)}.
     */
    private volatile boolean overflowActive;

    private volatile boolean halfCloseRequested;

    private final AtomicBoolean drainRequested = new AtomicBoolean();

    /**
     * Tracks a post-{@code halfClose()} {@link ClientCall.Listener#onReady()} signal so {@link
     * #inFlightPoolBytes} can be released even though gRPC's {@code ClientCallImpl.isReady()}
     * permanently returns {@code false} once {@code halfClose()} has been called.
     */
    private final AtomicBoolean postHalfCloseReady = new AtomicBoolean();

    // Sender-thread-local hint from isReady() to sendMessage().
    private boolean delegateWasReady;

    private PooledClientCall(ClientCall<ReqT, RespT> delegate, OutboundMemoryPool pool) {
      super(delegate);
      this.perStreamReservedBytes = pool.perStreamReservedBytes;
      this.oversizedExcessThreshold = Math.min(MIN_CHUNK_BYTES, perStreamReservedBytes);
      this.largeMsgPipelineThreshold = (perStreamReservedBytes * 3L) / 4L;
      this.maxPipelinedLargeBytes =
          Math.min(MAX_PIPELINED_LARGE_BYTES, Math.max(perStreamReservedBytes, pool.totalBytes));
      ReadyGate<RespT> gate = new ReadyGate<>();
      this.readyGate = gate;
      this.handle = pool.newStreamHandle(gate::notifyReady);
    }

    @Override
    public void start(Listener<RespT> responseListener, Metadata headers) {
      readyGate.setListener(responseListener);
      handle.register();
      try {
        super.start(
            new ForwardingClientCallListener.SimpleForwardingClientCallListener<RespT>(
                responseListener) {
              @Override
              public void onReady() {
                if (!startedReady) {
                  startedReady = true;
                }
                if (overflowActive) {
                  if (halfCloseRequested) {
                    postHalfCloseReady.set(true);
                  }
                  drainRequested.set(true);
                  tryDrainOverflow();
                }
                readyGate.notifyReady();
              }

              @Override
              public void onClose(Status status, Metadata trailers) {
                closeAndUnregister();
                super.onClose(status, trailers);
              }
            },
            headers);
      } catch (Throwable t) {
        closeAndUnregister();
        throw t;
      }
    }

    @Override
    public boolean isReady() {
      if (closed.get() || halfCloseRequested) {
        delegateWasReady = false;
        return false;
      }
      if (!overflowActive && delegate().isReady()) {
        if (!startedReady) {
          startedReady = true;
        }
        delegateWasReady = true;
        return true;
      }
      if (!startedReady) {
        return false;
      }
      delegateWasReady = false;
      @Nullable List<Runnable> toWake = null;
      boolean ready = false;
      sendLock.lock();
      try {
        try {
          if (!closed.get() && !halfClosePending && !halfClosed) {
            // Dekker barrier: publish overflowActive before checking delegate().isReady() so a
            // concurrent onReady() cannot miss newly leased chunk credit.
            if (!overflowActive) {
              overflowActive = true;
            }
            if (delegate().isReady()) {
              if (!startedReady) {
                startedReady = true;
              }
              drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
              if (!closed.get()) {
                if (overflowQueue.isEmpty() && delegate().isReady()) {
                  delegateWasReady = true;
                  ready = true;
                } else {
                  ready = ensureLocalCreditLocked();
                }
              }
            } else {
              ready = ensureLocalCreditLocked();
            }
            if (!closed.get()) {
              updateOverflowActiveLocked();
              if (!overflowQueue.isEmpty() && delegate().isReady()) {
                drainRequested.set(true);
              }
            }
          }
        } finally {
          toWake = takePendingNotifiersLocked();
        }
      } finally {
        sendLock.unlock();
        runNotifiers(toWake);
      }
      maybeDrainOverflow();
      return ready;
    }

    @Override
    public void sendMessage(ReqT message) {
      @NonNull ReqT nonNullMessage = checkNotNull(message, "message");
      if (halfCloseRequested) {
        throw new IllegalStateException("call was half-closed");
      }
      if (!overflowActive && delegateWasReady) {
        delegateWasReady = false;
        delegate().sendMessage(nonNullMessage);
        long excess = estimateMessageSizeBytes(nonNullMessage) - perStreamReservedBytes;
        if (excess >= oversizedExcessThreshold) {
          recordInFlightOversized(excess);
        }
        return;
      }
      long size = estimateMessageSizeBytes(nonNullMessage);
      @Nullable List<Runnable> toWake = null;
      boolean alreadyHalfClosed = false;
      sendLock.lock();
      try {
        try {
          if (halfClosePending || halfClosed) {
            alreadyHalfClosed = true;
          } else if (!closed.get()) {
            if (!overflowQueue.isEmpty() && delegate().isReady()) {
              // Drain a bounded batch on the sender thread so the queue shrinks smoothly without
              // excessive global pool lock acquisitions on small messages or full-drain stalls.
              drainBatchLocked(SENDER_DRAIN_BATCH_MESSAGES, SENDER_DRAIN_BATCH_BYTES);
            }
            if (!closed.get()) {
              // Dekker barrier: publish overflowActive before checking delegate().isReady() so a
              // concurrent onReady() cannot miss newly queued messages or in-flight pool bytes.
              if (!overflowActive) {
                overflowActive = true;
              }
              if (overflowQueue.isEmpty() && delegate().isReady()) {
                if (!startedReady) {
                  startedReady = true;
                }
                sendDirectAndAccountExcessLocked(nonNullMessage, size);
              } else if (canPipelineLargeMessageLocked(size)) {
                sendPipelinedLargeLocked(nonNullMessage, size);
              } else {
                enqueueOverflowLocked(nonNullMessage, size);
              }
              if (!closed.get()) {
                updateOverflowActiveLocked();
                if (!overflowQueue.isEmpty() && delegate().isReady()) {
                  drainRequested.set(true);
                }
              }
            }
          }
        } finally {
          toWake = takePendingNotifiersLocked();
        }
      } finally {
        sendLock.unlock();
        runNotifiers(toWake);
      }
      maybeDrainOverflow();
      if (alreadyHalfClosed) {
        throw new IllegalStateException("call was half-closed");
      }
    }

    @Override
    public void halfClose() {
      halfCloseRequested = true;
      @Nullable List<Runnable> toWake = null;
      boolean delegateHalfCloseNow = false;
      sendLock.lock();
      try {
        try {
          if (!halfClosed) {
            if (closed.get()) {
              halfClosed = true;
              delegateHalfCloseNow = true;
            } else {
              halfClosePending = true;
              drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
              if (!closed.get() && !overflowQueue.isEmpty() && delegate().isReady()) {
                drainRequested.set(true);
              }
            }
          }
        } finally {
          toWake = takePendingNotifiersLocked();
        }
      } finally {
        sendLock.unlock();
        runNotifiers(toWake);
      }
      if (delegateHalfCloseNow) {
        delegate().halfClose();
      }
      maybeDrainOverflow();
    }

    @Override
    public void cancel(@Nullable String message, @Nullable Throwable cause) {
      closeAndUnregister();
      super.cancel(message, cause);
    }

    private void recordInFlightOversized(long excess) {
      @Nullable List<Runnable> toWake = null;
      sendLock.lock();
      try {
        try {
          if (!closed.get()) {
            if (!overflowActive) {
              overflowActive = true;
            }
            if (!halfClosed && delegate().isReady()) {
              drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
            } else {
              consumeCreditForLocked(excess);
              inFlightPoolBytes += excess;
            }
            if (!closed.get()) {
              updateOverflowActiveLocked();
              if (!halfClosed && !overflowQueue.isEmpty() && delegate().isReady()) {
                drainRequested.set(true);
              }
            }
          }
        } finally {
          toWake = takePendingNotifiersLocked();
        }
      } finally {
        sendLock.unlock();
        runNotifiers(toWake);
      }
      maybeDrainOverflow();
    }

    private void maybeDrainOverflow() {
      if (drainRequested.get() && !closed.get()) {
        tryDrainOverflow();
      }
    }

    @GuardedBy("sendLock")
    private void sendDirectAndAccountExcessLocked(ReqT message, long size) {
      releaseInFlightPoolBytesLocked();
      delegate().sendMessage(message);
      if (closed.get()) {
        return;
      }
      long excess = size - perStreamReservedBytes;
      if (excess >= oversizedExcessThreshold && !delegate().isReady()) {
        consumeCreditForLocked(excess);
        inFlightPoolBytes += excess;
      }
    }

    @GuardedBy("sendLock")
    private void sendPipelinedLargeLocked(ReqT message, long size) {
      delegate().sendMessage(message);
      if (closed.get()) {
        return;
      }
      consumeCreditForLocked(size);
      inFlightPoolBytes += size;
      inFlightPipelinedMessages++;
      if (delegate().isReady()) {
        releaseInFlightPoolBytesLocked();
      }
    }

    @GuardedBy("sendLock")
    private void enqueueOverflowLocked(@NonNull ReqT message, long size) {
      overflowQueue.addLast(message);
      int qSize = overflowQueue.size();
      if (qSize > overflowHighWaterMark) {
        overflowHighWaterMark = qSize;
      }
      consumeCreditForLocked(size);
    }

    @GuardedBy("sendLock")
    private boolean canPipelineLargeMessageLocked(long size) {
      return overflowQueue.isEmpty()
          && size > largeMsgPipelineThreshold
          && inFlightPipelinedMessages < MAX_PIPELINED_LARGE_MESSAGES
          && inFlightPoolBytes + size <= maxPipelinedLargeBytes;
    }

    @GuardedBy("sendLock")
    private void consumeCreditForLocked(long size) {
      if (size <= localCreditRemaining) {
        localCreditRemaining -= size;
      } else {
        long overdraft = size - localCreditRemaining;
        localCreditRemaining = 0L;
        handle.recordOverdraft(overdraft);
      }
    }

    @GuardedBy("sendLock")
    private void releaseInFlightPoolBytesLocked() {
      long toRelease = inFlightPoolBytes;
      inFlightPoolBytes = 0L;
      inFlightPipelinedMessages = 0;
      if (toRelease > 0) {
        addPendingNotifiersLocked(handle.releaseBytesCollectWaiters(toRelease));
      }
    }

    @GuardedBy("sendLock")
    private void updateOverflowActiveLocked() {
      boolean active =
          !overflowQueue.isEmpty() || localCreditRemaining > 0 || inFlightPoolBytes > 0;
      if (overflowActive != active) {
        overflowActive = active;
      }
    }

    @GuardedBy("sendLock")
    private void shrinkOverflowQueueIfEmptyLocked() {
      if (overflowQueue.isEmpty()
          && overflowHighWaterMark > SHRINK_OVERFLOW_QUEUE_HIGH_WATER_MARK) {
        // ArrayDeque never shrinks its backing array; release large spikes once drained.
        overflowQueue = new ArrayDeque<>();
        overflowHighWaterMark = 0;
      }
    }

    @GuardedBy("sendLock")
    private void addPendingNotifiersLocked(@Nullable List<Runnable> notifiers) {
      if (notifiers == null) {
        return;
      }
      if (pendingNotifiers == null) {
        pendingNotifiers = notifiers;
      } else {
        pendingNotifiers.addAll(notifiers);
      }
    }

    @GuardedBy("sendLock")
    private @Nullable List<Runnable> takePendingNotifiersLocked() {
      // Only drain notifiers when the outermost sendLock frame is about to unlock so re-entrant
      // directExecutor callbacks never invoke readyGate while sendLock is still held.
      if (sendLock.getHoldCount() > 1) {
        return null;
      }
      List<Runnable> notifiers = pendingNotifiers;
      pendingNotifiers = null;
      return notifiers;
    }

    @GuardedBy("sendLock")
    private boolean ensureLocalCreditLocked() {
      if (localCreditRemaining > 0) {
        return true;
      }
      long granted = handle.tryAcquireChunk();
      if (granted > 0) {
        localCreditRemaining = granted;
        return true;
      }
      return false;
    }

    private void tryDrainOverflow() {
      while (true) {
        if (sendLock.isHeldByCurrentThread() || !sendLock.tryLock()) {
          return;
        }
        @Nullable List<Runnable> toWake = null;
        boolean moreReadyToDrain;
        boolean handOffToWaiter = false;
        try {
          try {
            drainRequested.set(false);
            drainBatchLocked(MAX_DRAIN_BATCH_MESSAGES, MAX_DRAIN_BATCH_BYTES);
            moreReadyToDrain =
                !closed.get()
                    && (drainRequested.get()
                        || (halfClosed
                            ? (inFlightPoolBytes > 0 && postHalfCloseReady.get())
                            : (overflowActive && delegate().isReady())));
            if (moreReadyToDrain) {
              // Preserve drainRequested across unlock so that even if another thread acquires
              // sendLock before our next tryLock(), its maybeDrainOverflow() continues draining
              // instead of stranding messages while delegate().isReady() is already true.
              drainRequested.set(true);
              if (sendLock.hasQueuedThreads()) {
                handOffToWaiter = true;
              }
            }
          } finally {
            toWake = takePendingNotifiersLocked();
          }
        } finally {
          sendLock.unlock();
          runNotifiers(toWake);
        }
        if (handOffToWaiter || closed.get() || (!moreReadyToDrain && !drainRequested.get())) {
          return;
        }
      }
    }

    @GuardedBy("sendLock")
    private void drainBatchLocked(int maxMessages, long maxBytes) {
      if (closed.get()) {
        return;
      }
      long bytesToRelease = 0L;
      try {
        if (halfClosePending && localCreditRemaining > 0) {
          bytesToRelease += localCreditRemaining;
          localCreditRemaining = 0L;
        }
        if (inFlightPoolBytes > 0
            && ((!halfClosed && delegate().isReady())
                || (halfClosed && postHalfCloseReady.getAndSet(false)))) {
          bytesToRelease += inFlightPoolBytes;
          inFlightPoolBytes = 0L;
          inFlightPipelinedMessages = 0;
        }
        int drainedMessages = 0;
        long drainedBytes = 0L;
        while (!overflowQueue.isEmpty()
            && !closed.get()
            && drainedMessages < maxMessages
            && drainedBytes < maxBytes) {
          if (!delegate().isReady()) {
            @Nullable ReqT next = overflowQueue.peekFirst();
            if (next == null) {
              break;
            }
            long nextSize = estimateMessageSizeBytes(next);
            if (nextSize <= largeMsgPipelineThreshold
                || inFlightPipelinedMessages >= MAX_PIPELINED_LARGE_MESSAGES
                || inFlightPoolBytes + nextSize > maxPipelinedLargeBytes) {
              break;
            }
            overflowQueue.pollFirst();
            boolean sent = false;
            try {
              delegate().sendMessage(next);
              sent = true;
            } finally {
              if (!sent && !closed.get()) {
                bytesToRelease += nextSize;
              }
            }
            if (closed.get()) {
              return;
            }
            inFlightPoolBytes += nextSize;
            inFlightPipelinedMessages++;
            drainedMessages++;
            drainedBytes += nextSize;
            continue;
          }
          if (inFlightPoolBytes > 0) {
            bytesToRelease += inFlightPoolBytes;
            inFlightPoolBytes = 0L;
            inFlightPipelinedMessages = 0;
          }
          @Nullable ReqT msg = overflowQueue.pollFirst();
          if (msg == null) {
            break;
          }
          long msgSize = estimateMessageSizeBytes(msg);
          boolean sent = false;
          try {
            delegate().sendMessage(msg);
            sent = true;
          } finally {
            if (!sent && !closed.get()) {
              bytesToRelease += msgSize;
            }
          }
          if (closed.get()) {
            return;
          }
          drainedMessages++;
          drainedBytes += msgSize;
          long excess = msgSize - perStreamReservedBytes;
          if (excess >= oversizedExcessThreshold && !delegate().isReady()) {
            inFlightPoolBytes += excess;
            bytesToRelease += perStreamReservedBytes;
          } else {
            bytesToRelease += msgSize;
          }
        }
        if (!closed.get() && overflowQueue.isEmpty()) {
          shrinkOverflowQueueIfEmptyLocked();
          // Release ready in-flight/local bytes BEFORE calling delegate().halfClose(), because
          // gRPC's ClientCallImpl.isReady() permanently returns false once halfClose() is called.
          if (!halfClosed && delegate().isReady()) {
            if (inFlightPoolBytes > 0) {
              bytesToRelease += inFlightPoolBytes;
              inFlightPoolBytes = 0L;
              inFlightPipelinedMessages = 0;
            }
            if (localCreditRemaining > 0) {
              bytesToRelease += localCreditRemaining;
              localCreditRemaining = 0L;
            }
          }
          if (halfClosePending && !halfClosed && !closed.get()) {
            if (localCreditRemaining > 0) {
              bytesToRelease += localCreditRemaining;
              localCreditRemaining = 0L;
            }
            if (inFlightPoolBytes > 0) {
              postHalfCloseReady.set(false);
              if (delegate().isReady()) {
                bytesToRelease += inFlightPoolBytes;
                inFlightPoolBytes = 0L;
                inFlightPipelinedMessages = 0;
              }
            }
            halfClosed = true;
            delegate().halfClose();
          }
        }
      } finally {
        if (!closed.get()) {
          updateOverflowActiveLocked();
          if (bytesToRelease > 0) {
            addPendingNotifiersLocked(handle.releaseBytesCollectWaiters(bytesToRelease));
          }
        }
      }
    }

    private void closeAndUnregister() {
      boolean firstClose = closed.compareAndSet(false, true);
      @Nullable List<Runnable> toWake = null;
      sendLock.lock();
      try {
        try {
          if (firstClose) {
            overflowQueue = new ArrayDeque<>();
            overflowHighWaterMark = 0;
            localCreditRemaining = 0L;
            inFlightPoolBytes = 0L;
            inFlightPipelinedMessages = 0;
            halfClosePending = false;
            overflowActive = false;
            addPendingNotifiersLocked(handle.unregisterCollectWaiters());
          }
        } finally {
          toWake = takePendingNotifiersLocked();
        }
      } finally {
        sendLock.unlock();
        // Always mark closed before running notifiers or returning to onClose()/cancel(),
        // even if another thread already won closed.compareAndSet().
        readyGate.markClosed();
        runNotifiers(toWake);
      }
    }
  }
}
