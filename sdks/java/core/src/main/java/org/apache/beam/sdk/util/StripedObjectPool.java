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
package org.apache.beam.sdk.util;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.apache.beam.sdk.annotations.Internal;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A bounded, lock-free, cache-line-padded striped object pool sized to CPU cores rather than thread
 * count.
 *
 * <p>Unlike {@link ThreadLocal}-backed pools, total memory retained across the JVM is strictly
 * bounded by {@link #slotCount()} even when hundreds of platform threads are blocked in IO or when
 * virtual threads are used, and there is no {@code ThreadLocal -> ClassLoader} retention cycle.
 *
 * <p>Each {@link #acquire()} atomically removes an entry from the pool (or invokes the factory on a
 * miss), guaranteeing exclusive ownership across concurrent threads and re-entrant nested calls on
 * the same thread. Callers should always pair {@link #acquire()} with {@link #release(Object)} in a
 * {@code try/finally} block.
 */
@Internal
public final class StripedObjectPool<T> {
  private static final int DEFAULT_MIN_SLOTS = 8;
  private static final int DEFAULT_MAX_SLOTS = 64;
  // Pad each slot to 16 references (64 bytes w/ compressed oops, 128 bytes w/o) so concurrent
  // threads hitting adjacent stripes do not false-share a cache line.
  private static final int SLOT_STRIDE = 16;
  private static final int PROBE_ATTEMPTS = 4;

  private final int slotCount;
  private final int slotMask;
  private final int stripeShift;
  private final int probeAttempts;
  private final Supplier<T> factory;
  private final @Nullable Predicate<T> resetBeforeRelease;
  private final AtomicReferenceArray<@Nullable T> slots;

  private StripedObjectPool(
      int slotCount, Supplier<T> factory, @Nullable Predicate<T> resetBeforeRelease) {
    checkArgument(
        slotCount > 0
            && slotCount <= Integer.MAX_VALUE / SLOT_STRIDE
            && (slotCount & (slotCount - 1)) == 0,
        "slotCount must be a positive power of two <= %s: %s",
        Integer.MAX_VALUE / SLOT_STRIDE,
        slotCount);
    this.slotCount = slotCount;
    this.slotMask = slotCount - 1;
    // Extract the top log2(slotCount) bits of the Fibonacci hash (0..31); for slotCount == 1,
    // slotMask == 0 masks the result to 0 regardless of shift.
    this.stripeShift = Integer.numberOfLeadingZeros(slotMask);
    this.probeAttempts = Math.min(PROBE_ATTEMPTS, slotCount);
    this.factory = checkNotNull(factory, "factory");
    this.resetBeforeRelease = resetBeforeRelease;
    this.slots = new AtomicReferenceArray<>(slotCount * SLOT_STRIDE);
  }

  /**
   * Creates a core-sized pool ({@code 2 * availableProcessors} rounded up to a power of two within
   * {@code [8, 64]}) whose entries require no reset on release.
   */
  public static <T> StripedObjectPool<T> coreSized(Supplier<T> factory) {
    return new StripedObjectPool<>(
        computePoolSlots(Runtime.getRuntime().availableProcessors()), factory, null);
  }

  /**
   * Creates a core-sized pool ({@code 2 * availableProcessors} rounded up to a power of two within
   * {@code [8, 64]}) that invokes {@code resetBeforeRelease} before returning an entry to the pool.
   * Returning {@code false} from {@code resetBeforeRelease} discards the entry instead of pooling
   * it (for example, when a growable buffer exceeds a size cap).
   */
  public static <T> StripedObjectPool<T> coreSized(
      Supplier<T> factory, Predicate<T> resetBeforeRelease) {
    return new StripedObjectPool<>(
        computePoolSlots(Runtime.getRuntime().availableProcessors()),
        factory,
        checkNotNull(resetBeforeRelease, "resetBeforeRelease"));
  }

  /** Creates a pool with an explicit positive power-of-two {@code slotCount} and no reset hook. */
  public static <T> StripedObjectPool<T> withSlots(int slotCount, Supplier<T> factory) {
    return new StripedObjectPool<>(slotCount, factory, null);
  }

  /**
   * Creates a pool with an explicit positive power-of-two {@code slotCount} and a reset/retention
   * predicate invoked before CAS publication on {@link #release(Object)}.
   */
  public static <T> StripedObjectPool<T> withSlots(
      int slotCount, Supplier<T> factory, Predicate<T> resetBeforeRelease) {
    return new StripedObjectPool<>(
        slotCount, factory, checkNotNull(resetBeforeRelease, "resetBeforeRelease"));
  }

  /** Computes the core-sized power-of-two slot count in {@code [8, 64]}. */
  public static int computePoolSlots(int availableProcessors) {
    if (availableProcessors <= DEFAULT_MIN_SLOTS / 2) {
      return DEFAULT_MIN_SLOTS;
    }
    if (availableProcessors >= DEFAULT_MAX_SLOTS / 2) {
      return DEFAULT_MAX_SLOTS;
    }
    int target = availableProcessors * 2;
    return Integer.highestOneBit(target - 1) << 1;
  }

  /** Maximum number of objects this pool can retain simultaneously. */
  public int slotCount() {
    return slotCount;
  }

  /** Approximate snapshot of the number of currently pooled objects (primarily for testing). */
  public int pooledCount() {
    int count = 0;
    for (int i = 0; i < slotCount; i++) {
      if (slots.get(i * SLOT_STRIDE) != null) {
        count++;
      }
    }
    return count;
  }

  @VisibleForTesting
  int stripeStart(long threadId) {
    int hash = ((int) (threadId ^ (threadId >>> 32))) * 0x9e3779b9;
    return (hash >>> stripeShift) & slotMask;
  }

  private int stripeStart() {
    return stripeStart(Thread.currentThread().getId());
  }

  /** Acquires an exclusive instance from the pool, or creates a fresh one via the factory. */
  public T acquire() {
    int start = stripeStart();
    int mask = slotMask;
    int attempts = probeAttempts;
    for (int i = 0; i < attempts; i++) {
      int idx = ((start + i) & mask) * SLOT_STRIDE;
      @Nullable T item = slots.get(idx);
      if (item != null && slots.compareAndSet(idx, item, null)) {
        return item;
      }
    }
    return factory.get();
  }

  /**
   * Returns {@code item} to the pool if accepted by {@code resetBeforeRelease} and a probed stripe
   * is vacant; otherwise discards it for GC.
   */
  public void release(@Nullable T item) {
    if (item == null) {
      return;
    }
    // Reset before CAS publication so mutations happen-before the next acquirer observes the item.
    if (resetBeforeRelease != null && !resetBeforeRelease.test(item)) {
      return;
    }
    int start = stripeStart();
    int mask = slotMask;
    int attempts = probeAttempts;
    for (int i = 0; i < attempts; i++) {
      int idx = ((start + i) & mask) * SLOT_STRIDE;
      if (slots.get(idx) == null && slots.compareAndSet(idx, null, item)) {
        return;
      }
    }
  }
}
