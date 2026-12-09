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
package org.apache.beam.sdk.coders;

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.io.ByteStreams;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.apache.beam.sdk.util.VarInt;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A {@link Coder} which is able to take any existing coder and wrap it such that it is only invoked
 * in the {@link org.apache.beam.sdk.coders.Coder.Context#OUTER outer context}. The data
 * representing the element is prefixed with a length using a variable integer encoding.
 *
 * @param <T> the type of the values being transcoded
 */
public class LengthPrefixCoder<T> extends StructuredCoder<T> {

  static final int MAX_POOLED_BUFFER_SIZE = 64 * 1024;
  private static final int MIN_POOL_SLOTS = 8;
  private static final int MAX_POOL_SLOTS = 64;
  // Pad each slot to 16 references (64 bytes w/ compressed oops, 128 bytes w/o) so concurrent
  // threads hitting adjacent stripes do not false-share a cache line.
  private static final int SLOT_STRIDE = 16;
  private static final int PROBE_ATTEMPTS = 4;

  // Global striped pool sized to CPU cores rather than thread count so idle/IO-blocked threads
  // retain zero buffers, total memory is strictly bounded (<= 64 * 64 KB = 4 MB JVM-wide), and
  // no ThreadLocal -> ClassLoader retention cycle exists.
  @VisibleForTesting
  static final StripedBufferPool BUFFER_POOL =
      new StripedBufferPool(computePoolSlots(Runtime.getRuntime().availableProcessors()));

  @VisibleForTesting
  static int computePoolSlots(int availableProcessors) {
    int target = Math.max(MIN_POOL_SLOTS, Math.min(MAX_POOL_SLOTS, availableProcessors * 2));
    int powerOfTwo = Integer.highestOneBit(target - 1) << 1;
    return Math.min(MAX_POOL_SLOTS, Math.max(MIN_POOL_SLOTS, powerOfTwo));
  }

  @VisibleForTesting
  static final class StripedBufferPool {
    private final int slotCount;
    private final int slotMask;
    private final AtomicReferenceArray<@Nullable ReusableByteArrayOutputStream> slots;

    StripedBufferPool(int slotCount) {
      if (slotCount <= 0 || (slotCount & (slotCount - 1)) != 0) {
        throw new IllegalArgumentException(
            "slotCount must be a positive power of two: " + slotCount);
      }
      this.slotCount = slotCount;
      this.slotMask = slotCount - 1;
      this.slots = new AtomicReferenceArray<>(slotCount * SLOT_STRIDE);
    }

    int slotCount() {
      return slotCount;
    }

    int pooledCount() {
      int count = 0;
      for (int i = 0; i < slotCount; i++) {
        if (slots.get(i * SLOT_STRIDE) != null) {
          count++;
        }
      }
      return count;
    }

    private int stripeStart() {
      long id = Thread.currentThread().getId();
      int hash = ((int) (id ^ (id >>> 32))) * 0x9e3779b9;
      return (hash >>> 24) & slotMask;
    }

    ReusableByteArrayOutputStream acquire() {
      int start = stripeStart();
      int mask = slotMask;
      int attempts = Math.min(PROBE_ATTEMPTS, slotCount);
      for (int i = 0; i < attempts; i++) {
        int idx = ((start + i) & mask) * SLOT_STRIDE;
        if (slots.get(idx) != null) {
          @Nullable ReusableByteArrayOutputStream buf = slots.getAndSet(idx, null);
          if (buf != null) {
            return buf;
          }
        }
      }
      return new ReusableByteArrayOutputStream();
    }

    void release(ReusableByteArrayOutputStream buf) {
      if (buf.capacity() > MAX_POOLED_BUFFER_SIZE) {
        return;
      }
      // Reset before publishing via CAS so the zeroed count happens-before the next acquirer.
      buf.resetFast();
      int start = stripeStart();
      int mask = slotMask;
      int attempts = Math.min(PROBE_ATTEMPTS, slotCount);
      for (int i = 0; i < attempts; i++) {
        int idx = ((start + i) & mask) * SLOT_STRIDE;
        if (slots.get(idx) == null && slots.compareAndSet(idx, null, buf)) {
          return;
        }
      }
    }
  }

  @VisibleForTesting
  static final class ReusableByteArrayOutputStream extends OutputStream {
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    private byte[] buf = new byte[256];
    private int count;

    private void ensureCapacity(long minCapacity) {
      if (minCapacity <= buf.length) {
        return;
      }
      if (minCapacity > Integer.MAX_VALUE) {
        throw new OutOfMemoryError();
      }
      long target = Math.max((long) buf.length << 1, minCapacity);
      int newCapacity =
          target <= MAX_ARRAY_SIZE ? (int) target : (int) Math.max(minCapacity, MAX_ARRAY_SIZE);
      buf = Arrays.copyOf(buf, newCapacity);
    }

    @Override
    public void write(int b) {
      ensureCapacity((long) count + 1L);
      buf[count] = (byte) b;
      count += 1;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      Objects.requireNonNull(b);
      if (off < 0 || len < 0 || off > b.length - len) {
        throw new IndexOutOfBoundsException();
      }
      ensureCapacity((long) count + len);
      System.arraycopy(b, off, buf, count, len);
      count += len;
    }

    int sizeFast() {
      return count;
    }

    int capacity() {
      return buf.length;
    }

    void writeToStream(OutputStream out) throws IOException {
      out.write(buf, 0, count);
    }

    void resetFast() {
      count = 0;
    }
  }

  public static <T> LengthPrefixCoder<T> of(Coder<T> valueCoder) {
    checkNotNull(valueCoder, "Coder not expected to be null");
    return new LengthPrefixCoder<>(valueCoder);
  }

  /////////////////////////////////////////////////////////////////////////////

  private final Coder<T> valueCoder;

  private LengthPrefixCoder(Coder<T> valueCoder) {
    this.valueCoder = valueCoder;
  }

  @Override
  public void encode(T value, OutputStream outStream) throws CoderException, IOException {
    if (valueCoder instanceof ByteArrayCoder || valueCoder instanceof StringUtf8Coder) {
      valueCoder.encode(value, outStream, Context.NESTED);
      return;
    }
    ReusableByteArrayOutputStream bos = BUFFER_POOL.acquire();
    try {
      valueCoder.encode(value, bos, Context.OUTER);
      VarInt.encode(bos.sizeFast(), outStream);
      bos.writeToStream(outStream);
    } finally {
      BUFFER_POOL.release(bos);
    }
  }

  @Override
  public T decode(InputStream inStream) throws CoderException, IOException {
    if (valueCoder instanceof ByteArrayCoder || valueCoder instanceof StringUtf8Coder) {
      return valueCoder.decode(inStream, Context.NESTED);
    }
    long size = VarInt.decodeLong(inStream);
    return valueCoder.decode(ByteStreams.limit(inStream, size), Context.OUTER);
  }

  @Override
  public List<? extends Coder<?>> getCoderArguments() {
    return ImmutableList.of(valueCoder);
  }

  /** Gets the value coder that will be prefixed by the length. */
  public Coder<T> getValueCoder() {
    return valueCoder;
  }

  /**
   * {@code LengthPrefixCoder} is deterministic if the nested {@code Coder} is.
   *
   * <p>{@inheritDoc}
   */
  @Override
  public void verifyDeterministic() throws NonDeterministicException {
    valueCoder.verifyDeterministic();
  }

  /**
   * {@code LengthPrefixCoder} is consistent with equals if the nested {@code Coder} is.
   *
   * <p>{@inheritDoc}
   */
  @Override
  public boolean consistentWithEquals() {
    return valueCoder.consistentWithEquals();
  }

  /**
   * Overridden to short-circuit the default {@code StructuredCoder} behavior of encoding and
   * counting the bytes. The size is known to be the size of the value plus the number of bytes
   * required to prefix the length.
   *
   * <p>{@inheritDoc}
   */
  @Override
  protected long getEncodedElementByteSize(T value) throws Exception {
    long valueSize = valueCoder.getEncodedElementByteSize(value);
    return VarInt.getLength(valueSize) + valueSize;
  }

  /**
   * {@code LengthPrefixCoder} is cheap if {@code valueCoder} is cheap.
   *
   * <p>{@inheritDoc}
   */
  @Override
  public boolean isRegisterByteSizeObserverCheap(T value) {
    return valueCoder.isRegisterByteSizeObserverCheap(value);
  }
}
