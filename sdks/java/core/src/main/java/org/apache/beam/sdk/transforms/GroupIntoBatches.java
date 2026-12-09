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
package org.apache.beam.sdk.transforms;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.collect.Iterables;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.util.ShardedKey;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link PTransform} that batches inputs to a desired batch size. Batches will contain only
 * elements of a single key.
 *
 * <p>Elements are buffered until there are enough elements for a batch, at which point they are
 * emitted to the output {@link PCollection}. A {@code maxBufferingDuration} can be set to emit
 * output early and avoid waiting for a full batch forever.
 *
 * <p>Batches can be triggered either based on element count or byte size. {@link #ofSize} is used
 * to specify a maximum element count while {@link #ofByteSize} is used to specify a maximum byte
 * size. The single-argument {@link #ofByteSize} uses the input coder to determine the encoded byte
 * size of each element. However, this may not always be what is desired. A user may want to control
 * batching based on a different byte size (e.g. the memory usage of the decoded Java object) or the
 * input coder may not be able to efficiently determine the elements' byte size. For these cases, we
 * also provide the two-argument {@link #ofByteSize} allowing the user to pass in a function to be
 * used to determine the byte size of an element.
 *
 * <p>Windows are preserved (batches contain elements from the same window). Batches may contain
 * elements from more than one bundle.
 *
 * <p>Example 1 (batch call a webservice and get return codes):
 *
 * <pre>{@code
 * PCollection<KV<String, String>> input = ...;
 * long batchSize = 100L;
 * PCollection<KV<String, Iterable<String>>> batched = input
 *     .apply(GroupIntoBatches.<String, String>ofSize(batchSize))
 *     .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())))
 *     .apply(ParDo.of(new DoFn<KV<String, Iterable<String>>, KV<String, String>>() }{
 *        {@literal @}{@code ProcessElement
 *         public void processElement(@Element KV<String, Iterable<String>> element,
 *             OutputReceiver<KV<String, String>> r) {
 *             r.output(KV.of(element.getKey(), callWebService(element.getValue())));
 *         }
 *     }));
 * }</pre>
 *
 * <p>Example 2 (batch unbounded input in a global window):
 *
 * <pre>{@code
 * PCollection<KV<String, String>> unboundedInput = ...;
 * long batchSize = 100L;
 * Duration maxBufferingDuration = Duration.standardSeconds(10);
 * PCollection<KV<String, Iterable<String>>> batched = unboundedInput
 *     .apply(Window.<KV<String, String>>into(new GlobalWindows())
 *         .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
 *         .discardingFiredPanes())
 *     .apply(GroupIntoBatches.<String, String>ofSize(batchSize)
 *         .withMaxBufferingDuration(maxBufferingDuration));
 * }</pre>
 */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes",
})
public class GroupIntoBatches<K, InputT>
    extends PTransform<PCollection<KV<K, InputT>>, PCollection<KV<K, Iterable<InputT>>>> {

  /** Default per-bundle memory cap (8 MiB) when in-bundle pre-batching is enabled. */
  public static final long DEFAULT_MAX_IN_BUNDLE_BUFFER_BYTES = 8L * 1024L * 1024L;

  /**
   * Wrapper class for batching parameters supplied by users. Shared by both {@link
   * GroupIntoBatches} and {@link GroupIntoBatches.WithShardedKey}.
   */
  @AutoValue
  public abstract static class BatchingParams<InputT> implements Serializable {
    public static <InputT> BatchingParams<InputT> createDefault() {
      return new AutoValue_GroupIntoBatches_BatchingParams(
          Long.MAX_VALUE, Long.MAX_VALUE, null, Duration.ZERO, 0L);
    }

    public static <InputT> BatchingParams<InputT> create(
        long batchSize,
        long batchSizeBytes,
        SerializableFunction<InputT, Long> elementByteSize,
        Duration maxBufferingDuration) {
      return create(batchSize, batchSizeBytes, elementByteSize, maxBufferingDuration, 0L);
    }

    public static <InputT> BatchingParams<InputT> create(
        long batchSize,
        long batchSizeBytes,
        SerializableFunction<InputT, Long> elementByteSize,
        Duration maxBufferingDuration,
        long maxInBundleBufferBytes) {
      return new AutoValue_GroupIntoBatches_BatchingParams(
          batchSize, batchSizeBytes, elementByteSize, maxBufferingDuration, maxInBundleBufferBytes);
    }

    public abstract long getBatchSize();

    public abstract long getBatchSizeBytes();

    @Nullable
    public abstract SerializableFunction<InputT, Long> getElementByteSize();

    public abstract Duration getMaxBufferingDuration();

    /**
     * Maximum per-bundle buffer size in bytes for in-bundle pre-batching. A non-positive value
     * ({@code <= 0}) indicates pre-batching is disabled.
     */
    public abstract long getMaxInBundleBufferBytes();

    public boolean isPreBatchingEnabled() {
      return getMaxInBundleBufferBytes() > 0;
    }

    public SerializableFunction<InputT, Long> getWeigher(Coder<InputT> valueCoder) {
      SerializableFunction<InputT, Long> weigher = getElementByteSize();
      if (getBatchSizeBytes() < Long.MAX_VALUE) {
        if (weigher == null) {
          // If the user didn't specify a byte-size function, then use the Coder to determine the
          // byte
          // size.
          // Note: if Coder.isRegisterByteSizeObserverCheap == false, then this will be expensive.
          weigher =
              (InputT element) -> {
                try {
                  ByteSizeObserver observer = new ByteSizeObserver();
                  valueCoder.registerByteSizeObserver(element, observer);
                  observer.advance();
                  return observer.getElementByteSize();
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              };
        }
      }
      return weigher;
    }
  }

  private final BatchingParams<InputT> params;
  private static final UUID workerUuid = UUID.randomUUID();

  private GroupIntoBatches(BatchingParams<InputT> params) {
    this.params = params;
  }

  /** Aim to create batches each with the specified element count. */
  public static <K, InputT> GroupIntoBatches<K, InputT> ofSize(long batchSize) {
    checkArgument(batchSize < Long.MAX_VALUE, "batchSize must be less than Long.MAX_VALUE");
    return new GroupIntoBatches<K, InputT>(BatchingParams.createDefault()).withSize(batchSize);
  }

  /**
   * Aim to create batches each with the specified byte size.
   *
   * <p>This option uses the PCollection's coder to determine the byte size of each element. This
   * may not always be what is desired (e.g. the encoded size is not the same as the memory usage of
   * the Java object). This is also only recommended if the coder returns true for
   * isRegisterByteSizeObserverCheap, otherwise the transform will perform a possibly-expensive
   * encoding of each element in order to measure its byte size. An alternate approach is to use
   * {@link #ofByteSize(long, SerializableFunction)} to specify code to calculate the byte size.
   */
  public static <K, InputT> GroupIntoBatches<K, InputT> ofByteSize(long batchSizeBytes) {
    return new GroupIntoBatches<K, InputT>(BatchingParams.createDefault())
        .withByteSize(batchSizeBytes);
  }

  /**
   * Aim to create batches each with the specified byte size. The provided function is used to
   * determine the byte size of each element.
   */
  public static <K, InputT> GroupIntoBatches<K, InputT> ofByteSize(
      long batchSizeBytes, SerializableFunction<InputT, Long> getElementByteSize) {
    return new GroupIntoBatches<K, InputT>(BatchingParams.createDefault())
        .withByteSize(batchSizeBytes, getElementByteSize);
  }

  /** Returns user supplied parameters for batching. */
  public BatchingParams<InputT> getBatchingParams() {
    return params;
  }

  @Override
  public String toString() {
    return super.toString() + ", params=" + params;
  }

  @Override
  public void populateDisplayData(DisplayData.Builder builder) {
    super.populateDisplayData(builder);
    if (params.getBatchSize() < Long.MAX_VALUE) {
      builder.add(DisplayData.item("batchSize", params.getBatchSize()));
    }
    if (params.getBatchSizeBytes() < Long.MAX_VALUE) {
      builder.add(DisplayData.item("batchSizeBytes", params.getBatchSizeBytes()));
    }
    if (params.getMaxBufferingDuration().isLongerThan(Duration.ZERO)) {
      builder.add(DisplayData.item("maxBufferingDuration", params.getMaxBufferingDuration()));
    }
    if (params.isPreBatchingEnabled()) {
      builder.add(DisplayData.item("maxInBundleBufferBytes", params.getMaxInBundleBufferBytes()));
    }
  }

  /** See {@link #ofSize(long)}. */
  public GroupIntoBatches<K, InputT> withSize(long batchSize) {
    checkArgument(batchSize < Long.MAX_VALUE, "batchSize must be less than Long.MAX_VALUE");
    return new GroupIntoBatches<>(
        BatchingParams.create(
            batchSize,
            params.getBatchSizeBytes(),
            params.getElementByteSize(),
            params.getMaxBufferingDuration(),
            params.getMaxInBundleBufferBytes()));
  }

  /** See {@link #ofByteSize(long)}. */
  public GroupIntoBatches<K, InputT> withByteSize(long batchSizeBytes) {
    checkArgument(
        batchSizeBytes < Long.MAX_VALUE, "batchSizeBytes must be less than Long.MAX_VALUE");
    return new GroupIntoBatches<>(
        BatchingParams.create(
            params.getBatchSize(),
            batchSizeBytes,
            params.getElementByteSize(),
            params.getMaxBufferingDuration(),
            params.getMaxInBundleBufferBytes()));
  }

  /** See {@link #ofByteSize(long, SerializableFunction)}. */
  public GroupIntoBatches<K, InputT> withByteSize(
      long batchSizeBytes, SerializableFunction<InputT, Long> getElementByteSize) {
    checkArgument(
        batchSizeBytes < Long.MAX_VALUE, "batchSizeBytes must be less than Long.MAX_VALUE");
    return new GroupIntoBatches<>(
        BatchingParams.create(
            params.getBatchSize(),
            batchSizeBytes,
            getElementByteSize,
            params.getMaxBufferingDuration(),
            params.getMaxInBundleBufferBytes()));
  }

  /**
   * Sets a time limit (in processing time) on how long an incomplete batch of elements is allowed
   * to be buffered. Once a batch is flushed to output, the timer is reset. The provided limit must
   * be a positive duration or zero; a zero buffering duration effectively means no limit.
   */
  public GroupIntoBatches<K, InputT> withMaxBufferingDuration(Duration duration) {
    checkArgument(
        duration != null && !duration.isShorterThan(Duration.ZERO),
        "max buffering duration should be a non-negative value");
    return new GroupIntoBatches<>(
        BatchingParams.create(
            params.getBatchSize(),
            params.getBatchSizeBytes(),
            params.getElementByteSize(),
            duration,
            params.getMaxInBundleBufferBytes()));
  }

  /**
   * Enables in-bundle pre-batching with the default per-bundle memory cap ({@link
   * #DEFAULT_MAX_IN_BUNDLE_BUFFER_BYTES}).
   *
   * <p>When enabled, incoming elements are grouped in worker memory per {@code (window, pane, key)}
   * within each bundle before shuffling into the stateful batching {@link DoFn}, reducing shuffle
   * message counts and per-element state mutations.
   *
   * <p>Note: enabling or disabling pre-batching changes the persisted {@code BagState} coder and is
   * not update-compatible with existing streaming jobs that were started with a different setting.
   */
  public GroupIntoBatches<K, InputT> withPreBatching() {
    return withPreBatching(DEFAULT_MAX_IN_BUNDLE_BUFFER_BYTES);
  }

  /**
   * Enables in-bundle pre-batching with a custom per-bundle memory cap in bytes.
   *
   * <p>When buffered elements in a bundle reach {@code maxInBundleBufferBytes}, the largest key's
   * buffered list is flushed immediately mid-bundle; all remaining lists are flushed in {@code
   * FinishBundle}.
   *
   * <p>Note: enabling or disabling pre-batching changes the persisted {@code BagState} coder and is
   * not update-compatible with existing streaming jobs that were started with a different setting.
   */
  public GroupIntoBatches<K, InputT> withPreBatching(long maxInBundleBufferBytes) {
    checkArgument(maxInBundleBufferBytes > 0, "maxInBundleBufferBytes must be positive");
    return new GroupIntoBatches<>(
        BatchingParams.create(
            params.getBatchSize(),
            params.getBatchSizeBytes(),
            params.getElementByteSize(),
            params.getMaxBufferingDuration(),
            maxInBundleBufferBytes));
  }

  /**
   * Outputs batched elements associated with sharded input keys. By default, keys are sharded to
   * such that the input elements with the same key are spread to all available threads executing
   * the transform. Runners may override the default sharding to do a better load balancing during
   * the execution time.
   */
  public WithShardedKey withShardedKey() {
    return new WithShardedKey();
  }

  public class WithShardedKey
      extends PTransform<
          PCollection<KV<K, InputT>>, PCollection<KV<ShardedKey<K>, Iterable<InputT>>>> {
    private WithShardedKey() {}

    /** Returns user supplied parameters for batching. */
    public BatchingParams<InputT> getBatchingParams() {
      return params;
    }

    @Override
    public PCollection<KV<ShardedKey<K>, Iterable<InputT>>> expand(
        PCollection<KV<K, InputT>> input) {
      checkArgument(
          input.getCoder() instanceof KvCoder,
          "coder specified in the input PCollection is not a KvCoder");
      KvCoder<K, InputT> inputCoder = (KvCoder<K, InputT>) input.getCoder();
      Coder<K> keyCoder = (Coder<K>) inputCoder.getCoderArguments().get(0);
      Coder<InputT> valueCoder = (Coder<InputT>) inputCoder.getCoderArguments().get(1);

      return input
          .apply(
              MapElements.via(
                  new SimpleFunction<KV<K, InputT>, KV<ShardedKey<K>, InputT>>() {
                    @Override
                    public KV<ShardedKey<K>, InputT> apply(KV<K, InputT> input) {
                      long tid = Thread.currentThread().getId();
                      ByteBuffer buffer = ByteBuffer.allocate(3 * Long.BYTES);
                      buffer.putLong(workerUuid.getMostSignificantBits());
                      buffer.putLong(workerUuid.getLeastSignificantBits());
                      buffer.putLong(tid);
                      return KV.of(ShardedKey.of(input.getKey(), buffer.array()), input.getValue());
                    }
                  }))
          .setCoder(KvCoder.of(ShardedKey.Coder.of(keyCoder), valueCoder))
          .apply(new GroupIntoBatches<>(getBatchingParams()));
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      if (params.getBatchSize() < Long.MAX_VALUE) {
        builder.add(DisplayData.item("batchSize", params.getBatchSize()));
      }
      if (params.getBatchSizeBytes() < Long.MAX_VALUE) {
        builder.add(DisplayData.item("batchSizeBytes", params.getBatchSizeBytes()));
      }
      if (params.getMaxBufferingDuration().isLongerThan(Duration.ZERO)) {
        builder.add(DisplayData.item("maxBufferingDuration", params.getMaxBufferingDuration()));
      }
      if (params.isPreBatchingEnabled()) {
        builder.add(DisplayData.item("maxInBundleBufferBytes", params.getMaxInBundleBufferBytes()));
      }
    }
  }

  private static class ByteSizeObserver extends ElementByteSizeObserver {
    private long elementByteSize = 0;

    @Override
    protected void reportElementSize(long elementByteSize) {
      this.elementByteSize += elementByteSize;
    }

    public long getElementByteSize() {
      return this.elementByteSize;
    }
  }

  @Override
  public PCollection<KV<K, Iterable<InputT>>> expand(PCollection<KV<K, InputT>> input) {
    Duration allowedLateness = input.getWindowingStrategy().getAllowedLateness();
    checkArgument(
        input.getCoder() instanceof KvCoder,
        "coder specified in the input PCollection is not a KvCoder");
    KvCoder<K, InputT> inputCoder = (KvCoder<K, InputT>) input.getCoder();
    final Coder<K> keyCoder = (Coder<K>) inputCoder.getCoderArguments().get(0);
    final Coder<InputT> valueCoder = (Coder<InputT>) inputCoder.getCoderArguments().get(1);

    SerializableFunction<InputT, Long> weigher = params.getWeigher(valueCoder);
    if (params.isPreBatchingEnabled()) {
      return input
          .apply(
              "PreBatch",
              ParDo.of(
                  new PreBatchDoFn<>(
                      params.getMaxInBundleBufferBytes(), keyCoder, valueCoder, weigher)))
          .setCoder(KvCoder.of(keyCoder, ListCoder.of(valueCoder)))
          .apply(
              "GroupIntoBatches",
              ParDo.of(
                  new PreBatchedGroupIntoBatchesDoFn<>(
                      params.getBatchSize(),
                      params.getBatchSizeBytes(),
                      weigher,
                      params.getMaxBufferingDuration(),
                      allowedLateness,
                      valueCoder)))
          .setCoder(KvCoder.of(keyCoder, IterableCoder.of(valueCoder)));
    }
    return input.apply(
        ParDo.of(
            new GroupIntoBatchesDoFn<>(
                params.getBatchSize(),
                params.getBatchSizeBytes(),
                weigher,
                params.getMaxBufferingDuration(),
                allowedLateness,
                valueCoder)));
  }

  /**
   * Stateless in-bundle pre-batching {@link DoFn} that groups elements by {@code (window, pane,
   * key)} into {@code List<InputT>} within each bundle, bounded by {@code maxInBundleBufferBytes}.
   */
  @VisibleForTesting
  static class PreBatchDoFn<K, InputT> extends DoFn<KV<K, InputT>, KV<K, List<InputT>>> {
    private static final Counter INPUT_ELEMENTS =
        Metrics.counter(PreBatchDoFn.class, "preBatchInputElements");
    private static final Counter OUTPUT_LISTS =
        Metrics.counter(PreBatchDoFn.class, "preBatchOutputLists");
    private static final Counter MID_BUNDLE_FLUSHES =
        Metrics.counter(PreBatchDoFn.class, "preBatchMidBundleFlushes");

    private final long maxInBundleBufferBytes;
    private final Coder<K> keyCoder;
    private final Coder<InputT> valueCoder;
    @Nullable private final SerializableFunction<InputT, Long> weigher;

    private transient @Nullable Map<WindowedKey, BufferedList<K, InputT>> buffers;
    private transient long bufferedBytes;

    PreBatchDoFn(
        long maxInBundleBufferBytes,
        Coder<K> keyCoder,
        Coder<InputT> valueCoder,
        @Nullable SerializableFunction<InputT, Long> weigher) {
      this.maxInBundleBufferBytes = maxInBundleBufferBytes;
      this.keyCoder = keyCoder;
      this.valueCoder = valueCoder;
      this.weigher = weigher;
    }

    @Setup
    public void setup() {
      buffers = new LinkedHashMap<>();
      bufferedBytes = 0L;
    }

    @StartBundle
    public void startBundle() {
      if (buffers == null) {
        buffers = new LinkedHashMap<>();
      }
      buffers.clear();
      bufferedBytes = 0L;
    }

    @ProcessElement
    public void processElement(
        @Element KV<K, InputT> element,
        @Timestamp Instant timestamp,
        BoundedWindow window,
        PaneInfo pane,
        OutputReceiver<KV<K, List<InputT>>> out) {
      INPUT_ELEMENTS.inc();
      Map<WindowedKey, BufferedList<K, InputT>> map = Objects.requireNonNull(buffers);
      K key = element.getKey();
      Object structuralKey = key == null ? null : keyCoder.structuralValue(key);
      WindowedKey windowedKey = new WindowedKey(window, pane, structuralKey);
      BufferedList<K, InputT> buf =
          map.computeIfAbsent(windowedKey, k -> new BufferedList<>(key, timestamp, window, pane));
      InputT value = element.getValue();
      long size = estimateElementBytes(value);
      buf.add(value, size, timestamp);
      bufferedBytes += size;

      if (bufferedBytes >= maxInBundleBufferBytes) {
        flushLargestKey(map, out);
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext c) {
      if (buffers == null || buffers.isEmpty()) {
        return;
      }
      for (BufferedList<K, InputT> buf : buffers.values()) {
        OUTPUT_LISTS.inc();
        c.output(KV.of(buf.key, buf.items), buf.minTimestamp, buf.window);
      }
      buffers.clear();
      bufferedBytes = 0L;
    }

    @Teardown
    public void teardown() {
      buffers = null;
      bufferedBytes = 0L;
    }

    @Override
    public Duration getAllowedTimestampSkew() {
      // Mid-bundle flushes may emit a key whose minTimestamp is earlier than the current element's
      // timestamp. This is safe because all buffered elements belong to the same bundle.
      return Duration.millis(Long.MAX_VALUE);
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder.add(DisplayData.item("maxInBundleBufferBytes", maxInBundleBufferBytes));
    }

    private long estimateElementBytes(InputT value) {
      long size;
      if (weigher != null) {
        size = weigher.apply(value);
      } else {
        try {
          ByteSizeObserver observer = new ByteSizeObserver();
          valueCoder.registerByteSizeObserver(value, observer);
          observer.advance();
          size = observer.getElementByteSize();
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
      return Math.max(1L, size);
    }

    private void flushLargestKey(
        Map<WindowedKey, BufferedList<K, InputT>> map, OutputReceiver<KV<K, List<InputT>>> out) {
      WindowedKey largestKey = null;
      BufferedList<K, InputT> largestBuf = null;
      for (Map.Entry<WindowedKey, BufferedList<K, InputT>> entry : map.entrySet()) {
        if (largestBuf == null || entry.getValue().bytes > largestBuf.bytes) {
          largestKey = entry.getKey();
          largestBuf = entry.getValue();
        }
      }
      if (largestKey != null && largestBuf != null) {
        map.remove(largestKey);
        bufferedBytes -= largestBuf.bytes;
        MID_BUNDLE_FLUSHES.inc();
        OUTPUT_LISTS.inc();
        out.outputWindowedValue(
            KV.of(largestBuf.key, largestBuf.items),
            largestBuf.minTimestamp,
            Collections.singletonList(largestBuf.window),
            largestBuf.pane);
      }
    }

    private static final class BufferedList<K, InputT> {
      final K key;
      final List<InputT> items = new ArrayList<>();
      final BoundedWindow window;
      final PaneInfo pane;
      Instant minTimestamp;
      long bytes;

      BufferedList(K key, Instant initialTs, BoundedWindow window, PaneInfo pane) {
        this.key = key;
        this.minTimestamp = initialTs;
        this.window = window;
        this.pane = pane;
      }

      void add(InputT item, long itemBytes, Instant ts) {
        items.add(item);
        bytes += itemBytes;
        if (ts.isBefore(minTimestamp)) {
          minTimestamp = ts;
        }
      }
    }

    private static final class WindowedKey {
      final BoundedWindow window;
      final PaneInfo pane;
      @Nullable final Object structuralKey;

      WindowedKey(BoundedWindow window, PaneInfo pane, @Nullable Object structuralKey) {
        this.window = window;
        this.pane = pane;
        this.structuralKey = structuralKey;
      }

      @Override
      public boolean equals(@Nullable Object o) {
        if (this == o) {
          return true;
        }
        if (!(o instanceof WindowedKey)) {
          return false;
        }
        WindowedKey other = (WindowedKey) o;
        return Objects.equals(window, other.window)
            && Objects.equals(pane, other.pane)
            && Objects.equals(structuralKey, other.structuralKey);
      }

      @Override
      public int hashCode() {
        return Objects.hash(window, pane, structuralKey);
      }
    }
  }

  /**
   * Stateful batching {@link DoFn} consuming pre-batched {@code KV<K, List<InputT>>} records,
   * persisting {@code BagState<List<InputT>>} via {@link ListCoder}, triggering on logical element
   * counts and byte sizes, and flattening {@code Iterable<List<InputT>>} back to {@code
   * Iterable<InputT>} on output.
   */
  @VisibleForTesting
  static class PreBatchedGroupIntoBatchesDoFn<K, InputT>
      extends DoFn<KV<K, List<InputT>>, KV<K, Iterable<InputT>>> {

    private static final Logger LOG = LoggerFactory.getLogger(PreBatchedGroupIntoBatchesDoFn.class);
    private final long batchSize;
    private final long batchSizeBytes;
    @Nullable private final SerializableFunction<InputT, Long> weigher;
    private final Duration maxBufferingDuration;
    private final Duration allowedLateness;

    private static final String TIMER_HOLD_ID = "watermarkHold";

    @TimerId(TIMER_HOLD_ID)
    private final TimerSpec holdTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    private static final String END_OF_BUFFERING_ID = "endOfBuffering";

    @TimerId(END_OF_BUFFERING_ID)
    private final TimerSpec bufferingTimer = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    private static final String BATCH_ID = "batch";

    @StateId(BATCH_ID)
    private final StateSpec<BagState<List<InputT>>> batchSpec;

    private static final String NUM_ELEMENTS_IN_BATCH_ID = "numElementsInBatch";

    @StateId(NUM_ELEMENTS_IN_BATCH_ID)
    private final StateSpec<CombiningState<Long, long[], Long>> batchSizeSpec;

    private static final String NUM_BYTES_IN_BATCH_ID = "numBytesInBatch";

    @StateId(NUM_BYTES_IN_BATCH_ID)
    private final StateSpec<CombiningState<Long, long[], Long>> batchSizeBytesSpec;

    private static final String TIMER_TIMESTAMP = "timerTs";

    @StateId(TIMER_TIMESTAMP)
    private final StateSpec<ValueState<Long>> timerTsSpec;

    private static final String MIN_BUFFERED_TS = "minBufferedTs";

    @StateId(MIN_BUFFERED_TS)
    private final StateSpec<CombiningState<Long, long[], Long>> minBufferedTsSpec;

    PreBatchedGroupIntoBatchesDoFn(
        long batchSize,
        long batchSizeBytes,
        @Nullable SerializableFunction<InputT, Long> weigher,
        Duration maxBufferingDuration,
        Duration allowedLateness,
        Coder<InputT> inputValueCoder) {
      this.batchSize = batchSize;
      this.batchSizeBytes = batchSizeBytes;
      this.weigher = weigher;
      this.maxBufferingDuration = maxBufferingDuration;
      this.allowedLateness = allowedLateness;
      this.batchSpec = StateSpecs.bag(ListCoder.of(inputValueCoder));

      Combine.BinaryCombineLongFn sumCombineFn =
          new Combine.BinaryCombineLongFn() {
            @Override
            public long identity() {
              return 0L;
            }

            @Override
            public long apply(long left, long right) {
              return left + right;
            }
          };

      Combine.BinaryCombineLongFn minCombineFn =
          new Combine.BinaryCombineLongFn() {
            @Override
            public long identity() {
              return BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis();
            }

            @Override
            public long apply(long left, long right) {
              return Math.min(left, right);
            }
          };

      this.batchSizeSpec = StateSpecs.combining(sumCombineFn);
      this.batchSizeBytesSpec = StateSpecs.combining(sumCombineFn);
      this.timerTsSpec = StateSpecs.value();
      this.minBufferedTsSpec = StateSpecs.combining(minCombineFn);
    }

    @Override
    public Duration getAllowedTimestampSkew() {
      return Duration.millis(Long.MAX_VALUE);
    }

    @ProcessElement
    public void processElement(
        @TimerId(END_OF_BUFFERING_ID) Timer bufferingTimer,
        @TimerId(TIMER_HOLD_ID) Timer holdTimer,
        @StateId(BATCH_ID) BagState<List<InputT>> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs,
        @Element KV<K, List<InputT>> element,
        @Timestamp Instant elementTs,
        BoundedWindow window,
        OutputReceiver<KV<K, Iterable<InputT>>> receiver) {
      List<InputT> incomingList = element.getValue();
      if (incomingList.isEmpty()) {
        return;
      }

      final boolean shouldCareAboutWeight = weigher != null && batchSizeBytes != Long.MAX_VALUE;
      final boolean shouldCareAboutMaxBufferingDuration =
          maxBufferingDuration.isLongerThan(Duration.ZERO);

      if (shouldCareAboutWeight) {
        storedBatchSizeBytes.readLater();
      }
      storedBatchSize.readLater();
      minBufferedTs.readLater();
      if (shouldCareAboutMaxBufferingDuration) {
        timerTs.readLater();
      }

      long initialCount = storedBatchSize.read();
      long initialBytes = shouldCareAboutWeight ? storedBatchSizeBytes.read() : 0L;
      long oldOutputTs =
          MoreObjects.firstNonNull(
              minBufferedTs.read(), BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis());

      long[] elementWeights = null;
      long incomingBytes = 0L;
      if (shouldCareAboutWeight) {
        elementWeights = new long[incomingList.size()];
        for (int i = 0; i < incomingList.size(); i++) {
          long w = weigher.apply(incomingList.get(i));
          elementWeights[i] = w;
          incomingBytes += w;
        }
      }

      // Fast path: entire pre-batched list fits strictly below count and byte limits.
      if (initialCount + incomingList.size() < batchSize
          && (!shouldCareAboutWeight || initialBytes + incomingBytes < batchSizeBytes)) {
        batch.add(incomingList);
        storedBatchSize.add((long) incomingList.size());
        if (shouldCareAboutWeight) {
          storedBatchSizeBytes.add(incomingBytes);
        }
        minBufferedTs.add(elementTs.getMillis());
        long currentMinBufferedTs = Math.min(oldOutputTs, elementTs.getMillis());
        if (initialCount == 0 || currentMinBufferedTs != oldOutputTs) {
          setTimer(
              bufferingTimer,
              holdTimer,
              timerTs,
              window,
              currentMinBufferedTs,
              shouldCareAboutMaxBufferingDuration);
        }
        return;
      }

      // Boundary-crossing path: emit full batches and buffer any remaining tail as one list.
      K key = element.getKey();
      boolean hasStateInBag = initialCount > 0;
      long currentCount = initialCount;
      long currentBytes = initialBytes;
      int chunkStart = 0;

      for (int i = 0; i < incomingList.size(); i++) {
        long weight = shouldCareAboutWeight ? elementWeights[i] : 0L;

        // Fire early if adding this element would exceed batchSizeBytes.
        if (shouldCareAboutWeight && currentCount > 0 && currentBytes + weight > batchSizeBytes) {
          LOG.debug("*** EARLY FIRE OF BATCH *** for window {}", window);
          List<InputT> chunk = sliceList(incomingList, chunkStart, i);
          emitAndMaybeClear(
              receiver,
              key,
              hasStateInBag,
              oldOutputTs,
              elementTs,
              chunk,
              batch,
              storedBatchSize,
              storedBatchSizeBytes,
              timerTs,
              minBufferedTs,
              bufferingTimer,
              holdTimer);
          hasStateInBag = false;
          currentCount = 0L;
          currentBytes = 0L;
          chunkStart = i;
        }

        currentCount++;
        currentBytes += weight;

        if (currentCount >= batchSize
            || (shouldCareAboutWeight && currentBytes >= batchSizeBytes)) {
          LOG.debug("*** END OF BATCH *** for window {}", window);
          List<InputT> chunk = sliceList(incomingList, chunkStart, i + 1);
          emitAndMaybeClear(
              receiver,
              key,
              hasStateInBag,
              oldOutputTs,
              elementTs,
              chunk,
              batch,
              storedBatchSize,
              storedBatchSizeBytes,
              timerTs,
              minBufferedTs,
              bufferingTimer,
              holdTimer);
          hasStateInBag = false;
          currentCount = 0L;
          currentBytes = 0L;
          chunkStart = i + 1;
        }
      }

      // Buffer any remaining elements in BagState as a single List<InputT>.
      if (chunkStart < incomingList.size()) {
        List<InputT> remainder = sliceList(incomingList, chunkStart, incomingList.size());
        batch.add(remainder);
        storedBatchSize.add((long) remainder.size());
        if (shouldCareAboutWeight) {
          long remainderBytes = hasStateInBag ? incomingBytes : currentBytes;
          storedBatchSizeBytes.add(remainderBytes);
        }
        minBufferedTs.add(elementTs.getMillis());
        long effectiveOldTs =
            hasStateInBag ? oldOutputTs : BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis();
        long currentMinBufferedTs = Math.min(effectiveOldTs, elementTs.getMillis());
        if (!hasStateInBag || currentMinBufferedTs != effectiveOldTs) {
          setTimer(
              bufferingTimer,
              holdTimer,
              timerTs,
              window,
              currentMinBufferedTs,
              shouldCareAboutMaxBufferingDuration);
        }
      }
    }

    @OnTimer(END_OF_BUFFERING_ID)
    public void onBufferingTimer(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        @Timestamp Instant timestamp,
        @Key K key,
        @StateId(BATCH_ID) BagState<List<InputT>> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs,
        @TimerId(END_OF_BUFFERING_ID) Timer bufferingTimer,
        @TimerId(TIMER_HOLD_ID) Timer holdTimer) {
      LOG.debug(
          "*** END OF BUFFERING *** for timer timestamp {} with buffering duration {}",
          timestamp,
          maxBufferingDuration);
      flushBatch(
          receiver, key, batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
      holdTimer.clear();
    }

    @OnWindowExpiration
    public void onWindowExpiration(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        @Key K key,
        @StateId(BATCH_ID) BagState<List<InputT>> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs) {
      flushBatch(
          receiver, key, batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
    }

    @OnTimer(TIMER_HOLD_ID)
    public void onHoldTimer() {
      // Do nothing. The associated watermark hold will be automatically removed.
    }

    private void setTimer(
        Timer bufferingTimer,
        Timer holdTimer,
        ValueState<Long> timerTs,
        BoundedWindow window,
        long currentMinBufferedTs,
        boolean shouldCareAboutMaxBufferingDuration) {
      if (shouldCareAboutMaxBufferingDuration) {
        Long existingTimerTs = timerTs.read();
        long targetTs =
            existingTimerTs != null
                ? existingTimerTs
                : bufferingTimer.getCurrentRelativeTime().getMillis()
                    + maxBufferingDuration.getMillis();
        if (existingTimerTs == null) {
          timerTs.write(targetTs);
        }
        bufferingTimer
            .withOutputTimestamp(Instant.ofEpochMilli(currentMinBufferedTs))
            .set(Instant.ofEpochMilli(targetTs));
      } else {
        Instant windowMax = window.maxTimestamp();
        Instant windowEnd =
            windowMax.isBefore(BoundedWindow.TIMESTAMP_MAX_VALUE.minus(allowedLateness))
                ? windowMax.plus(allowedLateness)
                : BoundedWindow.TIMESTAMP_MAX_VALUE;
        holdTimer.withOutputTimestamp(Instant.ofEpochMilli(currentMinBufferedTs)).set(windowEnd);
      }
    }

    private static <T> List<T> sliceList(List<T> list, int fromIndex, int toIndex) {
      if (fromIndex == toIndex) {
        return Collections.emptyList();
      }
      if (fromIndex == 0 && toIndex == list.size()) {
        return list;
      }
      return new ArrayList<>(list.subList(fromIndex, toIndex));
    }

    private void emitAndMaybeClear(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        K key,
        boolean hasStateInBag,
        long oldOutputTs,
        Instant elementTs,
        List<InputT> chunk,
        BagState<List<InputT>> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs,
        Timer bufferingTimer,
        Timer holdTimer) {
      if (hasStateInBag) {
        Iterable<List<InputT>> bufferedLists = batch.read();
        Iterable<InputT> flattened =
            chunk.isEmpty()
                ? Iterables.concat(bufferedLists)
                : Iterables.concat(Iterables.concat(bufferedLists), chunk);
        long outputTs =
            chunk.isEmpty() ? oldOutputTs : Math.min(oldOutputTs, elementTs.getMillis());
        if (!Iterables.isEmpty(flattened)) {
          receiver.outputWithTimestamp(KV.of(key, flattened), Instant.ofEpochMilli(outputTs));
        }
        clearState(batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
        bufferingTimer.clear();
        holdTimer.clear();
      } else if (!chunk.isEmpty()) {
        receiver.outputWithTimestamp(KV.of(key, chunk), elementTs);
      }
    }

    private void flushBatch(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        K key,
        BagState<List<InputT>> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs) {
      Iterable<List<InputT>> bufferedLists = batch.read();
      Iterable<InputT> values = Iterables.concat(bufferedLists);
      if (!Iterables.isEmpty(values)) {
        receiver.outputWithTimestamp(
            KV.of(key, values), Instant.ofEpochMilli(minBufferedTs.read()));
      }
      clearState(batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
    }

    private void clearState(
        BagState<List<InputT>> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs) {
      batch.clear();
      storedBatchSize.clear();
      storedBatchSizeBytes.clear();
      timerTs.clear();
      minBufferedTs.clear();
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      if (batchSize < Long.MAX_VALUE) {
        builder.add(DisplayData.item("batchSize", batchSize));
      }
      if (batchSizeBytes < Long.MAX_VALUE) {
        builder.add(DisplayData.item("batchSizeBytes", batchSizeBytes));
      }
      if (maxBufferingDuration.isLongerThan(Duration.ZERO)) {
        builder.add(DisplayData.item("maxBufferingDuration", maxBufferingDuration));
      }
    }
  }

  @VisibleForTesting
  private static class GroupIntoBatchesDoFn<K, InputT>
      extends DoFn<KV<K, InputT>, KV<K, Iterable<InputT>>> {

    private static final Logger LOG = LoggerFactory.getLogger(GroupIntoBatchesDoFn.class);
    private final long batchSize;
    private final long batchSizeBytes;
    @Nullable private final SerializableFunction<InputT, Long> weigher;
    private final Duration maxBufferingDuration;

    private final Duration allowedLateness;

    // The following timer is no longer set. We maintain the spec for update compatibility.
    private static final String END_OF_WINDOW_ID = "endOFWindow";

    @TimerId(END_OF_WINDOW_ID)
    private final TimerSpec windowTimer = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    // This timer manages the watermark hold if there is no buffering timer.
    private static final String TIMER_HOLD_ID = "watermarkHold";

    @TimerId(TIMER_HOLD_ID)
    private final TimerSpec holdTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    // This timer expires when it's time to batch and output the buffered data.
    private static final String END_OF_BUFFERING_ID = "endOfBuffering";

    @TimerId(END_OF_BUFFERING_ID)
    private final TimerSpec bufferingTimer = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    // The set of elements that will go in the next batch.
    private static final String BATCH_ID = "batch";

    @StateId(BATCH_ID)
    private final StateSpec<BagState<InputT>> batchSpec;

    // The size of the current batch.
    private static final String NUM_ELEMENTS_IN_BATCH_ID = "numElementsInBatch";

    @StateId(NUM_ELEMENTS_IN_BATCH_ID)
    private final StateSpec<CombiningState<Long, long[], Long>> batchSizeSpec;

    private static final String NUM_BYTES_IN_BATCH_ID = "numBytesInBatch";

    // The byte size of the current batch.

    @StateId(NUM_BYTES_IN_BATCH_ID)
    private final StateSpec<CombiningState<Long, long[], Long>> batchSizeBytesSpec;

    private static final String TIMER_TIMESTAMP = "timerTs";

    // The timestamp of the current active timer.

    @StateId(TIMER_TIMESTAMP)
    private final StateSpec<ValueState<Long>> timerTsSpec;

    // The minimum element timestamp currently buffered in the bag. This is used to set the output
    // timestamp
    // on the timer which ensures that the watermark correctly tracks the buffered elements.
    private static final String MIN_BUFFERED_TS = "minBufferedTs";

    @StateId(MIN_BUFFERED_TS)
    private final StateSpec<CombiningState<Long, long[], Long>> minBufferedTsSpec;

    private final long prefetchFrequency;

    GroupIntoBatchesDoFn(
        long batchSize,
        long batchSizeBytes,
        @Nullable SerializableFunction<InputT, Long> weigher,
        Duration maxBufferingDuration,
        Duration allowedLateness,
        Coder<InputT> inputValueCoder) {
      this.batchSize = batchSize;
      this.batchSizeBytes = batchSizeBytes;
      this.weigher = weigher;
      this.maxBufferingDuration = maxBufferingDuration;
      this.allowedLateness = allowedLateness;
      this.batchSpec = StateSpecs.bag(inputValueCoder);

      Combine.BinaryCombineLongFn sumCombineFn =
          new Combine.BinaryCombineLongFn() {
            @Override
            public long identity() {
              return 0L;
            }

            @Override
            public long apply(long left, long right) {
              return left + right;
            }
          };

      Combine.BinaryCombineLongFn minCombineFn =
          new Combine.BinaryCombineLongFn() {
            @Override
            public long identity() {
              return BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis();
            }

            @Override
            public long apply(long left, long right) {
              return Math.min(left, right);
            }
          };

      this.batchSizeSpec = StateSpecs.combining(sumCombineFn);
      this.batchSizeBytesSpec = StateSpecs.combining(sumCombineFn);
      this.timerTsSpec = StateSpecs.value();
      this.minBufferedTsSpec = StateSpecs.combining(minCombineFn);

      // Prefetch every 20% of batchSize elements. Do not prefetch if batchSize is too little
      this.prefetchFrequency = ((batchSize / 5) <= 1) ? Long.MAX_VALUE : (batchSize / 5);
    }

    @Override
    public Duration getAllowedTimestampSkew() {
      // This is required since flush is sometimes called from processElement. This is safe because
      // a watermark hold
      // will always be set using timer.withOutputTimestamp.
      return Duration.millis(Long.MAX_VALUE);
    }

    @ProcessElement
    public void processElement(
        @TimerId(END_OF_BUFFERING_ID) Timer bufferingTimer,
        @TimerId(TIMER_HOLD_ID) Timer holdTimer,
        @StateId(BATCH_ID) BagState<InputT> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs,
        @Element KV<K, InputT> element,
        @Timestamp Instant elementTs,
        BoundedWindow window,
        OutputReceiver<KV<K, Iterable<InputT>>> receiver) {

      final boolean shouldCareAboutWeight = weigher != null && batchSizeBytes != Long.MAX_VALUE;
      final boolean shouldCareAboutMaxBufferingDuration =
          maxBufferingDuration.isLongerThan(Duration.ZERO);

      if (shouldCareAboutWeight) {
        storedBatchSizeBytes.readLater();
      }
      storedBatchSize.readLater();
      minBufferedTs.readLater();

      LOG.debug("*** BATCH *** Add element for window {} ", window);
      if (shouldCareAboutWeight) {
        final long elementWeight = weigher.apply(element.getValue());
        long currentBatchSizeBytes = storedBatchSizeBytes.read();
        if (currentBatchSizeBytes > 0 && elementWeight + currentBatchSizeBytes > batchSizeBytes) {
          // Firing by count and size limits behave differently.
          //
          // We always increase the count by one, so we will fire at the exact limit without any
          // overflow.
          // before the addition: x < limit
          // after the addition: x < limit OR x == limit(triggered)
          //
          // Meanwhile when we increase the batched byte size we do it with an undeterministic
          // amount, so if we only check the limit after we already increased the batch size it
          // could mean we fire over the limit.
          // before the addition: x < limit
          // after the addition: x < limit OR x == limit(triggered) OR x > limit(triggered)
          // We shouldn't trigger a batch with bigger size than the config to limit it contains, so
          // we fire it early if necessary.
          LOG.debug("*** EARLY FIRE OF BATCH *** for window {}", window.toString());
          flushBatch(
              receiver,
              element.getKey(),
              batch,
              storedBatchSize,
              storedBatchSizeBytes,
              timerTs,
              minBufferedTs);
          bufferingTimer.clear();
          holdTimer.clear();
        }
        storedBatchSizeBytes.add(elementWeight);
      }

      long oldOutputTs =
          MoreObjects.firstNonNull(
              minBufferedTs.read(), BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis());

      batch.add(element.getValue());
      // Blind add is supported with combiningState
      storedBatchSize.add(1L);
      minBufferedTs.add(elementTs.getMillis());

      final long num = storedBatchSize.read();
      long currentMinBufferedTs = minBufferedTs.read();

      // If this is the first element in the batch or if the timer's output timestamp needs
      // modifying, then set a timer.
      boolean needsNewTimer = num == 1 || currentMinBufferedTs != oldOutputTs;
      if (needsNewTimer) {
        if (shouldCareAboutMaxBufferingDuration) {
          long targetTs =
              MoreObjects.firstNonNull(
                  timerTs.read(),
                  bufferingTimer.getCurrentRelativeTime().getMillis()
                      + maxBufferingDuration.getMillis());
          bufferingTimer
              .withOutputTimestamp(Instant.ofEpochMilli(currentMinBufferedTs))
              .set(Instant.ofEpochMilli(targetTs));
        } else {
          // The only way to hold the watermark is to set a timer. Since there is no buffering
          // timer, we set a dummy
          // timer at the end of the window to manage the hold.
          Instant windowMax = window.maxTimestamp();
          Instant windowEnd =
              windowMax.isBefore(BoundedWindow.TIMESTAMP_MAX_VALUE.minus(allowedLateness))
                  ? windowMax.plus(allowedLateness)
                  : BoundedWindow.TIMESTAMP_MAX_VALUE;
          holdTimer.withOutputTimestamp(Instant.ofEpochMilli(currentMinBufferedTs)).set(windowEnd);
        }
      }

      if (num % prefetchFrequency == 0) {
        // Prefetch data and modify batch state (readLater() modifies this)
        batch.readLater();
      }

      if (num >= batchSize
          || (shouldCareAboutWeight && storedBatchSizeBytes.read() >= batchSizeBytes)) {
        LOG.debug("*** END OF BATCH *** for window {}", window.toString());
        flushBatch(
            receiver,
            element.getKey(),
            batch,
            storedBatchSize,
            storedBatchSizeBytes,
            timerTs,
            minBufferedTs);
        bufferingTimer.clear();
        holdTimer.clear();
      }
    }

    @OnTimer(END_OF_BUFFERING_ID)
    public void onBufferingTimer(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        @Timestamp Instant timestamp,
        @Key K key,
        @StateId(BATCH_ID) BagState<InputT> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs,
        @TimerId(END_OF_BUFFERING_ID) Timer bufferingTimer,
        @TimerId(TIMER_HOLD_ID) Timer holdTimer) {
      LOG.debug(
          "*** END OF BUFFERING *** for timer timestamp {} with buffering duration {}",
          timestamp,
          maxBufferingDuration);
      flushBatch(
          receiver, key, batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
      // Generally this is a noop, since holdTimer is not set if bufferingTimer is set. However we
      // delete the holdTimer
      // here in order to allow users to modify this policy on pipeline update.
      holdTimer.clear();
    }

    @OnWindowExpiration
    public void onWindowExpiration(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        @Key K key,
        @StateId(BATCH_ID) BagState<InputT> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs) {
      flushBatch(
          receiver, key, batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
    }

    @OnTimer(TIMER_HOLD_ID)
    public void onHoldTimer() {
      // Do nothing. The associated watermark hold will be automatically removed.
    }

    // We no longer set this timer, since OnWindowExpiration takes care of his. However we leave the
    // callback in place
    // for existing jobs that have already set these timers.
    @OnTimer(END_OF_WINDOW_ID)
    public void onWindowTimer(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        @Timestamp Instant timestamp,
        @Key K key,
        @StateId(BATCH_ID) BagState<InputT> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs,
        BoundedWindow window) {
      LOG.debug(
          "*** END OF WINDOW *** for timer timestamp {} in windows {}",
          timestamp,
          window.toString());
      flushBatch(
          receiver, key, batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
    }

    private void flushBatch(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        K key,
        BagState<InputT> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs) {
      Iterable<InputT> values = batch.read();
      // When the timer fires, batch state might be empty
      if (!Iterables.isEmpty(values)) {
        receiver.outputWithTimestamp(
            KV.of(key, values), Instant.ofEpochMilli(minBufferedTs.read()));
      }
      clearState(batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
    }

    private void clearState(
        BagState<InputT> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs) {
      batch.clear();
      storedBatchSize.clear();
      storedBatchSizeBytes.clear();
      timerTs.clear();
      minBufferedTs.clear();
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      if (batchSize < Long.MAX_VALUE) {
        builder.add(DisplayData.item("batchSize", batchSize));
      }
      if (batchSizeBytes < Long.MAX_VALUE) {
        builder.add(DisplayData.item("batchSizeBytes", batchSizeBytes));
      }
      if (maxBufferingDuration.isLongerThan(Duration.ZERO)) {
        builder.add(DisplayData.item("maxBufferingDuration", maxBufferingDuration));
      }
    }
  }
}
