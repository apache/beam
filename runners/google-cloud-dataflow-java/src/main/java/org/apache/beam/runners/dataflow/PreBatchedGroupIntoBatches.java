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
package org.apache.beam.runners.dataflow;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.collect.Iterables;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.ExperimentalOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.runners.PTransformOverride;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.CombiningState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.GroupIntoBatches.BatchingParams;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.WindowFn;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.construction.PTransformMatchers;
import org.apache.beam.sdk.util.construction.PTransformReplacements;
import org.apache.beam.sdk.util.construction.SingleInputOutputOverrideFactory;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Dataflow's opt-in streaming replacement for the Java SDK's GroupIntoBatches. */
@SuppressWarnings("nullness")
final class PreBatchedGroupIntoBatches<K, InputT>
    extends PTransform<PCollection<KV<K, InputT>>, PCollection<KV<K, Iterable<InputT>>>> {
  /**
   * Pipeline experiment flag enabling stateless in-bundle pre-batching before the stateful batching
   * step. Pass {@code --experiments=group_into_batches_pre_batching} for the default 8 MiB
   * per-bundle cap, or {@code --experiments=group_into_batches_pre_batching=<bytes>} for a custom
   * byte cap.
   */
  @VisibleForTesting
  static final String PRE_BATCHING_EXPERIMENT = "group_into_batches_pre_batching";

  /** Default per-bundle memory cap (8 MiB) when in-bundle pre-batching is enabled. */
  @VisibleForTesting static final long DEFAULT_MAX_IN_BUNDLE_BUFFER_BYTES = 8L * 1024L * 1024L;

  /** Per-key encoded payload threshold. Individual oversized records are not split. */
  @VisibleForTesting static final long DEFAULT_MAX_PER_KEY_BUFFER_BYTES = 1L * 1024L * 1024L;

  /**
   * Resolves the per-bundle pre-batch buffer cap in bytes from pipeline experiments, returning
   * {@code 0} when pre-batching is disabled.
   */
  @VisibleForTesting
  static long resolveMaxInBundleBufferBytes(@Nullable PipelineOptions options) {
    if (options == null) {
      return 0L;
    }
    String value = ExperimentalOptions.getExperimentValue(options, PRE_BATCHING_EXPERIMENT);
    if (value != null) {
      long parsed;
      try {
        parsed = Long.parseLong(value);
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException(
            "Invalid value for experiment " + PRE_BATCHING_EXPERIMENT + ": " + value, e);
      }
      checkArgument(
          parsed > 0,
          "%s buffer size in bytes must be positive, got: %s",
          PRE_BATCHING_EXPERIMENT,
          parsed);
      return parsed;
    }
    if (ExperimentalOptions.hasExperiment(options, PRE_BATCHING_EXPERIMENT)) {
      return DEFAULT_MAX_IN_BUNDLE_BUFFER_BYTES;
    }
    return 0L;
  }

  // Replace only the inner GIB. Keep WithShardedKey, including its shard assignment and URN.
  static List<PTransformOverride> overrides(
      PipelineOptions options, Consumer<PCollection<?>> preserveKeys) {
    long maxBytes = resolveMaxInBundleBufferBytes(options);
    if (maxBytes == 0) {
      return Collections.emptyList();
    }
    checkArgument(
        !ExperimentalOptions.hasExperiment(options, "use_runner_group_into_batches"),
        "%s cannot be combined with use_runner_group_into_batches",
        PRE_BATCHING_EXPERIMENT);
    return Collections.singletonList(
        PTransformOverride.of(
            PTransformMatchers.groupIntoBatches()
                .and(PreBatchedGroupIntoBatches::supportsWindowing),
            new Factory<>(maxBytes, preserveKeys)));
  }

  private static boolean supportsWindowing(AppliedPTransform<?, ?, ?> application) {
    WindowFn<?, ?> windows =
        Iterables.getOnlyElement(application.getInputs().values())
            .getWindowingStrategy()
            .getWindowFn();
    return windows.assignsToOneWindow() && windows.isNonMerging();
  }

  private static final class Factory<K, V>
      extends SingleInputOutputOverrideFactory<
          PCollection<KV<K, V>>, PCollection<KV<K, Iterable<V>>>, GroupIntoBatches<K, V>> {
    private final long maxBytes;
    private final Consumer<PCollection<?>> preserveKeys;

    Factory(long maxBytes, Consumer<PCollection<?>> preserveKeys) {
      this.maxBytes = maxBytes;
      this.preserveKeys = preserveKeys;
    }

    @Override
    public PTransformReplacement<PCollection<KV<K, V>>, PCollection<KV<K, Iterable<V>>>>
        getReplacementTransform(
            AppliedPTransform<
                    PCollection<KV<K, V>>, PCollection<KV<K, Iterable<V>>>, GroupIntoBatches<K, V>>
                transform) {
      preserveKeys.accept(PTransformReplacements.getSingletonMainOutput(transform));
      return PTransformReplacement.of(
          PTransformReplacements.getSingletonMainInput(transform),
          new PreBatchedGroupIntoBatches<>(transform.getTransform().getBatchingParams(), maxBytes));
    }
  }

  private final BatchingParams<InputT> params;
  private final long maxInBundleBufferBytes;

  private PreBatchedGroupIntoBatches(BatchingParams<InputT> params, long maxInBundleBufferBytes) {
    this.params = params;
    this.maxInBundleBufferBytes = maxInBundleBufferBytes;
  }

  @Override
  public PCollection<KV<K, Iterable<InputT>>> expand(PCollection<KV<K, InputT>> input) {
    KvCoder<K, InputT> inputCoder = (KvCoder<K, InputT>) input.getCoder();
    Coder<K> keyCoder = inputCoder.getKeyCoder();
    Coder<InputT> valueCoder = inputCoder.getValueCoder();
    Duration allowedLateness = input.getWindowingStrategy().getAllowedLateness();
    return input
        .apply(
            "PreBatch", ParDo.of(new PreBatchDoFn<>(maxInBundleBufferBytes, keyCoder, valueCoder)))
        .setCoder(KvCoder.of(keyCoder, ListCoder.of(ByteArrayCoder.of())))
        .apply(
            "GroupIntoBatches",
            ParDo.of(
                new PreBatchedGroupIntoBatchesDoFn<>(
                    params.getBatchSize(),
                    params.getBatchSizeBytes(),
                    params.getElementByteSize(),
                    params.getMaxBufferingDuration(),
                    allowedLateness,
                    valueCoder)))
        .setCoder(KvCoder.of(keyCoder, IterableCoder.of(valueCoder)));
  }

  /**
   * Stateless in-bundle pre-batching {@link DoFn} that encodes elements using {@code valueCoder}
   * and groups them by {@code (window, key)} into {@code List<byte[]>} within each bundle, bounded
   * by {@code maxPerKeyBufferBytes} per key and {@code maxInBundleBufferBytes} total (O(1) FIFO
   * eviction).
   */
  @VisibleForTesting
  static class PreBatchDoFn<K, InputT> extends DoFn<KV<K, InputT>, KV<K, List<byte[]>>> {
    private static final Counter INPUT_ELEMENTS =
        Metrics.counter(PreBatchDoFn.class, "preBatchInputElements");
    private static final Counter OUTPUT_LISTS =
        Metrics.counter(PreBatchDoFn.class, "preBatchOutputLists");
    private static final Counter MID_BUNDLE_FLUSHES =
        Metrics.counter(PreBatchDoFn.class, "preBatchMidBundleFlushes");

    private final long maxInBundleBufferBytes;
    private final long maxPerKeyBufferBytes;
    private final Coder<K> keyCoder;
    private final Coder<InputT> valueCoder;

    private transient @Nullable Map<WindowedKey, BufferedList<K>> buffers;
    private transient long bufferedBytes;

    PreBatchDoFn(long maxInBundleBufferBytes, Coder<K> keyCoder, Coder<InputT> valueCoder) {
      this(
          maxInBundleBufferBytes,
          Math.min(maxInBundleBufferBytes, DEFAULT_MAX_PER_KEY_BUFFER_BYTES),
          keyCoder,
          valueCoder);
    }

    @VisibleForTesting
    PreBatchDoFn(
        long maxInBundleBufferBytes,
        long maxPerKeyBufferBytes,
        Coder<K> keyCoder,
        Coder<InputT> valueCoder) {
      this.maxInBundleBufferBytes = maxInBundleBufferBytes;
      this.maxPerKeyBufferBytes = maxPerKeyBufferBytes;
      this.keyCoder = keyCoder;
      this.valueCoder = valueCoder;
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
        OutputReceiver<KV<K, List<byte[]>>> out) {
      INPUT_ELEMENTS.inc();
      Map<WindowedKey, BufferedList<K>> map = Objects.requireNonNull(buffers);
      K key = element.getKey();
      Object structuralKey = key == null ? null : keyCoder.structuralValue(key);
      WindowedKey windowedKey = new WindowedKey(window, structuralKey);
      BufferedList<K> buf =
          map.computeIfAbsent(windowedKey, k -> new BufferedList<>(key, timestamp, window));
      byte[] encoded = encodeValue(element.getValue());
      long size = Math.max(1L, (long) encoded.length);
      buf.add(encoded, size, timestamp);
      bufferedBytes += size;

      if (buf.bytes >= maxPerKeyBufferBytes) {
        map.remove(windowedKey);
        emitBufferedList(buf, out);
      }

      while (bufferedBytes >= maxInBundleBufferBytes && !map.isEmpty()) {
        flushOldestKey(map, out);
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext c) {
      if (buffers == null || buffers.isEmpty()) {
        return;
      }
      for (BufferedList<K> buf : buffers.values()) {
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
      builder.add(DisplayData.item("maxPerKeyBufferBytes", maxPerKeyBufferBytes));
    }

    private byte[] encodeValue(InputT value) {
      try {
        return CoderUtils.encodeToByteArray(valueCoder, value, Coder.Context.NESTED);
      } catch (CoderException e) {
        throw new RuntimeException(e);
      }
    }

    private void flushOldestKey(
        Map<WindowedKey, BufferedList<K>> map, OutputReceiver<KV<K, List<byte[]>>> out) {
      Iterator<Map.Entry<WindowedKey, BufferedList<K>>> it = map.entrySet().iterator();
      if (!it.hasNext()) {
        return;
      }
      Map.Entry<WindowedKey, BufferedList<K>> oldest = it.next();
      it.remove();
      emitBufferedList(oldest.getValue(), out);
    }

    private void emitBufferedList(BufferedList<K> buf, OutputReceiver<KV<K, List<byte[]>>> out) {
      bufferedBytes -= buf.bytes;
      MID_BUNDLE_FLUSHES.inc();
      OUTPUT_LISTS.inc();
      out.outputWindowedValue(
          KV.of(buf.key, buf.items),
          buf.minTimestamp,
          Collections.singletonList(buf.window),
          PaneInfo.NO_FIRING);
    }

    private static final class BufferedList<K> {
      final K key;
      final List<byte[]> items = new ArrayList<>();
      final BoundedWindow window;
      Instant minTimestamp;
      long bytes;

      BufferedList(K key, Instant initialTs, BoundedWindow window) {
        this.key = key;
        this.minTimestamp = initialTs;
        this.window = window;
      }

      void add(byte[] item, long itemBytes, Instant ts) {
        items.add(item);
        bytes += itemBytes;
        if (ts.isBefore(minTimestamp)) {
          minTimestamp = ts;
        }
      }
    }

    private static final class WindowedKey {
      final BoundedWindow window;
      @Nullable final Object structuralKey;

      WindowedKey(BoundedWindow window, @Nullable Object structuralKey) {
        this.window = window;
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
            && Objects.equals(structuralKey, other.structuralKey);
      }

      @Override
      public int hashCode() {
        return Objects.hash(window, structuralKey);
      }
    }
  }

  /**
   * Stateful batching {@link DoFn} consuming pre-batched {@code KV<K, List<byte[]>>} records,
   * persisting {@code BagState<List<byte[]>>} via {@link ListCoder} of {@link ByteArrayCoder},
   * triggering on logical element counts and byte sizes without deserializing values on arrival,
   * and decoding and flattening {@code Iterable<List<byte[]>>} back to {@code Iterable<InputT>} on
   * output.
   */
  @VisibleForTesting
  static class PreBatchedGroupIntoBatchesDoFn<K, InputT>
      extends DoFn<KV<K, List<byte[]>>, KV<K, Iterable<InputT>>> {

    private static final Logger LOG = LoggerFactory.getLogger(PreBatchedGroupIntoBatchesDoFn.class);
    private final long batchSize;
    private final long batchSizeBytes;
    @Nullable private final SerializableFunction<InputT, Long> customWeigher;
    private final Duration maxBufferingDuration;
    private final Duration allowedLateness;
    private final Coder<InputT> valueCoder;

    private static final String TIMER_HOLD_ID = "watermarkHold";

    @TimerId(TIMER_HOLD_ID)
    private final TimerSpec holdTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    private static final String END_OF_BUFFERING_ID = "endOfBuffering";

    @TimerId(END_OF_BUFFERING_ID)
    private final TimerSpec bufferingTimer = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    private static final String BATCH_ID = "batch";

    @StateId(BATCH_ID)
    private final StateSpec<BagState<List<byte[]>>> batchSpec;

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
        @Nullable SerializableFunction<InputT, Long> customWeigher,
        Duration maxBufferingDuration,
        Duration allowedLateness,
        Coder<InputT> inputValueCoder) {
      this.batchSize = batchSize;
      this.batchSizeBytes = batchSizeBytes;
      this.customWeigher = customWeigher;
      this.maxBufferingDuration = maxBufferingDuration;
      this.allowedLateness = allowedLateness;
      this.valueCoder = inputValueCoder;
      this.batchSpec = StateSpecs.bag(ListCoder.of(ByteArrayCoder.of()));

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
        @StateId(BATCH_ID) BagState<List<byte[]>> batch,
        @StateId(NUM_ELEMENTS_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSize,
        @StateId(NUM_BYTES_IN_BATCH_ID) CombiningState<Long, long[], Long> storedBatchSizeBytes,
        @StateId(TIMER_TIMESTAMP) ValueState<Long> timerTs,
        @StateId(MIN_BUFFERED_TS) CombiningState<Long, long[], Long> minBufferedTs,
        @Element KV<K, List<byte[]>> element,
        @Timestamp Instant elementTs,
        BoundedWindow window,
        OutputReceiver<KV<K, Iterable<InputT>>> receiver) {
      List<byte[]> incomingList = element.getValue();
      if (incomingList.isEmpty()) {
        return;
      }

      final boolean shouldCareAboutWeight = batchSizeBytes != Long.MAX_VALUE;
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
          byte[] encoded = incomingList.get(i);
          long w =
              customWeigher != null
                  ? customWeigher.apply(decodeValue(encoded))
                  : (long) encoded.length;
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
          List<byte[]> chunk = sliceList(incomingList, chunkStart, i);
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
          List<byte[]> chunk = sliceList(incomingList, chunkStart, i + 1);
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

      // Buffer any remaining elements in BagState as a single List<byte[]>.
      if (chunkStart < incomingList.size()) {
        List<byte[]> remainder = sliceList(incomingList, chunkStart, incomingList.size());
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
        @StateId(BATCH_ID) BagState<List<byte[]>> batch,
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
        @StateId(BATCH_ID) BagState<List<byte[]>> batch,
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

    private InputT decodeValue(byte[] encoded) {
      try {
        return CoderUtils.decodeFromByteArray(valueCoder, encoded, Coder.Context.NESTED);
      } catch (CoderException e) {
        throw new RuntimeException(e);
      }
    }

    private void emitAndMaybeClear(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        K key,
        boolean hasStateInBag,
        long oldOutputTs,
        Instant elementTs,
        List<byte[]> chunk,
        BagState<List<byte[]>> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs,
        Timer bufferingTimer,
        Timer holdTimer) {
      if (hasStateInBag) {
        Iterable<List<byte[]>> bufferedLists = batch.read();
        Iterable<byte[]> flattenedBytes = Iterables.concat(bufferedLists);
        if (!chunk.isEmpty()) {
          flattenedBytes = Iterables.concat(flattenedBytes, chunk);
        }
        if (!Iterables.isEmpty(flattenedBytes)) {
          long outputTs =
              chunk.isEmpty() ? oldOutputTs : Math.min(oldOutputTs, elementTs.getMillis());
          receiver.outputWithTimestamp(
              KV.of(key, Iterables.transform(flattenedBytes, this::decodeValue)),
              Instant.ofEpochMilli(outputTs));
        }
        clearState(batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
        bufferingTimer.clear();
        holdTimer.clear();
      } else if (!chunk.isEmpty()) {
        receiver.outputWithTimestamp(
            KV.of(key, Iterables.transform(chunk, this::decodeValue)), elementTs);
      }
    }

    private void flushBatch(
        OutputReceiver<KV<K, Iterable<InputT>>> receiver,
        K key,
        BagState<List<byte[]>> batch,
        CombiningState<Long, long[], Long> storedBatchSize,
        CombiningState<Long, long[], Long> storedBatchSizeBytes,
        ValueState<Long> timerTs,
        CombiningState<Long, long[], Long> minBufferedTs) {
      Iterable<List<byte[]>> bufferedLists = batch.read();
      Iterable<byte[]> flattenedBytes = Iterables.concat(bufferedLists);
      if (!Iterables.isEmpty(flattenedBytes)) {
        receiver.outputWithTimestamp(
            KV.of(key, Iterables.transform(flattenedBytes, this::decodeValue)),
            Instant.ofEpochMilli(minBufferedTs.read()));
      }
      clearState(batch, storedBatchSize, storedBatchSizeBytes, timerTs, minBufferedTs);
    }

    private void clearState(
        BagState<List<byte[]>> batch,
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
