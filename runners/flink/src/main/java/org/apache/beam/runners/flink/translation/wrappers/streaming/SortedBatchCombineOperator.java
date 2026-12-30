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
package org.apache.beam.runners.flink.translation.wrappers.streaming;

import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.io.Closer;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.lang.ref.PhantomReference;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import org.apache.beam.runners.core.GlobalCombineFnRunner;
import org.apache.beam.runners.core.GlobalCombineFnRunners;
import org.apache.beam.runners.core.NullSideInputReader;
import org.apache.beam.runners.core.SideInputReader;
import org.apache.beam.runners.core.construction.SerializablePipelineOptions;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.metrics.FlinkMetricContainer;
import org.apache.beam.runners.flink.translation.types.DiskBackedIterable;
import org.apache.beam.runners.flink.translation.types.LazyKvWindowedValue;
import org.apache.beam.runners.flink.translation.types.LengthPrefixedCoderTypeSerializer;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.metrics.MetricsEnvironment;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.CombineFnBase.GlobalCombineFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * Final step of a batch GroupByKey or Combine in the global window with the default trigger.
 *
 * <p>In batch execution with sorted inputs, Flink feeds a keyed operator all the records of a key
 * before moving to the next key. With the global window and the default trigger, each key produces
 * exactly one on-time pane once all its records are seen. This operator therefore combines the
 * records of the current key in plain fields, and emits the result when the key changes or the
 * input ends. Unlike {@link WindowDoFnOperator}, it does not use keyed state, timers or watermark
 * holds.
 *
 * <p>It must only be used on a keyed stream in batch execution, where Flink sorts the input by key.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class SortedBatchCombineOperator<K, AccumT, OutputT>
    extends AbstractStreamOperator<WindowedValue<KV<K, OutputT>>>
    implements OneInputStreamOperator<WindowedValue<KV<K, AccumT>>, WindowedValue<KV<K, OutputT>>>,
        BoundedOneInput {

  private static final long serialVersionUID = 1L;

  /** Combines the accumulators of one key. */
  public interface KeyCombiner<AccumT, OutputT> extends Serializable {
    default void open(@Nullable IOManager ioManager) {}

    void add(AccumT accumulator, PipelineOptions options) throws IOException;

    default void add(AccumT accumulator, int encodedSize, PipelineOptions options)
        throws IOException {
      add(accumulator, options);
    }

    /**
     * Fast path for a {@link LazyKvWindowedValue} on an already-active key. Implementations that
     * spill encoded records can append the raw value bytes without decoding and return {@code
     * true}; returning {@code false} falls back to decoding and calling {@link #add}.
     */
    default boolean tryAddLazy(LazyKvWindowedValue<?, AccumT> element, PipelineOptions options)
        throws IOException {
      return false;
    }

    /** Returns the output for the accumulators added since the last call, and resets. */
    OutputT finish(PipelineOptions options) throws IOException;

    /** Releases any temporary resources on operator shutdown or failure. */
    default void close() throws IOException {}
  }

  /** Merges accumulators with a {@link GlobalCombineFn} and extracts its output. */
  public static class MergingCombiner<AccumT, OutputT> implements KeyCombiner<AccumT, OutputT> {
    private static final long serialVersionUID = 1L;

    /** Number of accumulators merged at once, bounding the memory used per key. */
    static final int MERGE_BATCH_SIZE = 32;

    private final GlobalCombineFn<?, AccumT, OutputT> combineFn;
    private transient @Nullable GlobalCombineFnRunner<?, AccumT, OutputT> runner;
    private transient @Nullable List<AccumT> pending;

    public MergingCombiner(GlobalCombineFn<?, AccumT, OutputT> combineFn) {
      this.combineFn = combineFn;
    }

    private GlobalCombineFnRunner<?, AccumT, OutputT> runner() {
      if (runner == null) {
        runner = GlobalCombineFnRunners.create(combineFn);
      }
      return runner;
    }

    private List<AccumT> pending() {
      if (pending == null) {
        pending = new ArrayList<>(MERGE_BATCH_SIZE);
      }
      return pending;
    }

    @Override
    public void add(AccumT accumulator, PipelineOptions options) {
      List<AccumT> accumulators = pending();
      accumulators.add(accumulator);
      if (accumulators.size() >= MERGE_BATCH_SIZE) {
        AccumT merged = merge(accumulators, options);
        accumulators.clear();
        accumulators.add(merged);
      }
    }

    @Override
    public OutputT finish(PipelineOptions options) {
      List<AccumT> accumulators = pending();
      AccumT merged = merge(accumulators, options);
      accumulators.clear();
      return runner().extractOutput(merged, options, SIDE_INPUTS, WINDOWS);
    }

    private AccumT merge(List<AccumT> accumulators, PipelineOptions options) {
      return accumulators.size() == 1
          ? accumulators.get(0)
          : runner().mergeAccumulators(accumulators, options, SIDE_INPUTS, WINDOWS);
    }
  }

  /**
   * Collects the values of a key, received as one accumulator per bundle of the partial step, and
   * emits them concatenated.
   *
   * <p>Small keys stay in an in-memory {@link ArrayList}. When an {@code accumulatorCoder} and
   * Flink {@link IOManager} are available and a key exceeds the in-memory threshold, accumulators
   * are spilled asynchronously to a {@link SpillFile} and exposed as a re-iterable disk-backed
   * {@link Iterable}, keeping heap usage bounded for large keys.
   *
   * <p>Chained operators may hold on to an emitted iterable, e.g. until their bundle finishes, and
   * this operator cannot tell when they are done with it. Its spill is therefore released once the
   * iterable is unreachable, or when the operator closes, which Flink does after all the chained
   * operators have finished.
   */
  public static class BufferingCombiner<InputT>
      implements KeyCombiner<Iterable<InputT>, Iterable<InputT>> {
    private static final long serialVersionUID = 1L;

    static final long DEFAULT_SPILL_THRESHOLD_BYTES = 16L * 1024 * 1024;
    static final int DEFAULT_SPILL_THRESHOLD_COUNT = 64;

    private final @Nullable Coder<Iterable<InputT>> accumulatorCoder;
    private final long spillThresholdBytes;
    private final int spillThresholdCount;

    private transient @Nullable IOManager ioManager;
    private transient @Nullable LengthPrefixedCoderTypeSerializer<Iterable<InputT>> spillSerializer;
    private transient @Nullable List<Iterable<InputT>> pending;
    private transient long bufferedBytes;
    private transient boolean hasUnknownSize;
    private transient @Nullable List<MemorySegment> spillSegments;
    private transient @Nullable SpillFile currentSpillFile;
    private transient long spilledCount;
    private transient @Nullable Set<EmittedSpill> emittedSpills;
    private transient @Nullable ReferenceQueue<Iterable<?>> unreachableIterables;
    private transient @Nullable ReferenceQueue<InputStream> abandonedReaders;

    public BufferingCombiner() {
      this(null, Long.MAX_VALUE, Integer.MAX_VALUE);
    }

    public BufferingCombiner(Coder<Iterable<InputT>> accumulatorCoder) {
      this(accumulatorCoder, DEFAULT_SPILL_THRESHOLD_BYTES, DEFAULT_SPILL_THRESHOLD_COUNT);
    }

    BufferingCombiner(
        @Nullable Coder<Iterable<InputT>> accumulatorCoder,
        long spillThresholdBytes,
        int spillThresholdCount) {
      this.accumulatorCoder = accumulatorCoder;
      this.spillThresholdBytes = spillThresholdBytes;
      this.spillThresholdCount = spillThresholdCount;
    }

    @Override
    public void open(@Nullable IOManager ioManager) {
      this.ioManager = ioManager;
      this.emittedSpills = new HashSet<>();
      this.unreachableIterables = new ReferenceQueue<>();
      this.abandonedReaders = new ReferenceQueue<>();
      if (accumulatorCoder != null) {
        this.spillSerializer = new LengthPrefixedCoderTypeSerializer<>(accumulatorCoder, true);
      }
    }

    @Override
    public boolean tryAddLazy(
        LazyKvWindowedValue<?, Iterable<InputT>> element, PipelineOptions options)
        throws IOException {
      if (ioManager == null || spillSerializer == null) {
        return false;
      }
      int encodedSize = element.encodedSize();
      if (encodedSize < 0) {
        return false;
      }
      if (currentSpillFile == null) {
        int nextCount = (pending == null ? 0 : pending.size()) + 1;
        if (!shouldSpill(bufferedBytes + encodedSize, nextCount)) {
          return false;
        }
        bufferedBytes += encodedSize;
        spillPending();
      }
      if (element.writeEncodedValueTo(currentSpillFile.output())) {
        spilledCount++;
        releaseUnreachableSpills();
        return true;
      }
      return false;
    }

    @Override
    public void add(Iterable<InputT> accumulator, PipelineOptions options) throws IOException {
      add(accumulator, -1, options);
    }

    @Override
    public void add(Iterable<InputT> accumulator, int encodedSize, PipelineOptions options)
        throws IOException {
      if (currentSpillFile != null) {
        writeSpilled(accumulator);
        return;
      }
      if (pending == null) {
        pending = new ArrayList<>();
      }
      pending.add(accumulator);
      if (encodedSize >= 0) {
        bufferedBytes += encodedSize;
      } else {
        hasUnknownSize = true;
      }
      if (ioManager != null
          && spillSerializer != null
          && shouldSpill(bufferedBytes, pending.size())) {
        spillPending();
      }
    }

    private boolean shouldSpill(long bytes, int count) {
      if (bytes >= spillThresholdBytes) {
        return true;
      }
      return hasUnknownSize && count >= spillThresholdCount;
    }

    private void spillPending() throws IOException {
      releaseUnreachableSpills();
      if (spillSegments == null) {
        spillSegments = SpillFile.allocateSegments();
      }
      currentSpillFile = new SpillFile(ioManager, spillSegments, abandonedReaders);
      if (pending != null) {
        for (Iterable<InputT> acc : pending) {
          writeSpilled(acc);
        }
        pending.clear();
        pending = null;
      }
    }

    private void writeSpilled(Iterable<InputT> accumulator) throws IOException {
      spillSerializer.serialize(accumulator, currentSpillFile.output());
      spilledCount++;
      releaseUnreachableSpills();
    }

    @Override
    public Iterable<InputT> finish(PipelineOptions options) throws IOException {
      bufferedBytes = 0;
      hasUnknownSize = false;
      releaseUnreachableSpills();
      if (currentSpillFile != null) {
        SpillFile file = currentSpillFile;
        file.finishWriting();
        currentSpillFile = null;
        long count = spilledCount;
        spilledCount = 0;
        Iterable<InputT> result = new SpilledIterable<>(file, count, spillSerializer);
        emittedSpills.add(new EmittedSpill(result, unreachableIterables, file));
        return result;
      }
      List<Iterable<InputT>> accumulators = pending == null ? new ArrayList<>() : pending;
      pending = null;
      return Iterables.concat(accumulators);
    }

    private void releaseUnreachableSpills() throws IOException {
      if (emittedSpills == null || emittedSpills.isEmpty()) {
        return;
      }
      Closer closer = null;
      if (unreachableIterables != null) {
        Reference<?> reference;
        while ((reference = unreachableIterables.poll()) != null) {
          EmittedSpill emitted = (EmittedSpill) reference;
          emitted.clear();
          emittedSpills.remove(emitted);
          if (closer == null) {
            closer = Closer.create();
            if (abandonedReaders != null) {
              ReferenceQueue<InputStream> readers = abandonedReaders;
              closer.register(() -> SpillFile.releaseAbandonedReaders(readers));
            }
          }
          closer.register(emitted.file);
        }
      }
      if (closer != null) {
        closer.close();
      } else if (abandonedReaders != null) {
        SpillFile.releaseAbandonedReaders(abandonedReaders);
      }
    }

    @Override
    public void close() throws IOException {
      // Closes every file even if some fail, and throws the first failure.
      Closer closer = Closer.create();
      closer.register(currentSpillFile);
      currentSpillFile = null;
      if (emittedSpills != null) {
        for (EmittedSpill emitted : emittedSpills) {
          emitted.clear();
          closer.register(emitted.file);
        }
        emittedSpills.clear();
      }
      spillSegments = null;
      spilledCount = 0;
      bufferedBytes = 0;
      hasUnknownSize = false;
      pending = null;
      closer.close();
    }
  }

  /** Tracks when the iterable reading a {@link SpillFile} becomes unreachable. */
  private static final class EmittedSpill extends PhantomReference<Iterable<?>> {
    private final SpillFile file;

    EmittedSpill(Iterable<?> iterable, ReferenceQueue<Iterable<?>> queue, SpillFile file) {
      super(iterable, queue);
      this.file = file;
    }
  }

  /** Re-iterable view of the values in the accumulators of a {@link SpillFile}. */
  private static final class SpilledIterable<InputT> implements DiskBackedIterable<InputT> {
    private final SpillFile file;
    private final long count;
    private final LengthPrefixedCoderTypeSerializer<Iterable<InputT>> serializer;

    SpilledIterable(
        SpillFile file,
        long count,
        LengthPrefixedCoderTypeSerializer<Iterable<InputT>> serializer) {
      this.file = file;
      this.count = count;
      this.serializer = serializer;
    }

    @Override
    public Iterator<InputT> iterator() {
      try {
        Iterator<Iterable<InputT>> accumulators = new AccumulatorIterator(file.newReader());
        return Iterators.concat(Iterators.transform(accumulators, Iterable::iterator));
      } catch (IOException e) {
        throw new RuntimeException("Failed to open spilled GroupByKey values", e);
      }
    }

    // Also keeps the iterable reachable, and so its file open, while only the iterator is used.
    private final class AccumulatorIterator implements Iterator<Iterable<InputT>> {
      private final DataInputViewStreamWrapper inView;
      private long remaining = count;

      AccumulatorIterator(DataInputViewStreamWrapper inView) {
        this.inView = inView;
      }

      @Override
      public boolean hasNext() {
        return remaining > 0;
      }

      @Override
      public Iterable<InputT> next() {
        if (remaining <= 0) {
          throw new NoSuchElementException();
        }
        file.checkNotClosed();
        Iterable<InputT> accumulator;
        try {
          accumulator = serializer.deserialize(inView);
        } catch (Throwable t) {
          try {
            inView.close();
          } catch (Throwable closeError) {
            t.addSuppressed(closeError);
          }
          if (t instanceof RuntimeException) {
            throw (RuntimeException) t;
          }
          if (t instanceof Error) {
            throw (Error) t;
          }
          throw new RuntimeException("Failed to read spilled GroupByKey record", t);
        }
        remaining--;
        if (remaining == 0) {
          try {
            inView.close();
          } catch (IOException e) {
            throw new RuntimeException("Failed to close spilled GroupByKey reader", e);
          }
        }
        return accumulator;
      }
    }
  }

  private static final SideInputReader SIDE_INPUTS = NullSideInputReader.empty();

  private static final List<BoundedWindow> WINDOWS =
      Collections.singletonList(GlobalWindow.INSTANCE);

  private final String stepName;
  private final KeyCombiner<AccumT, OutputT> combiner;
  private final TimestampCombiner timestampCombiner;
  private final SerializablePipelineOptions serializedOptions;

  private transient @Nullable PipelineOptions options;
  transient @Nullable FlinkMetricContainer metricContainer;

  // The key whose records are being combined.
  private transient boolean hasCurrentKey;
  private transient @Nullable Object currentFlinkKey;
  private transient @Nullable K currentKey;
  private transient @Nullable Instant outputTimestamp;

  public SortedBatchCombineOperator(
      String stepName,
      KeyCombiner<AccumT, OutputT> combiner,
      TimestampCombiner timestampCombiner,
      SerializablePipelineOptions serializedOptions) {
    this.stepName = stepName;
    this.combiner = combiner;
    this.timestampCombiner = timestampCombiner;
    this.serializedOptions = serializedOptions;
  }

  @Override
  public void open() throws Exception {
    super.open();
    options = serializedOptions.get();
    if (!options.as(FlinkPipelineOptions.class).getDisableMetrics()) {
      metricContainer = new FlinkMetricContainer(getRuntimeContext());
    }
    IOManager ioManager =
        getContainingTask() != null && getContainingTask().getEnvironment() != null
            ? getContainingTask().getEnvironment().getIOManager()
            : null;
    combiner.open(ioManager);
  }

  @Override
  public void processElement(StreamRecord<WindowedValue<KV<K, AccumT>>> record) throws Exception {
    WindowedValue<KV<K, AccumT>> element = record.getValue();
    // Set by Flink from the key selector of the keyed stream before each record.
    Object flinkKey = getCurrentKey();
    if (hasCurrentKey && !flinkKey.equals(currentFlinkKey)) {
      emitCurrentKey();
    }
    Instant timestamp = timestampCombiner.assign(GlobalWindow.INSTANCE, element.getTimestamp());
    if (hasCurrentKey && element instanceof LazyKvWindowedValue) {
      try (Closeable ignored = scopedMetrics()) {
        if (combiner.tryAddLazy((LazyKvWindowedValue<?, AccumT>) element, options)) {
          outputTimestamp = timestampCombiner.combine(outputTimestamp, timestamp);
          return;
        }
      }
    }
    int encodedSize =
        element instanceof LazyKvWindowedValue
            ? ((LazyKvWindowedValue<?, ?>) element).encodedSize()
            : -1;
    KV<K, AccumT> kv = element.getValue();
    if (!hasCurrentKey) {
      hasCurrentKey = true;
      currentFlinkKey = flinkKey;
      currentKey = kv.getKey();
      outputTimestamp = timestamp;
    } else {
      outputTimestamp = timestampCombiner.combine(outputTimestamp, timestamp);
    }
    try (Closeable ignored = scopedMetrics()) {
      combiner.add(kv.getValue(), encodedSize, options);
    }
  }

  @Override
  public void processWatermark(Watermark mark) throws Exception {
    // The output of the current key may be behind any watermark, so watermarks are held back until
    // the end of the input. With sorted inputs, Flink only sends the final watermark, after the
    // last
    // record but before endInput(), so the last key must be emitted before forwarding it.
    if (mark.getTimestamp() == Watermark.MAX_WATERMARK.getTimestamp()) {
      if (hasCurrentKey) {
        emitCurrentKey();
      }
      super.processWatermark(mark);
    }
  }

  @Override
  public void endInput() throws Exception {
    if (hasCurrentKey) {
      emitCurrentKey();
    }
    if (metricContainer != null) {
      metricContainer.updateMetrics(stepName);
    }
  }

  @Override
  public void finish() throws Exception {
    if (metricContainer != null) {
      metricContainer.registerMetricsForPipelineResult();
    }
    super.finish();
  }

  @Override
  public void close() throws Exception {
    // Unlike a finally block, this does not let a cleanup failure hide the original one.
    try (Closeable ignored = combiner::close) {
      super.close();
    }
  }

  private void emitCurrentKey() throws IOException {
    OutputT result;
    try (Closeable ignored = scopedMetrics()) {
      result = combiner.finish(options);
    }
    try {
      output.collect(
          new StreamRecord<>(
              WindowedValues.of(
                  KV.of(currentKey, result),
                  outputTimestamp,
                  GlobalWindow.INSTANCE,
                  PaneInfo.ON_TIME_AND_ONLY_FIRING)));
    } finally {
      hasCurrentKey = false;
      currentFlinkKey = null;
      currentKey = null;
      outputTimestamp = null;
    }
  }

  private Closeable scopedMetrics() {
    return metricContainer == null
        ? () -> {}
        : MetricsEnvironment.scopedMetricsContainer(metricContainer.getMetricsContainer(stepName));
  }
}
