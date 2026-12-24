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

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import org.apache.beam.runners.core.GlobalCombineFnRunner;
import org.apache.beam.runners.core.GlobalCombineFnRunners;
import org.apache.beam.runners.core.NullSideInputReader;
import org.apache.beam.runners.core.SideInputReader;
import org.apache.beam.runners.core.construction.SerializablePipelineOptions;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.metrics.FlinkMetricContainer;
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
    default void open(@Nullable File spillDirectory) {}

    void add(AccumT accumulator, PipelineOptions options) throws IOException;

    /** Returns the output for the accumulators added since the last call, and resets. */
    OutputT finish(PipelineOptions options) throws IOException;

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
   * Collects the accumulators of a key, like {@code SystemReduceFn.buffering}.
   *
   * <p>When constructed with a {@link Coder}, small keys remain as plain Java objects in an {@link
   * ArrayList} with no serialization overhead. Once a key exceeds {@code spillCheckElements},
   * values are encoded into a bounded in-memory byte buffer and spilled to a local temporary file
   * (under Flink's {@link IOManager} spill directory when available) if encoded bytes reach {@code
   * spillThresholdBytes}, returning a re-iterable {@link Iterable} backed by disk.
   */
  public static class BufferingCombiner<AccumT> implements KeyCombiner<AccumT, Iterable<AccumT>> {
    private static final long serialVersionUID = 1L;

    static final int DEFAULT_SPILL_CHECK_ELEMENTS = 256;
    static final long DEFAULT_SPILL_THRESHOLD_BYTES = 16L * 1024 * 1024;
    private static final int SPILL_IO_BUFFER_BYTES = 64 * 1024;

    private final @Nullable Coder<AccumT> valueCoder;
    private final int spillCheckElements;
    private final long spillThresholdBytes;

    private transient @Nullable File spillDirectory;
    private transient @Nullable List<AccumT> pending;
    private transient @Nullable ByteArrayOutputStream encodedBuffer;
    private transient @Nullable Path activeSpillFile;
    private transient @Nullable OutputStream spillOut;
    private transient long encodedCount;
    private transient @Nullable ReferenceQueue<SpilledIterable<?>> releasedQueue;
    private transient @Nullable Map<WeakReference<SpilledIterable<?>>, SpillFileHandle> liveSpills;

    /** In-memory only combiner without spilling. */
    public BufferingCombiner() {
      this(null, Integer.MAX_VALUE, Long.MAX_VALUE);
    }

    /** Combiner that compacts and spills large keys using {@code valueCoder}. */
    public BufferingCombiner(Coder<AccumT> valueCoder) {
      this(valueCoder, DEFAULT_SPILL_CHECK_ELEMENTS, DEFAULT_SPILL_THRESHOLD_BYTES);
    }

    BufferingCombiner(
        @Nullable Coder<AccumT> valueCoder, int spillCheckElements, long spillThresholdBytes) {
      this.valueCoder = valueCoder;
      this.spillCheckElements = spillCheckElements;
      this.spillThresholdBytes = spillThresholdBytes;
    }

    @Override
    public void open(@Nullable File spillDirectory) {
      this.spillDirectory = spillDirectory;
    }

    @Override
    public void add(AccumT accumulator, PipelineOptions options) throws IOException {
      if (spillOut != null) {
        valueCoder.encode(accumulator, spillOut);
        encodedCount++;
        return;
      }
      if (encodedBuffer != null) {
        valueCoder.encode(accumulator, encodedBuffer);
        encodedCount++;
        if (encodedBuffer.size() >= spillThresholdBytes) {
          spillBufferToDisk();
        }
        return;
      }
      if (pending == null) {
        pending = new ArrayList<>();
      }
      pending.add(accumulator);
      if (valueCoder != null && pending.size() >= spillCheckElements) {
        compactPendingToEncodedBuffer();
      }
    }

    @Override
    public Iterable<AccumT> finish(PipelineOptions options) throws IOException {
      if (spillOut != null) {
        Path path = activeSpillFile;
        long count = encodedCount;
        OutputStream out = spillOut;
        spillOut = null;
        activeSpillFile = null;
        encodedCount = 0;
        out.close();
        SpillFileHandle handle = new SpillFileHandle(path);
        SpilledIterable<AccumT> iterable = new SpilledIterable<>(handle, count, valueCoder);
        trackSpill(iterable, handle);
        return iterable;
      }
      if (encodedBuffer != null) {
        byte[] bytes = encodedBuffer.toByteArray();
        long count = encodedCount;
        encodedBuffer = null;
        encodedCount = 0;
        return new EncodedIterable<>(bytes, count, valueCoder);
      }
      List<AccumT> result = pending == null ? new ArrayList<>() : pending;
      pending = null;
      return result;
    }

    @Override
    public void close() throws IOException {
      IOException failure = null;
      if (spillOut != null) {
        try {
          spillOut.close();
        } catch (IOException e) {
          failure = e;
        }
        spillOut = null;
      }
      if (activeSpillFile != null) {
        Files.deleteIfExists(activeSpillFile);
        activeSpillFile = null;
      }
      pending = null;
      encodedBuffer = null;
      encodedCount = 0;
      if (liveSpills != null) {
        for (SpillFileHandle handle : liveSpills.values()) {
          handle.cleanupQuietly();
        }
        liveSpills.clear();
      }
      if (failure != null) {
        throw failure;
      }
    }

    private void compactPendingToEncodedBuffer() throws IOException {
      ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      for (AccumT element : pending) {
        valueCoder.encode(element, buffer);
      }
      encodedCount = pending.size();
      pending = null;
      encodedBuffer = buffer;
      if (encodedBuffer.size() >= spillThresholdBytes) {
        spillBufferToDisk();
      }
    }

    private void spillBufferToDisk() throws IOException {
      reapReleasedSpills();
      Path path = createSpillFile();
      OutputStream out =
          new BufferedOutputStream(Files.newOutputStream(path), SPILL_IO_BUFFER_BYTES);
      try {
        encodedBuffer.writeTo(out);
      } catch (IOException e) {
        try {
          out.close();
        } catch (IOException suppressed) {
          e.addSuppressed(suppressed);
        }
        Files.deleteIfExists(path);
        throw e;
      }
      encodedBuffer = null;
      activeSpillFile = path;
      spillOut = out;
    }

    private Path createSpillFile() throws IOException {
      if (spillDirectory != null) {
        return Files.createTempFile(spillDirectory.toPath(), "beam-gbk-spill-", ".tmp");
      }
      return Files.createTempFile("beam-gbk-spill-", ".tmp");
    }

    private void trackSpill(SpilledIterable<AccumT> iterable, SpillFileHandle handle) {
      if (releasedQueue == null) {
        releasedQueue = new ReferenceQueue<>();
        liveSpills = new HashMap<>();
      }
      reapReleasedSpills();
      liveSpills.put(new WeakReference<>(iterable, releasedQueue), handle);
    }

    private void reapReleasedSpills() {
      if (releasedQueue == null || liveSpills == null) {
        return;
      }
      Reference<? extends SpilledIterable<?>> ref;
      while ((ref = releasedQueue.poll()) != null) {
        SpillFileHandle handle = liveSpills.remove(ref);
        if (handle != null) {
          handle.cleanupQuietly();
        }
      }
    }

    private static final class SpillFileHandle {
      private final String filePath;
      private transient @Nullable Set<Closeable> openStreams;

      SpillFileHandle(Path path) {
        this.filePath = path.toAbsolutePath().toString();
      }

      Path path() {
        return new File(filePath).toPath();
      }

      synchronized void register(Closeable stream) {
        if (openStreams == null) {
          openStreams = new HashSet<>();
        }
        openStreams.add(stream);
      }

      synchronized void unregister(Closeable stream) {
        if (openStreams != null) {
          openStreams.remove(stream);
        }
      }

      synchronized void cleanupQuietly() {
        if (openStreams != null) {
          for (Closeable stream : openStreams) {
            try {
              stream.close();
            } catch (IOException ignored) {
              // Best-effort cleanup of abandoned iterators.
            }
          }
          openStreams.clear();
        }
        try {
          Files.deleteIfExists(path());
        } catch (IOException ignored) {
          // Best-effort temp file deletion.
        }
      }
    }

    private static final class EncodedIterable<T> implements Iterable<T> {
      private final byte[] bytes;
      private final long count;
      private final Coder<T> coder;

      EncodedIterable(byte[] bytes, long count, Coder<T> coder) {
        this.bytes = bytes;
        this.count = count;
        this.coder = coder;
      }

      @Override
      public Iterator<T> iterator() {
        return new DecodingIterator<>(new ByteArrayInputStream(bytes), count, coder, null);
      }
    }

    private static final class SpilledIterable<T> implements Iterable<T> {
      private final SpillFileHandle handle;
      private final long count;
      private final Coder<T> coder;

      SpilledIterable(SpillFileHandle handle, long count, Coder<T> coder) {
        this.handle = handle;
        this.count = count;
        this.coder = coder;
      }

      @Override
      public Iterator<T> iterator() {
        if (count == 0) {
          return Collections.emptyIterator();
        }
        try {
          InputStream stream =
              new BufferedInputStream(Files.newInputStream(handle.path()), SPILL_IO_BUFFER_BYTES);
          handle.register(stream);
          return new DecodingIterator<>(stream, count, coder, handle);
        } catch (IOException e) {
          throw new UncheckedIOException("Failed to open GroupByKey spill file", e);
        }
      }
    }

    private static final class DecodingIterator<T> implements Iterator<T> {
      private final InputStream stream;
      private final Coder<T> coder;
      private final @Nullable SpillFileHandle handle;
      private long remaining;
      private boolean closed;

      DecodingIterator(
          InputStream stream, long count, Coder<T> coder, @Nullable SpillFileHandle handle) {
        this.stream = stream;
        this.remaining = count;
        this.coder = coder;
        this.handle = handle;
        if (remaining == 0) {
          closeStream();
        }
      }

      @Override
      public boolean hasNext() {
        return remaining > 0;
      }

      @Override
      public T next() {
        if (remaining <= 0) {
          throw new NoSuchElementException();
        }
        try {
          T value = coder.decode(stream);
          remaining--;
          if (remaining == 0) {
            closeStream();
          }
          return value;
        } catch (IOException e) {
          closeStream();
          throw new UncheckedIOException("Failed to decode buffered GroupByKey value", e);
        }
      }

      private void closeStream() {
        if (closed) {
          return;
        }
        closed = true;
        if (handle != null) {
          handle.unregister(stream);
        }
        try {
          stream.close();
        } catch (IOException ignored) {
          // Best-effort close on stream exhaustion or decode error.
        }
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
    combiner.open(resolveSpillDirectory());
  }

  @Override
  public void close() throws Exception {
    try {
      combiner.close();
    } finally {
      super.close();
    }
  }

  private @Nullable File resolveSpillDirectory() {
    if (getContainingTask() == null || getContainingTask().getEnvironment() == null) {
      return null;
    }
    IOManager ioManager = getContainingTask().getEnvironment().getIOManager();
    if (ioManager == null) {
      return null;
    }
    File[] dirs = ioManager.getSpillingDirectories();
    if (dirs == null) {
      return null;
    }
    for (File dir : dirs) {
      if (dir != null && dir.isDirectory() && dir.canWrite()) {
        return dir;
      }
    }
    return null;
  }

  @Override
  public void processElement(StreamRecord<WindowedValue<KV<K, AccumT>>> record) throws Exception {
    WindowedValue<KV<K, AccumT>> element = record.getValue();
    // Set by Flink from the key selector of the keyed stream before each record.
    Object flinkKey = getCurrentKey();
    if (hasCurrentKey && !flinkKey.equals(currentFlinkKey)) {
      emitCurrentKey();
    }
    KV<K, AccumT> kv = element.getValue();
    Instant timestamp = timestampCombiner.assign(GlobalWindow.INSTANCE, element.getTimestamp());
    if (!hasCurrentKey) {
      hasCurrentKey = true;
      currentFlinkKey = flinkKey;
      currentKey = kv.getKey();
      outputTimestamp = timestamp;
    } else {
      outputTimestamp = timestampCombiner.combine(outputTimestamp, timestamp);
    }
    try (Closeable ignored = scopedMetrics()) {
      combiner.add(kv.getValue(), options);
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

  private void emitCurrentKey() throws IOException {
    OutputT result;
    try (Closeable ignored = scopedMetrics()) {
      result = combiner.finish(options);
    }
    output.collect(
        new StreamRecord<>(
            WindowedValues.of(
                KV.of(currentKey, result),
                outputTimestamp,
                GlobalWindow.INSTANCE,
                PaneInfo.ON_TIME_AND_ONLY_FIRING)));
    hasCurrentKey = false;
    currentFlinkKey = null;
    currentKey = null;
    outputTimestamp = null;
  }

  private Closeable scopedMetrics() {
    return metricContainer == null
        ? () -> {}
        : MetricsEnvironment.scopedMetricsContainer(metricContainer.getMetricsContainer(stepName));
  }
}
