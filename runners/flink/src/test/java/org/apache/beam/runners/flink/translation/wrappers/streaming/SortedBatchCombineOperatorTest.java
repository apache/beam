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

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static org.apache.beam.runners.flink.translation.wrappers.streaming.StreamRecordStripper.stripStreamRecordFromWindowedValue;
import static org.apache.beam.sdk.values.WindowedValues.timestampedValueInGlobalWindow;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.emptyIterable;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertThrows;
import static org.junit.Assume.assumeTrue;

import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.sun.management.UnixOperatingSystemMXBean;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.OperatingSystemMXBean;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.runners.core.KeyedWorkItem;
import org.apache.beam.runners.core.SystemReduceFn;
import org.apache.beam.runners.core.construction.SerializablePipelineOptions;
import org.apache.beam.runners.core.metrics.MetricsContainerImpl;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.runners.flink.adapter.FlinkKey;
import org.apache.beam.runners.flink.translation.types.CoderTypeSerializer;
import org.apache.beam.runners.flink.translation.types.DiskBackedIterable;
import org.apache.beam.runners.flink.translation.types.LazyKvWindowedValue;
import org.apache.beam.runners.flink.translation.types.LengthPrefixedCoderTypeSerializer;
import org.apache.beam.runners.flink.translation.wrappers.streaming.DoFnOperator.MultiOutputOutputManagerFactory;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.io.GenerateSequence;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.CombineWithContext;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.TimestampCombiner;
import org.apache.beam.sdk.util.AppliedCombineFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowedValues.FullWindowedValueCoder;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.flink.api.java.typeutils.ValueTypeInfo;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.runtime.io.disk.iomanager.BlockChannelWriter;
import org.apache.flink.runtime.io.disk.iomanager.FileIOChannel;
import org.apache.flink.runtime.io.disk.iomanager.IOManagerAsync;
import org.apache.flink.runtime.state.BackendBuildingException;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests {@link SortedBatchCombineOperator}. */
@RunWith(JUnit4.class)
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
  "unchecked"
})
public class SortedBatchCombineOperatorTest {

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  private static final String STEP = "stepName";

  /** Input grouped by key, as Flink provides it in batch: (key, value, timestamp). */
  private static List<long[]> sortedInput() {
    List<long[]> input = new ArrayList<>();
    input.add(new long[] {1, 10, 5});
    // More inputs than MergingCombiner.MERGE_BATCH_SIZE.
    for (int i = 0; i < 40; i++) {
      input.add(new long[] {2, i, 100 - i});
    }
    input.add(new long[] {3, 1, 7});
    input.add(new long[] {3, 2, 3});
    input.add(new long[] {3, 3, 9});
    return input;
  }

  private static FlinkPipelineOptions options() {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setStreaming(false);
    return options;
  }

  private static <InputT, OutputT>
      KeyedOneInputStreamOperatorTestHarness<
              FlinkKey, WindowedValue<KV<Long, InputT>>, WindowedValue<KV<Long, OutputT>>>
          harness(
              OneInputStreamOperator<
                      WindowedValue<KV<Long, InputT>>, WindowedValue<KV<Long, OutputT>>>
                  operator)
              throws Exception {
    return new KeyedOneInputStreamOperatorTestHarness<>(
        operator,
        new KvToFlinkKeyKeySelector<>(VarLongCoder.of()),
        ValueTypeInfo.of(FlinkKey.class));
  }

  private static <T> WindowedValue<KV<Long, T>> element(long key, T value, long timestamp) {
    return WindowedValues.of(
        KV.of(key, value), new Instant(timestamp), GlobalWindow.INSTANCE, PaneInfo.NO_FIRING);
  }

  /** The operator used today for the final step: WindowDoFnOperator with a combining ReduceFn. */
  private static WindowDoFnOperator<Long, Long, Long> windowDoFnOperator(
      TimestampCombiner timestampCombiner) {
    WindowingStrategy<Object, GlobalWindow> windowingStrategy =
        (WindowingStrategy)
            WindowingStrategy.globalDefault().withTimestampCombiner(timestampCombiner);
    TupleTag<KV<Long, Long>> outputTag = new TupleTag<>("main-output");
    SystemReduceFn<Long, Long, long[], Long, BoundedWindow> reduceFn =
        SystemReduceFn.combining(
            VarLongCoder.of(),
            AppliedCombineFn.withInputCoder(
                Sum.ofLongs(),
                CoderRegistry.createDefault(),
                KvCoder.of(VarLongCoder.of(), VarLongCoder.of())));
    Coder<GlobalWindow> windowCoder = GlobalWindow.Coder.INSTANCE;
    FullWindowedValueCoder<KeyedWorkItem<Long, Long>> inputCoder =
        WindowedValues.getFullCoder(
            SingletonKeyedWorkItemCoder.of(VarLongCoder.of(), VarLongCoder.of(), windowCoder),
            windowCoder);
    FullWindowedValueCoder<KV<Long, Long>> outputCoder =
        WindowedValues.getFullCoder(KvCoder.of(VarLongCoder.of(), VarLongCoder.of()), windowCoder);
    FlinkPipelineOptions options = options();
    return new WindowDoFnOperator<Long, Long, Long>(
        reduceFn,
        STEP,
        (Coder) inputCoder,
        outputTag,
        emptyList(),
        new MultiOutputOutputManagerFactory<>(
            outputTag, outputCoder, new SerializablePipelineOptions(options)),
        windowingStrategy,
        emptyMap(),
        emptyList(),
        options,
        VarLongCoder.of(),
        new WorkItemKeySelector(VarLongCoder.of()));
  }

  private static <AccumT, OutputT> SortedBatchCombineOperator<Long, AccumT, OutputT> sortedOperator(
      SortedBatchCombineOperator.KeyCombiner<AccumT, OutputT> combiner,
      TimestampCombiner timestampCombiner,
      FlinkPipelineOptions options) {
    return new SortedBatchCombineOperator<>(
        STEP, combiner, timestampCombiner, new SerializablePipelineOptions(options));
  }

  @Test
  public void producesTheSameOutputAsWindowDoFnOperator() throws Exception {
    for (TimestampCombiner timestampCombiner : TimestampCombiner.values()) {
      KeyedOneInputStreamOperatorTestHarness<
              FlinkKey, WindowedValue<KV<Long, Long>>, WindowedValue<KV<Long, Long>>>
          expectedHarness = harness(windowDoFnOperator(timestampCombiner));
      expectedHarness.open();
      for (long[] e : sortedInput()) {
        expectedHarness.processElement(element(e[0], e[1], e[2]), e[2]);
      }
      expectedHarness.processWatermark(BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis());
      List<WindowedValue<KV<Long, Long>>> expected = new ArrayList<>();
      stripStreamRecordFromWindowedValue(expectedHarness.getOutput())
          .forEach(v -> expected.add((WindowedValue<KV<Long, Long>>) (WindowedValue) v));
      expectedHarness.close();

      // The final step receives the accumulators of the partial combine.
      KeyedOneInputStreamOperatorTestHarness<
              FlinkKey, WindowedValue<KV<Long, long[]>>, WindowedValue<KV<Long, Long>>>
          harness =
              harness(
                  sortedOperator(
                      new SortedBatchCombineOperator.MergingCombiner<>(Sum.ofLongs()),
                      timestampCombiner,
                      options()));
      harness.open();
      for (long[] e : sortedInput()) {
        harness.processElement(element(e[0], new long[] {e[1]}, e[2]), e[2]);
      }
      harness.endInput();
      List<WindowedValue<KV<Long, Long>>> actual = new ArrayList<>();
      stripStreamRecordFromWindowedValue(harness.getOutput())
          .forEach(v -> actual.add((WindowedValue<KV<Long, Long>>) (WindowedValue) v));
      harness.close();

      assertThat(timestampCombiner.toString(), expected.size(), is(3));
      assertThat(timestampCombiner.toString(), actual, containsInAnyOrder(expected.toArray()));
    }
  }

  @Test
  public void bufferingCombinerConcatenatesAccumulatorsInOrder() throws Exception {
    KeyedOneInputStreamOperatorTestHarness<
            FlinkKey,
            WindowedValue<KV<Long, Iterable<Long>>>,
            WindowedValue<KV<Long, Iterable<Long>>>>
        harness =
            harness(
                sortedOperator(
                    new SortedBatchCombineOperator.BufferingCombiner<Long>(),
                    TimestampCombiner.END_OF_WINDOW,
                    options()));
    harness.setup(
        new CoderTypeSerializer<>(
            WindowedValues.getFullCoder(
                KvCoder.of(VarLongCoder.of(), IterableCoder.of(VarLongCoder.of())),
                GlobalWindow.Coder.INSTANCE),
            false));
    harness.open();
    harness.processElement(element(1L, Arrays.asList(1L, 2L), 0), 0);
    harness.processElement(element(1L, Arrays.asList(3L), 0), 0);
    harness.processElement(element(2L, Arrays.asList(4L), 0), 0);
    harness.endInput();

    List<KV<Long, List<Long>>> actual = new ArrayList<>();
    for (Object o : stripStreamRecordFromWindowedValue(harness.getOutput())) {
      KV<Long, Iterable<Long>> kv = ((WindowedValue<KV<Long, Iterable<Long>>>) o).getValue();
      actual.add(KV.of(kv.getKey(), Lists.newArrayList(kv.getValue())));
    }
    harness.close();

    assertThat(
        actual,
        is(Arrays.asList(KV.of(1L, Arrays.asList(1L, 2L, 3L)), KV.of(2L, Arrays.asList(4L)))));
  }

  /** Sums accumulators and appends the job name, read from the combine context. */
  private static class JobNameSum
      extends CombineWithContext.CombineFnWithContext<Long, List<Long>, String> {
    @Override
    public List<Long> createAccumulator(CombineWithContext.Context c) {
      return new ArrayList<>();
    }

    @Override
    public List<Long> addInput(List<Long> accumulator, Long input, CombineWithContext.Context c) {
      accumulator.add(input);
      return accumulator;
    }

    @Override
    public List<Long> mergeAccumulators(
        Iterable<List<Long>> accumulators, CombineWithContext.Context c) {
      List<Long> merged = new ArrayList<>();
      accumulators.forEach(merged::addAll);
      return merged;
    }

    @Override
    public String extractOutput(List<Long> accumulator, CombineWithContext.Context c) {
      long sum = accumulator.stream().mapToLong(Long::longValue).sum();
      return c.getPipelineOptions().getJobName() + ":" + sum;
    }
  }

  @Test
  public void providesPipelineOptionsToCombineFnsWithContext() throws Exception {
    FlinkPipelineOptions options = options();
    options.setJobName("job");
    KeyedOneInputStreamOperatorTestHarness<
            FlinkKey, WindowedValue<KV<Long, List<Long>>>, WindowedValue<KV<Long, String>>>
        harness =
            harness(
                sortedOperator(
                    new SortedBatchCombineOperator.MergingCombiner<>(new JobNameSum()),
                    TimestampCombiner.END_OF_WINDOW,
                    options));
    harness.open();
    harness.processElement(element(1L, new ArrayList<>(Arrays.asList(1L, 2L)), 0), 0);
    harness.processElement(element(1L, new ArrayList<>(Arrays.asList(4L)), 0), 0);
    harness.endInput();

    List<WindowedValue<KV<Long, String>>> actual = new ArrayList<>();
    stripStreamRecordFromWindowedValue(harness.getOutput())
        .forEach(v -> actual.add((WindowedValue<KV<Long, String>>) (WindowedValue) v));
    harness.close();

    assertThat(
        actual,
        is(
            Arrays.asList(
                WindowedValues.of(
                    KV.of(1L, "job:7"),
                    GlobalWindow.INSTANCE.maxTimestamp(),
                    GlobalWindow.INSTANCE,
                    PaneInfo.ON_TIME_AND_ONLY_FIRING))));
  }

  /** A sum that counts how often accumulators are merged. */
  private static class CountingSum extends Combine.BinaryCombineLongFn {
    @Override
    public long apply(long left, long right) {
      Metrics.counter("test", "merges").inc();
      return left + right;
    }

    @Override
    public long identity() {
      return 0;
    }
  }

  @Test
  public void reportsMetricsOfTheCombineFn() throws Exception {
    SortedBatchCombineOperator<Long, long[], Long> operator =
        sortedOperator(
            new SortedBatchCombineOperator.MergingCombiner<>(new CountingSum()),
            TimestampCombiner.END_OF_WINDOW,
            options());
    KeyedOneInputStreamOperatorTestHarness<
            FlinkKey, WindowedValue<KV<Long, long[]>>, WindowedValue<KV<Long, Long>>>
        harness = harness(operator);
    harness.open();
    harness.processElement(element(1L, new long[] {1}, 0), 0);
    harness.processElement(element(1L, new long[] {2}, 0), 0);
    harness.endInput();

    MetricsContainerImpl container = operator.metricContainer.getMetricsContainer(STEP);
    assertThat(
        container.getCounter(MetricName.named("test", "merges")).getCumulative() > 0, is(true));
    harness.close();
  }

  @Test
  public void emitsTheLastKeyBeforeTheFinalWatermark() throws Exception {
    KeyedOneInputStreamOperatorTestHarness<
            FlinkKey, WindowedValue<KV<Long, long[]>>, WindowedValue<KV<Long, Long>>>
        harness =
            harness(
                sortedOperator(
                    new SortedBatchCombineOperator.MergingCombiner<>(Sum.ofLongs()),
                    TimestampCombiner.END_OF_WINDOW,
                    options()));
    harness.open();
    harness.processElement(element(1L, new long[] {1}, 0), 0);
    // Intermediate watermarks are held back, as the pending output may be behind them.
    harness.processWatermark(10L);
    harness.processElement(element(1L, new long[] {2}, 0), 0);
    harness.processWatermark(Watermark.MAX_WATERMARK);
    harness.endInput();

    List<Object> output = new ArrayList<>(harness.getOutput());
    harness.close();

    assertThat(output.size(), is(2));
    assertThat(
        ((StreamRecord<WindowedValue<KV<Long, Long>>>) output.get(0)).getValue().getValue(),
        is(KV.of(1L, 3L)));
    assertThat(output.get(1), is(Watermark.MAX_WATERMARK));
  }

  @Test
  public void emitsNothingForEmptyInput() throws Exception {
    KeyedOneInputStreamOperatorTestHarness<
            FlinkKey, WindowedValue<KV<Long, long[]>>, WindowedValue<KV<Long, Long>>>
        harness =
            harness(
                sortedOperator(
                    new SortedBatchCombineOperator.MergingCombiner<>(Sum.ofLongs()),
                    TimestampCombiner.END_OF_WINDOW,
                    options()));
    harness.open();
    harness.endInput();
    assertThat(stripStreamRecordFromWindowedValue(harness.getOutput()), emptyIterable());
    harness.close();
  }

  @Test
  public void bufferingCombinerSpillsLargeKeyToDiskReIterablyAndCleansUp() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-spill-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);
      FlinkPipelineOptions opts = options();

      File ioDir = ioManager.getSpillingDirectories()[0];
      // Exceed the 16 * 32 KiB = 512 KiB of write buffers.
      String bigPayload = "x".repeat(64 * 1024);
      List<String> expected = new ArrayList<>();
      for (int i = 0; i < 12; i++) {
        List<String> batch = Arrays.asList("k-" + i, bigPayload + i);
        expected.addAll(batch);
        combiner.add(batch, opts);
      }
      // At least one IOManager spill channel file must exist on disk.
      File[] spillFiles = ioDir.listFiles();
      assertThat(spillFiles != null && spillFiles.length >= 1, is(true));

      Iterable<String> result = combiner.finish(opts);
      // Must be sequentially re-iterable (required by Beam's GroupByKey contract).
      for (int pass = 0; pass < 2; pass++) {
        assertThat(Lists.newArrayList(result), is(expected));
      }

      combiner.close();
      File[] remaining = ioDir.listFiles();
      assertThat(remaining != null && remaining.length == 0, is(true));
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void bufferingCombinerSpillsByCountAndCleansUpOnCloseWithoutFinish() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-count-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      File ioDir = ioManager.getSpillingDirectories()[0];
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 3);
      combiner.open(ioManager);
      FlinkPipelineOptions opts = options();

      // Key 1: below count threshold -> stays in memory, no spill file.
      combiner.add(singletonList("a"), opts);
      combiner.add(singletonList("b"), opts);
      assertThat(ioDir.listFiles().length, is(0));
      List<String> key1 = new ArrayList<>();
      combiner.finish(opts).forEach(key1::add);
      assertThat(key1, is(Arrays.asList("a", "b")));

      // Key 2: crosses count threshold and exceeds 512 KiB segment pool -> spills to disk,
      // then aborts via close() without finish().
      String big = "y".repeat(128 * 1024);
      for (int i = 0; i < 6; i++) {
        combiner.add(singletonList(big + i), opts);
      }
      assertThat(ioDir.listFiles().length >= 1, is(true));

      combiner.close();
      assertThat(ioDir.listFiles().length, is(0));
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  private static final class CountingStringCoder extends AtomicCoder<String> {
    private final AtomicInteger encodes = new AtomicInteger();
    private final AtomicInteger decodes = new AtomicInteger();

    @Override
    public void encode(String value, OutputStream outStream) throws IOException {
      encodes.incrementAndGet();
      StringUtf8Coder.of().encode(value, outStream);
    }

    @Override
    public String decode(InputStream inStream) throws IOException {
      decodes.incrementAndGet();
      return StringUtf8Coder.of().decode(inStream);
    }
  }

  @Test
  public void spillingLazyKvWindowedValueAvoidsExtraSerdeRoundtrip() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-lazy-spill-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      CountingStringCoder valueCoder = new CountingStringCoder();
      FullWindowedValueCoder<KV<Long, Iterable<String>>> windowedCoder =
          WindowedValues.getFullCoder(
              KvCoder.of(VarLongCoder.of(), IterableCoder.of(valueCoder)),
              GlobalWindow.Coder.INSTANCE);
      LengthPrefixedCoderTypeSerializer<WindowedValue<KV<Long, Iterable<String>>>> serializer =
          new LengthPrefixedCoderTypeSerializer<>(windowedCoder, false, true);

      // Prepare 5 lazy records for key 1L.
      List<String> expected = Arrays.asList("v0", "v1", "v2", "v3", "v4");
      List<WindowedValue<KV<Long, Iterable<String>>>> lazyRecords = new ArrayList<>();
      for (int i = 0; i < expected.size(); i++) {
        DataOutputSerializer out = new DataOutputSerializer(64);
        serializer.serialize(element(1L, singletonList(expected.get(i)), 10L + i), out);
        lazyRecords.add(serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer())));
      }
      // Reset counters after fixture creation.
      valueCoder.encodes.set(0);
      valueCoder.decodes.set(0);

      // Threshold of 1 byte: record 0 is added normally (first record of key, 1 decode);
      // records 1..4 go through tryAddLazy (record 1 flushes record 0 = 1 encode, then appends
      // records 1..4 as raw bytes with 0 decodes and 0 encodes).
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(valueCoder), 1L, Integer.MAX_VALUE);
      combiner.open(ioManager);
      FlinkPipelineOptions opts = options();

      combiner.add(lazyRecords.get(0).getValue().getValue(), opts);
      assertThat(valueCoder.decodes.get(), is(1));
      assertThat(valueCoder.encodes.get(), is(0));

      for (int i = 1; i < lazyRecords.size(); i++) {
        assertThat(
            combiner.tryAddLazy(
                (LazyKvWindowedValue<?, Iterable<String>>) lazyRecords.get(i), opts),
            is(true));
      }
      assertThat(valueCoder.decodes.get(), is(1));
      assertThat(valueCoder.encodes.get(), is(1));

      // Iterating the emitted Iterable decodes all 5 values exactly once.
      Iterable<String> result = combiner.finish(opts);
      List<String> actual = new ArrayList<>();
      result.forEach(actual::add);
      assertThat(actual, is(expected));
      assertThat(valueCoder.decodes.get(), is(1 + expected.size()));
      assertThat(valueCoder.encodes.get(), is(1));

      combiner.close();
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void manySmallLazyRecordsBelowByteThresholdDoNotSpill() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-small-lazy-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      File ioDir = ioManager.getSpillingDirectories()[0];
      // Count threshold is 2, byte threshold is 1 MiB: 100 tiny lazy records (~50 B each) must stay
      // in memory because byte accounting is active (count threshold is non-lazy fallback only).
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), 1024L * 1024L, 2);
      combiner.open(ioManager);
      FlinkPipelineOptions opts = options();

      List<String> expected = new ArrayList<>();
      for (int i = 0; i < 100; i++) {
        String val = "s" + i;
        expected.add(val);
        combiner.add(singletonList(val), 50, opts);
      }
      assertThat(ioDir.listFiles().length, is(0));
      List<String> actual = new ArrayList<>();
      combiner.finish(opts).forEach(actual::add);
      assertThat(actual, is(expected));
      combiner.close();
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void mixedUnknownAndKnownSizeRecordsUseCountThreshold() throws Exception {
    CountingStringCoder valueCoder = new CountingStringCoder();
    FullWindowedValueCoder<KV<Long, Iterable<String>>> windowedCoder =
        WindowedValues.getFullCoder(
            KvCoder.of(VarLongCoder.of(), IterableCoder.of(valueCoder)),
            GlobalWindow.Coder.INSTANCE);
    LengthPrefixedCoderTypeSerializer<WindowedValue<KV<Long, Iterable<String>>>> serializer =
        new LengthPrefixedCoderTypeSerializer<>(windowedCoder, false, true);

    try (IOManagerAsync ioManager = new IOManagerAsync(tempFolder.getRoot().getPath())) {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(valueCoder), 1024L * 1024L, 2);
      combiner.open(ioManager);
      FlinkPipelineOptions opts = options();

      // Unknown-size record followed by a small known-size record hits the count threshold.
      combiner.add(singletonList("a"), opts);
      combiner.add(singletonList("b"), 50, opts);
      Iterable<String> first = combiner.finish(opts);
      assertThat(first, instanceOf(DiskBackedIterable.class));
      assertThat(first, contains("a", "b"));

      // Unknown-size record followed by a small lazy record hits the count threshold without
      // decoding the lazy value.
      valueCoder.decodes.set(0);
      combiner.add(singletonList("c"), opts);
      LazyKvWindowedValue<?, Iterable<String>> lazy =
          (LazyKvWindowedValue<?, Iterable<String>>) lazyElement(serializer, 2L, "d");
      assertThat(combiner.tryAddLazy(lazy, opts), is(true));
      assertThat(valueCoder.decodes.get(), is(0));
      Iterable<String> second = combiner.finish(opts);
      assertThat(second, instanceOf(DiskBackedIterable.class));
      assertThat(second, contains("c", "d"));

      // Next key has only small known-size records and stays in memory.
      combiner.add(singletonList("e"), 50, opts);
      combiner.add(singletonList("f"), 50, opts);
      Iterable<String> third = combiner.finish(opts);
      assertThat(third, not(instanceOf(DiskBackedIterable.class)));
      assertThat(third, contains("e", "f"));

      combiner.close();
    }
  }

  private static WindowedValue<KV<Long, Iterable<String>>> lazyElement(
      LengthPrefixedCoderTypeSerializer<WindowedValue<KV<Long, Iterable<String>>>> serializer,
      long key,
      String value)
      throws IOException {
    DataOutputSerializer out = new DataOutputSerializer(64);
    serializer.serialize(element(key, singletonList(value), 0), out);
    return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
  }

  @Test
  public void operatorSpillsLazyRecordsWithoutDecodingThem() throws Exception {
    CountingStringCoder valueCoder = new CountingStringCoder();
    FullWindowedValueCoder<KV<Long, Iterable<String>>> windowedCoder =
        WindowedValues.getFullCoder(
            KvCoder.of(VarLongCoder.of(), IterableCoder.of(valueCoder)),
            GlobalWindow.Coder.INSTANCE);
    LengthPrefixedCoderTypeSerializer<WindowedValue<KV<Long, Iterable<String>>>> serializer =
        new LengthPrefixedCoderTypeSerializer<>(windowedCoder, false, true);
    int recordSize = ((LazyKvWindowedValue<?, ?>) lazyElement(serializer, 1L, "a0")).encodedSize();

    // The second record of a key only reaches the threshold if the size of the first one counts.
    KeyedOneInputStreamOperatorTestHarness<
            FlinkKey,
            WindowedValue<KV<Long, Iterable<String>>>,
            WindowedValue<KV<Long, Iterable<String>>>>
        harness =
            harness(
                sortedOperator(
                    new SortedBatchCombineOperator.BufferingCombiner<>(
                        IterableCoder.of(valueCoder), 2L * recordSize, Integer.MAX_VALUE),
                    TimestampCombiner.END_OF_WINDOW,
                    options()));
    harness.setup(new CoderTypeSerializer<>(windowedCoder, false));
    harness.open();

    for (String value : Arrays.asList("a0", "a1", "a2")) {
      harness.processElement(lazyElement(serializer, 1L, value), 0);
    }
    for (String value : Arrays.asList("b0", "b1", "b2")) {
      harness.processElement(lazyElement(serializer, 2L, value), 0);
    }
    harness.endInput();
    // Only the first record of each key is decoded.
    assertThat(valueCoder.decodes.get(), is(2));

    List<KV<Long, Iterable<String>>> groups = new ArrayList<>();
    for (Object o : stripStreamRecordFromWindowedValue(harness.getOutput())) {
      groups.add(((WindowedValue<KV<Long, Iterable<String>>>) o).getValue());
    }
    assertThat(groups.size(), is(2));
    assertThat(groups.get(0).getKey(), is(1L));
    assertThat(groups.get(0).getValue(), instanceOf(DiskBackedIterable.class));
    assertThat(groups.get(0).getValue(), contains("a0", "a1", "a2"));
    assertThat(groups.get(1).getKey(), is(2L));
    assertThat(groups.get(1).getValue(), instanceOf(DiskBackedIterable.class));
    assertThat(groups.get(1).getValue(), contains("b0", "b1", "b2"));

    // Closing the operator releases the spilled values.
    harness.close();
    assertThrows(IllegalStateException.class, () -> groups.get(0).getValue().iterator());
  }

  @Test
  public void failedCleanupDoesNotHideTheOriginalExceptionOnClose() throws Exception {
    RuntimeException original = new RuntimeException("operator state failed to close");
    IOException cleanupFailure = new IOException("combiner failed to close");
    SortedBatchCombineOperator<Long, Iterable<String>, Iterable<String>> operator =
        sortedOperator(
            new SortedBatchCombineOperator.BufferingCombiner<String>() {
              @Override
              public void close() throws IOException {
                throw cleanupFailure;
              }
            },
            TimestampCombiner.END_OF_WINDOW,
            options());
    OneInputStreamOperatorTestHarness<
            WindowedValue<KV<Long, Iterable<String>>>, WindowedValue<KV<Long, Iterable<String>>>>
        harness = new OneInputStreamOperatorTestHarness<>(operator);
    harness.setStateBackend(new FailingToCloseStateBackend(original));
    harness.open();

    Exception thrown = assertThrows(Exception.class, operator::close);

    assertThat(thrown, sameInstance(original));
    assertThat(Arrays.asList(thrown.getSuppressed()), contains(cleanupFailure));
  }

  /** Creates operator state that throws the given exception when an operator closes. */
  private static class FailingToCloseStateBackend extends HashMapStateBackend {
    private final RuntimeException failure;

    FailingToCloseStateBackend(RuntimeException failure) {
      this.failure = failure;
    }

    @Override
    public HashMapStateBackend configure(ReadableConfig config, ClassLoader classLoader) {
      return this;
    }

    @Override
    public OperatorStateBackend createOperatorStateBackend(
        OperatorStateBackendParameters parameters) throws BackendBuildingException {
      OperatorStateBackend delegate = super.createOperatorStateBackend(parameters);
      return (OperatorStateBackend)
          Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {OperatorStateBackend.class},
              (proxy, method, args) -> {
                if (method.getName().equals("dispose")) {
                  throw failure;
                }
                return method.invoke(delegate, args);
              });
    }
  }

  /** Values that exceed the write buffers of a {@link SpillFile}. */
  private static List<String> largeValues(String key) {
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      values.add(key + i + "x".repeat(64 * 1024));
    }
    return values;
  }

  private static Iterable<String> spill(
      SortedBatchCombineOperator.BufferingCombiner<String> combiner, List<String> values)
      throws IOException {
    for (String value : values) {
      combiner.add(singletonList(value), options());
    }
    return combiner.finish(options());
  }

  @Test
  public void smallSpillDoesNotAffectTheNextOne() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-multi-key-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);

      // Fits in the first write buffer, while the next key needs all of them more than once.
      Iterable<String> small = spill(combiner, Arrays.asList("a", "b", "c"));
      Iterable<String> large = spill(combiner, largeValues("d"));

      assertThat(small, instanceOf(DiskBackedIterable.class));
      assertThat(Lists.newArrayList(large), is(largeValues("d")));
      assertThat(Lists.newArrayList(small), is(Arrays.asList("a", "b", "c")));
      combiner.close();
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void spillIsKeptWhileItsIterableIsReachable() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-reachable-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      File ioDir = ioManager.getSpillingDirectories()[0];
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);

      // Only the iterator of the first key is retained.
      Iterator<String> retained = spill(combiner, largeValues("a")).iterator();
      spill(combiner, largeValues("b"));

      // Finishing even a small in-memory key releases unreachable spills: only "a" remains.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      do {
        System.gc();
        Thread.sleep(10);
        combiner.add(singletonList("small"), options());
        combiner.finish(options());
      } while (ioDir.listFiles().length > 1 && System.nanoTime() < deadline);
      assertThat(ioDir.listFiles().length, is(1));

      List<String> actual = new ArrayList<>();
      retained.forEachRemaining(actual::add);
      assertThat(actual, is(largeValues("a")));

      combiner.close();
      assertThat(ioDir.listFiles().length, is(0));
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void activeSpillingReleasesUnreachablePriorSpills() throws Exception {
    FullWindowedValueCoder<KV<Long, Iterable<String>>> windowedCoder =
        WindowedValues.getFullCoder(
            KvCoder.of(VarLongCoder.of(), IterableCoder.of(StringUtf8Coder.of())),
            GlobalWindow.Coder.INSTANCE);
    LengthPrefixedCoderTypeSerializer<WindowedValue<KV<Long, Iterable<String>>>> serializer =
        new LengthPrefixedCoderTypeSerializer<>(windowedCoder, false, true);

    try (IOManagerAsync ioManager = new IOManagerAsync(tempFolder.getRoot().getPath())) {
      File ioDir = ioManager.getSpillingDirectories()[0];
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);
      FlinkPipelineOptions opts = options();

      // Spill Key 1 and keep its iterable reachable while Key 2 starts spilling.
      Iterable<String> first = spill(combiner, Arrays.asList("a", "b"));
      combiner.add(singletonList("c"), opts);
      combiner.add(singletonList("d"), opts);
      assertThat(ioDir.listFiles().length, is(2));

      // Drop Key 1 while Key 2 continues spilling through add()/writeSpilled() before finish().
      assertThat(first, contains("a", "b"));
      first = null;
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      do {
        System.gc();
        Thread.sleep(10);
        combiner.add(singletonList("e"), opts);
      } while (ioDir.listFiles().length > 1 && System.nanoTime() < deadline);
      assertThat(ioDir.listFiles().length, is(1));

      // Now finish Key 2, keep it reachable while Key 3 starts spilling, then drop Key 2 while
      // Key 3 spills lazily via tryAddLazy().
      Iterable<String> second = combiner.finish(opts);
      combiner.add(singletonList("f"), opts);
      combiner.add(singletonList("g"), opts);
      assertThat(ioDir.listFiles().length, is(2));

      assertThat(Iterables.getFirst(second, null), is("c"));
      second = null;
      deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      do {
        System.gc();
        Thread.sleep(10);
        LazyKvWindowedValue<?, Iterable<String>> lazy =
            (LazyKvWindowedValue<?, Iterable<String>>) lazyElement(serializer, 3L, "h");
        assertThat(combiner.tryAddLazy(lazy, opts), is(true));
      } while (ioDir.listFiles().length > 1 && System.nanoTime() < deadline);
      assertThat(ioDir.listFiles().length, is(1));

      combiner.close();
      assertThat(ioDir.listFiles().length, is(0));
    }
  }

  @Test
  public void copiesOfSpilledGroupsShareOnlyTheirValues() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-copy-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);
      CoderTypeSerializer<WindowedValue<KV<byte[], Iterable<String>>>> serializer =
          new CoderTypeSerializer<>(
              WindowedValues.getFullCoder(
                  KvCoder.of(ByteArrayCoder.of(), IterableCoder.of(StringUtf8Coder.of())),
                  GlobalWindow.Coder.INSTANCE),
              false);
      byte[] key = {1, 2, 3};
      Iterable<String> spilled = spill(combiner, largeValues("a"));
      Iterable<String> inMemory = singletonList("b");

      WindowedValue<KV<byte[], Iterable<String>>> spilledCopy =
          serializer.copy(timestampedValueInGlobalWindow(KV.of(key, spilled), new Instant(5)));
      WindowedValue<KV<byte[], Iterable<String>>> inMemoryCopy =
          serializer.copy(timestampedValueInGlobalWindow(KV.of(key, inMemory), new Instant(5)));

      assertThat(spilledCopy.getValue().getKey(), is(key));
      assertThat(spilledCopy.getValue().getKey(), not(sameInstance(key)));
      assertThat(spilledCopy.getValue().getValue(), sameInstance(spilled));
      assertThat(spilledCopy.getTimestamp(), is(new Instant(5)));
      assertThat(inMemoryCopy.getValue().getValue(), not(sameInstance(inMemory)));
      combiner.close();
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void spilledValuesSupportNestedIteration() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-nested-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);
      List<String> expected = largeValues("a");
      Iterable<String> values = spill(combiner, expected);

      List<String> outer = new ArrayList<>();
      for (String value : values) {
        outer.add(value);
        assertThat(Lists.newArrayList(values), is(expected));
      }
      assertThat(outer, is(expected));
      combiner.close();
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  @Test
  public void fullyReadSpillsDoNotKeepTheirFilesOpen() throws Exception {
    OperatingSystemMXBean system = ManagementFactory.getOperatingSystemMXBean();
    assumeTrue(system instanceof UnixOperatingSystemMXBean);
    UnixOperatingSystemMXBean unix = (UnixOperatingSystemMXBean) system;
    int numSpills = 200;
    List<String> values = Arrays.asList("a", "b", "c");

    try (IOManagerAsync ioManager = new IOManagerAsync(tempFolder.getRoot().getPath())) {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);

      long openBefore = unix.getOpenFileDescriptorCount();
      List<Iterable<String>> retained = new ArrayList<>();
      // Garbage collection would also close the files of unreachable iterators.
      List<Iterator<String>> retainedIterators = new ArrayList<>();
      for (int i = 0; i < numSpills; i++) {
        Iterable<String> spilled = spill(combiner, values);
        Iterator<String> iterator = spilled.iterator();
        for (String value : values) {
          assertThat(iterator.next(), is(value));
        }
        retained.add(spilled);
        retainedIterators.add(iterator);
      }
      // Other threads may open a few files in the meantime.
      assertThat(unix.getOpenFileDescriptorCount() - openBefore, lessThan(numSpills / 2L));

      retainedIterators.forEach(iterator -> assertThat(iterator.hasNext(), is(false)));

      // The values can still be read again.
      for (Iterable<String> spilled : retained) {
        assertThat(Lists.newArrayList(spilled), is(values));
      }
      combiner.close();
    }
  }

  @Test
  public void abandonedIteratorsDoNotKeepSpillsOpen() throws Exception {
    OperatingSystemMXBean system = ManagementFactory.getOperatingSystemMXBean();
    assumeTrue(system instanceof UnixOperatingSystemMXBean);
    UnixOperatingSystemMXBean unix = (UnixOperatingSystemMXBean) system;
    int numSpills = 200;
    List<String> values = Arrays.asList("a", "b", "c");

    try (IOManagerAsync ioManager = new IOManagerAsync(tempFolder.getRoot().getPath())) {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);

      long openBefore = unix.getOpenFileDescriptorCount();
      List<Iterable<String>> retained = new ArrayList<>();
      for (int i = 0; i < numSpills; i++) {
        Iterable<String> spilled = spill(combiner, values);
        // Large CoGbkResults stop reading early, then read the values again while still reachable.
        assertThat(Iterables.getFirst(spilled, null), is("a"));
        assertThat(Lists.newArrayList(spilled), is(values));
        retained.add(spilled);
      }

      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      long stillOpen;
      do {
        System.gc();
        Thread.sleep(10);
        combiner.finish(options());
        stillOpen = unix.getOpenFileDescriptorCount() - openBefore;
      } while (stillOpen >= numSpills / 2 && System.nanoTime() < deadline);
      assertThat(stillOpen, lessThan(numSpills / 2L));

      for (Iterable<String> spilled : retained) {
        assertThat(Lists.newArrayList(spilled), is(values));
      }
      combiner.close();
    }
  }

  @Test
  public void closeDeletesAllSpillsEvenIfSomeFail() throws Exception {
    try (IOManagerAsync ioManager = new FailingToCloseIOManager(tempFolder.getRoot())) {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);
      List<Iterable<String>> retained = new ArrayList<>();
      for (int i = 0; i < 3; i++) {
        retained.add(spill(combiner, Arrays.asList("a", "b", "c")));
      }
      File spillDir = ioManager.getSpillingDirectories()[0];
      assertThat(spillDir.list().length, is(retained.size()));

      RuntimeException thrown = assertThrows(RuntimeException.class, combiner::close);

      assertThat(thrown.getSuppressed().length, is(retained.size() - 1));
      assertThat(spillDir.list().length, is(0));
    }
  }

  /** Creates files that are deleted when they are closed, but then throw an exception. */
  private static class FailingToCloseIOManager extends IOManagerAsync {
    FailingToCloseIOManager(File directory) {
      super(directory.getPath());
    }

    @Override
    public BlockChannelWriter<MemorySegment> createBlockChannelWriter(
        FileIOChannel.ID channelId, LinkedBlockingQueue<MemorySegment> returnQueue)
        throws IOException {
      BlockChannelWriter<MemorySegment> delegate =
          super.createBlockChannelWriter(channelId, returnQueue);
      return (SegmentWriter)
          Proxy.newProxyInstance(
              getClass().getClassLoader(),
              new Class<?>[] {SegmentWriter.class},
              (proxy, method, args) -> {
                Object result = method.invoke(delegate, args);
                if (method.getName().equals("closeAndDelete")) {
                  throw new RuntimeException("failed to close " + channelId);
                }
                return result;
              });
    }

    private interface SegmentWriter extends BlockChannelWriter<MemorySegment> {}
  }

  @Test
  public void readingASpillAfterCloseFails() throws Exception {
    File spillDir = Files.createTempDirectory("sorted-batch-combine-invalid-test").toFile();
    IOManagerAsync ioManager = new IOManagerAsync(spillDir.getAbsolutePath());
    try {
      SortedBatchCombineOperator.BufferingCombiner<String> combiner =
          new SortedBatchCombineOperator.BufferingCombiner<>(
              IterableCoder.of(StringUtf8Coder.of()), Long.MAX_VALUE, 2);
      combiner.open(ioManager);
      Iterable<String> values = spill(combiner, largeValues("a"));

      Iterator<String> iterator = values.iterator();
      assertThat(iterator.next(), is(largeValues("a").get(0)));

      combiner.close();
      assertThrows(IllegalStateException.class, iterator::next);
      assertThrows(IllegalStateException.class, values::iterator);
    } finally {
      ioManager.close();
      Files.deleteIfExists(spillDir.toPath());
    }
  }

  private static final int VALUES_PER_KEY = 400;

  private static class GenerateValues extends DoFn<String, KV<String, String>> {
    @ProcessElement
    public void processElement(@Element String key, OutputReceiver<KV<String, String>> out) {
      String padding = "x".repeat(4 * 1024);
      for (int i = 0; i < VALUES_PER_KEY; i++) {
        out.output(KV.of(key, key + i + padding));
      }
    }
  }

  private static class RekeyWithoutIterating
      extends DoFn<KV<String, Iterable<String>>, KV<String, KV<String, Iterable<String>>>> {
    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<String>> group,
        OutputReceiver<KV<String, KV<String, Iterable<String>>>> out) {
      out.output(KV.of("all", group));
    }
  }

  private static class CountOwnValues
      extends DoFn<KV<String, Iterable<KV<String, Iterable<String>>>>, KV<String, Integer>> {
    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<KV<String, Iterable<String>>>> all,
        OutputReceiver<KV<String, Integer>> out) {
      for (KV<String, Iterable<String>> group : all.getValue()) {
        Set<String> ownValues = new HashSet<>();
        for (String value : group.getValue()) {
          if (value.startsWith(group.getKey())) {
            ownValues.add(value);
          }
        }
        out.output(KV.of(group.getKey(), ownValues.size()));
      }
    }
  }

  /** Options of a local pipeline that spills groups of {@link #VALUES_PER_KEY} values. */
  private static FlinkPipelineOptions spillingPipelineOptions() {
    FlinkPipelineOptions options = options();
    options.setRunner(FlinkRunner.class);
    options.setFlinkMaster("[local]");
    options.setParallelism(1);
    options.setUseDataStreamForBatch(true);
    // Spill by number of accumulators, so that small groups are enough.
    options.setLazyBatchGroupingInputs(false);
    options.setMaxBundleSize(4L);
    return options;
  }

  private static class CountValuesNotInMemory
      extends DoFn<KV<String, Iterable<String>>, KV<String, Integer>> {
    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<String>> group, OutputReceiver<KV<String, Integer>> out) {
      // Decoding a copy of the group would produce a collection.
      boolean inMemory = group.getValue() instanceof Collection;
      out.output(KV.of(group.getKey(), inMemory ? -1 : Iterables.size(group.getValue())));
    }
  }

  @Test
  public void spilledGroupsAreNotCopiedIntoMemoryWithDefaultCopyOptions() {
    Pipeline pipeline = Pipeline.create(spillingPipelineOptions());
    PCollection<KV<String, Iterable<String>>> groups =
        pipeline
            .apply(Create.of("a", "b"))
            .apply(ParDo.of(new GenerateValues()))
            .apply(GroupByKey.create());
    for (String consumer : Arrays.asList("First", "Second")) {
      PAssert.that(groups.apply(consumer, ParDo.of(new CountValuesNotInMemory())))
          .containsInAnyOrder(KV.of("a", VALUES_PER_KEY), KV.of("b", VALUES_PER_KEY));
    }
    pipeline.run().waitUntilFinish();
  }

  private static class CountPairs extends DoFn<KV<String, CoGbkResult>, Integer> {
    private final TupleTag<Integer> left;
    private final TupleTag<Integer> right;

    CountPairs(TupleTag<Integer> left, TupleTag<Integer> right) {
      this.left = left;
      this.right = right;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, CoGbkResult> group, OutputReceiver<Integer> out) {
      Iterator<Integer> leftValues = group.getValue().getAll(left).iterator();
      Iterator<Integer> rightValues = group.getValue().getAll(right).iterator();
      Set<Integer> seenLeft = new HashSet<>();
      Set<Integer> seenRight = new HashSet<>();
      while (leftValues.hasNext() && rightValues.hasNext()) {
        seenLeft.add(leftValues.next());
        seenRight.add(rightValues.next());
      }
      out.output(seenLeft.equals(seenRight) ? seenLeft.size() : -1);
    }
  }

  /** Above 10,000 elements, CoGbkResult reads the values of each input with its own iterator. */
  @Test
  public void spilledCoGroupByKeyCanReadItsInputsTogether() {
    int valuesPerInput = 8_000;
    TupleTag<Integer> left = new TupleTag<>("left");
    TupleTag<Integer> right = new TupleTag<>("right");
    FlinkPipelineOptions options = spillingPipelineOptions();
    // Otherwise the CoGbkResult is copied into memory before it is read.
    options.setObjectReuse(true);
    options.setFasterCopy(true);
    Pipeline pipeline = Pipeline.create(options);
    PCollection<KV<String, Integer>> input =
        pipeline
            .apply(GenerateSequence.from(0).to(valuesPerInput))
            .apply(
                MapElements.into(
                        TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.integers()))
                    .via(i -> KV.of("key", i.intValue())));
    PAssert.that(
            KeyedPCollectionTuple.of(left, input)
                .and(right, input)
                .apply(CoGroupByKey.create())
                .apply(ParDo.of(new CountPairs(left, right))))
        .containsInAnyOrder(valuesPerInput);
    pipeline.run().waitUntilFinish();
  }

  /** The second GroupByKey buffers several spilled groups in its bundle before reading them. */
  @Test
  public void spilledGroupsCanBeBufferedByAChainedOperator() {
    FlinkPipelineOptions options = spillingPipelineOptions();
    // Hands the group to the chained operators without copying it.
    options.setObjectReuse(true);
    options.setFasterCopy(true);

    Pipeline pipeline = Pipeline.create(options);
    PCollection<KV<String, Integer>> counts =
        pipeline
            .apply(Create.of("a", "b", "c", "d"))
            .apply(ParDo.of(new GenerateValues()))
            .apply("First", GroupByKey.create())
            .apply(ParDo.of(new RekeyWithoutIterating()))
            .apply("Second", GroupByKey.create())
            .apply(ParDo.of(new CountOwnValues()));
    PAssert.that(counts)
        .containsInAnyOrder(
            KV.of("a", VALUES_PER_KEY),
            KV.of("b", VALUES_PER_KEY),
            KV.of("c", VALUES_PER_KEY),
            KV.of("d", VALUES_PER_KEY));
    pipeline.run().waitUntilFinish();
  }
}
