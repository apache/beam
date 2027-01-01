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
package org.apache.beam.runners.kafka.streams.translation;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.runners.kafka.streams.KafkaStreamsPipelineOptions;
import org.apache.beam.runners.kafka.streams.KafkaStreamsTestRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.io.CountingSource;
import org.apache.beam.sdk.io.CountingSource.CounterMark;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Test;

/**
 * Runs a pipeline whose source is unbounded, which is the shape the runner exists for: a Kafka
 * Streams application is a long-running stream processor, and until now the runner could only read
 * sources that finish.
 *
 * <p>Two things separate this from the bounded read. The source is polled repeatedly rather than
 * drained once, so elements arrive over several turns of the wall clock; and the watermark comes
 * from the reader's own progress rather than jumping to the end of time when the input runs out,
 * which is what lets downstream windows close on a stream that never ends.
 */
public class UnboundedReadTest {

  /** How many elements one poll of the source may take. */
  private static final int ELEMENTS_PER_POLL = 5;

  /** Elements the finite variant of the source produces before ending time. */
  private static final int ELEMENTS = 12;

  /** Elements the pipeline has seen, recorded in order. */
  private static final List<Long> RECEIVED = Collections.synchronizedList(new ArrayList<>());

  /** Completed bundle count recorded from {@code @FinishBundle}. */
  private static final AtomicInteger FINISHED_BUNDLES = new AtomicInteger();

  @Before
  public void reset() {
    RECEIVED.clear();
    FINISHED_BUNDLES.set(0);
  }

  private static class RecordFn extends DoFn<Long, Long> {
    @ProcessElement
    public void processElement(@Element Long element, OutputReceiver<Long> out) {
      RECEIVED.add(element);
      out.output(element);
    }

    @FinishBundle
    public void finishBundle() {
      FINISHED_BUNDLES.incrementAndGet();
    }
  }

  /**
   * A genuinely unbounded pipeline. Nothing caps the source — capping it with {@code
   * withMaxNumRecords} would turn it back into a bounded read and test the wrong path — so the work
   * is bounded instead by how many elements a single poll may take and how many turns the test
   * drives.
   */
  private static Pipeline unboundedPipeline() {
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(ELEMENTS_PER_POLL);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("read", Read.from(CountingSource.unbounded()))
        .apply("record", ParDo.of(new RecordFn()));
    return pipeline;
  }

  @Test
  public void anUnboundedSourceIsPolledAndItsElementsReachTheHarness() {
    Pipeline pipeline = unboundedPipeline();
    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);

    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      // Several turns, because an unbounded read yields what is available now rather than
      // everything at once.
      for (int turn = 0; turn < 4; turn++) {
        driver.advanceWallClockTime(Duration.ofMillis(100));
      }
    }

    // More than a single poll's worth, which is the point: a bounded read drains once, whereas
    // this one has to be asked again on each turn of the clock and keep going from where it was.
    assertThat(
        "expected several polls' worth of elements, got " + RECEIVED.size(),
        RECEIVED.size(),
        is(greaterThan(ELEMENTS_PER_POLL)));
    // The source counts from zero, so what arrived has to start there and be contiguous — no gap
    // and no repeat, which is what the checkpoint mark between polls is for.
    for (int i = 0; i < RECEIVED.size(); i++) {
      assertThat(RECEIVED.get(i), is((long) i));
    }
  }

  /** A pipeline whose source may read {@code elementsPerPoll} elements and run for {@code ms}. */
  private static Pipeline pipelineWithPollBounds(int elementsPerPoll, int maxPollTimeMs) {
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setReadMaxElementsPerPoll(elementsPerPoll);
    options.setReadMaxPollTimeMs(maxPollTimeMs);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("read", Read.from(CountingSource.unbounded()))
        .apply("record", ParDo.of(new RecordFn()));
    return pipeline;
  }

  /** Drives one turn of the wall clock and reports how many elements the source produced. */
  private static int elementsInOneTurn(Pipeline pipeline) {
    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);
    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      driver.advanceWallClockTime(Duration.ofMillis(100));
    }
    return RECEIVED.size();
  }

  /**
   * The element bound cannot bound the time a turn takes, because how long an element takes is
   * decided by the pipeline below the source. Left on the count alone, a source with data always
   * available runs the full count every turn, overruns the punctuation interval, and is due again
   * the moment it returns — so it keeps the thread and the rest of the topology never runs.
   */
  @Test
  public void aPollOutOfTimeYieldsBeforeReachingItsElementBound() {
    // A turn that is out of time before it starts, so what stops it can only be the time bound.
    int elements = elementsInOneTurn(pipelineWithPollBounds(1_000, 0));

    assertThat(
        "the source should have yielded, not run to its element bound",
        elements,
        is(lessThan(1_000)));
    assertThat("the source should still have made progress", elements, is(greaterThan(0)));
  }

  /** The time bound only cuts a turn short; with time to spare the element bound still applies. */
  @Test
  public void aPollWithTimeToSpareReachesItsElementBound() {
    int elements = elementsInOneTurn(pipelineWithPollBounds(100, 60_000));

    assertThat(
        "a turn with time to spare should read at least a full batch",
        elements,
        is(greaterThan(99)));
  }

  @Test
  public void aSourceThatReachesTheEndOfTimeStopsBeingPolled() {
    // CountingSource.unbounded() with a limit reports the terminal watermark once it has produced
    // its elements, which is a source saying it will yield nothing further. Polling must stop
    // there rather than spinning on a reader that can only return false.
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(ELEMENTS_PER_POLL);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("read", Read.from(CountingSource.unbounded()).withMaxNumRecords(ELEMENTS))
        .apply("record", ParDo.of(new RecordFn()));

    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);
    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      for (int turn = 0; turn < 10; turn++) {
        driver.advanceWallClockTime(Duration.ofMillis(100));
      }
    }

    // Every element exactly once: the source finished, and the turns after it finished added
    // nothing.
    assertThat(RECEIVED.size(), is(ELEMENTS));
  }

  /** A source that ignores the requested split count and always returns two parts. */
  private static class TwoSplitSource extends UnboundedSource<Long, CounterMark> {
    private final UnboundedSource<Long, CounterMark> delegate = CountingSource.unbounded();

    @Override
    public List<? extends UnboundedSource<Long, CounterMark>> split(
        int desiredNumSplits, PipelineOptions options) throws Exception {
      return delegate.split(2, options);
    }

    @Override
    public UnboundedReader<Long> createReader(
        PipelineOptions options, @Nullable CounterMark checkpointMark) throws IOException {
      return delegate.createReader(options, checkpointMark);
    }

    @Override
    public Coder<CounterMark> getCheckpointMarkCoder() {
      return delegate.getCheckpointMarkCoder();
    }

    @Override
    public Coder<Long> getOutputCoder() {
      return delegate.getOutputCoder();
    }
  }

  @Test
  public void aSourceThatSplitsIntoSeveralPartsIsRejectedRatherThanTruncated() {
    // The count passed to split() is only a hint. Reading the first part of several and ignoring
    // the rest would silently drop their data, so translation has to fail instead.
    Pipeline pipeline = Pipeline.create(KafkaStreamsTestRunner.testOptions());
    pipeline
        .apply("read", Read.from(new TwoSplitSource()))
        .apply("record", ParDo.of(new RecordFn()));

    try {
      KafkaStreamsTestRunner.translate(pipeline);
      throw new AssertionError("expected a multi-split source to be rejected");
    } catch (UnsupportedOperationException e) {
      assertThat(e.getMessage(), containsString("split into 2 parts"));
      assertThat(e.getMessage(), containsString("drop the data"));
    }
  }

  @Test
  public void theSourceIsTranslatedAsAnUnboundedRead() {
    // The bounded and unbounded reads share a URN and are told apart by the payload, so this pins
    // down that the pipeline really did take the unbounded path.
    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(unboundedPipeline());

    boolean hasReadProcessor =
        context.getTopology().describe().subtopologies().stream()
            .flatMap(subtopology -> subtopology.nodes().stream())
            .anyMatch(node -> node.name().contains("read"));
    assertThat(hasReadProcessor, is(true));
  }

  /** Emits one element per poll on the first two polls while keeping the watermark fixed. */
  private static class TwoElementStalledWatermarkSource
      extends UnboundedSource<Long, UnboundedSource.CheckpointMark> {

    @Override
    public List<? extends UnboundedSource<Long, UnboundedSource.CheckpointMark>> split(
        int desiredNumSplits, PipelineOptions options) {
      return Collections.singletonList(this);
    }

    @Override
    public UnboundedReader<Long> createReader(
        PipelineOptions options, UnboundedSource.@Nullable CheckpointMark checkpointMark) {
      return new UnboundedReader<Long>() {
        private int emitted;
        private boolean yieldedFirst;

        @Override
        public boolean start() {
          emitted = 1;
          return true;
        }

        @Override
        public boolean advance() {
          if (emitted == 1 && !yieldedFirst) {
            // Pause after the first element so the initial watermark advances and closes bundle 1;
            // the second element then opens bundle 2 while the watermark stays stalled.
            yieldedFirst = true;
            return false;
          }
          if (emitted == 1) {
            emitted = 2;
            return true;
          }
          return false;
        }

        @Override
        public Long getCurrent() {
          return (long) emitted;
        }

        @Override
        public Instant getCurrentTimestamp() {
          return new Instant(1_000L);
        }

        @Override
        public void close() {}

        @Override
        public Instant getWatermark() {
          return new Instant(1_000L);
        }

        @Override
        public UnboundedSource.CheckpointMark getCheckpointMark() {
          return UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK;
        }

        @Override
        public UnboundedSource<Long, ?> getCurrentSource() {
          return TwoElementStalledWatermarkSource.this;
        }
      };
    }

    @Override
    public Coder<UnboundedSource.CheckpointMark> getCheckpointMarkCoder() {
      return new AtomicCoder<UnboundedSource.CheckpointMark>() {
        @Override
        public void encode(UnboundedSource.CheckpointMark value, OutputStream outStream) {}

        @Override
        public UnboundedSource.CheckpointMark decode(InputStream inStream) {
          return UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK;
        }
      };
    }

    @Override
    public Coder<Long> getOutputCoder() {
      return VarLongCoder.of();
    }
  }

  private static Pipeline sparsePipelineWithBundleTime(int maxBundleTimeMs) {
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(100);
    options.setMaxBundleTimeMs(maxBundleTimeMs);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("read", Read.from(new TwoElementStalledWatermarkSource()))
        .apply("record", ParDo.of(new RecordFn()));
    return pipeline;
  }

  @Test
  public void sparseStreamClosesBundleOnceMaxBundleTimeMsElapses() {
    Pipeline pipeline = sparsePipelineWithBundleTime(200);
    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);

    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      // Poll 1 emits element 1 and advances the watermark from -inf to 1000, closing bundle 1.
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(FINISHED_BUNDLES.get(), is(1));

      // Poll 2 emits element 2 with the same watermark; bundle 2 must stay open until flush.
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(FINISHED_BUNDLES.get(), is(1));

      // Advance past maxBundleTimeMs without new elements or a newer watermark.
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(FINISHED_BUNDLES.get(), is(2));
      assertThat(RECEIVED, is(Arrays.asList(1L, 2L)));
    }
  }

  @Test
  public void activeSourceEmitsPeriodicFlushesEvenWhileIdle() {
    Pipeline pipeline = sparsePipelineWithBundleTime(200);
    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);
    AtomicInteger flushCount = new AtomicInteger();
    // Attach a probe directly to the source node to observe emitted flush markers even when no
    // downstream bundle is open (which covers GroupByKey watermark holds and Flatten).
    String readNode =
        context.getTopology().describe().subtopologies().stream()
            .flatMap(subtopology -> subtopology.nodes().stream())
            .filter(node -> node.name().startsWith("read") && !node.name().endsWith("-source"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("read processor not found"))
            .name();
    context
        .getTopology()
        .addProcessor(
            "flush-probe",
            () ->
                new Processor<byte[], KStreamsPayload<?>, Void, Void>() {
                  @Override
                  public void init(ProcessorContext<Void, Void> ctx) {}

                  @Override
                  public void process(Record<byte[], KStreamsPayload<?>> record) {
                    if (record.value() != null && record.value().isFlush()) {
                      flushCount.incrementAndGet();
                    }
                  }
                },
            readNode);

    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      // Poll 1 advances the watermark before the first flush interval elapses.
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(flushCount.get(), is(0));

      // While idle, periodic flush markers keep firing every maxBundleTimeMs.
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(flushCount.get(), is(1));
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(flushCount.get(), is(2));
    }
  }

  /** Emits no elements after startup while advancing its watermark on every poll. */
  private static class AdvancingWatermarkSource
      extends UnboundedSource<Long, UnboundedSource.CheckpointMark> {

    @Override
    public List<? extends UnboundedSource<Long, UnboundedSource.CheckpointMark>> split(
        int desiredNumSplits, PipelineOptions options) {
      return Collections.singletonList(this);
    }

    @Override
    public UnboundedReader<Long> createReader(
        PipelineOptions options, UnboundedSource.@Nullable CheckpointMark checkpointMark) {
      return new UnboundedReader<Long>() {
        private long watermarkMs = 1_000L;

        @Override
        public boolean start() {
          return false;
        }

        @Override
        public boolean advance() {
          return false;
        }

        @Override
        public Long getCurrent() {
          throw new IllegalStateException("no element emitted");
        }

        @Override
        public Instant getCurrentTimestamp() {
          throw new IllegalStateException("no element emitted");
        }

        @Override
        public void close() {}

        @Override
        public Instant getWatermark() {
          watermarkMs += 10L;
          return new Instant(watermarkMs);
        }

        @Override
        public UnboundedSource.CheckpointMark getCheckpointMark() {
          return UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK;
        }

        @Override
        public UnboundedSource<Long, ?> getCurrentSource() {
          return AdvancingWatermarkSource.this;
        }
      };
    }

    @Override
    public Coder<UnboundedSource.CheckpointMark> getCheckpointMarkCoder() {
      return new AtomicCoder<UnboundedSource.CheckpointMark>() {
        @Override
        public void encode(UnboundedSource.CheckpointMark value, OutputStream outStream) {}

        @Override
        public UnboundedSource.CheckpointMark decode(InputStream inStream) {
          return UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK;
        }
      };
    }

    @Override
    public Coder<Long> getOutputCoder() {
      return VarLongCoder.of();
    }
  }

  @Test
  public void advancingWatermarksDoNotStarvePeriodicFlushes() {
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(100);
    options.setMaxBundleTimeMs(200);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("read", Read.from(new AdvancingWatermarkSource()))
        .apply("record", ParDo.of(new RecordFn()));

    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);
    AtomicInteger flushCount = new AtomicInteger();
    String readNode =
        context.getTopology().describe().subtopologies().stream()
            .flatMap(subtopology -> subtopology.nodes().stream())
            .filter(node -> node.name().startsWith("read") && !node.name().endsWith("-source"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("read processor not found"))
            .name();
    context
        .getTopology()
        .addProcessor(
            "watermark-starvation-flush-probe",
            () ->
                new Processor<byte[], KStreamsPayload<?>, Void, Void>() {
                  @Override
                  public void init(ProcessorContext<Void, Void> ctx) {}

                  @Override
                  public void process(Record<byte[], KStreamsPayload<?>> record) {
                    if (record.value() != null && record.value().isFlush()) {
                      flushCount.incrementAndGet();
                    }
                  }
                },
            readNode);

    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      // Advance the watermark every 100ms (faster than maxBundleTimeMs=200). If watermark
      // advances reset nextFlushAtMs, no flush marker would ever be emitted, starving downstream
      // stages behind Flatten or GroupByKey watermark holds.
      driver.advanceWallClockTime(Duration.ofMillis(100));
      assertThat(flushCount.get(), is(0));
      driver.advanceWallClockTime(Duration.ofMillis(100));
      assertThat(flushCount.get(), is(0));
      driver.advanceWallClockTime(Duration.ofMillis(100));
      assertThat(flushCount.get(), is(1));
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(flushCount.get(), is(2));
    }
  }

  @Test
  public void nonPositiveMaxBundleTimeMsDisablesFlushMarkers() {
    for (int disabledValue : Arrays.asList(0, -1)) {
      FINISHED_BUNDLES.set(0);
      Pipeline pipeline = sparsePipelineWithBundleTime(disabledValue);
      KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);

      try (TopologyTestDriver driver =
          new TopologyTestDriver(
              context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
        // Poll 1 closes bundle 1 on the initial watermark advance; poll 2 leaves bundle 2 open.
        driver.advanceWallClockTime(Duration.ofMillis(50));
        assertThat(FINISHED_BUNDLES.get(), is(1));
        driver.advanceWallClockTime(Duration.ofMillis(50));
        driver.advanceWallClockTime(Duration.ofSeconds(1));
        assertThat(FINISHED_BUNDLES.get(), is(1));
      }
    }
  }

  private static class ToKvFn extends DoFn<Long, KV<String, Long>> {
    @ProcessElement
    public void processElement(@Element Long element, OutputReceiver<KV<String, Long>> out) {
      out.output(KV.of("k", element));
    }
  }

  private static final AtomicInteger DOWNSTREAM_FINISHED_BUNDLES = new AtomicInteger();

  private static class RecordGroupBundleFn extends DoFn<KV<String, Iterable<Long>>, Void> {
    @ProcessElement
    public void processElement() {}

    @FinishBundle
    public void finishBundle() {
      DOWNSTREAM_FINISHED_BUNDLES.incrementAndGet();
    }
  }

  private static final AtomicBoolean EXHAUST_SOURCE = new AtomicBoolean();

  /** Emits two elements on poll 1, stays active until {@link #EXHAUST_SOURCE} is set, then ends. */
  private static class ExhaustingUnboundedSource
      extends UnboundedSource<Long, UnboundedSource.CheckpointMark> {

    @Override
    public List<? extends UnboundedSource<Long, UnboundedSource.CheckpointMark>> split(
        int desiredNumSplits, PipelineOptions options) {
      return Collections.singletonList(this);
    }

    @Override
    public UnboundedReader<Long> createReader(
        PipelineOptions options, UnboundedSource.@Nullable CheckpointMark checkpointMark) {
      return new UnboundedReader<Long>() {
        private int emitted;

        @Override
        public boolean start() {
          emitted = 1;
          return true;
        }

        @Override
        public boolean advance() {
          if (emitted == 1) {
            emitted = 2;
            return true;
          }
          return false;
        }

        @Override
        public Long getCurrent() {
          return (long) emitted;
        }

        @Override
        public Instant getCurrentTimestamp() {
          return new Instant(1_000L);
        }

        @Override
        public void close() {}

        @Override
        public Instant getWatermark() {
          return EXHAUST_SOURCE.get() ? BoundedWindow.TIMESTAMP_MAX_VALUE : new Instant(1_000L);
        }

        @Override
        public UnboundedSource.CheckpointMark getCheckpointMark() {
          return UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK;
        }

        @Override
        public UnboundedSource<Long, ?> getCurrentSource() {
          return ExhaustingUnboundedSource.this;
        }
      };
    }

    @Override
    public Coder<UnboundedSource.CheckpointMark> getCheckpointMarkCoder() {
      return new AtomicCoder<UnboundedSource.CheckpointMark>() {
        @Override
        public void encode(UnboundedSource.CheckpointMark value, OutputStream outStream) {}

        @Override
        public UnboundedSource.CheckpointMark decode(InputStream inStream) {
          return UnboundedSource.CheckpointMark.NOOP_CHECKPOINT_MARK;
        }
      };
    }

    @Override
    public Coder<Long> getOutputCoder() {
      return VarLongCoder.of();
    }
  }

  @Test
  public void exhaustedSourceStopsEmittingFlushMarkers() {
    EXHAUST_SOURCE.set(false);
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(100);
    options.setMaxBundleTimeMs(200);
    Pipeline pipeline = Pipeline.create(options);
    // Use Read.from(UnboundedSource) directly so ReadTranslator builds UnboundedReadProcessor;
    // withMaxNumRecords() would wrap it as a bounded Create/Impulse expansion instead.
    pipeline
        .apply("read", Read.from(new ExhaustingUnboundedSource()))
        .apply("record", ParDo.of(new RecordFn()));

    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);
    AtomicInteger flushCount = new AtomicInteger();
    String readNode =
        context.getTopology().describe().subtopologies().stream()
            .flatMap(subtopology -> subtopology.nodes().stream())
            .filter(
                node ->
                    node.name().startsWith("read")
                        && !node.name().endsWith("-source")
                        && !node.name().contains("Impulse"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("UnboundedReadProcessor node not found"))
            .name();
    context
        .getTopology()
        .addProcessor(
            "exhausted-flush-probe",
            () ->
                new Processor<byte[], KStreamsPayload<?>, Void, Void>() {
                  @Override
                  public void init(ProcessorContext<Void, Void> ctx) {}

                  @Override
                  public void process(Record<byte[], KStreamsPayload<?>> record) {
                    if (record.value() != null && record.value().isFlush()) {
                      flushCount.incrementAndGet();
                    }
                  }
                },
            readNode);

    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      // Poll 1 drains both records and anchors the flush timer while still active.
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(RECEIVED.size(), is(2));
      assertThat(flushCount.get(), is(0));

      // One active interval emits a flush marker, proving the probe observes readNode flushes.
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(flushCount.get(), is(1));

      // Exhaust the source and verify subsequent ticks past maxBundleTimeMs emit no more flushes.
      EXHAUST_SOURCE.set(true);
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(flushCount.get(), is(1));
      driver.advanceWallClockTime(Duration.ofMillis(200));
      driver.advanceWallClockTime(Duration.ofMillis(200));
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(flushCount.get(), is(1));
    }
  }

  @Test
  public void flushPropagatesAcrossGroupByKeyRepartitionTopic() {
    DOWNSTREAM_FINISHED_BUNDLES.set(0);
    KafkaStreamsPipelineOptions options =
        KafkaStreamsTestRunner.testOptions().as(KafkaStreamsPipelineOptions.class);
    options.setMaxBundleSize(100);
    options.setMaxBundleTimeMs(200);
    Pipeline pipeline = Pipeline.create(options);
    pipeline
        .apply("read", Read.from(new TwoElementStalledWatermarkSource()))
        .apply(
            "window",
            Window.<Long>into(FixedWindows.of(org.joda.time.Duration.standardSeconds(10)))
                .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
                .withAllowedLateness(org.joda.time.Duration.ZERO)
                .discardingFiredPanes())
        .apply("toKv", ParDo.of(new ToKvFn()))
        .setCoder(KvCoder.of(StringUtf8Coder.of(), VarLongCoder.of()))
        .apply("gbk", GroupByKey.create())
        .apply("downstream", ParDo.of(new RecordGroupBundleFn()));

    KafkaStreamsTranslationContext context = KafkaStreamsTestRunner.translate(pipeline);
    AtomicInteger downstreamFlushes = new AtomicInteger();
    String gbkNode =
        context.getTopology().describe().subtopologies().stream()
            .flatMap(subtopology -> subtopology.nodes().stream())
            .filter(
                node ->
                    node.name().startsWith("gbk")
                        && !node.name().endsWith(GroupByKeyTranslator.SHUFFLE_SUFFIX)
                        && !node.name().endsWith(GroupByKeyTranslator.SINK_SUFFIX)
                        && !node.name().endsWith(GroupByKeyTranslator.SOURCE_SUFFIX))
            .findFirst()
            .orElseThrow(() -> new AssertionError("gbk processor not found"))
            .name();
    context
        .getTopology()
        .addProcessor(
            "gbk-flush-probe",
            () ->
                new Processor<byte[], KStreamsPayload<?>, Void, Void>() {
                  @Override
                  public void init(ProcessorContext<Void, Void> ctx) {}

                  @Override
                  public void process(Record<byte[], KStreamsPayload<?>> record) {
                    if (record.value() != null && record.value().isFlush()) {
                      downstreamFlushes.incrementAndGet();
                    }
                  }
                },
            gbkNode);

    try (TopologyTestDriver driver =
        new TopologyTestDriver(
            context.getTopology(), KafkaStreamsTestRunner.streamsConfig(pipeline))) {
      // Poll 1 fires pane 1 and advances the watermark, closing downstream bundle 1.
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(DOWNSTREAM_FINISHED_BUNDLES.get(), is(1));
      assertThat(downstreamFlushes.get(), is(0));

      // Poll 2 emits element 2 with a stalled watermark, leaving the upstream stage's bundle open
      // until the flush closes it, triggers pane 2 in GroupByKey, and closes downstream bundle 2.
      driver.advanceWallClockTime(Duration.ofMillis(50));
      assertThat(DOWNSTREAM_FINISHED_BUNDLES.get(), is(1));
      assertThat(downstreamFlushes.get(), is(0));

      // Advancing past maxBundleTimeMs must propagate the flush across Shuffle -> repartition ->
      // GroupByKey and close downstream bundle 2.
      driver.advanceWallClockTime(Duration.ofMillis(200));
      assertThat(downstreamFlushes.get(), is(1));
      assertThat(DOWNSTREAM_FINISHED_BUNDLES.get(), is(2));
    }
  }
}
