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
package org.apache.beam.sdk.loadtests;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Locale;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.InstantCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.io.GenerateSequence;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.state.OrderedListState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Production streaming benchmark for {@link OrderedListState} designed for Dataflow Runner v1 A/B
 * testing.
 *
 * <p>Supports four realistic stateful streaming workloads:
 *
 * <ul>
 *   <li>{@code FIFO_EVENT_SORTING}: Buffers out-of-order events into {@code OrderedListState} and
 *       drains/clears sorted prefixes on periodic event-time watermark timers (mirrors
 *       {@code @RequiresTimeSortedInput} and {@code OrderedEventProcessor}).
 *   <li>{@code SLIDING_WINDOW_JOIN}: Performs an overlapping sliding lookback {@code readRange} on
 *       every incoming event, appends the event, and prunes expired history on a GC timer (mirrors
 *       streaming interval joins and velocity checks).
 *   <li>{@code TEMPORAL_AS_OF_LOOKUP}: Prefetches and reads two disjoint historical windows via
 *       {@code readRangeLater} + {@code readRange} on every event, appends the event, and prunes
 *       expired history (exercises caching and multi-range batching).
 *   <li>{@code LARGE_STATE_EDGE_TRIM}: Accumulates multi-MB per-key state exceeding cache entry
 *       caps while serving 95% hot-tail sliding reads and 5% cold historical probes (validates
 *       bounded memory and direction-aware edge trimming).
 * </ul>
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class OrderedListStateBenchmark {
  private static final Logger LOG = LoggerFactory.getLogger(OrderedListStateBenchmark.class);
  public static final String METRICS_NAMESPACE = "ordered_list_benchmark";

  /** Workload pattern to benchmark. */
  public enum Workload {
    FIFO_EVENT_SORTING,
    SLIDING_WINDOW_JOIN,
    TEMPORAL_AS_OF_LOOKUP,
    LARGE_STATE_EDGE_TRIM
  }

  /** Key space distribution. */
  public enum KeyDistribution {
    UNIFORM,
    SKEWED
  }

  /** Pipeline options for {@link OrderedListStateBenchmark}. */
  public interface Options extends PipelineOptions, StreamingOptions {
    @Description(
        "Workload mode: FIFO_EVENT_SORTING, SLIDING_WINDOW_JOIN, TEMPORAL_AS_OF_LOOKUP, or"
            + " LARGE_STATE_EDGE_TRIM")
    @Default.String("SLIDING_WINDOW_JOIN")
    String getWorkload();

    void setWorkload(String workload);

    @Description("Global input event rate in elements per second.")
    @Default.Long(10_000L)
    Long getEventsPerSecond();

    void setEventsPerSecond(Long eventsPerSecond);

    @Description("Number of distinct keys across the pipeline.")
    @Default.Integer(2_000)
    Integer getNumKeys();

    void setNumKeys(Integer numKeys);

    @Description("Key distribution: UNIFORM or SKEWED (80% traffic on 20% hot keys).")
    @Default.String("SKEWED")
    String getKeyDistribution();

    void setKeyDistribution(String keyDistribution);

    @Description("Encoded value payload size in bytes (minimum 16 bytes for header + checksum).")
    @Default.Integer(512)
    Integer getPayloadBytes();

    void setPayloadBytes(Integer payloadBytes);

    @Description("Out-of-order event timestamp jitter in milliseconds.")
    @Default.Long(5_000L)
    Long getJitterMs();

    void setJitterMs(Long jitterMs);

    @Description("Drain interval in milliseconds for FIFO_EVENT_SORTING event-time timers.")
    @Default.Long(1_000L)
    Long getDrainIntervalMs();

    void setDrainIntervalMs(Long drainIntervalMs);

    @Description("Primary sliding lookback window width in milliseconds.")
    @Default.Long(20_000L)
    Long getLookbackMs();

    void setLookbackMs(Long lookbackMs);

    @Description("Secondary historical lookback offset in milliseconds for TEMPORAL_AS_OF_LOOKUP.")
    @Default.Long(60_000L)
    Long getFarLookbackMs();

    void setFarLookbackMs(Long farLookbackMs);

    @Description("Secondary historical window width in milliseconds.")
    @Default.Long(5_000L)
    Long getFarWindowWidthMs();

    void setFarWindowWidthMs(Long farWindowWidthMs);

    @Description("State retention horizon in milliseconds before GC clearRange pruning.")
    @Default.Long(90_000L)
    Long getRetentionMs();

    void setRetentionMs(Long retentionMs);

    @Description("Periodic GC timer interval in milliseconds for pruning expired state.")
    @Default.Long(5_000L)
    Long getGcIntervalMs();

    void setGcIntervalMs(Long gcIntervalMs);

    @Description(
        "Cold historical read percentage [0..100] for LARGE_STATE_EDGE_TRIM (remaining are hot"
            + " tail reads).")
    @Default.Integer(5)
    Integer getColdReadPercent();

    void setColdReadPercent(Integer coldReadPercent);

    @Description(
        "Optional maximum number of records to emit (<= 0 means unbounded streaming source).")
    @Default.Long(-1L)
    Long getMaxRecords();

    void setMaxRecords(Long maxRecords);

    @Description("Whether main() blocks on waitUntilFinish (false for async Dataflow A/B runs).")
    @Default.Boolean(false)
    Boolean getWaitUntilFinish();

    void setWaitUntilFinish(Boolean waitUntilFinish);
  }

  public static Pipeline buildPipeline(Options options) {
    Workload workload = Workload.valueOf(options.getWorkload().trim().toUpperCase(Locale.ROOT));
    KeyDistribution keyDistribution =
        KeyDistribution.valueOf(options.getKeyDistribution().trim().toUpperCase(Locale.ROOT));
    int numKeys = Math.max(1, options.getNumKeys());
    int payloadBytes = Math.max(16, options.getPayloadBytes());
    long eventsPerSecond = Math.max(1L, options.getEventsPerSecond());

    Pipeline pipeline = Pipeline.create(options);

    GenerateSequence source =
        GenerateSequence.from(0L).withRate(eventsPerSecond, Duration.standardSeconds(1));
    if (options.getMaxRecords() > 0) {
      source = source.to(options.getMaxRecords());
    }

    PCollection<KV<Integer, byte[]>> keyedEvents =
        pipeline
            .apply("GenerateEvents", source)
            .apply(
                "AssignKeysAndPayloads",
                ParDo.of(new AssignKeyAndPayloadDoFn(numKeys, keyDistribution, payloadBytes)))
            .setCoder(KvCoder.of(VarIntCoder.of(), ByteArrayCoder.of()));

    PCollection<KV<Integer, Long>> results;
    switch (workload) {
      case FIFO_EVENT_SORTING:
        results =
            keyedEvents.apply(
                "FifoEventSorting",
                ParDo.of(
                    new FifoEventSortingDoFn(options.getJitterMs(), options.getDrainIntervalMs())));
        break;
      case SLIDING_WINDOW_JOIN:
        results =
            keyedEvents.apply(
                "SlidingWindowJoin",
                ParDo.of(
                    new SlidingWindowJoinDoFn(
                        options.getJitterMs(),
                        options.getLookbackMs(),
                        options.getRetentionMs(),
                        options.getGcIntervalMs())));
        break;
      case TEMPORAL_AS_OF_LOOKUP:
        results =
            keyedEvents.apply(
                "TemporalAsOfLookup",
                ParDo.of(
                    new TemporalAsOfLookupDoFn(
                        options.getJitterMs(),
                        options.getLookbackMs(),
                        options.getFarLookbackMs(),
                        options.getFarWindowWidthMs(),
                        options.getRetentionMs(),
                        options.getGcIntervalMs())));
        break;
      case LARGE_STATE_EDGE_TRIM:
        results =
            keyedEvents.apply(
                "LargeStateEdgeTrim",
                ParDo.of(
                    new LargeStateEdgeTrimDoFn(
                        options.getJitterMs(),
                        options.getLookbackMs(),
                        options.getFarLookbackMs(),
                        options.getFarWindowWidthMs(),
                        options.getRetentionMs(),
                        options.getGcIntervalMs(),
                        options.getColdReadPercent())));
        break;
      default:
        throw new IllegalArgumentException("Unsupported workload: " + workload);
    }

    results.apply("CountOutputs", ParDo.of(new SinkMetricsDoFn()));
    return pipeline;
  }

  public static void main(String[] args) {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    Pipeline pipeline = buildPipeline(options);
    PipelineResult result = pipeline.run();

    String jobId = tryExtractJobId(result);
    if (jobId != null) {
      LOG.info("Submitted Dataflow benchmark job: {}", jobId);
      // Machine-readable line parsed by the A/B orchestrator script.
      System.out.println("DATAFLOW_JOB_ID=" + jobId);
    }

    if (options.getWaitUntilFinish()) {
      PipelineResult.State state = result.waitUntilFinish();
      LOG.info("Benchmark finished with state: {}", state);
    }
  }

  private static @Nullable String tryExtractJobId(PipelineResult result) {
    try {
      Method getJobId = result.getClass().getMethod("getJobId");
      Object val = getJobId.invoke(result);
      return val != null ? val.toString() : null;
    } catch (ReflectiveOperationException e) {
      return null;
    }
  }

  /** SplitMix64 fast deterministic hash for reproducible key, jitter, and payload generation. */
  static long mix64(long z) {
    z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
    z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
    return z ^ (z >>> 31);
  }

  static byte[] encodePayload(long seq, int payloadBytes) {
    byte[] buf = new byte[payloadBytes];
    long checksum = mix64(seq ^ 0x9e3779b97f4a7c15L);
    ByteBuffer bb = ByteBuffer.wrap(buf);
    bb.putLong(0, seq);
    bb.putLong(8, checksum);
    // Fill remaining payload with deterministic non-zero pattern (avoids trivial zero-compression).
    byte fill = (byte) (checksum & 0xff);
    for (int i = 16; i < payloadBytes; i++) {
      buf[i] = (byte) (fill ^ (i * 31));
    }
    return buf;
  }

  static boolean verifyPayload(byte[] payload) {
    if (payload == null || payload.length < 16) {
      return false;
    }
    ByteBuffer bb = ByteBuffer.wrap(payload);
    long seq = bb.getLong(0);
    long storedChecksum = bb.getLong(8);
    return storedChecksum == mix64(seq ^ 0x9e3779b97f4a7c15L);
  }

  static long extractSeq(byte[] payload) {
    return ByteBuffer.wrap(payload).getLong(0);
  }

  /** Bucketed latency counters allowing exact steady-state percentile estimation via deltas. */
  static final class LatencyRecorder implements Serializable {
    private static final long serialVersionUID = 1L;
    private final Distribution latencyUs;
    private final Counter lt100Us;
    private final Counter us100To500;
    private final Counter us500To2Ms;
    private final Counter ms2To10;
    private final Counter ms10To50;
    private final Counter gt50Ms;

    LatencyRecorder(String prefix) {
      this.latencyUs = Metrics.distribution(METRICS_NAMESPACE, prefix + "_latency_us");
      this.lt100Us = Metrics.counter(METRICS_NAMESPACE, prefix + "_bucket_lt_100us");
      this.us100To500 = Metrics.counter(METRICS_NAMESPACE, prefix + "_bucket_100us_500us");
      this.us500To2Ms = Metrics.counter(METRICS_NAMESPACE, prefix + "_bucket_500us_2ms");
      this.ms2To10 = Metrics.counter(METRICS_NAMESPACE, prefix + "_bucket_2ms_10ms");
      this.ms10To50 = Metrics.counter(METRICS_NAMESPACE, prefix + "_bucket_10ms_50ms");
      this.gt50Ms = Metrics.counter(METRICS_NAMESPACE, prefix + "_bucket_gt_50ms");
    }

    void recordNanos(long elapsedNanos) {
      long us = Math.max(0L, elapsedNanos / 1_000L);
      latencyUs.update(us);
      if (us < 100L) {
        lt100Us.inc();
      } else if (us < 500L) {
        us100To500.inc();
      } else if (us < 2_000L) {
        us500To2Ms.inc();
      } else if (us < 10_000L) {
        ms2To10.inc();
      } else if (us < 50_000L) {
        ms10To50.inc();
      } else {
        gt50Ms.inc();
      }
    }
  }

  private static final class AssignKeyAndPayloadDoFn extends DoFn<Long, KV<Integer, byte[]>> {
    private final int numKeys;
    private final KeyDistribution keyDistribution;
    private final int payloadBytes;

    AssignKeyAndPayloadDoFn(int numKeys, KeyDistribution keyDistribution, int payloadBytes) {
      this.numKeys = numKeys;
      this.keyDistribution = keyDistribution;
      this.payloadBytes = payloadBytes;
    }

    @ProcessElement
    public void processElement(@Element Long seq, OutputReceiver<KV<Integer, byte[]>> out) {
      long h = mix64(seq);
      int key;
      if (keyDistribution == KeyDistribution.SKEWED && numKeys >= 5) {
        int hotKeys = Math.max(1, numKeys / 5);
        long bucket = Long.remainderUnsigned(h, 100L);
        long keyHash = mix64(h ^ 0x517cc1b727220a95L);
        if (bucket < 80L) {
          key = (int) Long.remainderUnsigned(keyHash, hotKeys);
        } else {
          key = hotKeys + (int) Long.remainderUnsigned(keyHash, numKeys - hotKeys);
        }
      } else {
        key = (int) Long.remainderUnsigned(h, numKeys);
      }
      out.output(KV.of(key, encodePayload(seq, payloadBytes)));
    }
  }

  /**
   * Workload 1: Buffers out-of-order events in {@link OrderedListState} and drains sorted prefixes
   * on periodic event-time timers.
   */
  private static final class FifoEventSortingDoFn
      extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long drainIntervalMs;

    @StateId("orderedBuffer")
    private final StateSpec<OrderedListState<byte[]>> orderedBufferSpec =
        StateSpecs.orderedList(ByteArrayCoder.of());

    @StateId("minTrackedTs")
    private final StateSpec<ValueState<Instant>> minTrackedTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("maxBufferedTs")
    private final StateSpec<ValueState<Instant>> maxBufferedTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("nextDrainTs")
    private final StateSpec<ValueState<Instant>> nextDrainTsSpec =
        StateSpecs.value(InstantCoder.of());

    @TimerId("drainTimer")
    private final TimerSpec drainTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    private final Counter elementsProcessed =
        Metrics.counter(METRICS_NAMESPACE, "elements_processed");
    private final Counter addCalls = Metrics.counter(METRICS_NAMESPACE, "ordered_list_add_calls");
    private final Counter readRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_read_range_calls");
    private final Counter clearRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_clear_range_calls");
    private final Counter entriesRead =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_entries_read");
    private final Counter timerFirings = Metrics.counter(METRICS_NAMESPACE, "timer_firings");
    private final Counter correctnessViolations =
        Metrics.counter(METRICS_NAMESPACE, "correctness_violations");
    private final LatencyRecorder readLatency = new LatencyRecorder("ordered_list_read");

    FifoEventSortingDoFn(long jitterMs, long drainIntervalMs) {
      this.jitterMs = Math.max(1L, jitterMs);
      this.drainIntervalMs = Math.max(100L, drainIntervalMs);
    }

    @ProcessElement
    public void processElement(
        @Element KV<Integer, byte[]> kv,
        @Timestamp Instant elementTs,
        @StateId("orderedBuffer") OrderedListState<byte[]> orderedBuffer,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxBufferedTs") ValueState<Instant> maxBufferedTsState,
        @StateId("nextDrainTs") ValueState<Instant> nextDrainTsState,
        @TimerId("drainTimer") Timer drainTimer) {
      elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long offsetMs = Long.remainderUnsigned(mix64(seq ^ 0x12345678L), jitterMs);
      Instant eventTs = elementTs.plus(Duration.millis(offsetMs));

      orderedBuffer.add(TimestampedValue.of(kv.getValue(), eventTs));
      addCalls.inc();

      Instant minTs = minTrackedTsState.read();
      if (minTs == null || eventTs.isBefore(minTs)) {
        minTrackedTsState.write(eventTs);
      }
      Instant maxTs = maxBufferedTsState.read();
      if (maxTs == null || eventTs.isAfter(maxTs)) {
        maxBufferedTsState.write(eventTs);
      }

      Instant nextDrain = nextDrainTsState.read();
      if (nextDrain == null) {
        long alignedMs = ((elementTs.getMillis() / drainIntervalMs) + 1L) * drainIntervalMs;
        Instant fireAt = new Instant(alignedMs);
        nextDrainTsState.write(fireAt);
        drainTimer.set(fireAt);
      }
    }

    @OnTimer("drainTimer")
    public void onDrainTimer(
        @Key Integer key,
        @Timestamp Instant fireTs,
        @StateId("orderedBuffer") OrderedListState<byte[]> orderedBuffer,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxBufferedTs") ValueState<Instant> maxBufferedTsState,
        @StateId("nextDrainTs") ValueState<Instant> nextDrainTsState,
        @TimerId("drainTimer") Timer drainTimer,
        OutputReceiver<KV<Integer, Long>> out) {
      timerFirings.inc();
      long t0 = System.nanoTime();
      Iterable<TimestampedValue<byte[]>> drained =
          orderedBuffer.readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, fireTs);
      long count = 0L;
      long checksumXor = 0L;
      Instant prevTs = null;
      for (TimestampedValue<byte[]> tv : drained) {
        Instant ts = tv.getTimestamp();
        if ((prevTs != null && ts.isBefore(prevTs))
            || !ts.isBefore(fireTs)
            || !verifyPayload(tv.getValue())) {
          correctnessViolations.inc();
        }
        prevTs = ts;
        checksumXor ^= extractSeq(tv.getValue());
        count++;
      }
      readLatency.recordNanos(System.nanoTime() - t0);
      readRangeCalls.inc();
      entriesRead.inc(count);

      Instant minTs = minTrackedTsState.read();
      if (minTs != null && minTs.isBefore(fireTs)) {
        orderedBuffer.clearRange(minTs, fireTs);
        clearRangeCalls.inc();
        minTrackedTsState.write(fireTs);
      }

      if (count > 0L) {
        out.output(KV.of(key, count ^ checksumXor));
      }

      Instant maxTs = maxBufferedTsState.read();
      if (maxTs != null && !maxTs.isBefore(fireTs)) {
        Instant nextFire = fireTs.plus(Duration.millis(drainIntervalMs));
        nextDrainTsState.write(nextFire);
        drainTimer.set(nextFire);
      } else {
        nextDrainTsState.clear();
      }
    }
  }

  /**
   * Workload 2: Overlapping sliding-window lookback {@code readRange} + {@code add} on every
   * incoming event, with periodic processing-time GC pruning.
   */
  private static final class SlidingWindowJoinDoFn
      extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long lookbackMs;
    private final long retentionMs;
    private final long gcIntervalMs;

    @StateId("history")
    private final StateSpec<OrderedListState<byte[]>> historySpec =
        StateSpecs.orderedList(ByteArrayCoder.of());

    @StateId("minTrackedTs")
    private final StateSpec<ValueState<Instant>> minTrackedTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("maxSeenEventTs")
    private final StateSpec<ValueState<Instant>> maxSeenEventTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("gcScheduled")
    private final StateSpec<ValueState<Boolean>> gcScheduledSpec =
        StateSpecs.value(BooleanCoder.of());

    @TimerId("gcTimer")
    private final TimerSpec gcTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    private final Counter elementsProcessed =
        Metrics.counter(METRICS_NAMESPACE, "elements_processed");
    private final Counter addCalls = Metrics.counter(METRICS_NAMESPACE, "ordered_list_add_calls");
    private final Counter readRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_read_range_calls");
    private final Counter clearRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_clear_range_calls");
    private final Counter entriesRead =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_entries_read");
    private final Counter timerFirings = Metrics.counter(METRICS_NAMESPACE, "timer_firings");
    private final Counter correctnessViolations =
        Metrics.counter(METRICS_NAMESPACE, "correctness_violations");
    private final LatencyRecorder readLatency = new LatencyRecorder("ordered_list_read");

    SlidingWindowJoinDoFn(long jitterMs, long lookbackMs, long retentionMs, long gcIntervalMs) {
      this.jitterMs = Math.max(1L, jitterMs);
      this.lookbackMs = Math.max(100L, lookbackMs);
      this.retentionMs = Math.max(this.lookbackMs + this.jitterMs, retentionMs);
      this.gcIntervalMs = Math.max(500L, gcIntervalMs);
    }

    @ProcessElement
    public void processElement(
        @Element KV<Integer, byte[]> kv,
        @Timestamp Instant elementTs,
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState,
        @TimerId("gcTimer") Timer gcTimer,
        OutputReceiver<KV<Integer, Long>> out) {
      elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long backJitter = Long.remainderUnsigned(mix64(seq ^ 0xabcdef01L), jitterMs);
      Instant eventTs = elementTs.minus(Duration.millis(backJitter));

      Instant rangeStart = eventTs.minus(Duration.millis(lookbackMs));
      Instant rangeLimit = eventTs.plus(Duration.millis(1L));

      long t0 = System.nanoTime();
      Iterable<TimestampedValue<byte[]>> matches = history.readRange(rangeStart, rangeLimit);
      long matchedCount = 0L;
      long checksumXor = seq;
      Instant prevTs = null;
      for (TimestampedValue<byte[]> tv : matches) {
        Instant ts = tv.getTimestamp();
        if ((prevTs != null && ts.isBefore(prevTs))
            || ts.isBefore(rangeStart)
            || !ts.isBefore(rangeLimit)
            || !verifyPayload(tv.getValue())) {
          correctnessViolations.inc();
        }
        prevTs = ts;
        checksumXor ^= extractSeq(tv.getValue());
        matchedCount++;
      }
      readLatency.recordNanos(System.nanoTime() - t0);
      readRangeCalls.inc();
      entriesRead.inc(matchedCount);

      history.add(TimestampedValue.of(kv.getValue(), eventTs));
      addCalls.inc();

      Instant minTs = minTrackedTsState.read();
      if (minTs == null || eventTs.isBefore(minTs)) {
        minTrackedTsState.write(eventTs);
      }
      Instant maxTs = maxSeenEventTsState.read();
      if (maxTs == null || eventTs.isAfter(maxTs)) {
        maxSeenEventTsState.write(eventTs);
      }

      if (!Boolean.TRUE.equals(gcScheduledState.read())) {
        gcScheduledState.write(Boolean.TRUE);
        gcTimer.offset(Duration.millis(gcIntervalMs)).setRelative();
      }

      out.output(KV.of(kv.getKey(), matchedCount ^ checksumXor));
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      timerFirings.inc();
      Instant maxTs = maxSeenEventTsState.read();
      Instant minTs = minTrackedTsState.read();
      if (maxTs != null && minTs != null) {
        Instant cutoff = maxTs.minus(Duration.millis(retentionMs));
        if (minTs.isBefore(cutoff)) {
          history.clearRange(minTs, cutoff);
          clearRangeCalls.inc();
          minTrackedTsState.write(cutoff);
        }
      }
      gcScheduledState.clear();
    }
  }

  /**
   * Workload 3: Prefetches and reads two disjoint historical windows per event ({@code
   * readRangeLater} + {@code readRange}) to exercise caching and multi-range batching.
   */
  private static final class TemporalAsOfLookupDoFn
      extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long nearLookbackMs;
    private final long farLookbackMs;
    private final long farWindowWidthMs;
    private final long retentionMs;
    private final long gcIntervalMs;

    @StateId("history")
    private final StateSpec<OrderedListState<byte[]>> historySpec =
        StateSpecs.orderedList(ByteArrayCoder.of());

    @StateId("minTrackedTs")
    private final StateSpec<ValueState<Instant>> minTrackedTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("maxSeenEventTs")
    private final StateSpec<ValueState<Instant>> maxSeenEventTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("gcScheduled")
    private final StateSpec<ValueState<Boolean>> gcScheduledSpec =
        StateSpecs.value(BooleanCoder.of());

    @TimerId("gcTimer")
    private final TimerSpec gcTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    private final Counter elementsProcessed =
        Metrics.counter(METRICS_NAMESPACE, "elements_processed");
    private final Counter addCalls = Metrics.counter(METRICS_NAMESPACE, "ordered_list_add_calls");
    private final Counter readRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_read_range_calls");
    private final Counter clearRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_clear_range_calls");
    private final Counter entriesRead =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_entries_read");
    private final Counter timerFirings = Metrics.counter(METRICS_NAMESPACE, "timer_firings");
    private final Counter correctnessViolations =
        Metrics.counter(METRICS_NAMESPACE, "correctness_violations");
    private final LatencyRecorder readLatency = new LatencyRecorder("ordered_list_read");

    TemporalAsOfLookupDoFn(
        long jitterMs,
        long nearLookbackMs,
        long farLookbackMs,
        long farWindowWidthMs,
        long retentionMs,
        long gcIntervalMs) {
      this.jitterMs = Math.max(1L, jitterMs);
      this.nearLookbackMs = Math.max(100L, nearLookbackMs);
      this.farLookbackMs = Math.max(this.nearLookbackMs + 1_000L, farLookbackMs);
      this.farWindowWidthMs = Math.max(100L, farWindowWidthMs);
      this.retentionMs = Math.max(this.farLookbackMs + this.jitterMs, retentionMs);
      this.gcIntervalMs = Math.max(500L, gcIntervalMs);
    }

    @ProcessElement
    public void processElement(
        @Element KV<Integer, byte[]> kv,
        @Timestamp Instant elementTs,
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState,
        @TimerId("gcTimer") Timer gcTimer,
        OutputReceiver<KV<Integer, Long>> out) {
      elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long backJitter = Long.remainderUnsigned(mix64(seq ^ 0x77771111L), jitterMs);
      Instant eventTs = elementTs.minus(Duration.millis(backJitter));

      Instant farStart = eventTs.minus(Duration.millis(farLookbackMs));
      Instant farLimit = farStart.plus(Duration.millis(farWindowWidthMs));
      Instant nearStart = eventTs.minus(Duration.millis(nearLookbackMs));
      Instant nearLimit = eventTs.plus(Duration.millis(1L));

      long t0 = System.nanoTime();
      history.readRangeLater(farStart, farLimit);
      history.readRangeLater(nearStart, nearLimit);
      long matchedCount = 0L;
      long checksumXor = seq;
      matchedCount += scanAndVerify(history.readRange(farStart, farLimit), farStart, farLimit);
      matchedCount += scanAndVerify(history.readRange(nearStart, nearLimit), nearStart, nearLimit);
      readLatency.recordNanos(System.nanoTime() - t0);
      readRangeCalls.inc(2L);
      entriesRead.inc(matchedCount);

      history.add(TimestampedValue.of(kv.getValue(), eventTs));
      addCalls.inc();

      Instant minTs = minTrackedTsState.read();
      if (minTs == null || eventTs.isBefore(minTs)) {
        minTrackedTsState.write(eventTs);
      }
      Instant maxTs = maxSeenEventTsState.read();
      if (maxTs == null || eventTs.isAfter(maxTs)) {
        maxSeenEventTsState.write(eventTs);
      }
      if (!Boolean.TRUE.equals(gcScheduledState.read())) {
        gcScheduledState.write(Boolean.TRUE);
        gcTimer.offset(Duration.millis(gcIntervalMs)).setRelative();
      }

      out.output(KV.of(kv.getKey(), matchedCount ^ checksumXor));
    }

    private long scanAndVerify(
        Iterable<TimestampedValue<byte[]>> entries, Instant start, Instant limit) {
      long count = 0L;
      Instant prevTs = null;
      for (TimestampedValue<byte[]> tv : entries) {
        Instant ts = tv.getTimestamp();
        if ((prevTs != null && ts.isBefore(prevTs))
            || ts.isBefore(start)
            || !ts.isBefore(limit)
            || !verifyPayload(tv.getValue())) {
          correctnessViolations.inc();
        }
        prevTs = ts;
        count++;
      }
      return count;
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      timerFirings.inc();
      Instant maxTs = maxSeenEventTsState.read();
      Instant minTs = minTrackedTsState.read();
      if (maxTs != null && minTs != null) {
        Instant cutoff = maxTs.minus(Duration.millis(retentionMs));
        if (minTs.isBefore(cutoff)) {
          history.clearRange(minTs, cutoff);
          clearRangeCalls.inc();
          minTrackedTsState.write(cutoff);
        }
      }
      gcScheduledState.clear();
    }
  }

  /**
   * Workload 4: Accumulates large per-key state (>4 MB) exceeding cache entry caps while serving
   * hot-tail reads and occasional cold historical probes, stressing direction-aware edge trimming
   * and bounded memory behavior.
   */
  private static final class LargeStateEdgeTrimDoFn
      extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long hotLookbackMs;
    private final long coldLookbackMs;
    private final long coldWindowWidthMs;
    private final long retentionMs;
    private final long gcIntervalMs;
    private final int coldReadPercent;

    @StateId("largeHistory")
    private final StateSpec<OrderedListState<byte[]>> largeHistorySpec =
        StateSpecs.orderedList(ByteArrayCoder.of());

    @StateId("minTrackedTs")
    private final StateSpec<ValueState<Instant>> minTrackedTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("maxSeenEventTs")
    private final StateSpec<ValueState<Instant>> maxSeenEventTsSpec =
        StateSpecs.value(InstantCoder.of());

    @StateId("gcScheduled")
    private final StateSpec<ValueState<Boolean>> gcScheduledSpec =
        StateSpecs.value(BooleanCoder.of());

    @TimerId("gcTimer")
    private final TimerSpec gcTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    private final Counter elementsProcessed =
        Metrics.counter(METRICS_NAMESPACE, "elements_processed");
    private final Counter addCalls = Metrics.counter(METRICS_NAMESPACE, "ordered_list_add_calls");
    private final Counter readRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_read_range_calls");
    private final Counter hotReadCalls = Metrics.counter(METRICS_NAMESPACE, "hot_tail_read_calls");
    private final Counter coldReadCalls =
        Metrics.counter(METRICS_NAMESPACE, "cold_history_read_calls");
    private final Counter clearRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_clear_range_calls");
    private final Counter entriesRead =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_entries_read");
    private final Counter timerFirings = Metrics.counter(METRICS_NAMESPACE, "timer_firings");
    private final Counter correctnessViolations =
        Metrics.counter(METRICS_NAMESPACE, "correctness_violations");
    private final LatencyRecorder readLatency = new LatencyRecorder("ordered_list_read");

    LargeStateEdgeTrimDoFn(
        long jitterMs,
        long hotLookbackMs,
        long coldLookbackMs,
        long coldWindowWidthMs,
        long retentionMs,
        long gcIntervalMs,
        int coldReadPercent) {
      this.jitterMs = Math.max(1L, jitterMs);
      this.hotLookbackMs = Math.max(100L, hotLookbackMs);
      this.coldLookbackMs = Math.max(this.hotLookbackMs + 1_000L, coldLookbackMs);
      this.coldWindowWidthMs = Math.max(100L, coldWindowWidthMs);
      this.retentionMs = Math.max(this.coldLookbackMs + this.jitterMs, retentionMs);
      this.gcIntervalMs = Math.max(500L, gcIntervalMs);
      this.coldReadPercent = Math.max(0, Math.min(100, coldReadPercent));
    }

    @ProcessElement
    public void processElement(
        @Element KV<Integer, byte[]> kv,
        @Timestamp Instant elementTs,
        @StateId("largeHistory") OrderedListState<byte[]> largeHistory,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState,
        @TimerId("gcTimer") Timer gcTimer,
        OutputReceiver<KV<Integer, Long>> out) {
      elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long backJitter = Long.remainderUnsigned(mix64(seq ^ 0x33339999L), jitterMs);
      Instant eventTs = elementTs.minus(Duration.millis(backJitter));

      boolean coldRead =
          Long.remainderUnsigned(mix64(seq ^ 0x88884444L), 100L) < (long) coldReadPercent;
      Instant start;
      Instant limit;
      if (coldRead) {
        start = eventTs.minus(Duration.millis(coldLookbackMs));
        limit = start.plus(Duration.millis(coldWindowWidthMs));
        coldReadCalls.inc();
      } else {
        start = eventTs.minus(Duration.millis(hotLookbackMs));
        limit = eventTs.plus(Duration.millis(1L));
        hotReadCalls.inc();
      }

      long t0 = System.nanoTime();
      Iterable<TimestampedValue<byte[]>> matches = largeHistory.readRange(start, limit);
      long matchedCount = 0L;
      long checksumXor = seq;
      Instant prevTs = null;
      for (TimestampedValue<byte[]> tv : matches) {
        Instant ts = tv.getTimestamp();
        if ((prevTs != null && ts.isBefore(prevTs))
            || ts.isBefore(start)
            || !ts.isBefore(limit)
            || !verifyPayload(tv.getValue())) {
          correctnessViolations.inc();
        }
        prevTs = ts;
        checksumXor ^= extractSeq(tv.getValue());
        matchedCount++;
      }
      readLatency.recordNanos(System.nanoTime() - t0);
      readRangeCalls.inc();
      entriesRead.inc(matchedCount);

      largeHistory.add(TimestampedValue.of(kv.getValue(), eventTs));
      addCalls.inc();

      Instant minTs = minTrackedTsState.read();
      if (minTs == null || eventTs.isBefore(minTs)) {
        minTrackedTsState.write(eventTs);
      }
      Instant maxTs = maxSeenEventTsState.read();
      if (maxTs == null || eventTs.isAfter(maxTs)) {
        maxSeenEventTsState.write(eventTs);
      }
      if (!Boolean.TRUE.equals(gcScheduledState.read())) {
        gcScheduledState.write(Boolean.TRUE);
        gcTimer.offset(Duration.millis(gcIntervalMs)).setRelative();
      }

      out.output(KV.of(kv.getKey(), matchedCount ^ checksumXor));
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("largeHistory") OrderedListState<byte[]> largeHistory,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      timerFirings.inc();
      Instant maxTs = maxSeenEventTsState.read();
      Instant minTs = minTrackedTsState.read();
      if (maxTs != null && minTs != null) {
        Instant cutoff = maxTs.minus(Duration.millis(retentionMs));
        if (minTs.isBefore(cutoff)) {
          largeHistory.clearRange(minTs, cutoff);
          clearRangeCalls.inc();
          minTrackedTsState.write(cutoff);
        }
      }
      gcScheduledState.clear();
    }
  }

  private static final class SinkMetricsDoFn extends DoFn<KV<Integer, Long>, Void> {
    private final Counter elementsEmitted = Metrics.counter(METRICS_NAMESPACE, "elements_emitted");

    @ProcessElement
    public void processElement(@Element KV<Integer, Long> ignored) {
      elementsEmitted.inc();
    }
  }
}
