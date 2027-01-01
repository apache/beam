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

import static com.google.common.base.Preconditions.checkArgument;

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
 * <p>Supports five realistic stateful streaming workloads:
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
 *       expired history (exercises cross-work-item multi-window caching).
 *   <li>{@code LARGE_STATE_EDGE_TRIM}: Accumulates multi-MB per-key state exceeding cache entry
 *       caps while serving hot-tail sliding reads and cold historical probes (validates bounded
 *       memory and direction-aware edge trimming).
 *   <li>{@code MULTI_RANGE_CACHE_GAP}: Accumulates >4 MB per-key state so left-edge trimming drops
 *       older history, warms a >64 KB disjoint historical island, then issues a wider enclosing
 *       {@code readRange} spanning both uncached gaps around the cached island (exercises real
 *       Windmill multi-range {@code TagSortedListFetchRequest.fetch_ranges}).
 * </ul>
 */
public class OrderedListStateBenchmark {
  private static final Logger LOG = LoggerFactory.getLogger(OrderedListStateBenchmark.class);
  public static final String METRICS_NAMESPACE = "ordered_list_benchmark";

  /** Workload pattern to benchmark. */
  public enum Workload {
    FIFO_EVENT_SORTING,
    SLIDING_WINDOW_JOIN,
    TEMPORAL_AS_OF_LOOKUP,
    LARGE_STATE_EDGE_TRIM,
    MULTI_RANGE_CACHE_GAP
  }

  /** Key space distribution. */
  public enum KeyDistribution {
    UNIFORM,
    SKEWED
  }

  /** Pipeline options for {@link OrderedListStateBenchmark}. */
  public interface Options extends PipelineOptions, StreamingOptions {
    @Description(
        "Workload mode: FIFO_EVENT_SORTING, SLIDING_WINDOW_JOIN, TEMPORAL_AS_OF_LOOKUP,"
            + " LARGE_STATE_EDGE_TRIM, or MULTI_RANGE_CACHE_GAP")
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

    @Description("Secondary historical lookback offset in milliseconds for historical workloads.")
    @Default.Long(60_000L)
    Long getFarLookbackMs();

    void setFarLookbackMs(Long farLookbackMs);

    @Description("Secondary historical window width in milliseconds.")
    @Default.Long(5_000L)
    Long getFarWindowWidthMs();

    void setFarWindowWidthMs(Long farWindowWidthMs);

    @Description(
        "Optional flanking gap width in milliseconds on each side of the cached island for"
            + " MULTI_RANGE_CACHE_GAP (<= 0 defaults to farWindowWidthMs / 2).")
    @Default.Long(0L)
    Long getGapMarginMs();

    void setGapMarginMs(Long gapMarginMs);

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
    int numKeys = options.getNumKeys();
    int payloadBytes = options.getPayloadBytes();
    long eventsPerSecond = options.getEventsPerSecond();
    checkArgument(numKeys >= 1, "numKeys must be >= 1, got %s", numKeys);
    checkArgument(payloadBytes >= 16, "payloadBytes must be >= 16, got %s", payloadBytes);
    checkArgument(eventsPerSecond >= 1L, "eventsPerSecond must be >= 1, got %s", eventsPerSecond);
    checkArgument(
        options.getJitterMs() >= 1L, "jitterMs must be >= 1, got %s", options.getJitterMs());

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
      case MULTI_RANGE_CACHE_GAP:
        results =
            keyedEvents.apply(
                "MultiRangeCacheGap",
                ParDo.of(
                    new MultiRangeCacheGapDoFn(
                        options.getJitterMs(),
                        options.getFarLookbackMs(),
                        options.getFarWindowWidthMs(),
                        options.getGapMarginMs(),
                        options.getRetentionMs(),
                        options.getGcIntervalMs())));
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

  // Uses reflection to extract DataflowPipelineJob#getJobId() without adding a compile-time
  // dependency from load-tests onto DataflowRunner.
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

  static byte[] encodePayload(int key, long seq, int payloadBytes) {
    byte[] buf = new byte[payloadBytes];
    long checksum =
        mix64(seq ^ (Integer.toUnsignedLong(key) * 0x517cc1b727220a95L) ^ 0x9e3779b97f4a7c15L);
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

  static boolean verifyPayload(int expectedKey, byte @Nullable [] payload) {
    if (payload == null || payload.length < 16) {
      return false;
    }
    ByteBuffer bb = ByteBuffer.wrap(payload);
    long seq = bb.getLong(0);
    long storedChecksum = bb.getLong(8);
    long expectedChecksum =
        mix64(
            seq
                ^ (Integer.toUnsignedLong(expectedKey) * 0x517cc1b727220a95L)
                ^ 0x9e3779b97f4a7c15L);
    if (storedChecksum != expectedChecksum) {
      return false;
    }
    if (payload.length > 16) {
      byte fill = (byte) (expectedChecksum & 0xff);
      int lastIdx = payload.length - 1;
      if (payload[16] != (byte) (fill ^ (16 * 31))
          || payload[lastIdx] != (byte) (fill ^ (lastIdx * 31))) {
        return false;
      }
    }
    return true;
  }

  static long extractSeq(byte[] payload) {
    return ByteBuffer.wrap(payload).getLong(0);
  }

  /** Summary returned by {@link #scanAndVerify}. */
  private static final class ScanResult {
    final long count;
    final long checksumXor;

    ScanResult(long count, long checksumXor) {
      this.count = count;
      this.checksumXor = checksumXor;
    }
  }

  /** Iterates an {@code OrderedListState} range verifying order, bounds, and payload checksums. */
  static ScanResult scanAndVerify(
      int expectedKey,
      Iterable<TimestampedValue<byte[]>> entries,
      @Nullable Instant expectedStart,
      Instant expectedLimit,
      Counter correctnessViolations) {
    long count = 0L;
    long checksumXor = 0L;
    @Nullable Instant prevTs = null;
    for (TimestampedValue<byte[]> tv : entries) {
      Instant ts = tv.getTimestamp();
      byte[] value = tv.getValue();
      if ((prevTs != null && ts.isBefore(prevTs))
          || (expectedStart != null && ts.isBefore(expectedStart))
          || !ts.isBefore(expectedLimit)
          || !verifyPayload(expectedKey, value)) {
        correctnessViolations.inc();
      }
      prevTs = ts;
      if (value != null && value.length >= 8) {
        checksumXor ^= extractSeq(value);
      }
      count++;
    }
    return new ScanResult(count, checksumXor);
  }

  private static void recordTimestampBoundsAndScheduleGc(
      Instant eventTs,
      long gcIntervalMs,
      ValueState<Instant> minTrackedTsState,
      ValueState<Instant> maxSeenEventTsState,
      ValueState<Boolean> gcScheduledState,
      Timer gcTimer) {
    @Nullable Instant minTs = minTrackedTsState.read();
    if (minTs == null || eventTs.isBefore(minTs)) {
      minTrackedTsState.write(eventTs);
    }
    @Nullable Instant maxTs = maxSeenEventTsState.read();
    if (maxTs == null || eventTs.isAfter(maxTs)) {
      maxSeenEventTsState.write(eventTs);
    }
    if (!Boolean.TRUE.equals(gcScheduledState.read())) {
      gcScheduledState.write(Boolean.TRUE);
      gcTimer.offset(Duration.millis(gcIntervalMs)).setRelative();
    }
  }

  private static void pruneExpiredHistory(
      long retentionMs,
      OrderedListState<byte[]> history,
      ValueState<Instant> minTrackedTsState,
      ValueState<Instant> maxSeenEventTsState,
      ValueState<Boolean> gcScheduledState,
      BenchmarkMetrics metrics) {
    metrics.timerFirings.inc();
    @Nullable Instant maxTs = maxSeenEventTsState.read();
    @Nullable Instant minTs = minTrackedTsState.read();
    if (maxTs != null && minTs != null) {
      Instant cutoff = maxTs.minus(Duration.millis(retentionMs));
      if (minTs.isBefore(cutoff)) {
        history.clearRange(minTs, cutoff);
        metrics.clearRangeCalls.inc();
        minTrackedTsState.write(cutoff);
      }
    }
    gcScheduledState.clear();
  }

  /** Shared Beam counters and bucketed latency metrics for all benchmark DoFns. */
  private static final class BenchmarkMetrics implements Serializable {
    private static final long serialVersionUID = 1L;

    final Counter elementsProcessed = Metrics.counter(METRICS_NAMESPACE, "elements_processed");
    final Counter addCalls = Metrics.counter(METRICS_NAMESPACE, "ordered_list_add_calls");
    final Counter readRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_read_range_calls");
    final Counter clearRangeCalls =
        Metrics.counter(METRICS_NAMESPACE, "ordered_list_clear_range_calls");
    final Counter entriesRead = Metrics.counter(METRICS_NAMESPACE, "ordered_list_entries_read");
    final Counter timerFirings = Metrics.counter(METRICS_NAMESPACE, "timer_firings");
    final Counter correctnessViolations =
        Metrics.counter(METRICS_NAMESPACE, "correctness_violations");
    final LatencyRecorder readLatency = new LatencyRecorder("ordered_list_read");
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
      out.output(KV.of(key, encodePayload(key, seq, payloadBytes)));
    }
  }

  /**
   * Workload 1: Buffers out-of-order events in {@link OrderedListState} and drains sorted prefixes
   * on periodic event-time timers.
   */
  static final class FifoEventSortingDoFn extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long drainIntervalMs;
    private final BenchmarkMetrics metrics = new BenchmarkMetrics();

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

    FifoEventSortingDoFn(long jitterMs, long drainIntervalMs) {
      checkArgument(jitterMs >= 1L, "jitterMs must be >= 1, got %s", jitterMs);
      checkArgument(
          drainIntervalMs >= 10L, "drainIntervalMs must be >= 10, got %s", drainIntervalMs);
      this.jitterMs = jitterMs;
      this.drainIntervalMs = drainIntervalMs;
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
      metrics.elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long offsetMs = Long.remainderUnsigned(mix64(seq ^ 0x12345678L), jitterMs);
      Instant eventTs = elementTs.plus(Duration.millis(offsetMs));

      orderedBuffer.add(TimestampedValue.of(kv.getValue(), eventTs));
      metrics.addCalls.inc();

      @Nullable Instant minTs = minTrackedTsState.read();
      if (minTs == null || eventTs.isBefore(minTs)) {
        minTrackedTsState.write(eventTs);
      }
      @Nullable Instant maxTs = maxBufferedTsState.read();
      if (maxTs == null || eventTs.isAfter(maxTs)) {
        maxBufferedTsState.write(eventTs);
      }

      if (nextDrainTsState.read() == null) {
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
      metrics.timerFirings.inc();
      long t0 = System.nanoTime();
      ScanResult scanned =
          scanAndVerify(
              key,
              orderedBuffer.readRange(BoundedWindow.TIMESTAMP_MIN_VALUE, fireTs),
              null,
              fireTs,
              metrics.correctnessViolations);
      metrics.readLatency.recordNanos(System.nanoTime() - t0);
      metrics.readRangeCalls.inc();
      metrics.entriesRead.inc(scanned.count);

      @Nullable Instant minTs = minTrackedTsState.read();
      if (minTs != null && minTs.isBefore(fireTs)) {
        orderedBuffer.clearRange(minTs, fireTs);
        metrics.clearRangeCalls.inc();
      }

      if (scanned.count > 0L) {
        out.output(KV.of(key, scanned.count ^ scanned.checksumXor));
      }

      @Nullable Instant maxTs = maxBufferedTsState.read();
      if (maxTs != null && !maxTs.isBefore(fireTs)) {
        minTrackedTsState.write(fireTs);
        Instant nextFire = fireTs.plus(Duration.millis(drainIntervalMs));
        nextDrainTsState.write(nextFire);
        drainTimer.set(nextFire);
      } else {
        // Buffer is now empty; clear tracked bounds so idle gaps do not widen future clearRange
        // calls and late elements do not chain spurious timers.
        minTrackedTsState.clear();
        maxBufferedTsState.clear();
        nextDrainTsState.clear();
      }
    }
  }

  /**
   * Workload 2: Overlapping sliding-window lookback {@code readRange} + {@code add} on every
   * incoming event, with periodic processing-time GC pruning.
   */
  static final class SlidingWindowJoinDoFn extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long lookbackMs;
    private final long retentionMs;
    private final long gcIntervalMs;
    private final BenchmarkMetrics metrics = new BenchmarkMetrics();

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

    SlidingWindowJoinDoFn(long jitterMs, long lookbackMs, long retentionMs, long gcIntervalMs) {
      checkArgument(jitterMs >= 1L, "jitterMs must be >= 1, got %s", jitterMs);
      checkArgument(lookbackMs >= 1L, "lookbackMs must be >= 1, got %s", lookbackMs);
      checkArgument(
          retentionMs >= lookbackMs,
          "retentionMs (%s) must be >= lookbackMs (%s)",
          retentionMs,
          lookbackMs);
      checkArgument(gcIntervalMs >= 10L, "gcIntervalMs must be >= 10, got %s", gcIntervalMs);
      this.jitterMs = jitterMs;
      this.lookbackMs = lookbackMs;
      this.retentionMs = retentionMs;
      this.gcIntervalMs = gcIntervalMs;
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
      metrics.elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long backJitter = Long.remainderUnsigned(mix64(seq ^ 0xabcdef01L), jitterMs);
      Instant eventTs = elementTs.minus(Duration.millis(backJitter));

      Instant rangeStart = eventTs.minus(Duration.millis(lookbackMs));
      Instant rangeLimit = eventTs.plus(Duration.millis(1L));

      long t0 = System.nanoTime();
      ScanResult scanned =
          scanAndVerify(
              kv.getKey(),
              history.readRange(rangeStart, rangeLimit),
              rangeStart,
              rangeLimit,
              metrics.correctnessViolations);
      metrics.readLatency.recordNanos(System.nanoTime() - t0);
      metrics.readRangeCalls.inc();
      metrics.entriesRead.inc(scanned.count);

      history.add(TimestampedValue.of(kv.getValue(), eventTs));
      metrics.addCalls.inc();
      recordTimestampBoundsAndScheduleGc(
          eventTs, gcIntervalMs, minTrackedTsState, maxSeenEventTsState, gcScheduledState, gcTimer);

      out.output(KV.of(kv.getKey(), scanned.count ^ seq ^ scanned.checksumXor));
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      pruneExpiredHistory(
          retentionMs, history, minTrackedTsState, maxSeenEventTsState, gcScheduledState, metrics);
    }
  }

  /**
   * Workload 3: Prefetches and reads two disjoint historical windows per event ({@code
   * readRangeLater} + {@code readRange}) to exercise cross-work-item multi-window caching.
   */
  static final class TemporalAsOfLookupDoFn extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long nearLookbackMs;
    private final long farLookbackMs;
    private final long farWindowWidthMs;
    private final long retentionMs;
    private final long gcIntervalMs;
    private final BenchmarkMetrics metrics = new BenchmarkMetrics();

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

    TemporalAsOfLookupDoFn(
        long jitterMs,
        long nearLookbackMs,
        long farLookbackMs,
        long farWindowWidthMs,
        long retentionMs,
        long gcIntervalMs) {
      checkArgument(jitterMs >= 1L, "jitterMs must be >= 1, got %s", jitterMs);
      checkArgument(nearLookbackMs >= 1L, "lookbackMs must be >= 1, got %s", nearLookbackMs);
      checkArgument(
          farLookbackMs > nearLookbackMs,
          "farLookbackMs (%s) must be > lookbackMs (%s)",
          farLookbackMs,
          nearLookbackMs);
      checkArgument(
          farWindowWidthMs >= 1L, "farWindowWidthMs must be >= 1, got %s", farWindowWidthMs);
      checkArgument(
          retentionMs >= farLookbackMs,
          "retentionMs (%s) must be >= farLookbackMs (%s)",
          retentionMs,
          farLookbackMs);
      checkArgument(gcIntervalMs >= 10L, "gcIntervalMs must be >= 10, got %s", gcIntervalMs);
      this.jitterMs = jitterMs;
      this.nearLookbackMs = nearLookbackMs;
      this.farLookbackMs = farLookbackMs;
      this.farWindowWidthMs = farWindowWidthMs;
      this.retentionMs = retentionMs;
      this.gcIntervalMs = gcIntervalMs;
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
      metrics.elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long backJitter = Long.remainderUnsigned(mix64(seq ^ 0x77771111L), jitterMs);
      Instant eventTs = elementTs.minus(Duration.millis(backJitter));

      Instant farStart = eventTs.minus(Duration.millis(farLookbackMs));
      Instant farLimit = farStart.plus(Duration.millis(farWindowWidthMs));
      Instant nearStart = eventTs.minus(Duration.millis(nearLookbackMs));
      Instant nearLimit = eventTs.plus(Duration.millis(1L));

      history.readRangeLater(farStart, farLimit);
      history.readRangeLater(nearStart, nearLimit);

      long t0 = System.nanoTime();
      ScanResult farScan =
          scanAndVerify(
              kv.getKey(),
              history.readRange(farStart, farLimit),
              farStart,
              farLimit,
              metrics.correctnessViolations);
      long t1 = System.nanoTime();
      ScanResult nearScan =
          scanAndVerify(
              kv.getKey(),
              history.readRange(nearStart, nearLimit),
              nearStart,
              nearLimit,
              metrics.correctnessViolations);
      long t2 = System.nanoTime();

      metrics.readLatency.recordNanos(t1 - t0);
      metrics.readLatency.recordNanos(t2 - t1);
      metrics.readRangeCalls.inc(2L);
      metrics.entriesRead.inc(farScan.count + nearScan.count);

      history.add(TimestampedValue.of(kv.getValue(), eventTs));
      metrics.addCalls.inc();
      recordTimestampBoundsAndScheduleGc(
          eventTs, gcIntervalMs, minTrackedTsState, maxSeenEventTsState, gcScheduledState, gcTimer);

      out.output(
          KV.of(
              kv.getKey(),
              (farScan.count + nearScan.count) ^ seq ^ farScan.checksumXor ^ nearScan.checksumXor));
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      pruneExpiredHistory(
          retentionMs, history, minTrackedTsState, maxSeenEventTsState, gcScheduledState, metrics);
    }
  }

  /**
   * Workload 4: Accumulates large per-key state (>4 MB) exceeding cache entry caps while serving
   * hot-tail reads and occasional cold historical probes, stressing direction-aware edge trimming
   * and bounded memory behavior.
   */
  static final class LargeStateEdgeTrimDoFn extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long hotLookbackMs;
    private final long coldLookbackMs;
    private final long coldWindowWidthMs;
    private final long retentionMs;
    private final long gcIntervalMs;
    private final int coldReadPercent;
    private final BenchmarkMetrics metrics = new BenchmarkMetrics();
    private final Counter hotReadCalls = Metrics.counter(METRICS_NAMESPACE, "hot_tail_read_calls");
    private final Counter coldReadCalls =
        Metrics.counter(METRICS_NAMESPACE, "cold_history_read_calls");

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

    LargeStateEdgeTrimDoFn(
        long jitterMs,
        long hotLookbackMs,
        long coldLookbackMs,
        long coldWindowWidthMs,
        long retentionMs,
        long gcIntervalMs,
        int coldReadPercent) {
      checkArgument(jitterMs >= 1L, "jitterMs must be >= 1, got %s", jitterMs);
      checkArgument(hotLookbackMs >= 1L, "lookbackMs must be >= 1, got %s", hotLookbackMs);
      checkArgument(
          coldLookbackMs > hotLookbackMs,
          "farLookbackMs (%s) must be > lookbackMs (%s)",
          coldLookbackMs,
          hotLookbackMs);
      checkArgument(
          coldWindowWidthMs >= 1L, "farWindowWidthMs must be >= 1, got %s", coldWindowWidthMs);
      checkArgument(
          retentionMs >= coldLookbackMs,
          "retentionMs (%s) must be >= farLookbackMs (%s)",
          retentionMs,
          coldLookbackMs);
      checkArgument(gcIntervalMs >= 10L, "gcIntervalMs must be >= 10, got %s", gcIntervalMs);
      checkArgument(
          coldReadPercent >= 0 && coldReadPercent <= 100,
          "coldReadPercent must be in [0, 100], got %s",
          coldReadPercent);
      this.jitterMs = jitterMs;
      this.hotLookbackMs = hotLookbackMs;
      this.coldLookbackMs = coldLookbackMs;
      this.coldWindowWidthMs = coldWindowWidthMs;
      this.retentionMs = retentionMs;
      this.gcIntervalMs = gcIntervalMs;
      this.coldReadPercent = coldReadPercent;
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
      metrics.elementsProcessed.inc();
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
      ScanResult scanned =
          scanAndVerify(
              kv.getKey(),
              largeHistory.readRange(start, limit),
              start,
              limit,
              metrics.correctnessViolations);
      metrics.readLatency.recordNanos(System.nanoTime() - t0);
      metrics.readRangeCalls.inc();
      metrics.entriesRead.inc(scanned.count);

      largeHistory.add(TimestampedValue.of(kv.getValue(), eventTs));
      metrics.addCalls.inc();
      recordTimestampBoundsAndScheduleGc(
          eventTs, gcIntervalMs, minTrackedTsState, maxSeenEventTsState, gcScheduledState, gcTimer);

      out.output(KV.of(kv.getKey(), scanned.count ^ seq ^ scanned.checksumXor));
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("largeHistory") OrderedListState<byte[]> largeHistory,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      pruneExpiredHistory(
          retentionMs,
          largeHistory,
          minTrackedTsState,
          maxSeenEventTsState,
          gcScheduledState,
          metrics);
    }
  }

  /**
   * Workload 5: Exercises live multi-range {@code TagSortedListFetchRequest.fetch_ranges} (>1
   * range) on Dataflow Streaming Engine by accumulating >4 MB per key (so left-edge trimming drops
   * older history), populating a >64 KB cached middle island via a cold subrange read, and then
   * issuing a wider enclosing {@code readRange} spanning both uncached gaps around that island.
   */
  static final class MultiRangeCacheGapDoFn extends DoFn<KV<Integer, byte[]>, KV<Integer, Long>> {
    private final long jitterMs;
    private final long islandLookbackMs;
    private final long islandWidthMs;
    private final long gapMarginMs;
    private final long retentionMs;
    private final long gcIntervalMs;
    private final BenchmarkMetrics metrics = new BenchmarkMetrics();
    private final Counter wideMultiRangeReads =
        Metrics.counter(METRICS_NAMESPACE, "wide_multi_range_reads");
    private final Counter leftGapEntries =
        Metrics.counter(METRICS_NAMESPACE, "multi_range_left_gap_entries");
    private final Counter rightGapEntries =
        Metrics.counter(METRICS_NAMESPACE, "multi_range_right_gap_entries");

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

    @StateId("probeSlot")
    private final StateSpec<ValueState<Integer>> probeSlotSpec = StateSpecs.value(VarIntCoder.of());

    @TimerId("gcTimer")
    private final TimerSpec gcTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    MultiRangeCacheGapDoFn(
        long jitterMs,
        long islandLookbackMs,
        long islandWidthMs,
        long retentionMs,
        long gcIntervalMs) {
      this(jitterMs, islandLookbackMs, islandWidthMs, 0L, retentionMs, gcIntervalMs);
    }

    MultiRangeCacheGapDoFn(
        long jitterMs,
        long islandLookbackMs,
        long islandWidthMs,
        long gapMarginMs,
        long retentionMs,
        long gcIntervalMs) {
      checkArgument(jitterMs >= 1L, "jitterMs must be >= 1, got %s", jitterMs);
      checkArgument(islandWidthMs >= 1L, "farWindowWidthMs must be >= 1, got %s", islandWidthMs);
      long resolvedMarginMs = gapMarginMs > 0L ? gapMarginMs : Math.max(1L, islandWidthMs / 2L);
      checkArgument(
          islandLookbackMs > islandWidthMs,
          "farLookbackMs (%s) must be > farWindowWidthMs (%s)",
          islandLookbackMs,
          islandWidthMs);
      checkArgument(
          retentionMs >= islandLookbackMs + resolvedMarginMs,
          "retentionMs (%s) must be >= farLookbackMs + gapMarginMs (%s)",
          retentionMs,
          islandLookbackMs + resolvedMarginMs);
      checkArgument(gcIntervalMs >= 10L, "gcIntervalMs must be >= 10, got %s", gcIntervalMs);
      this.jitterMs = jitterMs;
      this.islandLookbackMs = islandLookbackMs;
      this.islandWidthMs = islandWidthMs;
      this.gapMarginMs = resolvedMarginMs;
      this.retentionMs = retentionMs;
      this.gcIntervalMs = gcIntervalMs;
    }

    @ProcessElement
    public void processElement(
        @Element KV<Integer, byte[]> kv,
        @Timestamp Instant elementTs,
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState,
        @StateId("probeSlot") ValueState<Integer> probeSlotState,
        @TimerId("gcTimer") Timer gcTimer,
        OutputReceiver<KV<Integer, Long>> out) {
      metrics.elementsProcessed.inc();
      long seq = extractSeq(kv.getValue());
      long backJitter = Long.remainderUnsigned(mix64(seq ^ 0x5555AAAAAL), jitterMs);
      Instant eventTs = elementTs.minus(Duration.millis(backJitter));

      // Periodically rotate across 3 disjoint historical lookback slots (L, 2L/3, L/3) whose
      // combined footprint exceeds the 4 MB per-key cache cap, so each probe starts cold:
      // (1) warm a >64 KB cached historical middle island [t - slotLookback, t - slotLookback + W),
      // (2) immediately issue an enclosing read [islandStart - W/2, islandLimit + W/2) creating
      // two flanking uncached gaps around the cached island — guaranteeing a 2-range Windmill RPC.
      long phase = Long.remainderUnsigned(mix64(seq ^ 0x99991111L), 20L);
      long matchedCount = 0L;
      long checksumXor = seq;
      if (phase == 0L) {
        Integer prevSlot = probeSlotState.read();
        int slot = prevSlot != null ? prevSlot : 0;
        probeSlotState.write((slot + 1) % 3);
        long slotLookbackMs = Math.max(islandWidthMs + 1L, (islandLookbackMs * (3L - slot)) / 3L);

        Instant islandStart = eventTs.minus(Duration.millis(slotLookbackMs));
        Instant islandLimit = islandStart.plus(Duration.millis(islandWidthMs));
        Instant wideStart = islandStart.minus(Duration.millis(gapMarginMs));
        Instant wideLimit = islandLimit.plus(Duration.millis(gapMarginMs));

        long t0 = System.nanoTime();
        ScanResult islandScan =
            scanAndVerify(
                kv.getKey(),
                history.readRange(islandStart, islandLimit),
                islandStart,
                islandLimit,
                metrics.correctnessViolations);
        long t1 = System.nanoTime();
        Iterable<TimestampedValue<byte[]>> wideEntries = history.readRange(wideStart, wideLimit);
        long leftGapCount = 0L;
        long rightGapCount = 0L;
        long middleCount = 0L;
        long middleChecksumXor = 0L;
        long wideCount = 0L;
        long wideChecksumXor = 0L;
        @Nullable Instant prevTs = null;
        for (TimestampedValue<byte[]> tv : wideEntries) {
          Instant ts = tv.getTimestamp();
          byte[] value = tv.getValue();
          if ((prevTs != null && ts.isBefore(prevTs))
              || ts.isBefore(wideStart)
              || !ts.isBefore(wideLimit)
              || !verifyPayload(kv.getKey(), value)) {
            metrics.correctnessViolations.inc();
          }
          prevTs = ts;
          long entrySeq = (value != null && value.length >= 8) ? extractSeq(value) : 0L;
          wideChecksumXor ^= entrySeq;
          if (ts.isBefore(islandStart)) {
            leftGapCount++;
          } else if (!ts.isBefore(islandLimit)) {
            rightGapCount++;
          } else {
            middleCount++;
            middleChecksumXor ^= entrySeq;
          }
          wideCount++;
        }
        long t2 = System.nanoTime();
        if (middleCount != islandScan.count || middleChecksumXor != islandScan.checksumXor) {
          metrics.correctnessViolations.inc();
        }

        metrics.readLatency.recordNanos(t1 - t0);
        metrics.readLatency.recordNanos(t2 - t1);
        metrics.readRangeCalls.inc(2L);
        wideMultiRangeReads.inc();
        leftGapEntries.inc(leftGapCount);
        rightGapEntries.inc(rightGapCount);
        metrics.entriesRead.inc(islandScan.count + wideCount);
        matchedCount = islandScan.count + wideCount;
        checksumXor ^= islandScan.checksumXor ^ wideChecksumXor;
      }

      history.add(TimestampedValue.of(kv.getValue(), eventTs));
      metrics.addCalls.inc();
      recordTimestampBoundsAndScheduleGc(
          eventTs, gcIntervalMs, minTrackedTsState, maxSeenEventTsState, gcScheduledState, gcTimer);

      out.output(KV.of(kv.getKey(), matchedCount ^ checksumXor));
    }

    @OnTimer("gcTimer")
    public void onGcTimer(
        @StateId("history") OrderedListState<byte[]> history,
        @StateId("minTrackedTs") ValueState<Instant> minTrackedTsState,
        @StateId("maxSeenEventTs") ValueState<Instant> maxSeenEventTsState,
        @StateId("gcScheduled") ValueState<Boolean> gcScheduledState) {
      pruneExpiredHistory(
          retentionMs, history, minTrackedTsState, maxSeenEventTsState, gcScheduledState, metrics);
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
