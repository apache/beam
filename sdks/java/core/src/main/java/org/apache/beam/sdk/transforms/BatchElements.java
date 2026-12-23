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

import static java.util.Collections.singleton;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.joda.time.Duration;

/**
 * A {@link PTransform} that batches elements for amortized processing.
 *
 * <p>This transform is designed to precede operations whose processing cost is of the form:
 *
 * <pre>
 *   time = fixed_cost + num_elements * per_element_cost
 * </pre>
 *
 * <p>When the per-element cost is significantly smaller than the fixed cost, batching multiple
 * elements together can amortize that fixed cost and improve overall throughput.
 *
 * <p>The transform consumes a {@code PCollection<T>} and produces a {@code PCollection<List<T>>},
 * where each output element is a batch of input elements.
 *
 * <p>This transform dynamically determines an optimal batch size between the configured minimum and
 * maximum values by profiling the execution time of downstream (fused) operations. To enforce a
 * fixed batch size, set {@code minBatchSize == maxBatchSize}.
 *
 * <p>Elements are batched per window. Each emitted batch belongs to the same window as its elements
 * and is assigned a timestamp at the end of that window.
 *
 * <h3>Example</h3>
 *
 * <pre>{@code
 * // With default configuration
 * pipeline
 *     .apply("Create", Create.of(range(200)))
 *     .apply("Batch", BatchElements.withDefaults())
 *     .apply(...);
 *
 * // With custom configuration
 * BatchElements.BatchConfig config =
 *     BatchElements.BatchConfig.builder()
 *         .withMinBatchSize(1)
 *         .withMaxBatchSize(15)
 *         .withTargetBatchDurationSecs(10.0)
 *         .withTargetBatchOverhead(0.05)
 *         .withVariance(0.0)
 *         .build();
 *
 * pipeline
 *     .apply("Create", Create.of(range(200)))
 *     .apply("Batch", BatchElements.withConfig(config))
 *     .apply(
 *         "Sizes",
 *         MapElements.via(
 *             new SimpleFunction<List<Integer>, Integer>() {
 *               @Override
 *               public Integer apply(List<Integer> input) {
 *                 return input.size();
 *               }
 *             }));
 * }</pre>
 *
 * <h3>Batching Modes</h3>
 *
 * <p>Depending on whether {@link #withElementSizeFn(SerializableFunction)} and {@link
 * #withMaxBatchWeight(long)} are configured, {@link BatchElements} operates in one of three modes:
 *
 * <pre>{@code
 * // Mode 1: Count-based (default)
 * // Every element has size 1; the adaptive target batch size is measured in element count.
 * BatchElements.<String>withDefaults();
 *
 * // Mode 2: Custom sizing
 * // Each element contributes elementSizeFn(element); the adaptive target batch size
 * // (between minBatchSize and maxBatchSize) is measured in custom element size units.
 * BatchElements.<String>withDefaults()
 *     .withElementSizeFn(String::length);
 *
 * // Mode 3: Count + weight constraints
 * // Adaptive element COUNT (between minBatchSize and maxBatchSize) + hard maximum TOTAL WEIGHT
 * // (sum of elementSizeFn(element) <= maxBatchWeight).
 * BatchElements.<String>withDefaults()
 *     .withElementSizeFn(String::length)
 *     .withMaxBatchWeight(1024);
 * }</pre>
 *
 * @param <T> the type of input elements
 */
public class BatchElements<T> extends PTransform<PCollection<T>, PCollection<List<T>>> {

  private final BatchConfig config;
  private final @Nullable SerializableFunction<T, Integer> elementSizeFn;
  private final @Nullable Long maxBatchWeight;
  private final @Nullable Duration maxBatchDuration;

  private BatchElements(
      BatchConfig config,
      @Nullable SerializableFunction<T, Integer> elementSizeFn,
      @Nullable Long maxBatchWeight,
      @Nullable Duration maxBatchDuration) {
    this.config = config;
    this.elementSizeFn = elementSizeFn;
    this.maxBatchWeight = maxBatchWeight;
    this.maxBatchDuration = maxBatchDuration;
  }

  /** Batch Elements with default configuration. */
  public static <T> BatchElements<T> withDefaults() {
    return withConfig(BatchConfig.defaults());
  }

  /**
   * Batch Elements with the given configuration.
   *
   * @param config configuration controlling batch sizing and adaptation
   * @throws IllegalArgumentException if {@code config} is {@code null}
   */
  public static <T> BatchElements<T> withConfig(BatchConfig config) {
    if (config == null) {
      throw new IllegalArgumentException("config must not be null");
    }
    return new BatchElements<>(config, null, null, null);
  }

  /**
   * Sets a function for measuring how much each element contributes to a batch.
   *
   * <p>Use this when elements have different sizes (e.g., bytes, string length, or token count) and
   * batching by element count alone is insufficient.
   *
   * <p>By default, the measured size determines when a batch reaches its adaptive target. When used
   * with {@link #withMaxBatchWeight(long)}, the adaptive target is based on element count, and the
   * measured size is used to enforce the maximum batch weight.
   *
   * @param elementSizeFn function for measuring an element's size (must return a non-negative
   *     integer)
   * @throws IllegalArgumentException if {@code elementSizeFn} is {@code null}
   * @see #withMaxBatchWeight(long)
   */
  public BatchElements<T> withElementSizeFn(SerializableFunction<T, Integer> elementSizeFn) {
    if (elementSizeFn == null) {
      throw new IllegalArgumentException("elementSizeFn must not be null");
    }
    return new BatchElements<>(config, elementSizeFn, maxBatchWeight, maxBatchDuration);
  }

  static <T> int measureElementSize(
      @Nullable SerializableFunction<T, Integer> elementSizeFn, T element) {
    if (elementSizeFn == null) {
      return 1;
    }
    @Nullable Integer size = elementSizeFn.apply(element);
    if (size == null || size < 0) {
      throw new IllegalArgumentException(
          "elementSizeFn must return a non-negative integer, got " + size);
    }
    return size;
  }

  /**
   * Sets a maximum total element size per batch, regardless of the adaptive batch size.
   *
   * <p>Requires {@link #withElementSizeFn(SerializableFunction)}. A batch is emitted when adding
   * another element would exceed either the adaptive element-count target or this size limit. An
   * element exceeding the limit is emitted in its own batch.
   *
   * @param maxBatchWeight maximum total element size per batch (must be {@code >= 1})
   * @throws IllegalArgumentException if {@code maxBatchWeight < 1}
   * @see #withElementSizeFn(SerializableFunction)
   */
  public BatchElements<T> withMaxBatchWeight(long maxBatchWeight) {
    if (maxBatchWeight < 1) {
      throw new IllegalArgumentException("maxBatchWeight must be >= 1, got " + maxBatchWeight);
    }
    return new BatchElements<>(config, elementSizeFn, maxBatchWeight, maxBatchDuration);
  }

  /**
   * Sets the maximum duration to buffer an incomplete batch before emitting, enabling cross-bundle
   * stateful batching.
   */
  public BatchElements<T> withMaxBatchDuration(Duration maxBatchDuration) {
    if (maxBatchDuration == null) {
      throw new IllegalArgumentException("maxBatchDuration must not be null");
    }
    if (maxBatchDuration.isShorterThan(Duration.ZERO)) {
      throw new IllegalArgumentException(
          "maxBatchDuration must be non-negative, got " + maxBatchDuration);
    }
    return new BatchElements<>(config, elementSizeFn, maxBatchWeight, maxBatchDuration);
  }

  /**
   * Configuration for {@link BatchElements}.
   *
   * <p>Controls how batch sizes are selected and adapted over time.
   */
  public static final class BatchConfig implements Serializable {
    final int minBatchSize;
    final int maxBatchSize;
    final double targetBatchOverhead;
    final double targetBatchDurationSecs;
    final double targetBatchDurationSecsWithFixedCost;
    final double variance;

    private BatchConfig(Builder builder) {
      this.minBatchSize = builder.minBatchSize;
      this.maxBatchSize = builder.maxBatchSize;
      this.targetBatchOverhead = builder.targetBatchOverhead;
      this.targetBatchDurationSecs = builder.targetBatchDurationSecs;
      this.targetBatchDurationSecsWithFixedCost = builder.targetBatchDurationSecsWithFixedCost;
      this.variance = builder.variance;
    }

    static BatchConfig defaults() {
      return BatchConfig.builder()
          .withMinBatchSize(1)
          .withMaxBatchSize(10000)
          .withTargetBatchOverhead(0.05)
          .withTargetBatchDurationSecs(10.0)
          .withVariance(0.25)
          .build();
    }

    /**
     * Builder for {@link BatchConfig}.
     *
     * <p>Allows configuring batching constraints and tuning parameters.
     */
    public static Builder builder() {
      return new Builder();
    }

    public static final class Builder {
      private int minBatchSize = 1;
      private int maxBatchSize = 10_000;
      private double targetBatchOverhead = 0.05;
      private double targetBatchDurationSecs = 10.0;
      private double targetBatchDurationSecsWithFixedCost = -1; // -1 = unset
      private double variance = 0.25;

      private Builder() {}

      /**
       * Sets the minimum batch size.
       *
       * @param minBatchSize minimum number of elements per batch
       */
      public Builder withMinBatchSize(int minBatchSize) {
        this.minBatchSize = minBatchSize;
        return this;
      }

      /**
       * Sets the maximum batch size.
       *
       * @param maxBatchSize maximum number of elements per batch
       */
      public Builder withMaxBatchSize(int maxBatchSize) {
        this.maxBatchSize = maxBatchSize;
        return this;
      }

      /**
       * Sets the target batch overhead ratio.
       *
       * <p>This represents the desired ratio:
       *
       * <p>fixed_cost / total_time
       *
       * <p>Lower values favor larger batches (higher throughput, higher latency).
       *
       * @param targetBatchOverhead value in (0, 1]
       */
      public Builder withTargetBatchOverhead(double targetBatchOverhead) {
        this.targetBatchOverhead = targetBatchOverhead;
        return this;
      }

      /**
       * Sets the target batch duration excluding fixed cost.
       *
       * <p>This controls the desired time spent processing elements in a batch, ignoring fixed
       * overhead.
       *
       * @param targetBatchDurationSecs target duration in seconds
       */
      public Builder withTargetBatchDurationSecs(double targetBatchDurationSecs) {
        this.targetBatchDurationSecs = targetBatchDurationSecs;
        return this;
      }

      /**
       * Sets the target batch duration including fixed cost.
       *
       * <p>If set, this provides a stricter upper bound on total batch processing time.
       *
       * @param value target duration in seconds
       */
      public Builder withTargetBatchDurationSecsWithFixedCost(double value) {
        this.targetBatchDurationSecsWithFixedCost = value;
        return this;
      }

      /**
       * Sets the allowed variance when selecting batch sizes.
       *
       * <p>This introduces controlled randomness to avoid converging to a single batch size and
       * improves robustness of estimation.
       *
       * @param variance relative deviation (e.g., 0.25 for ±25%)
       */
      public Builder withVariance(double variance) {
        this.variance = variance;
        return this;
      }

      public BatchConfig build() {
        validate();
        return new BatchConfig(this);
      }

      private void validate() {
        if (minBatchSize > maxBatchSize) {
          throw new IllegalArgumentException(
              String.format(
                  "Minimum (%d) must not be greater than maximum (%d)",
                  minBatchSize, maxBatchSize));
        }
        if (!(targetBatchOverhead > 0 && targetBatchOverhead <= 1)) {
          throw new IllegalArgumentException(
              String.format(
                  "targetBatchOverhead (%f) must be between 0 and 1", targetBatchOverhead));
        }
        if (targetBatchDurationSecs <= 0) {
          throw new IllegalArgumentException(
              String.format(
                  "targetBatchDurationSecs (%f) must be positive", targetBatchDurationSecs));
        }
        if (targetBatchDurationSecsWithFixedCost != -1
            && targetBatchDurationSecsWithFixedCost <= 0) {
          throw new IllegalArgumentException(
              String.format(
                  "targetBatchDurationSecsWithFixedCost (%f) must be positive",
                  targetBatchDurationSecsWithFixedCost));
        }
      }
    }
  }

  static class BatchSizeEstimator implements Serializable {
    private List<long[]> data = new ArrayList<>();
    private final BatchConfig config;
    private @Nullable Integer replayLastBatchSize = null; // null = no replay pending
    private final Map<Integer, Integer>
        batchSizeNumSeen; // tracks how many times each batch size seen
    private boolean ignoreNextTiming = false;
    private final Random random;

    private static final int MAX_DATA_POINTS = 100;
    private static final int MAX_GROWTH_FACTOR = 2;
    private static final int WARMUP_BATCH_COUNT = 1;

    public BatchSizeEstimator(BatchConfig config) {
      this.config = config;
      this.data = new ArrayList<>();
      this.random = new Random();
      this.batchSizeNumSeen = new HashMap<>();
    }

    public class Stopwatch implements AutoCloseable {
      private final long startTime;
      private final int batchSize;

      public Stopwatch(int batchSize) {
        this.batchSize = batchSize;
        this.startTime = System.currentTimeMillis();
      }

      @Override
      public void close() {
        long elapsed = System.currentTimeMillis() - startTime;
        if (ignoreNextTiming) {
          ignoreNextTiming = false;
          if (batchSize > 0) {
            replayLastBatchSize =
                Math.max(config.minBatchSize, Math.min(batchSize, config.maxBatchSize));
          }
        } else {
          data.add(new long[] {batchSize, elapsed});
          if (data.size() >= MAX_DATA_POINTS) {
            thinData();
          }
        }
      }
    }

    public Stopwatch recordTime(int batchSize) {
      return new Stopwatch(batchSize);
    }

    private void thinData() {
      data.remove(random.nextInt(data.size() / 4));
      data.remove(random.nextInt(data.size() / 2));
    }

    public void ignoreNextTiming() {
      this.ignoreNextTiming = true;
    }

    private double[] linearRegression(double[] xs, double[] ys) {
      int n = xs.length;
      double xbar = 0, ybar = 0;
      for (int i = 0; i < n; i++) {
        xbar += xs[i];
        ybar += ys[i];
      }
      xbar /= n;
      ybar /= n;

      if (xbar == 0) {
        return new double[] {ybar, 0}; // a=ybar, b=0
      }

      // all batch sizes identical, can't separate fixed vs per-element cost
      boolean allSame = true;
      for (double x : xs) {
        if (x != xs[0]) {
          allSame = false;
          break;
        }
      }
      if (allSame) {
        return new double[] {0, ybar / xbar}; // a=0, b=avg time per element
      }

      // fit the line
      double num = 0, den = 0;
      for (int i = 0; i < n; i++) {
        num += (xs[i] - xbar) * (ys[i] - ybar);
        den += (xs[i] - xbar) * (xs[i] - xbar);
      }
      double b = num / den;
      double a = ybar - b * xbar;
      return new double[] {a, b};
    }

    private int calculateNextBatchSize() {

      // cold start
      if (config.minBatchSize == config.maxBatchSize) {
        return config.minBatchSize;
      } else if (data.size() < 1) {
        return config.minBatchSize;
      } else if (data.size() < 2) {
        // variety of regression
        return (int)
            Math.max(
                Math.min(config.maxBatchSize, config.minBatchSize * MAX_GROWTH_FACTOR),
                config.minBatchSize + 1);
      }

      // trim top 20% outliers
      List<long[]> sorted = new ArrayList<>(data);
      sorted.sort((p1, p2) -> Long.compare(p1[0], p2[0])); // sort by batch size
      int trimSize = Math.max(20, sorted.size() * 4 / 5);
      List<long[]> trimmed = sorted.subList(0, Math.min(trimSize, sorted.size()));

      // find a and b (fixed cost and per element cost)
      double[] xs = new double[trimmed.size()];
      double[] ys = new double[trimmed.size()];
      for (int i = 0; i < trimmed.size(); i++) {
        xs[i] = trimmed.get(i)[0]; // batch size
        ys[i] = trimmed.get(i)[1]; // elapsed ms
      }
      double[] ab = linearRegression(xs, ys);
      double a = Math.max(ab[0], 1e-10); // floor at tiny value
      double b = Math.max(ab[1], 1e-20);

      // solve for target batch size
      long lastBatchSize = data.get(data.size() - 1)[0];
      int cap = (int) Math.min(lastBatchSize * MAX_GROWTH_FACTOR, config.maxBatchSize);

      double target = config.maxBatchSize;

      // convert to mills
      double targetDurationMs = config.targetBatchDurationSecs * 1000.0;
      double targetDurationWithFixedMs = config.targetBatchDurationSecsWithFixedCost * 1000.0;

      // 1: a + b*x = targetDurationIncludingFixedCost
      if (config.targetBatchDurationSecsWithFixedCost > 0) {
        target = Math.min(target, (targetDurationWithFixedMs - a) / b);
      }

      // 2: b*x = targetDurationSecs
      if (config.targetBatchDurationSecs > 0) {
        target = Math.min(target, targetDurationMs / b);
      }

      // 3: a / (a + b*x) = targetOverhead
      if (config.targetBatchOverhead > 0) {
        target = Math.min(target, (a / b) * (1.0 / config.targetBatchOverhead - 1));
      }

      // add jitter to avoid any single batch size
      int jitter = data.size() % 2;
      if (data.size() > 10) {
        target += (int) (target * config.variance * 2 * (random.nextDouble() - 0.5));
      }

      return (int) Math.max(config.minBatchSize + jitter, Math.min(target, cap));
    }

    public int nextBatchSize() {
      int result;

      // Check if we should replay a previous batch size due to it not being recorded.
      if (replayLastBatchSize != null) {
        result = replayLastBatchSize;
        replayLastBatchSize = null;
      } else {
        result = calculateNextBatchSize();
      }

      // track how many times we've seen this batch size
      int seenCount = batchSizeNumSeen.getOrDefault(result, 0) + 1;
      if (seenCount <= WARMUP_BATCH_COUNT) {
        ignoreNextTiming();
      }
      batchSizeNumSeen.put(result, seenCount);

      return result;
    }
  }

  /** A {@link DoFn} that batches elements in the global window. */
  @SuppressWarnings("initialization")
  static class GlobalWindowsBatchingDoFn<T> extends DoFn<T, List<T>> {
    private transient BatchSizeEstimator estimator;
    private final BatchConfig config;
    private final @Nullable SerializableFunction<T, Integer> elementSizeFn;
    private final @Nullable Long maxBatchWeight;
    private List<T> batch;
    private int runningBatchSize;
    private long runningBatchWeight;
    private int targetBatchSize;

    public GlobalWindowsBatchingDoFn(
        BatchConfig config,
        @Nullable SerializableFunction<T, Integer> elementSizeFn,
        @Nullable Long maxBatchWeight) {
      this.config = config;
      this.elementSizeFn = elementSizeFn;
      this.maxBatchWeight = maxBatchWeight;
    }

    @Setup
    public void setup() {
      estimator = new BatchSizeEstimator(config);
    }

    @StartBundle
    public void startBundle() {
      batch = new ArrayList<>();
      runningBatchSize = 0;
      runningBatchWeight = 0L;
      targetBatchSize = estimator.nextBatchSize();
    }

    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<List<T>> receiver) {
      // Current element's size (tracked against targetBatchSize)
      int elementSize;
      // Current element's weight (tracked against maxBatchWeight)
      long elementWeight;
      if (maxBatchWeight == null) {
        // When maxBatchWeight is not set, elementSizeFn (or 1 if unset) drives the adaptive
        // batch size, so batches flush solely when reaching targetBatchSize.
        elementSize = measureElementSize(elementSizeFn, element);
        elementWeight = 0L;
      } else {
        // When both maxBatchWeight and elementSizeFn are set, elementSize counts items and
        // elementSizeFn measures weight, so batches flush either achieving targetBatchSize or
        // maxBatchWeight.
        elementSize = 1;
        elementWeight = measureElementSize(elementSizeFn, element);
      }

      boolean wouldExceedSize = runningBatchSize + (long) elementSize > targetBatchSize;
      boolean wouldExceedWeight =
          maxBatchWeight != null && runningBatchWeight > maxBatchWeight - elementWeight;

      // Never emit an empty batch: an element that exceeds the limits on its own
      // is emitted in a batch by itself.
      if (!batch.isEmpty() && (wouldExceedSize || wouldExceedWeight)) {
        try (BatchElements.BatchSizeEstimator.Stopwatch sw =
            estimator.recordTime(runningBatchSize)) {
          receiver.output(batch); // emit full batch downstream
        }
        batch = new ArrayList<>();
        runningBatchSize = 0;
        runningBatchWeight = 0L;
        targetBatchSize = estimator.nextBatchSize();
      }
      batch.add(element);
      runningBatchSize = (int) Math.min(Integer.MAX_VALUE, (long) runningBatchSize + elementSize);
      runningBatchWeight += elementWeight;
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) {
      if (!batch.isEmpty()) {
        try (BatchElements.BatchSizeEstimator.Stopwatch sw =
            estimator.recordTime(runningBatchSize)) {
          context.output( // flush leftover elements
              batch,
              GlobalWindow.INSTANCE.maxTimestamp(), // end of window timestamp
              GlobalWindow.INSTANCE // global window
              );
        }
      }
    }
  }

  /**
   * A {@link DoFn} that batches elements per window.
   *
   * <p>Maintains separate batches for each active window and emits batches when they reach the
   * target size or when windows are evicted.
   */
  @SuppressWarnings("initialization")
  static class WindowAwareBatchingDoFn<T> extends DoFn<T, List<T>> {
    private transient BatchSizeEstimator estimator;
    private final BatchConfig config;
    private final @Nullable SerializableFunction<T, Integer> elementSizeFn;
    private final @Nullable Long maxBatchWeight;
    private transient Map<BoundedWindow, SizedBatch<T>> batches;
    private int targetBatchSize;

    private static final int MAX_LIVE_WINDOWS = 10;

    private static class SizedBatch<T> implements Serializable {
      List<T> elements = new ArrayList<>();
      int size = 0;
      long weight = 0L;
    }

    private WindowAwareBatchingDoFn(
        BatchConfig config,
        @Nullable SerializableFunction<T, Integer> elementSizeFn,
        @Nullable Long maxBatchWeight) {
      this.config = config;
      this.elementSizeFn = elementSizeFn;
      this.maxBatchWeight = maxBatchWeight;
    }

    @Setup
    public void setup() {
      estimator = new BatchSizeEstimator(config);
    }

    @StartBundle
    public void startBundle() {
      batches = new HashMap<>();
      targetBatchSize = estimator.nextBatchSize();
    }

    @ProcessElement
    public void processElement(
        @Element T element, BoundedWindow window, OutputReceiver<List<T>> receiver) {

      // get or create batch for this window
      SizedBatch<T> batch = batches.computeIfAbsent(window, w -> new SizedBatch<>());

      // Current element's size (tracked against targetBatchSize)
      int elementSize;
      // Current element's weight (tracked against maxBatchWeight)
      long elementWeight;
      if (maxBatchWeight == null) {
        // When maxBatchWeight is not set, elementSizeFn (or 1 if unset) drives the adaptive
        // batch size, so batches flush solely when reaching targetBatchSize.
        elementSize = measureElementSize(elementSizeFn, element);
        elementWeight = 0L;
      } else {
        // When both maxBatchWeight and elementSizeFn are set, elementSize counts items and
        // elementSizeFn measures weight, so batches flush on targetBatchSize or maxBatchWeight.
        elementSize = 1;
        elementWeight = measureElementSize(elementSizeFn, element);
      }

      boolean wouldExceedSize = batch.size + (long) elementSize > targetBatchSize;
      boolean wouldExceedWeight =
          maxBatchWeight != null && batch.weight > maxBatchWeight - elementWeight;

      // Never emit an empty batch: an element that exceeds the limits on its own
      // is emitted in a batch by itself.
      if (!batch.elements.isEmpty() && (wouldExceedSize || wouldExceedWeight)) {
        try (BatchSizeEstimator.Stopwatch sw = estimator.recordTime(batch.size)) {
          receiver.output(batch.elements);
        }
        batches.remove(window);
        targetBatchSize = estimator.nextBatchSize();
        // create fresh batch for this window after emit
        batch = batches.computeIfAbsent(window, w -> new SizedBatch<>());
      }

      batch.elements.add(element);
      batch.size = (int) Math.min(Integer.MAX_VALUE, (long) batch.size + elementSize);
      batch.weight += elementWeight;

      // evict largest window if too many live windows
      if (batches.size() > MAX_LIVE_WINDOWS) {
        Map.Entry<BoundedWindow, SizedBatch<T>> largest =
            batches.entrySet().stream().max(Comparator.comparingInt(e -> e.getValue().size)).get();

        BoundedWindow targetWindow = largest.getKey();
        SizedBatch<T> targetBatch = largest.getValue();

        try (BatchSizeEstimator.Stopwatch sw = estimator.recordTime(targetBatch.size)) {

          receiver.outputWindowedValue(
              targetBatch.elements,
              targetWindow.maxTimestamp(),
              singleton(targetWindow),
              PaneInfo.NO_FIRING);
        }

        batches.remove(targetWindow);
        targetBatchSize = estimator.nextBatchSize();
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) {
      for (Map.Entry<BoundedWindow, SizedBatch<T>> entry : batches.entrySet()) {
        BoundedWindow window = entry.getKey();
        SizedBatch<T> batch = entry.getValue();
        if (!batch.elements.isEmpty()) {
          try (BatchSizeEstimator.Stopwatch sw = estimator.recordTime(batch.size)) {
            context.output(batch.elements, window.maxTimestamp(), window);
          }
        }
      }
    }
  }

  /** Keys elements with a per process UUID for local stateful batching. */
  static class WithSharedKeyDoFn<T> extends DoFn<T, KV<String, T>> {
    private static final String KEY = UUID.randomUUID().toString();

    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<KV<String, T>> receiver) {
      receiver.output(KV.of(KEY, element));
    }
  }

  /**
   * A stateful {@link DoFn} that batches elements across bundles per window and key.
   *
   * <p>Honors {@code elementSizeFn}, {@code maxBatchWeight}, and {@code maxBatchDuration}, flushing
   * buffered elements when a batch reaches its size/weight limit, when the processing-time
   * buffering timer fires, or when the window ends.
   */
  static class StatefulBatchingDoFn<T> extends DoFn<KV<String, T>, List<T>> {
    // State IDs (all state is automatically scoped per (key, window) by Beam).
    private static final String BUFFERED_ELEMENTS_STATE_ID = "buffered_elements";
    private static final String BUFFERED_COUNT_STATE_ID = "buffered_count";
    private static final String BUFFERED_WEIGHT_STATE_ID = "buffered_weight";
    private static final String TARGET_BATCH_SIZE_STATE_ID = "target_batch_size";
    private static final String BATCH_ESTIMATOR_STATE_ID = "batch_estimator";

    // Timer IDs (scoped per (key, window)).
    private static final String WINDOW_END_TIMER_ID = "window_end";
    private static final String BUFFERING_TIMER_ID = "buffering_end";

    // Pipeline-wide configuration (immutable, shared across all keys and windows).
    private final BatchConfig config;
    private final @Nullable SerializableFunction<T, Integer> elementSizeFn;
    private final @Nullable Long maxBatchWeight;
    private final Duration maxBatchDuration;

    // Elements currently buffered in the in-progress batch, cleared on flush.
    @StateId(BUFFERED_ELEMENTS_STATE_ID)
    private final StateSpec<BagState<T>> bufferedElementsSpec;

    // Number of elements currently buffered in the in-progress batch, cleared on flush.
    @StateId(BUFFERED_COUNT_STATE_ID)
    private final StateSpec<ValueState<Integer>> bufferedCountSpec =
        StateSpecs.value(VarIntCoder.of());

    // Total weight of elements currently buffered in the in-progress batch, cleared on flush.
    @StateId(BUFFERED_WEIGHT_STATE_ID)
    private final StateSpec<ValueState<Long>> bufferedWeightSpec =
        StateSpecs.value(VarLongCoder.of());

    // Target batch size chosen by the estimator, persists across flushes within a (key, window).
    @StateId(TARGET_BATCH_SIZE_STATE_ID)
    private final StateSpec<ValueState<Integer>> targetBatchSizeSpec =
        StateSpecs.value(VarIntCoder.of());

    // Adaptive batch size estimator, initialized once per (key, window) and persists across
    // flushes.
    @StateId(BATCH_ESTIMATOR_STATE_ID)
    private final StateSpec<ValueState<BatchSizeEstimator>> batchEstimatorSpec =
        StateSpecs.value(SerializableCoder.of(BatchSizeEstimator.class));

    // Fires at the end of the window to flush any remaining buffered elements.
    @TimerId(WINDOW_END_TIMER_ID)
    private final TimerSpec windowEndTimerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    // Fires after maxBatchDuration from the first buffered element to bound buffering latency.
    @TimerId(BUFFERING_TIMER_ID)
    private final TimerSpec bufferingTimerSpec = TimerSpecs.timer(TimeDomain.PROCESSING_TIME);

    StatefulBatchingDoFn(
        BatchConfig config,
        @Nullable SerializableFunction<T, Integer> elementSizeFn,
        @Nullable Long maxBatchWeight,
        Duration maxBatchDuration,
        Coder<T> inputCoder) {
      this.config = config;
      this.elementSizeFn = elementSizeFn;
      this.maxBatchWeight = maxBatchWeight;
      this.maxBatchDuration = maxBatchDuration;
      this.bufferedElementsSpec = StateSpecs.bag(inputCoder);
    }

    private long batchSize(long count, long weight) {
      // When maxBatchWeight is set, measure batch size by element count.
      // Otherwise, measure by total element weight.
      return maxBatchWeight == null ? weight : count;
    }

    private boolean exceedsLimits(long count, long weight, int targetSize) {
      return batchSize(count, weight) > targetSize
          || (maxBatchWeight != null && weight > maxBatchWeight);
    }

    private boolean reachesLimits(long count, long weight, int targetSize) {
      return batchSize(count, weight) >= targetSize
          || (maxBatchWeight != null && weight >= maxBatchWeight);
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, T> element,
        BoundedWindow window,
        @StateId(BUFFERED_ELEMENTS_STATE_ID) BagState<T> bufferedElementsState,
        @StateId(BUFFERED_COUNT_STATE_ID) ValueState<Integer> bufferedCountState,
        @StateId(BUFFERED_WEIGHT_STATE_ID) ValueState<Long> bufferedWeightState,
        @StateId(TARGET_BATCH_SIZE_STATE_ID) ValueState<Integer> targetBatchSizeState,
        @StateId(BATCH_ESTIMATOR_STATE_ID) ValueState<BatchSizeEstimator> batchEstimatorState,
        @TimerId(WINDOW_END_TIMER_ID) Timer windowEndTimer,
        @TimerId(BUFFERING_TIMER_ID) Timer bufferingTimer,
        OutputReceiver<List<T>> receiver) {
      targetBatchSizeState.readLater();
      bufferedCountState.readLater();
      bufferedWeightState.readLater();

      T value = element.getValue();
      int elementWeight = measureElementSize(elementSizeFn, value);

      @Nullable Integer storedTargetSize = targetBatchSizeState.read();
      int targetSize;
      // Initialize the estimator and target batch size once per (key, window).
      if (storedTargetSize == null) {
        BatchSizeEstimator estimator = new BatchSizeEstimator(config);
        targetSize = estimator.nextBatchSize();
        targetBatchSizeState.write(targetSize);
        batchEstimatorState.write(estimator);
      } else {
        targetSize = storedTargetSize;
      }

      @Nullable Integer storedCount = bufferedCountState.read();
      int count = storedCount == null ? 0 : storedCount;
      @Nullable Long storedWeight = bufferedWeightState.read();
      long weight = storedWeight == null ? 0L : storedWeight;

      // Emit buffered elements first if adding this element would exceed the limits.
      // An element that exceeds the limits on its own is emitted in a singleton batch below.
      if (count > 0 && exceedsLimits(count + 1L, weight + elementWeight, targetSize)) {
        targetSize =
            flushBatch(
                bufferedElementsState,
                bufferedCountState,
                bufferedWeightState,
                targetBatchSizeState,
                batchEstimatorState,
                windowEndTimer,
                bufferingTimer,
                receiver);
        count = 0;
        weight = 0L;
      }

      bufferedElementsState.add(value);
      count += 1;
      weight += elementWeight;
      bufferedCountState.write(count);
      bufferedWeightState.write(weight);

      if (reachesLimits(count, weight, targetSize)) {
        flushBatch(
            bufferedElementsState,
            bufferedCountState,
            bufferedWeightState,
            targetBatchSizeState,
            batchEstimatorState,
            windowEndTimer,
            bufferingTimer,
            receiver);
      } else if (count == 1) {
        windowEndTimer.set(window.maxTimestamp());
        if (maxBatchDuration.isLongerThan(Duration.ZERO)) {
          bufferingTimer.offset(maxBatchDuration).setRelative();
        }
      }
    }

    @OnTimer(WINDOW_END_TIMER_ID)
    public void onWindowEndTimer(
        @StateId(BUFFERED_ELEMENTS_STATE_ID) BagState<T> bufferedElementsState,
        @StateId(BUFFERED_COUNT_STATE_ID) ValueState<Integer> bufferedCountState,
        @StateId(BUFFERED_WEIGHT_STATE_ID) ValueState<Long> bufferedWeightState,
        @StateId(TARGET_BATCH_SIZE_STATE_ID) ValueState<Integer> targetBatchSizeState,
        @StateId(BATCH_ESTIMATOR_STATE_ID) ValueState<BatchSizeEstimator> batchEstimatorState,
        @TimerId(WINDOW_END_TIMER_ID) Timer windowEndTimer,
        @TimerId(BUFFERING_TIMER_ID) Timer bufferingTimer,
        OutputReceiver<List<T>> receiver) {
      flushBatch(
          bufferedElementsState,
          bufferedCountState,
          bufferedWeightState,
          targetBatchSizeState,
          batchEstimatorState,
          windowEndTimer,
          bufferingTimer,
          receiver);
    }

    @OnTimer(BUFFERING_TIMER_ID)
    public void onBufferingTimer(
        @StateId(BUFFERED_ELEMENTS_STATE_ID) BagState<T> bufferedElementsState,
        @StateId(BUFFERED_COUNT_STATE_ID) ValueState<Integer> bufferedCountState,
        @StateId(BUFFERED_WEIGHT_STATE_ID) ValueState<Long> bufferedWeightState,
        @StateId(TARGET_BATCH_SIZE_STATE_ID) ValueState<Integer> targetBatchSizeState,
        @StateId(BATCH_ESTIMATOR_STATE_ID) ValueState<BatchSizeEstimator> batchEstimatorState,
        @TimerId(WINDOW_END_TIMER_ID) Timer windowEndTimer,
        @TimerId(BUFFERING_TIMER_ID) Timer bufferingTimer,
        OutputReceiver<List<T>> receiver) {
      flushBatch(
          bufferedElementsState,
          bufferedCountState,
          bufferedWeightState,
          targetBatchSizeState,
          batchEstimatorState,
          windowEndTimer,
          bufferingTimer,
          receiver);
    }

    @OnWindowExpiration
    public void onWindowExpiration(
        @StateId(BUFFERED_ELEMENTS_STATE_ID) BagState<T> bufferedElementsState,
        @StateId(BUFFERED_COUNT_STATE_ID) ValueState<Integer> bufferedCountState,
        @StateId(BUFFERED_WEIGHT_STATE_ID) ValueState<Long> bufferedWeightState,
        @StateId(TARGET_BATCH_SIZE_STATE_ID) ValueState<Integer> targetBatchSizeState,
        @StateId(BATCH_ESTIMATOR_STATE_ID) ValueState<BatchSizeEstimator> batchEstimatorState,
        OutputReceiver<List<T>> receiver) {
      flushBatch(
          bufferedElementsState,
          bufferedCountState,
          bufferedWeightState,
          targetBatchSizeState,
          batchEstimatorState,
          null,
          null,
          receiver);
    }

    private int flushBatch(
        BagState<T> bufferedElementsState,
        ValueState<Integer> bufferedCountState,
        ValueState<Long> bufferedWeightState,
        ValueState<Integer> targetBatchSizeState,
        ValueState<BatchSizeEstimator> batchEstimatorState,
        @Nullable Timer windowEndTimer,
        @Nullable Timer bufferingTimer,
        OutputReceiver<List<T>> receiver) {
      List<T> batch = new ArrayList<>();
      for (T elem : bufferedElementsState.read()) {
        batch.add(elem);
      }
      if (batch.isEmpty()) {
        @Nullable Integer existingTarget = targetBatchSizeState.read();
        return existingTarget == null ? config.minBatchSize : existingTarget;
      }
      @Nullable Long storedWeight = bufferedWeightState.read();
      long currentWeight = storedWeight == null ? 0L : storedWeight;
      int recordedSize = (int) Math.min(Integer.MAX_VALUE, batchSize(batch.size(), currentWeight));
      bufferedElementsState.clear();
      bufferedCountState.clear();
      bufferedWeightState.clear();
      @Nullable BatchSizeEstimator estimator = batchEstimatorState.read();
      if (estimator == null) {
        estimator = new BatchSizeEstimator(config);
      }
      try (BatchSizeEstimator.Stopwatch sw = estimator.recordTime(recordedSize)) {
        receiver.output(batch);
      }
      int nextTargetSize = estimator.nextBatchSize();
      targetBatchSizeState.write(nextTargetSize);
      batchEstimatorState.write(estimator);
      if (bufferingTimer != null) {
        bufferingTimer.clear();
      }
      if (windowEndTimer != null) {
        windowEndTimer.clear();
      }
      return nextTargetSize;
    }
  }

  @Override
  public PCollection<List<T>> expand(PCollection<T> input) {
    if (maxBatchWeight != null && elementSizeFn == null) {
      throw new IllegalArgumentException("maxBatchWeight requires elementSizeFn to be set.");
    }
    if (maxBatchDuration != null) {
      Coder<T> inputCoder = input.getCoder();
      return input
          .apply("WithSharedKey", ParDo.of(new WithSharedKeyDoFn<T>()))
          .setCoder(KvCoder.of(StringUtf8Coder.of(), inputCoder))
          .apply(
              "StatefulBatchElements",
              ParDo.of(
                  new StatefulBatchingDoFn<>(
                      config, elementSizeFn, maxBatchWeight, maxBatchDuration, inputCoder)))
          .setCoder(ListCoder.of(inputCoder));
    } else if (input.getWindowingStrategy().equals(WindowingStrategy.globalDefault())) {
      return input.apply(
          ParDo.of(new GlobalWindowsBatchingDoFn<>(config, elementSizeFn, maxBatchWeight)));
    } else {
      return input.apply(
          ParDo.of(new WindowAwareBatchingDoFn<>(config, elementSizeFn, maxBatchWeight)));
    }
  }
}
