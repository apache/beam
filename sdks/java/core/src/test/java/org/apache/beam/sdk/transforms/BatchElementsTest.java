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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.Serializable;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.testing.UsesOnWindowExpiration;
import org.apache.beam.sdk.testing.UsesStatefulParDo;
import org.apache.beam.sdk.testing.UsesTestStream;
import org.apache.beam.sdk.testing.UsesTestStreamWithProcessingTime;
import org.apache.beam.sdk.testing.UsesTimersInParDo;
import org.apache.beam.sdk.testing.ValidatesRunner;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class BatchElementsTest implements Serializable {

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  @Rule public transient Timeout globalTimeout = Timeout.seconds(120);

  // Helpers

  private static BatchElements.BatchConfig constantConfig(int size) {
    return BatchElements.BatchConfig.builder()
        .withMinBatchSize(size)
        .withMaxBatchSize(size)
        .withTargetBatchDurationSecs(10.0)
        .withTargetBatchOverhead(0.05)
        .withVariance(0.0)
        .build();
  }

  // BatchConfig validation

  @Test
  public void testBatchConfigDefaults() {
    BatchElements.BatchConfig config = BatchElements.BatchConfig.defaults();
    assertEquals(1, config.minBatchSize);
    assertEquals(10_000, config.maxBatchSize);
    assertEquals(0.05, config.targetBatchOverhead, 1e-9);
    assertEquals(10.0, config.targetBatchDurationSecs, 1e-9);
    assertEquals(0.25, config.variance, 1e-9);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBatchConfigMinGreaterThanMaxThrows() {
    BatchElements.BatchConfig.builder().withMinBatchSize(100).withMaxBatchSize(10).build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBatchConfigZeroTargetDurationThrows() {
    BatchElements.BatchConfig.builder().withTargetBatchDurationSecs(0.0).build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBatchConfigNegativeTargetDurationThrows() {
    BatchElements.BatchConfig.builder().withTargetBatchDurationSecs(-5.0).build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBatchConfigZeroOverheadThrows() {
    BatchElements.BatchConfig.builder().withTargetBatchOverhead(0.0).build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBatchConfigOverheadAboveOneThrows() {
    BatchElements.BatchConfig.builder().withTargetBatchOverhead(1.5).build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testBatchConfigNegativeFixedCostDurationThrows() {
    BatchElements.BatchConfig.builder().withTargetBatchDurationSecsWithFixedCost(-5.0).build();
  }

  // Element sizing & max batch weight validation

  @Test(expected = IllegalArgumentException.class)
  public void testMaxBatchWeightZeroThrows() {
    BatchElements.<String>withDefaults().withElementSizeFn(String::length).withMaxBatchWeight(0);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testMaxBatchWeightNegativeThrows() {
    BatchElements.<String>withDefaults().withElementSizeFn(String::length).withMaxBatchWeight(-10);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNullConfigThrows() {
    BatchElements.<String>withConfig(null);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNullElementSizeFnThrows() {
    BatchElements.<String>withDefaults().withElementSizeFn(null);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testMaxBatchWeightRequiresElementSizeFn() {
    pipeline.enableAbandonedNodeEnforcement(false);
    pipeline
        .apply("Create", Create.of("a", "bb"))
        .apply("Batch", BatchElements.<String>withDefaults().withMaxBatchWeight(10));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNullMaxBatchDurationThrows() {
    BatchElements.<String>withDefaults().withMaxBatchDuration(null);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testNegativeMaxBatchDurationThrows() {
    BatchElements.<String>withDefaults().withMaxBatchDuration(Duration.millis(-1));
  }

  @Test(expected = IllegalArgumentException.class)
  public void testZeroMaxBatchDurationThrows() {
    BatchElements.<String>withDefaults().withMaxBatchDuration(Duration.ZERO);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testStatefulMaxBatchWeightRequiresElementSizeFn() {
    pipeline.enableAbandonedNodeEnforcement(false);
    pipeline
        .apply("Create", Create.of("a", "bb"))
        .apply(
            "Batch",
            BatchElements.<String>withDefaults()
                .withMaxBatchDuration(Duration.standardSeconds(10))
                .withMaxBatchWeight(10));
  }

  //  BatchSizeEstimator unit tests

  @Test
  public void testEstimatorConstantBatchSize() {
    BatchElements.BatchConfig config = constantConfig(42);
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);
    // When min == max, always return that size
    for (int i = 0; i < 10; i++) {
      assertEquals(42, estimator.nextBatchSize());
    }
  }

  @Test
  public void testEstimatorColdStartReturnsMinBatchSize() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(5)
            .withMaxBatchSize(500)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .build();
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);
    // No timing data yet — should return minBatchSize
    assertEquals(5, estimator.nextBatchSize());
  }

  @Test
  public void testEstimatorGrowsAfterTimingData() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(500)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);

    // Warm up with some fake recordings
    int size = estimator.nextBatchSize();
    try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(size)) {
      Thread.sleep(10);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
    size = estimator.nextBatchSize();
    try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(size)) {
      Thread.sleep(10);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }

    int grown = estimator.nextBatchSize();
    assertTrue("Estimator should grow beyond minBatchSize after data, got: " + grown, grown > 1);
  }

  @Test
  public void testEstimatorNeverExceedsMaxBatchSize() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(10)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);

    for (int i = 0; i < 50; i++) {
      int next = estimator.nextBatchSize();
      assertTrue("Batch size " + next + " exceeds max of 10", next <= 10);
      try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(next)) {
        Thread.sleep(10 + i);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  public void testEstimatorNeverGoesBelowMinBatchSize() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(7)
            .withMaxBatchSize(500)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .build();
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);

    for (int i = 0; i < 20; i++) {
      int next = estimator.nextBatchSize();
      assertTrue("Batch size " + next + " is below min of 7", next >= 7);
      try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(next)) {
        Thread.sleep(10 + i);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  public void testIgnoreNextTimingReplaysBatchSize() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(500)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);

    estimator.ignoreNextTiming();
    int first = estimator.nextBatchSize();

    // After ignoreNextTiming, the stopwatch will set replayLastBatchSize
    try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(first)) {}

    // Next call should replay the same size
    int replayed = estimator.nextBatchSize();
    assertEquals(
        "Expected replay of batch size " + first + " but got " + replayed, first, replayed);
  }

  @Test
  public void testIgnoreNextTimingClampsAndSkipsZeroReplay() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(5)
            .withMaxBatchSize(20)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();
    BatchElements.BatchSizeEstimator estimator = new BatchElements.BatchSizeEstimator(config);

    // Size 0 warmup batch must not replay 0.
    assertEquals(5, estimator.nextBatchSize());
    try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(0)) {}
    assertEquals(5, estimator.nextBatchSize());

    // Partial batch below minBatchSize clamps up to minBatchSize.
    estimator.ignoreNextTiming();
    try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(2)) {}
    assertEquals(5, estimator.nextBatchSize());

    // Oversized batch above maxBatchSize clamps down to maxBatchSize.
    estimator.ignoreNextTiming();
    try (BatchElements.BatchSizeEstimator.Stopwatch sw = estimator.recordTime(50)) {}
    assertEquals(20, estimator.nextBatchSize());
  }

  // GlobalWindows pipeline tests
  @Test
  @Category(NeedsRunner.class)
  public void testConstantBatchInGlobalWindow() {
    // Mirrors Python: test_constant_batch
    // Runner bundle boundaries are not fixed, so partial batches may be emitted at bundle end.
    PCollection<Integer> output =
        pipeline
            .apply("Create", Create.of(range(35)))
            .apply("Batch", BatchElements.withConfig(constantConfig(10)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> batch) {
                        return batch.size();
                      }
                    }));

    PAssert.that(output).satisfies(sizes -> assertBatchSizesWithinLimitAndTotal(sizes, 10, 35));
    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testPipelineRespectsMaxBatchSizeAndPreservesElements() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(15)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();

    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.of(range(200)))
            .apply("Batch", BatchElements.withConfig(config))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> input) {
                        return input.size();
                      }
                    }));

    PAssert.that(sizes)
        .satisfies(
            s -> {
              int total = 0;
              for (int size : s) {
                assertTrue("Batch size must be > 0", size > 0);
                assertTrue("Batch size " + size + " exceeded maxBatchSize 15", size <= 15);
                total += size;
              }
              assertEquals("All 200 elements must be present", 200, total);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  // WindowAware pipeline tests

  @Test
  @Category(NeedsRunner.class)
  public void testWindowedBatches() {
    // 47 elements across FixedWindows(30s); runner bundle boundaries may split batches.
    List<TimestampedValue<Integer>> timestamped = new ArrayList<>();
    for (int i = 0; i < 47; i++) {
      timestamped.add(TimestampedValue.of(i, new Instant((long) i * 1000)));
    }

    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.timestamped(timestamped))
            .apply(
                "Window",
                Window.<Integer>into(FixedWindows.of(Duration.standardSeconds(30)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply("Batch", BatchElements.withConfig(constantConfig(10)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> input) {
                        return input.size();
                      }
                    }));

    PAssert.that(sizes).satisfies(s -> assertBatchSizesWithinLimitAndTotal(s, 10, 47));

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testCrossWindowIsolation() {
    // Elements from different windows must NEVER appear in the same batch
    List<TimestampedValue<String>> elements = new ArrayList<>();
    for (int i = 0; i < 2000; i++) {
      // 4 windows of 2s each, 500 elements per window
      long ts = (long) (i / 500) * 2000L + (i % 500);
      elements.add(TimestampedValue.of("w" + (i / 500) + "-e" + i, new Instant(ts)));
    }

    PCollection<Boolean> isolationChecks =
        pipeline
            .apply("Create", Create.timestamped(elements))
            .apply(
                "Window",
                Window.<String>into(FixedWindows.of(Duration.standardSeconds(2)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply("Batch", BatchElements.withConfig(constantConfig(50)))
            .apply(
                "CheckIsolation",
                MapElements.via(
                    new SimpleFunction<List<String>, Boolean>() {
                      @Override
                      public Boolean apply(List<String> batch) {
                        // All elements in a batch must share the same window prefix
                        String firstWindow = batch.get(0).substring(0, 2);
                        for (String el : batch) {
                          if (!el.startsWith(firstWindow)) {
                            throw new AssertionError(
                                "Cross-window contamination: "
                                    + el
                                    + " in batch starting with "
                                    + firstWindow);
                          }
                        }
                        return true;
                      }
                    }));

    PAssert.that(isolationChecks)
        .satisfies(
            checks -> {
              int count = 0;
              for (boolean ok : checks) {
                assertTrue(ok);
                count++;
              }
              assertTrue("Expected at least one batch", count > 0);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWindowedBatchesPreserveAllElements() {
    // Total elements across all windows must equal input count
    int numElements = 500;
    List<TimestampedValue<Integer>> elements = new ArrayList<>();
    for (int i = 0; i < numElements; i++) {
      elements.add(TimestampedValue.of(i, new Instant((long) (i / 100) * 5000L + i)));
    }

    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.timestamped(elements))
            .apply(
                "Window",
                Window.<Integer>into(FixedWindows.of(Duration.standardSeconds(5)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply("Batch", BatchElements.withConfig(constantConfig(30)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> input) {
                        return input.size();
                      }
                    }));

    PAssert.that(sizes).satisfies(s -> assertBatchSizesWithinLimitAndTotal(s, 30, numElements));

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testEvictionPreservesWindowMetadata() {
    // 1. Use 12 windows to trigger the MAX_LIVE_WINDOWS (10) eviction
    List<TimestampedValue<Integer>> elements = new ArrayList<>();
    for (int w = 0; w < 12; w++) {
      long timestamp = w * 10000L; // Distinct windows
      elements.add(TimestampedValue.of(w, new Instant(timestamp)));
    }

    PCollection<List<Integer>> batched =
        pipeline
            .apply(Create.timestamped(elements))
            .apply(Window.into(FixedWindows.of(Duration.standardSeconds(5))))
            .apply(
                BatchElements.withConfig(
                    constantConfig(10))); // Large size so they don't flush naturally

    // 2. Use ParDo to capture the ACTUAL window from the context
    PCollection<KV<IntervalWindow, List<Integer>>> windowCaptured =
        batched.apply(
            ParDo.of(
                new DoFn<List<Integer>, KV<IntervalWindow, List<Integer>>>() {
                  @ProcessElement
                  public void process(
                      @Element List<Integer> e,
                      BoundedWindow w,
                      OutputReceiver<KV<IntervalWindow, List<Integer>>> r) {
                    r.output(KV.of((IntervalWindow) w, e));
                  }
                }));

    // 3. Assert that the value inside the batch matches the window it was found in
    PAssert.that(windowCaptured)
        .satisfies(
            items -> {
              for (KV<IntervalWindow, List<Integer>> item : items) {
                int windowIndex = (int) (item.getKey().start().getMillis() / 10000L);
                for (Integer val : item.getValue()) {
                  assertEquals(
                      "Element " + val + " found in wrong window!", (Integer) windowIndex, val);
                }
              }
              return null;
            });

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWindowedBatchMaxSizeRespected() {
    int maxBatch = 20;
    List<TimestampedValue<Integer>> elements = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      elements.add(TimestampedValue.of(i, new Instant((long) (i / 150) * 3000L + i)));
    }

    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(maxBatch)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();

    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.timestamped(elements))
            .apply(
                "Window",
                Window.<Integer>into(FixedWindows.of(Duration.standardSeconds(3)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply("Batch", BatchElements.withConfig(config))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> input) {
                        return input.size();
                      }
                    }));

    PAssert.that(sizes)
        .satisfies(
            s -> {
              int total = 0;
              for (int size : s) {
                assertTrue("Batch size must be > 0", size > 0);
                assertTrue("Batch size " + size + " exceeded max " + maxBatch, size <= maxBatch);
                total += size;
              }
              assertEquals("All 300 elements must be present", 300, total);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWindowRoutingGlobalWindowUsesGlobalDoFn() {
    // A plain Create (no windowing) should route through GlobalWindowsBatchingDoFn.
    // We validate this indirectly: output is correct and no windowing errors occur.
    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.of(range(25)))
            .apply("Batch", BatchElements.withConfig(constantConfig(10)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> input) {
                        return input.size();
                      }
                    }));

    PAssert.that(sizes).satisfies(s -> assertBatchSizesWithinLimitAndTotal(s, 10, 25));

    pipeline.run().waitUntilFinish();
  }

  // Custom element sizing & weight-bounded batching tests

  @Test
  @Category(NeedsRunner.class)
  public void testSizedBatchesInGlobalWindow() {
    List<String> input =
        Arrays.asList("aa", "aaaaaaaaaa", "aaaaa", "aaaaa", "a", "aaaaaaa", "a", "a");

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.of(input))
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(10))
                    .withElementSizeFn(String::length));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              List<String> seen = new ArrayList<>();
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                int totalLen = batch.stream().mapToInt(String::length).sum();
                assertTrue("Batch total length " + totalLen + " exceeded 10", totalLen <= 10);
                seen.addAll(batch);
              }
              Collections.sort(seen);
              List<String> expected = new ArrayList<>(input);
              Collections.sort(expected);
              assertEquals(expected, seen);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testSizedBatchesOversizedElementInGlobalWindow() {
    String oversized = "aaaaaaaaaaaaaaaaaaaa"; // length 20 > target 10
    List<String> input = Arrays.asList(oversized, "a", "a");

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.of(input))
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(10))
                    .withElementSizeFn(String::length));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              List<String> seen = new ArrayList<>();
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                int totalLen = batch.stream().mapToInt(String::length).sum();
                if (batch.contains(oversized)) {
                  assertEquals(
                      "Oversized element must be emitted in a singleton batch", 1, batch.size());
                } else {
                  assertTrue("Batch total length " + totalLen + " exceeded 10", totalLen <= 10);
                }
                seen.addAll(batch);
              }
              Collections.sort(seen);
              List<String> expected = new ArrayList<>(input);
              Collections.sort(expected);
              assertEquals(expected, seen);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testSizedBatchesWindowed() {
    List<TimestampedValue<String>> input = new ArrayList<>();
    for (int i = 1; i <= 7; i++) {
      StringBuilder sb = new StringBuilder();
      for (int j = 0; j < i; j++) {
        sb.append('a');
      }
      input.add(TimestampedValue.of(sb.toString(), new Instant(i * 1000L)));
    }

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.timestamped(input))
            .apply(
                "Window",
                Window.<String>into(FixedWindows.of(Duration.standardSeconds(3)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(11))
                    .withElementSizeFn(String::length));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              int totalElements = 0;
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                int totalLen = batch.stream().mapToInt(String::length).sum();
                assertTrue("Batch total length " + totalLen + " exceeded 11", totalLen <= 11);
                totalElements += batch.size();
              }
              assertEquals(7, totalElements);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testSizedBatchesOversizedElementWindowed() {
    String oversized = "aaaaaaaaaaaaaaaaaaaa"; // length 20 > target 10
    List<TimestampedValue<String>> input =
        Arrays.asList(
            TimestampedValue.of(oversized, new Instant(1000L)),
            TimestampedValue.of("a", new Instant(1000L)),
            TimestampedValue.of("a", new Instant(1000L)));

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.timestamped(input))
            .apply(
                "Window",
                Window.<String>into(FixedWindows.of(Duration.standardSeconds(10)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(10))
                    .withElementSizeFn(String::length));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              int totalElements = 0;
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                if (batch.contains(oversized)) {
                  assertEquals(
                      "Oversized element must be emitted in a singleton batch", 1, batch.size());
                } else {
                  int totalLen = batch.stream().mapToInt(String::length).sum();
                  assertTrue("Batch total length " + totalLen + " exceeded 10", totalLen <= 10);
                }
                totalElements += batch.size();
              }
              assertEquals(3, totalElements);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMaxBatchWeightInGlobalWindow() {
    String oversized = "aaaaaaaaaaaaaaaaaaaa"; // length 20 > maxBatchWeight 10
    List<String> input = Arrays.asList("a", "a", "a", "aaaa", "aaaa", "aaaa", "a", oversized, "a");

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.of(input))
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(3))
                    .withMaxBatchWeight(10)
                    .withElementSizeFn(String::length));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              List<String> seen = new ArrayList<>();
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                assertTrue(
                    "Batch count " + batch.size() + " exceeded maxBatchSize 3", batch.size() <= 3);
                int totalWeight = batch.stream().mapToInt(String::length).sum();
                if (batch.contains(oversized)) {
                  assertEquals(
                      "Oversized element must be emitted in a singleton batch", 1, batch.size());
                } else {
                  assertTrue(
                      "Batch weight " + totalWeight + " exceeded maxBatchWeight 10",
                      totalWeight <= 10);
                }
                seen.addAll(batch);
              }
              Collections.sort(seen);
              List<String> expected = new ArrayList<>(input);
              Collections.sort(expected);
              assertEquals(expected, seen);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMaxBatchWeightWindowed() {
    List<TimestampedValue<String>> input =
        Arrays.asList(
            TimestampedValue.of("a", new Instant(11_000L)),
            TimestampedValue.of("a", new Instant(11_000L)),
            TimestampedValue.of("a", new Instant(11_000L)),
            TimestampedValue.of("a", new Instant(11_000L)),
            TimestampedValue.of("aaaa", new Instant(1_000L)),
            TimestampedValue.of("aaaa", new Instant(1_000L)),
            TimestampedValue.of("aaaa", new Instant(1_000L)));

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.timestamped(input))
            .apply(
                "Window",
                Window.<String>into(FixedWindows.of(Duration.standardSeconds(10)))
                    .withAllowedLateness(Duration.ZERO)
                    .discardingFiredPanes())
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(3))
                    .withElementSizeFn(String::length)
                    .withMaxBatchWeight(10));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              int totalElements = 0;
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                assertTrue(
                    "Batch count " + batch.size() + " exceeded maxBatchSize 3", batch.size() <= 3);
                int totalWeight = batch.stream().mapToInt(String::length).sum();
                assertTrue(
                    "Batch weight " + totalWeight + " exceeded maxBatchWeight 10",
                    totalWeight <= 10);
                // Elements from different windows have different lengths (1 vs 4)
                int firstLen = batch.get(0).length();
                for (String s : batch) {
                  assertEquals("Cross-window batching detected", firstLen, s.length());
                }
                totalElements += batch.size();
              }
              assertEquals(7, totalElements);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMaxBatchWeightExactBoundary() {
    List<String> input = Arrays.asList("aaaaa", "aaaaa", "aaaaa", "aaaaa"); // each weight 5

    PCollection<List<String>> batches =
        pipeline
            .apply("Create", Create.of(input))
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(10))
                    .withElementSizeFn(String::length)
                    .withMaxBatchWeight(10));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              int totalElements = 0;
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                int totalWeight = batch.stream().mapToInt(String::length).sum();
                assertTrue(
                    "Batch weight " + totalWeight + " exceeded maxBatchWeight 10",
                    totalWeight <= 10);
                assertTrue("At most 2 elements of weight 5 fit in weight 10", batch.size() <= 2);
                totalElements += batch.size();
              }
              assertEquals(4, totalElements);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  // LinearRegression unit tests

  @Test(expected = IllegalArgumentException.class)
  public void testMeasureElementSizeNegativeThrows() {
    BatchElements.measureElementSize(s -> -1, "a");
  }

  @Test(expected = IllegalArgumentException.class)
  public void testMeasureElementSizeNullResultThrows() {
    BatchElements.measureElementSize(s -> null, "a");
  }

  @Test
  public void testMeasureElementSizeZeroAllowed() {
    assertEquals(0, BatchElements.measureElementSize(String::length, ""));
  }

  @Test
  public void testMeasureElementSizeDefaultIsOne() {
    assertEquals(1, BatchElements.measureElementSize(null, "abc"));
  }

  @Test
  @Category(NeedsRunner.class)
  public void testSizedBatchesLargeElementSizeDoesNotOverflow() {
    List<Integer> input = Arrays.asList(Integer.MAX_VALUE, Integer.MAX_VALUE);

    PCollection<List<Integer>> batches =
        pipeline
            .apply("Create", Create.of(input))
            .apply(
                "Batch",
                BatchElements.<Integer>withConfig(constantConfig(10)).withElementSizeFn(x -> x));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              int totalElements = 0;
              for (List<Integer> batch : allBatches) {
                assertEquals(
                    "Each Integer.MAX_VALUE element must be its own batch", 1, batch.size());
                totalElements += batch.size();
              }
              assertEquals(2, totalElements);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testLinearRegressionPerfectFit() throws Exception {
    double[] ab = linearRegression(new double[] {1, 2, 3, 4, 5}, new double[] {3, 5, 7, 9, 11});

    assertEquals(1.0, ab[0], 1e-9);
    assertEquals(2.0, ab[1], 1e-9);
  }

  @Test
  public void testLinearRegressionRepeatedXsUsesMeanTimePerElement() throws Exception {
    double[] ab = linearRegression(new double[] {5, 5, 5, 5}, new double[] {10, 15, 20, 25});

    assertEquals(0.0, ab[0], 1e-9);
    assertEquals(3.5, ab[1], 1e-9);
  }

  // Stateful BatchElements pipeline tests

  @Test
  public void testWithSharedKeyShardsAcrossThreadsBoundedByProcessors() {
    int expectedShards = Math.max(1, Runtime.getRuntime().availableProcessors());
    Set<String> keys = new HashSet<>();
    for (long tid = 1; tid <= expectedShards * 10L; tid++) {
      keys.add(BatchElements.WithSharedKey.keyForThreadId(tid));
    }
    assertEquals(expectedShards, keys.size());
    assertEquals(
        BatchElements.WithSharedKey.keyForThreadId(5L),
        BatchElements.WithSharedKey.keyForThreadId(5L + expectedShards * 17L));
  }

  @Test
  @Category({
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class
  })
  public void testStatefulConstantBatchInGlobalWindow() {
    // Stateful batching buffers across bundles per key, producing exact full batches.
    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.of(range(35)))
            .apply(
                "Batch",
                BatchElements.<Integer>withConfig(constantConfig(10))
                    .withMaxBatchDuration(Duration.standardSeconds(100)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> batch) {
                        return batch.size();
                      }
                    }));

    PAssert.that(sizes).containsInAnyOrder(10, 10, 10, 5);
    runSingleThreaded();
  }

  @Test
  @Category({
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class,
    UsesTestStream.class,
    UsesTestStreamWithProcessingTime.class
  })
  public void testStatefulBufferingTimerInFixedWindowStreaming() {
    // Window [0s, 6s) receives 3 elements before processing time advances past maxBatchDuration
    // (100s) and 2 more elements after (batch size 5): the first 3 flush via bufferingTimer and
    // the remaining 2 flush on window expiration (emitting [3, 2] rather than [5]). Window
    // [6s, 12s) receives 4 elements and flushes on window expiration.
    Instant start = new Instant(0L);
    IntervalWindow firstWindow = new IntervalWindow(start, start.plus(Duration.standardSeconds(6)));
    IntervalWindow secondWindow =
        new IntervalWindow(
            start.plus(Duration.standardSeconds(6)), start.plus(Duration.standardSeconds(12)));

    TestStream<Integer> stream =
        TestStream.create(VarIntCoder.of())
            .advanceWatermarkTo(start)
            .addElements(
                TimestampedValue.of(0, start),
                TimestampedValue.of(1, start.plus(Duration.standardSeconds(1))),
                TimestampedValue.of(2, start.plus(Duration.standardSeconds(2))))
            .advanceProcessingTime(Duration.standardSeconds(150))
            .addElements(
                TimestampedValue.of(3, start.plus(Duration.standardSeconds(3))),
                TimestampedValue.of(4, start.plus(Duration.standardSeconds(4))),
                TimestampedValue.of(6, start.plus(Duration.standardSeconds(6))),
                TimestampedValue.of(7, start.plus(Duration.standardSeconds(7))),
                TimestampedValue.of(8, start.plus(Duration.standardSeconds(8))),
                TimestampedValue.of(9, start.plus(Duration.standardSeconds(9))))
            .advanceWatermarkTo(start.plus(Duration.standardSeconds(6)))
            .advanceWatermarkTo(start.plus(Duration.standardSeconds(12)))
            .advanceWatermarkToInfinity();

    PCollection<Integer> sizes =
        pipeline
            .apply("Stream", stream)
            .apply("FixedWindow", Window.into(FixedWindows.of(Duration.standardSeconds(6))))
            .apply(
                "Batch",
                BatchElements.<Integer>withConfig(constantConfig(5))
                    .withMaxBatchDuration(Duration.standardSeconds(100)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> batch) {
                        return batch.size();
                      }
                    }));

    PAssert.that(sizes).inWindow(firstWindow).containsInAnyOrder(3, 2);
    PAssert.that(sizes).inWindow(secondWindow).containsInAnyOrder(4);
    runSingleThreaded();
  }

  @Test
  @Category({
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class,
    UsesTestStream.class,
    UsesTestStreamWithProcessingTime.class
  })
  public void testStatefulBufferingTimerInGlobalWindowStreaming() {
    // 10 elements arrive 5s of processing time apart; maxBatchDuration is 42s and target batch
    // size is 20. Element 0 sets the timer for t=42s; after element 8 (t=40s -> 45s), the timer
    // fires and flushes 9 elements. Element 9 flushes on global window end (1 element).
    Instant start = new Instant(0L);
    TestStream.Builder<Integer> builder =
        TestStream.create(VarIntCoder.of()).advanceWatermarkTo(start);
    for (int i = 0; i < 10; i++) {
      builder =
          builder
              .addElements(TimestampedValue.of(i, start.plus(Duration.standardSeconds(i))))
              .advanceProcessingTime(Duration.standardSeconds(5));
    }
    TestStream<Integer> stream =
        builder
            .advanceWatermarkTo(start.plus(Duration.standardSeconds(11)))
            .advanceWatermarkToInfinity();

    PCollection<Integer> sizes =
        pipeline
            .apply("Stream", stream)
            .apply(
                "GlobalWindowTrigger",
                Window.<Integer>into(new GlobalWindows())
                    .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(1)))
                    .discardingFiredPanes())
            .apply(
                "Batch",
                BatchElements.<Integer>withConfig(constantConfig(20))
                    .withMaxBatchDuration(Duration.standardSeconds(42)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> batch) {
                        return batch.size();
                      }
                    }))
            .apply("ResetGlobalWindow", Window.into(new GlobalWindows()));

    PAssert.that(sizes).containsInAnyOrder(9, 1);
    runSingleThreaded();
  }

  @Test
  @Category({
    ValidatesRunner.class,
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class
  })
  public void testStatefulAdaptiveRespectsMaxBatchSizeAndPreservesElements() {
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder()
            .withMinBatchSize(1)
            .withMaxBatchSize(15)
            .withTargetBatchDurationSecs(10.0)
            .withTargetBatchOverhead(0.05)
            .withVariance(0.0)
            .build();

    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.of(range(1000)))
            .apply(
                "Batch",
                BatchElements.<Integer>withConfig(config)
                    .withMaxBatchDuration(Duration.standardSeconds(100)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> batch) {
                        return batch.size();
                      }
                    }));

    PAssert.that(sizes)
        .satisfies(
            s -> {
              int total = 0;
              int maxSeen = 0;
              for (int size : s) {
                assertTrue("Batch size must be > 0", size > 0);
                assertTrue("Batch size " + size + " exceeded maxBatchSize 15", size <= 15);
                maxSeen = Math.max(maxSeen, size);
                total += size;
              }
              assertTrue("Adaptive estimator should grow beyond minBatchSize 1", maxSeen > 1);
              assertEquals("All 1000 elements must be present", 1000, total);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category({
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class
  })
  public void testStatefulSizedBatches() {
    // 6 strings of length 5 with target size 10 -> 3 batches of 2 elements each.
    List<String> input = Arrays.asList("aaaaa", "aaaaa", "aaaaa", "aaaaa", "aaaaa", "aaaaa");

    PCollection<Integer> sizes =
        pipeline
            .apply("Create", Create.of(input))
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(10))
                    .withMaxBatchDuration(Duration.standardSeconds(100))
                    .withElementSizeFn(String::length))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<String>, Integer>() {
                      @Override
                      public Integer apply(List<String> batch) {
                        return batch.size();
                      }
                    }));

    PAssert.that(sizes).containsInAnyOrder(2, 2, 2);
    runSingleThreaded();
  }

  @Test
  @Category({
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class
  })
  public void testStatefulMaxBatchWeight() {
    // Heavy: at most 2 elements of length 4 fit within maxBatchWeight=10.
    PCollection<Integer> heavySizes =
        pipeline
            .apply(
                "CreateHeavy",
                Create.of(Arrays.asList("aaaa", "aaaa", "aaaa", "aaaa", "aaaa", "aaaa")))
            .apply(
                "BatchHeavy",
                BatchElements.<String>withConfig(constantConfig(3))
                    .withMaxBatchDuration(Duration.standardSeconds(100))
                    .withElementSizeFn(String::length)
                    .withMaxBatchWeight(10))
            .apply(
                "HeavySizes",
                MapElements.via(
                    new SimpleFunction<List<String>, Integer>() {
                      @Override
                      public Integer apply(List<String> batch) {
                        return batch.size();
                      }
                    }));

    // Light: at most 3 elements of length 1 fit within maxBatchSize=3 (also tests reverse builder
    // chaining order).
    PCollection<Integer> lightSizes =
        pipeline
            .apply("CreateLight", Create.of(Arrays.asList("a", "a", "a", "a", "a", "a", "a")))
            .apply(
                "BatchLight",
                BatchElements.<String>withConfig(constantConfig(3))
                    .withElementSizeFn(String::length)
                    .withMaxBatchWeight(10)
                    .withMaxBatchDuration(Duration.standardSeconds(100)))
            .apply(
                "LightSizes",
                MapElements.via(
                    new SimpleFunction<List<String>, Integer>() {
                      @Override
                      public Integer apply(List<String> batch) {
                        return batch.size();
                      }
                    }));

    PAssert.that(heavySizes).containsInAnyOrder(2, 2, 2);
    PAssert.that(lightSizes).containsInAnyOrder(3, 3, 1);
    runSingleThreaded();
  }

  @Test
  @Category({
    ValidatesRunner.class,
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class,
    UsesTestStream.class
  })
  public void testStatefulMaxBatchWeightOversizedElement() {
    // Mirrors Python: test_stateful_max_batch_weight_oversized_element.
    String oversized = "aaaaaaaaaaaaaaaaaaaa"; // length 20 > maxBatchWeight 10
    TestStream<String> stream =
        TestStream.create(StringUtf8Coder.of())
            .addElements(oversized, "a", "a")
            .advanceWatermarkToInfinity();

    PCollection<List<String>> batches =
        pipeline
            .apply("Stream", stream)
            .apply(
                "Batch",
                BatchElements.<String>withConfig(constantConfig(3))
                    .withMaxBatchDuration(Duration.standardSeconds(100))
                    .withMaxBatchWeight(10)
                    .withElementSizeFn(String::length));

    PAssert.that(batches)
        .satisfies(
            allBatches -> {
              List<String> seen = new ArrayList<>();
              boolean sawOversizedSingleton = false;
              for (List<String> batch : allBatches) {
                assertTrue("Batch must not be empty", !batch.isEmpty());
                if (batch.contains(oversized)) {
                  assertEquals(
                      "Oversized element must be emitted in a singleton batch", 1, batch.size());
                  sawOversizedSingleton = true;
                } else {
                  assertTrue("Batch count exceeded maxBatchSize 3", batch.size() <= 3);
                  int weight = batch.stream().mapToInt(String::length).sum();
                  assertTrue("Batch weight exceeded maxBatchWeight 10", weight <= 10);
                }
                seen.addAll(batch);
              }
              assertTrue("Expected oversized singleton batch", sawOversizedSingleton);
              Collections.sort(seen);
              List<String> expected = Arrays.asList("a", "a", oversized);
              Collections.sort(expected);
              assertEquals(expected, seen);
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  @Test
  @Category({
    NeedsRunner.class,
    UsesStatefulParDo.class,
    UsesTimersInParDo.class,
    UsesOnWindowExpiration.class,
    UsesTestStream.class
  })
  public void testStatefulLateDataBatchesWithAllowedLateness() {
    // Late elements arriving after window.maxTimestamp() (6s) while still within allowedLateness
    // (6s + 10s = 16s) should buffer up to target batch size (3) and flush remaining elements (2)
    // on @OnWindowExpiration rather than flushing one-by-one.
    Instant start = new Instant(0L);
    TestStream<Integer> stream =
        TestStream.create(VarIntCoder.of())
            .advanceWatermarkTo(start.plus(Duration.standardSeconds(10)))
            .addElements(TimestampedValue.of(0, start.plus(Duration.standardSeconds(1))))
            .addElements(TimestampedValue.of(1, start.plus(Duration.standardSeconds(2))))
            .addElements(TimestampedValue.of(2, start.plus(Duration.standardSeconds(3))))
            .addElements(TimestampedValue.of(3, start.plus(Duration.standardSeconds(4))))
            .addElements(TimestampedValue.of(4, start.plus(Duration.standardSeconds(5))))
            .advanceWatermarkToInfinity();

    PCollection<Integer> sizes =
        pipeline
            .apply("Stream", stream)
            .apply(
                "FixedWindowWithLateness",
                Window.<Integer>into(FixedWindows.of(Duration.standardSeconds(6)))
                    .withAllowedLateness(Duration.standardSeconds(10))
                    .accumulatingFiredPanes())
            .apply(
                "Batch",
                BatchElements.<Integer>withConfig(constantConfig(3))
                    .withMaxBatchDuration(Duration.standardSeconds(100)))
            .apply(
                "Sizes",
                MapElements.via(
                    new SimpleFunction<List<Integer>, Integer>() {
                      @Override
                      public Integer apply(List<Integer> batch) {
                        return batch.size();
                      }
                    }))
            .apply("GlobalWindow", Window.into(new GlobalWindows()));

    PAssert.that(sizes).containsInAnyOrder(3, 2);
    runSingleThreaded();
  }

  // Utility

  private void runSingleThreaded() {
    if (pipeline.getOptions().getRunner().getSimpleName().equals("DirectRunner")) {
      pipeline
          .runWithAdditionalOptionArgs(Collections.singletonList("--targetParallelism=1"))
          .waitUntilFinish();
    } else {
      pipeline.run().waitUntilFinish();
    }
  }

  private static Void assertBatchSizesWithinLimitAndTotal(
      Iterable<Integer> sizes, int maxBatchSize, int expectedTotal) {
    int total = 0;
    for (int size : sizes) {
      assertTrue("Batch size must be > 0", size > 0);
      assertTrue("Batch size " + size + " exceeded max " + maxBatchSize, size <= maxBatchSize);
      total += size;
    }
    assertEquals("All elements must be present", expectedTotal, total);
    return null;
  }

  private static double[] linearRegression(double[] xs, double[] ys) throws Exception {
    BatchElements.BatchSizeEstimator estimator =
        new BatchElements.BatchSizeEstimator(BatchElements.BatchConfig.defaults());
    Method method =
        BatchElements.BatchSizeEstimator.class.getDeclaredMethod(
            "linearRegression", double[].class, double[].class);
    method.setAccessible(true);
    return (double[]) method.invoke(estimator, xs, ys);
  }

  private static List<Integer> range(int n) {
    List<Integer> list = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      list.add(i);
    }
    return list;
  }
}
