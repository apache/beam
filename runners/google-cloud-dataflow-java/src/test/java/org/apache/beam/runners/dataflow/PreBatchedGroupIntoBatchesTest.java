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

import static org.apache.beam.sdk.transforms.display.DisplayDataMatchers.hasDisplayItem;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Streams;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.ExperimentalOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.BeamParallelJunit4Runner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.testing.TestStream.ElementEvent;
import org.apache.beam.sdk.testing.TestStream.Event;
import org.apache.beam.sdk.testing.TestStream.ProcessingTimeEvent;
import org.apache.beam.sdk.testing.TestStream.WatermarkEvent;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.ShardedKey;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;

/** Exercises the Dataflow pre-batching replacement locally, without submitting a job. */
@RunWith(BeamParallelJunit4Runner.class)
public class PreBatchedGroupIntoBatchesTest implements Serializable {

  private static final int BATCH_SIZE = 5;
  private static final long BATCH_SIZE_BYTES = 25;
  private static final long EVEN_NUM_ELEMENTS = 10;
  private static final long ODD_NUM_ELEMENTS = 11;
  private static final int ALLOWED_LATENESS = 0;

  @Rule
  public transient TestPipeline pipeline =
      TestPipeline.fromOptions(
          PipelineOptionsFactory.fromArgs("--runner=DirectRunner", "--targetParallelism=1")
              .create());

  @Rule public transient Timeout globalTimeout = Timeout.seconds(1200);
  private transient List<KV<String, String>> data = createTestData(EVEN_NUM_ELEMENTS);

  private static List<KV<String, String>> createTestData(long numElements) {
    String[] scientists = {
      "Einstein",
      "Darwin",
      "Copernicus",
      "Pasteur",
      "Curie",
      "Faraday",
      "Newton",
      "Bohr",
      "Galilei",
      "Maxwell"
    };
    ArrayList<KV<String, String>> data = new ArrayList<>();
    for (int i = 0; i < numElements; i++) {
      int index = i % scientists.length;
      KV<String, String> element = KV.of("key", scientists[index]);
      data.add(element);
    }
    return data;
  }

  private static <K> boolean checkBatchSizes(Iterable<KV<K, Iterable<String>>> listToCheck) {
    return checkBatchSizes(listToCheck, BATCH_SIZE);
  }

  private static <K> boolean checkBatchSizes(
      Iterable<KV<K, Iterable<String>>> listToCheck, int batchSize) {
    for (KV<?, Iterable<String>> element : listToCheck) {
      // number of elements should be less than or equal to the batch size
      if (Iterables.size(element.getValue()) > batchSize) {
        return false;
      }
    }
    return true;
  }

  private static <K> boolean checkBatchByteSizes(Iterable<KV<K, Iterable<String>>> listToCheck) {
    return checkBatchByteSizes(
        listToCheck,
        s -> {
          try {
            return StringUtf8Coder.of().getEncodedElementByteSize(s);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  private static <K> boolean checkBatchByteSizes(
      Iterable<KV<K, Iterable<String>>> listToCheck,
      SerializableFunction<String, Long> getElementByteSizeFn) {
    for (KV<?, Iterable<String>> element : listToCheck) {
      List<String> batchElements = Lists.newArrayList(element.getValue());
      if (batchElements.size() == 1) {
        // if we have a single element that is over the batch size byte limit, we can't do anything
        // than to fire it as a 1-element batch
        continue;
      }
      long byteSize = 0;
      for (String str : batchElements) {
        try {
          byteSize += getElementByteSizeFn.apply(str);
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
        // size of elements should be less than or equal to the batch size
        if (byteSize > BATCH_SIZE_BYTES) {
          return false;
        }
      }
    }
    return true;
  }

  private static void replace(Pipeline p) {
    p.replaceAll(PreBatchedGroupIntoBatches.overrides(p.getOptions(), output -> {}));
  }

  private void enablePreBatching() {
    ExperimentalOptions.addExperiment(
        pipeline.getOptions().as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
  }

  private void enablePreBatching(long maxInBundleBufferBytes) {
    ExperimentalOptions.addExperiment(
        pipeline.getOptions().as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT + "=" + maxInBundleBufferBytes);
  }

  @Test
  public void testResolvePreBatchingExperimentAndDisplayData() {
    assertEquals(0L, PreBatchedGroupIntoBatches.resolveMaxInBundleBufferBytes(null));
    assertEquals(
        0L,
        PreBatchedGroupIntoBatches.resolveMaxInBundleBufferBytes(PipelineOptionsFactory.create()));

    PipelineOptions defaultCapOptions = PipelineOptionsFactory.create();
    ExperimentalOptions.addExperiment(
        defaultCapOptions.as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
    assertEquals(
        PreBatchedGroupIntoBatches.DEFAULT_MAX_IN_BUNDLE_BUFFER_BYTES,
        PreBatchedGroupIntoBatches.resolveMaxInBundleBufferBytes(defaultCapOptions));

    PipelineOptions customCapOptions = PipelineOptionsFactory.create();
    ExperimentalOptions.addExperiment(
        customCapOptions.as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT + "=4096");
    assertEquals(4096L, PreBatchedGroupIntoBatches.resolveMaxInBundleBufferBytes(customCapOptions));

    PreBatchedGroupIntoBatches.PreBatchDoFn<String, String> fn =
        new PreBatchedGroupIntoBatches.PreBatchDoFn<>(
            4096L, StringUtf8Coder.of(), StringUtf8Coder.of());
    assertThat(DisplayData.from(fn), hasDisplayItem("maxInBundleBufferBytes", 4096L));

    for (String badValue : Arrays.asList("0", "-100", "notanumber")) {
      PipelineOptions invalidOptions = PipelineOptionsFactory.create();
      ExperimentalOptions.addExperiment(
          invalidOptions.as(ExperimentalOptions.class),
          PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT + "=" + badValue);
      assertThrows(
          IllegalArgumentException.class,
          () -> PreBatchedGroupIntoBatches.resolveMaxInBundleBufferBytes(invalidOptions));
    }
  }

  @Test
  public void testRejectConflictingNativeGroupIntoBatches() {
    Pipeline p = Pipeline.create();
    ExperimentalOptions options = p.getOptions().as(ExperimentalOptions.class);
    ExperimentalOptions.addExperiment(options, PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
    ExperimentalOptions.addExperiment(options, "use_runner_group_into_batches");
    IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> replace(p));
    assertTrue(error.getMessage().contains("use_runner_group_into_batches"));
  }

  @Test
  public void testDefaultExpansionUnchangedForUpdateCompatibility() {
    Pipeline defaultPipeline = Pipeline.create();
    defaultPipeline.apply(Create.of(KV.of("k", "v"))).apply("GIB", GroupIntoBatches.ofSize(5));

    List<String> defaultStepNames = new ArrayList<>();
    replace(defaultPipeline);
    defaultPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName().startsWith("GIB/")) {
              defaultStepNames.add(node.getFullName());
            }
          }
        });
    assertEquals(1, defaultStepNames.size());
    assertFalse(
        "Default expansion must not include PreBatch step",
        defaultStepNames.stream().anyMatch(name -> name.contains("PreBatch")));

    Pipeline preBatchedPipeline = Pipeline.create();
    ExperimentalOptions.addExperiment(
        preBatchedPipeline.getOptions().as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
    preBatchedPipeline.apply(Create.of(KV.of("k", "v"))).apply("GIB", GroupIntoBatches.ofSize(5));

    List<String> preBatchedStepNames = new ArrayList<>();
    List<Coder<?>> preBatchOutputCoders = new ArrayList<>();
    replace(preBatchedPipeline);
    preBatchedPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName().startsWith("GIB/")) {
              preBatchedStepNames.add(node.getFullName());
              if (node.getFullName().startsWith("GIB/PreBatch/")) {
                node.getOutputs().values().forEach(p -> preBatchOutputCoders.add(p.getCoder()));
              }
            }
          }
        });
    assertEquals(2, preBatchedStepNames.size());
    assertTrue(preBatchedStepNames.stream().anyMatch(name -> name.contains("PreBatch")));
    assertEquals(
        Collections.singletonList(
            KvCoder.of(StringUtf8Coder.of(), ListCoder.of(ByteArrayCoder.of()))),
        preBatchOutputCoders);
  }

  @Test
  public void testMultiWindowDisablesPreBatching() {
    Pipeline overlappingPipeline = Pipeline.create();
    ExperimentalOptions.addExperiment(
        overlappingPipeline.getOptions().as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
    overlappingPipeline
        .apply(Create.of(KV.of("k", "v")))
        .apply(
            Window.into(
                SlidingWindows.of(Duration.standardSeconds(10)).every(Duration.standardSeconds(5))))
        .apply("GIB", GroupIntoBatches.ofSize(5));

    List<String> overlappingSteps = new ArrayList<>();
    replace(overlappingPipeline);
    overlappingPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName().startsWith("GIB/")) {
              overlappingSteps.add(node.getFullName());
            }
          }
        });
    assertEquals(1, overlappingSteps.size());
    assertFalse(
        "Overlapping sliding windows must fall back to non-pre-batched GroupIntoBatches",
        overlappingSteps.stream().anyMatch(name -> name.contains("PreBatch")));

    Pipeline nonOverlappingPipeline = Pipeline.create();
    ExperimentalOptions.addExperiment(
        nonOverlappingPipeline.getOptions().as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
    nonOverlappingPipeline
        .apply(Create.of(KV.of("k", "v")))
        .apply(
            Window.into(
                SlidingWindows.of(Duration.standardSeconds(5)).every(Duration.standardSeconds(5))))
        .apply("GIB", GroupIntoBatches.ofSize(5));

    List<String> nonOverlappingSteps = new ArrayList<>();
    replace(nonOverlappingPipeline);
    nonOverlappingPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName().startsWith("GIB/")) {
              nonOverlappingSteps.add(node.getFullName());
            }
          }
        });
    assertEquals(2, nonOverlappingSteps.size());
    assertTrue(nonOverlappingSteps.stream().anyMatch(name -> name.contains("PreBatch")));

    Pipeline mergingPipeline = Pipeline.create();
    ExperimentalOptions.addExperiment(
        mergingPipeline.getOptions().as(ExperimentalOptions.class),
        PreBatchedGroupIntoBatches.PRE_BATCHING_EXPERIMENT);
    mergingPipeline
        .apply(Create.of(KV.of("k", "v")))
        .apply(Window.into(Sessions.withGapDuration(Duration.standardSeconds(10))))
        .apply("GIB", GroupIntoBatches.ofSize(5));

    List<String> mergingSteps = new ArrayList<>();
    replace(mergingPipeline);
    mergingPipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getFullName().startsWith("GIB/")) {
              mergingSteps.add(node.getFullName());
            }
          }
        });
    assertEquals(1, mergingSteps.size());
    assertFalse(
        "Merging windows must fall back to non-pre-batched GroupIntoBatches",
        mergingSteps.stream().anyMatch(name -> name.contains("PreBatch")));
  }

  private static List<String> decodeStrings(List<byte[]> encodedList) throws Exception {
    List<String> decoded = new ArrayList<>(encodedList.size());
    for (byte[] bytes : encodedList) {
      decoded.add(
          CoderUtils.decodeFromByteArray(StringUtf8Coder.of(), bytes, Coder.Context.NESTED));
    }
    return decoded;
  }

  @Test
  public void testPreBatchDoFnMidBundleFlushWindowAndMinTimestamp() throws Exception {
    // StringUtf8Coder nested encoded size includes a 1-byte varint length prefix:
    // "123456" -> 7B, "abc" -> 4B (total 11B < 12B), "789012" -> 7B (total 18B >= 12B),
    // triggering a mid-bundle FIFO flush of the oldest key (k1) while preserving minTimestamp and
    // window.
    PreBatchedGroupIntoBatches.PreBatchDoFn<String, String> fn =
        new PreBatchedGroupIntoBatches.PreBatchDoFn<>(
            12L, StringUtf8Coder.of(), StringUtf8Coder.of());
    fn.setup();
    fn.startBundle();

    List<WindowedValue<KV<String, List<byte[]>>>> midBundleOutputs = new ArrayList<>();
    DoFn.OutputReceiver<KV<String, List<byte[]>>> out =
        new DoFn.OutputReceiver<KV<String, List<byte[]>>>() {
          @Override
          public OutputBuilder<KV<String, List<byte[]>>> builder(KV<String, List<byte[]>> value) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void outputWindowedValue(
              KV<String, List<byte[]>> output,
              Instant timestamp,
              Collection<? extends BoundedWindow> windows,
              PaneInfo paneInfo) {
            midBundleOutputs.add(WindowedValues.of(output, timestamp, windows, paneInfo));
          }
        };

    BoundedWindow w1 = new IntervalWindow(new Instant(0), new Instant(10_000));
    BoundedWindow w2 = new IntervalWindow(new Instant(10_000), new Instant(20_000));

    // Out-of-order timestamps for k1 in w1: 5s then 2s -> minTimestamp should be 2s.
    fn.processElement(KV.of("k1", "123456"), new Instant(5_000), w1, out);
    assertEquals(0, midBundleOutputs.size());
    // Distinct key k2 in w2 (4B -> total 11B < 12B)
    fn.processElement(KV.of("k2", "abc"), new Instant(12_000), w2, out);
    assertEquals(0, midBundleOutputs.size());
    // Second element for k1 in w1 (7B -> total 18B >= 12B) -> flushes oldest (k1)
    fn.processElement(KV.of("k1", "789012"), new Instant(2_000), w1, out);
    assertEquals(1, midBundleOutputs.size());

    WindowedValue<KV<String, List<byte[]>>> flushed = midBundleOutputs.get(0);
    assertEquals("k1", flushed.getValue().getKey());
    assertEquals(Arrays.asList("123456", "789012"), decodeStrings(flushed.getValue().getValue()));
    assertEquals(new Instant(2_000), flushed.getTimestamp());
    assertEquals(Collections.singletonList(w1), new ArrayList<>(flushed.getWindows()));
    assertEquals(PaneInfo.NO_FIRING, flushed.getPaneInfo());

    // Add same key k1 in w1 after flush -> buffered in a fresh list until finishBundle.
    fn.processElement(KV.of("k1", "xy"), new Instant(7_000), w1, out);
    assertEquals(1, midBundleOutputs.size());

    // FinishBundle flushes remaining buffered lists (k2 in w2, k1 in w1).
    List<WindowedValue<KV<String, List<byte[]>>>> finishOutputs = new ArrayList<>();
    DoFn<KV<String, String>, KV<String, List<byte[]>>> baseFn = fn;
    DoFn<KV<String, String>, KV<String, List<byte[]>>>.FinishBundleContext finishCtx =
        baseFn.new FinishBundleContext() {
          @Override
          public PipelineOptions getPipelineOptions() {
            return PipelineOptionsFactory.create();
          }

          @Override
          public void output(
              KV<String, List<byte[]>> output, Instant timestamp, BoundedWindow window) {
            finishOutputs.add(WindowedValues.of(output, timestamp, window, PaneInfo.NO_FIRING));
          }

          @Override
          public <T> void output(
              TupleTag<T> tag, T output, Instant timestamp, BoundedWindow window) {
            throw new UnsupportedOperationException();
          }
        };
    fn.finishBundle(finishCtx);

    assertEquals(2, finishOutputs.size());
    assertEquals("k2", finishOutputs.get(0).getValue().getKey());
    assertEquals(
        Collections.singletonList("abc"),
        decodeStrings(finishOutputs.get(0).getValue().getValue()));
    assertEquals(new Instant(12_000), finishOutputs.get(0).getTimestamp());
    assertEquals(Collections.singletonList(w2), new ArrayList<>(finishOutputs.get(0).getWindows()));

    assertEquals("k1", finishOutputs.get(1).getValue().getKey());
    assertEquals(
        Collections.singletonList("xy"), decodeStrings(finishOutputs.get(1).getValue().getValue()));
    assertEquals(new Instant(7_000), finishOutputs.get(1).getTimestamp());
    assertEquals(Collections.singletonList(w1), new ArrayList<>(finishOutputs.get(1).getWindows()));

    // Verify nothing is retained across bundles.
    finishOutputs.clear();
    fn.finishBundle(finishCtx);
    assertEquals(0, finishOutputs.size());
    fn.teardown();
  }

  @Test
  public void testPreBatchDoFnPerKeyCapFlushesSingleKeyEarly() throws Exception {
    // Total cap is 100B, per-key cap is 10B.
    // k1 gets "abc" (4B) -> buffered; k2 gets "12345" (6B) -> buffered (total 10B < 100B);
    // k2 gets "67890" (6B) -> k2 hits 12B >= 10B per-key cap -> flushes k2 only while k1 stays
    // buffered until finishBundle.
    PreBatchedGroupIntoBatches.PreBatchDoFn<String, String> fn =
        new PreBatchedGroupIntoBatches.PreBatchDoFn<>(
            100L, 10L, StringUtf8Coder.of(), StringUtf8Coder.of());
    assertThat(DisplayData.from(fn), hasDisplayItem("maxPerKeyBufferBytes", 10L));
    fn.setup();
    fn.startBundle();

    List<WindowedValue<KV<String, List<byte[]>>>> midBundleOutputs = new ArrayList<>();
    DoFn.OutputReceiver<KV<String, List<byte[]>>> out =
        new DoFn.OutputReceiver<KV<String, List<byte[]>>>() {
          @Override
          public OutputBuilder<KV<String, List<byte[]>>> builder(KV<String, List<byte[]>> value) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void outputWindowedValue(
              KV<String, List<byte[]>> output,
              Instant timestamp,
              Collection<? extends BoundedWindow> windows,
              PaneInfo paneInfo) {
            midBundleOutputs.add(WindowedValues.of(output, timestamp, windows, paneInfo));
          }
        };

    BoundedWindow w = new IntervalWindow(new Instant(0), new Instant(10_000));
    fn.processElement(KV.of("k1", "abc"), new Instant(1_000), w, out);
    fn.processElement(KV.of("k2", "12345"), new Instant(5_000), w, out);
    assertEquals(0, midBundleOutputs.size());

    fn.processElement(KV.of("k2", "67890"), new Instant(3_000), w, out);
    assertEquals(1, midBundleOutputs.size());
    assertEquals("k2", midBundleOutputs.get(0).getValue().getKey());
    assertEquals(
        Arrays.asList("12345", "67890"),
        decodeStrings(midBundleOutputs.get(0).getValue().getValue()));
    assertEquals(new Instant(3_000), midBundleOutputs.get(0).getTimestamp());

    List<WindowedValue<KV<String, List<byte[]>>>> finishOutputs = new ArrayList<>();
    DoFn<KV<String, String>, KV<String, List<byte[]>>> baseFn = fn;
    DoFn<KV<String, String>, KV<String, List<byte[]>>>.FinishBundleContext finishCtx =
        baseFn.new FinishBundleContext() {
          @Override
          public PipelineOptions getPipelineOptions() {
            return PipelineOptionsFactory.create();
          }

          @Override
          public void output(
              KV<String, List<byte[]>> output, Instant timestamp, BoundedWindow window) {
            finishOutputs.add(WindowedValues.of(output, timestamp, window, PaneInfo.NO_FIRING));
          }

          @Override
          public <T> void output(
              TupleTag<T> tag, T output, Instant timestamp, BoundedWindow window) {
            throw new UnsupportedOperationException();
          }
        };
    fn.finishBundle(finishCtx);

    assertEquals(1, finishOutputs.size());
    assertEquals("k1", finishOutputs.get(0).getValue().getKey());
    assertEquals(
        Collections.singletonList("abc"),
        decodeStrings(finishOutputs.get(0).getValue().getValue()));
    fn.teardown();
  }

  @Test
  public void testInGlobalWindowBatchSizeCountWithPreBatching() {
    enablePreBatching();
    PCollection<KV<String, Iterable<String>>> collection =
        pipeline
            .apply("Input data", Create.of(data))
            .apply(GroupIntoBatches.ofSize(BATCH_SIZE))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));
    List<String> expected = data.stream().map(KV::getValue).sorted().collect(Collectors.toList());
    PAssert.that("Incorrect batch size or elements", collection)
        .satisfies(
            input -> {
              assertTrue(checkBatchSizes(input));
              List<String> actual = new ArrayList<>();
              for (KV<String, Iterable<String>> kv : input) {
                assertEquals("key", kv.getKey());
                Iterables.addAll(actual, kv.getValue());
              }
              Collections.sort(actual);
              assertEquals(expected, actual);
              return null;
            });
    PAssert.thatSingleton("Incorrect collection size", collection.apply("Count", Count.globally()))
        .isEqualTo(EVEN_NUM_ELEMENTS / BATCH_SIZE);
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testWithUnevenBatchesWithPreBatching() {
    enablePreBatching();
    List<KV<String, String>> oddData = createTestData(ODD_NUM_ELEMENTS);
    PCollection<KV<String, Iterable<String>>> collection =
        pipeline
            .apply("Input data", Create.of(oddData))
            .apply(GroupIntoBatches.ofSize(BATCH_SIZE))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));

    PAssert.that("Incorrect batch size in one or more elements", collection)
        .satisfies(
            input -> {
              assertTrue(checkBatchSizes(input));
              List<String> actual = new ArrayList<>();
              for (KV<String, Iterable<String>> kv : input) {
                Iterables.addAll(actual, kv.getValue());
              }
              assertEquals(ODD_NUM_ELEMENTS, actual.size());
              return null;
            });
    PAssert.thatSingleton("Incorrect collection size", collection.apply("Count", Count.globally()))
        .isEqualTo((ODD_NUM_ELEMENTS + BATCH_SIZE - 1) / BATCH_SIZE);
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testInGlobalWindowBatchSizeByteSizeWithPreBatching() {
    enablePreBatching();
    PCollection<KV<String, Iterable<String>>> collection =
        pipeline
            .apply("Input data", Create.of(data))
            .apply(GroupIntoBatches.ofByteSize(BATCH_SIZE_BYTES))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));
    PAssert.that("Incorrect batch byte size in one or more elements", collection)
        .satisfies(
            input -> {
              assertTrue(checkBatchByteSizes(input));
              List<String> actual = new ArrayList<>();
              for (KV<String, Iterable<String>> kv : input) {
                Iterables.addAll(actual, kv.getValue());
              }
              assertEquals(EVEN_NUM_ELEMENTS, actual.size());
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testInGlobalWindowBatchSizeByteSizeFnWithPreBatching() {
    enablePreBatching();
    SerializableFunction<String, Long> getElementByteSizeFn =
        s -> {
          try {
            return 2 * StringUtf8Coder.of().getEncodedElementByteSize(s);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        };

    TestStream.Builder<KV<String, String>> streamBuilder =
        TestStream.create(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .advanceWatermarkTo(Instant.EPOCH);

    long offset = 0L;
    for (KV<String, String> kv : data) {
      streamBuilder =
          streamBuilder.addElements(
              TimestampedValue.of(kv, Instant.EPOCH.plus(Duration.standardSeconds(offset))));
      offset++;
    }

    TestStream<KV<String, String>> stream = streamBuilder.advanceWatermarkToInfinity();

    PCollection<KV<String, Iterable<String>>> collection =
        pipeline
            .apply("Input data", stream)
            .apply(GroupIntoBatches.ofByteSize(BATCH_SIZE_BYTES, getElementByteSizeFn))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));
    PAssert.that("Incorrect batch size in one or more elements", collection)
        .satisfies(
            input -> {
              assertTrue(checkBatchByteSizes(input, getElementByteSizeFn));
              assertEquals("Invalid batch count", 9L, Iterables.size(input));
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @SuppressWarnings("InlineMeInliner")
  @Test
  public void testMultipleLimitsAtOnceWithPreBatching() {
    enablePreBatching();
    List<KV<String, String>> dataToUse =
        Lists.newArrayList(
                "a-1",
                "a-2",
                "b-3" + Strings.repeat("-", 100),
                "c-4",
                "c-5",
                "c-6",
                "c-7",
                "c-8",
                "d-9")
            .stream()
            .map(s -> KV.of("key", s))
            .collect(Collectors.toList());

    // Emit all elements in a single TestStream event so PreBatchDoFn groups them into one list,
    // exercising boundary-crossing splitting inside PreBatchedGroupIntoBatchesDoFn.
    List<TimestampedValue<KV<String, String>>> timestamped = new ArrayList<>();
    long offset = 0L;
    for (KV<String, String> kv : dataToUse) {
      timestamped.add(
          TimestampedValue.of(kv, Instant.EPOCH.plus(Duration.standardSeconds(offset))));
      offset++;
    }
    TestStream<KV<String, String>> stream =
        TestStream.fromRawEvents(
            KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()),
            Arrays.asList(
                WatermarkEvent.advanceTo(Instant.EPOCH),
                ElementEvent.add(timestamped),
                WatermarkEvent.advanceTo(BoundedWindow.TIMESTAMP_MAX_VALUE)));

    PCollection<KV<String, Iterable<String>>> collection =
        pipeline
            .apply("Input data", stream)
            .apply(
                GroupIntoBatches.<String, String>ofSize(BATCH_SIZE).withByteSize(BATCH_SIZE_BYTES))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));
    PAssert.that("Incorrect batch size in one or more elements", collection)
        .satisfies(
            input -> {
              assertTrue(checkBatchSizes(input));
              assertTrue(checkBatchByteSizes(input));
              for (KV<String, Iterable<String>> element : input) {
                Set<String> batchPrefixes =
                    Streams.stream(element.getValue())
                        .map(s -> Iterables.get(Splitter.on('-').split(s), 0))
                        .collect(Collectors.toSet());
                assertEquals("Found invalid batching: " + input, 1, batchPrefixes.size());
              }
              assertEquals(
                  Lists.newArrayList(2, 1, 5, 1),
                  Streams.stream(input)
                      .map(KV::getValue)
                      .map(Iterables::size)
                      .collect(Collectors.toList()));
              return null;
            });

    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testWithShardedKeyInGlobalWindowWithPreBatching() {
    enablePreBatching(256L);
    int numElements = 1000;
    int batchSize = 5;
    PCollection<KV<ShardedKey<String>, Iterable<String>>> collection =
        pipeline
            .apply("Input data", Create.of(createTestData(numElements)))
            .apply(GroupIntoBatches.<String, String>ofSize(batchSize).withShardedKey())
            .setCoder(
                KvCoder.of(
                    ShardedKey.Coder.of(StringUtf8Coder.of()),
                    IterableCoder.of(StringUtf8Coder.of())));
    PAssert.that("Incorrect batch size or element conservation", collection)
        .satisfies(
            input -> {
              assertTrue(checkBatchSizes(input, batchSize));
              int total = 0;
              for (KV<ShardedKey<String>, Iterable<String>> kv : input) {
                assertEquals("key", kv.getKey().getKey());
                total += Iterables.size(kv.getValue());
              }
              assertEquals(numElements, total);
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testInStreamingModeWithPreBatching() {
    enablePreBatching();
    int timestampInterval = 1;
    Instant startInstant = new Instant(0L);
    TestStream.Builder<KV<String, String>> streamBuilder =
        TestStream.create(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .advanceWatermarkTo(startInstant);
    long offset = 0L;
    for (KV<String, String> element : data) {
      streamBuilder =
          streamBuilder.addElements(
              TimestampedValue.of(
                  element,
                  startInstant.plus(Duration.standardSeconds(offset * timestampInterval))));
      offset++;
    }
    final long windowDuration = 6;
    TestStream<KV<String, String>> stream =
        streamBuilder
            .advanceWatermarkTo(startInstant.plus(Duration.standardSeconds(windowDuration - 1)))
            .advanceWatermarkTo(startInstant.plus(Duration.standardSeconds(windowDuration + 1)))
            .advanceWatermarkTo(startInstant.plus(Duration.standardSeconds(EVEN_NUM_ELEMENTS)))
            .advanceWatermarkToInfinity();

    PCollection<KV<String, Iterable<String>>> outputCollection =
        pipeline
            .apply(stream)
            .apply(
                Window.<KV<String, String>>into(
                        FixedWindows.of(Duration.standardSeconds(windowDuration)))
                    .withAllowedLateness(Duration.millis(ALLOWED_LATENESS)))
            .apply(GroupIntoBatches.ofSize(BATCH_SIZE))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));

    PCollection<KV<String, Long>> countOutput =
        outputCollection.apply("Count elements in windows", Count.perKey());

    PAssert.that("Wrong number of elements in windows", countOutput)
        .satisfies(
            input -> {
              Iterator<KV<String, Long>> inputIterator = input.iterator();
              assertEquals(2L, (long) inputIterator.next().getValue());
              assertEquals(1L, (long) inputIterator.next().getValue());
              return null;
            });

    PAssert.that("Incorrect output batches", outputCollection)
        .satisfies(
            input -> {
              Iterator<KV<String, Iterable<String>>> inputIterator = input.iterator();
              assertEquals(5, Iterables.size(inputIterator.next().getValue()));
              assertEquals(1, Iterables.size(inputIterator.next().getValue()));
              assertEquals(4, Iterables.size(inputIterator.next().getValue()));
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testBufferingTimerInFixedWindowWithPreBatching() {
    enablePreBatching();
    final Duration windowDuration = Duration.standardSeconds(4);
    final Duration maxBufferingDuration = Duration.standardSeconds(5);

    Instant startInstant = new Instant(0L);
    TestStream.Builder<KV<String, String>> streamBuilder =
        TestStream.create(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .advanceWatermarkTo(startInstant);
    long offset = 0L;
    for (KV<String, String> element : data) {
      streamBuilder =
          streamBuilder
              .addElements(
                  TimestampedValue.of(element, startInstant.plus(Duration.standardSeconds(offset))))
              .advanceProcessingTime(Duration.standardSeconds(2));
      offset++;
    }

    TestStream<KV<String, String>> stream =
        streamBuilder
            .advanceWatermarkTo(startInstant.plus(Duration.standardSeconds(EVEN_NUM_ELEMENTS)))
            .advanceWatermarkToInfinity();

    PCollection<KV<String, Iterable<String>>> outputCollection =
        pipeline
            .apply(stream)
            .apply(
                Window.<KV<String, String>>into(FixedWindows.of(windowDuration))
                    .withAllowedLateness(Duration.millis(ALLOWED_LATENESS)))
            .apply(
                GroupIntoBatches.<String, String>ofSize(BATCH_SIZE)
                    .withMaxBufferingDuration(maxBufferingDuration))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));

    PAssert.that("Incorrect output batches", outputCollection)
        .satisfies(
            input -> {
              List<Integer> sizes =
                  Streams.stream(input)
                      .map(kv -> Iterables.size(kv.getValue()))
                      .collect(Collectors.toList());
              assertEquals(Arrays.asList(3, 1, 3, 1, 2), sizes);
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testBufferingTimerInGlobalWindowWithPreBatching() {
    enablePreBatching();
    final Duration maxBufferingDuration = Duration.standardSeconds(5);

    Instant startInstant = new Instant(0L);
    long offset = 0L;
    List<Event<KV<String, String>>> events = new ArrayList<>();
    List<TimestampedValue<KV<String, String>>> elements1 = new ArrayList<>();
    for (KV<String, String> element : createTestData(EVEN_NUM_ELEMENTS / 2)) {
      elements1.add(
          TimestampedValue.of(element, startInstant.plus(Duration.standardSeconds(offset))));
      offset++;
    }
    events.add(ElementEvent.add(elements1));
    events.add(ProcessingTimeEvent.advanceBy(Duration.standardSeconds(100)));

    List<TimestampedValue<KV<String, String>>> elements2 = new ArrayList<>();
    for (KV<String, String> element : createTestData(EVEN_NUM_ELEMENTS / 2)) {
      elements2.add(
          TimestampedValue.of(element, startInstant.plus(Duration.standardSeconds(offset))));
      offset++;
    }
    events.add(ElementEvent.add(elements2));
    events.add(ProcessingTimeEvent.advanceBy(Duration.standardSeconds(100)));
    events.add(
        WatermarkEvent.advanceTo(startInstant.plus(Duration.standardSeconds(EVEN_NUM_ELEMENTS))));
    TestStream<KV<String, String>> stream =
        TestStream.fromRawEvents(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()), events);

    PCollection<KV<String, Iterable<String>>> outputCollection =
        pipeline
            .apply(stream)
            .apply(
                Window.<KV<String, String>>into(new GlobalWindows())
                    .triggering(Repeatedly.forever(AfterPane.elementCountAtLeast(2)))
                    .discardingFiredPanes())
            .apply(
                GroupIntoBatches.<String, String>ofSize(EVEN_NUM_ELEMENTS + 5)
                    .withMaxBufferingDuration(maxBufferingDuration))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(StringUtf8Coder.of())));

    PAssert.that("Incorrect output batches", outputCollection)
        .satisfies(
            input -> {
              Iterator<KV<String, Iterable<String>>> inputIterator = input.iterator();
              assertEquals(EVEN_NUM_ELEMENTS / 2, Iterables.size(inputIterator.next().getValue()));
              assertEquals(EVEN_NUM_ELEMENTS / 2, Iterables.size(inputIterator.next().getValue()));
              assertFalse(inputIterator.hasNext());
              return null;
            });

    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testOutOfOrderTimestampsInBatchWithPreBatching() {
    enablePreBatching();
    Instant baseTs = new Instant(0L);
    TestStream<KV<String, String>> stream =
        TestStream.create(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
            .advanceWatermarkTo(baseTs)
            .addElements(
                TimestampedValue.of(
                    KV.of("key", "val1"), baseTs.plus(Duration.standardSeconds(10))),
                TimestampedValue.of(KV.of("key", "val2"), baseTs.plus(Duration.standardSeconds(2))))
            .advanceWatermarkTo(baseTs.plus(Duration.standardSeconds(7)))
            .advanceWatermarkToInfinity();

    PCollection<KV<String, Iterable<String>>> output =
        pipeline
            .apply(stream)
            .apply(GroupIntoBatches.ofSize(3))
            .apply(Window.into(FixedWindows.of(Duration.standardSeconds(5))))
            .apply(
                ParDo.of(
                    new DoFn<KV<String, Iterable<String>>, KV<String, String>>() {
                      @ProcessElement
                      public void processElement(
                          @Element KV<String, Iterable<String>> element,
                          OutputReceiver<KV<String, String>> receiver) {
                        receiver.output(KV.of(element.getKey(), "val"));
                      }
                    }))
            .apply(GroupByKey.create());

    PAssert.that(output)
        .satisfies(
            iterable -> {
              assertTrue(
                  "Expected output from GroupByKey but was dropped as late data",
                  iterable.iterator().hasNext());
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testPreBatchingWithByteArrayKeysAndSmallBufferCap() {
    enablePreBatching(24L);
    // Verifies structural key equality (byte[] does not implement value-based equals/hashCode)
    // and mid-bundle buffer cap flushes across multiple keys with zero drops or duplicates.
    List<KV<byte[], String>> inputs = new ArrayList<>();
    for (int i = 0; i < 60; i++) {
      byte[] key = ("k-" + (i % 3)).getBytes(StandardCharsets.UTF_8);
      inputs.add(KV.of(key, "val-" + i));
    }
    PCollection<KV<byte[], Iterable<String>>> output =
        pipeline
            .apply(
                Create.of(inputs).withCoder(KvCoder.of(ByteArrayCoder.of(), StringUtf8Coder.of())))
            .apply(GroupIntoBatches.ofSize(7));

    PAssert.that(output)
        .satisfies(
            batches -> {
              Map<String, List<String>> byKey = new HashMap<>();
              for (KV<byte[], Iterable<String>> kv : batches) {
                int size = Iterables.size(kv.getValue());
                assertTrue("Batch exceeded limit: " + size, size >= 1 && size <= 7);
                String k = new String(kv.getKey(), StandardCharsets.UTF_8);
                List<String> list = byKey.computeIfAbsent(k, ignored -> new ArrayList<>());
                Iterables.addAll(list, kv.getValue());
              }
              assertEquals(3, byKey.size());
              int total = 0;
              for (int k = 0; k < 3; k++) {
                List<String> vals = byKey.get("k-" + k);
                assertEquals(20, vals.size());
                total += vals.size();
              }
              assertEquals(60, total);
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }

  @Test
  public void testPreBatchingWithEmptyValues() {
    enablePreBatching(4L);
    List<KV<String, String>> inputs = new ArrayList<>();
    for (int i = 0; i < 25; i++) {
      inputs.add(KV.of("k", ""));
    }
    PCollection<KV<String, Iterable<String>>> output =
        pipeline.apply(Create.of(inputs)).apply(GroupIntoBatches.ofSize(5));

    PAssert.that(output)
        .satisfies(
            batches -> {
              int batchCount = 0;
              int total = 0;
              for (KV<String, Iterable<String>> kv : batches) {
                batchCount++;
                int size = Iterables.size(kv.getValue());
                assertEquals(5, size);
                total += size;
              }
              assertEquals(5, batchCount);
              assertEquals(25, total);
              return null;
            });
    replace(pipeline);
    pipeline.run();
  }
}
