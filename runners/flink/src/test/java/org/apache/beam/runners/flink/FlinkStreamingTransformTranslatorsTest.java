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
package org.apache.beam.runners.flink;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.Iterables;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.beam.runners.flink.translation.wrappers.streaming.io.source.FlinkSource;
import org.apache.beam.runners.flink.translation.wrappers.streaming.io.source.FlinkSourceEnumeratorState;
import org.apache.beam.runners.flink.translation.wrappers.streaming.io.source.FlinkSourceSplit;
import org.apache.beam.runners.flink.translation.wrappers.streaming.io.source.SourceTestMetrics;
import org.apache.beam.runners.flink.translation.wrappers.streaming.io.source.bounded.FlinkBoundedSource;
import org.apache.beam.runners.flink.translation.wrappers.streaming.io.source.impulse.BeamImpulseSource;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.BoundedSource;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.io.UnboundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.runners.AppliedPTransform;
import org.apache.beam.sdk.transforms.Impulse;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.resourcehints.ResourceHints;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.SplittableParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PValues;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;

/** Tests for Flink streaming transform translators. */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
})
public class FlinkStreamingTransformTranslatorsTest {

  @Test
  public void readSourceTranslatorBoundedWithMaxParallelism() {

    final int maxParallelism = 6;
    final int parallelism = 2;

    SplittableParDo.PrimitiveBoundedRead<String> transform =
        new SplittableParDo.PrimitiveBoundedRead<>(
            Read.from(new TestBoundedSource(maxParallelism)));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    env.setMaxParallelism(maxParallelism);

    Object sourceTransform =
        applyReadSourceTransform(transform, PCollection.IsBounded.BOUNDED, env);

    FlinkBoundedSource<?> source =
        (FlinkBoundedSource<?>) ((SourceTransformation<?, ?, ?>) sourceTransform).getSource();

    assertEquals(maxParallelism, source.getNumSplits());
  }

  @Test
  public void readSourceTranslatorBoundedWithoutMaxParallelism() {

    final int parallelism = 2;

    SplittableParDo.PrimitiveBoundedRead<String> transform =
        new SplittableParDo.PrimitiveBoundedRead<>(Read.from(new TestBoundedSource(parallelism)));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);

    Object sourceTransform =
        applyReadSourceTransform(transform, PCollection.IsBounded.BOUNDED, env);

    FlinkBoundedSource<?> source =
        (FlinkBoundedSource<?>) ((SourceTransformation<?, ?, ?>) sourceTransform).getSource();

    assertEquals(parallelism, source.getNumSplits());
  }

  @Test
  public void readSourceTranslatorUnboundedWithMaxParallelism() {

    final int maxParallelism = 6;
    final int parallelism = 2;

    SplittableParDo.PrimitiveUnboundedRead<String> transform =
        new SplittableParDo.PrimitiveUnboundedRead<>(Read.from(new TestUnboundedSource()));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    env.setMaxParallelism(maxParallelism);

    OneInputTransformation<?, ?> sourceTransform =
        (OneInputTransformation)
            applyReadSourceTransform(transform, PCollection.IsBounded.UNBOUNDED, env);

    FlinkSource<?, ?> source =
        (FlinkSource<?, ?>)
            ((SourceTransformation<?, ?, ?>) Iterables.getOnlyElement(sourceTransform.getInputs()))
                .getSource();

    assertEquals(maxParallelism, source.getNumSplits());
  }

  @Test
  public void readSourceTranslatorUnboundedWithoutMaxParallelism() {

    final int parallelism = 2;

    SplittableParDo.PrimitiveUnboundedRead<String> transform =
        new SplittableParDo.PrimitiveUnboundedRead<>(Read.from(new TestUnboundedSource()));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);

    OneInputTransformation<?, ?> sourceTransform =
        (OneInputTransformation)
            applyReadSourceTransform(transform, PCollection.IsBounded.UNBOUNDED, env);

    FlinkSource<?, ?> source =
        (FlinkSource<?, ?>)
            ((SourceTransformation<?, ?, ?>) Iterables.getOnlyElement(sourceTransform.getInputs()))
                .getSource();

    assertEquals(parallelism, source.getNumSplits());
  }

  @Test
  public void impulseTranslatorBatchPropagatesPipelineOptions() {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setJobName("batch-impulse-options-test");

    Object sourceTransform =
        applyTransform(
            PTransformTranslation.IMPULSE_TRANSFORM_URN,
            Impulse.create(),
            ByteArrayCoder.of(),
            PCollection.IsBounded.BOUNDED,
            StreamExecutionEnvironment.getExecutionEnvironment(),
            options,
            false);

    FlinkBoundedSource<?> source =
        (FlinkBoundedSource<?>) ((SourceTransformation<?, ?, ?>) sourceTransform).getSource();
    PipelineOptions deserialized = SerializableUtils.clone(source).getPipelineOptions();

    assertEquals(options.getOptionsId(), deserialized.getOptionsId());
    assertEquals("batch-impulse-options-test", deserialized.getJobName());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void impulseTranslatorBatchIgnoresShutdownSourcesAfterIdleMs() throws Exception {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    options.setShutdownSourcesAfterIdleMs(Long.MAX_VALUE);

    Object sourceTransform =
        applyTransform(
            PTransformTranslation.IMPULSE_TRANSFORM_URN,
            Impulse.create(),
            ByteArrayCoder.of(),
            PCollection.IsBounded.BOUNDED,
            StreamExecutionEnvironment.getExecutionEnvironment(),
            options,
            false);

    FlinkBoundedSource<byte[]> source =
        SerializableUtils.clone(
            (FlinkBoundedSource<byte[]>)
                ((SourceTransformation<?, ?, ?>) sourceTransform).getSource());

    SourceReaderContext readerContext = mock(SourceReaderContext.class);
    when(readerContext.metricGroup()).thenReturn(new SourceTestMetrics.TestMetricGroup());
    ReaderOutput<WindowedValue<byte[]>> output = mock(ReaderOutput.class);

    try (SourceReader<WindowedValue<byte[]>, FlinkSourceSplit<byte[]>> reader =
        source.createReader(readerContext)) {
      reader.addSplits(
          Collections.singletonList(new FlinkSourceSplit<>(0, new BeamImpulseSource())));
      reader.notifyNoMoreSplits();

      assertEquals(InputStatus.MORE_AVAILABLE, reader.pollNext(output));
      verify(output).collect(any(), anyLong());
      assertEquals(InputStatus.END_OF_INPUT, reader.pollNext(output));
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void impulseTranslatorBatchEnumeratesSingleSplitAcrossAssignmentModes() throws Exception {
    for (long thresholdMb : new long[] {-1L, 0L, 64L}) {
      FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
      options.setSourceStaticSplitThresholdMb(thresholdMb);

      Object sourceTransform =
          applyTransform(
              PTransformTranslation.IMPULSE_TRANSFORM_URN,
              Impulse.create(),
              ByteArrayCoder.of(),
              PCollection.IsBounded.BOUNDED,
              StreamExecutionEnvironment.getExecutionEnvironment(),
              options,
              false);

      FlinkBoundedSource<byte[]> source =
          (FlinkBoundedSource<byte[]>)
              ((SourceTransformation<?, ?, ?>) sourceTransform).getSource();
      TestingSplitEnumeratorContext<FlinkSourceSplit<byte[]>> enumContext =
          new TestingSplitEnumeratorContext<>(2);

      try (SplitEnumerator<FlinkSourceSplit<byte[]>, FlinkSourceEnumeratorState<byte[]>>
          enumerator = source.createEnumerator(enumContext)) {
        enumerator.start();
        enumContext.getExecutorService().triggerAll();
        enumContext.registerReader(0, "reader-0");
        enumContext.registerReader(1, "reader-1");
        enumerator.addReader(0);
        enumerator.addReader(1);
        enumerator.handleSplitRequest(0, "reader-0");
        enumerator.handleSplitRequest(0, "reader-0");
        enumerator.handleSplitRequest(1, "reader-1");

        assertEquals(1, enumContext.getSplitAssignments().get(0).getAssignedSplits().size());
        assertTrue(enumContext.getSplitAssignments().get(0).hasReceivedNoMoreSplitsSignal());
        assertEquals(0, enumContext.getSplitAssignments().get(1).getAssignedSplits().size());
        assertTrue(enumContext.getSplitAssignments().get(1).hasReceivedNoMoreSplitsSignal());
      }
    }
  }

  private Object applyReadSourceTransform(
      PTransform<?, ?> transform, PCollection.IsBounded isBounded, StreamExecutionEnvironment env) {
    return applyTransform(
        PTransformTranslation.READ_TRANSFORM_URN,
        transform,
        StringUtf8Coder.of(),
        isBounded,
        env,
        PipelineOptionsFactory.create(),
        true);
  }

  private <T> Object applyTransform(
      String urn,
      PTransform<?, ?> transform,
      Coder<T> outputCoder,
      PCollection.IsBounded isBounded,
      StreamExecutionEnvironment env,
      PipelineOptions options,
      boolean streaming) {
    FlinkStreamingPipelineTranslator.StreamTransformTranslator<PTransform<?, ?>> translator =
        getTranslator(urn);
    FlinkStreamingTranslationContext ctx =
        new FlinkStreamingTranslationContext(env, options, streaming);

    Pipeline pipeline = Pipeline.create();
    PCollection<T> pc =
        PCollection.createPrimitiveOutputInternal(
            pipeline, WindowingStrategy.globalDefault(), isBounded, outputCoder);
    pc.setName("output");

    AppliedPTransform<?, ?, ?> appliedTransform =
        AppliedPTransform.of(
            "test-transform",
            Collections.emptyMap(),
            PValues.fullyExpand(Collections.singletonMap(new TupleTag<>(), pc)),
            transform,
            ResourceHints.create(),
            pipeline);

    ctx.setCurrentTransform(appliedTransform);
    translator.translateNode(transform, ctx);

    return ctx.getInputDataStream(pc).getTransformation();
  }

  @SuppressWarnings("unchecked")
  private FlinkStreamingPipelineTranslator.StreamTransformTranslator<PTransform<?, ?>>
      getTranslator(String urn) {
    PTransformTranslation.RawPTransform<?, ?> t = mock(PTransformTranslation.RawPTransform.class);
    when(t.getUrn()).thenReturn(urn);
    return (FlinkStreamingPipelineTranslator.StreamTransformTranslator<PTransform<?, ?>>)
        FlinkStreamingTransformTranslators.getTranslator(t);
  }

  /** {@link BoundedSource} for testing purposes of read transform translators. */
  private static class TestBoundedSource extends BoundedSource<String> {

    private final int bytes;

    private TestBoundedSource(int bytes) {
      this.bytes = bytes;
    }

    @Override
    public List<? extends BoundedSource<String>> split(
        long desiredBundleSizeBytes, PipelineOptions options) throws Exception {
      List<BoundedSource<String>> splits = new ArrayList<>();
      long remaining = bytes;
      while (remaining > 0) {
        remaining -= desiredBundleSizeBytes;
        splits.add(this);
      }
      return splits;
    }

    @Override
    public long getEstimatedSizeBytes(PipelineOptions options) throws Exception {
      return bytes;
    }

    @Override
    public BoundedReader<String> createReader(PipelineOptions options) throws IOException {
      return null;
    }

    @Override
    public Coder<String> getOutputCoder() {
      return StringUtf8Coder.of();
    }
  }

  /** {@link UnboundedSource} for testing purposes of read transform translators. */
  private static class TestUnboundedSource
      extends UnboundedSource<String, UnboundedSource.CheckpointMark> {

    @Override
    public List<? extends UnboundedSource<String, CheckpointMark>> split(
        int desiredNumSplits, PipelineOptions options) throws Exception {
      List<UnboundedSource<String, CheckpointMark>> splits = new ArrayList<>();
      for (int i = 0; i < desiredNumSplits; i++) {
        splits.add(this);
      }
      return splits;
    }

    @Override
    public UnboundedReader<String> createReader(
        PipelineOptions options, @Nullable CheckpointMark checkpointMark) throws IOException {
      return null;
    }

    @Override
    public Coder<CheckpointMark> getCheckpointMarkCoder() {
      return null;
    }
  }
}
