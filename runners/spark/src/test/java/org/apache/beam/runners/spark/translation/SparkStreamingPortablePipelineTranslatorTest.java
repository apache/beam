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
package org.apache.beam.runners.spark.translation;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.runners.fnexecution.provisioning.JobInfo;
import org.apache.beam.runners.spark.ClearWatermarksRule;
import org.apache.beam.runners.spark.SparkContextRule;
import org.apache.beam.runners.spark.SparkPortableStreamingPipelineOptions;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.SparkWatermarks;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.WatermarkAdvancingStreamingListener;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.Impulse;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.PipelineOptionsTranslation;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.apache.beam.sdk.util.construction.graph.PipelineNode;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.spark.streaming.Time;
import org.apache.spark.streaming.api.java.JavaBatchInfo;
import org.apache.spark.streaming.api.java.JavaStreamingListenerBatchCompleted;
import org.apache.spark.streaming.dstream.InputDStream;
import org.joda.time.Instant;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link SparkStreamingPortablePipelineTranslator}. */
@RunWith(JUnit4.class)
public class SparkStreamingPortablePipelineTranslatorTest {

  @ClassRule public static SparkContextRule contextRule = new SparkContextRule("local[2]");

  @Rule public ClearWatermarksRule clearWatermarksRule = new ClearWatermarksRule();

  private SparkStreamingTranslationContext createContext(
      SparkPortableStreamingPipelineOptions options) {
    SparkStreamingPortablePipelineTranslator translator =
        new SparkStreamingPortablePipelineTranslator();
    JobInfo jobInfo =
        JobInfo.create(
            "test-job-id",
            "test-job",
            "retrieval-token",
            PipelineOptionsTranslation.toProto(options));
    return translator.createTranslationContext(contextRule.getSparkContext(), options, jobInfo);
  }

  @Test
  public void testDefaultWatermarkSyncTimeoutOption() {
    SparkPortableStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkPortableStreamingPipelineOptions.class);
    assertThat(options.getWatermarkSyncTimeoutMs(), is(60_000L));
  }

  @Test
  public void testTranslateImpulseWiresWatermarkSyncAndTimeoutOption() {
    SparkPortableStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkPortableStreamingPipelineOptions.class);
    long timeoutMs = 450L;
    options.setWatermarkSyncTimeoutMs(timeoutMs);

    Pipeline pipeline = Pipeline.create();
    pipeline.apply(Impulse.create());
    RunnerApi.Pipeline proto = PipelineTranslation.toProto(pipeline);

    SparkStreamingTranslationContext context = createContext(options);
    new SparkStreamingPortablePipelineTranslator().translate(proto, context);

    assertTrue(GlobalWatermarkHolder.hasWatermarks());
    InputDStream<?>[] inputStreams = context.getStreamingContext().ssc().graph().getInputStreams();
    assertThat(inputStreams.length, is(1));
    assertThat(inputStreams[0], instanceOf(SingleEmitInputDStream.class));

    SingleEmitInputDStream<?> dstream = (SingleEmitInputDStream<?>) inputStreams[0];
    dstream.compute(new Time(1000L));

    long startNanos = System.nanoTime();
    dstream.compute(new Time(2000L));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertThat(elapsedMs, is(greaterThanOrEqualTo(timeoutMs - 50L)));
    assertThat(elapsedMs, is(lessThan(10_000L)));
  }

  @Test
  public void testTranslateImpulseHandlesNullWatermarkSyncTimeoutOption() throws Exception {
    SparkPortableStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkPortableStreamingPipelineOptions.class);
    options.setWatermarkSyncTimeoutMs(null);

    Pipeline pipeline = Pipeline.create();
    pipeline.apply(Impulse.create());
    RunnerApi.Pipeline proto = PipelineTranslation.toProto(pipeline);

    SparkStreamingTranslationContext context = createContext(options);
    new SparkStreamingPortablePipelineTranslator().translate(proto, context);

    SingleEmitInputDStream<?> dstream =
        (SingleEmitInputDStream<?>)
            context.getStreamingContext().ssc().graph().getInputStreams()[0];
    dstream.compute(new Time(1000L));

    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finished = new CountDownLatch(1);
    Thread worker =
        new Thread(
            () -> {
              started.countDown();
              dstream.compute(new Time(2000L));
              finished.countDown();
            });
    worker.start();
    try {
      assertTrue(started.await(5, TimeUnit.SECONDS));
      assertFalse(finished.await(150, TimeUnit.MILLISECONDS));

      JavaBatchInfo batchInfo = mock(JavaBatchInfo.class);
      when(batchInfo.batchTime()).thenReturn(new Time(1000L));
      JavaStreamingListenerBatchCompleted event = mock(JavaStreamingListenerBatchCompleted.class);
      when(event.batchInfo()).thenReturn(batchInfo);
      new WatermarkAdvancingStreamingListener().onBatchCompleted(event);

      assertTrue(finished.await(5, TimeUnit.SECONDS));
    } finally {
      worker.interrupt();
      worker.join(5000);
    }
  }

  @Test
  public void testTranslateEmptyFlattenDoesNotEnableWatermarkSync() {
    SparkPortableStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkPortableStreamingPipelineOptions.class);
    options.setWatermarkSyncTimeoutMs(5000L);

    Pipeline pipeline = Pipeline.create();
    PCollectionList.<String>empty(pipeline)
        .apply(Flatten.pCollections())
        .setCoder(StringUtf8Coder.of());
    RunnerApi.Pipeline proto = PipelineTranslation.toProto(pipeline);

    SparkStreamingTranslationContext context = createContext(options);
    new SparkStreamingPortablePipelineTranslator().translate(proto, context);

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    SingleEmitInputDStream<?> dstream =
        (SingleEmitInputDStream<?>)
            context.getStreamingContext().ssc().graph().getInputStreams()[0];
    dstream.compute(new Time(1000L));

    long startNanos = System.nanoTime();
    dstream.compute(new Time(2000L));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertThat(elapsedMs, is(lessThan(2_500L)));
    assertThat(GlobalWatermarkHolder.getLastTimedOutWatermarkBatchTime(), is(0L));
  }

  @Test
  public void testTranslateBoundedFlattenWiresWatermarkSyncAndTimeoutOption() {
    SparkPortableStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkPortableStreamingPipelineOptions.class);
    long timeoutMs = 450L;
    options.setWatermarkSyncTimeoutMs(timeoutMs);

    RunnerApi.PTransform flattenTransform =
        RunnerApi.PTransform.newBuilder()
            .setSpec(
                RunnerApi.FunctionSpec.newBuilder()
                    .setUrn(PTransformTranslation.FLATTEN_TRANSFORM_URN))
            .putInputs("in", "bounded-in")
            .putOutputs("out", "flatten-out")
            .build();
    RunnerApi.Pipeline proto =
        RunnerApi.Pipeline.newBuilder()
            .addRootTransformIds("flatten")
            .setComponents(
                RunnerApi.Components.newBuilder()
                    .putPcollections("bounded-in", RunnerApi.PCollection.getDefaultInstance())
                    .putPcollections("flatten-out", RunnerApi.PCollection.getDefaultInstance())
                    .putTransforms("flatten", flattenTransform))
            .build();

    SparkStreamingTranslationContext context = createContext(options);
    context.pushDataset(
        "bounded-in", new BoundedDataset<String>(context.getSparkContext().emptyRDD()));
    SparkStreamingPortablePipelineTranslator.translateFlatten(
        PipelineNode.pTransform("flatten", flattenTransform), proto, context);

    GlobalWatermarkHolder.add(
        1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));

    InputDStream<?>[] inputStreams = context.getStreamingContext().ssc().graph().getInputStreams();
    assertThat(inputStreams.length, is(1));
    assertThat(inputStreams[0], instanceOf(SingleEmitInputDStream.class));

    SingleEmitInputDStream<?> dstream = (SingleEmitInputDStream<?>) inputStreams[0];
    dstream.compute(new Time(1000L));

    long startNanos = System.nanoTime();
    dstream.compute(new Time(2000L));
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    assertThat(elapsedMs, is(greaterThanOrEqualTo(timeoutMs - 50L)));
    assertThat(elapsedMs, is(lessThan(10_000L)));
  }
}
