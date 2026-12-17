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
package org.apache.beam.runners.spark;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.runners.fnexecution.provisioning.JobInfo;
import org.apache.beam.runners.spark.metrics.MetricsAccumulator;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Impulse;
import org.apache.beam.sdk.util.construction.PipelineOptionsTranslation;
import org.apache.beam.sdk.util.construction.PipelineTranslation;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link SparkPipelineRunner} DStream lifecycle and cleanup. */
@RunWith(JUnit4.class)
public class SparkPipelineRunnerTest {

  @ClassRule public static SparkContextRule contextRule = new SparkContextRule("local[2]");

  @Rule public ClearWatermarksRule clearWatermarksRule = new ClearWatermarksRule();

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @After
  public void tearDown() {
    MetricsAccumulator.clear();
  }

  private SparkPortableStreamingPipelineOptions createStreamingOptions(String checkpointDir) {
    SparkPortableStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkPortableStreamingPipelineOptions.class);
    options.setStreaming(true);
    options.setBatchIntervalMillis(100L);
    options.setStreamingTimeoutMs(250L);
    options.setCheckpointDir(checkpointDir);
    SparkContextOptions contextOptions = options.as(SparkContextOptions.class);
    contextOptions.setUsesProvidedSparkContext(true);
    contextOptions.setProvidedSparkContext(contextRule.getSparkContext());
    return options;
  }

  private static JobInfo createJobInfo(
      String jobId, SparkPortableStreamingPipelineOptions options) {
    return JobInfo.create(
        jobId, jobId, "retrieval-token", PipelineOptionsTranslation.toProto(options));
  }

  @Test
  public void testSequentialDStreamRunsPreserveProvidedSparkContextAndClearWatermarks()
      throws Exception {
    Pipeline pipeline = Pipeline.create();
    pipeline.apply(Impulse.create());
    RunnerApi.Pipeline proto = PipelineTranslation.toProto(pipeline);

    for (int i = 0; i < 2; i++) {
      SparkPortableStreamingPipelineOptions options =
          createStreamingOptions(temporaryFolder.newFolder("cp-seq-" + i).getAbsolutePath());
      new SparkPipelineRunner(options).run(proto, createJobInfo("seq-job-" + i, options));

      assertFalse(
          "Provided SparkContext must not be stopped by SparkPipelineRunner",
          contextRule.getSparkContext().sc().isStopped());
      assertFalse(GlobalWatermarkHolder.hasWatermarks());
      assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), is(0L));
    }
  }

  @Test
  public void testDStreamRunFailureClearsWatermarksAndPreservesProvidedSparkContext()
      throws Exception {
    Pipeline impulsePipeline = Pipeline.create();
    impulsePipeline.apply(Impulse.create());
    RunnerApi.Pipeline baseProto = PipelineTranslation.toProto(impulsePipeline);
    String impulseOutputId =
        baseProto.getComponents().getPcollectionsMap().keySet().iterator().next();
    RunnerApi.PCollection impulsePColl =
        baseProto.getComponents().getPcollectionsOrThrow(impulseOutputId);

    // Append an unknown runner transform consuming Impulse's output and producing an output
    // PCollection so GreedyPipelineFuser preserves it after Impulse, ensuring translateImpulse
    // registers a watermark AFTER the pre-run GlobalWatermarkHolder.clear() and BEFORE translation
    // fails, exercising the post-run finally cleanup.
    RunnerApi.Pipeline.Builder invalidBuilder = baseProto.toBuilder();
    invalidBuilder.addRootTransformIds("unknown");
    invalidBuilder
        .getComponentsBuilder()
        .putPcollections("unknown-out", impulsePColl)
        .putTransforms(
            "unknown",
            RunnerApi.PTransform.newBuilder()
                .setSpec(
                    RunnerApi.FunctionSpec.newBuilder()
                        .setUrn("beam:transform:unknown_test_urn:v1"))
                .putInputs("in", impulseOutputId)
                .putOutputs("out", "unknown-out")
                .build());
    RunnerApi.Pipeline invalidPipeline = invalidBuilder.build();

    SparkPortableStreamingPipelineOptions options =
        createStreamingOptions(temporaryFolder.newFolder("cp-fail").getAbsolutePath());
    assertThrows(
        RuntimeException.class,
        () ->
            new SparkPipelineRunner(options)
                .run(invalidPipeline, createJobInfo("fail-job", options)));

    assertFalse(
        "Provided SparkContext must not be stopped on failure",
        contextRule.getSparkContext().sc().isStopped());
    assertFalse(GlobalWatermarkHolder.hasWatermarks());
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), is(0L));
  }
}
