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
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.beam.runners.spark.util.GlobalWatermarkHolder;
import org.apache.beam.runners.spark.util.GlobalWatermarkHolder.SparkWatermarks;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.PipelineRunner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link TestSparkRunner} streaming failure cleanup. */
@RunWith(JUnit4.class)
public class TestSparkRunnerTest {

  @Rule public ClearWatermarksRule clearWatermarksRule = new ClearWatermarksRule();

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testStreamingFailureStopsResultClearsWatermarksAndPreservesPrimaryFailure()
      throws Exception {
    TestSparkPipelineOptions options = PipelineOptionsFactory.as(TestSparkPipelineOptions.class);
    options.setStreaming(true);
    options.setCheckpointDir(temporaryFolder.newFolder("cp-test").getAbsolutePath());
    options.setDeleteCheckpointDir(true);

    SparkPipelineResult mockResult = mock(SparkPipelineResult.class);
    when(mockResult.getState()).thenReturn(PipelineResult.State.RUNNING);
    RuntimeException primaryError = new RuntimeException("primary streaming failure");
    when(mockResult.waitUntilFinish(any())).thenThrow(primaryError);
    AssertionError stopError = new AssertionError("secondary stop failure");
    doThrow(stopError).when(mockResult).stop();

    PipelineRunner<SparkPipelineResult> stubDelegate =
        new PipelineRunner<SparkPipelineResult>() {
          @Override
          public SparkPipelineResult run(Pipeline p) {
            GlobalWatermarkHolder.add(
                1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));
            return mockResult;
          }
        };

    Pipeline pipeline = Pipeline.create(options);
    TestSparkRunner runner = new TestSparkRunner(options, stubDelegate);

    RuntimeException thrown = assertThrows(RuntimeException.class, () -> runner.run(pipeline));
    assertSame(primaryError, thrown);
    assertThat(thrown.getSuppressed().length, is(1));
    assertSame(stopError, thrown.getSuppressed()[0]);
    verify(mockResult).stop();
    assertFalse(GlobalWatermarkHolder.hasWatermarks());
    assertThat(GlobalWatermarkHolder.getLastWatermarkedBatchTime(), is(0L));
  }

  @Test
  public void testStreamingFailureSkipsStopWhenResultAlreadyStopped() throws Exception {
    TestSparkPipelineOptions options = PipelineOptionsFactory.as(TestSparkPipelineOptions.class);
    options.setStreaming(true);
    options.setCheckpointDir(temporaryFolder.newFolder("cp-stopped").getAbsolutePath());
    options.setDeleteCheckpointDir(true);

    SparkPipelineResult mockResult = mock(SparkPipelineResult.class);
    when(mockResult.getState()).thenReturn(PipelineResult.State.STOPPED);
    RuntimeException primaryError = new RuntimeException("already stopped failure");
    when(mockResult.waitUntilFinish(any())).thenThrow(primaryError);

    PipelineRunner<SparkPipelineResult> stubDelegate =
        new PipelineRunner<SparkPipelineResult>() {
          @Override
          public SparkPipelineResult run(Pipeline p) {
            GlobalWatermarkHolder.add(
                1, new SparkWatermarks(new Instant(0), new Instant(10), new Instant(0)));
            return mockResult;
          }
        };

    Pipeline pipeline = Pipeline.create(options);
    TestSparkRunner runner = new TestSparkRunner(options, stubDelegate);

    RuntimeException thrown = assertThrows(RuntimeException.class, () -> runner.run(pipeline));
    assertSame(primaryError, thrown);
    verify(mockResult, never()).stop();
    assertFalse(GlobalWatermarkHolder.hasWatermarks());
  }
}
