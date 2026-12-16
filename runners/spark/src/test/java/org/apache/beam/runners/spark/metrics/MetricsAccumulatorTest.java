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
package org.apache.beam.runners.spark.metrics;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.File;
import org.apache.beam.runners.spark.SparkContextRule;
import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.spark.streaming.api.java.JavaStreamingListenerBatchCompleted;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Tests for {@link MetricsAccumulator}. */
public class MetricsAccumulatorTest {

  @Rule public SparkContextRule contextRule = new SparkContextRule();
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @After
  public void tearDown() {
    MetricsAccumulator.clear();
  }

  @Test
  public void testClearResetsCheckpointState() throws Exception {
    File checkpointDir = temporaryFolder.newFolder("metrics-checkpoint");
    SparkPipelineOptions options = PipelineOptionsFactory.as(SparkPipelineOptions.class);
    options.setCheckpointDir(checkpointDir.getAbsolutePath());

    MetricsAccumulator.clear();
    MetricsAccumulator.init(options, contextRule.getSparkContext(), true);

    MetricsAccumulator.AccumulatorCheckpointingSparkListener listener =
        new MetricsAccumulator.AccumulatorCheckpointingSparkListener();
    JavaStreamingListenerBatchCompleted event = mock(JavaStreamingListenerBatchCompleted.class);
    listener.onBatchCompleted(event);

    File metricsCheckpointFile = new File(new File(checkpointDir, "beam-checkpoint"), "metrics");
    assertTrue("Expected metrics checkpoint file to be written", metricsCheckpointFile.exists());
    assertTrue(metricsCheckpointFile.delete());

    // After clear() and re-init with useCheckpoint=false, checkpoint() must not write to the
    // previous job's checkpoint directory.
    MetricsAccumulator.clear();
    MetricsAccumulator.init(options, contextRule.getSparkContext(), false);
    listener.onBatchCompleted(event);

    assertFalse(
        "Stale checkpointFilePath should have been cleared by MetricsAccumulator.clear()",
        metricsCheckpointFile.exists());
  }
}
