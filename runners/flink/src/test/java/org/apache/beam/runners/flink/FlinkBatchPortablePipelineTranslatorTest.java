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

import static org.apache.beam.runners.flink.FlinkPortablePipelineTranslatorTest.pipelineWithStableParDo;
import static org.apache.beam.runners.flink.FlinkPortablePipelineTranslatorTest.stages;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.is;

import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for {@link FlinkBatchPortablePipelineTranslator#prepareForTranslation}. The DataSet batch
 * translator only exists for Flink 1.x.
 */
@RunWith(JUnit4.class)
public class FlinkBatchPortablePipelineTranslatorTest {

  @Test
  public void keepsFusionBeforeStableInputByDefault() throws Exception {
    FlinkPipelineOptions options = FlinkPipelineOptions.defaults();
    assertThat(options.getBreakFusionBeforeStableInput(), is(true));

    RunnerApi.Pipeline fused =
        FlinkBatchPortablePipelineTranslator.createTranslator()
            .prepareForTranslation(pipelineWithStableParDo(), options);

    assertThat(
        stages(fused),
        containsInAnyOrder(
            containsInAnyOrder("Map/Map/ParMultiDo(Anonymous)", "Stable/ParMultiDo(Stable)")));
  }
}
