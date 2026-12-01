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
package org.apache.beam.fn.harness.jmh;

import static org.junit.Assert.assertTrue;

import org.apache.beam.fn.harness.jmh.StateAndSamplerBenchmark.BenchmarkState;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Smoke tests for {@link StateAndSamplerBenchmark}. */
@RunWith(JUnit4.class)
public class StateAndSamplerBenchmarkTest {

  @Test
  public void testAllBenchmarksExecute() throws Exception {
    StateAndSamplerBenchmark benchmark = new StateAndSamplerBenchmark();
    BenchmarkState state = new BenchmarkState();
    state.setUp();
    try {
      assertTrue(benchmark.bagUserStateClearAppendClose(state) > 0);
      for (int i = 0; i < 3; i++) {
        benchmark.bagUserStateAppendOnlyClose(state);
      }

      assertTrue(benchmark.multimapUserStateClearPutClose(state) > 0);
      for (int i = 0; i < 3; i++) {
        benchmark.multimapUserStateAppendRemoveClose(state);
      }

      assertTrue(benchmark.multimapSideInputBulkReadSmall(state) > 0);
      assertTrue(benchmark.multimapSideInputBulkReadLarge(state) > 0);
      assertTrue(benchmark.executionStateTrackerRepeatedReset(state) >= 0);
    } finally {
      state.tearDown();
    }
  }
}
