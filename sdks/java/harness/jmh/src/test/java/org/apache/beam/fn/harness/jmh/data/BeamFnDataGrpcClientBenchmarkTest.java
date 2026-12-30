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
package org.apache.beam.fn.harness.jmh.data;

import static org.junit.Assert.assertEquals;

import java.util.Arrays;
import java.util.Collection;
import org.apache.beam.fn.harness.jmh.data.BeamFnDataGrpcClientBenchmark.DataClientState;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Tests for {@link BeamFnDataGrpcClientBenchmark}. */
@RunWith(Parameterized.class)
public class BeamFnDataGrpcClientBenchmarkTest {

  @Parameterized.Parameter(0)
  public long outboundBufferSizeBytes;

  @Parameterized.Parameter(1)
  public int messageSizeBytes;

  @Parameterized.Parameter(2)
  public int elementsBeforeServerSleep;

  @Parameterized.Parameters(name = "buffer={0}, msgSize={1}, sleepEvery={2}")
  public static Collection<Object[]> parameters() {
    return Arrays.asList(
        new Object[][] {
          {0L, 1, 0},
          {104857600L, 1, 13},
          {0L, 1024, 13},
          {104857600L, 1024, 0},
          {0L, 1048576, 0},
          {104857600L, 1048576, 13},
        });
  }

  @Test
  public void testSendData() throws Exception {
    DataClientState state = new DataClientState();
    state.outboundBufferSizeBytes = outboundBufferSizeBytes;
    state.messageSizeBytes = messageSizeBytes;
    state.elementsBeforeServerSleep = elementsBeforeServerSleep;
    state.setUp();
    int numElements = 15;
    try {
      BeamFnDataGrpcClientBenchmark benchmark = new BeamFnDataGrpcClientBenchmark();
      for (int i = 0; i < numElements; i++) {
        benchmark.sendData(state);
      }
    } finally {
      state.tearDown();
    }
    assertEquals(numElements, state.serverService.getReceivedElements());
  }
}
