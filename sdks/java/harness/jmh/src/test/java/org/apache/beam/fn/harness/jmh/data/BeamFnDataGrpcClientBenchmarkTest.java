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
import static org.junit.Assert.assertNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.fn.harness.jmh.data.BeamFnDataGrpcClientBenchmark.DataClientState;
import org.apache.beam.fn.harness.jmh.data.BeamFnDataGrpcClientBenchmark.StreamState;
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
    StreamState streamState = new StreamState();
    streamState.setUp(state);
    int numElements = 15;
    try {
      BeamFnDataGrpcClientBenchmark benchmark = new BeamFnDataGrpcClientBenchmark();
      for (int i = 0; i < numElements; i++) {
        benchmark.sendData(state, streamState);
      }
    } finally {
      state.tearDown();
    }
    assertEquals(numElements, state.serverService.getReceivedElements());
  }

  @Test
  public void testSendDataMultipleStreams() throws Exception {
    DataClientState state = new DataClientState();
    state.outboundBufferSizeBytes = outboundBufferSizeBytes;
    state.messageSizeBytes = messageSizeBytes;
    state.elementsBeforeServerSleep = elementsBeforeServerSleep;
    state.setUp();
    int numStreams = 4;
    int numElementsPerStream = 15;
    AtomicReference<Throwable> errorRef = new AtomicReference<>();
    List<Thread> threads = new ArrayList<>();
    try {
      BeamFnDataGrpcClientBenchmark benchmark = new BeamFnDataGrpcClientBenchmark();
      for (int s = 0; s < numStreams; s++) {
        StreamState streamState = new StreamState();
        streamState.setUp(state);
        Thread thread =
            new Thread(
                () -> {
                  try {
                    for (int i = 0; i < numElementsPerStream; i++) {
                      benchmark.sendDataMultipleStreams(state, streamState);
                    }
                  } catch (Throwable t) {
                    errorRef.compareAndSet(null, t);
                  }
                });
        threads.add(thread);
        thread.start();
      }
      for (Thread thread : threads) {
        thread.join(30000);
      }
    } finally {
      state.tearDown();
    }
    assertNull("Worker thread failed", errorRef.get());
    assertEquals(
        (long) numStreams * numElementsPerStream, state.serverService.getReceivedElements());
  }
}
