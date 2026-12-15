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
package org.apache.beam.sdk.io.solace.broker;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.StaleSessionException;
import java.io.IOException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SolaceMessageReceiverTest {

  @Test
  public void receive_whenFlowIsTerminallyClosed_throwsIOExceptionWithoutRestarting()
      throws Exception {
    FlowReceiver flowReceiver = mock(FlowReceiver.class);
    when(flowReceiver.receive(SolaceMessageReceiver.DEFAULT_ADVANCE_TIMEOUT_IN_MILLIS))
        .thenThrow(
            new StaleSessionException("Tried to call receive on a closed message consumer", null));
    when(flowReceiver.isClosed()).thenReturn(true);

    SolaceMessageReceiver receiver = new SolaceMessageReceiver(flowReceiver);

    IOException thrown = assertThrows(IOException.class, receiver::receive);
    assertTrue(thrown.getMessage().contains("permanently closed"));

    // The fix for issue #41157: a terminally closed flow must not be retried with start(),
    // since start() on a closed FlowReceiver is guaranteed to fail immediately and would
    // otherwise spin through RetryCallableManager's retries before throwing an unchecked
    // RetryHelperException.
    verify(flowReceiver, never()).start();
  }

  @Test
  public void receive_whenFlowIsTransientlyStale_restartsFlowReceiver() throws Exception {
    FlowReceiver flowReceiver = mock(FlowReceiver.class);
    when(flowReceiver.receive(SolaceMessageReceiver.DEFAULT_ADVANCE_TIMEOUT_IN_MILLIS))
        .thenThrow(
            new StaleSessionException("Tried to call receive on a closed message consumer", null));
    when(flowReceiver.isClosed()).thenReturn(false);

    SolaceMessageReceiver receiver = new SolaceMessageReceiver(flowReceiver);

    IOException thrown = assertThrows(IOException.class, receiver::receive);
    assertTrue(thrown.getMessage().contains("restarting the FlowReceiver"));

    // Not terminally closed, so the existing restart behavior is preserved.
    verify(flowReceiver, times(1)).start();
  }

  @Test
  public void isClosed_delegatesToFlowReceiver() {
    FlowReceiver flowReceiver = mock(FlowReceiver.class);
    when(flowReceiver.isClosed()).thenReturn(true);
    SolaceMessageReceiver receiver = new SolaceMessageReceiver(flowReceiver);
    assertTrue(receiver.isClosed());

    when(flowReceiver.isClosed()).thenReturn(false);
    assertFalse(receiver.isClosed());
  }
}
