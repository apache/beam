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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.EndpointProperties;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.Queue;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests for the fix to issue #41157: {@link JcsmpSessionService#getReceiver()} must detect a {@link
 * MessageReceiver} whose underlying flow has been terminally closed, even though {@link
 * JCSMPSession#isClosed()} still reports {@literal false} for an aborted (as opposed to explicitly
 * closed) session, and must recreate both the session and the receiver in that case.
 */
@RunWith(JUnit4.class)
public class JcsmpSessionServiceTest {

  /**
   * A test double that avoids any real broker connection: {@link #createReadSessionObject()} hands
   * back pre-arranged mock sessions instead of talking to JCSMP's factory.
   */
  private static class TestJcsmpSessionService extends JcsmpSessionService {
    private final Queue testQueue;
    private final Deque<JCSMPSession> sessionsToHandOut;
    int sessionsCreated = 0;

    TestJcsmpSessionService(Queue queue, JCSMPSession... sessions) {
      this.testQueue = queue;
      this.sessionsToHandOut = new ArrayDeque<>(Arrays.asList(sessions));
    }

    @Override
    JCSMPProperties jcsmpProperties() {
      return new JCSMPProperties();
    }

    @Override
    Queue queue() {
      return testQueue;
    }

    @Override
    JCSMPSession createReadSessionObject() {
      sessionsCreated++;
      return sessionsToHandOut.poll();
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }

    @Override
    public boolean equals(Object obj) {
      return this == obj;
    }
  }

  @Test
  public void getReceiver_whenFlowAbortedButSessionNotClosed_recreatesSessionAndReceiver()
      throws Exception {
    Queue queue = mock(Queue.class);

    JCSMPSession session1 = mock(JCSMPSession.class);
    FlowReceiver flow1 = mock(FlowReceiver.class);
    when(session1.isClosed()).thenReturn(false); // aborted sessions still report not-closed
    when(session1.createFlow(
            any(), any(ConsumerFlowProperties.class), any(EndpointProperties.class)))
        .thenReturn(flow1);

    JCSMPSession session2 = mock(JCSMPSession.class);
    FlowReceiver flow2 = mock(FlowReceiver.class);
    when(session2.isClosed()).thenReturn(false);
    when(session2.createFlow(
            any(), any(ConsumerFlowProperties.class), any(EndpointProperties.class)))
        .thenReturn(flow2);

    TestJcsmpSessionService service = new TestJcsmpSessionService(queue, session1, session2);

    // First call: no session yet, so one is created (session1) and a receiver wrapping flow1
    // is returned.
    MessageReceiver receiver1 = service.getReceiver();
    assertEquals(1, service.sessionsCreated);

    // Simulate the flow dying (JCSMP's background reconnect aborted the session) while the
    // session object itself still reports isClosed() == false, exactly as issue #41157
    // describes.
    when(flow1.isClosed()).thenReturn(true);

    // Second call must detect the stale receiver via MessageReceiver.isClosed(), discard
    // session1 (closing it explicitly since it doesn't self-report as closed), and create a
    // brand new session + receiver rather than handing back the dead one.
    MessageReceiver receiver2 = service.getReceiver();

    assertNotSame(receiver1, receiver2);
    assertEquals(2, service.sessionsCreated);
    verify(session1, times(1)).closeSession();
    verify(session2, times(1)).connect();
  }

  @Test
  public void getReceiver_whenStartFailsOnRecovery_retriesOnNextCall() throws Exception {
    Queue queue = mock(Queue.class);

    JCSMPSession session1 = mock(JCSMPSession.class);
    FlowReceiver flow1 = mock(FlowReceiver.class);
    when(session1.isClosed()).thenReturn(false);
    when(session1.createFlow(
            any(), any(ConsumerFlowProperties.class), any(EndpointProperties.class)))
        .thenReturn(flow1);

    JCSMPSession session2 = mock(JCSMPSession.class);
    FlowReceiver flow2 = mock(FlowReceiver.class);
    when(session2.isClosed()).thenReturn(false);
    when(session2.createFlow(
            any(), any(ConsumerFlowProperties.class), any(EndpointProperties.class)))
        .thenReturn(flow2);

    TestJcsmpSessionService service = new TestJcsmpSessionService(queue, session1, session2);

    // First call: session1/flow1 created, but flow1.start() blows up (e.g. the broker is
    // mid-recovery and refuses the flow). getReceiver() must not leave a stuck unstarted
    // receiver behind.
    doThrow(new RuntimeException("start failed")).when(flow1).start();
    assertThrows(RuntimeException.class, service::getReceiver);
    assertEquals(1, service.sessionsCreated);

    // Second call must not simply return the same half-initialized receiver: since start()
    // never succeeded, this.messageReceiver must have been reset to null, forcing a brand new
    // session + receiver to be created and started.
    service.getReceiver();
    assertEquals(2, service.sessionsCreated);
    verify(flow1, times(1)).start(); // never retried on the dead flow1
    verify(flow2, times(1)).start(); // successfully started on the new flow2
  }

  @Test
  public void getReceiver_whenReceiverStillOpen_reusesSameReceiver() throws Exception {
    Queue queue = mock(Queue.class);
    JCSMPSession session = mock(JCSMPSession.class);
    FlowReceiver flow = mock(FlowReceiver.class);
    when(session.isClosed()).thenReturn(false);
    when(flow.isClosed()).thenReturn(false);
    when(session.createFlow(
            any(), any(ConsumerFlowProperties.class), any(EndpointProperties.class)))
        .thenReturn(flow);

    TestJcsmpSessionService service = new TestJcsmpSessionService(queue, session);

    MessageReceiver receiver1 = service.getReceiver();
    MessageReceiver receiver2 = service.getReceiver();

    assertEquals(receiver1, receiver2);
    assertEquals(1, service.sessionsCreated);
    verify(session, times(0)).closeSession();
  }
}
