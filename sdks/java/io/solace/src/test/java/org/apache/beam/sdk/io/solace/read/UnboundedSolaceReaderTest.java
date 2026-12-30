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
package org.apache.beam.sdk.io.solace.read;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.InvalidOperationException;
import com.solacesystems.jcsmp.XMLMessage.Outcome;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.io.solace.MockSempClientFactory;
import org.apache.beam.sdk.io.solace.MockSessionServiceFactory;
import org.apache.beam.sdk.io.solace.broker.MessageReceiver;
import org.apache.beam.sdk.io.solace.broker.SessionService;
import org.apache.beam.sdk.io.solace.broker.SessionServiceFactory;
import org.apache.beam.sdk.io.solace.data.Solace;
import org.apache.beam.sdk.io.solace.data.SolaceDataUtils;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class UnboundedSolaceReaderTest {

  @Test
  public void testCheckpointTimeoutDefault_EvictsWithoutNack() throws Exception {
    AtomicReference<Outcome> settledOutcome = new AtomicReference<>();

    SerializableFunction<Integer, BytesXMLMessage> recordFn =
        index -> {
          if (index == 0) {
            return SolaceDataUtils.getBytesXmlMessageWithSettle(
                "payload_test0", "450", null, settledOutcome::set);
          }
          return null;
        };

    MockSessionServiceFactory fakeSessionServiceFactory =
        MockSessionServiceFactory.builder().recordFn(recordFn).minMessagesReceived(1).build();

    UnboundedSolaceSource<Solace.Record> source =
        new UnboundedSolaceSource<>(
            com.solacesystems.jcsmp.JCSMPFactory.onlyInstance().createQueue("queue"),
            MockSempClientFactory.getDefaultMock(),
            fakeSessionServiceFactory,
            1, // maxNumConnections
            false, // enableDeduplication
            null, // coder
            input -> org.joda.time.Instant.ofEpochMilli(1000L), // timestampFn
            org.joda.time.Duration.standardSeconds(1), // watermarkIdleDurationThreshold
            input -> SolaceDataUtils.getSolaceRecord("payload_test0", "450"), // parseFn
            org.joda.time.Duration.standardSeconds(30), // ackDeadline
            false // nackOnTimeout (default)
            );

    UnboundedSolaceReader<Solace.Record> reader =
        (UnboundedSolaceReader<Solace.Record>)
            source.createReader(PipelineOptionsFactory.create(), null);

    AtomicReference<Long> currentTime = new AtomicReference<>(1000L);
    reader.clock = currentTime::get;

    assertTrue(reader.start());

    // Create a checkpoint (T1)
    reader.getCheckpointMark();
    assertNull(settledOutcome.get());

    // Advance time by 31 seconds (> 30s timeout)
    currentTime.set(32000L);
    reader.advance(); // Calls checkTimeouts()

    // Shut down reader to wait for any background executions
    reader.close();

    // Verify that settle() was NEVER called because nackOnTimeout is false
    assertNull(settledOutcome.get());
  }

  @Test
  public void testCheckpointTimeout_WithNackEnabled() throws Exception {
    AtomicReference<Outcome> settledOutcome = new AtomicReference<>();

    SerializableFunction<Integer, BytesXMLMessage> recordFn =
        index -> {
          if (index == 0) {
            return SolaceDataUtils.getBytesXmlMessageWithSettle(
                "payload_test0", "450", null, settledOutcome::set);
          }
          return null;
        };

    MockSessionServiceFactory fakeSessionServiceFactory =
        MockSessionServiceFactory.builder().recordFn(recordFn).minMessagesReceived(1).build();

    UnboundedSolaceSource<Solace.Record> source =
        new UnboundedSolaceSource<>(
            com.solacesystems.jcsmp.JCSMPFactory.onlyInstance().createQueue("queue"),
            MockSempClientFactory.getDefaultMock(),
            fakeSessionServiceFactory,
            1, // maxNumConnections
            false, // enableDeduplication
            null, // coder
            input -> org.joda.time.Instant.ofEpochMilli(1000L), // timestampFn
            org.joda.time.Duration.standardSeconds(1), // watermarkIdleDurationThreshold
            input -> SolaceDataUtils.getSolaceRecord("payload_test0", "450"), // parseFn
            org.joda.time.Duration.standardSeconds(30), // ackDeadline
            true // nackOnTimeout
            );

    UnboundedSolaceReader<Solace.Record> reader =
        (UnboundedSolaceReader<Solace.Record>)
            source.createReader(PipelineOptionsFactory.create(), null);

    AtomicReference<Long> currentTime = new AtomicReference<>(1000L);
    reader.clock = currentTime::get;

    assertTrue(reader.start());

    // Create a checkpoint (T1)
    reader.getCheckpointMark();
    assertNull(settledOutcome.get());

    // Advance time by 10 seconds (less than 30s timeout)
    currentTime.set(11000L);
    reader.advance();
    assertNull(settledOutcome.get());

    // Advance time by 21 more seconds (total 31 seconds, > 30s timeout)
    currentTime.set(32000L);
    reader.advance(); // Triggers NACK

    // Wait for async nack to complete
    reader.close();

    // Verify that the message was Nacked with FAILED outcome
    assertEquals(Outcome.FAILED, settledOutcome.get());
  }

  @Test
  public void testCheckpointTimeout_NackExceptionHandledGracefully() throws Exception {
    AtomicBoolean settleAttempted = new AtomicBoolean(false);

    SerializableFunction<Integer, BytesXMLMessage> recordFn =
        index -> {
          if (index == 0) {
            return SolaceDataUtils.getBytesXmlMessageWithSettle(
                "payload_test0",
                "450",
                null,
                outcome -> {
                  settleAttempted.set(true);
                  throw new InvalidOperationException("Flow does not support outcome FAILED");
                });
          }
          return null;
        };

    MockSessionServiceFactory fakeSessionServiceFactory =
        MockSessionServiceFactory.builder().recordFn(recordFn).minMessagesReceived(1).build();

    UnboundedSolaceSource<Solace.Record> source =
        new UnboundedSolaceSource<>(
            com.solacesystems.jcsmp.JCSMPFactory.onlyInstance().createQueue("queue"),
            MockSempClientFactory.getDefaultMock(),
            fakeSessionServiceFactory,
            1, // maxNumConnections
            false, // enableDeduplication
            null, // coder
            input -> org.joda.time.Instant.ofEpochMilli(1000L), // timestampFn
            org.joda.time.Duration.standardSeconds(1), // watermarkIdleDurationThreshold
            input -> SolaceDataUtils.getSolaceRecord("payload_test0", "450"), // parseFn
            org.joda.time.Duration.standardSeconds(30), // ackDeadline
            true // nackOnTimeout
            );

    UnboundedSolaceReader<Solace.Record> reader =
        (UnboundedSolaceReader<Solace.Record>)
            source.createReader(PipelineOptionsFactory.create(), null);

    AtomicReference<Long> currentTime = new AtomicReference<>(1000L);
    reader.clock = currentTime::get;

    assertTrue(reader.start());

    // Create a checkpoint (T1)
    reader.getCheckpointMark();

    // Advance time past deadline
    currentTime.set(32000L);
    reader.advance(); // Triggers NACK which throws InvalidOperationException asynchronously

    // Reader close gracefully shuts down executor without throwing unhandled exceptions
    reader.close();

    assertTrue(settleAttempted.get());
  }

  /**
   * Regression test for issue #41157, Bug #2: an unchecked exception escaping {@link
   * MessageReceiver#receive()} (e.g. if retry exhaustion deep in JCSMP/RetryCallableManager ever
   * throws unchecked despite receive()'s IOException contract) must not propagate out of {@link
   * UnboundedSolaceReader#advance()}. If it did, it would skip {@link
   * UnboundedSolaceReader#close()} further up the call stack and leak the reader's ackExecutor
   * threads.
   */
  @Test
  public void advance_whenReceiverThrowsUncheckedException_returnsFalseInsteadOfPropagating()
      throws Exception {
    MessageReceiver flakyReceiver = mock(MessageReceiver.class);
    when(flakyReceiver.receive())
        .thenThrow(new RuntimeException("Simulated unchecked failure from deep in JCSMP"));

    SessionService fakeSessionService = mock(SessionService.class);
    when(fakeSessionService.getReceiver()).thenReturn(flakyReceiver);

    SessionServiceFactory fakeSessionServiceFactory =
        new SessionServiceFactory() {
          @Override
          public SessionService create() {
            return fakeSessionService;
          }

          @Override
          public boolean equals(Object other) {
            return this == other;
          }

          @Override
          public int hashCode() {
            return System.identityHashCode(this);
          }
        };

    UnboundedSolaceSource<Solace.Record> source =
        new UnboundedSolaceSource<>(
            com.solacesystems.jcsmp.JCSMPFactory.onlyInstance().createQueue("queue"),
            MockSempClientFactory.getDefaultMock(),
            fakeSessionServiceFactory,
            1, // maxNumConnections
            false, // enableDeduplication
            null, // coder
            input -> org.joda.time.Instant.ofEpochMilli(1000L), // timestampFn
            org.joda.time.Duration.standardSeconds(1), // watermarkIdleDurationThreshold
            input -> SolaceDataUtils.getSolaceRecord("payload_test0", "450"), // parseFn
            org.joda.time.Duration.standardSeconds(30), // ackDeadline
            false // nackOnTimeout
            );

    UnboundedSolaceReader<Solace.Record> reader =
        (UnboundedSolaceReader<Solace.Record>)
            source.createReader(PipelineOptionsFactory.create(), null);

    // Must not throw: advance() should catch the unchecked exception and return false, exactly
    // as it already does for the documented IOException case.
    assertFalse(reader.advance());

    // getWatermark() has the same defense-in-depth try/catch; verify it also survives an
    // unchecked exception from getReceiver() instead of propagating it.
    when(fakeSessionService.getReceiver())
        .thenThrow(new RuntimeException("Simulated unchecked failure in getReceiver"));
    reader.getWatermark();

    reader.close();
  }
}
