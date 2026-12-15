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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableSet;
import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.EndpointProperties;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.InvalidPropertiesException;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.Queue;
import com.solacesystems.jcsmp.XMLMessageProducer;
import java.io.IOException;
import java.util.concurrent.Callable;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.solace.RetryCallableManager;
import org.apache.beam.sdk.io.solace.SolaceIO.SubmissionMode;

/**
 * A class that manages a connection to a Solace broker using basic authentication.
 *
 * <p>This class provides a way to connect to a Solace broker and receive messages from a queue.
 */
@AutoValue
public abstract class JcsmpSessionService extends SessionService {

  /** JCSMP properties used to establish the connection. */
  abstract JCSMPProperties jcsmpProperties();

  /** The Queue to receive messages from. */
  abstract @Nullable Queue queue();

  @Nullable private transient JCSMPSession jcsmpSession;
  @Nullable private transient MessageReceiver messageReceiver;
  @Nullable private transient MessageProducer messageProducer;
  private final RetryCallableManager retryCallableManager = RetryCallableManager.create();

  public static JcsmpSessionService create(JCSMPProperties jcsmpProperties, @Nullable Queue queue) {
    return new AutoValue_JcsmpSessionService(jcsmpProperties, queue);
  }

  @Override
  public JCSMPProperties getSessionProperties() {
    return jcsmpProperties();
  }

  @Override
  public synchronized void connect() {
    retryCallableManager.retryCallable(
        this::connectReadSession, ImmutableSet.of(JCSMPException.class));
  }

  @Override
  public synchronized void close() {
    retryCallableManager.retryCallable(
        this::closeSessionResources, ImmutableSet.of(IOException.class));
  }

  private synchronized int closeSessionResources() throws IOException {
    if (messageProducer != null) {
      messageProducer.close();
      messageProducer = null;
    }
    if (messageReceiver != null) {
      messageReceiver.close();
      messageReceiver = null;
    }
    if (jcsmpSession != null) {
      checkStateNotNull(jcsmpSession).closeSession();
      jcsmpSession = null;
    }
    return 0;
  }

  @Override
  public synchronized MessageReceiver getReceiver() {
    // Note: jcsmpSession.isClosed() only reflects an explicit client-initiated close
    // (closeSession()). When JCSMP's background reconnect logic aborts a session after
    // exhausting its retries (e.g. following a dropped TCP/TLS connection), the session does
    // not report isClosed() == true, but the receiver's underlying flow does transition to
    // closed. Checking messageReceiver.isClosed() lets us detect that case too, instead of
    // repeatedly handing back the same dead receiver.
    boolean receiverClosed = this.messageReceiver != null && this.messageReceiver.isClosed();
    JCSMPSession currentSession = this.jcsmpSession;
    if (receiverClosed && currentSession != null && !currentSession.isClosed()) {
      // The session object itself doesn't know it's unusable (isClosed() still returns false),
      // so force it closed and discarded here. This makes connectReadSession()'s own
      // (session == null || session.isClosed()) check correctly recreate a brand new session on
      // the next call, instead of silently reusing the same aborted one. Note this only applies
      // when a previously-working receiver's flow has since closed; on first-ever creation
      // (this.messageReceiver == null) the session set up by connect() is left alone, so we
      // don't force a redundant reconnect.
      try {
        currentSession.closeSession();
      } catch (RuntimeException e) {
        // Best-effort: the session is already in a bad state; proceed to discard it regardless.
      }
      this.jcsmpSession = null;
    }
    if (this.messageReceiver == null
        || receiverClosed
        || this.jcsmpSession == null
        || this.jcsmpSession.isClosed()) {
      MessageReceiver newReceiver = null;
      try {
        newReceiver =
            retryCallableManager.retryCallable(
                this::createFlowReceiver, ImmutableSet.of(JCSMPException.class, IOException.class));
        newReceiver.start();
      } catch (RuntimeException e) {
        // Do not leave this.messageReceiver pointing at a receiver that failed to start: if we
        // did, the next getReceiver() call would see a non-null, not-yet-closed receiver and
        // hand it right back out without ever retrying start() again, since isClosed() reflects
        // the flow's closed state, not whether start() ever succeeded on it. Also close and
        // discard the session createFlowReceiver()/connectReadSession() may have just
        // (re)connected -- even if createFlowReceiver() itself failed partway through, e.g. after
        // connectReadSession() assigned this.jcsmpSession but before createFlow() succeeded -- so
        // it isn't left open indefinitely until some future call happens to notice.
        if (newReceiver != null) {
          try {
            newReceiver.close();
          } catch (RuntimeException closeEx) {
            e.addSuppressed(closeEx);
          }
        }
        if (this.jcsmpSession != null) {
          try {
            this.jcsmpSession.closeSession();
          } catch (RuntimeException closeEx) {
            e.addSuppressed(closeEx);
          }
          this.jcsmpSession = null;
        }
        this.messageReceiver = null;
        throw e;
      }
      this.messageReceiver = newReceiver;
    }
    return checkStateNotNull(this.messageReceiver);
  }

  @Override
  public synchronized MessageProducer getInitializedProducer(SubmissionMode submissionMode) {
    if (this.messageProducer == null
        || this.messageProducer.isClosed()
        || this.jcsmpSession == null
        || this.jcsmpSession.isClosed()) {
      Callable<MessageProducer> create = () -> createXMLMessageProducer(submissionMode);
      this.messageProducer =
          retryCallableManager.retryCallable(create, ImmutableSet.of(JCSMPException.class));
    }
    return checkStateNotNull(this.messageProducer);
  }

  private synchronized MessageProducer createXMLMessageProducer(SubmissionMode submissionMode)
      throws JCSMPException, IOException {

    if (jcsmpSession == null || jcsmpSession.isClosed()) {
      connectWriteSession(submissionMode);
    }

    JCSMPSession session = checkStateNotNull(jcsmpSession);
    Callable<XMLMessageProducer> initProducer =
        () -> session.getMessageProducer(new PublishResultHandler());

    XMLMessageProducer producer =
        retryCallableManager.retryCallable(initProducer, ImmutableSet.of(JCSMPException.class));
    if (producer == null) {
      throw new IOException("SolaceIO.Write: Could not create producer, producer object is null");
    }
    return new SolaceMessageProducer(producer);
  }

  private synchronized MessageReceiver createFlowReceiver() throws JCSMPException, IOException {
    Queue queue = checkStateNotNull(queue(), "SolaceIO.Read: Queue is not set.");

    // Mirror createXMLMessageProducer(): if the session is null, has been explicitly closed, or
    // was aborted by JCSMP's background reconnect logic (see the comment in getReceiver()),
    // reconnect it here rather than failing outright. This is the key fix that lets reading
    // recover after the broker connection drops and JCSMP gives up on its own reconnect.
    if (jcsmpSession == null || jcsmpSession.isClosed()) {
      connectReadSession();
    }

    ConsumerFlowProperties flowProperties = new ConsumerFlowProperties();
    flowProperties.setEndpoint(queue);
    flowProperties.setAckMode(JCSMPProperties.SUPPORTED_MESSAGE_ACK_CLIENT);

    EndpointProperties endpointProperties = new EndpointProperties();
    endpointProperties.setAccessType(EndpointProperties.ACCESSTYPE_NONEXCLUSIVE);
    JCSMPSession session = checkStateNotNull(jcsmpSession);
    return new SolaceMessageReceiver(
        createFlowReceiver(session, flowProperties, endpointProperties));
  }

  // The `@SuppressWarning` is needed here, because the checkerframework reports an error for the
  // first argument of the `createFlow` being null, even though the documentation allows it:
  // https://docs.solace.com/API-Developer-Online-Ref-Documentation/java/com/solacesystems/jcsmp/JCSMPSession.html#createFlow-com.solacesystems.jcsmp.XMLMessageListener-com.solacesystems.jcsmp.ConsumerFlowProperties-com.solacesystems.jcsmp.EndpointProperties-
  @SuppressWarnings("nullness")
  private static FlowReceiver createFlowReceiver(
      JCSMPSession jcsmpSession,
      ConsumerFlowProperties flowProperties,
      EndpointProperties endpointProperties)
      throws JCSMPException {
    return jcsmpSession.createFlow(null, flowProperties, endpointProperties);
  }

  private synchronized int connectReadSession() throws JCSMPException {
    JCSMPSession session = jcsmpSession;
    if (session == null || session.isClosed()) {
      session = createReadSessionObject();
      jcsmpSession = session;
    }
    session.connect();
    return 0;
  }

  private synchronized int connectWriteSession(SubmissionMode mode) throws JCSMPException {
    JCSMPSession session = jcsmpSession;
    if (session == null || session.isClosed()) {
      session = createWriteSessionObject(mode);
      jcsmpSession = session;
    }
    session.connect();
    return 0;
  }

  JCSMPSession createReadSessionObject() throws InvalidPropertiesException {
    return JCSMPFactory.onlyInstance().createSession(jcsmpProperties());
  }

  JCSMPSession createWriteSessionObject(SubmissionMode mode) throws InvalidPropertiesException {
    return JCSMPFactory.onlyInstance().createSession(initializeWriteSessionProperties(mode));
  }
}
