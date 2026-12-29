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

import static org.apache.beam.sdk.io.solace.broker.SessionService.DEFAULT_VPN_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.RetryHelper.RetryHelperException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.Queue;
import com.solacesystems.jcsmp.XMLMessageProducer;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.io.solace.SolaceIO;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class BasicAuthWriterSessionTest {
  private final String username = "Some Username";
  private final String password = "Some Password";
  private final String host = "Some Host";
  private final String vpn = "Some non default VPN";
  SessionService withVpn;
  SessionService withoutVpn;

  @Before
  public void setUp() throws Exception {
    Queue q = JCSMPFactory.onlyInstance().createQueue("test-queue");

    BasicAuthJcsmpSessionServiceFactory factoryWithVpn =
        BasicAuthJcsmpSessionServiceFactory.builder()
            .username(username)
            .password(password)
            .host(host)
            .vpnName(vpn)
            .build();
    factoryWithVpn.setQueue(q);
    withVpn = factoryWithVpn.create();

    BasicAuthJcsmpSessionServiceFactory factoryNoVpn =
        BasicAuthJcsmpSessionServiceFactory.builder()
            .username(username)
            .password(password)
            .host(host)
            .build();
    factoryNoVpn.setQueue(q);
    withoutVpn = factoryNoVpn.create();
  }

  @Test
  public void testAuthProperties() {
    SolaceIO.SubmissionMode mode = SolaceIO.SubmissionMode.HIGHER_THROUGHPUT;
    JCSMPProperties props = withoutVpn.initializeWriteSessionProperties(mode);
    assertEquals(username, props.getStringProperty(JCSMPProperties.USERNAME));
    assertEquals(password, props.getStringProperty(JCSMPProperties.PASSWORD));
    assertEquals(host, props.getStringProperty(JCSMPProperties.HOST));
    assertEquals(
        JCSMPProperties.AUTHENTICATION_SCHEME_BASIC,
        props.getStringProperty(JCSMPProperties.AUTHENTICATION_SCHEME));
  }

  @Test
  public void testVpnNames() {
    SolaceIO.SubmissionMode mode = SolaceIO.SubmissionMode.LOWER_LATENCY;
    JCSMPProperties propsWithoutVpn = withoutVpn.initializeWriteSessionProperties(mode);
    assertEquals(DEFAULT_VPN_NAME, propsWithoutVpn.getStringProperty(JCSMPProperties.VPN_NAME));
    JCSMPProperties propsWithVpn = withVpn.initializeWriteSessionProperties(mode);
    assertEquals(vpn, propsWithVpn.getStringProperty(JCSMPProperties.VPN_NAME));
  }

  @Test
  public void testOverrideWithHigherThroughput() {
    SolaceIO.SubmissionMode mode = SolaceIO.SubmissionMode.HIGHER_THROUGHPUT;
    JCSMPProperties props = withoutVpn.initializeWriteSessionProperties(mode);

    assertEquals(false, props.getBooleanProperty(JCSMPProperties.MESSAGE_CALLBACK_ON_REACTOR));
    assertEquals(
        Long.valueOf(255),
        Long.valueOf(props.getIntegerProperty(JCSMPProperties.PUB_ACK_WINDOW_SIZE)));
  }

  @Test
  public void testOverrideWithLowerLatency() {
    SolaceIO.SubmissionMode mode = SolaceIO.SubmissionMode.LOWER_LATENCY;
    JCSMPProperties props = withoutVpn.initializeWriteSessionProperties(mode);
    assertEquals(true, props.getBooleanProperty(JCSMPProperties.MESSAGE_CALLBACK_ON_REACTOR));
    assertEquals(
        Long.valueOf(50),
        Long.valueOf(props.getIntegerProperty(JCSMPProperties.PUB_ACK_WINDOW_SIZE)));
  }

  @Test
  public void testRecreateProducerAndSessionAfterClose() {
    AtomicInteger sessionsCreated = new AtomicInteger();
    AtomicBoolean lastSessionClosed = new AtomicBoolean(false);
    AtomicBoolean lastProducerClosed = new AtomicBoolean(false);

    JcsmpSessionService service =
        new JcsmpSessionService() {
          private final JCSMPProperties props = new JCSMPProperties();

          @Override
          JCSMPProperties jcsmpProperties() {
            return props;
          }

          @Override
          Queue queue() {
            return null;
          }

          @Override
          public boolean equals(Object other) {
            return this == other;
          }

          @Override
          public int hashCode() {
            return System.identityHashCode(this);
          }

          @Override
          JCSMPSession createWriteSessionObject(SolaceIO.SubmissionMode mode) {
            sessionsCreated.incrementAndGet();
            AtomicBoolean sessionClosed = new AtomicBoolean(false);
            lastSessionClosed.set(false);
            return (JCSMPSession)
                Proxy.newProxyInstance(
                    JCSMPSession.class.getClassLoader(),
                    new Class<?>[] {JCSMPSession.class},
                    (proxy, method, args) -> {
                      switch (method.getName()) {
                        case "connect":
                          return null;
                        case "closeSession":
                          sessionClosed.set(true);
                          lastSessionClosed.set(true);
                          return null;
                        case "isClosed":
                          return sessionClosed.get();
                        case "getMessageProducer":
                          AtomicBoolean producerClosed = new AtomicBoolean(false);
                          lastProducerClosed.set(false);
                          return Proxy.newProxyInstance(
                              XMLMessageProducer.class.getClassLoader(),
                              new Class<?>[] {XMLMessageProducer.class},
                              (pProxy, pMethod, pArgs) -> {
                                switch (pMethod.getName()) {
                                  case "isClosed":
                                    return producerClosed.get();
                                  case "close":
                                    producerClosed.set(true);
                                    lastProducerClosed.set(true);
                                    return null;
                                  default:
                                    throw new UnsupportedOperationException(pMethod.getName());
                                }
                              });
                        default:
                          throw new UnsupportedOperationException(method.getName());
                      }
                    });
          }
        };

    MessageProducer firstProducer =
        service.getInitializedProducer(SolaceIO.SubmissionMode.HIGHER_THROUGHPUT);
    assertSame(
        firstProducer, service.getInitializedProducer(SolaceIO.SubmissionMode.HIGHER_THROUGHPUT));
    assertEquals(1, sessionsCreated.get());
    assertFalse(lastSessionClosed.get());
    assertFalse(lastProducerClosed.get());

    service.close();
    assertTrue(lastProducerClosed.get());
    assertTrue(lastSessionClosed.get());

    MessageProducer secondProducer =
        service.getInitializedProducer(SolaceIO.SubmissionMode.HIGHER_THROUGHPUT);
    assertNotSame(firstProducer, secondProducer);
    assertEquals(2, sessionsCreated.get());
    assertFalse(secondProducer.isClosed());
  }

  @Test
  public void testCloseAlwaysClosesJcsmpSessionWhenProducerCloseThrows() {
    AtomicInteger sessionsCreated = new AtomicInteger();
    AtomicInteger sessionCloseCalls = new AtomicInteger();
    AtomicBoolean sessionCloseThrows = new AtomicBoolean(false);

    JcsmpSessionService service =
        new JcsmpSessionService() {
          private final JCSMPProperties props = new JCSMPProperties();

          @Override
          JCSMPProperties jcsmpProperties() {
            return props;
          }

          @Override
          Queue queue() {
            return null;
          }

          @Override
          public boolean equals(Object other) {
            return this == other;
          }

          @Override
          public int hashCode() {
            return System.identityHashCode(this);
          }

          @Override
          JCSMPSession createWriteSessionObject(SolaceIO.SubmissionMode mode) {
            sessionsCreated.incrementAndGet();
            AtomicBoolean sessionClosed = new AtomicBoolean(false);
            return (JCSMPSession)
                Proxy.newProxyInstance(
                    JCSMPSession.class.getClassLoader(),
                    new Class<?>[] {JCSMPSession.class},
                    (proxy, method, args) -> {
                      switch (method.getName()) {
                        case "connect":
                          return null;
                        case "closeSession":
                          sessionClosed.set(true);
                          sessionCloseCalls.incrementAndGet();
                          if (sessionCloseThrows.get()) {
                            throw new IllegalStateException("session close failed");
                          }
                          return null;
                        case "isClosed":
                          return sessionClosed.get();
                        case "getMessageProducer":
                          return Proxy.newProxyInstance(
                              XMLMessageProducer.class.getClassLoader(),
                              new Class<?>[] {XMLMessageProducer.class},
                              (pProxy, pMethod, pArgs) -> {
                                switch (pMethod.getName()) {
                                  case "isClosed":
                                    return false;
                                  case "close":
                                    throw new IllegalStateException("producer close failed");
                                  default:
                                    throw new UnsupportedOperationException(pMethod.getName());
                                }
                              });
                        default:
                          throw new UnsupportedOperationException(method.getName());
                      }
                    });
          }
        };

    service.getInitializedProducer(SolaceIO.SubmissionMode.HIGHER_THROUGHPUT);
    RetryHelperException thrown = assertThrows(RetryHelperException.class, service::close);
    Throwable cause = thrown.getCause();
    assertNotNull(cause);
    assertTrue(cause instanceof IllegalStateException);
    assertEquals("producer close failed", cause.getMessage());
    assertEquals(0, cause.getSuppressed().length);
    assertEquals(1, sessionCloseCalls.get());

    // References must have been cleared even when close() threw, and both close failures propagate
    // with the secondary failure attached as suppressed.
    sessionCloseThrows.set(true);
    service.getInitializedProducer(SolaceIO.SubmissionMode.HIGHER_THROUGHPUT);
    assertEquals(2, sessionsCreated.get());
    RetryHelperException thrownBoth = assertThrows(RetryHelperException.class, service::close);
    Throwable bothCause = thrownBoth.getCause();
    assertNotNull(bothCause);
    assertTrue(bothCause instanceof IllegalStateException);
    assertEquals("producer close failed", bothCause.getMessage());
    assertEquals(1, bothCause.getSuppressed().length);
    assertEquals("session close failed", bothCause.getSuppressed()[0].getMessage());
    assertEquals(2, sessionCloseCalls.get());
  }
}
