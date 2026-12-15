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

import com.google.common.collect.ImmutableSet;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.StaleSessionException;
import java.io.IOException;
import org.apache.beam.sdk.io.solace.RetryCallableManager;

public class SolaceMessageReceiver implements MessageReceiver {
  public static final int DEFAULT_ADVANCE_TIMEOUT_IN_MILLIS = 100;
  private final FlowReceiver flowReceiver;
  private final RetryCallableManager retryCallableManager = RetryCallableManager.create();

  public SolaceMessageReceiver(FlowReceiver flowReceiver) {
    this.flowReceiver = flowReceiver;
  }

  @Override
  public void start() {
    startFlowReceiver();
  }

  private void startFlowReceiver() {
    retryCallableManager.retryCallable(
        () -> {
          flowReceiver.start();
          return 0;
        },
        ImmutableSet.of(JCSMPException.class));
  }

  @Override
  public BytesXMLMessage receive() throws IOException {
    try {
      return flowReceiver.receive(DEFAULT_ADVANCE_TIMEOUT_IN_MILLIS);
    } catch (StaleSessionException e) {
      if (flowReceiver.isClosed()) {
        // The underlying flow has been terminally closed, most likely because JCSMP's
        // background reconnect logic exhausted its retries and aborted the session. Calling
        // flowReceiver.start() on a closed flow is guaranteed to fail immediately with another
        // StaleSessionException, so retrying it here would only spin through
        // RetryCallableManager's retries and eventually throw an unchecked
        // RetryHelperException. Fail fast instead so the caller can obtain a fresh receiver.
        throw new IOException(
            "SolaceIO: FlowReceiver is permanently closed and cannot be restarted. "
                + "A new MessageReceiver must be created.",
            e);
      }
      startFlowReceiver();
      throw new IOException(
          "SolaceIO: Caught StaleSessionException, restarting the FlowReceiver.", e);
    } catch (JCSMPException e) {
      throw new IOException(e);
    }
  }

  @Override
  public boolean isClosed() {
    return flowReceiver.isClosed();
  }

  @Override
  public void close() {
    flowReceiver.close();
  }
}
