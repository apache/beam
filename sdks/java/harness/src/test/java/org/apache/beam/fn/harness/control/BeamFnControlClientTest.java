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
package org.apache.beam.fn.harness.control;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import java.util.EnumMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.beam.fn.harness.logging.BeamFnLoggingMDC;
import org.apache.beam.fn.harness.logging.RestoreBeamFnLoggingMDC;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.InstructionRequest;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.RegisterRequest;
import org.apache.beam.model.fnexecution.v1.BeamFnControlGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.fn.stream.OutboundObserverFactory;
import org.apache.beam.sdk.fn.test.TestStreams;
import org.apache.beam.sdk.function.ThrowingFunction;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.inprocess.InProcessServerBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.CallStreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link BeamFnControlClient}. */
@RunWith(JUnit4.class)
public class BeamFnControlClientTest {
  private static final BeamFnApi.InstructionRequest SUCCESSFUL_REQUEST =
      BeamFnApi.InstructionRequest.newBuilder()
          .setInstructionId("1L")
          .setProcessBundle(BeamFnApi.ProcessBundleRequest.getDefaultInstance())
          .build();
  private static final BeamFnApi.InstructionResponse SUCCESSFUL_RESPONSE =
      BeamFnApi.InstructionResponse.newBuilder()
          .setInstructionId("1L")
          .setProcessBundle(BeamFnApi.ProcessBundleResponse.getDefaultInstance())
          .build();
  private static final BeamFnApi.InstructionRequest UNKNOWN_HANDLER_REQUEST =
      BeamFnApi.InstructionRequest.newBuilder().setInstructionId("2L").build();
  private static final BeamFnApi.InstructionResponse UNKNOWN_HANDLER_RESPONSE =
      BeamFnApi.InstructionResponse.newBuilder()
          .setInstructionId("2L")
          .setError(
              "Unknown InstructionRequest type "
                  + BeamFnApi.InstructionRequest.RequestCase.REQUEST_NOT_SET)
          .build();
  private static final RuntimeException FAILURE = new RuntimeException("TestFailure");
  private static final BeamFnApi.InstructionRequest FAILURE_REQUEST =
      BeamFnApi.InstructionRequest.newBuilder()
          .setInstructionId("3L")
          .setRegister(BeamFnApi.RegisterRequest.getDefaultInstance())
          .build();
  private static final BeamFnApi.InstructionResponse FAILURE_RESPONSE =
      BeamFnApi.InstructionResponse.newBuilder()
          .setInstructionId("3L")
          .setError(getStackTraceAsString(FAILURE))
          .build();
  private static final org.apache.beam.fn.harness.state.WorkCancelledException CANCELLED =
      new org.apache.beam.fn.harness.state.WorkCancelledException("Work item cancelled");
  private static final BeamFnApi.InstructionRequest CANCELLED_REQUEST =
      BeamFnApi.InstructionRequest.newBuilder()
          .setInstructionId("4L")
          .setSampleData(BeamFnApi.SampleDataRequest.getDefaultInstance())
          .build();
  private static final BeamFnApi.InstructionResponse CANCELLED_RESPONSE =
      BeamFnApi.InstructionResponse.newBuilder()
          .setInstructionId("4L")
          .setError(getStackTraceAsString(CANCELLED))
          .build();

  @Rule public TestRule restoreMDCAfterTest = new RestoreBeamFnLoggingMDC();

  @Test
  public void testDelegation() throws Exception {
    AtomicBoolean clientClosedStream = new AtomicBoolean();
    BlockingQueue<BeamFnApi.InstructionResponse> values = new LinkedBlockingQueue<>();
    BlockingQueue<StreamObserver<BeamFnApi.InstructionRequest>> outboundServerObservers =
        new LinkedBlockingQueue<>();
    CallStreamObserver<BeamFnApi.InstructionResponse> inboundServerObserver =
        TestStreams.withOnNext(values::add)
            .withOnCompleted(() -> clientClosedStream.set(true))
            .build();

    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        Endpoints.ApiServiceDescriptor.newBuilder()
            .setUrl(this.getClass().getName() + "-" + UUID.randomUUID().toString())
            .build();
    Server server =
        InProcessServerBuilder.forName(apiServiceDescriptor.getUrl())
            .addService(
                new BeamFnControlGrpc.BeamFnControlImplBase() {
                  @Override
                  public StreamObserver<BeamFnApi.InstructionResponse> control(
                      StreamObserver<BeamFnApi.InstructionRequest> outboundObserver) {
                    Uninterruptibles.putUninterruptibly(outboundServerObservers, outboundObserver);
                    return inboundServerObserver;
                  }
                })
            .build();
    server.start();
    try {
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers = new EnumMap<>(BeamFnApi.InstructionRequest.RequestCase.class);
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.PROCESS_BUNDLE,
          value -> {
            assertEquals(value.getInstructionId(), BeamFnLoggingMDC.getInstructionId());
            return BeamFnApi.InstructionResponse.newBuilder()
                .setProcessBundle(BeamFnApi.ProcessBundleResponse.getDefaultInstance());
          });
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.REGISTER,
          value -> {
            assertEquals(value.getInstructionId(), BeamFnLoggingMDC.getInstructionId());
            throw FAILURE;
          });
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.SAMPLE_DATA,
          value -> {
            assertEquals(value.getInstructionId(), BeamFnLoggingMDC.getInstructionId());
            throw CANCELLED;
          });

      ExecutorService executor = Executors.newCachedThreadPool();
      BeamFnControlClient client =
          new BeamFnControlClient(
              apiServiceDescriptor,
              ManagedChannelFactory.createInProcess(),
              OutboundObserverFactory.trivial(),
              executor,
              handlers);

      // Get the connected client and attempt to send and receive an instruction
      StreamObserver<BeamFnApi.InstructionRequest> outboundServerObserver =
          outboundServerObservers.take();

      outboundServerObserver.onNext(SUCCESSFUL_REQUEST);
      assertEquals(SUCCESSFUL_RESPONSE, values.take());

      // Ensure that conversion of an unknown request type is properly converted to a
      // failure response.
      outboundServerObserver.onNext(UNKNOWN_HANDLER_REQUEST);
      assertEquals(UNKNOWN_HANDLER_RESPONSE, values.take());

      // Ensure that all exceptions are caught and translated to failures
      outboundServerObserver.onNext(FAILURE_REQUEST);
      assertEquals(FAILURE_RESPONSE, values.take());

      // Ensure that WorkCancelledException is caught and translated to a failure response
      outboundServerObserver.onNext(CANCELLED_REQUEST);
      assertEquals(CANCELLED_RESPONSE, values.take());

      // Ensure that the server completing the stream translates to the completable future
      // being completed allowing for a successful shutdown of the client.
      outboundServerObserver.onCompleted();
      client.terminationFuture().get();
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  public void testJavaErrorResponse() throws Exception {
    BlockingQueue<StreamObserver<BeamFnApi.InstructionRequest>> outboundServerObservers =
        new LinkedBlockingQueue<>();
    BlockingQueue<Throwable> error = new LinkedBlockingQueue<>();
    CallStreamObserver<BeamFnApi.InstructionResponse> inboundServerObserver =
        TestStreams.<BeamFnApi.InstructionResponse>withOnNext(
                response -> fail(String.format("Unexpected Response %s", response)))
            .withOnError(error::add)
            .build();

    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        Endpoints.ApiServiceDescriptor.newBuilder()
            .setUrl(this.getClass().getName() + "-" + UUID.randomUUID().toString())
            .build();
    Server server =
        InProcessServerBuilder.forName(apiServiceDescriptor.getUrl())
            .addService(
                new BeamFnControlGrpc.BeamFnControlImplBase() {
                  @Override
                  public StreamObserver<BeamFnApi.InstructionResponse> control(
                      StreamObserver<BeamFnApi.InstructionRequest> outboundObserver) {
                    Uninterruptibles.putUninterruptibly(outboundServerObservers, outboundObserver);
                    return inboundServerObserver;
                  }
                })
            .build();
    server.start();
    try {
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers = new EnumMap<>(BeamFnApi.InstructionRequest.RequestCase.class);
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.REGISTER,
          value -> {
            assertEquals(value.getInstructionId(), BeamFnLoggingMDC.getInstructionId());
            throw new Error("Test Error");
          });

      ExecutorService executor = Executors.newCachedThreadPool();
      BeamFnControlClient client =
          new BeamFnControlClient(
              apiServiceDescriptor,
              ManagedChannelFactory.createInProcess(),
              OutboundObserverFactory.trivial(),
              executor,
              handlers);

      // Get the connected client and attempt to send and receive an instruction
      StreamObserver<BeamFnApi.InstructionRequest> outboundServerObserver =
          outboundServerObservers.take();

      // Ensure that all exceptions are caught and translated to failures
      outboundServerObserver.onNext(
          InstructionRequest.newBuilder()
              .setInstructionId("0")
              .setRegister(RegisterRequest.getDefaultInstance())
              .build());
      // There should be an error reported to the StreamObserver.
      assertThat(error.take(), not(nullValue()));

      // Ensure that the client shuts down when an Error is thrown from the harness
      try {
        client.terminationFuture().get();
        throw new IllegalStateException("The future should have terminated with an error");
      } catch (ExecutionException errorWrapper) {
        assertThat(errorWrapper.getCause().getMessage(), containsString("Test Error"));
      }
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  public void testRequestReceivedBeforeOutboundObserverInitialized() throws Exception {
    BlockingQueue<BeamFnApi.InstructionResponse> values = new LinkedBlockingQueue<>();
    BlockingQueue<StreamObserver<BeamFnApi.InstructionRequest>> outboundServerObservers =
        new LinkedBlockingQueue<>();
    CallStreamObserver<BeamFnApi.InstructionResponse> inboundServerObserver =
        TestStreams.withOnNext(values::add).build();

    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        Endpoints.ApiServiceDescriptor.newBuilder()
            .setUrl(this.getClass().getName() + "-" + UUID.randomUUID().toString())
            .build();
    Server server =
        InProcessServerBuilder.forName(apiServiceDescriptor.getUrl())
            .addService(
                new BeamFnControlGrpc.BeamFnControlImplBase() {
                  @Override
                  public StreamObserver<BeamFnApi.InstructionResponse> control(
                      StreamObserver<BeamFnApi.InstructionRequest> outboundObserver) {
                    // Send an instruction immediately on connect so it arrives before
                    // outboundObserverFactory.outboundObserverFor(...) returns.
                    outboundObserver.onNext(SUCCESSFUL_REQUEST);
                    Uninterruptibles.putUninterruptibly(outboundServerObservers, outboundObserver);
                    return inboundServerObserver;
                  }
                })
            .build();
    server.start();
    try {
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers = new EnumMap<>(BeamFnApi.InstructionRequest.RequestCase.class);
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.PROCESS_BUNDLE,
          value ->
              BeamFnApi.InstructionResponse.newBuilder()
                  .setProcessBundle(BeamFnApi.ProcessBundleResponse.getDefaultInstance()));

      CountDownLatch inboundOnNextDuringConstruction = new CountDownLatch(1);
      OutboundObserverFactory delayedOutboundFactory =
          new OutboundObserverFactory() {
            @Override
            public <ReqT, RespT> StreamObserver<RespT> outboundObserverFor(
                BasicFactory<ReqT, RespT> baseOutboundObserverFactory,
                StreamObserver<ReqT> inboundObserver) {
              StreamObserver<ReqT> trackingInbound =
                  new StreamObserver<ReqT>() {
                    @Override
                    public void onNext(ReqT value) {
                      inboundObserver.onNext(value);
                      inboundOnNextDuringConstruction.countDown();
                    }

                    @Override
                    public void onError(Throwable t) {
                      inboundObserver.onError(t);
                    }

                    @Override
                    public void onCompleted() {
                      inboundObserver.onCompleted();
                    }
                  };
              StreamObserver<RespT> delegate =
                  baseOutboundObserverFactory.outboundObserverFor(trackingInbound);
              assertTrue(
                  "Expected server request to reach InboundObserver before construction completed",
                  Uninterruptibles.awaitUninterruptibly(
                      inboundOnNextDuringConstruction, 10, TimeUnit.SECONDS));
              return delegate;
            }
          };

      BeamFnControlClient client =
          new BeamFnControlClient(
              apiServiceDescriptor,
              ManagedChannelFactory.createInProcess(),
              delayedOutboundFactory,
              MoreExecutors.directExecutor(),
              handlers);

      assertEquals(SUCCESSFUL_RESPONSE, values.poll(10, TimeUnit.SECONDS));

      // Verify requests arriving after construction continue to be dispatched normally.
      StreamObserver<BeamFnApi.InstructionRequest> outboundServerObserver =
          outboundServerObservers.take();
      outboundServerObserver.onNext(UNKNOWN_HANDLER_REQUEST);
      assertEquals(UNKNOWN_HANDLER_RESPONSE, values.poll(10, TimeUnit.SECONDS));

      outboundServerObserver.onCompleted();
      client.terminationFuture().get(10, TimeUnit.SECONDS);
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  public void testRequestAndCompletionReceivedBeforeOutboundObserverInitialized() throws Exception {
    CallStreamObserver<BeamFnApi.InstructionResponse> inboundServerObserver =
        TestStreams.<BeamFnApi.InstructionResponse>withOnNext(response -> {}).build();

    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        Endpoints.ApiServiceDescriptor.newBuilder()
            .setUrl(this.getClass().getName() + "-" + UUID.randomUUID().toString())
            .build();
    Server server =
        InProcessServerBuilder.forName(apiServiceDescriptor.getUrl())
            .addService(
                new BeamFnControlGrpc.BeamFnControlImplBase() {
                  @Override
                  public StreamObserver<BeamFnApi.InstructionResponse> control(
                      StreamObserver<BeamFnApi.InstructionRequest> outboundObserver) {
                    // Send a request and immediately complete the server stream while
                    // BeamFnControlClient is still constructing outboundObserver.
                    outboundObserver.onNext(SUCCESSFUL_REQUEST);
                    outboundObserver.onCompleted();
                    return inboundServerObserver;
                  }
                })
            .build();
    server.start();
    try {
      AtomicBoolean handlerRan = new AtomicBoolean();
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers = new EnumMap<>(BeamFnApi.InstructionRequest.RequestCase.class);
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.PROCESS_BUNDLE,
          value -> {
            handlerRan.set(true);
            return BeamFnApi.InstructionResponse.newBuilder()
                .setProcessBundle(BeamFnApi.ProcessBundleResponse.getDefaultInstance());
          });

      BlockingQueue<Object> outboundResponses = new LinkedBlockingQueue<>();
      CountDownLatch inboundCompletedDuringConstruction = new CountDownLatch(1);
      OutboundObserverFactory delayedOutboundFactory =
          new OutboundObserverFactory() {
            @Override
            public <ReqT, RespT> StreamObserver<RespT> outboundObserverFor(
                BasicFactory<ReqT, RespT> baseOutboundObserverFactory,
                StreamObserver<ReqT> inboundObserver) {
              StreamObserver<ReqT> trackingInbound =
                  new StreamObserver<ReqT>() {
                    @Override
                    public void onNext(ReqT value) {
                      inboundObserver.onNext(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                      inboundObserver.onError(t);
                    }

                    @Override
                    public void onCompleted() {
                      inboundObserver.onCompleted();
                      inboundCompletedDuringConstruction.countDown();
                    }
                  };
              StreamObserver<RespT> delegate =
                  baseOutboundObserverFactory.outboundObserverFor(trackingInbound);
              assertTrue(
                  "Expected server completion to reach InboundObserver before construction completed",
                  Uninterruptibles.awaitUninterruptibly(
                      inboundCompletedDuringConstruction, 10, TimeUnit.SECONDS));
              return new StreamObserver<RespT>() {
                @Override
                public void onNext(RespT value) {
                  outboundResponses.add(value);
                  delegate.onNext(value);
                }

                @Override
                public void onError(Throwable t) {
                  delegate.onError(t);
                }

                @Override
                public void onCompleted() {
                  delegate.onCompleted();
                }
              };
            }
          };

      BeamFnControlClient client =
          new BeamFnControlClient(
              apiServiceDescriptor,
              ManagedChannelFactory.createInProcess(),
              delayedOutboundFactory,
              MoreExecutors.directExecutor(),
              handlers);

      assertTrue(
          "Buffered request should be dispatched before stream completion", handlerRan.get());
      assertEquals(SUCCESSFUL_RESPONSE, outboundResponses.poll(10, TimeUnit.SECONDS));
      client.terminationFuture().get(10, TimeUnit.SECONDS);
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  public void testBufferedRequestErrorTakesPrecedenceOverEarlyCompletion() throws Exception {
    CallStreamObserver<BeamFnApi.InstructionResponse> inboundServerObserver =
        TestStreams.<BeamFnApi.InstructionResponse>withOnNext(
                response -> fail(String.format("Unexpected Response %s", response)))
            .build();

    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        Endpoints.ApiServiceDescriptor.newBuilder()
            .setUrl(this.getClass().getName() + "-" + UUID.randomUUID().toString())
            .build();
    Server server =
        InProcessServerBuilder.forName(apiServiceDescriptor.getUrl())
            .addService(
                new BeamFnControlGrpc.BeamFnControlImplBase() {
                  @Override
                  public StreamObserver<BeamFnApi.InstructionResponse> control(
                      StreamObserver<BeamFnApi.InstructionRequest> outboundObserver) {
                    outboundObserver.onNext(FAILURE_REQUEST);
                    outboundObserver.onCompleted();
                    return inboundServerObserver;
                  }
                })
            .build();
    server.start();
    try {
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers = new EnumMap<>(BeamFnApi.InstructionRequest.RequestCase.class);
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.REGISTER,
          value -> {
            throw new Error("Test Error");
          });

      BlockingQueue<Throwable> outboundErrors = new LinkedBlockingQueue<>();
      CountDownLatch inboundCompletedDuringConstruction = new CountDownLatch(1);
      OutboundObserverFactory delayedOutboundFactory =
          new OutboundObserverFactory() {
            @Override
            public <ReqT, RespT> StreamObserver<RespT> outboundObserverFor(
                BasicFactory<ReqT, RespT> baseOutboundObserverFactory,
                StreamObserver<ReqT> inboundObserver) {
              StreamObserver<ReqT> trackingInbound =
                  new StreamObserver<ReqT>() {
                    @Override
                    public void onNext(ReqT value) {
                      inboundObserver.onNext(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                      inboundObserver.onError(t);
                    }

                    @Override
                    public void onCompleted() {
                      inboundObserver.onCompleted();
                      inboundCompletedDuringConstruction.countDown();
                    }
                  };
              StreamObserver<RespT> delegate =
                  baseOutboundObserverFactory.outboundObserverFor(trackingInbound);
              assertTrue(
                  "Expected server completion to reach InboundObserver before construction completed",
                  Uninterruptibles.awaitUninterruptibly(
                      inboundCompletedDuringConstruction, 10, TimeUnit.SECONDS));
              return new StreamObserver<RespT>() {
                @Override
                public void onNext(RespT value) {
                  delegate.onNext(value);
                }

                @Override
                public void onError(Throwable t) {
                  outboundErrors.add(t);
                  delegate.onError(t);
                }

                @Override
                public void onCompleted() {
                  delegate.onCompleted();
                }
              };
            }
          };

      BeamFnControlClient client =
          new BeamFnControlClient(
              apiServiceDescriptor,
              ManagedChannelFactory.createInProcess(),
              delayedOutboundFactory,
              runnable -> {
                Error expected = assertThrows(Error.class, runnable::run);
                assertThat(expected.getMessage(), containsString("Test Error"));
              },
              handlers);

      assertThat(outboundErrors.poll(10, TimeUnit.SECONDS), not(nullValue()));
      try {
        client.terminationFuture().get(10, TimeUnit.SECONDS);
        fail("The future should have terminated with the buffered request's Error");
      } catch (ExecutionException errorWrapper) {
        assertThat(errorWrapper.getCause().getMessage(), containsString("Test Error"));
      }
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  public void testRequestAndErrorReceivedBeforeOutboundObserverInitialized() throws Exception {
    CallStreamObserver<BeamFnApi.InstructionResponse> inboundServerObserver =
        TestStreams.<BeamFnApi.InstructionResponse>withOnNext(response -> {}).build();

    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        Endpoints.ApiServiceDescriptor.newBuilder()
            .setUrl(this.getClass().getName() + "-" + UUID.randomUUID().toString())
            .build();
    Server server =
        InProcessServerBuilder.forName(apiServiceDescriptor.getUrl())
            .addService(
                new BeamFnControlGrpc.BeamFnControlImplBase() {
                  @Override
                  public StreamObserver<BeamFnApi.InstructionResponse> control(
                      StreamObserver<BeamFnApi.InstructionRequest> outboundObserver) {
                    outboundObserver.onNext(SUCCESSFUL_REQUEST);
                    outboundObserver.onError(
                        Status.ABORTED.withDescription("Server Error").asRuntimeException());
                    return inboundServerObserver;
                  }
                })
            .build();
    server.start();
    try {
      AtomicBoolean handlerRan = new AtomicBoolean();
      EnumMap<
              BeamFnApi.InstructionRequest.RequestCase,
              ThrowingFunction<BeamFnApi.InstructionRequest, BeamFnApi.InstructionResponse.Builder>>
          handlers = new EnumMap<>(BeamFnApi.InstructionRequest.RequestCase.class);
      handlers.put(
          BeamFnApi.InstructionRequest.RequestCase.PROCESS_BUNDLE,
          value -> {
            handlerRan.set(true);
            return BeamFnApi.InstructionResponse.newBuilder()
                .setProcessBundle(BeamFnApi.ProcessBundleResponse.getDefaultInstance());
          });

      BlockingQueue<Object> outboundResponses = new LinkedBlockingQueue<>();
      CountDownLatch inboundErrorDuringConstruction = new CountDownLatch(1);
      OutboundObserverFactory delayedOutboundFactory =
          new OutboundObserverFactory() {
            @Override
            public <ReqT, RespT> StreamObserver<RespT> outboundObserverFor(
                BasicFactory<ReqT, RespT> baseOutboundObserverFactory,
                StreamObserver<ReqT> inboundObserver) {
              StreamObserver<ReqT> trackingInbound =
                  new StreamObserver<ReqT>() {
                    @Override
                    public void onNext(ReqT value) {
                      inboundObserver.onNext(value);
                    }

                    @Override
                    public void onError(Throwable t) {
                      inboundObserver.onError(t);
                      inboundErrorDuringConstruction.countDown();
                    }

                    @Override
                    public void onCompleted() {
                      inboundObserver.onCompleted();
                    }
                  };
              StreamObserver<RespT> delegate =
                  baseOutboundObserverFactory.outboundObserverFor(trackingInbound);
              assertTrue(
                  "Expected server error to reach InboundObserver before construction completed",
                  Uninterruptibles.awaitUninterruptibly(
                      inboundErrorDuringConstruction, 10, TimeUnit.SECONDS));
              return new StreamObserver<RespT>() {
                @Override
                public void onNext(RespT value) {
                  outboundResponses.add(value);
                  delegate.onNext(value);
                }

                @Override
                public void onError(Throwable t) {
                  delegate.onError(t);
                }

                @Override
                public void onCompleted() {
                  delegate.onCompleted();
                }
              };
            }
          };

      BeamFnControlClient client =
          new BeamFnControlClient(
              apiServiceDescriptor,
              ManagedChannelFactory.createInProcess(),
              delayedOutboundFactory,
              MoreExecutors.directExecutor(),
              handlers);

      assertTrue("Buffered request should be dispatched before stream error", handlerRan.get());
      assertEquals(SUCCESSFUL_RESPONSE, outboundResponses.poll(10, TimeUnit.SECONDS));
      ExecutionException errorWrapper =
          assertThrows(
              ExecutionException.class, () -> client.terminationFuture().get(10, TimeUnit.SECONDS));
      assertThat(errorWrapper.getCause().getMessage(), containsString("Server Error"));
    } finally {
      server.shutdownNow();
    }
  }
}
