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
package org.apache.beam.fn.harness.stream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.fn.harness.data.BeamFnDataGrpcClient;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.Elements;
import org.apache.beam.model.fnexecution.v1.BeamFnControlGrpc;
import org.apache.beam.model.fnexecution.v1.BeamFnDataGrpc;
import org.apache.beam.model.fnexecution.v1.BeamFnStateGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.sdk.fn.channel.AddHarnessIdInterceptor;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.fn.stream.BufferingStreamObserver;
import org.apache.beam.sdk.fn.stream.DirectStreamObserver;
import org.apache.beam.sdk.fn.stream.ForwardingClientResponseObserver;
import org.apache.beam.sdk.fn.stream.OutboundObserverFactory;
import org.apache.beam.sdk.fn.test.TestStreams;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.CallOptions;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Channel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientInterceptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ManagedChannel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.MethodDescriptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.netty.NettyServerBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.CallStreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.ServerCallStreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

/** Tests for {@link HarnessStreamFactories}. */
@RunWith(JUnit4.class)
public class HarnessStreamFactoriesTest {
  @Mock private StreamObserver<Integer> mockRequestObserver;
  @Mock private CallStreamObserver<String> mockResponseObserver;

  @Before
  public void setUp() {
    MockitoAnnotations.initMocks(this);
  }

  @Test
  public void testDefaultPerStreamFactories() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);

    HarnessStreamFactories factories =
        HarnessStreamFactories.create(PipelineOptionsFactory.create(), baseFactory);

    assertDirectMaxMessages(factories.getData().getOutboundObserverFactory(), 0);
    assertDirectMaxMessages(factories.getState().getOutboundObserverFactory(), 0);
    assertDirectMaxMessages(factories.getControl().getOutboundObserverFactory(), 0);

    assertEquals(
        Integer.valueOf((int) HarnessStreamFactories.PER_STREAM_RESERVED_BYTES),
        captureOnReadyThreshold(
            factories.getData().getChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertEquals(
        Integer.valueOf((int) HarnessStreamFactories.PER_STREAM_RESERVED_BYTES),
        captureOnReadyThreshold(
            factories.getState().getChannelFactory().withDirectExecutor(),
            BeamFnStateGrpc.getStateMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertEquals(
        Integer.valueOf((int) HarnessStreamFactories.PER_STREAM_RESERVED_BYTES),
        captureOnReadyThreshold(
            factories.getControl().getChannelFactory(),
            BeamFnControlGrpc.getControlMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    // Unary RPCs sharing the control channel must not get an onReadyThreshold.
    assertNull(
        captureOnReadyThreshold(
            factories.getControl().getChannelFactory(),
            BeamFnControlGrpc.getGetProcessBundleDescriptorMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    // Base channel factory must not have an onReadyThreshold interceptor.
    assertNull(
        captureOnReadyThreshold(
            factories.getBaseChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
  }

  @Test
  public void testCustomAndZeroPerStreamOptions() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);
    PipelineOptions options =
        PipelineOptionsFactory.fromArgs(
                "--dataOutboundBufferSizeBytes=0",
                "--stateOutboundBufferSizeBytes=4096",
                "--controlOutboundBufferSizeBytes=8192")
            .create();

    HarnessStreamFactories factories = HarnessStreamFactories.create(options, baseFactory);

    assertDirectMaxMessages(factories.getData().getOutboundObserverFactory(), 100);
    assertDirectMaxMessages(factories.getState().getOutboundObserverFactory(), 0);
    assertDirectMaxMessages(factories.getControl().getOutboundObserverFactory(), 0);

    assertNull(
        captureOnReadyThreshold(
            factories.getData().getChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertEquals(
        Integer.valueOf(4096),
        captureOnReadyThreshold(
            factories.getState().getChannelFactory(),
            BeamFnStateGrpc.getStateMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertEquals(
        Integer.valueOf(8192),
        captureOnReadyThreshold(
            factories.getControl().getChannelFactory(),
            BeamFnControlGrpc.getControlMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
  }

  @Test
  public void testLargeTotalBufferSizeUsesPerStreamReservedThreshold() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);
    PipelineOptions options =
        PipelineOptionsFactory.fromArgs(
                "--dataOutboundBufferSizeBytes=" + (3L * 1024 * 1024 * 1024),
                "--stateOutboundBufferSizeBytes=" + (Integer.MAX_VALUE + 1L))
            .create();

    HarnessStreamFactories factories = HarnessStreamFactories.create(options, baseFactory);

    assertDirectMaxMessages(factories.getData().getOutboundObserverFactory(), 0);
    assertDirectMaxMessages(factories.getState().getOutboundObserverFactory(), 0);
    assertEquals(
        Integer.valueOf((int) HarnessStreamFactories.PER_STREAM_RESERVED_BYTES),
        captureOnReadyThreshold(
            factories.getData().getChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertEquals(
        Integer.valueOf((int) HarnessStreamFactories.PER_STREAM_RESERVED_BYTES),
        captureOnReadyThreshold(
            factories.getState().getChannelFactory(),
            BeamFnStateGrpc.getStateMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
  }

  @Test
  public void testPreservesExplicitOnReadyThreshold() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);

    HarnessStreamFactories factories =
        HarnessStreamFactories.create(PipelineOptionsFactory.create(), baseFactory);

    assertEquals(
        Integer.valueOf(1234),
        captureOnReadyThreshold(
            factories.getData().getChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT.withOnReadyThreshold(1234),
            capturedOptions));
  }

  @Test
  public void testBufferedStreamExperiment() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);
    PipelineOptions options =
        PipelineOptionsFactory.fromArgs(
                "--experiments=beam_fn_api_buffered_stream,beam_fn_api_buffered_stream_buffer_size=4")
            .create();

    HarnessStreamFactories factories = HarnessStreamFactories.create(options, baseFactory);

    assertBufferedSize(factories.getData().getOutboundObserverFactory(), 4);
    assertBufferedSize(factories.getState().getOutboundObserverFactory(), 4);
    assertBufferedSize(factories.getControl().getOutboundObserverFactory(), 4);

    assertNull(
        captureOnReadyThreshold(
            factories.getData().getChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertNull(
        captureOnReadyThreshold(
            factories.getState().getChannelFactory(),
            BeamFnStateGrpc.getStateMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
    assertNull(
        captureOnReadyThreshold(
            factories.getControl().getChannelFactory(),
            BeamFnControlGrpc.getControlMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
  }

  @Test
  public void testUniform() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);
    OutboundObserverFactory trivial = OutboundObserverFactory.trivial();

    HarnessStreamFactories factories = HarnessStreamFactories.uniform(baseFactory, trivial);

    assertSame(baseFactory, factories.getBaseChannelFactory());
    assertSame(baseFactory, factories.getData().getChannelFactory());
    assertSame(baseFactory, factories.getState().getChannelFactory());
    assertSame(baseFactory, factories.getControl().getChannelFactory());
    assertSame(trivial, factories.getData().getOutboundObserverFactory());
    assertSame(trivial, factories.getState().getOutboundObserverFactory());
    assertSame(trivial, factories.getControl().getOutboundObserverFactory());
    assertNull(
        captureOnReadyThreshold(
            factories.getData().getChannelFactory(),
            BeamFnDataGrpc.getDataMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
  }

  @Test
  public void testWithInterceptorsPreservesThreshold() {
    AtomicReference<CallOptions> capturedOptions = new AtomicReference<>();
    ManagedChannelFactory baseFactory = captureChannelFactory(capturedOptions);
    PipelineOptions options =
        PipelineOptionsFactory.fromArgs("--controlOutboundBufferSizeBytes=4096").create();

    HarnessStreamFactories factories =
        HarnessStreamFactories.create(options, baseFactory)
            .withInterceptors(Collections.singletonList(AddHarnessIdInterceptor.create("id")));

    assertEquals(
        Integer.valueOf(4096),
        captureOnReadyThreshold(
            factories.getControl().getChannelFactory(),
            BeamFnControlGrpc.getControlMethod(),
            CallOptions.DEFAULT,
            capturedOptions));
  }

  @Test
  public void testNettyLoopbackBackpressureHonorsOnReadyThreshold() throws Exception {
    int thresholdBytes = 512 * 1024;
    int messagePayloadBytes = 60 * 1024;
    int totalMessages = 40;

    CountDownLatch serverStreamOpened = new CountDownLatch(1);
    CountDownLatch allReceived = new CountDownLatch(totalMessages);
    AtomicInteger receivedCount = new AtomicInteger();
    AtomicReference<ServerCallStreamObserver<Elements>> serverObserverRef = new AtomicReference<>();

    Server server =
        NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
            .flowControlWindow(65535)
            .addService(
                new BeamFnDataGrpc.BeamFnDataImplBase() {
                  @Override
                  public StreamObserver<Elements> data(StreamObserver<Elements> responseObserver) {
                    ServerCallStreamObserver<Elements> serverObserver =
                        (ServerCallStreamObserver<Elements>) responseObserver;
                    serverObserver.disableAutoRequest();
                    serverObserverRef.set(serverObserver);
                    serverStreamOpened.countDown();
                    return new StreamObserver<Elements>() {
                      @Override
                      public void onNext(Elements value) {
                        receivedCount.incrementAndGet();
                        allReceived.countDown();
                      }

                      @Override
                      public void onError(Throwable t) {}

                      @Override
                      public void onCompleted() {
                        serverObserver.onCompleted();
                      }
                    };
                  }
                })
            .build();
    server.start();
    ManagedChannel channel = null;
    try {
      PipelineOptions options =
          PipelineOptionsFactory.fromArgs("--dataOutboundBufferSizeBytes=" + thresholdBytes)
              .create();
      HarnessStreamFactories factories = HarnessStreamFactories.create(options);
      channel =
          factories
              .getData()
              .getChannelFactory()
              .forDescriptor(
                  ApiServiceDescriptor.newBuilder()
                      .setUrl("localhost:" + server.getPort())
                      .build());

      BeamFnDataGrpc.BeamFnDataStub stub = BeamFnDataGrpc.newStub(channel);
      StreamObserver<Elements> outboundObserver =
          factories
              .getData()
              .getOutboundObserverFactory()
              .outboundObserverFor(
                  stub::data, TestStreams.<Elements>withOnNext(ignored -> {}).build());

      Elements message =
          Elements.newBuilder()
              .addData(
                  Elements.Data.newBuilder()
                      .setInstructionId("inst")
                      .setTransformId("tx")
                      .setData(ByteString.copyFrom(new byte[messagePayloadBytes]))
                      .build())
              .build();

      AtomicInteger sentCount = new AtomicInteger();
      CountDownLatch senderDone = new CountDownLatch(1);
      AtomicReference<Throwable> senderError = new AtomicReference<>();
      Thread senderThread =
          new Thread(
              () -> {
                try {
                  for (int i = 0; i < totalMessages; i++) {
                    outboundObserver.onNext(message);
                    sentCount.incrementAndGet();
                  }
                  outboundObserver.onCompleted();
                } catch (Throwable t) {
                  senderError.set(t);
                } finally {
                  senderDone.countDown();
                }
              },
              "netty-backpressure-sender");
      senderThread.start();
      try {
        assertTrue(
            "Timed out waiting for server stream", serverStreamOpened.await(10, TimeUnit.SECONDS));

        // Wait until the sender has sent messages and blocked on DirectStreamObserver.onNext
        // (phaser.awaitAdvanceInterruptibly puts the thread in TIMED_WAITING).
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadlineNanos
            && senderDone.getCount() > 0
            && !(sentCount.get() > 0 && senderThread.getState() == Thread.State.TIMED_WAITING)) {
          Thread.sleep(10);
        }

        int sentBeforeUnblock = sentCount.get();
        assertNull("Sender threw unexpectedly", senderError.get());
        assertTrue(
            "Expected DirectStreamObserver to block before sending all "
                + totalMessages
                + " messages, but sent "
                + sentBeforeUnblock,
            sentBeforeUnblock < totalMessages);
        assertTrue(
            "Expected at least 512 KiB (8 x 60 KiB) sent before blocking (proving custom "
                + "onReadyThreshold took effect instead of 32 KiB default), but sent "
                + sentBeforeUnblock,
            sentBeforeUnblock >= 8);

        // Drain on the server to trigger HTTP/2 WINDOW_UPDATE and client onReady notification.
        serverObserverRef.get().request(totalMessages);

        assertTrue(
            "Timed out waiting for sender to finish", senderDone.await(10, TimeUnit.SECONDS));
        assertTrue(
            "Timed out waiting for server to receive all messages",
            allReceived.await(10, TimeUnit.SECONDS));
        assertNull("Sender threw unexpectedly", senderError.get());
        assertEquals(totalMessages, receivedCount.get());
      } finally {
        senderThread.interrupt();
        senderThread.join(5000);
      }
    } finally {
      if (channel != null) {
        channel.shutdownNow();
      }
      server.shutdownNow();
    }
  }

  @Test
  public void testNettyLoopbackSharedPoolAcrossMultipleNamedStreams() throws Exception {
    // Total 6 MiB across 2 named streams (1 MiB reserved each -> 4 MiB common pool -> 0.5 MiB
    // soft-reserve each, 3 MiB slop). Stream A can take up to ~4.5 MiB (1 + 0.5 + 3) and blocks;
    // Stream B still gets its 1 MiB reserved + 0.5 MiB soft-reserve while Stream A is stalled;
    // draining Stream A wakes Stream B to finish.
    long totalBufferBytes = 6L * 1024 * 1024;
    int messagePayloadBytes = 256 * 1024;
    int totalMessagesPerStream = 28; // 7 MiB per stream (> 6 MiB total)

    CountDownLatch twoStreamsOpened = new CountDownLatch(2);
    AtomicInteger totalReceived = new AtomicInteger();
    CountDownLatch allReceived = new CountDownLatch(totalMessagesPerStream * 2);
    List<ServerCallStreamObserver<Elements>> serverObservers =
        Collections.synchronizedList(new ArrayList<>());

    Server server =
        NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
            .flowControlWindow(65535)
            .maxInboundMessageSize(Integer.MAX_VALUE)
            .addService(
                new BeamFnDataGrpc.BeamFnDataImplBase() {
                  @Override
                  public StreamObserver<Elements> data(StreamObserver<Elements> responseObserver) {
                    ServerCallStreamObserver<Elements> serverObserver =
                        (ServerCallStreamObserver<Elements>) responseObserver;
                    serverObserver.disableAutoRequest();
                    serverObservers.add(serverObserver);
                    twoStreamsOpened.countDown();
                    return new StreamObserver<Elements>() {
                      @Override
                      public void onNext(Elements value) {
                        totalReceived.incrementAndGet();
                        allReceived.countDown();
                      }

                      @Override
                      public void onError(Throwable t) {}

                      @Override
                      public void onCompleted() {
                        serverObserver.onCompleted();
                      }
                    };
                  }
                })
            .build();
    server.start();
    BeamFnDataGrpcClient dataClient = null;
    try {
      PipelineOptions options =
          PipelineOptionsFactory.fromArgs("--dataOutboundBufferSizeBytes=" + totalBufferBytes)
              .create();
      HarnessStreamFactories factories = HarnessStreamFactories.create(options);
      dataClient =
          new BeamFnDataGrpcClient(
              factories.getData().getChannelFactory()::forDescriptor,
              factories.getData().getOutboundObserverFactory());
      ApiServiceDescriptor descriptor =
          ApiServiceDescriptor.newBuilder().setUrl("localhost:" + server.getPort()).build();

      StreamObserver<Elements> streamA = dataClient.getOutboundObserver(descriptor, "stream-a");
      StreamObserver<Elements> streamB = dataClient.getOutboundObserver(descriptor, "stream-b");

      assertTrue(
          "Timed out waiting for both server streams",
          twoStreamsOpened.await(10, TimeUnit.SECONDS));

      Elements message =
          Elements.newBuilder()
              .addData(
                  Elements.Data.newBuilder()
                      .setInstructionId("inst")
                      .setTransformId("tx")
                      .setData(ByteString.copyFrom(new byte[messagePayloadBytes]))
                      .build())
              .build();

      AtomicInteger sentA = new AtomicInteger();
      AtomicInteger sentB = new AtomicInteger();
      CountDownLatch doneA = new CountDownLatch(1);
      CountDownLatch doneB = new CountDownLatch(1);
      AtomicReference<Throwable> errorRef = new AtomicReference<>();

      Thread threadA =
          new Thread(
              () -> {
                try {
                  for (int i = 0; i < totalMessagesPerStream; i++) {
                    streamA.onNext(message);
                    sentA.incrementAndGet();
                  }
                  streamA.onCompleted();
                } catch (Throwable t) {
                  errorRef.compareAndSet(null, t);
                } finally {
                  doneA.countDown();
                }
              },
              "shared-pool-sender-a");
      threadA.start();

      Thread threadB = null;
      try {
        // Wait for Stream A to fill its reserved + soft-reserve + slop and block.
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadlineNanos
            && doneA.getCount() > 0
            && !(sentA.get() > 0 && threadA.getState() == Thread.State.TIMED_WAITING)) {
          Thread.sleep(10);
        }
        int sentABeforeB = sentA.get();
        assertNull("Sender threw unexpectedly", errorRef.get());
        assertTrue(
            "Expected Stream A to block below 7 MiB (shared pool limit ~4.5 MiB), sent "
                + sentABeforeB,
            sentABeforeB < totalMessagesPerStream);
        assertTrue(
            "Expected Stream A to send beyond 1 MiB reserved via pool (>= 12 x 256 KiB), sent "
                + sentABeforeB,
            sentABeforeB >= 12);

        // Now start Stream B while Stream A is stalled: Stream B must still make progress using
        // its 1 MiB reserved + 0.5 MiB soft-reserve before blocking.
        threadB =
            new Thread(
                () -> {
                  try {
                    for (int i = 0; i < totalMessagesPerStream; i++) {
                      streamB.onNext(message);
                      sentB.incrementAndGet();
                    }
                    streamB.onCompleted();
                  } catch (Throwable t) {
                    errorRef.compareAndSet(null, t);
                  } finally {
                    doneB.countDown();
                  }
                },
                "shared-pool-sender-b");
        threadB.start();

        long deadlineB = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadlineB
            && doneB.getCount() > 0
            && !(sentB.get() > 0 && threadB.getState() == Thread.State.TIMED_WAITING)) {
          Thread.sleep(10);
        }
        int sentBWhileAStalled = sentB.get();
        assertNull("Sender threw unexpectedly", errorRef.get());
        assertTrue(
            "Expected Stream B to send at least 1 MiB reserved + soft-reserve (>= 4 x 256 KiB), "
                + "sent "
                + sentBWhileAStalled,
            sentBWhileAStalled >= 4);
        assertTrue(
            "Expected Stream B to block before completing all " + totalMessagesPerStream,
            sentBWhileAStalled < totalMessagesPerStream);

        // Drain both streams on the server -> both senders unblock and complete cleanly.
        for (ServerCallStreamObserver<Elements> observer : serverObservers) {
          observer.request(totalMessagesPerStream);
        }

        assertTrue("Timed out waiting for Stream A", doneA.await(10, TimeUnit.SECONDS));
        assertTrue("Timed out waiting for Stream B", doneB.await(10, TimeUnit.SECONDS));
        assertTrue(
            "Timed out waiting for server to receive all messages",
            allReceived.await(10, TimeUnit.SECONDS));
        assertNull("Sender threw unexpectedly", errorRef.get());
        assertEquals(totalMessagesPerStream * 2, totalReceived.get());
      } finally {
        threadA.interrupt();
        threadA.join(5000);
        if (threadB != null) {
          threadB.interrupt();
          threadB.join(5000);
        }
      }
    } finally {
      if (dataClient != null) {
        dataClient.close();
      }
      server.shutdownNow();
    }
  }

  private ManagedChannelFactory captureChannelFactory(
      AtomicReference<CallOptions> capturedOptions) {
    return ManagedChannelFactory.createInProcess()
        .withInterceptors(
            Collections.singletonList(
                new ClientInterceptor() {
                  @Override
                  public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                      MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                    capturedOptions.set(callOptions);
                    return next.newCall(method, callOptions);
                  }
                }));
  }

  private Integer captureOnReadyThreshold(
      ManagedChannelFactory channelFactory,
      MethodDescriptor<?, ?> method,
      CallOptions callOptions,
      AtomicReference<CallOptions> capturedOptions) {
    capturedOptions.set(null);
    ManagedChannel channel =
        channelFactory.forDescriptor(
            ApiServiceDescriptor.newBuilder().setUrl("test-" + UUID.randomUUID()).build());
    try {
      channel.newCall(method, callOptions);
      return capturedOptions.get().getOnReadyThreshold();
    } finally {
      channel.shutdownNow();
    }
  }

  private void assertDirectMaxMessages(
      OutboundObserverFactory factory, int expectedMaxMessagesBeforeCheck) {
    StreamObserver<String> observer =
        factory.outboundObserverFor(this::fakeFactory, mockRequestObserver);
    assertThat(observer, instanceOf(DirectStreamObserver.class));
    assertEquals(
        expectedMaxMessagesBeforeCheck,
        ((DirectStreamObserver<String>) observer).getMaxMessagesBeforeCheck());
  }

  private void assertBufferedSize(OutboundObserverFactory factory, int expectedBufferSize) {
    StreamObserver<String> observer =
        factory.outboundObserverFor(this::fakeFactory, mockRequestObserver);
    assertThat(observer, instanceOf(BufferingStreamObserver.class));
    assertEquals(expectedBufferSize, ((BufferingStreamObserver<String>) observer).getBufferSize());
  }

  private StreamObserver<String> fakeFactory(StreamObserver<Integer> observer) {
    assertThat(observer, instanceOf(ForwardingClientResponseObserver.class));
    return mockResponseObserver;
  }
}
