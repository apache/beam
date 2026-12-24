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

import com.google.common.collect.ImmutableList;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import org.apache.beam.fn.harness.data.BeamFnDataGrpcClient;
import org.apache.beam.fn.harness.stream.HarnessStreamFactories;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.Elements;
import org.apache.beam.model.fnexecution.v1.BeamFnDataGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.sdk.fn.channel.AddHarnessIdInterceptor;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.netty.NettyServerBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;

/**
 * Benchmarks outbound streaming throughput for {@link BeamFnDataGrpcClient} created via {@link
 * HarnessStreamFactories}, comparing the legacy periodic readiness check ({@code
 * outboundBufferSizeBytes=0}) against the shared outbound memory pool ({@code
 * outboundBufferSizeBytes=104857600}) for both single-stream and multi-stream named-data workloads.
 */
public class BeamFnDataGrpcClientBenchmark {

  private static final String WORKER_ID = "benchmark_worker";
  private static final long SERVER_SLEEP_MS = 1L;
  private static final int MULTI_STREAM_THREADS = 8;

  /**
   * Minimal in-memory Beam Fn Data service that counts received elements across one or more streams
   * and optionally sleeps 1 ms periodically per stream to simulate channel backpressure.
   */
  public static class CountingDataService extends BeamFnDataGrpc.BeamFnDataImplBase {
    private final int elementsBeforeSleep;
    private final LongAdder receivedElements = new LongAdder();
    private final AtomicInteger completedStreams = new AtomicInteger();
    private final Phaser openStreamsPhaser = new Phaser(1);
    private volatile boolean sleepEnabled = true;

    public CountingDataService(int elementsBeforeSleep) {
      this.elementsBeforeSleep = elementsBeforeSleep;
    }

    /** Registers an expected client stream before opening it so teardown waits for it. */
    public void expectStream() {
      openStreamsPhaser.register();
    }

    @Override
    public StreamObserver<Elements> data(StreamObserver<Elements> responseObserver) {
      AtomicBoolean streamDone = new AtomicBoolean();
      return new StreamObserver<Elements>() {
        private long streamReceived = 0;

        @Override
        public void onNext(Elements value) {
          receivedElements.increment();
          streamReceived++;
          if (sleepEnabled
              && elementsBeforeSleep > 0
              && streamReceived % elementsBeforeSleep == 0) {
            try {
              Thread.sleep(SERVER_SLEEP_MS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        }

        @Override
        public void onError(Throwable t) {
          if (streamDone.compareAndSet(false, true)) {
            openStreamsPhaser.arriveAndDeregister();
          }
        }

        @Override
        public void onCompleted() {
          responseObserver.onCompleted();
          if (streamDone.compareAndSet(false, true)) {
            completedStreams.incrementAndGet();
            openStreamsPhaser.arriveAndDeregister();
          }
        }
      };
    }

    public void disableSleep() {
      sleepEnabled = false;
    }

    public long getReceivedElements() {
      return receivedElements.sum();
    }

    public int getCompletedStreams() {
      return completedStreams.get();
    }

    public boolean awaitAllStreamsCompleted(long timeout, TimeUnit unit)
        throws InterruptedException {
      int phase = openStreamsPhaser.arriveAndDeregister();
      if (phase < 0) {
        return true;
      }
      try {
        openStreamsPhaser.awaitAdvanceInterruptibly(phase, timeout, unit);
        return true;
      } catch (TimeoutException e) {
        return false;
      }
    }
  }

  /**
   * Shared benchmark state configuring an in-memory Netty gRPC server and {@link
   * BeamFnDataGrpcClient} via {@link HarnessStreamFactories} (matching {@link
   * org.apache.beam.fn.harness.FnHarness}).
   */
  @State(Scope.Benchmark)
  public static class DataClientState {
    /** 0 = legacy 100-message check (32 KiB default threshold); 104857600 = 100 MiB shared pool. */
    @Param({"0", "104857600"})
    public long outboundBufferSizeBytes = 104857600L;

    /** Message payload sizes: 1 B, 1 KiB, 1 MiB. */
    @Param({"1", "1024", "1048576"})
    public int messageSizeBytes = 1024;

    /**
     * Number of elements received by the server per stream before sleeping 1 ms to simulate channel
     * backpressure (0 disables sleeping).
     */
    @Param({"0", "13"})
    public int elementsBeforeServerSleep = 0;

    public CountingDataService serverService;
    public Server server;
    public ApiServiceDescriptor apiServiceDescriptor;
    public BeamFnDataGrpcClient dataClient;
    public Elements message;
    private final AtomicInteger nextStreamId = new AtomicInteger();
    private final List<StreamObserver<Elements>> createdObservers = new CopyOnWriteArrayList<>();

    @Setup(Level.Trial)
    public void setUp() throws Exception {
      nextStreamId.set(0);
      createdObservers.clear();
      serverService = new CountingDataService(elementsBeforeServerSleep);
      // Use an in-process Netty loopback server rather than InProcessServerBuilder because gRPC's
      // InProcessClientStream ignores CallOptions.onReadyThreshold. Use directExecutor() on the
      // counting server so per-message executor handoffs on the server do not bottleneck small
      // messages.
      server =
          NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
              .directExecutor()
              .maxInboundMessageSize(Integer.MAX_VALUE)
              .addService(serverService)
              .build();
      server.start();
      apiServiceDescriptor =
          ApiServiceDescriptor.newBuilder().setUrl("localhost:" + server.getPort()).build();

      PipelineOptions options =
          PipelineOptionsFactory.fromArgs(
                  "--dataOutboundBufferSizeBytes=" + outboundBufferSizeBytes)
              .create();
      HarnessStreamFactories streamFactories =
          HarnessStreamFactories.create(options, ManagedChannelFactory.createDefault())
              .withInterceptors(ImmutableList.of(AddHarnessIdInterceptor.create(WORKER_ID)));
      dataClient =
          new BeamFnDataGrpcClient(
              streamFactories.getData().getChannelFactory()::forDescriptor,
              streamFactories.getData().getOutboundObserverFactory());
      message =
          Elements.newBuilder()
              .addData(
                  Elements.Data.newBuilder()
                      .setInstructionId("inst")
                      .setTransformId("tx")
                      .setData(ByteString.copyFrom(new byte[messageSizeBytes]))
                      .build())
              .build();
    }

    public StreamObserver<Elements> createNamedOutboundObserver() {
      serverService.expectStream();
      int id = nextStreamId.getAndIncrement();
      String dataStreamId = id == 0 ? "" : "stream-" + id;
      StreamObserver<Elements> observer =
          dataClient.getOutboundObserver(apiServiceDescriptor, dataStreamId);
      createdObservers.add(observer);
      return observer;
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
      // Stop periodic server sleeps before half-closing so buffered messages drain quickly.
      serverService.disableSleep();
      for (StreamObserver<Elements> observer : createdObservers) {
        observer.onCompleted();
      }
      boolean allCompleted = serverService.awaitAllStreamsCompleted(30, TimeUnit.SECONDS);
      dataClient.close();
      server.shutdown();
      if (!server.awaitTermination(30, TimeUnit.SECONDS)) {
        server.shutdownNow();
      }
      if (!allCompleted || serverService.getCompletedStreams() != createdObservers.size()) {
        throw new IllegalStateException(
            "Expected all "
                + createdObservers.size()
                + " streams to complete cleanly, but completed "
                + serverService.getCompletedStreams());
      }
      if (serverService.getReceivedElements() <= 0) {
        throw new IllegalStateException(
            "Server expected greater than zero elements. Benchmark misconfigured?");
      }
    }
  }

  /** Per-thread outbound named data stream sharing {@link DataClientState}'s memory pool. */
  @State(Scope.Thread)
  public static class StreamState {
    public StreamObserver<Elements> outboundObserver;

    @Setup(Level.Trial)
    public void setUp(DataClientState clientState) {
      outboundObserver = clientState.createNamedOutboundObserver();
    }
  }

  @Benchmark
  @BenchmarkMode(Mode.Throughput)
  @OutputTimeUnit(TimeUnit.SECONDS)
  @Threads(1)
  public void sendData(DataClientState state, StreamState streamState) {
    streamState.outboundObserver.onNext(state.message);
  }

  @Benchmark
  @BenchmarkMode(Mode.Throughput)
  @OutputTimeUnit(TimeUnit.SECONDS)
  @Threads(MULTI_STREAM_THREADS)
  public void sendDataMultipleStreams(DataClientState state, StreamState streamState) {
    streamState.outboundObserver.onNext(state.message);
  }
}
