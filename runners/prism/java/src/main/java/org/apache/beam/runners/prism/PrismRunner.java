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
package org.apache.beam.runners.prism;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.base.Strings;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.beam.model.jobmanagement.v1.JobApi.GetJobsRequest;
import org.apache.beam.model.jobmanagement.v1.JobServiceGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.runners.portability.PortableRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.PipelineRunner;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PortablePipelineOptions;
import org.apache.beam.sdk.util.construction.Environments;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ManagedChannel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link PipelineRunner} executed on Prism. Downloads, prepares, and executes the Prism service
 * on behalf of the developer when {@link PipelineRunner#run}ning the pipeline. If users want to
 * submit to an already running Prism service, use the {@link PortableRunner} with the {@link
 * PortablePipelineOptions#getJobEndpoint()} option instead. Prism is a {@link
 * org.apache.beam.runners.portability.PortableRunner} maintained at <a
 * href="https://github.com/apache/beam/tree/master/sdks/go/cmd/prism">sdks/go/cmd/prism</a>. For
 * testing, use {@link TestPrismRunner}.
 */
public class PrismRunner extends PipelineRunner<PipelineResult> {

  private static final Logger LOG = LoggerFactory.getLogger(PrismRunner.class);
  private static final int MAX_START_ATTEMPTS = 3;
  private static final int MAX_PORT_RESERVATION_ATTEMPTS = 16;

  // Tracks ports currently reserved by Prism instances in this JVM so concurrent PrismRunner
  // startups cannot pick the same ephemeral port during the window between findAvailablePort()
  // closing its probe ServerSocket and the child Prism process binding the port.
  private static final ConcurrentHashMap<Integer, Object> RESERVED_PORTS =
      new ConcurrentHashMap<>();

  private final PrismPipelineOptions prismPipelineOptions;

  protected PrismRunner(PrismPipelineOptions prismPipelineOptions) {
    this.prismPipelineOptions = prismPipelineOptions;
  }

  PrismPipelineOptions getPrismPipelineOptions() {
    return prismPipelineOptions;
  }

  /**
   * Invoked from {@link Pipeline#run} where {@link PrismRunner} instantiates using {@link
   * PrismPipelineOptions} configuration details.
   */
  public static PrismRunner fromOptions(PipelineOptions options) {
    PrismPipelineOptions prismPipelineOptions = options.as(PrismPipelineOptions.class);
    validate(prismPipelineOptions);
    assignDefaultsIfNeeded(prismPipelineOptions);
    return new PrismRunner(prismPipelineOptions);
  }

  private static void validate(PrismPipelineOptions options) {
    checkArgument(
        Strings.isNullOrEmpty(options.getJobEndpoint()),
        "when specifying --jobEndpoint, use --runner=PortableRunner instead");
  }

  @Override
  public PipelineResult run(Pipeline pipeline) {
    LOG.info(
        "running Pipeline using {}: defaultEnvironmentType: {}, jobEndpoint: {}",
        PortableRunner.class.getName(),
        prismPipelineOptions.getDefaultEnvironmentType(),
        prismPipelineOptions.getJobEndpoint());

    try {
      PrismExecutor executor = startPrism();
      try {
        PortableRunner delegate = PortableRunner.fromOptions(prismPipelineOptions);
        return new PrismPipelineResult(delegate.run(pipeline), executor::stop);
      } catch (RuntimeException | Error e) {
        try {
          executor.stop();
        } catch (Throwable stopError) {
          e.addSuppressed(stopError);
        }
        throw e;
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  PrismExecutor startPrism() throws IOException {
    checkInterrupted();
    PrismLocator locator = new PrismLocator(prismPipelineOptions);
    String command = locator.resolve();
    String serveHttpFlag =
        String.format(
            PrismExecutor.SERVE_HTTP_FLAG_TEMPLATE, prismPipelineOptions.getEnableWebUI());
    String idleShutdownTimeoutFlag =
        String.format(
            PrismExecutor.IDLE_SHUTDOWN_TIMEOUT, prismPipelineOptions.getIdleShutdownTimeout());
    String logLevelFlag =
        String.format(
            PrismExecutor.LOG_LEVEL_FLAG_TEMPLATE, prismPipelineOptions.getPrismLogLevel());
    for (int attempt = 1; attempt <= MAX_START_ATTEMPTS; attempt++) {
      checkInterrupted();
      Object reservationToken = new Object();
      int port = reserveAvailablePort(reservationToken);
      Runnable releasePort = () -> RESERVED_PORTS.remove(port, reservationToken);
      String endpoint = "localhost:" + port;
      PrismExecutor executor = null;
      try {
        prismPipelineOptions.setJobEndpoint(endpoint);
        executor =
            PrismExecutor.builder()
                .setCommand(command)
                .setArguments(
                    Arrays.asList(
                        String.format(PrismExecutor.JOB_PORT_FLAG_TEMPLATE, port),
                        serveHttpFlag,
                        idleShutdownTimeoutFlag,
                        logLevelFlag))
                .setOnStop(releasePort)
                .build();
        executor.execute();
        if (waitForJobService(executor, port, endpoint)) {
          return executor;
        }
      } catch (IOException | RuntimeException | Error t) {
        try {
          if (executor != null) {
            executor.stop();
          } else {
            releasePort.run();
          }
        } catch (Throwable cleanupError) {
          t.addSuppressed(cleanupError);
        }
        throw t;
      }
      executor.stop();
      LOG.warn("Prism did not start its JobService at {} (attempt {})", endpoint, attempt);
    }
    throw new IOException(
        "Prism failed to start its JobService after " + MAX_START_ATTEMPTS + " attempts");
  }

  private boolean waitForJobService(PrismExecutor executor, int port, String endpoint)
      throws IOException {
    long deadline =
        System.nanoTime() + TimeUnit.SECONDS.toNanos(prismPipelineOptions.getJobServerTimeout());
    ManagedChannel channel =
        ManagedChannelFactory.createDefault()
            .forDescriptor(ApiServiceDescriptor.newBuilder().setUrl(endpoint).build());
    try {
      while (executor.isAlive() && System.nanoTime() < deadline) {
        checkInterrupted();
        // Wait for the listener before connecting gRPC to avoid its reconnect backoff on startup.
        try (Socket socket = new Socket()) {
          socket.connect(
              new InetSocketAddress("localhost", port),
              (int)
                  Math.max(
                      1,
                      Math.min(100, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()))));
          long remaining = deadline - System.nanoTime();
          if (remaining <= 0) {
            return false;
          }
          JobServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(
                  Math.min(remaining, TimeUnit.SECONDS.toNanos(1)), TimeUnit.NANOSECONDS)
              .getJobs(GetJobsRequest.getDefaultInstance());
          return executor.isAlive();
        } catch (StatusRuntimeException e) {
          checkInterrupted();
          if (e.getStatus().getCode() != Status.Code.UNAVAILABLE
              && e.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) {
            return false;
          }
        } catch (IOException ignored) {
          // The child process has not bound its port yet.
        }
        try {
          Thread.sleep(10);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Interrupted while waiting for Prism's JobService");
        }
      }
      return false;
    } finally {
      channel.shutdownNow();
    }
  }

  private static void checkInterrupted() throws InterruptedIOException {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException("Interrupted while starting Prism's JobService");
    }
  }

  private static void assignDefaultsIfNeeded(PrismPipelineOptions prismPipelineOptions) {
    if (Strings.isNullOrEmpty(prismPipelineOptions.getDefaultEnvironmentType())) {
      prismPipelineOptions.setDefaultEnvironmentType(Environments.ENVIRONMENT_LOOPBACK);
    }
  }

  private int reserveAvailablePort(Object reservationToken) throws IOException {
    for (int attempt = 1; attempt <= MAX_PORT_RESERVATION_ATTEMPTS; attempt++) {
      checkInterrupted();
      int port = findAvailablePort();
      if (RESERVED_PORTS.putIfAbsent(port, reservationToken) == null) {
        return port;
      }
    }
    throw new IOException(
        "Failed to reserve an unused local port for Prism after "
            + MAX_PORT_RESERVATION_ATTEMPTS
            + " attempts");
  }

  static boolean isPortReserved(int port) {
    return RESERVED_PORTS.containsKey(port);
  }

  int findAvailablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
