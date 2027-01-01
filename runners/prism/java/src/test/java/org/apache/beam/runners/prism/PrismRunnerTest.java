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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.junit.Assume.assumeTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.base.Strings;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.model.jobmanagement.v1.JobApi.GetJobsRequest;
import org.apache.beam.model.jobmanagement.v1.JobServiceGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.construction.Environments;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ManagedChannel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ServerBuilder;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link PrismRunner}. */
@RunWith(JUnit4.class)
public class PrismRunnerTest {

  @Rule public TestPipeline pipeline = TestPipeline.fromOptions(options());
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  // See build.gradle for test task configuration.
  private static final String PRISM_BUILD_TARGET_PROPERTY_NAME = "prism.buildTarget";

  @Test
  public void startPrismSkipsPortReservedByActivePrism() throws Exception {
    TestPrismPipelineOptions options1 = options();
    options1.setJobServerTimeout(5);
    PrismRunner runner1 = new PrismRunner(options1);
    PrismExecutor executor1 = runner1.startPrism();
    PrismExecutor executor2 = null;
    int port1 = Integer.parseInt(options1.getJobEndpoint().substring("localhost:".length()));
    int port2 = -1;
    try {
      assertThat(PrismRunner.isPortReserved(port1)).isTrue();

      TestPrismPipelineOptions options2 = options();
      options2.setJobServerTimeout(5);
      AtomicInteger portLookups = new AtomicInteger();
      PrismRunner runner2 =
          new PrismRunner(options2) {
            @Override
            int findAvailablePort() throws IOException {
              return portLookups.getAndIncrement() == 0 ? port1 : super.findAvailablePort();
            }
          };
      executor2 = runner2.startPrism();
      port2 = Integer.parseInt(options2.getJobEndpoint().substring("localhost:".length()));

      assertThat(portLookups.get()).isAtLeast(2);
      assertThat(port2).isNotEqualTo(port1);
      assertThat(PrismRunner.isPortReserved(port2)).isTrue();

      // Stopping the first Prism releases port1 without affecting the second Prism or port2.
      executor1.stop();
      executor1.stop();
      assertThat(PrismRunner.isPortReserved(port1)).isFalse();
      assertThat(PrismRunner.isPortReserved(port2)).isTrue();

      ManagedChannel channel =
          ManagedChannelFactory.createDefault()
              .forDescriptor(
                  ApiServiceDescriptor.newBuilder().setUrl(options2.getJobEndpoint()).build());
      try {
        JobServiceGrpc.newBlockingStub(channel)
            .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
            .getJobs(GetJobsRequest.getDefaultInstance());
      } finally {
        channel.shutdownNow();
      }
    } finally {
      executor1.stop();
      if (executor2 != null) {
        executor2.stop();
      }
      assertThat(PrismRunner.isPortReserved(port1)).isFalse();
      if (port2 != -1) {
        assertThat(PrismRunner.isPortReserved(port2)).isFalse();
      }
    }
  }

  @Test
  public void startPrismFailsAfterExhaustingPortReservationAttempts() throws Exception {
    TestPrismPipelineOptions options1 = options();
    options1.setJobServerTimeout(5);
    PrismExecutor executor1 = new PrismRunner(options1).startPrism();
    int port1 = Integer.parseInt(options1.getJobEndpoint().substring("localhost:".length()));
    try {
      TestPrismPipelineOptions options2 = options();
      AtomicInteger portLookups = new AtomicInteger();
      PrismRunner runner2 =
          new PrismRunner(options2) {
            @Override
            int findAvailablePort() {
              portLookups.incrementAndGet();
              return port1;
            }
          };
      IOException error = assertThrows(IOException.class, runner2::startPrism);
      assertThat(error).hasMessageThat().contains("Failed to reserve an unused local port");
      assertThat(portLookups.get()).isEqualTo(16);
      assertThat(PrismRunner.isPortReserved(port1)).isTrue();
    } finally {
      executor1.stop();
      assertThat(PrismRunner.isPortReserved(port1)).isFalse();
    }
  }

  @Test
  public void startPrismReleasesPortWhenExecuteThrows() throws Exception {
    File notAnExecutable = temporaryFolder.newFolder("not-a-prism-binary");
    TestPrismPipelineOptions options =
        PipelineOptionsFactory.create().as(TestPrismPipelineOptions.class);
    options.setRunner(TestPrismRunner.class);
    options.setPrismLocation(notAnExecutable.getAbsolutePath());
    options.setEnableWebUI(false);

    AtomicInteger reservedPort = new AtomicInteger(-1);
    PrismRunner runner =
        new PrismRunner(options) {
          @Override
          int findAvailablePort() throws IOException {
            int port = super.findAvailablePort();
            reservedPort.set(port);
            return port;
          }
        };

    assertThrows(IOException.class, runner::startPrism);
    assertThat(reservedPort.get()).isGreaterThan(0);
    assertThat(PrismRunner.isPortReserved(reservedPort.get())).isFalse();
  }

  @Test
  public void runStopsPrismAndReleasesPortWhenDelegateRunFails() throws Exception {
    TestPrismPipelineOptions options = options();
    options.setDefaultEnvironmentType(Environments.ENVIRONMENT_DOCKER);
    options.setFilesToStage(Collections.emptyList());
    options.setJobServerTimeout(5);

    AtomicReference<PrismExecutor> startedExecutor = new AtomicReference<>();
    PrismRunner runner =
        new PrismRunner(options) {
          @Override
          PrismExecutor startPrism() throws IOException {
            PrismExecutor executor = super.startPrism();
            startedExecutor.set(executor);
            return executor;
          }
        };
    Pipeline failingPipeline =
        mock(
            Pipeline.class,
            invocation -> {
              throw new RuntimeException("delegate boom");
            });

    try {
      RuntimeException thrown =
          assertThrows(RuntimeException.class, () -> runner.run(failingPipeline));
      assertThat(thrown).hasMessageThat().isEqualTo("delegate boom");
      assertThat(startedExecutor.get()).isNotNull();
      assertThat(startedExecutor.get().isAlive()).isFalse();
      int port = Integer.parseInt(options.getJobEndpoint().substring("localhost:".length()));
      assertThat(PrismRunner.isPortReserved(port)).isFalse();
    } finally {
      PrismExecutor started = startedExecutor.get();
      if (started != null) {
        started.stop();
      }
    }
  }

  @Test
  public void runPreservesDelegateExceptionWhenStopThrows() {
    PrismPipelineOptions options = PipelineOptionsFactory.create().as(PrismPipelineOptions.class);
    options.setRunner(PrismRunner.class);
    options.setDefaultEnvironmentType(Environments.ENVIRONMENT_DOCKER);
    options.setFilesToStage(Collections.emptyList());
    options.setJobEndpoint("localhost:12345");

    PrismExecutor failingStopExecutor = mock(PrismExecutor.class);
    IllegalStateException stopFailure = new IllegalStateException("stop boom");
    doThrow(stopFailure).when(failingStopExecutor).stop();

    PrismRunner runner =
        new PrismRunner(options) {
          @Override
          PrismExecutor startPrism() {
            return failingStopExecutor;
          }
        };
    Pipeline failingPipeline =
        mock(
            Pipeline.class,
            invocation -> {
              throw new RuntimeException("delegate boom");
            });

    RuntimeException thrown =
        assertThrows(RuntimeException.class, () -> runner.run(failingPipeline));
    assertThat(thrown).hasMessageThat().isEqualTo("delegate boom");
    assertThat(Arrays.asList(thrown.getSuppressed())).containsExactly(stopFailure);
  }

  @Test
  public void prismPipelineResultRunsCleanupWhenDelegateThrows() throws Exception {
    PipelineResult delegate = mock(PipelineResult.class);
    when(delegate.waitUntilFinish()).thenThrow(new RuntimeException("boom"));
    when(delegate.waitUntilFinish(Duration.standardSeconds(1)))
        .thenThrow(new RuntimeException("boom"));
    when(delegate.cancel()).thenThrow(new IOException("boom"));

    AtomicInteger cleanups = new AtomicInteger();
    PrismPipelineResult result = new PrismPipelineResult(delegate, cleanups::incrementAndGet);

    assertThrows(RuntimeException.class, result::waitUntilFinish);
    assertThrows(RuntimeException.class, () -> result.waitUntilFinish(Duration.standardSeconds(1)));
    assertThrows(IOException.class, result::cancel);
    assertThat(cleanups.get()).isEqualTo(3);
  }

  @Test
  public void prismPipelineResultPreservesDelegateExceptionWhenCleanupThrows() throws Exception {
    PipelineResult delegate = mock(PipelineResult.class);
    RuntimeException waitFailure = new RuntimeException("wait boom");
    RuntimeException timedWaitFailure = new RuntimeException("timed wait boom");
    IOException cancelFailure = new IOException("cancel boom");
    when(delegate.waitUntilFinish()).thenThrow(waitFailure);
    when(delegate.waitUntilFinish(Duration.standardSeconds(1))).thenThrow(timedWaitFailure);
    when(delegate.cancel()).thenThrow(cancelFailure);

    IllegalStateException cleanupFailure = new IllegalStateException("cleanup boom");
    PrismPipelineResult result =
        new PrismPipelineResult(
            delegate,
            () -> {
              throw cleanupFailure;
            });

    RuntimeException thrownWait = assertThrows(RuntimeException.class, result::waitUntilFinish);
    assertThat(thrownWait).isSameInstanceAs(waitFailure);
    assertThat(Arrays.asList(thrownWait.getSuppressed())).containsExactly(cleanupFailure);

    RuntimeException thrownTimedWait =
        assertThrows(
            RuntimeException.class, () -> result.waitUntilFinish(Duration.standardSeconds(1)));
    assertThat(thrownTimedWait).isSameInstanceAs(timedWaitFailure);
    assertThat(Arrays.asList(thrownTimedWait.getSuppressed())).containsExactly(cleanupFailure);

    IOException thrownCancel = assertThrows(IOException.class, result::cancel);
    assertThat(thrownCancel).isSameInstanceAs(cancelFailure);
    assertThat(Arrays.asList(thrownCancel.getSuppressed())).containsExactly(cleanupFailure);
  }

  @Test
  public void startPrismRetriesAfterPortConflict() throws Exception {
    Server otherService = ServerBuilder.forPort(0).build().start();
    TestPrismPipelineOptions options = options();
    options.setJobServerTimeout(5);
    AtomicBoolean firstAttempt = new AtomicBoolean(true);
    PrismRunner runner =
        new PrismRunner(options) {
          @Override
          int findAvailablePort() throws IOException {
            return firstAttempt.getAndSet(false)
                ? otherService.getPort()
                : super.findAvailablePort();
          }
        };
    try {
      PrismExecutor executor = runner.startPrism();
      try {
        assertThat(options.getJobEndpoint()).isNotEqualTo("localhost:" + otherService.getPort());
        ManagedChannel channel =
            ManagedChannelFactory.createDefault()
                .forDescriptor(
                    ApiServiceDescriptor.newBuilder().setUrl(options.getJobEndpoint()).build());
        try {
          JobServiceGrpc.newBlockingStub(channel)
              .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
              .getJobs(GetJobsRequest.getDefaultInstance());
        } finally {
          channel.shutdownNow();
        }
      } finally {
        executor.stop();
      }
    } finally {
      otherService.shutdownNow();
    }
  }

  @Test
  public void startPrismRejectsLiveProcessWithoutJobService() throws Exception {
    assumeTrue("requires a POSIX shell", Files.isExecutable(Path.of("/bin/sh")));
    Path command = temporaryFolder.newFile("not-prism").toPath();
    Path pids = Path.of(command + ".pids");
    Files.write(
        command,
        Arrays.asList("#!/bin/sh", "echo $$ >> \"$0.pids\"", "exec sleep 30"),
        StandardCharsets.UTF_8);
    assertThat(command.toFile().setExecutable(true)).isTrue();
    TestPrismPipelineOptions options = options();
    options.setPrismLocation(command.toString());
    options.setJobServerTimeout(1);
    Server otherService = ServerBuilder.forPort(0).build().start();
    AtomicBoolean firstAttempt = new AtomicBoolean(true);
    PrismRunner runner =
        new PrismRunner(options) {
          @Override
          int findAvailablePort() throws IOException {
            return firstAttempt.getAndSet(false)
                ? otherService.getPort()
                : super.findAvailablePort();
          }
        };
    try {
      assertThrows(IOException.class, () -> runner.startPrism().stop());
      assertThat(PrismRunner.isPortReserved(otherService.getPort())).isFalse();
      if (Files.exists(pids)) {
        for (String pid : Files.readAllLines(pids)) {
          assertThat(
                  ProcessHandle.of(Long.parseLong(pid)).map(ProcessHandle::isAlive).orElse(false))
              .isFalse();
        }
      }
    } finally {
      otherService.shutdownNow();
      if (Files.exists(pids)) {
        for (String pid : Files.readAllLines(pids)) {
          ProcessHandle.of(Long.parseLong(pid)).ifPresent(ProcessHandle::destroyForcibly);
        }
      }
    }
  }

  @Test
  public void startPrismPreservesInterruption() {
    PrismRunner runner = new PrismRunner(options());
    Thread.currentThread().interrupt();
    try {
      assertThrows(InterruptedIOException.class, runner::startPrism);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void givenJobEndpointSet_TestPrismRunner_validateThrows() {
    TestPrismPipelineOptions options =
        PipelineOptionsFactory.create().as(TestPrismPipelineOptions.class);
    options.setRunner(TestPrismRunner.class);
    options.setJobEndpoint("endpoint");
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> TestPrismRunner.fromOptions(options));
    assertThat(error.getMessage())
        .isEqualTo("when specifying --jobEndpoint, use --runner=PortableRunner instead");
  }

  @Test
  public void givenJobEndpointSet_PrismRunner_validateThrows() {
    PrismPipelineOptions options = PipelineOptionsFactory.create().as(PrismPipelineOptions.class);
    options.setRunner(PrismRunner.class);
    options.setJobEndpoint("endpoint");
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> TestPrismRunner.fromOptions(options));
    assertThat(error.getMessage())
        .isEqualTo("when specifying --jobEndpoint, use --runner=PortableRunner instead");
  }

  @Test
  public void givenEnvironmentTypeEmpty_TestPrismRunner_defaultsToLoopback() {
    TestPrismPipelineOptions options =
        PipelineOptionsFactory.create().as(TestPrismPipelineOptions.class);
    options.setRunner(TestPrismRunner.class);
    assertThat(
            TestPrismRunner.fromOptions(options)
                .getTestPrismPipelineOptions()
                .getDefaultEnvironmentType())
        .isEqualTo(Environments.ENVIRONMENT_LOOPBACK);
  }

  @Test
  public void givenEnvironmentTypeEmpty_PrismRunner_defaultsToLoopback() {
    PrismPipelineOptions options = PipelineOptionsFactory.create().as(PrismPipelineOptions.class);
    options.setRunner(PrismRunner.class);
    assertThat(
            PrismRunner.fromOptions(options).getPrismPipelineOptions().getDefaultEnvironmentType())
        .isEqualTo(Environments.ENVIRONMENT_LOOPBACK);
  }

  @Test
  public void prismReportsPAssertFailure() {
    PAssert.that(pipeline.apply(Create.of(1, 2, 3)))
        // Purposely introduce a failed assertion.
        .containsInAnyOrder(1, 2, 3, 4);
    assertThrows(AssertionError.class, pipeline::run);
  }

  @Test
  public void windowing() {
    PCollection<KV<String, Iterable<Integer>>> got =
        pipeline
            .apply(Create.of(1, 2, 100, 101, 102, 123))
            .apply(WithTimestamps.of(t -> Instant.ofEpochSecond(t)))
            .apply(WithKeys.of("k"))
            .apply(Window.into(FixedWindows.of(Duration.standardSeconds(10))))
            .apply(GroupByKey.create());

    List<KV<String, Iterable<Integer>>> want =
        Arrays.asList(
            KV.of("k", Arrays.asList(1, 2)),
            KV.of("k", Arrays.asList(100, 101, 102)),
            KV.of("k", Collections.singletonList(123)));

    PAssert.that(got).containsInAnyOrder(want);

    pipeline.run();
  }

  private static TestPrismPipelineOptions options() {
    TestPrismPipelineOptions opts =
        PipelineOptionsFactory.create().as(TestPrismPipelineOptions.class);

    opts.setRunner(TestPrismRunner.class);
    opts.setPrismLocation(getLocalPrismBuildOrIgnoreTest());
    opts.setEnableWebUI(false);

    return opts;
  }

  /**
   * Drives ignoring of tests via checking {@link org.junit.Assume#assumeTrue} that the {@link
   * System#getProperty} for {@link #PRISM_BUILD_TARGET_PROPERTY_NAME} is not null or empty.
   */
  static String getLocalPrismBuildOrIgnoreTest() {
    String command = System.getProperty(PRISM_BUILD_TARGET_PROPERTY_NAME);
    assumeTrue(
        "System property: "
            + PRISM_BUILD_TARGET_PROPERTY_NAME
            + " is not set; see build.gradle for test task configuration",
        !Strings.isNullOrEmpty(command));
    return command;
  }
}
