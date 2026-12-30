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
import static org.apache.beam.runners.prism.PrismPipelineOptions.JOB_PORT_FLAG_NAME;
import static org.apache.beam.runners.prism.PrismRunnerTest.getLocalPrismBuildOrIgnoreTest;
import static org.junit.Assume.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link PrismExecutor}. */
@RunWith(JUnit4.class)
public class PrismExecutorTest {
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Rule public TestName testName = new TestName();

  @Test
  public void stopPreservesInterruptionWhileWaitingForExecutor() throws InterruptedException {
    PrismExecutor executor = PrismExecutor.builder().setCommand("unused").build();
    ExecutorService executorService = mock(ExecutorService.class);
    when(executorService.awaitTermination(anyLong(), any())).thenThrow(new InterruptedException());
    executor.executorService.shutdown();
    executor.executorService = executorService;
    try {
      executor.stop();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void stopPreservesInterruptionWhileWaitingForProcess() throws InterruptedException {
    AtomicInteger stopCalls = new AtomicInteger();
    PrismExecutor executor =
        PrismExecutor.builder().setCommand("unused").setOnStop(stopCalls::incrementAndGet).build();
    Process process = mock(Process.class);
    when(process.isAlive()).thenReturn(true);
    when(process.waitFor()).thenThrow(new InterruptedException());
    executor.process = process;
    try {
      executor.stop();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(stopCalls.get()).isEqualTo(0);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void onStopRunsOnceWhenStoppedWithoutExecute() {
    AtomicInteger stopCalls = new AtomicInteger();
    PrismExecutor executor =
        PrismExecutor.builder().setCommand("unused").setOnStop(stopCalls::incrementAndGet).build();
    executor.stop();
    executor.stop();
    assertThat(stopCalls.get()).isEqualTo(1);
  }

  @Test
  public void onStopCompletesBeforeStopReturnsForRunningProcess() throws Exception {
    assumeTrue("requires a POSIX shell", Files.isExecutable(Path.of("/bin/sh")));
    AtomicInteger stopCalls = new AtomicInteger();
    PrismExecutor executor =
        PrismExecutor.builder()
            .setCommand("/bin/sh")
            .setArguments(Collections.singletonList("-c"))
            .addArguments(Collections.singletonList("exec sleep 30"))
            .setOnStop(stopCalls::incrementAndGet)
            .build();
    executor.execute();
    try {
      assertThat(stopCalls.get()).isEqualTo(0);
      executor.stop();
      assertThat(stopCalls.get()).isEqualTo(1);
      executor.stop();
      assertThat(stopCalls.get()).isEqualTo(1);
    } finally {
      executor.stop();
    }
  }

  @Test
  public void stopBlocksUntilInFlightOnExitCallbackCompletes() throws Exception {
    assumeTrue("requires a POSIX shell", Files.isExecutable(Path.of("/bin/sh")));
    CountDownLatch enteredOnStop = new CountDownLatch(1);
    CountDownLatch releaseOnStop = new CountDownLatch(1);
    AtomicBoolean onStopCompleted = new AtomicBoolean(false);
    AtomicInteger stopCalls = new AtomicInteger();
    PrismExecutor executor =
        PrismExecutor.builder()
            .setCommand("/bin/sh")
            .setArguments(Collections.singletonList("-c"))
            .addArguments(Collections.singletonList("exit 0"))
            .setOnStop(
                () -> {
                  stopCalls.incrementAndGet();
                  enteredOnStop.countDown();
                  try {
                    if (!releaseOnStop.await(5, TimeUnit.SECONDS)) {
                      throw new AssertionError("Timed out waiting to release onStop");
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                  }
                  onStopCompleted.set(true);
                })
            .build();
    CountDownLatch stopStarted = new CountDownLatch(1);
    CountDownLatch stopReturned = new CountDownLatch(1);
    Thread stopper =
        new Thread(
            () -> {
              stopStarted.countDown();
              executor.stop();
              stopReturned.countDown();
            });
    try {
      executor.execute();
      assertThat(enteredOnStop.await(5, TimeUnit.SECONDS)).isTrue();
      stopper.start();
      assertThat(stopStarted.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(stopReturned.await(150, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(onStopCompleted.get()).isFalse();

      releaseOnStop.countDown();
      assertThat(stopReturned.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(onStopCompleted.get()).isTrue();
      assertThat(stopCalls.get()).isEqualTo(1);
    } finally {
      releaseOnStop.countDown();
      stopper.join(5000L);
    }
  }

  @Test
  public void onStopRunsOnStopAndProcessExit() throws Exception {
    assumeTrue("requires a POSIX shell", Files.isExecutable(Path.of("/bin/sh")));
    CountDownLatch exited = new CountDownLatch(1);
    AtomicInteger stopCalls = new AtomicInteger();
    PrismExecutor executor =
        PrismExecutor.builder()
            .setCommand("/bin/sh")
            .setArguments(Collections.singletonList("-c"))
            .addArguments(Collections.singletonList("exit 0"))
            .setOnStop(
                () -> {
                  stopCalls.incrementAndGet();
                  exited.countDown();
                })
            .build();
    executor.execute();
    assertThat(exited.await(5, TimeUnit.SECONDS)).isTrue();
    executor.stop();
    executor.stop();
    assertThat(stopCalls.get()).isEqualTo(1);
  }

  @Test
  public void executeThenStop() throws IOException {
    PrismExecutor executor = underTest().build();
    executor.execute();
    sleep(3000L);
    executor.stop();
  }

  @Test
  public void executeWithStreamRedirectThenStop() throws IOException {
    PrismExecutor executor = underTest().build();
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    executor.execute(outputStream);
    sleep(3000L);
    executor.stop();
    String output = outputStream.toString(StandardCharsets.UTF_8.name());
    assertThat(output).contains("level=INFO msg=\"Serving JobManagement\" endpoint=localhost:8073");
  }

  @Test
  public void executeWithFileOutputThenStop() throws IOException {
    PrismExecutor executor = underTest().build();
    File log = temporaryFolder.newFile(testName.getMethodName());
    executor.execute(log);
    sleep(3000L);
    executor.stop();
    try (Stream<String> stream = Files.lines(log.toPath(), StandardCharsets.UTF_8)) {
      String output = stream.collect(Collectors.joining("\n"));
      assertThat(output)
          .contains("level=INFO msg=\"Serving JobManagement\" endpoint=localhost:8073");
    }
  }

  @Test
  public void executeWithCustomArgumentsThenStop() throws IOException {
    PrismExecutor executor =
        underTest()
            .addArguments(Collections.singletonList("-" + JOB_PORT_FLAG_NAME + "=5555"))
            .build();
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    executor.execute(outputStream);
    sleep(3000L);
    executor.stop();
    String output = outputStream.toString(StandardCharsets.UTF_8.name());
    assertThat(output).contains("level=INFO msg=\"Serving JobManagement\" endpoint=localhost:5555");
  }

  @Test
  public void executeWithPortFinderThenStop() throws IOException {}

  private PrismExecutor.Builder underTest() {
    return PrismExecutor.builder()
        .setCommand(getLocalPrismBuildOrIgnoreTest())
        .setArguments(Collections.singletonList("--log_kind=text")); // disable color control chars
  }

  private void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException ignored) {
    }
  }
}
