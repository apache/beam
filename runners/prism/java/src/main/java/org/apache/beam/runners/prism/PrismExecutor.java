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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.io.ByteStreams;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link PrismExecutor} builds and executes a {@link ProcessBuilder} for use by the {@link
 * PrismRunner}. Prism is a {@link org.apache.beam.runners.portability.PortableRunner} maintained at
 * <a href="https://github.com/apache/beam/tree/master/sdks/go/cmd/prism">sdks/go/cmd/prism</a>.
 */
@AutoValue
abstract class PrismExecutor {

  private static final Logger LOG = LoggerFactory.getLogger(PrismExecutor.class);
  static final String IDLE_SHUTDOWN_TIMEOUT = "-idle_shutdown_timeout=%s";
  static final String JOB_PORT_FLAG_TEMPLATE = "-job_port=%s";
  static final String SERVE_HTTP_FLAG_TEMPLATE = "-serve_http=%s";
  static final String LOG_LEVEL_FLAG_TEMPLATE = "-log_level=%s";

  protected @MonotonicNonNull Process process;
  protected ExecutorService executorService = Executors.newSingleThreadExecutor();
  protected @MonotonicNonNull Future<?> future = null;
  private final Object onStopLock = new Object();
  private boolean onStopRun = false;

  static Builder builder() {
    return new AutoValue_PrismExecutor.Builder();
  }

  /** The command to execute the Prism binary. */
  abstract String getCommand();

  /**
   * Additional arguments to pass when invoking the Prism binary. Defaults to an {@link
   * Collections#emptyList()}.
   */
  abstract List<String> getArguments();

  /**
   * Callback invoked at most once after the Prism process exits (and before {@link #stop()} returns
   * once the process is no longer alive), or during {@link #stop()} if no process was started. If
   * {@link #stop()} is interrupted while the process is still alive, invocation is deferred until
   * the process exits.
   */
  abstract Runnable getOnStop();

  /** Stops the execution of the {@link Process}, created as a result of {@link #execute}. */
  void stop() {
    LOG.info("Stopping Prism...");
    boolean interrupted = false;
    try {
      if (future != null) {
        future.cancel(true);
      }
      executorService.shutdown();
      try {
        boolean ignored = executorService.awaitTermination(5000L, TimeUnit.MILLISECONDS);
      } catch (InterruptedException ignored) {
        interrupted = true;
      }
      if (process == null) {
        return;
      }
      if (!process.isAlive()) {
        return;
      }
      process.destroy();
      try {
        process.waitFor();
      } catch (InterruptedException ignored) {
        interrupted = true;
      }
    } finally {
      try {
        if (process == null || !process.isAlive()) {
          runOnStopOnce();
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  /** Reports whether the Prism executable {@link Process#isAlive()}. */
  boolean isAlive() {
    if (process == null) {
      return false;
    }
    return process.isAlive();
  }

  /**
   * Execute the {@link ProcessBuilder} that starts the Prism service. Redirects output to STDOUT.
   */
  void execute() throws IOException {
    execute(createProcessBuilder().inheritIO());
  }

  /**
   * Execute the {@link ProcessBuilder} that starts the Prism service. Redirects output to the
   * {@code outputStream}.
   */
  void execute(OutputStream outputStream) throws IOException {
    execute(createProcessBuilder().redirectErrorStream(true));
    this.future =
        executorService.submit(
            () -> {
              try {
                ByteStreams.copy(checkStateNotNull(process).getInputStream(), outputStream);
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            });
  }

  /**
   * Execute the {@link ProcessBuilder} that starts the Prism service. Redirects output to the
   * {@code file}.
   */
  void execute(File file) throws IOException {
    execute(
        createProcessBuilder()
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(file)));
  }

  private static void noOp() {}

  private void execute(ProcessBuilder processBuilder) throws IOException {
    Process started = processBuilder.start();
    this.process = started;
    registerOnExit(started);
    LOG.info("started {}", String.join(" ", getCommandWithArguments()));
  }

  private void runOnStopOnce() {
    synchronized (onStopLock) {
      if (!onStopRun) {
        onStopRun = true;
        getOnStop().run();
      }
    }
  }

  @SuppressWarnings("FutureReturnValueIgnored")
  private void registerOnExit(Process started) {
    started
        .onExit()
        .whenCompleteAsync(
            (ignoredProcess, ignoredError) -> {
              try {
                runOnStopOnce();
              } catch (RuntimeException e) {
                LOG.warn("Error running Prism onStop callback", e);
              }
            });
  }

  private List<String> getCommandWithArguments() {
    List<String> commandWithArguments = new ArrayList<>();
    commandWithArguments.add(getCommand());
    commandWithArguments.addAll(getArguments());

    return commandWithArguments;
  }

  private ProcessBuilder createProcessBuilder() {
    return new ProcessBuilder(getCommandWithArguments());
  }

  @AutoValue.Builder
  abstract static class Builder {

    abstract Builder setCommand(String command);

    abstract Builder setArguments(List<String> arguments);

    abstract Builder setOnStop(Runnable onStop);

    Builder addArguments(List<String> arguments) {
      Optional<List<String>> original = getArguments();
      if (!original.isPresent()) {
        return this.setArguments(arguments);
      }
      List<String> newArguments =
          Stream.concat(original.get().stream(), arguments.stream()).collect(Collectors.toList());
      return this.setArguments(newArguments);
    }

    abstract Optional<List<String>> getArguments();

    abstract Optional<Runnable> getOnStop();

    abstract PrismExecutor autoBuild();

    final PrismExecutor build() {
      if (!getArguments().isPresent()) {
        setArguments(Collections.emptyList());
      }
      if (!getOnStop().isPresent()) {
        setOnStop(PrismExecutor::noOp);
      }
      return autoBuild();
    }
  }
}
