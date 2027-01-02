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
package org.apache.beam.sdk.options;

import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Options that control logging verbosity for pipeline construction and submission.
 *
 * <p>These options raise the level of the {@code java.util.logging} root logger, its handlers and
 * the {@code org.apache.beam} logger when the options are parsed from command-line arguments. Each
 * runner remains responsible for configuring its workers; see {@link SdkHarnessOptions} for the SDK
 * harness options.
 */
@Description("Options that control logging verbosity for pipeline construction and submission.")
public interface LoggingOptions extends PipelineOptions {
  /**
   * Whether to log at DEBUG level while constructing and submitting the pipeline.
   *
   * <p>Sets the {@code java.util.logging} root logger, its handlers and the {@code org.apache.beam}
   * logger to {@link Level#FINE}, the level SLF4J DEBUG maps to.
   */
  @Description(
      "Enables DEBUG-level logging (java.util.logging FINE) for pipeline construction and "
          + "submission.")
  @Default.Boolean(false)
  boolean isVerbose();

  void setVerbose(boolean value);

  /**
   * Whether to log at TRACE level while constructing and submitting the pipeline.
   *
   * <p>Sets the {@code java.util.logging} root logger, its handlers and the {@code org.apache.beam}
   * logger to {@link Level#FINEST}, the level SLF4J TRACE maps to. Takes precedence over {@link
   * #isVerbose()}. Left unset by default so that interfaces defining their own {@code debug}
   * property, such as Nexmark options, keep its value.
   */
  @Description(
      "Enables TRACE-level logging (java.util.logging FINEST) for pipeline construction and "
          + "submission. Implies --verbose.")
  @Nullable Boolean getDebug();

  void setDebug(@Nullable Boolean value);

  /**
   * Applies the logging verbosity requested by these options to the JVM's {@code java.util.logging}
   * loggers.
   *
   * <p>Does nothing when neither {@link #isVerbose()} nor {@link #getDebug()} is enabled, so the
   * logging configuration of the application is left untouched.
   */
  static void configureLogging(LoggingOptions options) {
    boolean debug = Boolean.TRUE.equals(options.getDebug());
    boolean verbose = options.isVerbose();
    if (!debug && !verbose) {
      return;
    }
    Level level = debug ? Level.FINEST : Level.FINE;
    Logger rootLogger = Logger.getLogger("");
    rootLogger.setLevel(level);
    for (Handler handler : rootLogger.getHandlers()) {
      handler.setLevel(level);
    }
    Logger.getLogger("org.apache.beam").setLevel(level);
  }
}
