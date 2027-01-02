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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogManager;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link LoggingOptions}. */
@RunWith(JUnit4.class)
public class LoggingOptionsTest {
  private Level originalRootLevel;
  private Level originalBeamLevel;
  private final Map<Handler, Level> originalHandlerLevels = new LinkedHashMap<>();

  @Before
  public void saveLoggingLevels() {
    Logger rootLogger = LogManager.getLogManager().getLogger("");
    originalRootLevel = rootLogger.getLevel();
    for (Handler handler : rootLogger.getHandlers()) {
      originalHandlerLevels.put(handler, handler.getLevel());
    }
    Logger beamLogger = LogManager.getLogManager().getLogger("org.apache.beam");
    originalBeamLevel = beamLogger == null ? null : beamLogger.getLevel();
  }

  @After
  public void restoreLoggingLevels() {
    Logger rootLogger = LogManager.getLogManager().getLogger("");
    rootLogger.setLevel(originalRootLevel);
    for (Map.Entry<Handler, Level> entry : originalHandlerLevels.entrySet()) {
      entry.getKey().setLevel(entry.getValue());
    }
    Logger beamLogger = LogManager.getLogManager().getLogger("org.apache.beam");
    if (beamLogger != null) {
      beamLogger.setLevel(originalBeamLevel);
    }
  }

  @Test
  public void testDefaultsLeaveLoggingUntouched() {
    PipelineOptions options = PipelineOptionsFactory.fromArgs().create();
    LoggingOptions loggingOptions = options.as(LoggingOptions.class);
    assertFalse(loggingOptions.isVerbose());
    assertNull(loggingOptions.getDebug());
    assertLoggingUntouched();
  }

  @Test
  public void testCreateWithoutArgumentsLeavesLoggingUntouched() {
    PipelineOptionsFactory.create();
    assertLoggingUntouched();
  }

  @Test
  public void testVerboseRaisesLoggingLevelsToFine() {
    PipelineOptions options = PipelineOptionsFactory.fromArgs("--verbose").create();
    LoggingOptions loggingOptions = options.as(LoggingOptions.class);
    assertTrue(loggingOptions.isVerbose());
    assertNull(loggingOptions.getDebug());
    assertLoggingLevels(Level.FINE);
  }

  @Test
  public void testDebugRaisesLoggingLevelsToFinest() {
    PipelineOptions options = PipelineOptionsFactory.fromArgs("--debug").create();
    LoggingOptions loggingOptions = options.as(LoggingOptions.class);
    assertFalse(loggingOptions.isVerbose());
    assertEquals(Boolean.TRUE, loggingOptions.getDebug());
    assertLoggingLevels(Level.FINEST);
  }

  @Test
  public void testDebugTakesPrecedenceOverVerbose() {
    PipelineOptionsFactory.fromArgs("--verbose", "--debug").create();
    assertLoggingLevels(Level.FINEST);
  }

  @Test
  public void testExplicitFalseLeavesLoggingUntouched() {
    PipelineOptions options =
        PipelineOptionsFactory.fromArgs("--verbose=false", "--debug=false").create();
    LoggingOptions loggingOptions = options.as(LoggingOptions.class);
    assertFalse(loggingOptions.isVerbose());
    assertEquals(Boolean.FALSE, loggingOptions.getDebug());
    assertLoggingUntouched();
  }

  @Test
  public void testVerboseRaisesExistingHandlerLevels() {
    Logger rootLogger = LogManager.getLogManager().getLogger("");
    Handler handler = new NoOpHandler();
    handler.setLevel(Level.INFO);
    rootLogger.addHandler(handler);
    try {
      PipelineOptionsFactory.fromArgs("--verbose").create();
      assertEquals(Level.FINE, handler.getLevel());
    } finally {
      rootLogger.removeHandler(handler);
    }
  }

  @Test
  public void testVerboseDoesNotHideUnknownOptions() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> PipelineOptionsFactory.fromArgs("--verbose", "--unknownOption=value").create());
    assertThat(exception.getMessage(), containsString("missing a property named 'unknownOption'"));
  }

  @Test
  public void testHelpListsLoggingOptions() {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    PipelineOptionsFactory.printHelp(new PrintStream(baos), LoggingOptions.class);
    String output = new String(baos.toByteArray(), StandardCharsets.UTF_8);
    assertThat(output, containsString("--verbose"));
    assertThat(output, containsString("--debug"));
  }

  /** An options interface that defines its own {@code debug} property, like Nexmark options. */
  public interface DebugOptions extends PipelineOptions {
    @Description("Whether to include additional debugging statistics.")
    @Nullable Boolean getDebug();

    void setDebug(@Nullable Boolean value);
  }

  @Test
  public void testDebugComposesWithAnInterfaceDefiningItsOwnDebugProperty() {
    DebugOptions options = PipelineOptionsFactory.fromArgs("--debug=true").as(DebugOptions.class);
    assertEquals(Boolean.TRUE, options.getDebug());
    assertLoggingLevels(Level.FINEST);
  }

  @Test
  public void testVerboseLeavesOwnDebugPropertyUnset() {
    DebugOptions options = PipelineOptionsFactory.fromArgs("--verbose").as(DebugOptions.class);
    assertNull(options.getDebug());
    assertTrue(options.as(LoggingOptions.class).isVerbose());
    assertLoggingLevels(Level.FINE);
  }

  private void assertLoggingLevels(Level expected) {
    Logger rootLogger = LogManager.getLogManager().getLogger("");
    assertEquals(expected, rootLogger.getLevel());
    for (Handler handler : rootLogger.getHandlers()) {
      assertEquals(expected, handler.getLevel());
    }
    Logger beamLogger = LogManager.getLogManager().getLogger("org.apache.beam");
    assertNotNull(beamLogger);
    assertEquals(expected, beamLogger.getLevel());
  }

  private void assertLoggingUntouched() {
    Logger rootLogger = LogManager.getLogManager().getLogger("");
    assertEquals(originalRootLevel, rootLogger.getLevel());
    for (Map.Entry<Handler, Level> entry : originalHandlerLevels.entrySet()) {
      assertEquals(entry.getValue(), entry.getKey().getLevel());
    }
    Logger beamLogger = LogManager.getLogManager().getLogger("org.apache.beam");
    if (originalBeamLevel == null) {
      assertTrue(beamLogger == null || beamLogger.getLevel() == null);
    } else {
      assertNotNull(beamLogger);
      assertEquals(originalBeamLevel, beamLogger.getLevel());
    }
  }

  /** A handler that discards every record, used to check that handler levels are raised. */
  private static class NoOpHandler extends Handler {
    @Override
    public void publish(LogRecord record) {}

    @Override
    public void flush() {}

    @Override
    public void close() {}
  }
}
