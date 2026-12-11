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
package org.apache.beam.runners.dataflow.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link AiAgents}. */
@RunWith(JUnit4.class)
public class AiAgentsTest {
  @Test
  public void testNoAgent() {
    assertEquals(Optional.empty(), AiAgents.detect(Map.of()));
    assertEquals(Optional.empty(), AiAgents.detect(Map.of("PATH", "/usr/bin")));
  }

  @Test
  public void testKnownVariableGivesFixedName() {
    assertEquals(Optional.of("claude_code"), AiAgents.detect(Map.of("CLAUDECODE", "1")));
    assertEquals(Optional.of("gemini_cli"), AiAgents.detect(Map.of("GEMINI_CLI", "1")));
    assertEquals(Optional.of("codex_cli"), AiAgents.detect(Map.of("CODEX_THREAD_ID", "abc")));
  }

  @Test
  public void testSwitchedOffVariableDoesNotCount() {
    for (String value : List.of("", "  ", "0", "false", "False", " FALSE ")) {
      assertEquals(value, Optional.empty(), AiAgents.detect(Map.of("CLAUDECODE", value)));
      assertEquals(value, Optional.empty(), AiAgents.detect(Map.of("AI_AGENT", value)));
    }
  }

  @Test
  public void testNullValueDoesNotCount() {
    Map<String, @Nullable String> env = new HashMap<>();
    env.put("CLAUDECODE", null);
    env.put("AI_AGENT", null);
    assertEquals(Optional.empty(), AiAgents.detect(env));
  }

  @Test
  public void testVariablesSeenOutsideAgentsDoNotCount() {
    assertEquals(
        Optional.empty(),
        AiAgents.detect(
            Map.of(
                "COPILOT_GITHUB_TOKEN", "x",
                "REPL_ID", "x",
                "CODEX_CI", "1",
                "COPILOT_MODEL", "x",
                "COPILOT_ALLOW_ALL", "true",
                "CURSOR_TRACE_ID", "x")));
  }

  @Test
  public void testEveryListedVariableIsRecognized() {
    String[][] expected = {
      {"ANTIGRAVITY_AGENT", "1", "antigravity"},
      {"CLAUDECODE", "1", "claude_code"},
      {"CLAUDE_CODE", "1", "claude_code"},
      {"CLINE_ACTIVE", "1", "cline"},
      {"CODEX_SANDBOX", "1", "codex_cli"},
      {"CODEX_THREAD_ID", "1", "codex_cli"},
      {"CURSOR_AGENT", "1", "cursor"},
      {"CURSOR_EXTENSION_HOST_ROLE", "agent-exec", "cursor"},
      {"GEMINI_CLI", "1", "gemini_cli"},
      {"OPENCODE", "1", "open_code"},
      {"OPENCODE_CLIENT", "1", "open_code"},
      {"ANDROID_STUDIO_AGENT", "1", "android_studio_agent"},
      {"KIRO_AGENT_PATH", "1", "kiro"},
      {"AUGMENT_AGENT", "1", "augment"},
    };
    for (String[] row : expected) {
      assertEquals(row[0], Optional.of(row[2]), AiAgents.detect(Map.of(row[0], row[1])));
    }
  }

  @Test
  public void testVariableThatNeedsAValue() {
    assertEquals(Optional.empty(), AiAgents.detect(Map.of("CURSOR_EXTENSION_HOST_ROLE", "ui")));
    assertEquals(
        Optional.of("cursor"), AiAgents.detect(Map.of("CURSOR_EXTENSION_HOST_ROLE", "agent-exec")));
  }

  @Test
  public void testDeclaredKnownAgentWins() {
    assertEquals(
        Optional.of("gemini_cli"),
        AiAgents.detect(Map.of("AI_AGENT", "gemini_cli", "CLAUDECODE", "1")));
  }

  @Test
  public void testDeclaredAgentSpellings() {
    Map<String, String> spellings = new LinkedHashMap<>();
    spellings.put(" Claude-Code ", "claude_code");
    spellings.put("claude-code/2.1.0", "claude_code");
    spellings.put("opencode", "open_code");
    spellings.put("github-copilot-cli", "github_copilot");
    spellings.put("github_copilot", "github_copilot");
    spellings.put("Replit", "replit");
    spellings.forEach(
        (value, name) ->
            assertEquals(value, Optional.of(name), AiAgents.detect(Map.of("AI_AGENT", value))));
  }

  @Test
  public void testDeclaredAgentFollowedByAVersion() {
    // The value Claude Code sets.
    assertEquals(
        Optional.of("claude_code"),
        AiAgents.detect(Map.of("AI_AGENT", "claude-code_2-1-337_agent")));
    assertEquals(
        Optional.of(AiAgents.OTHER_AGENT), AiAgents.detect(Map.of("AI_AGENT", "cursorial")));
  }

  @Test
  public void testDeclaredUnknownAgentIsNeverReportedAsWritten() {
    List<String> values = new ArrayList<>();
    values.add("REPL\u0130T");
    values.add("my-agent/1.2");
    values.add("two words");
    values.add("alice@example.com");
    values.add("/home/alice/agent");
    values.add("x".repeat(300));
    values.add("a\r\nb: c");
    for (String value : values) {
      assertEquals(
          value, Optional.of(AiAgents.OTHER_AGENT), AiAgents.detect(Map.of("AI_AGENT", value)));
    }
  }

  @Test
  public void testDeclaredUnknownAgentYieldsToAKnownVariable() {
    assertEquals(
        Optional.of("claude_code"),
        AiAgents.detect(Map.of("AI_AGENT", "my-agent", "CLAUDECODE", "1")));
  }

  @Test
  public void testFirstListedVariableWins() {
    assertEquals(
        Optional.of("antigravity"),
        AiAgents.detect(Map.of("CLAUDECODE", "1", "ANTIGRAVITY_AGENT", "1")));
    assertEquals(
        Optional.of("gemini_cli"), AiAgents.detect(Map.of("CLAUDECODE", "0", "GEMINI_CLI", "1")));
  }

  @Test
  public void testOnlyAsciiWhitespaceIsTrimmed() {
    // A no-break space is a value, in Go and Python too.
    assertEquals(Optional.of("claude_code"), AiAgents.detect(Map.of("CLAUDECODE", "\u00a0")));
  }

  @Test
  public void testApplicationNameNamesAgent() {
    assertEquals(
        "MyPipeline agent-name/claude_code",
        AiAgents.applicationName("MyPipeline", Map.of("CLAUDECODE", "1")));
    assertEquals("agent-name/claude_code", AiAgents.applicationName("", Map.of("CLAUDECODE", "1")));
  }

  @Test
  public void testApplicationNameWithoutAgentIsUnchanged() {
    assertEquals("MyPipeline", AiAgents.applicationName("MyPipeline", Map.of()));
    assertEquals("", AiAgents.applicationName("", Map.of()));
  }

  @Test
  public void testNullApplicationName() {
    assertEquals(
        "agent-name/claude_code", AiAgents.applicationName(null, Map.of("CLAUDECODE", "1")));
    assertNull(AiAgents.applicationName(null, Map.of()));
  }
}
