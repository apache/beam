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

import com.google.common.base.CharMatcher;
import com.google.common.base.Strings;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.beam.sdk.annotations.Internal;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Tells the Dataflow service when an AI coding agent submits a job, in the User-Agent header of the
 * runner's Dataflow API requests.
 *
 * <p>The agent is recognized from environment variables that the agents set for the commands they
 * run. Only a name from a fixed list (or the word {@code other}) is ever reported: no value of an
 * environment variable, and nothing about the user, the machine or the pipeline.
 */
@Internal
public final class AiAgents {
  /** Precedes the agent's name in the User-Agent header, as gcloud sends it. */
  public static final String USER_AGENT_PREFIX = "agent-name/";

  /** Reported when {@code AI_AGENT} names an agent that is not in the list below. */
  public static final String OTHER_AGENT = "other";

  private static final String DECLARED_AGENT_ENV = "AI_AGENT";

  // Only ASCII whitespace is trimmed, so that Java, Go and Python trim alike.
  private static final CharMatcher ASCII_SPACE = CharMatcher.anyOf(" \t\r\n\f\u000B");

  /** A check of one environment variable. */
  private static final class Check {
    final String variable;
    // Empty: any value matches.
    final String requiredValue;
    final String name;

    Check(String variable, String requiredValue, String name) {
      this.variable = variable;
      this.requiredValue = requiredValue;
      this.name = name;
    }
  }

  /**
   * The first match wins. Names and order follow gcloud 594's googlecloudsdk/core/util/agents.py,
   * so the same agent has the same name in both. Left out because they are also set outside an
   * agent session: CODEX_CI, COPILOT_GITHUB_TOKEN, REPL_ID, COPILOT_MODEL and COPILOT_ALLOW_ALL
   * (Copilot settings a user may export) and CURSOR_TRACE_ID (set in every Cursor terminal). Unlike
   * gcloud, AI_AGENT's own text is never reported, and an empty, "0" or "false" value does not
   * count. The same rules are in the Go SDK's dataflowlib/agents.go and the Python SDK's
   * runners/dataflow/internal/agents.py; keep the three in step.
   */
  private static final List<Check> CHECKS =
      List.of(
          new Check("ANTIGRAVITY_AGENT", "", "antigravity"),
          new Check("CLAUDECODE", "", "claude_code"),
          new Check("CLAUDE_CODE", "", "claude_code"),
          new Check("CLINE_ACTIVE", "", "cline"),
          new Check("CODEX_SANDBOX", "", "codex_cli"),
          new Check("CODEX_THREAD_ID", "", "codex_cli"),
          new Check("CURSOR_AGENT", "", "cursor"),
          new Check("CURSOR_EXTENSION_HOST_ROLE", "agent-exec", "cursor"),
          new Check("GEMINI_CLI", "", "gemini_cli"),
          new Check("OPENCODE", "", "open_code"),
          new Check("OPENCODE_CLIENT", "", "open_code"),
          new Check("ANDROID_STUDIO_AGENT", "", "android_studio_agent"),
          new Check("KIRO_AGENT_PATH", "", "kiro"),
          new Check("AUGMENT_AGENT", "", "augment"));

  /** Names that only AI_AGENT can give: no variable in {@link #CHECKS} stands for them. */
  private static final List<String> DECLARED_ONLY_NAMES = List.of("github_copilot", "replit");

  private AiAgents() {}

  /**
   * Returns the name of the AI coding agent running this process, if any.
   *
   * <p>The result is one of the names in this class or {@code other}; it is never text taken from
   * the environment.
   */
  public static Optional<String> detect(Map<String, ? extends @Nullable String> env) {
    String declared = declaredAgent(env);
    if (!declared.isEmpty() && !declared.equals(OTHER_AGENT)) {
      return Optional.of(declared);
    }
    for (Check check : CHECKS) {
      String value = value(env, check.variable);
      if (value.isEmpty()) {
        continue;
      }
      if (!check.requiredValue.isEmpty() && !check.requiredValue.equals(value)) {
        continue;
      }
      return Optional.of(check.name);
    }
    // AI_AGENT named an agent that is not in the list, or nothing was found.
    return declared.isEmpty() ? Optional.empty() : Optional.of(declared);
  }

  /**
   * Returns the application name for the Dataflow API client: {@code appName}, followed by {@code
   * agent-name/<name>} when an AI coding agent runs this process. The client library starts every
   * request's User-Agent header with the application name.
   */
  static String applicationName(String appName, Map<String, ? extends @Nullable String> env) {
    Optional<String> agent = detect(env);
    if (!agent.isPresent()) {
      return appName;
    }
    String fragment = USER_AGENT_PREFIX + agent.get();
    // getAppName() can return null, for example on mocked options.
    if (Strings.isNullOrEmpty(appName)) {
      return fragment;
    }
    return appName + " " + fragment;
  }

  /** Returns the variable's value, or an empty string if it is unset or switched off. */
  private static String value(Map<String, ? extends @Nullable String> env, String variable) {
    @Nullable String value = env.get(variable);
    if (value == null) {
      return "";
    }
    value = ASCII_SPACE.trimFrom(value);
    String lower = value.toLowerCase(Locale.ROOT);
    return lower.equals("0") || lower.equals("false") ? "" : value;
  }

  /** Returns the known name that AI_AGENT stands for, OTHER_AGENT, or an empty string. */
  private static String declaredAgent(Map<String, ? extends @Nullable String> env) {
    String value = value(env, DECLARED_AGENT_ENV);
    if (value.isEmpty()) {
      return "";
    }
    // Known names are ASCII. Checked before lower-casing, which differs by language for letters
    // such as U+0130 (Go gives a plain "i").
    if (!CharMatcher.ascii().matchesAllOf(value)) {
      return OTHER_AGENT;
    }
    // "Claude-Code/2.1" and "claude_code" are the same agent.
    String name = value.toLowerCase(Locale.ROOT);
    int slash = name.indexOf('/');
    if (slash >= 0) {
      name = name.substring(0, slash);
    }
    name = ASCII_SPACE.trimFrom(name).replace('-', '_');
    if (name.equals("opencode")) {
      return "open_code";
    }
    for (Check check : CHECKS) {
      if (isNameOf(name, check.name)) {
        return check.name;
      }
    }
    for (String known : DECLARED_ONLY_NAMES) {
      if (isNameOf(name, known)) {
        return known;
      }
    }
    return OTHER_AGENT;
  }

  /** Claude Code sets "claude-code_2-1-337_agent": the name, "_", a version. */
  private static boolean isNameOf(String declared, String known) {
    return declared.equals(known) || declared.startsWith(known + "_");
  }
}
