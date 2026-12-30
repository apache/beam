// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dataflowlib

import (
	"strings"
)

// This file tells the Dataflow service when an AI coding agent submits a job,
// in the User-Agent header of the Dataflow API requests (see newClient). The
// agent is recognized from environment variables that the agents set for the
// commands they run. Only a name from a fixed list (or the word "other") is
// ever reported: no value of an environment variable, and nothing about the
// user, the machine or the pipeline.

const (
	// declaredAgentEnv is where an agent may state its own name.
	declaredAgentEnv = "AI_AGENT"
	// otherAgent is reported when AI_AGENT names an agent that is not in the
	// list below.
	otherAgent = "other"
	// userAgentPrefix precedes the agent's name in the User-Agent header, as
	// gcloud sends it.
	userAgentPrefix = "agent-name/"
)

// aiAgentCheck is a check of one environment variable.
type aiAgentCheck struct {
	envVar string
	// requiredValue, if set, is the only value that matches.
	requiredValue string
	// name is reported on a match.
	name string
}

// aiAgentChecks are tried in order; the first match wins. Names and order
// follow gcloud 594's googlecloudsdk/core/util/agents.py, so the same agent has
// the same name in both. Left out because they are also set outside an agent
// session: CODEX_CI, COPILOT_GITHUB_TOKEN, REPL_ID, COPILOT_MODEL and
// COPILOT_ALLOW_ALL (Copilot settings a user may export) and CURSOR_TRACE_ID
// (set in every Cursor terminal). Unlike gcloud, AI_AGENT's own text is never
// reported, and an empty, "0" or "false" value does not count. The same rules
// are in AiAgents.java (Java) and internal/agents.py (Python); keep the three
// in step.
var aiAgentChecks = []aiAgentCheck{
	{"ANTIGRAVITY_AGENT", "", "antigravity"},
	{"CLAUDECODE", "", "claude_code"},
	{"CLAUDE_CODE", "", "claude_code"},
	{"CLINE_ACTIVE", "", "cline"},
	{"CODEX_SANDBOX", "", "codex_cli"},
	{"CODEX_THREAD_ID", "", "codex_cli"},
	{"CURSOR_AGENT", "", "cursor"},
	{"CURSOR_EXTENSION_HOST_ROLE", "agent-exec", "cursor"},
	{"GEMINI_CLI", "", "gemini_cli"},
	{"OPENCODE", "", "open_code"},
	{"OPENCODE_CLIENT", "", "open_code"},
	{"ANDROID_STUDIO_AGENT", "", "android_studio_agent"},
	{"KIRO_AGENT_PATH", "", "kiro"},
	{"AUGMENT_AGENT", "", "augment"},
}

// declaredOnlyNames can only come from AI_AGENT: no variable in aiAgentChecks
// stands for them.
var declaredOnlyNames = []string{"github_copilot", "replit"}

// asciiSpace is trimmed from values. Only ASCII, so that Java, Go and Python
// trim alike.
const asciiSpace = " \t\r\n\f\v"

// lookupEnv has the signature of os.LookupEnv.
type lookupEnv func(string) (string, bool)

// envValue returns the variable's value, or "" if it is unset or switched off.
func envValue(lookup lookupEnv, envVar string) string {
	v, _ := lookup(envVar)
	v = strings.Trim(v, asciiSpace)
	if l := strings.ToLower(v); l == "0" || l == "false" {
		return ""
	}
	return v
}

// declaredAgent returns the known name that AI_AGENT stands for, otherAgent
// if it names an agent that is not in the list, or "" if it is not set.
func declaredAgent(lookup lookupEnv) string {
	v := envValue(lookup, declaredAgentEnv)
	if v == "" {
		return ""
	}
	// Known names are ASCII. Checked before lower-casing, which differs by
	// language for letters such as U+0130 (Go gives a plain "i").
	if !isASCII(v) {
		return otherAgent
	}
	// "Claude-Code/2.1" and "claude_code" are the same agent.
	name, _, _ := strings.Cut(strings.ToLower(v), "/")
	name = strings.ReplaceAll(strings.Trim(name, asciiSpace), "-", "_")
	if name == "opencode" {
		return "open_code"
	}
	for _, c := range aiAgentChecks {
		if isNameOf(name, c.name) {
			return c.name
		}
	}
	for _, known := range declaredOnlyNames {
		if isNameOf(name, known) {
			return known
		}
	}
	return otherAgent
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// isNameOf reports whether declared is the known name, alone or followed by
// "_" and more: Claude Code sets "claude-code_2-1-337_agent".
func isNameOf(declared, known string) bool {
	return declared == known || strings.HasPrefix(declared, known+"_")
}

// detectAIAgent returns the name of the AI coding agent running this process,
// or "" if there is none. The result is one of the names in this file or
// "other"; it is never text taken from the environment.
func detectAIAgent(lookup lookupEnv) string {
	declared := declaredAgent(lookup)
	if declared != "" && declared != otherAgent {
		return declared
	}
	for _, c := range aiAgentChecks {
		v := envValue(lookup, c.envVar)
		if v == "" {
			continue
		}
		if c.requiredValue != "" && v != c.requiredValue {
			continue
		}
		return c.name
	}
	// AI_AGENT named an agent that is not in the list, or nothing was found.
	return declared
}
