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
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/api/option"
)

// fakeEnv returns a lookupEnv over the given variables.
func fakeEnv(env map[string]string) lookupEnv {
	return func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
}

func TestDetectAIAgent(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"empty environment", map[string]string{}, ""},
		{"no agent", map[string]string{"PATH": "/usr/bin"}, ""},
		{"known variable gives fixed name", map[string]string{"CLAUDECODE": "1"}, "claude_code"},
		{"known variable with any value", map[string]string{"CODEX_THREAD_ID": "abc"}, "codex_cli"},
		{"empty variable", map[string]string{"CLAUDECODE": ""}, ""},
		{"blank variable", map[string]string{"CLAUDECODE": "  "}, ""},
		{"variable set to 0", map[string]string{"CLAUDECODE": "0"}, ""},
		{"variable set to false", map[string]string{"CLAUDECODE": " FALSE "}, ""},
		{"declared agent set to false", map[string]string{"AI_AGENT": "False"}, ""},
		{"variables seen outside agents", map[string]string{"COPILOT_GITHUB_TOKEN": "x", "REPL_ID": "x", "CODEX_CI": "1", "COPILOT_MODEL": "x", "COPILOT_ALLOW_ALL": "true", "CURSOR_TRACE_ID": "x"}, ""},
		{"variable that needs a value, other value", map[string]string{"CURSOR_EXTENSION_HOST_ROLE": "ui"}, ""},
		{"variable that needs a value", map[string]string{"CURSOR_EXTENSION_HOST_ROLE": "agent-exec"}, "cursor"},
		{"declared known agent wins", map[string]string{"AI_AGENT": "gemini_cli", "CLAUDECODE": "1"}, "gemini_cli"},
		{"declared agent, other spelling", map[string]string{"AI_AGENT": " Claude-Code "}, "claude_code"},
		{"declared agent with version", map[string]string{"AI_AGENT": "claude-code/2.1.0"}, "claude_code"},
		{"declared agent alias", map[string]string{"AI_AGENT": "opencode"}, "open_code"},
		{"declared agent prefix", map[string]string{"AI_AGENT": "github-copilot-cli"}, "github_copilot"},
		{"declared agent without a variable of its own", map[string]string{"AI_AGENT": "Replit"}, "replit"},
		{"first listed variable wins", map[string]string{"CLAUDECODE": "1", "ANTIGRAVITY_AGENT": "1"}, "antigravity"},
		{"switched off variable yields to the next", map[string]string{"CLAUDECODE": "0", "GEMINI_CLI": "1"}, "gemini_cli"},
		{"declared agent followed by a version", map[string]string{"AI_AGENT": "claude-code_2-1-337_agent"}, "claude_code"},
		{"declared unknown agent sharing a prefix", map[string]string{"AI_AGENT": "cursorial"}, otherAgent},
		{"declared agent with a non-ASCII letter", map[string]string{"AI_AGENT": "REPL\u0130T"}, otherAgent},
		{"declared unknown agent", map[string]string{"AI_AGENT": "my-agent/1.2"}, otherAgent},
		{"declared unknown agent, two words", map[string]string{"AI_AGENT": "two words"}, otherAgent},
		{"declared unknown agent, mail address", map[string]string{"AI_AGENT": "alice@example.com"}, otherAgent},
		{"declared unknown agent, path", map[string]string{"AI_AGENT": "/home/alice/agent"}, otherAgent},
		{"declared unknown agent, long", map[string]string{"AI_AGENT": strings.Repeat("x", 300)}, otherAgent},
		{"declared unknown agent, line break", map[string]string{"AI_AGENT": "a\r\nb: c"}, otherAgent},
		{"declared unknown agent yields to a known variable", map[string]string{"AI_AGENT": "my-agent", "CLAUDECODE": "1"}, "claude_code"},
		{"a no-break space is a value", map[string]string{"CLAUDECODE": "\u00a0"}, "claude_code"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := detectAIAgent(fakeEnv(test.env)); got != test.want {
				t.Errorf("detectAIAgent(%q) = %q, want %q", test.env, got, test.want)
			}
		})
	}
}

func TestNewClientNamesAIAgentInUserAgent(t *testing.T) {
	// Skips the default-credentials lookup for the universe domain.
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "googleapis.com")
	tests := []struct {
		name string
		env  map[string]string
		// want is the expected agent fragment; "" means none.
		want string
	}{
		{name: "agent", env: map[string]string{"CLAUDECODE": "1"}, want: "agent-name/claude_code"},
		{name: "no agent", env: map[string]string{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var userAgent string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				userAgent = r.UserAgent()
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte("{}"))
			}))
			defer srv.Close()

			svc, err := newClient(context.Background(), srv.URL+"/", fakeEnv(test.env), option.WithoutAuthentication())
			if err != nil {
				t.Fatalf("newClient failed: %v", err)
			}
			if _, err := svc.Projects.Locations.Jobs.Get("project", "region", "job").Do(); err != nil {
				t.Fatalf("Jobs.Get failed: %v", err)
			}
			if test.want == "" {
				if strings.Contains(userAgent, userAgentPrefix) {
					t.Errorf("User-Agent = %q, want no %q", userAgent, userAgentPrefix)
				}
				return
			}
			if !strings.HasSuffix(userAgent, " "+test.want) {
				t.Errorf("User-Agent = %q, want it to end with %q", userAgent, test.want)
			}
		})
	}
}

func TestDetectAIAgentEveryListedVariable(t *testing.T) {
	expected := []struct {
		envVar, value, name string
	}{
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
	}
	if len(expected) != len(aiAgentChecks) {
		t.Errorf("%d expected variables, but aiAgentChecks has %d", len(expected), len(aiAgentChecks))
	}
	for _, e := range expected {
		if got := detectAIAgent(fakeEnv(map[string]string{e.envVar: e.value})); got != e.name {
			t.Errorf("detectAIAgent(%s=%s) = %q, want %q", e.envVar, e.value, got, e.name)
		}
	}
}
