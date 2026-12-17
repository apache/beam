#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Unit tests for the agents module."""

import os
import unittest
from unittest import mock

from apache_beam.runners.dataflow.internal import agents


class AgentsTest(unittest.TestCase):
  def test_no_agent(self):
    self.assertIsNone(agents.detect_ai_agent({}))
    self.assertIsNone(agents.detect_ai_agent({'PATH': '/usr/bin'}))

  def test_known_variable_gives_fixed_name(self):
    self.assertEqual(agents.detect_ai_agent({'CLAUDECODE': '1'}), 'claude_code')
    self.assertEqual(agents.detect_ai_agent({'GEMINI_CLI': '1'}), 'gemini_cli')
    self.assertEqual(
        agents.detect_ai_agent({'CODEX_THREAD_ID': 'abc'}), 'codex_cli')

  def test_every_listed_variable_is_recognized(self):
    expected = (
        ('ANTIGRAVITY_AGENT', '1', 'antigravity'),
        ('CLAUDECODE', '1', 'claude_code'),
        ('CLAUDE_CODE', '1', 'claude_code'),
        ('CLINE_ACTIVE', '1', 'cline'),
        ('CODEX_SANDBOX', '1', 'codex_cli'),
        ('CODEX_THREAD_ID', '1', 'codex_cli'),
        ('CURSOR_AGENT', '1', 'cursor'),
        ('CURSOR_EXTENSION_HOST_ROLE', 'agent-exec', 'cursor'),
        ('GEMINI_CLI', '1', 'gemini_cli'),
        ('OPENCODE', '1', 'open_code'),
        ('OPENCODE_CLIENT', '1', 'open_code'),
        ('ANDROID_STUDIO_AGENT', '1', 'android_studio_agent'),
        ('KIRO_AGENT_PATH', '1', 'kiro'),
        ('AUGMENT_AGENT', '1', 'augment'),
    )
    self.assertEqual(len(expected), len(agents._AI_AGENTS))
    for variable, value, name in expected:
      self.assertEqual(
          agents.detect_ai_agent({variable: value}), name, variable)

  def test_switched_off_variable_does_not_count(self):
    for value in ('', '  ', '0', 'false', 'False', ' FALSE '):
      self.assertIsNone(agents.detect_ai_agent({'CLAUDECODE': value}), value)
      self.assertIsNone(agents.detect_ai_agent({'AI_AGENT': value}), value)

  def test_variables_seen_outside_agents_do_not_count(self):
    self.assertIsNone(
        agents.detect_ai_agent({
            'COPILOT_GITHUB_TOKEN': 'x',
            'REPL_ID': 'x',
            'CODEX_CI': '1',
            'COPILOT_MODEL': 'x',
            'COPILOT_ALLOW_ALL': 'true',
            'CURSOR_TRACE_ID': 'x',
        }))

  def test_variable_that_needs_a_value(self):
    self.assertIsNone(
        agents.detect_ai_agent({'CURSOR_EXTENSION_HOST_ROLE': 'ui'}))
    self.assertEqual(
        agents.detect_ai_agent({'CURSOR_EXTENSION_HOST_ROLE': 'agent-exec'}),
        'cursor')

  def test_declared_known_agent_wins(self):
    self.assertEqual(
        agents.detect_ai_agent({
            'AI_AGENT': 'gemini_cli', 'CLAUDECODE': '1'
        }),
        'gemini_cli')

  def test_declared_agent_spellings(self):
    for value, name in (
        (' Claude-Code ', 'claude_code'),
        ('claude-code/2.1.0', 'claude_code'),
        ('opencode', 'open_code'),
        ('github-copilot-cli', 'github_copilot'),
        ('github_copilot', 'github_copilot'),
        ('Replit', 'replit'),
    ):
      self.assertEqual(agents.detect_ai_agent({'AI_AGENT': value}), name, value)

  def test_declared_agent_followed_by_a_version(self):
    # The value Claude Code sets.
    self.assertEqual(
        agents.detect_ai_agent({'AI_AGENT': 'claude-code_2-1-337_agent'}),
        'claude_code')
    self.assertEqual(
        agents.detect_ai_agent({'AI_AGENT': 'cursorial'}), agents.OTHER_AGENT)

  def test_declared_unknown_agent_is_never_reported_as_written(self):
    for value in ('REPL\u0130T',
                  'my-agent/1.2',
                  'two words',
                  'alice@example.com',
                  '/home/alice/agent',
                  'x' * 300,
                  'a\r\nb: c'):
      self.assertEqual(
          agents.detect_ai_agent({'AI_AGENT': value}), agents.OTHER_AGENT)

  def test_declared_unknown_agent_yields_to_a_known_variable(self):
    self.assertEqual(
        agents.detect_ai_agent({
            'AI_AGENT': 'my-agent', 'CLAUDECODE': '1'
        }),
        'claude_code')

  def test_first_listed_variable_wins(self):
    self.assertEqual(
        agents.detect_ai_agent({
            'CLAUDECODE': '1', 'ANTIGRAVITY_AGENT': '1'
        }),
        'antigravity')
    self.assertEqual(
        agents.detect_ai_agent({
            'CLAUDECODE': '0', 'GEMINI_CLI': '1'
        }),
        'gemini_cli')

  def test_result_is_always_a_fixed_name(self):
    allowed = agents._KNOWN_NAMES | {agents.OTHER_AGENT}
    for value in ('claude_code', 'Kiro', 'something else', 'opencode/1'):
      self.assertIn(agents.detect_ai_agent({'AI_AGENT': value}), allowed)

  def test_only_ascii_whitespace_is_trimmed(self):
    # A no-break space is a value, in Java and Go too.
    self.assertEqual(
        agents.detect_ai_agent({'CLAUDECODE': '\u00a0'}), 'claude_code')

  def test_user_agent_fragment(self):
    self.assertEqual(
        agents.user_agent_fragment({'CLAUDECODE': '1'}),
        'agent-name/claude_code')
    self.assertIsNone(agents.user_agent_fragment({}))

  def test_reads_the_process_environment_by_default(self):
    with mock.patch.dict(os.environ, {'CLINE_ACTIVE': 'true'}, clear=True):
      self.assertEqual(agents.detect_ai_agent(), 'cline')
    with mock.patch.dict(os.environ, {}, clear=True):
      self.assertIsNone(agents.detect_ai_agent())


if __name__ == '__main__':
  unittest.main()
