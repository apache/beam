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

"""Tells the Dataflow service when an AI coding agent submits a job, in the
client header of the Dataflow API requests.

The agent is recognized from environment variables that the agents set for the
commands they run. Only a name from a fixed list (or the word ``other``) is
ever reported: no value of an environment variable, and nothing about the
user, the machine or the pipeline.

For internal use only; no backwards-compatibility guarantees.
"""

import os
from typing import Mapping
from typing import Optional

# Precedes the agent's name in request headers, as gcloud sends it.
USER_AGENT_PREFIX = 'agent-name/'

# Reported when AI_AGENT names an agent that is not in the list below.
OTHER_AGENT = 'other'

# (environment variable, value it must have or None for any, name to report).
# The first match wins. Names and order follow gcloud 594's
# googlecloudsdk/core/util/agents.py, so the same agent has the same name in
# both. Left out because they are also set outside an agent session: CODEX_CI,
# COPILOT_GITHUB_TOKEN, REPL_ID, COPILOT_MODEL and COPILOT_ALLOW_ALL (Copilot
# settings a user may export) and CURSOR_TRACE_ID (set in every Cursor
# terminal). Unlike gcloud, AI_AGENT's own text is never reported, and an
# empty, "0" or "false" value does not count. The same rules are in
# AiAgents.java and dataflowlib/agents.go; keep the three in step.
_AI_AGENTS = (
    ('ANTIGRAVITY_AGENT', None, 'antigravity'),
    ('CLAUDECODE', None, 'claude_code'),
    ('CLAUDE_CODE', None, 'claude_code'),
    ('CLINE_ACTIVE', None, 'cline'),
    ('CODEX_SANDBOX', None, 'codex_cli'),
    ('CODEX_THREAD_ID', None, 'codex_cli'),
    ('CURSOR_AGENT', None, 'cursor'),
    ('CURSOR_EXTENSION_HOST_ROLE', 'agent-exec', 'cursor'),
    ('GEMINI_CLI', None, 'gemini_cli'),
    ('OPENCODE', None, 'open_code'),
    ('OPENCODE_CLIENT', None, 'open_code'),
    ('ANDROID_STUDIO_AGENT', None, 'android_studio_agent'),
    ('KIRO_AGENT_PATH', None, 'kiro'),
    ('AUGMENT_AGENT', None, 'augment'),
)

# Names that only AI_AGENT can give: no variable above stands for them.
_DECLARED_ONLY_NAMES = ('github_copilot', 'replit')

# Names that AI_AGENT may state.
_KNOWN_NAMES = frozenset([name for _, _, name in _AI_AGENTS] +
                         list(_DECLARED_ONLY_NAMES))

# Other spellings of a known name that agents put in AI_AGENT.
_ALIASES = {'opencode': 'open_code'}

# Only ASCII whitespace is trimmed, so that Java, Go and Python trim alike.
_ASCII_SPACE = ' \t\r\n\f\v'


def _value(env: Mapping[str, str], variable: str) -> Optional[str]:
  """Returns the variable's value, or None if it is unset or switched off."""
  value = (env.get(variable) or '').strip(_ASCII_SPACE)
  return None if value.lower() in ('', '0', 'false') else value


def _declared_agent(env: Mapping[str, str]) -> Optional[str]:
  """Returns the known name that AI_AGENT stands for, or OTHER_AGENT."""
  value = _value(env, 'AI_AGENT')
  if value is None:
    return None
  # Known names are ASCII. Checked before lower-casing, which differs by
  # language for letters such as U+0130 (Go gives a plain "i").
  if not value.isascii():
    return OTHER_AGENT
  # "Claude-Code/2.1" and "claude_code" are the same agent.
  name = value.lower().split('/')[0].strip(_ASCII_SPACE).replace('-', '_')
  name = _ALIASES.get(name, name)
  for known in sorted(_KNOWN_NAMES):
    # Claude Code sets "claude-code_2-1-337_agent": the name, "_", a version.
    if name == known or name.startswith(known + '_'):
      return known
  return OTHER_AGENT


def detect_ai_agent(env: Optional[Mapping[str, str]] = None) -> Optional[str]:
  """Returns the name of the AI coding agent running this process, if any.

  The result is one of the names in this module or ``other``; it is never
  text taken from the environment.
  """
  env = os.environ if env is None else env
  declared = _declared_agent(env)
  if declared and declared != OTHER_AGENT:
    return declared
  for variable, required_value, name in _AI_AGENTS:
    value = _value(env, variable)
    if value is None:
      continue
    if required_value and value != required_value:
      continue
    return name
  # AI_AGENT named an agent that is not in the list, or nothing was found.
  return declared


def user_agent_fragment(
    env: Optional[Mapping[str, str]] = None) -> Optional[str]:
  """Returns "agent-name/<name>" when an AI coding agent runs this process."""
  agent = detect_ai_agent(env)
  if agent is None:
    return None
  return USER_AGENT_PREFIX + agent
