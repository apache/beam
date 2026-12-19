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

'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawnSync } = require('child_process');

const SCRIPT_PATH = path.resolve(__dirname, 'run_review_agent.sh');

function runAgentWithStubNpx(stubScript) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'run-review-agent-test-'));
  try {
    const binDir = path.join(dir, 'bin');
    fs.mkdirSync(binDir, { recursive: true });
    fs.mkdirSync(path.join(dir, 'repo', '.github'), { recursive: true });
    fs.mkdirSync(path.join(dir, 'pr_context'), { recursive: true });
    fs.writeFileSync(
      path.join(dir, 'repo', '.github', 'gemini_review_guide.md'),
      '# Guide\n',
      'utf8'
    );
    const npxPath = path.join(binDir, 'npx');
    fs.writeFileSync(npxPath, stubScript, { mode: 0o755 });
    const logPath = path.join(dir, 'calls.log');

    const childEnv = {
      ...process.env,
      PATH: `${binDir}:${process.env.PATH}`,
      STUB_LOG: logPath,
      REPOSITORY: 'apache/beam',
      PR_NUMBER: '42034',
      GEMINI_MODEL: 'gemini-4-neon',
      DRY_RUN: 'false',
    };
    delete childEnv.RUNNER_TEMP;

    const result = spawnSync('bash', [SCRIPT_PATH], {
      cwd: dir,
      encoding: 'utf8',
      env: childEnv,
    });

    const calls = fs.existsSync(logPath)
      ? fs
          .readFileSync(logPath, 'utf8')
          .trim()
          .split('\n')
          .filter(Boolean)
      : [];
    const response = fs.existsSync(path.join(dir, 'gemini_response.txt'))
      ? fs.readFileSync(path.join(dir, 'gemini_response.txt'), 'utf8')
      : null;
    const turnLimited = fs.existsSync(
      path.join(dir, 'pr_context', 'gemini_turn_limited.txt')
    )
      ? fs.readFileSync(
          path.join(dir, 'pr_context', 'gemini_turn_limited.txt'),
          'utf8'
        )
      : null;
    const hunterPrompt = fs.existsSync(path.join(dir, 'hunter_prompt.txt'))
      ? fs.readFileSync(path.join(dir, 'hunter_prompt.txt'), 'utf8')
      : '';
    const verifierPrompt = fs.existsSync(path.join(dir, 'verifier_prompt.txt'))
      ? fs.readFileSync(path.join(dir, 'verifier_prompt.txt'), 'utf8')
      : '';

    return { result, calls, response, turnLimited, hunterPrompt, verifierPrompt };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

test('run_review_agent.sh: Pass 1 success gives Pass 2 70 turns', () => {
  const { result, calls, response, turnLimited, hunterPrompt, verifierPrompt } =
    runAgentWithStubNpx(`#!/usr/bin/env bash
turns=$(jq -r .model.maxSessionTurns .gemini/settings.json)
echo "$turns" >> "$STUB_LOG"
n=$(wc -l < "$STUB_LOG")
if [ "$n" -eq 1 ]; then
  echo '{"response":"## Verified Audit Table\\nClean"}'
else
  echo '{"response":"{\\"summary\\":\\"All good\\",\\"comments\\":[]}"}'
fi
`);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(calls, ['130', '70']);
  assert.match(hunterPrompt, /130-turn/);
  assert.match(verifierPrompt, /70-turn/);
  assert.equal(turnLimited, null);
  assert.match(response, /All good/);
});

test('run_review_agent.sh: Pass 1 exit 53 escalates Pass 2 to 90 turns and handles Pass 2 FatalTurnLimitedError without Pass 2b', () => {
  const { result, calls, response, turnLimited, verifierPrompt } =
    runAgentWithStubNpx(`#!/usr/bin/env bash
turns=$(jq -r .model.maxSessionTurns .gemini/settings.json)
echo "$turns" >> "$STUB_LOG"
n=$(wc -l < "$STUB_LOG")
echo '{"error":{"type":"FatalTurnLimitedError","message":"Reached max session turns"}}'
if [ "$n" -eq 1 ]; then
  exit 53
else
  exit 1
fi
`);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(calls, ['130', '90']);
  assert.match(verifierPrompt, /90-turn/);
  assert.equal(response, null);
  assert.match(turnLimited, /session turn limit/);
});

test('run_review_agent.sh: Pass 1 empty output escalates Pass 2 to 90 turns', () => {
  const { result, calls, turnLimited } = runAgentWithStubNpx(`#!/usr/bin/env bash
turns=$(jq -r .model.maxSessionTurns .gemini/settings.json)
echo "$turns" >> "$STUB_LOG"
n=$(wc -l < "$STUB_LOG")
if [ "$n" -eq 1 ]; then
  echo '{"response":"   "}'
else
  echo '{"response":"{\\"summary\\":\\"Direct review ok\\",\\"comments\\":[]}"}'
fi
`);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(calls, ['130', '90']);
  assert.equal(turnLimited, null);
});

test('run_review_agent.sh: Pass 2 non-53 error propagates failure exit code', () => {
  const { result, calls } = runAgentWithStubNpx(`#!/usr/bin/env bash
turns=$(jq -r .model.maxSessionTurns .gemini/settings.json)
echo "$turns" >> "$STUB_LOG"
n=$(wc -l < "$STUB_LOG")
if [ "$n" -eq 1 ]; then
  echo '{"response":"## Verified Audit Table\\nClean"}'
else
  echo '{"error":{"type":"InternalError","message":"boom"}}'
  exit 1
fi
`);
  assert.equal(result.status, 1);
  assert.deepEqual(calls, ['130', '70']);
});
