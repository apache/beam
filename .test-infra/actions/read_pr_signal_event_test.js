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
const readPrSignalEvent = require('./read_pr_signal_event.js');

const SHA_1 = '1111111111111111111111111111111111111111';
const SHA_2 = '2222222222222222222222222222222222222222';

function makeCore() {
  const outputs = {};
  const exported = {};
  const warnings = [];
  return {
    outputs,
    exported,
    warnings,
    info: () => {},
    warning: (msg) => warnings.push(msg),
    setOutput: (k, v) => {
      outputs[k] = v;
    },
    exportVariable: (k, v) => {
      exported[k] = v;
    },
  };
}

function writeArtifact(t, obj) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pr-signal-test-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const file = path.join(dir, 'pr-signal-event.json');
  fs.writeFileSync(file, JSON.stringify(obj));
  return file;
}

test('readPrSignalEvent: validates artifact, checks PR match, and exports env vars', async (t) => {
  const artifactPath = writeArtifact(t, {
    pr_number: 42082,
    action: 'review_requested',
    requested_reviewer_login: 'alice',
  });
  const core = makeCore();
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 42082,
            state: 'open',
            draft: false,
            head: {
              sha: SHA_1,
              ref: 'feature',
              repo: { full_name: 'contrib/beam' },
            },
            requested_reviewers: [{ login: 'alice', type: 'User' }],
          },
        }),
      },
    },
  };
  const context = {
    repo: { owner: 'apache', repo: 'beam' },
    payload: {
      workflow_run: {
        head_sha: SHA_1,
        head_branch: 'feature',
        head_repository: { full_name: 'contrib/beam' },
      },
    },
  };

  const result = await readPrSignalEvent({ github, context, core, artifactPath });
  assert.deepEqual(result, {
    prNumber: 42082,
    action: 'review_requested',
    draft: false,
    requestedReviewerLogin: 'alice',
    requestedReviewerType: 'User',
  });
  assert.equal(core.outputs.pr_number, '42082');
  assert.equal(core.outputs.action, 'review_requested');
  assert.equal(core.exported.PR_SIGNAL_PR_NUMBER, '42082');
  assert.equal(core.exported.PR_SIGNAL_ACTION, 'review_requested');
  assert.equal(core.exported.PR_SIGNAL_REQUESTED_REVIEWER_LOGIN, 'alice');
  assert.equal(core.exported.PR_SIGNAL_REQUESTED_REVIEWER_TYPE, 'User');
});

test('readPrSignalEvent: falls back to submitted reviews when requested reviewer already reviewed', async (t) => {
  const artifactPath = writeArtifact(t, {
    pr_number: 42083,
    action: 'review_requested',
    requested_reviewer_login: 'fast-reviewer',
  });
  const core = makeCore();
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 42083,
            state: 'open',
            draft: false,
            head: {
              sha: SHA_1,
              ref: 'feature',
              repo: { full_name: 'contrib/beam' },
            },
            requested_reviewers: [],
          },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async (endpoint) => {
      if (endpoint === 'listReviews') {
        return [{ user: { login: 'fast-reviewer', type: 'User' } }];
      }
      return [];
    },
  };
  const context = {
    repo: { owner: 'apache', repo: 'beam' },
    payload: {
      workflow_run: {
        head_sha: SHA_1,
        head_branch: 'feature',
        head_repository: { full_name: 'contrib/beam' },
      },
    },
  };

  const result = await readPrSignalEvent({ github, context, core, artifactPath });
  assert.equal(result.requestedReviewerLogin, 'fast-reviewer');
  assert.equal(result.requestedReviewerType, 'User');
  assert.equal(core.outputs.requested_reviewer_login, 'fast-reviewer');
  assert.equal(core.exported.PR_SIGNAL_REQUESTED_REVIEWER_LOGIN, 'fast-reviewer');
  assert.equal(core.exported.PR_SIGNAL_REQUESTED_REVIEWER_TYPE, 'User');
});

test('readPrSignalEvent: matches PR by head repo and branch if a newer commit was pushed', async (t) => {
  const artifactPath = writeArtifact(t, {
    pr_number: 100,
    action: 'synchronize',
    requested_reviewer_login: '',
  });
  const core = makeCore();
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 100,
            state: 'open',
            draft: true,
            head: {
              sha: SHA_2,
              ref: 'my-branch',
              repo: { full_name: 'contrib/beam' },
            },
            requested_reviewers: [],
          },
        }),
      },
    },
  };
  const context = {
    repo: { owner: 'apache', repo: 'beam' },
    payload: {
      workflow_run: {
        head_sha: SHA_1,
        head_branch: 'my-branch',
        head_repository: { full_name: 'contrib/beam' },
      },
    },
  };

  const result = await readPrSignalEvent({ github, context, core, artifactPath });
  assert.equal(result.prNumber, 100);
  assert.equal(result.draft, true);
  assert.equal(core.exported.PR_SIGNAL_DRAFT, 'true');
});

test('readPrSignalEvent: rejects spoofed pr_number that does not match workflow_run', async (t) => {
  const artifactPath = writeArtifact(t, {
    pr_number: 999,
    action: 'ready_for_review',
  });
  const core = makeCore();
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 999,
            state: 'open',
            draft: false,
            head: {
              sha: SHA_2,
              ref: 'victim-branch',
              repo: { full_name: 'victim/beam' },
            },
          },
        }),
      },
    },
  };
  const context = {
    repo: { owner: 'apache', repo: 'beam' },
    payload: {
      workflow_run: {
        head_sha: SHA_1,
        head_branch: 'attacker-branch',
        head_repository: { full_name: 'attacker/beam' },
      },
    },
  };

  const result = await readPrSignalEvent({ github, context, core, artifactPath });
  assert.equal(result, null);
  assert.equal(core.outputs.pr_number, '');
  assert.equal(core.exported.PR_SIGNAL_PR_NUMBER, '');
  assert.equal(core.warnings.length, 1);
});

test('readPrSignalEvent: rejects unsupported action and ignores forged requested_reviewer', async (t) => {
  const badActionPath = writeArtifact(t, {
    pr_number: 50,
    action: 'labeled',
  });
  const core1 = makeCore();
  const res1 = await readPrSignalEvent({
    github: {},
    context: { repo: { owner: 'apache', repo: 'beam' }, payload: {} },
    core: core1,
    artifactPath: badActionPath,
  });
  assert.equal(res1, null);
  assert.equal(core1.warnings.length, 1);

  const forgedReviewerPath = writeArtifact(t, {
    pr_number: 51,
    action: 'review_requested',
    requested_reviewer_login: 'spoofed-user',
  });
  const core2 = makeCore();
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 51,
            state: 'open',
            draft: false,
            head: { sha: SHA_1, ref: 'b', repo: { full_name: 'u/beam' } },
            requested_reviewers: [{ login: 'real-reviewer', type: 'User' }],
          },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [],
  };
  const res2 = await readPrSignalEvent({
    github,
    context: {
      repo: { owner: 'apache', repo: 'beam' },
      payload: {
        workflow_run: {
          head_sha: SHA_1,
          head_branch: 'b',
          head_repository: { full_name: 'u/beam' },
        },
      },
    },
    core: core2,
    artifactPath: forgedReviewerPath,
  });
  assert.equal(res2.requestedReviewerLogin, '');
  assert.equal(core2.exported.PR_SIGNAL_REQUESTED_REVIEWER_LOGIN, '');
});

test('readPrSignalEvent: accepts edited action for PR template checkbox sync', async (t) => {
  const artifactPath = writeArtifact(t, {
    pr_number: 42033,
    action: 'edited',
    requested_reviewer_login: '',
  });
  const core = makeCore();
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 42033,
            state: 'open',
            draft: false,
            head: {
              sha: SHA_1,
              ref: 'template-labels',
              repo: { full_name: 'contrib/beam' },
            },
            requested_reviewers: [],
          },
        }),
      },
    },
  };
  const context = {
    repo: { owner: 'apache', repo: 'beam' },
    payload: {
      workflow_run: {
        head_sha: SHA_1,
        head_branch: 'template-labels',
        head_repository: { full_name: 'contrib/beam' },
      },
    },
  };

  const result = await readPrSignalEvent({ github, context, core, artifactPath });
  assert.equal(result.prNumber, 42033);
  assert.equal(result.action, 'edited');
  assert.equal(core.outputs.action, 'edited');
  assert.equal(core.exported.PR_SIGNAL_ACTION, 'edited');
});
