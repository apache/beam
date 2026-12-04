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
const resolveLabelerPrs = require('./resolve_labeler_prs.js');
const assignPrSizeLabels = require('./assign_pr_size_labels.js');
const syncPrTemplateLabels = require('./sync_pr_template_labels.js');

function makeCore() {
  const outputs = {};
  const warnings = [];
  const failed = [];
  return {
    outputs,
    warnings,
    failed,
    info: () => {},
    warning: (msg) => warnings.push(msg),
    setFailed: (msg) => failed.push(msg),
    setOutput: (k, v) => {
      outputs[k] = v;
    },
  };
}

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };
const SHA_1 = '1111111111111111111111111111111111111111';
const SHA_2 = '2222222222222222222222222222222222222222';
const NOW = Date.parse('2026-12-04T20:00:00Z');

test('resolveLabelerPrs: workflow_run matches recent PR without Search API call', async () => {
  let searchCalled = false;
  const github = {
    rest: {
      pulls: {
        list: async () => ({
          data: [
            { number: 10, head: { sha: SHA_1 } },
            { number: 11, head: { sha: SHA_2 } },
          ],
        }),
      },
      search: {
        issuesAndPullRequests: async () => {
          searchCalled = true;
          return { data: { items: [] } };
        },
      },
    },
  };
  const core = makeCore();
  const result = await resolveLabelerPrs({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_2 },
  });

  assert.equal(searchCalled, false);
  assert.deepEqual(result, [11]);
  assert.equal(core.outputs.pr_numbers, '11');
});

test('resolveLabelerPrs: workflow_run falls back to Search API and verifies head SHA', async () => {
  const github = {
    rest: {
      pulls: {
        list: async () => ({ data: [] }),
        get: async ({ pull_number }) => ({
          data:
            pull_number === 20
              ? { number: 20, head: { sha: SHA_1 } }
              : { number: 21, head: { sha: SHA_2 } },
        }),
      },
      search: {
        issuesAndPullRequests: async () => ({
          data: { items: [{ number: 20 }, { number: 21 }] },
        }),
      },
    },
  };
  const core = makeCore();
  const result = await resolveLabelerPrs({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_2 },
  });

  assert.deepEqual(result, [21]);
  assert.equal(core.outputs.pr_numbers, '21');
});

test('resolveLabelerPrs: rejects malformed head SHA', async () => {
  const core = makeCore();
  const result = await resolveLabelerPrs({
    github: {},
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: 'not-a-sha' },
  });

  assert.deepEqual(result, []);
  assert.equal(core.failed.length, 1);
});

test('resolveLabelerPrs: schedule selects recently updated PRs and PRs missing size label', async () => {
  const openPulls = [
    {
      number: 100,
      updated_at: '2026-12-04T19:50:00Z',
      labels: [{ name: 'size/s' }],
    },
    {
      number: 101,
      updated_at: '2026-12-03T10:00:00Z',
      labels: [{ name: 'python' }], // missing size/*
    },
    {
      number: 102,
      updated_at: '2026-12-03T10:00:00Z',
      labels: [{ name: 'size/m' }], // old and already has size/*
    },
  ];
  const github = {
    rest: { pulls: { list: 'list' } },
    paginate: async () => openPulls,
  };
  const core = makeCore();
  const result = await resolveLabelerPrs({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'schedule' },
    nowMs: NOW,
  });

  assert.deepEqual(result, [100, 101]);
  assert.equal(core.outputs.pr_numbers, '100\n101');
});

test('resolveLabelerPrs: workflow_dispatch with explicit pr_number', async () => {
  const core = makeCore();
  const result = await resolveLabelerPrs({
    github: {},
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_dispatch', INPUT_PR: '41893' },
  });

  assert.deepEqual(result, [41893]);
  assert.equal(core.outputs.pr_numbers, '41893');
});

test('assignPrSizeLabels: labelForSize matches codelytv thresholds', () => {
  assert.equal(assignPrSizeLabels.labelForSize(0), 'size/xs');
  assert.equal(assignPrSizeLabels.labelForSize(9), 'size/xs');
  assert.equal(assignPrSizeLabels.labelForSize(10), 'size/s');
  assert.equal(assignPrSizeLabels.labelForSize(99), 'size/s');
  assert.equal(assignPrSizeLabels.labelForSize(100), 'size/m');
  assert.equal(assignPrSizeLabels.labelForSize(499), 'size/m');
  assert.equal(assignPrSizeLabels.labelForSize(500), 'size/l');
  assert.equal(assignPrSizeLabels.labelForSize(999), 'size/l');
  assert.equal(assignPrSizeLabels.labelForSize(1000), 'size/xl');
});

test('assignPrSizeLabels: ignores removed files and replaces stale size label', async () => {
  const removed = [];
  const added = [];
  const github = {
    rest: {
      pulls: { listFiles: 'listFiles' },
      issues: {
        listLabelsOnIssue: 'listLabelsOnIssue',
        removeLabel: async ({ issue_number, name }) => {
          removed.push(`${issue_number}:${name}`);
        },
        addLabels: async ({ issue_number, labels }) => {
          added.push(`${issue_number}:${labels.join(',')}`);
        },
      },
    },
    paginate: Object.assign(
      async () => [{ name: 'size/xl' }, { name: 'python' }],
      {
        iterator: async function* () {
          yield {
            data: [
              { status: 'removed', additions: 0, deletions: 2000 },
              { status: 'modified', additions: 12, deletions: 3 },
            ],
          };
        },
      }
    ),
  };

  const core = makeCore();
  await assignPrSizeLabels({
    github,
    context: CONTEXT,
    core,
    env: { PR_NUMBERS: '42' },
  });

  assert.deepEqual(removed, ['42:size/xl']);
  assert.deepEqual(added, ['42:size/s']);
});

test('assignPrSizeLabels: no-ops when existing size label already matches', async () => {
  let writeCalled = false;
  const github = {
    rest: {
      pulls: { listFiles: 'listFiles' },
      issues: {
        listLabelsOnIssue: 'listLabelsOnIssue',
        removeLabel: async () => {
          writeCalled = true;
        },
        addLabels: async () => {
          writeCalled = true;
        },
      },
    },
    paginate: Object.assign(async () => [{ name: 'size/xs' }], {
      iterator: async function* () {
        yield { data: [{ status: 'added', additions: 5, deletions: 0 }] };
      },
    }),
  };

  const core = makeCore();
  await assignPrSizeLabels({
    github,
    context: CONTEXT,
    core,
    env: { PR_NUMBERS: '99' },
  });

  assert.equal(writeCalled, false);
});

test('syncPrTemplateLabels: parses attestation and Beam-user checkboxes', () => {
  const checkedBody = [
    '- [x] I, the PR author, have personally reviewed every line of this PR.',
    '- [X] I am a Beam user fixing a real production bug',
    '- [ ] I am a Beam user adding/exposing configuration to unblock my use case',
    '- [x] I am a Beam user adding a feature to unblock my use case',
  ].join('\n');
  assert.equal(
    syncPrTemplateLabels.hasAuthorReviewAttestation(checkedBody),
    true
  );
  assert.deepEqual(syncPrTemplateLabels.parseUserImpactLabels(checkedBody), [
    'user-impact: bug',
    'user-impact: feature',
  ]);

  const uncheckedBody =
    '- [ ] I, the PR author, have personally reviewed every line of this PR.';
  assert.equal(
    syncPrTemplateLabels.hasAuthorReviewAttestation(uncheckedBody),
    false
  );
  assert.deepEqual(
    syncPrTemplateLabels.parseUserImpactLabels(uncheckedBody),
    []
  );
});

test('syncPrTemplateLabels: adds needs-author-attestation for human PRs and exempts bots', async () => {
  const added = [];
  const removed = [];
  const pullsByNum = {
    10: {
      number: 10,
      user: { login: 'some-committer', type: 'User' },
      body: '- [ ] I, the PR author, have personally reviewed every line of this PR.',
      labels: [],
    },
    11: {
      number: 11,
      user: { login: 'dependabot[bot]', type: 'Bot' },
      body: 'Bumps dependency',
      labels: [],
    },
  };
  const github = {
    rest: {
      pulls: {
        get: async ({ pull_number }) => ({ data: pullsByNum[pull_number] }),
      },
      issues: {
        listEvents: 'listEvents',
        addLabels: async ({ issue_number, labels }) => {
          added.push(`${issue_number}:${labels.join(',')}`);
        },
        removeLabel: async ({ issue_number, name }) => {
          removed.push(`${issue_number}:${name}`);
        },
      },
    },
    paginate: async () => [],
  };
  const core = makeCore();
  await syncPrTemplateLabels({
    github,
    context: CONTEXT,
    core,
    env: { PR_NUMBERS: '10\n11' },
  });

  assert.deepEqual(added, ['10:needs-author-attestation']);
  assert.deepEqual(removed, []);
});

test('syncPrTemplateLabels: removes attestation label when checked and respects manual committer removal of user-impact label', async () => {
  const added = [];
  const removed = [];
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            number: 25,
            user: { login: 'ext-user', type: 'User' },
            body: [
              '- [x] I, the PR author, have personally reviewed every line of this PR.',
              '- [x] I am a Beam user fixing a real production bug',
              '- [x] I am a Beam user adding/exposing configuration to unblock my use case',
            ].join('\n'),
            labels: [
              { name: 'needs-author-attestation' },
              { name: 'user-impact: feature' },
            ],
          },
        }),
      },
      issues: {
        listEvents: 'listEvents',
        addLabels: async ({ issue_number, labels }) => {
          added.push(`${issue_number}:${labels.join(',')}`);
        },
        removeLabel: async ({ issue_number, name }) => {
          removed.push(`${issue_number}:${name}`);
        },
      },
    },
    paginate: async () => [
      {
        event: 'unlabeled',
        label: { name: 'user-impact: bug' },
        actor: { login: 'committer-user', type: 'User' },
      },
    ],
  };
  const core = makeCore();
  await syncPrTemplateLabels({
    github,
    context: CONTEXT,
    core,
    env: { PR_NUMBERS: '25' },
  });

  assert.deepEqual(removed, [
    '25:needs-author-attestation',
    '25:user-impact: feature',
  ]);
  assert.deepEqual(added, ['25:user-impact: config']);
});
