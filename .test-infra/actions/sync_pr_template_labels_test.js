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
const syncPrTemplateLabels = require('./sync_pr_template_labels.js');

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };

function makeCore() {
  const infos = [];
  const warnings = [];
  return {
    infos,
    warnings,
    info: (msg) => infos.push(msg),
    warning: (msg) => warnings.push(msg),
  };
}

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

  await syncPrTemplateLabels({
    github,
    context: CONTEXT,
    core: makeCore(),
    env: { PR_NUMBER: '10' },
  });
  await syncPrTemplateLabels({
    github,
    context: CONTEXT,
    core: makeCore(),
    env: { PR_NUMBER: '11' },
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

  await syncPrTemplateLabels({
    github,
    context: CONTEXT,
    core: makeCore(),
    env: { PR_NUMBER: '25' },
  });

  assert.deepEqual(removed, [
    '25:needs-author-attestation',
    '25:user-impact: feature',
  ]);
  assert.deepEqual(added, ['25:user-impact: config']);
});

test('syncPrTemplateLabels: ignores empty or invalid PR_NUMBER without API calls', async () => {
  let called = false;
  const github = {
    rest: {
      pulls: {
        get: async () => {
          called = true;
          return { data: {} };
        },
      },
    },
  };

  for (const bad of ['', 'abc', '0', '99999999999999999999']) {
    await syncPrTemplateLabels({
      github,
      context: CONTEXT,
      core: makeCore(),
      env: { PR_NUMBER: bad },
    });
  }

  assert.equal(called, false);
});
