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

test('resolveLabelerPrs: workflow_run resolves PR by head SHA', async () => {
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
    },
  };
  const core = makeCore();
  const result = await resolveLabelerPrs({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_2 },
  });

  assert.deepEqual(result, [11]);
  assert.equal(core.outputs.pr_numbers, '11');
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
