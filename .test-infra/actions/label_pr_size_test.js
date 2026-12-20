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
const labelPrSize = require('./label_pr_size.js');

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };

function makeCore() {
  const warnings = [];
  return {
    warnings,
    info: () => {},
    warning: (msg) => warnings.push(msg),
  };
}

function makeGithub(pull, { removeErr } = {}) {
  const added = [];
  const removed = [];
  return {
    added,
    removed,
    rest: {
      pulls: {
        get: async () => ({ data: pull }),
      },
      issues: {
        addLabels: async ({ labels }) => {
          added.push(...labels);
        },
        removeLabel: async ({ name }) => {
          if (removeErr) {
            throw removeErr;
          }
          removed.push(name);
        },
      },
    },
  };
}

test('sizeLabelForLines matches apache/beam label thresholds', () => {
  const cases = [
    [0, 'size/xs'],
    [9, 'size/xs'],
    [10, 'size/s'],
    [49, 'size/s'],
    [50, 'size/m'],
    [249, 'size/m'],
    [250, 'size/l'],
    [999, 'size/l'],
    [1000, 'size/xl'],
    [5000, 'size/xl'],
  ];
  for (const [lines, expected] of cases) {
    assert.equal(labelPrSize.sizeLabelForLines(lines), expected, `lines=${lines}`);
  }
});

test('adds matching label using additions + deletions and leaves unrelated labels', async () => {
  const github = makeGithub({
    state: 'open',
    additions: 30,
    deletions: 25,
    labels: [{ name: 'java' }],
  });
  const result = await labelPrSize({ github, context: CONTEXT, core: makeCore(), prNumber: 42 });
  assert.equal(result, 'size/m');
  assert.deepEqual(github.added, ['size/m']);
  assert.deepEqual(github.removed, []);
});

test('replaces stale size labels and ignores 404 on removal', async () => {
  const github = makeGithub({
    state: 'open',
    additions: 5,
    deletions: 0,
    labels: [{ name: 'size/l' }, { name: 'size/xl' }, { name: 'python' }],
  });
  const result = await labelPrSize({ github, context: CONTEXT, core: makeCore(), prNumber: '42' });
  assert.equal(result, 'size/xs');
  assert.deepEqual(github.removed, ['size/l', 'size/xl']);
  assert.deepEqual(github.added, ['size/xs']);

  const github404 = makeGithub(
    { state: 'open', additions: 5, deletions: 0, labels: [{ name: 'size/l' }] },
    { removeErr: Object.assign(new Error('Not Found'), { status: 404 }) }
  );
  await labelPrSize({ github: github404, context: CONTEXT, core: makeCore(), prNumber: 42 });
  assert.deepEqual(github404.added, ['size/xs']);
});

test('is a no-op when target label is already present', async () => {
  const github = makeGithub({
    state: 'open',
    additions: 100,
    deletions: 20,
    labels: [{ name: 'size/m' }],
  });
  await labelPrSize({ github, context: CONTEXT, core: makeCore(), prNumber: 42 });
  assert.deepEqual(github.added, []);
  assert.deepEqual(github.removed, []);
});

test('skips closed PRs and invalid PR numbers', async () => {
  const github = makeGithub({ state: 'closed', additions: 500, deletions: 0, labels: [] });
  assert.equal(await labelPrSize({ github, context: CONTEXT, core: makeCore(), prNumber: 42 }), null);
  assert.deepEqual(github.added, []);

  const core = makeCore();
  assert.equal(await labelPrSize({ github, context: CONTEXT, core, prNumber: 'abc' }), null);
  assert.equal(core.warnings.length, 1);
});
