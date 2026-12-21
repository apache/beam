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
const approveTrustedRuns = require('./approve_trusted_contributor_runs.js');

const { parseTrustedContributors } = approveTrustedRuns;

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };
const NOW_MS = Date.parse('2026-12-21T18:00:00Z');
const HEAD_SHA = '1111111111111111111111111111111111111111';
const MERGE_BASE_SHA = '2222222222222222222222222222222222222222';
const BASE_SHA = '3333333333333333333333333333333333333333';

const GH_TREE = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
const GH_TREE_MOD = 'abababababababababababababababababababab';
const TI_TREE = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
const TI_TREE_MOD = 'bcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbcbc';
const WF_TREE = 'cccccccccccccccccccccccccccccccccccccccc';
const WF_TREE_MOD = 'cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd';
const ACT_TREE = 'dddddddddddddddddddddddddddddddddddddddd';
const TI_ACT_TREE = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee';
const ASF_BLOB = 'ffffffffffffffffffffffffffffffffffffffff';
const REV_BLOB = '9999999999999999999999999999999999999999';

function makeCore() {
  const infos = [];
  const warnings = [];
  return {
    infos,
    warnings,
    info: (m) => infos.push(m),
    warning: (m) => warnings.push(m),
  };
}

function withReviewersFile(content, fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'trusted-ci-test-'));
  const filePath = path.join(dir, 'REVIEWERS.yml');
  fs.writeFileSync(filePath, content, 'utf8');
  return Promise.resolve()
    .then(() => fn(filePath))
    .finally(() => fs.rmSync(dir, { recursive: true, force: true }));
}

function makeTrees(overrides = {}) {
  return {
    [HEAD_SHA]: [
      { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE },
      { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
      { path: '.asf.yaml', type: 'blob', mode: '100644', sha: ASF_BLOB },
    ],
    [MERGE_BASE_SHA]: [
      { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE },
      { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
      { path: '.asf.yaml', type: 'blob', mode: '100644', sha: ASF_BLOB },
    ],
    [BASE_SHA]: [
      { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE },
      { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
      { path: '.asf.yaml', type: 'blob', mode: '100644', sha: ASF_BLOB },
    ],
    [GH_TREE]: [
      { path: 'workflows', type: 'tree', mode: '040000', sha: WF_TREE },
      { path: 'actions', type: 'tree', mode: '040000', sha: ACT_TREE },
      { path: 'REVIEWERS.yml', type: 'blob', mode: '100644', sha: REV_BLOB },
    ],
    [TI_TREE]: [
      { path: 'actions', type: 'tree', mode: '040000', sha: TI_ACT_TREE },
    ],
    ...overrides,
  };
}

function makePr(overrides = {}) {
  return {
    number: 100,
    draft: false,
    user: { login: 'Alice', type: 'User' },
    base: { ref: 'master' },
    head: {
      sha: HEAD_SHA,
      ref: 'fix-bug',
      repo: {
        full_name: 'Alice/beam-fork',
        owner: { login: 'Alice', type: 'User' },
      },
    },
    ...overrides,
  };
}

function makeRun(overrides = {}) {
  return {
    id: 5001,
    path: '.github/workflows/beam_PreCommit_Python.yml',
    event: 'pull_request',
    status: 'completed',
    conclusion: 'action_required',
    head_sha: HEAD_SHA,
    head_branch: 'fix-bug',
    head_repository: { full_name: 'Alice/beam-fork' },
    actor: { login: 'Alice', type: 'User' },
    triggering_actor: { login: 'Alice', type: 'User' },
    ...overrides,
  };
}

function makeGithub({
  pulls = [],
  runs = [],
  trees = makeTrees(),
  truncatedTree = null,
  compareImpl,
  approveImpl,
  approvedIds = [],
  counters = {},
}) {
  return {
    rest: {
      pulls: { list: 'pulls.list' },
      actions: {
        listWorkflowRunsForRepo: 'listWorkflowRunsForRepo',
        approveWorkflowRun:
          approveImpl ||
          (async ({ run_id }) => {
            approvedIds.push(run_id);
          }),
      },
      repos: {
        compareCommitsWithBasehead:
          compareImpl ||
          (async () => {
            counters.compare = (counters.compare || 0) + 1;
            return {
              data: {
                merge_base_commit: { sha: MERGE_BASE_SHA },
                base_commit: { sha: BASE_SHA },
              },
            };
          }),
      },
      git: {
        getTree: async ({ tree_sha }) => {
          counters.getTree = (counters.getTree || 0) + 1;
          if (!trees[tree_sha]) {
            const err = new Error(`Not Found: ${tree_sha}`);
            err.status = 404;
            throw err;
          }
          return {
            data: {
              truncated: tree_sha === truncatedTree,
              tree: trees[tree_sha],
            },
          };
        },
      },
    },
    paginate: async (endpoint, params) => {
      counters[endpoint] = (counters[endpoint] || 0) + 1;
      if (endpoint === 'pulls.list') {
        return pulls;
      }
      if (endpoint === 'listWorkflowRunsForRepo') {
        counters.lastRunParams = params;
        return runs;
      }
      return [];
    },
  };
}

test('parseTrustedContributors parses empty, block lists, comments, and real REVIEWERS.yml', () => {
  assert.deepEqual([...parseTrustedContributors('labels: []\n')], []);
  assert.deepEqual(
    [...parseTrustedContributors('trustedContributors: [] # none\n')],
    []
  );
  assert.deepEqual(
    [
      ...parseTrustedContributors(
        [
          'fallbackReviewers:',
          '  - NotThisOne',
          'trustedContributors:',
          '  - Alice-Dev # comment',
          "  - 'Bob'",
          '  - "carol"',
          'otherKey:',
          '  - Dave',
        ].join('\n')
      ),
    ],
    ['alice-dev', 'bob', 'carol']
  );

  const realText = fs.readFileSync(
    path.resolve(__dirname, '../../.github/REVIEWERS.yml'),
    'utf8'
  );
  const realLogins = parseTrustedContributors(realText);
  assert.ok(realLogins.size > 0);
});

test('parseTrustedContributors fails closed on malformed or unsafe entries', () => {
  for (const bad of [
    'trustedContributors: *fallbackReviewers\n',
    'trustedContributors:\n  - dependabot[bot]\n',
    'trustedContributors:\n  - bad--name\n',
    'trustedContributors:\n  - *\n',
    'trustedContributors:\n  nested: value\n',
    'trustedContributors: []\ntrustedContributors:\n  - alice\n',
  ]) {
    assert.throws(() => parseTrustedContributors(bad));
  }
});

test('returns immediately with zero API calls when allowlist is empty', async () => {
  await withReviewersFile('trustedContributors: []\n', async (reviewersPath) => {
    const counters = {};
    const res = await approveTrustedRuns({
      github: makeGithub({ counters }),
      context: CONTEXT,
      core: makeCore(),
      reviewersPath,
      nowMs: NOW_MS,
    });
    assert.deepEqual(res, { approved: [], skipped: [] });
    assert.deepEqual(counters, {});
  });
});

test('approves safe CI runs for trusted contributor and skips pr_signal.yml', async () => {
  await withReviewersFile(
    'trustedContributors:\n  - alice\n',
    async (reviewersPath) => {
      const approvedIds = [];
      const counters = {};
      const res = await approveTrustedRuns({
        github: makeGithub({
          pulls: [makePr()],
          runs: [
            makeRun({ id: 5001 }),
            makeRun({
              id: 5002,
              path: '.github/workflows/beam_PreCommit_Java.yml',
            }),
            makeRun({ id: 5003, path: '.github/workflows/pr_signal.yml' }),
          ],
          approvedIds,
          counters,
        }),
        context: CONTEXT,
        core: makeCore(),
        reviewersPath,
        nowMs: NOW_MS,
      });
      assert.deepEqual(res, { approved: [5001, 5002], skipped: [] });
      assert.deepEqual(approvedIds, [5001, 5002]);
      assert.equal(counters.lastRunParams.head_sha, HEAD_SHA);
      assert.equal(counters.compare, 1);
    }
  );
});

test('allows PR behind master when protected path matches merge base', async () => {
  await withReviewersFile(
    'trustedContributors:\n  - alice\n',
    async (reviewersPath) => {
      const trees = makeTrees({
        [BASE_SHA]: [
          { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE_MOD },
          { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
          { path: '.asf.yaml', type: 'blob', mode: '100644', sha: ASF_BLOB },
        ],
        [GH_TREE_MOD]: [
          { path: 'workflows', type: 'tree', mode: '040000', sha: WF_TREE_MOD },
          { path: 'actions', type: 'tree', mode: '040000', sha: ACT_TREE },
          { path: 'REVIEWERS.yml', type: 'blob', mode: '100644', sha: REV_BLOB },
        ],
      });
      const res = await approveTrustedRuns({
        github: makeGithub({ pulls: [makePr()], runs: [makeRun()], trees }),
        context: CONTEXT,
        core: makeCore(),
        reviewersPath,
        nowMs: NOW_MS,
      });
      assert.deepEqual(res, { approved: [5001], skipped: [] });
    }
  );
});

test('skips drafts, non-master, untrusted authors/forks/actors, bots, and same-repo PRs', async () => {
  await withReviewersFile(
    'trustedContributors:\n  - alice\n',
    async (reviewersPath) => {
      const counters = {};
      const res = await approveTrustedRuns({
        github: makeGithub({
          pulls: [
            makePr({ number: 1, draft: true }),
            makePr({ number: 2, base: { ref: 'release-2.80' } }),
            makePr({ number: 3, user: { login: 'mallory', type: 'User' } }),
            makePr({ number: 4, user: { login: 'Alice', type: 'Bot' } }),
            makePr({
              number: 5,
              head: {
                sha: HEAD_SHA,
                ref: 'fix',
                repo: {
                  full_name: 'mallory/beam',
                  owner: { login: 'mallory', type: 'User' },
                },
              },
            }),
            makePr({
              number: 6,
              head: {
                sha: HEAD_SHA,
                ref: 'fix',
                repo: {
                  full_name: 'apache/beam',
                  owner: { login: 'apache', type: 'Organization' },
                },
              },
            }),
            makePr({ number: 7 }),
          ],
          runs: [
            makeRun({ id: 6001, actor: { login: 'mallory', type: 'User' } }),
            makeRun({
              id: 6002,
              triggering_actor: { login: 'mallory', type: 'User' },
            }),
            makeRun({ id: 6003, head_branch: 'other-branch' }),
          ],
          counters,
        }),
        context: CONTEXT,
        core: makeCore(),
        reviewersPath,
        nowMs: NOW_MS,
      });
      assert.deepEqual(res, { approved: [], skipped: [6001, 6002] });
      assert.equal(counters.compare, undefined);
    }
  );
});

test('skips runs when any protected path is modified, symlinked, truncated, or compare fails', async () => {
  await withReviewersFile(
    'trustedContributors:\n  - alice\n',
    async (reviewersPath) => {
      const variants = [
        // Modified .github/workflows
        {
          trees: makeTrees({
            [HEAD_SHA]: [
              { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE_MOD },
              { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
              { path: '.asf.yaml', type: 'blob', mode: '100644', sha: ASF_BLOB },
            ],
            [GH_TREE_MOD]: [
              { path: 'workflows', type: 'tree', mode: '040000', sha: WF_TREE_MOD },
              { path: 'actions', type: 'tree', mode: '040000', sha: ACT_TREE },
              { path: 'REVIEWERS.yml', type: 'blob', mode: '100644', sha: REV_BLOB },
            ],
          }),
        },
        // Modified .test-infra/actions
        {
          trees: makeTrees({
            [HEAD_SHA]: [
              { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE },
              { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE_MOD },
              { path: '.asf.yaml', type: 'blob', mode: '100644', sha: ASF_BLOB },
            ],
            [TI_TREE_MOD]: [
              { path: 'actions', type: 'tree', mode: '040000', sha: WF_TREE_MOD },
            ],
          }),
        },
        // Modified .asf.yaml
        {
          trees: makeTrees({
            [HEAD_SHA]: [
              { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE },
              { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
              { path: '.asf.yaml', type: 'blob', mode: '100644', sha: WF_TREE_MOD },
            ],
          }),
        },
        // Symlinked .asf.yaml (same blob SHA, symlink mode 120000)
        {
          trees: makeTrees({
            [HEAD_SHA]: [
              { path: '.github', type: 'tree', mode: '040000', sha: GH_TREE },
              { path: '.test-infra', type: 'tree', mode: '040000', sha: TI_TREE },
              { path: '.asf.yaml', type: 'blob', mode: '120000', sha: ASF_BLOB },
            ],
          }),
        },
        // Truncated tree response
        { truncatedTree: GH_TREE },
        // Compare API error
        {
          compareImpl: async () => {
            throw new Error('No common ancestor');
          },
        },
      ];

      for (const opts of variants) {
        const core = makeCore();
        const res = await approveTrustedRuns({
          github: makeGithub({ pulls: [makePr()], runs: [makeRun()], ...opts }),
          context: CONTEXT,
          core,
          reviewersPath,
          nowMs: NOW_MS,
        });
        assert.deepEqual(res, { approved: [], skipped: [5001] });
        assert.ok(core.warnings.length >= 1);
      }
    }
  );
});

test('continues approving remaining runs when one approveWorkflowRun fails', async () => {
  await withReviewersFile(
    'trustedContributors:\n  - alice\n',
    async (reviewersPath) => {
      const res = await approveTrustedRuns({
        github: makeGithub({
          pulls: [makePr()],
          runs: [makeRun({ id: 7001 }), makeRun({ id: 7002 })],
          approveImpl: async ({ run_id }) => {
            if (run_id === 7001) {
              throw new Error('already approved');
            }
          },
        }),
        context: CONTEXT,
        core: makeCore(),
        reviewersPath,
        nowMs: NOW_MS,
      });
      assert.deepEqual(res, { approved: [7002], skipped: [7001] });
    }
  );
});
