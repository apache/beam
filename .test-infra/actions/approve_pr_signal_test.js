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
const approvePrSignal = require('./approve_pr_signal.js');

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

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };
const NOW_MS = Date.parse('2026-12-09T18:00:00Z');
const SHA_1 = '1111111111111111111111111111111111111111';
const SHA_2 = '2222222222222222222222222222222222222222';
const MERGE_BASE_SHA = '3333333333333333333333333333333333333333';
const BLOB_SHA_MASTER = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
const BLOB_SHA_OLD_MASTER = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
const BLOB_SHA_TAMPERED = 'cccccccccccccccccccccccccccccccccccccccc';
const TREE_SHA_WORKFLOWS = 'dddddddddddddddddddddddddddddddddddddddd';
const TRUSTED_CONTENT = 'name: PR Signal\non:\n  pull_request:\npermissions: {}\n';
const OLD_MASTER_CONTENT =
  'name: PR Signal\non:\n  pull_request:\n# older master revision\npermissions: {}\n';
const TAMPERED_CONTENT = 'name: PR Signal\nruns-on: [self-hosted]\n';

function fileResp(content, blobSha) {
  return {
    data: {
      type: 'file',
      sha: blobSha,
      content: Buffer.from(content, 'utf8').toString('base64'),
      encoding: 'base64',
    },
  };
}

function githubDirResp(workflowsEntry = { name: 'workflows', type: 'dir', sha: TREE_SHA_WORKFLOWS }) {
  const entries = [{ name: 'ACTIONS.md', type: 'file', sha: BLOB_SHA_MASTER }];
  if (workflowsEntry) {
    entries.push(workflowsEntry);
  }
  return { data: entries };
}

function notFoundError() {
  const err = new Error('Not Found');
  err.status = 404;
  return err;
}

function withTempTrustedWorkflow(fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pr-signal-test-'));
  const filePath = path.join(dir, 'pr_signal.yml');
  fs.writeFileSync(filePath, TRUSTED_CONTENT, 'utf8');
  return Promise.resolve()
    .then(() => fn(filePath))
    .finally(() => fs.rmSync(dir, { recursive: true, force: true }));
}

function makeApproveGithub({
  runs,
  pulls,
  compareImpl,
  getContentImpl,
  approvedIds,
  onPaginate,
}) {
  return {
    rest: {
      actions: {
        listWorkflowRuns: 'listWorkflowRuns',
        approveWorkflowRun: async ({ run_id }) => {
          approvedIds.push(run_id);
        },
      },
      pulls: {
        list: 'pulls.list',
      },
      repos: {
        compareCommitsWithBasehead:
          compareImpl ||
          (async () => ({
            data: { merge_base_commit: { sha: MERGE_BASE_SHA } },
          })),
        getContent: getContentImpl,
      },
    },
    paginate: async (endpoint, params) => {
      if (onPaginate) {
        onPaginate(endpoint, params);
      }
      if (endpoint === 'listWorkflowRuns') {
        return runs;
      }
      if (endpoint === 'pulls.list') {
        return pulls;
      }
      return [];
    },
  };
}

test('approvePrSignal: fetches open PRs once, bounds created window, and caches SHA verification across duplicate runs', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const approvedIds = [];
    const paginateCalls = [];
    let compareCalls = 0;
    const fetchedRefs = [];
    const github = makeApproveGithub({
      approvedIds,
      pulls: [{ number: 41893, base: { ref: 'master' }, head: { sha: SHA_1 } }],
      runs: [
        {
          id: 9001,
          path: '.github/workflows/pr_signal.yml',
          event: 'pull_request',
          status: 'completed',
          conclusion: 'action_required',
          head_sha: SHA_1,
          head_repository: { full_name: 'contributor/beam' },
        },
        {
          id: 9002,
          path: '.github/workflows/pr_signal.yml',
          event: 'pull_request',
          status: 'completed',
          conclusion: 'action_required',
          head_sha: SHA_1,
          head_repository: { full_name: 'contributor/beam' },
        },
        {
          id: 9003,
          path: '.github/workflows/pr_signal.yml',
          event: 'pull_request',
          status: 'completed',
          conclusion: 'action_required',
          head_sha: SHA_2, // superseded commit, no matching open PR
          head_repository: { full_name: 'contributor/beam' },
        },
      ],
      onPaginate: (endpoint, params) => {
        paginateCalls.push({ endpoint, params });
      },
      compareImpl: async () => {
        compareCalls += 1;
        return { data: { merge_base_commit: { sha: MERGE_BASE_SHA } } };
      },
      getContentImpl: async ({ owner, repo, ref }) => {
        assert.equal(owner, 'apache');
        assert.equal(repo, 'beam');
        fetchedRefs.push(ref);
        return fileResp(TRUSTED_CONTENT, BLOB_SHA_MASTER);
      },
    });

    const core = makeCore();
    const res = await approvePrSignal({
      github,
      context: CONTEXT,
      core,
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });

    assert.deepEqual(approvedIds, [9001, 9002]);
    assert.deepEqual(res, { approved: [9001, 9002], skipped: [9003] });
    assert.equal(paginateCalls.length, 2);
    assert.equal(paginateCalls[0].endpoint, 'listWorkflowRuns');
    assert.equal(paginateCalls[0].params.created, '>=2026-12-02T18:00:00Z');
    assert.equal(paginateCalls[1].endpoint, 'pulls.list');
    assert.equal(compareCalls, 1);
    assert.deepEqual(fetchedRefs, [SHA_1]);
  });
});

test('approvePrSignal: skips pulls.list when there are no pending PR Signal runs', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const paginateCalls = [];
    const github = makeApproveGithub({
      approvedIds: [],
      pulls: [],
      runs: [],
      onPaginate: (endpoint) => paginateCalls.push(endpoint),
      getContentImpl: async () => fileResp(TRUSTED_CONTENT, BLOB_SHA_MASTER),
    });

    const res = await approvePrSignal({
      github,
      context: CONTEXT,
      core: makeCore(),
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });

    assert.deepEqual(res, { approved: [], skipped: [] });
    assert.deepEqual(paginateCalls, ['listWorkflowRuns']);
  });
});

test('approvePrSignal: approves older unmodified fork (matching merge base or predating pr_signal.yml with real parent dirs)', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const approvedIds = [];
    const baseRun = {
      id: 9010,
      path: '.github/workflows/pr_signal.yml',
      event: 'pull_request',
      conclusion: 'action_required',
      head_sha: SHA_1,
      head_repository: { full_name: 'forkuser/beam' },
    };
    const pulls = [{ number: 41900, base: { ref: 'master' }, head: { sha: SHA_1 } }];

    // Case 1: older master revision unmodified at head_sha -> approved
    const gh1 = makeApproveGithub({
      approvedIds,
      pulls,
      runs: [baseRun],
      getContentImpl: async ({ ref }) => {
        if (ref === SHA_1 || ref === MERGE_BASE_SHA) {
          return fileResp(OLD_MASTER_CONTENT, BLOB_SHA_OLD_MASTER);
        }
        throw notFoundError();
      },
    });
    const res1 = await approvePrSignal({
      github: gh1,
      context: CONTEXT,
      core: makeCore(),
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });
    assert.deepEqual(res1, { approved: [9010], skipped: [] });

    // Case 2: fork predating pr_signal.yml (404 at both head_sha and merge_base,
    // with real .github and .github/workflows directories at both) -> approved
    const core2 = makeCore();
    const gh2 = makeApproveGithub({
      approvedIds,
      pulls,
      runs: [{ ...baseRun, id: 9011 }],
      getContentImpl: async ({ path: contentPath, ref }) => {
        if (contentPath === '.github' && (ref === SHA_1 || ref === MERGE_BASE_SHA)) {
          return githubDirResp();
        }
        throw notFoundError();
      },
    });
    const res2 = await approvePrSignal({
      github: gh2,
      context: CONTEXT,
      core: core2,
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });
    assert.deepEqual(res2, { approved: [9011], skipped: [] });
    assert.equal(core2.warnings.length, 0);
    assert.deepEqual(approvedIds, [9010, 9011]);
  });
});

test('approvePrSignal: rejects pre-pr_signal.yml 404 when .github or .github/workflows is symlinked, non-dir, missing, or errors', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const baseRun = {
      id: 9015,
      path: '.github/workflows/pr_signal.yml',
      event: 'pull_request',
      conclusion: 'action_required',
      head_sha: SHA_1,
      head_repository: { full_name: 'attacker/beam' },
    };
    const pulls = [{ number: 501, base: { ref: 'master' }, head: { sha: SHA_1 } }];

    const scenarios = [
      // .github replaced with symlink at head_sha
      {
        expectedWarning: /\.github at .* is not a directory \(type=symlink\)/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            return { data: { type: 'symlink', sha: TREE_SHA_WORKFLOWS, target: 'evil' } };
          }
          if (contentPath === '.github' && ref === MERGE_BASE_SHA) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
      // .github/workflows replaced with symlink at head_sha
      {
        expectedWarning: /\.github\/workflows at .* is not a real directory \(type=symlink/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            return githubDirResp({ name: 'workflows', type: 'symlink', sha: TREE_SHA_WORKFLOWS });
          }
          if (contentPath === '.github' && ref === MERGE_BASE_SHA) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
      // .github/workflows replaced with submodule at head_sha
      {
        expectedWarning: /\.github\/workflows at .* is not a real directory \(type=submodule/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            return githubDirResp({ name: 'workflows', type: 'submodule', sha: TREE_SHA_WORKFLOWS });
          }
          if (contentPath === '.github' && ref === MERGE_BASE_SHA) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
      // .github/workflows directory with invalid/missing sha at head_sha
      {
        expectedWarning: /\.github\/workflows at .* is not a real directory \(type=dir, sha=not-a-sha\)/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            return githubDirResp({ name: 'workflows', type: 'dir', sha: 'not-a-sha' });
          }
          if (contentPath === '.github' && ref === MERGE_BASE_SHA) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
      // .github/workflows missing at head_sha
      {
        expectedWarning: /\.github\/workflows at .* is not a real directory \(type=missing, sha=missing\)/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            return githubDirResp(null);
          }
          if (contentPath === '.github' && ref === MERGE_BASE_SHA) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
      // .github itself missing (404) at head_sha (e.g., deleted or invalid ref)
      {
        expectedWarning: /failed to inspect \.github at /,
        getContentImpl: async () => {
          throw notFoundError();
        },
      },
      // .github missing at merge_base
      {
        expectedWarning: new RegExp(`failed to inspect \\.github at ${MERGE_BASE_SHA}`),
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
      // Non-404 API error when checking merge_base for pr_signal.yml
      {
        expectedWarning: /Server Error/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && (ref === SHA_1 || ref === MERGE_BASE_SHA)) {
            return githubDirResp();
          }
          if (ref === SHA_1) {
            throw notFoundError();
          }
          const err = new Error('Server Error');
          err.status = 500;
          throw err;
        },
      },
      // Non-404 API error when inspecting .github at head_sha
      {
        expectedWarning: /Gateway Timeout/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && ref === SHA_1) {
            const err = new Error('Gateway Timeout');
            err.status = 504;
            throw err;
          }
          if (contentPath === '.github' && ref === MERGE_BASE_SHA) {
            return githubDirResp();
          }
          throw notFoundError();
        },
      },
    ];

    for (const { expectedWarning, getContentImpl } of scenarios) {
      const approvedIds = [];
      const core = makeCore();
      const res = await approvePrSignal({
        github: makeApproveGithub({
          approvedIds,
          pulls,
          runs: [baseRun],
          getContentImpl,
        }),
        context: CONTEXT,
        core,
        trustedWorkflowPath,
        nowMs: NOW_MS,
      });
      assert.deepEqual(approvedIds, []);
      assert.deepEqual(res, { approved: [], skipped: [9015] });
      assert.equal(core.warnings.length, 1);
      assert.match(core.warnings[0], expectedWarning);
    }
  });
});

test('approvePrSignal: rejects modified, added, deleted, or symlinked pr_signal.yml at run.head_sha', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const baseRun = {
      id: 9020,
      path: '.github/workflows/pr_signal.yml',
      event: 'pull_request',
      conclusion: 'action_required',
      head_sha: SHA_1,
      head_repository: { full_name: 'attacker/beam' },
    };
    const pulls = [{ number: 500, base: { ref: 'master' }, head: { sha: SHA_1 } }];

    const scenarios = [
      // Modified relative to merge base
      {
        expectedWarning: /modifies \.github\/workflows\/pr_signal\.yml/,
        getContentImpl: async ({ ref }) =>
          ref === SHA_1
            ? fileResp(TAMPERED_CONTENT, BLOB_SHA_TAMPERED)
            : fileResp(OLD_MASTER_CONTENT, BLOB_SHA_OLD_MASTER),
      },
      // Added in fork where merge base did not have pr_signal.yml
      {
        expectedWarning: /unable to verify \.github\/workflows\/pr_signal\.yml at merge base/,
        getContentImpl: async ({ ref }) => {
          if (ref === SHA_1) return fileResp(TAMPERED_CONTENT, BLOB_SHA_TAMPERED);
          throw notFoundError();
        },
      },
      // Deleted in fork where merge base had pr_signal.yml (parent dirs intact)
      {
        expectedWarning: /deletes \.github\/workflows\/pr_signal\.yml/,
        getContentImpl: async ({ path: contentPath, ref }) => {
          if (contentPath === '.github' && (ref === SHA_1 || ref === MERGE_BASE_SHA)) {
            return githubDirResp();
          }
          if (ref === SHA_1) throw notFoundError();
          return fileResp(OLD_MASTER_CONTENT, BLOB_SHA_OLD_MASTER);
        },
      },
      // Replaced with a symlink
      {
        expectedWarning: /unexpected getContent response \(type=symlink\)/,
        getContentImpl: async () => ({
          data: {
            type: 'symlink',
            sha: BLOB_SHA_MASTER,
            content: Buffer.from(TRUSTED_CONTENT, 'utf8').toString('base64'),
            encoding: 'base64',
          },
        }),
      },
    ];

    for (const { expectedWarning, getContentImpl } of scenarios) {
      const approvedIds = [];
      const core = makeCore();
      const res = await approvePrSignal({
        github: makeApproveGithub({
          approvedIds,
          pulls,
          runs: [baseRun],
          getContentImpl,
        }),
        context: CONTEXT,
        core,
        trustedWorkflowPath,
        nowMs: NOW_MS,
      });
      assert.deepEqual(approvedIds, []);
      assert.deepEqual(res, { approved: [], skipped: [9020] });
      assert.equal(core.warnings.length, 1);
      assert.match(core.warnings[0], expectedWarning);
    }
  });
});

test('approvePrSignal: fails closed on compareCommitsWithBasehead or non-404 getContent errors', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const run = {
      id: 9030,
      path: '.github/workflows/pr_signal.yml',
      event: 'pull_request',
      conclusion: 'action_required',
      head_sha: SHA_1,
      head_repository: { full_name: 'forkuser/beam' },
    };
    const pulls = [{ number: 600, base: { ref: 'master' }, head: { sha: SHA_1 } }];

    // compareCommitsWithBasehead fails (e.g., unrelated history or 404)
    const core1 = makeCore();
    const res1 = await approvePrSignal({
      github: makeApproveGithub({
        approvedIds: [],
        pulls,
        runs: [run],
        compareImpl: async () => {
          throw new Error('No common ancestor');
        },
        getContentImpl: async () => fileResp(TRUSTED_CONTENT, BLOB_SHA_MASTER),
      }),
      context: CONTEXT,
      core: core1,
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });
    assert.deepEqual(res1, { approved: [], skipped: [9030] });
    assert.equal(core1.warnings.length, 1);

    // Non-404 getContent error on head_sha
    const core2 = makeCore();
    const res2 = await approvePrSignal({
      github: makeApproveGithub({
        approvedIds: [],
        pulls,
        runs: [run],
        getContentImpl: async () => {
          const err = new Error('Server Error');
          err.status = 500;
          throw err;
        },
      }),
      context: CONTEXT,
      core: core2,
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });
    assert.deepEqual(res2, { approved: [], skipped: [9030] });
    assert.equal(core2.warnings.length, 1);

    // Non-404 getContent error on merge base
    const core3 = makeCore();
    const res3 = await approvePrSignal({
      github: makeApproveGithub({
        approvedIds: [],
        pulls,
        runs: [run],
        getContentImpl: async ({ ref }) => {
          if (ref === SHA_1) {
            return fileResp(OLD_MASTER_CONTENT, BLOB_SHA_OLD_MASTER);
          }
          const err = new Error('Gateway Timeout');
          err.status = 504;
          throw err;
        },
      }),
      context: CONTEXT,
      core: core3,
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });
    assert.deepEqual(res3, { approved: [], skipped: [9030] });
    assert.equal(core3.warnings.length, 1);
  });
});

test('approvePrSignal: skips non-pr_signal workflows, closed/superseded PRs, same-repo runs, and non-master base PRs', async () => {
  await withTempTrustedWorkflow(async (trustedWorkflowPath) => {
    const approvedIds = [];
    const github = makeApproveGithub({
      approvedIds,
      pulls: [
        {
          number: 700,
          base: { ref: 'release-2.70.0' },
          head: { sha: SHA_1 },
        },
      ],
      runs: [
        {
          id: 9040,
          path: '.github/workflows/beam_PreCommit_Java.yml',
          event: 'pull_request',
          conclusion: 'action_required',
          head_sha: SHA_1,
        },
        {
          id: 9041,
          path: '.github/workflows/pr_signal.yml',
          event: 'pull_request',
          conclusion: 'action_required',
          head_sha: SHA_2,
          head_repository: { full_name: 'forkuser/beam' },
        },
        {
          id: 9042,
          path: '.github/workflows/pr_signal.yml',
          event: 'pull_request',
          conclusion: 'action_required',
          head_sha: SHA_1,
          head_repository: { full_name: 'apache/beam' },
        },
        {
          id: 9043,
          path: '.github/workflows/pr_signal.yml',
          event: 'pull_request',
          conclusion: 'action_required',
          head_sha: SHA_1,
          head_repository: { full_name: 'forkuser/beam' },
        },
      ],
      getContentImpl: async () => fileResp(TRUSTED_CONTENT, BLOB_SHA_MASTER),
    });

    const core = makeCore();
    const res = await approvePrSignal({
      github,
      context: CONTEXT,
      core,
      trustedWorkflowPath,
      nowMs: NOW_MS,
    });

    assert.deepEqual(approvedIds, []);
    assert.deepEqual(res, { approved: [], skipped: [9041, 9042, 9043] });
    assert.equal(core.warnings.length, 1);
  });
});
