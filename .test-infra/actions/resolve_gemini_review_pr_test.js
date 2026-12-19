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
const resolveGeminiReviewPr = require('./resolve_gemini_review_pr.js');

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };

function makeCore() {
  const outputs = {};
  const failed = [];
  return {
    outputs,
    failed,
    info: () => {},
    warning: () => {},
    setFailed: (msg) => failed.push(msg),
    setOutput: (k, v) => {
      outputs[k] = v;
    },
  };
}

test('resolveGeminiReviewPr: issue_comment and workflow_dispatch enable review directly', async () => {
  const core1 = makeCore();
  const res1 = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core: core1,
    env: { EVENT_NAME: 'issue_comment', ISSUE_NUMBER: '41860' },
  });
  assert.deepEqual(res1, { prNumber: '41860', shouldReview: true });
  assert.deepEqual(core1.outputs, { pr_number: '41860', should_review: 'true' });

  const core2 = makeCore();
  const res2 = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core: core2,
    env: { EVENT_NAME: 'workflow_dispatch', INPUT_PR: '41893' },
  });
  assert.deepEqual(res2, { prNumber: '41893', shouldReview: true });
  assert.deepEqual(core2.outputs, { pr_number: '41893', should_review: 'true' });
});

test('resolveGeminiReviewPr: workflow_run skips unsupported actions and draft PRs without API calls', async () => {
  for (const action of ['review_requested', 'converted_to_draft']) {
    const core = makeCore();
    const res = await resolveGeminiReviewPr({
      github: {},
      context: CONTEXT,
      core,
      env: {
        EVENT_NAME: 'workflow_run',
        PR_SIGNAL_PR_NUMBER: '101',
        PR_SIGNAL_ACTION: action,
        PR_SIGNAL_DRAFT: 'false',
      },
    });
    assert.deepEqual(res, { prNumber: '101', shouldReview: false });
    assert.deepEqual(core.outputs, { pr_number: '101', should_review: 'false' });
  }

  for (const action of ['opened', 'synchronize']) {
    const core = makeCore();
    const res = await resolveGeminiReviewPr({
      github: {},
      context: CONTEXT,
      core,
      env: {
        EVENT_NAME: 'workflow_run',
        PR_SIGNAL_PR_NUMBER: '102',
        PR_SIGNAL_ACTION: action,
        PR_SIGNAL_DRAFT: 'true',
      },
    });
    assert.deepEqual(res, { prNumber: '102', shouldReview: false });
    assert.deepEqual(core.outputs, { pr_number: '102', should_review: 'false' });
  }
});

test('resolveGeminiReviewPr: workflow_run enables opened and reopened non-draft PRs', async () => {
  for (const action of ['opened', 'reopened']) {
    const core = makeCore();
    const res = await resolveGeminiReviewPr({
      github: {},
      context: CONTEXT,
      core,
      env: {
        EVENT_NAME: 'workflow_run',
        PR_SIGNAL_PR_NUMBER: '103',
        PR_SIGNAL_ACTION: action,
        PR_SIGNAL_DRAFT: 'false',
      },
    });
    assert.deepEqual(res, { prNumber: '103', shouldReview: true });
    assert.deepEqual(core.outputs, { pr_number: '103', should_review: 'true' });
  }
});

test('resolveGeminiReviewPr: workflow_run enables synchronize on non-draft PRs when head.sha is not yet reviewed by Gemini', async () => {
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: { head: { sha: 'sha-commit-2' } },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [
      {
        user: { login: 'github-actions[bot]' },
        commit_id: 'sha-commit-1',
        body: 'Review summary — re-run with `/gemini review`',
      },
      {
        user: { login: 'human-reviewer' },
        commit_id: 'sha-commit-2',
        body: 'Looks good, try `/gemini review`',
      },
    ],
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '109',
      PR_SIGNAL_ACTION: 'synchronize',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '109', shouldReview: true });
  assert.deepEqual(core.outputs, { pr_number: '109', should_review: 'true' });
});

test('resolveGeminiReviewPr: workflow_run skips synchronize when Gemini already reviewed current head.sha', async () => {
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: { head: { sha: 'sha-commit-2' } },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [
      {
        user: { login: 'github-actions[bot]' },
        commit_id: 'sha-commit-2',
        body: 'Review summary — re-run with `/gemini review`',
      },
    ],
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '110',
      PR_SIGNAL_ACTION: 'synchronize',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '110', shouldReview: false });
  assert.deepEqual(core.outputs, { pr_number: '110', should_review: 'false' });
});

test('resolveGeminiReviewPr: workflow_run skips ready_for_review only when ready-for-human and a Gemini review for head.sha exist', async () => {
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            head: { sha: 'sha-current' },
            labels: [{ name: 'python' }, { name: 'ready-for-human' }],
          },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [
      {
        user: { login: 'github-actions[bot]' },
        commit_id: 'sha-current',
        body: 'Review summary — re-run with `/gemini review`',
      },
    ],
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '104',
      PR_SIGNAL_ACTION: 'ready_for_review',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '104', shouldReview: false });
  assert.deepEqual(core.outputs, { pr_number: '104', should_review: 'false' });
});

test('resolveGeminiReviewPr: workflow_run re-reviews ready_for_review if new commits were pushed after draft review', async () => {
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: {
            head: { sha: 'sha-new-unreviewed' },
            labels: [{ name: 'python' }, { name: 'ready-for-human' }],
          },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [
      {
        user: { login: 'github-actions[bot]' },
        commit_id: 'sha-old-draft',
        body: 'Review summary — re-run with `/gemini review`',
      },
    ],
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '108',
      PR_SIGNAL_ACTION: 'ready_for_review',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '108', shouldReview: true });
  assert.deepEqual(core.outputs, { pr_number: '108', should_review: 'true' });
});

test('resolveGeminiReviewPr: workflow_run still reviews ready_for_review if ready-for-human was applied externally without a Gemini review', async () => {
  const github = {
    rest: {
      pulls: {
        get: async () => ({
          data: { labels: [{ name: 'ready-for-human' }] },
        }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [],
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '106',
      PR_SIGNAL_ACTION: 'ready_for_review',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '106', shouldReview: true });
  assert.deepEqual(core.outputs, { pr_number: '106', should_review: 'true' });
});

test('resolveGeminiReviewPr: workflow_run re-reviews ready_for_review if prior draft review did not earn ready-for-human', async () => {
  let paginateCalled = false;
  const github = {
    rest: {
      pulls: {
        get: async () => ({ data: { labels: [{ name: 'python' }] } }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => {
      paginateCalled = true;
      return [
        {
          user: { login: 'github-actions[bot]' },
          body: 'Found blocking issues — re-run `/gemini review`',
        },
      ];
    },
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '107',
      PR_SIGNAL_ACTION: 'ready_for_review',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '107', shouldReview: true });
  assert.deepEqual(core.outputs, { pr_number: '107', should_review: 'true' });
  assert.equal(paginateCalled, false);
});

test('resolveGeminiReviewPr: workflow_run reviews ready_for_review if not reviewed in draft', async () => {
  const github = {
    rest: {
      pulls: {
        get: async () => ({ data: { labels: [{ name: 'python' }] } }),
        listReviews: 'listReviews',
      },
    },
    paginate: async () => [],
  };

  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: '105',
      PR_SIGNAL_ACTION: 'ready_for_review',
      PR_SIGNAL_DRAFT: 'false',
    },
  });
  assert.deepEqual(res, { prNumber: '105', shouldReview: true });
  assert.deepEqual(core.outputs, { pr_number: '105', should_review: 'true' });
});

test('resolveGeminiReviewPr: handles invalid inputs and unsupported events', async () => {
  const core1 = makeCore();
  const res1 = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core: core1,
    env: { EVENT_NAME: 'issue_comment', ISSUE_NUMBER: 'abc' },
  });
  assert.deepEqual(res1, { prNumber: '', shouldReview: false });
  assert.equal(core1.failed.length, 1);

  const core2 = makeCore();
  const res2 = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core: core2,
    env: { EVENT_NAME: 'workflow_dispatch', INPUT_PR: '' },
  });
  assert.deepEqual(res2, { prNumber: '', shouldReview: false });
  assert.equal(core2.failed.length, 1);

  const core3 = makeCore();
  const res3 = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core: core3,
    env: {
      EVENT_NAME: 'workflow_run',
      PR_SIGNAL_PR_NUMBER: 'not-a-number',
      PR_SIGNAL_ACTION: 'opened',
    },
  });
  assert.deepEqual(res3, { prNumber: '', shouldReview: false });
  assert.deepEqual(core3.outputs, { pr_number: '', should_review: 'false' });

  for (const badNum of ['0', '99999999999999999999']) {
    const c = makeCore();
    const r = await resolveGeminiReviewPr({
      github: {},
      context: CONTEXT,
      core: c,
      env: {
        EVENT_NAME: 'workflow_run',
        PR_SIGNAL_PR_NUMBER: badNum,
        PR_SIGNAL_ACTION: 'opened',
      },
    });
    assert.deepEqual(r, { prNumber: '', shouldReview: false });
    assert.deepEqual(c.outputs, { pr_number: '', should_review: 'false' });
  }

  const core4 = makeCore();
  const res4 = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core: core4,
    env: { EVENT_NAME: 'schedule' },
  });
  assert.deepEqual(res4, { prNumber: '', shouldReview: false });
  assert.deepEqual(core4.outputs, { pr_number: '', should_review: 'false' });
});
