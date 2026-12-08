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

function makeCore() {
  const outputs = {};
  const failed = [];
  return {
    outputs,
    failed,
    info: () => {},
    warning: () => {},
    setFailed: (m) => failed.push(m),
    setOutput: (k, v) => {
      outputs[k] = v;
    },
  };
}

const CONTEXT = { repo: { owner: 'apache', repo: 'beam' } };
const SHA_1 = '1111111111111111111111111111111111111111';

test('resolveGeminiReviewPr: issue_comment enables review for issue number', async () => {
  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'issue_comment', ISSUE_NUMBER: '42000' },
  });
  assert.deepEqual(res, { prNumber: '42000', shouldReview: true });
  assert.equal(core.outputs.pr_number, '42000');
  assert.equal(core.outputs.should_review, 'true');
});

test('resolveGeminiReviewPr: workflow_dispatch enables review for input PR', async () => {
  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github: {},
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_dispatch', INPUT_PR: '42001' },
  });
  assert.deepEqual(res, { prNumber: '42001', shouldReview: true });
});

test('resolveGeminiReviewPr: workflow_run skips draft PRs', async () => {
  const github = {
    rest: {
      pulls: {
        list: async () => ({
          data: [{ number: 100, draft: true, head: { sha: SHA_1 } }],
        }),
      },
    },
  };
  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_1 },
  });
  assert.deepEqual(res, { prNumber: '100', shouldReview: false });
  assert.equal(core.outputs.should_review, 'false');
});

test('resolveGeminiReviewPr: workflow_run enables review for non-draft PR without prior Gemini review', async () => {
  const github = {
    rest: {
      pulls: {
        list: async () => ({
          data: [{ number: 101, draft: false, head: { sha: SHA_1 } }],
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
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_1 },
  });
  assert.deepEqual(res, { prNumber: '101', shouldReview: true });
});

test('resolveGeminiReviewPr: workflow_run skips already-reviewed PR on synchronize/review_requested', async () => {
  const github = {
    rest: {
      pulls: {
        list: async () => ({
          data: [{ number: 102, draft: false, head: { sha: SHA_1 } }],
        }),
        listReviews: 'listReviews',
      },
      issues: {
        listEvents: 'listEvents',
      },
    },
    paginate: async (endpoint) => {
      if (endpoint === 'listReviews') {
        return [
          {
            user: { login: 'github-actions[bot]' },
            body: 'Review summary...\nComment `/gemini review` to re-run.',
            submitted_at: '2026-12-08T20:00:00Z',
          },
        ];
      }
      return [];
    },
  };
  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_1 },
  });
  assert.deepEqual(res, { prNumber: '102', shouldReview: false });
});

test('resolveGeminiReviewPr: workflow_run re-reviews PR if reopened after last Gemini review', async () => {
  const github = {
    rest: {
      pulls: {
        list: async () => ({
          data: [{ number: 103, draft: false, head: { sha: SHA_1 } }],
        }),
        listReviews: 'listReviews',
      },
      issues: {
        listEvents: 'listEvents',
      },
    },
    paginate: async (endpoint) => {
      if (endpoint === 'listReviews') {
        return [
          {
            user: { login: 'github-actions[bot]' },
            body: 'Review summary...\nComment `/gemini review` to re-run.',
            submitted_at: '2026-12-08T18:00:00Z',
          },
        ];
      }
      if (endpoint === 'listEvents') {
        return [{ event: 'reopened', created_at: '2026-12-08T20:00:00Z' }];
      }
      return [];
    },
  };
  const core = makeCore();
  const res = await resolveGeminiReviewPr({
    github,
    context: CONTEXT,
    core,
    env: { EVENT_NAME: 'workflow_run', HEAD_SHA: SHA_1 },
  });
  assert.deepEqual(res, { prNumber: '103', shouldReview: true });
});
