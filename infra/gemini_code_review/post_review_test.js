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
const postReview = require('./post_review.js');

function withTempWorkspace(files, fn) {
  const origCwd = process.cwd();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gemini-post-review-'));
  try {
    for (const [rel, content] of Object.entries(files)) {
      const full = path.join(dir, rel);
      fs.mkdirSync(path.dirname(full), { recursive: true });
      fs.writeFileSync(full, content, 'utf8');
    }
    process.chdir(dir);
    return Promise.resolve(fn(dir)).finally(() => {
      process.chdir(origCwd);
      fs.rmSync(dir, { recursive: true, force: true });
    });
  } catch (err) {
    process.chdir(origCwd);
    fs.rmSync(dir, { recursive: true, force: true });
    throw err;
  }
}

function makeHarness({
  removeNotFound = false,
  removeError = null,
  pull = undefined,
  pullError = null,
  prBotState = undefined,
  prBotStateError = null,
} = {}) {
  const reviews = [];
  const comments = [];
  const addedLabels = [];
  const removedLabels = [];
  const calls = [];
  const logs = [];
  const warnings = [];
  const pullsApi = {
    createReview: async (payload) => {
      calls.push('createReview');
      reviews.push(payload);
    },
  };
  if (pull !== undefined || pullError) {
    pullsApi.get = async () => {
      calls.push('pulls.get');
      if (pullError) {
        throw pullError;
      }
      return { data: pull };
    };
  }
  const reposApi = {};
  if (prBotState !== undefined || prBotStateError) {
    reposApi.getContent = async ({ path: contentPath, ref }) => {
      calls.push(`repos.getContent:${ref}:${contentPath}`);
      if (prBotStateError) {
        throw prBotStateError;
      }
      if (prBotState === null) {
        const err = new Error('Not Found');
        err.status = 404;
        throw err;
      }
      return {
        data: {
          encoding: 'base64',
          content: Buffer.from(JSON.stringify(prBotState), 'utf8').toString(
            'base64'
          ),
        },
      };
    };
  }
  const github = {
    rest: {
      pulls: pullsApi,
      repos: reposApi,
      issues: {
        createComment: async ({ issue_number, body }) => {
          calls.push('createComment');
          comments.push({ issue_number, body });
        },
        addLabels: async ({ issue_number, labels }) => {
          calls.push(`addLabels:${labels.join(',')}`);
          addedLabels.push({ issue_number, labels });
        },
        removeLabel: async ({ issue_number, name }) => {
          calls.push(`removeLabel:${name}`);
          if (removeError) {
            throw removeError;
          }
          if (removeNotFound) {
            const err = new Error('Not Found');
            err.status = 404;
            throw err;
          }
          removedLabels.push({ issue_number, name });
        },
      },
    },
  };
  const core = {
    info: (m) => logs.push(m),
    warning: (m) => warnings.push(m),
  };
  const context = { repo: { owner: 'apache', repo: 'beam' } };
  return {
    github,
    core,
    context,
    reviews,
    comments,
    addedLabels,
    removedLabels,
    calls,
    logs,
    warnings,
  };
}

test('postReview: posts COMMENT summary and applies ready-for-human when 0 findings', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'No issues found.',
        comments: [],
      }),
      'pr_context/head_sha.txt': 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      'pr_context/valid_lines.json': '{}',
    },
    async () => {
      const h = makeHarness();
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '101', DRY_RUN: 'false' },
      });
      assert.equal(h.reviews.length, 1);
      assert.equal(h.reviews[0].event, 'COMMENT');
      assert.deepEqual(h.reviews[0].comments, []);
      assert.match(h.reviews[0].body, /No issues found\./);
      assert.deepEqual(h.addedLabels, [
        { issue_number: 101, labels: ['reviewed-by-gemini', 'ready-for-human'] },
      ]);
      assert.deepEqual(h.removedLabels, []);
      assert.deepEqual(h.comments, []);
    }
  );
});

test('postReview: posts COMMENT and applies ready-for-human when only Low/Nit findings exist', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Minor nit notes only.',
        comments: [
          {
            path: 'foo.py',
            line: 10,
            side: 'RIGHT',
            severity: '🟢 Nit',
            body: 'Consider adding a docstring.',
          },
          {
            path: 'foo.py',
            line: 14,
            side: 'RIGHT',
            severity: 'Low',
            body: 'Minor naming suggestion.',
          },
        ],
      }),
      'pr_context/head_sha.txt': 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
      'pr_context/valid_lines.json': JSON.stringify({
        'foo.py': { left: [], right: [[1, 20]] },
      }),
    },
    async () => {
      const h = makeHarness();
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '102', DRY_RUN: 'false' },
      });
      assert.equal(h.reviews.length, 1);
      assert.equal(h.reviews[0].event, 'COMMENT');
      assert.equal(h.reviews[0].comments.length, 2);
      assert.doesNotMatch(h.reviews[0].body, /Action required before human review/);
      assert.deepEqual(h.addedLabels, [
        { issue_number: 102, labels: ['reviewed-by-gemini', 'ready-for-human'] },
      ]);
      assert.deepEqual(h.removedLabels, []);
      assert.deepEqual(h.comments, []);
    }
  );
});

test('postReview: removes ready-for-human and posts guidance when Critical, High, or Medium findings exist', async () => {
  for (const severity of ['🔴 Critical', '🟠 High', '🟡 Medium']) {
    await withTempWorkspace(
      {
        'gemini_response.txt': JSON.stringify({
          summary: 'Found a blocking issue.',
          comments: [
            {
              path: 'foo.py',
              line: 12,
              side: 'RIGHT',
              severity,
              body: 'Null dereference on empty batch.',
            },
          ],
        }),
        'pr_context/head_sha.txt': 'cccccccccccccccccccccccccccccccccccccccc',
        'pr_context/valid_lines.json': JSON.stringify({
          'foo.py': { left: [], right: [[1, 20]] },
        }),
      },
      async () => {
        const h = makeHarness();
        await postReview({
          github: h.github,
          context: h.context,
          core: h.core,
          env: { PR_NUMBER: '103', DRY_RUN: 'false' },
        });
        assert.equal(h.reviews.length, 1);
        assert.equal(h.reviews[0].event, 'COMMENT');
        assert.match(h.reviews[0].body, /Action required before human review/);
        assert.match(h.reviews[0].body, /mark addressed review threads as resolved/);
        assert.match(h.reviews[0].body, /may not assign a human reviewer/);
        assert.match(h.reviews[0].body, /dev@beam\.apache\.org/);
        assert.match(h.reviews[0].body, /ready-for-human/);
        assert.deepEqual(h.addedLabels, [
          { issue_number: 103, labels: ['reviewed-by-gemini'] },
          { issue_number: 103, labels: ['Next Action: Author'] },
        ]);
        assert.deepEqual(h.removedLabels, [
          { issue_number: 103, name: 'ready-for-human' },
          { issue_number: 103, name: 'Next Action: Reviewers' },
        ]);
        assert.deepEqual(h.comments, [
          {
            issue_number: 103,
            body: 'waiting on author (reviewer may not respond until Gemini medium/high comments are resolved)',
          },
        ]);
        assert.deepEqual(h.calls, [
          'createReview',
          'removeLabel:ready-for-human',
          'addLabels:reviewed-by-gemini',
          'removeLabel:Next Action: Reviewers',
          'addLabels:Next Action: Author',
          'createComment',
        ]);
      }
    );
  }

  // Non-404 error when removing ready-for-human must fail closed and reject
  // before adding reviewed-by-gemini.
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Found a blocking issue.',
        comments: [
          {
            path: 'foo.py',
            line: 12,
            side: 'RIGHT',
            severity: '🟠 High',
            body: 'Blocking bug.',
          },
        ],
      }),
      'pr_context/head_sha.txt': 'cccccccccccccccccccccccccccccccccccccccc',
      'pr_context/valid_lines.json': JSON.stringify({
        'foo.py': { left: [], right: [[1, 20]] },
      }),
    },
    async () => {
      const err500 = Object.assign(new Error('Server Error'), { status: 500 });
      const h = makeHarness({ removeError: err500 });
      await assert.rejects(
        postReview({
          github: h.github,
          context: h.context,
          core: h.core,
          env: { PR_NUMBER: '108', DRY_RUN: 'false' },
        }),
        /Server Error/
      );
      assert.deepEqual(h.addedLabels, []);
    }
  );
});

test('postReview: detects blocking severity prefix embedded in item.body when item.severity is omitted', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Found a blocking issue.',
        comments: [
          {
            path: 'foo.py',
            line: 12,
            side: 'RIGHT',
            body: '**🟠 High**: Null dereference on empty batch.',
          },
        ],
      }),
      'pr_context/head_sha.txt': 'cccccccccccccccccccccccccccccccccccccccc',
      'pr_context/valid_lines.json': JSON.stringify({
        'foo.py': { left: [], right: [[1, 20]] },
      }),
    },
    async () => {
      const h = makeHarness();
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '109', DRY_RUN: 'false' },
      });
      assert.equal(h.reviews.length, 1);
      assert.match(h.reviews[0].body, /Action required before human review/);
      assert.deepEqual(h.addedLabels, [
        { issue_number: 109, labels: ['reviewed-by-gemini'] },
        { issue_number: 109, labels: ['Next Action: Author'] },
      ]);
      assert.deepEqual(h.removedLabels, [
        { issue_number: 109, name: 'ready-for-human' },
        { issue_number: 109, name: 'Next Action: Reviewers' },
      ]);
      assert.deepEqual(h.comments, [
        {
          issue_number: 109,
          body: 'waiting on author (reviewer may not respond until Gemini medium/high comments are resolved)',
        },
      ]);
    }
  );
});

test('postReview: keeps ready-for-human removed if prior Critical/High/Medium bot thread in pr_context/threads.json is unresolved', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'No new findings.',
        comments: [],
      }),
      'pr_context/head_sha.txt': 'dddddddddddddddddddddddddddddddddddddddd',
      'pr_context/valid_lines.json': '{}',
      'pr_context/threads.json': JSON.stringify({
        reviews: [],
        inline_comments: [
          {
            id: 500,
            in_reply_to_id: null,
            user: 'github-actions[bot]',
            isResolved: false,
            isOutdated: false,
            body: '**🟡 Medium**: Resource leak still unaddressed.',
          },
          {
            id: 501,
            in_reply_to_id: 500,
            user: 'github-actions[bot]',
            isResolved: false,
            isOutdated: false,
            body: '**🟡 Medium**: Reply should not be double-counted.',
          },
        ],
        issue_comments: [],
      }),
    },
    async () => {
      assert.equal(
        postReview.countPriorUnresolvedBlockingThreads(
          JSON.parse(fs.readFileSync('pr_context/threads.json', 'utf8'))
        ),
        1
      );
      const h = makeHarness({ removeNotFound: true });
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '104', DRY_RUN: 'false' },
      });
      assert.equal(h.reviews.length, 1);
      assert.equal(h.reviews[0].event, 'COMMENT');
      assert.match(h.reviews[0].body, /unresolved Critical\/High\/Medium finding/);
      assert.match(h.reviews[0].body, /may not assign a human reviewer/);
      assert.match(h.reviews[0].body, /dev@beam\.apache\.org/);
      assert.deepEqual(h.addedLabels, [
        { issue_number: 104, labels: ['reviewed-by-gemini'] },
        { issue_number: 104, labels: ['Next Action: Author'] },
      ]);
      assert.deepEqual(h.comments, [
        {
          issue_number: 104,
          body: 'waiting on author (reviewer may not respond until Gemini medium/high comments are resolved)',
        },
      ]);
    }
  );
});

test('postReview: ignores reply comments and applies ready-for-human when prior blocking bot thread is resolved', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'All clean.',
        comments: [],
      }),
      'pr_context/head_sha.txt': 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee',
      'pr_context/valid_lines.json': '{}',
      'pr_context/threads.json': JSON.stringify({
        reviews: [],
        inline_comments: [
          {
            id: 600,
            in_reply_to_id: null,
            user: 'github-actions[bot]',
            isResolved: true,
            isOutdated: false,
            body: '**🔴 Critical**: Fixed in follow-up commit.',
          },
          {
            id: 601,
            in_reply_to_id: 600,
            user: 'github-actions[bot]',
            isResolved: false,
            isOutdated: false,
            body: '**🔴 Critical**: Reply comment is ignored by in_reply_to_id guard.',
          },
        ],
        issue_comments: [],
      }),
    },
    async () => {
      const h = makeHarness();
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '105', DRY_RUN: 'false' },
      });
      assert.equal(h.reviews.length, 1);
      assert.equal(h.reviews[0].event, 'COMMENT');
      assert.match(h.reviews[0].body, /All clean\./);
      assert.deepEqual(h.addedLabels, [
        { issue_number: 105, labels: ['reviewed-by-gemini', 'ready-for-human'] },
      ]);
      assert.deepEqual(h.comments, []);
    }
  );
});

test('postReview: fails closed on malformed or non-review JSON payloads and performs no mutations in DRY_RUN', async () => {
  const invalidPayloads = [
    'Unstructured non-JSON fallback text',
    'null',
    '[]',
    '{}',
    '{"error": "rate limited"}',
    '{"summary": "missing comments array"}',
  ];
  for (const payload of invalidPayloads) {
    await withTempWorkspace(
      {
        'gemini_response.txt': payload,
        'pr_context/head_sha.txt': 'ffffffffffffffffffffffffffffffffffffffff',
        'pr_context/valid_lines.json': '{}',
      },
      async () => {
        const h1 = makeHarness();
        await postReview({
          github: h1.github,
          context: h1.context,
          core: h1.core,
          env: { PR_NUMBER: '106', DRY_RUN: 'false' },
        });
        assert.equal(h1.reviews.length, 1);
        assert.equal(h1.reviews[0].event, 'COMMENT');
        assert.deepEqual(h1.addedLabels, []);
        assert.deepEqual(h1.removedLabels, []);
        assert.deepEqual(h1.comments, []);

        const h2 = makeHarness();
        await postReview({
          github: h2.github,
          context: h2.context,
          core: h2.core,
          env: { PR_NUMBER: '106', DRY_RUN: 'true' },
        });
        assert.equal(h2.reviews.length, 0);
        assert.deepEqual(h2.addedLabels, []);
        assert.deepEqual(h2.removedLabels, []);
        assert.deepEqual(h2.comments, []);
        assert.match(
          h2.logs.join('\n'),
          /Would apply `reviewed-by-gemini`: false/
        );
        assert.match(
          h2.logs.join('\n'),
          /Would apply `ready-for-human`: false/
        );
      }
    );
  }

  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Clean dry run.',
        comments: [],
      }),
      'pr_context/head_sha.txt': 'ffffffffffffffffffffffffffffffffffffffff',
      'pr_context/valid_lines.json': '{}',
    },
    async () => {
      const h = makeHarness();
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '107', DRY_RUN: 'true' },
      });
      assert.equal(h.reviews.length, 0);
      assert.deepEqual(h.addedLabels, []);
      assert.deepEqual(h.removedLabels, []);
      assert.match(
        h.logs.join('\n'),
        /Would apply `reviewed-by-gemini`: true/
      );
      assert.match(h.logs.join('\n'), /Would apply `ready-for-human`: true/);
    }
  );
});

test('postReview: turn-limited sentinel posts issue comment before adding ready-for-human when no prior blocking threads exist', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Should be ignored when sentinel is present',
        comments: [],
      }),
      'pr_context/gemini_turn_limited.txt':
        '## 📋 Review Summary\n\nAutomated Gemini code review reached the session turn limit.',
      'pr_context/head_sha.txt': '1234567890abcdef1234567890abcdef12345678',
      'pr_context/valid_lines.json': '{}',
      'pr_context/threads.json': JSON.stringify({
        inline_comments: [
          {
            id: 4001,
            user: 'github-actions[bot]',
            in_reply_to_id: null,
            isResolved: true,
            isOutdated: false,
            body: '**🟡 Medium**: Previously resolved issue.',
          },
          {
            id: 4002,
            user: 'github-actions[bot]',
            in_reply_to_id: null,
            isResolved: false,
            isOutdated: true,
            body: '**🟠 High**: Previously outdated issue.',
          },
        ],
      }),
    },
    async (dir) => {
      const h1 = makeHarness();
      const callOrder = [];
      const origCreateComment = h1.github.rest.issues.createComment;
      const origAddLabels = h1.github.rest.issues.addLabels;
      h1.github.rest.issues.createComment = async (arg) => {
        callOrder.push('createComment');
        return origCreateComment(arg);
      };
      h1.github.rest.issues.addLabels = async (arg) => {
        callOrder.push('addLabels');
        return origAddLabels(arg);
      };

      await postReview({
        github: h1.github,
        context: h1.context,
        core: h1.core,
        env: { PR_NUMBER: '107', DRY_RUN: 'false' },
      });
      assert.equal(h1.reviews.length, 0);
      assert.equal(h1.comments.length, 1);
      assert.equal(h1.comments[0].issue_number, 107);
      assert.match(h1.comments[0].body, /session turn limit/);
      assert.match(h1.comments[0].body, /`ready-for-human` label has been added/);
      assert.deepEqual(h1.addedLabels, [
        { issue_number: 107, labels: ['ready-for-human'] },
      ]);
      assert.deepEqual(h1.removedLabels, []);
      assert.deepEqual(callOrder, ['createComment', 'addLabels']);

      const summaryPath = path.join(dir, 'step_summary.md');
      const h2 = makeHarness();
      await postReview({
        github: h2.github,
        context: h2.context,
        core: h2.core,
        env: {
          PR_NUMBER: '107',
          DRY_RUN: 'true',
          GITHUB_STEP_SUMMARY: summaryPath,
        },
      });
      assert.equal(h2.reviews.length, 0);
      assert.equal(h2.comments.length, 0);
      assert.deepEqual(h2.addedLabels, []);
      assert.deepEqual(h2.removedLabels, []);
      const drySummary1 = fs.readFileSync(summaryPath, 'utf8');
      assert.match(drySummary1, /\*\*Would apply `ready-for-human`:\*\* true/);
      assert.match(
        drySummary1,
        /\*\*Would set `Next Action: Author` and comment waiting on author:\*\* false/
      );
    }
  );
});

test('postReview: turn-limited sentinel removes ready-for-human before commenting and sets waiting on author when unresolved prior blocking bot threads exist', async () => {
  await withTempWorkspace(
    {
      'pr_context/gemini_turn_limited.txt':
        '## 📋 Review Summary\n\nAutomated Gemini code review reached the session turn limit.',
      'pr_context/threads.json': JSON.stringify({
        inline_comments: [
          {
            id: 5001,
            user: 'github-actions[bot]',
            in_reply_to_id: null,
            isResolved: false,
            isOutdated: false,
            body: '**🟡 Medium**: Existing unresolved issue.',
          },
        ],
      }),
    },
    async (dir) => {
      const h1 = makeHarness();
      const callOrder = [];
      const origCreateComment = h1.github.rest.issues.createComment;
      const origRemoveLabel = h1.github.rest.issues.removeLabel;
      const origAddLabels = h1.github.rest.issues.addLabels;
      h1.github.rest.issues.createComment = async (arg) => {
        callOrder.push(`createComment:${arg.body === postReview.WAITING_ON_AUTHOR_COMMENT ? 'waiting' : 'notice'}`);
        return origCreateComment(arg);
      };
      h1.github.rest.issues.removeLabel = async (arg) => {
        callOrder.push(`removeLabel:${arg.name}`);
        return origRemoveLabel(arg);
      };
      h1.github.rest.issues.addLabels = async (arg) => {
        callOrder.push(`addLabels:${arg.labels.join(',')}`);
        return origAddLabels(arg);
      };

      await postReview({
        github: h1.github,
        context: h1.context,
        core: h1.core,
        env: { PR_NUMBER: '108', DRY_RUN: 'false' },
      });
      assert.equal(h1.reviews.length, 0);
      assert.equal(h1.comments.length, 2);
      assert.match(h1.comments[0].body, /1 prior unresolved Critical\/High\/Medium/);
      assert.equal(h1.comments[1].body, postReview.WAITING_ON_AUTHOR_COMMENT);
      assert.deepEqual(h1.addedLabels, [
        { issue_number: 108, labels: ['Next Action: Author'] },
      ]);
      assert.deepEqual(h1.removedLabels, [
        { issue_number: 108, name: 'ready-for-human' },
        { issue_number: 108, name: 'Next Action: Reviewers' },
      ]);
      assert.deepEqual(callOrder, [
        'removeLabel:ready-for-human',
        'createComment:notice',
        'removeLabel:Next Action: Reviewers',
        'addLabels:Next Action: Author',
        'createComment:waiting',
      ]);

      const summaryPath = path.join(dir, 'step_summary.md');
      const h2 = makeHarness();
      await postReview({
        github: h2.github,
        context: h2.context,
        core: h2.core,
        env: {
          PR_NUMBER: '108',
          DRY_RUN: 'true',
          GITHUB_STEP_SUMMARY: summaryPath,
        },
      });
      assert.equal(h2.reviews.length, 0);
      assert.equal(h2.comments.length, 0);
      assert.deepEqual(h2.addedLabels, []);
      assert.deepEqual(h2.removedLabels, []);
      const drySummary2 = fs.readFileSync(summaryPath, 'utf8');
      assert.match(drySummary2, /\*\*Would apply `ready-for-human`:\*\* false/);
      assert.match(
        drySummary2,
        /\*\*Would set `Next Action: Author` and comment waiting on author:\*\* true/
      );
    }
  );
});

test('postReview: restores Next Action: Reviewers when clean review clears a Gemini-blocked assigned PR', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'All blocking findings are now resolved.',
        comments: [],
      }),
      'pr_context/head_sha.txt': '1111111111111111111111111111111111111111',
      'pr_context/valid_lines.json': '{}',
    },
    async () => {
      const h = makeHarness({
        pull: {
          state: 'open',
          draft: false,
          labels: [
            { name: 'python' },
            { name: 'reviewed-by-gemini' },
            { name: 'Next Action: Author' },
          ],
          requested_reviewers: [{ login: 'tvalentyn', type: 'User' }],
        },
      });
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '41763', DRY_RUN: 'false' },
      });
      assert.deepEqual(h.addedLabels, [
        {
          issue_number: 41763,
          labels: ['reviewed-by-gemini', 'ready-for-human'],
        },
        {
          issue_number: 41763,
          labels: ['Next Action: Reviewers'],
        },
      ]);
      assert.deepEqual(h.removedLabels, [
        { issue_number: 41763, name: 'Next Action: Author' },
      ]);
      assert.deepEqual(h.calls, [
        'pulls.get',
        'createReview',
        'addLabels:reviewed-by-gemini,ready-for-human',
        'removeLabel:Next Action: Author',
        'addLabels:Next Action: Reviewers',
      ]);
      assert.deepEqual(h.comments, []);
    }
  );
});

test('postReview: restores Next Action: Reviewers via pr-bot-state when assigned reviewer already reviewed', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Clean.',
        comments: [],
      }),
      'pr_context/head_sha.txt': '2222222222222222222222222222222222222222',
      'pr_context/valid_lines.json': '{}',
    },
    async () => {
      const h = makeHarness({
        pull: {
          state: 'open',
          draft: false,
          labels: [
            { name: 'reviewed-by-gemini' },
            { name: 'Next Action: Author' },
          ],
          requested_reviewers: [],
        },
        prBotState: {
          reviewersAssignedForLabels: { python: 'damccorm' },
        },
      });
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '41764', DRY_RUN: 'false' },
      });
      assert.deepEqual(h.removedLabels, [
        { issue_number: 41764, name: 'Next Action: Author' },
      ]);
      assert.deepEqual(h.addedLabels, [
        {
          issue_number: 41764,
          labels: ['reviewed-by-gemini', 'ready-for-human'],
        },
        {
          issue_number: 41764,
          labels: ['Next Action: Reviewers'],
        },
      ]);
    }
  );
});

test('postReview: does not restore Next Action: Reviewers on draft, unassigned, already ready-for-human, or never-blocked PRs', async () => {
  const cases = [
    {
      name: 'draft PR',
      pull: {
        state: 'open',
        draft: true,
        labels: [
          { name: 'reviewed-by-gemini' },
          { name: 'Next Action: Author' },
        ],
        requested_reviewers: [{ login: 'alice', type: 'User' }],
      },
      prBotState: null,
    },
    {
      name: 'no human reviewer assigned',
      pull: {
        state: 'open',
        draft: false,
        labels: [
          { name: 'reviewed-by-gemini' },
          { name: 'Next Action: Author' },
        ],
        requested_reviewers: [{ login: 'dependabot[bot]', type: 'Bot' }],
      },
      prBotState: null,
    },
    {
      name: 'already had ready-for-human (human waiting on author)',
      pull: {
        state: 'open',
        draft: false,
        labels: [
          { name: 'reviewed-by-gemini' },
          { name: 'ready-for-human' },
          { name: 'Next Action: Author' },
        ],
        requested_reviewers: [{ login: 'alice', type: 'User' }],
      },
      prBotState: { reviewersAssignedForLabels: { python: 'alice' } },
    },
    {
      name: 'never reviewed by gemini before (human waiting on author)',
      pull: {
        state: 'open',
        draft: false,
        labels: [{ name: 'Next Action: Author' }],
        requested_reviewers: [{ login: 'alice', type: 'User' }],
      },
      prBotState: { reviewersAssignedForLabels: { python: 'alice' } },
    },
    {
      name: 'not Next Action: Author',
      pull: {
        state: 'open',
        draft: false,
        labels: [
          { name: 'reviewed-by-gemini' },
          { name: 'Next Action: Reviewers' },
        ],
        requested_reviewers: [{ login: 'alice', type: 'User' }],
      },
      prBotState: { reviewersAssignedForLabels: { python: 'alice' } },
    },
  ];

  for (const tc of cases) {
    await withTempWorkspace(
      {
        'gemini_response.txt': JSON.stringify({
          summary: 'Clean.',
          comments: [],
        }),
        'pr_context/head_sha.txt': '3333333333333333333333333333333333333333',
        'pr_context/valid_lines.json': '{}',
      },
      async () => {
        const h = makeHarness({
          pull: tc.pull,
          prBotState: tc.prBotState,
        });
        await postReview({
          github: h.github,
          context: h.context,
          core: h.core,
          env: { PR_NUMBER: '41765', DRY_RUN: 'false' },
        });
        assert.deepEqual(
          h.removedLabels,
          [],
          `expected no label removals for ${tc.name}`
        );
        assert.deepEqual(
          h.addedLabels,
          [
            {
              issue_number: 41765,
              labels: ['reviewed-by-gemini', 'ready-for-human'],
            },
          ],
          `expected only review labels for ${tc.name}`
        );
      }
    );
  }
});

test('postReview: turn-limited sentinel with 0 prior blocking threads restores Next Action: Reviewers when previously blocked and assigned', async () => {
  await withTempWorkspace(
    {
      'pr_context/gemini_turn_limited.txt':
        '## 📋 Review Summary\n\nAutomated Gemini code review reached the session turn limit.',
      'pr_context/threads.json': JSON.stringify({ inline_comments: [] }),
    },
    async (dir) => {
      const pull = {
        state: 'open',
        draft: false,
        labels: [
          { name: 'reviewed-by-gemini' },
          { name: 'Next Action: Author' },
        ],
        requested_reviewers: [{ login: 'alice', type: 'User' }],
      };
      const h1 = makeHarness({ pull });
      await postReview({
        github: h1.github,
        context: h1.context,
        core: h1.core,
        env: { PR_NUMBER: '41766', DRY_RUN: 'false' },
      });
      assert.deepEqual(h1.addedLabels, [
        { issue_number: 41766, labels: ['ready-for-human'] },
        { issue_number: 41766, labels: ['Next Action: Reviewers'] },
      ]);
      assert.deepEqual(h1.removedLabels, [
        { issue_number: 41766, name: 'Next Action: Author' },
      ]);

      const summaryPath = path.join(dir, 'step_summary.md');
      const h2 = makeHarness({ pull });
      await postReview({
        github: h2.github,
        context: h2.context,
        core: h2.core,
        env: {
          PR_NUMBER: '41766',
          DRY_RUN: 'true',
          GITHUB_STEP_SUMMARY: summaryPath,
        },
      });
      assert.deepEqual(h2.addedLabels, []);
      assert.deepEqual(h2.removedLabels, []);
      const drySummary = fs.readFileSync(summaryPath, 'utf8');
      assert.match(
        drySummary,
        /\*\*Would restore `Next Action: Reviewers`:\*\* true/
      );
    }
  );
});

test('postReview: warns and still posts review if pr-bot-state lookup fails', async () => {
  await withTempWorkspace(
    {
      'gemini_response.txt': JSON.stringify({
        summary: 'Clean.',
        comments: [],
      }),
      'pr_context/head_sha.txt': '4444444444444444444444444444444444444444',
      'pr_context/valid_lines.json': '{}',
    },
    async () => {
      const err = new Error('Internal Server Error');
      err.status = 500;
      const h = makeHarness({
        pull: {
          state: 'open',
          draft: false,
          labels: [
            { name: 'reviewed-by-gemini' },
            { name: 'Next Action: Author' },
          ],
          requested_reviewers: [],
        },
        prBotStateError: err,
      });
      await postReview({
        github: h.github,
        context: h.context,
        core: h.core,
        env: { PR_NUMBER: '41767', DRY_RUN: 'false' },
      });
      assert.equal(h.reviews.length, 1);
      assert.deepEqual(h.addedLabels, [
        {
          issue_number: 41767,
          labels: ['reviewed-by-gemini', 'ready-for-human'],
        },
      ]);
      assert.deepEqual(h.removedLabels, []);
      assert.equal(h.warnings.length, 1);
      assert.match(h.warnings[0], /Unable to read pr-bot-state/);
    }
  );
});
