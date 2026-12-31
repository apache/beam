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

const AUTO_REVIEW_ACTIONS = new Set([
  'opened',
  'reopened',
  'ready_for_review',
  'synchronize',
]);
const READY_FOR_HUMAN_LABEL = 'ready-for-human';

function isGeminiReview(review) {
  return Boolean(
    review &&
      review.user &&
      review.user.login === 'github-actions[bot]' &&
      typeof review.body === 'string' &&
      review.body.includes('/gemini review')
  );
}

function isValidPrNumber(val) {
  if (!/^[0-9]+$/.test(val)) {
    return false;
  }
  const parsed = Number(val);
  return Number.isSafeInteger(parsed) && parsed > 0;
}

/**
 * Resolves the target PR number and determines whether Gemini Enterprise Code
 * Review should run for the triggering event (`workflow_run`, `issue_comment`,
 * or `workflow_dispatch`).
 *
 * For `workflow_run` (from PR Signal), reads the validated `PR_SIGNAL_*`
 * environment variables populated from the signal artifact, restricts automatic
 * review to non-draft `opened`/`reopened`/`ready_for_review`/`synchronize`
 * events, skips `ready_for_review` only when the PR already passed Gemini
 * review at its current `head.sha` while in draft (`ready-for-human` label and
 * matching Gemini review present), and skips `synchronize` when the current
 * `head.sha` has already been reviewed by Gemini.
 */
async function resolveGeminiReviewPr({
  github,
  context,
  core,
  env = process.env,
}) {
  const { owner, repo } = context.repo;
  const eventName = env.EVENT_NAME;

  if (eventName === 'issue_comment') {
    const issueNumber = (env.ISSUE_NUMBER || '').trim();
    if (!isValidPrNumber(issueNumber)) {
      core.setFailed(`Invalid issue number: ${issueNumber}`);
      return { prNumber: '', shouldReview: false };
    }
    core.setOutput('pr_number', issueNumber);
    core.setOutput('should_review', 'true');
    return { prNumber: issueNumber, shouldReview: true };
  }

  if (eventName === 'workflow_dispatch') {
    const inputPr = (env.INPUT_PR || '').trim();
    if (!isValidPrNumber(inputPr)) {
      core.setFailed(`Invalid pr_number input: ${inputPr}`);
      return { prNumber: '', shouldReview: false };
    }
    core.setOutput('pr_number', inputPr);
    core.setOutput('should_review', 'true');
    return { prNumber: inputPr, shouldReview: true };
  }

  if (eventName === 'workflow_run') {
    const prNumber = (env.PR_SIGNAL_PR_NUMBER || '').trim();
    const action = (env.PR_SIGNAL_ACTION || '').trim();
    const isDraft = (env.PR_SIGNAL_DRAFT || '').trim() === 'true';

    if (!isValidPrNumber(prNumber)) {
      core.info('No valid PR number from PR Signal artifact; skipping.');
      core.setOutput('pr_number', '');
      core.setOutput('should_review', 'false');
      return { prNumber: '', shouldReview: false };
    }

    if (!AUTO_REVIEW_ACTIONS.has(action)) {
      core.info(
        `PR #${prNumber} triggered on action '${action}'; skipping automatic review.`
      );
      core.setOutput('pr_number', prNumber);
      core.setOutput('should_review', 'false');
      return { prNumber, shouldReview: false };
    }

    if (isDraft) {
      core.info(`PR #${prNumber} is a draft; skipping automatic review.`);
      core.setOutput('pr_number', prNumber);
      core.setOutput('should_review', 'false');
      return { prNumber, shouldReview: false };
    }

    if (action === 'synchronize') {
      let headSha = '';
      if (
        github.rest &&
        github.rest.pulls &&
        typeof github.rest.pulls.get === 'function'
      ) {
        const { data: pull } = await github.rest.pulls.get({
          owner,
          repo,
          pull_number: Number(prNumber),
        });
        headSha = (pull && pull.head && pull.head.sha) || '';
      }
      if (headSha) {
        const reviews = await github.paginate(github.rest.pulls.listReviews, {
          owner,
          repo,
          pull_number: Number(prNumber),
          per_page: 100,
        });
        if (reviews.some((r) => isGeminiReview(r) && r.commit_id === headSha)) {
          core.info(
            `PR #${prNumber} was already reviewed by Gemini for ${headSha}; skipping automatic review on synchronize.`
          );
          core.setOutput('pr_number', prNumber);
          core.setOutput('should_review', 'false');
          return { prNumber, shouldReview: false };
        }
      }
    }

    if (action === 'ready_for_review') {
      let hasReadyForHumanLabel = false;
      let headSha = '';
      if (
        github.rest &&
        github.rest.pulls &&
        typeof github.rest.pulls.get === 'function'
      ) {
        const { data: pull } = await github.rest.pulls.get({
          owner,
          repo,
          pull_number: Number(prNumber),
        });
        hasReadyForHumanLabel = (pull.labels || []).some(
          (l) => l && l.name === READY_FOR_HUMAN_LABEL
        );
        headSha = (pull && pull.head && pull.head.sha) || '';
      }
      if (hasReadyForHumanLabel) {
        const reviews = await github.paginate(github.rest.pulls.listReviews, {
          owner,
          repo,
          pull_number: Number(prNumber),
          per_page: 100,
        });
        if (
          reviews.some(
            (r) => isGeminiReview(r) && (!headSha || r.commit_id === headSha)
          )
        ) {
          core.info(
            `PR #${prNumber} already passed Gemini review for ${headSha || 'current head'} while in draft ('${READY_FOR_HUMAN_LABEL}' present); skipping automatic review on ready_for_review.`
          );
          core.setOutput('pr_number', prNumber);
          core.setOutput('should_review', 'false');
          return { prNumber, shouldReview: false };
        }
      }
    }

    core.info(
      `Scheduling automatic Gemini review for PR #${prNumber} (action=${action}).`
    );
    core.setOutput('pr_number', prNumber);
    core.setOutput('should_review', 'true');
    return { prNumber, shouldReview: true };
  }

  core.info(`Unsupported event ${eventName}; skipping.`);
  core.setOutput('pr_number', '');
  core.setOutput('should_review', 'false');
  return { prNumber: '', shouldReview: false };
}

module.exports = resolveGeminiReviewPr;
