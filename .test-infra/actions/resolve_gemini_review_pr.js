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

const findOpenPrsByHeadSha = require('./find_open_prs_by_head_sha.js');

function isGeminiReview(review) {
  return Boolean(
    review &&
      review.user &&
      review.user.login === 'github-actions[bot]' &&
      typeof review.body === 'string' &&
      review.body.includes('/gemini review')
  );
}

/**
 * Resolves the target PR number and determines whether Gemini Enterprise Code
 * Review should run for the triggering event (`workflow_run`, `issue_comment`,
 * or `workflow_dispatch`).
 *
 * For `workflow_run` (from PR Signal), skips draft PRs and PRs that already
 * have a Gemini review unless the PR was reopened after the latest review.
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
    if (!/^[0-9]+$/.test(issueNumber)) {
      core.setFailed(`Invalid issue number: ${issueNumber}`);
      return { prNumber: '', shouldReview: false };
    }
    core.setOutput('pr_number', issueNumber);
    core.setOutput('should_review', 'true');
    return { prNumber: issueNumber, shouldReview: true };
  }

  if (eventName === 'workflow_dispatch') {
    const inputPr = (env.INPUT_PR || '').trim();
    if (!/^[0-9]+$/.test(inputPr)) {
      core.setFailed(`Invalid pr_number input: ${inputPr}`);
      return { prNumber: '', shouldReview: false };
    }
    core.setOutput('pr_number', inputPr);
    core.setOutput('should_review', 'true');
    return { prNumber: inputPr, shouldReview: true };
  }

  if (eventName === 'workflow_run') {
    const headSha = (env.HEAD_SHA || '').trim();
    if (!/^[0-9a-f]{40}$/.test(headSha)) {
      core.setFailed(`Invalid head SHA: ${headSha}`);
      return { prNumber: '', shouldReview: false };
    }

    const openPrs = await findOpenPrsByHeadSha({
      github,
      owner,
      repo,
      headSha,
    });
    if (openPrs.length === 0) {
      core.info(`No open PR found matching head SHA ${headSha}; skipping.`);
      core.setOutput('pr_number', '');
      core.setOutput('should_review', 'false');
      return { prNumber: '', shouldReview: false };
    }

    const pr = openPrs[0];
    if (pr.draft) {
      core.info(`PR #${pr.number} is a draft; skipping automatic review.`);
      core.setOutput('pr_number', String(pr.number));
      core.setOutput('should_review', 'false');
      return { prNumber: String(pr.number), shouldReview: false };
    }

    const reviews = await github.paginate(github.rest.pulls.listReviews, {
      owner,
      repo,
      pull_number: pr.number,
      per_page: 100,
    });
    const geminiReviews = reviews.filter(isGeminiReview);

    if (geminiReviews.length > 0) {
      const latestReviewMs = Math.max(
        ...geminiReviews.map((r) => Date.parse(r.submitted_at || 0) || 0)
      );
      const events = await github.paginate(github.rest.issues.listEvents, {
        owner,
        repo,
        issue_number: pr.number,
        per_page: 100,
      });
      const reopenedAfterReview = events.some(
        (e) =>
          e.event === 'reopened' &&
          Date.parse(e.created_at || 0) > latestReviewMs
      );
      if (!reopenedAfterReview) {
        core.info(
          `PR #${pr.number} was already reviewed by Gemini and has not been reopened since; skipping.`
        );
        core.setOutput('pr_number', String(pr.number));
        core.setOutput('should_review', 'false');
        return { prNumber: String(pr.number), shouldReview: false };
      }
    }

    core.info(`Scheduling automatic Gemini review for PR #${pr.number}.`);
    core.setOutput('pr_number', String(pr.number));
    core.setOutput('should_review', 'true');
    return { prNumber: String(pr.number), shouldReview: true };
  }

  core.info(`Unsupported event ${eventName}; skipping.`);
  core.setOutput('pr_number', '');
  core.setOutput('should_review', 'false');
  return { prNumber: '', shouldReview: false };
}

module.exports = resolveGeminiReviewPr;
