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

const fs = require('fs');
const path = require('path');

const ALLOWED_ACTIONS = new Set([
  'opened',
  'edited',
  'synchronize',
  'reopened',
  'converted_to_draft',
  'ready_for_review',
  'review_requested',
]);

function setResult(core, result) {
  const outputs = {
    pr_number: result ? String(result.prNumber) : '',
    action: result ? result.action : '',
    draft: result ? String(Boolean(result.draft)) : '',
    requested_reviewer_login: result ? result.requestedReviewerLogin || '' : '',
    requested_reviewer_type: result ? result.requestedReviewerType || '' : '',
  };

  for (const [key, value] of Object.entries(outputs)) {
    core.setOutput(key, value);
  }
  if (typeof core.exportVariable === 'function') {
    core.exportVariable('PR_SIGNAL_PR_NUMBER', outputs.pr_number);
    core.exportVariable('PR_SIGNAL_ACTION', outputs.action);
    core.exportVariable('PR_SIGNAL_DRAFT', outputs.draft);
    core.exportVariable(
      'PR_SIGNAL_REQUESTED_REVIEWER_LOGIN',
      outputs.requested_reviewer_login
    );
    core.exportVariable(
      'PR_SIGNAL_REQUESTED_REVIEWER_TYPE',
      outputs.requested_reviewer_type
    );
  }
  return result;
}

function doesPullMatchWorkflowRun(pull, workflowRun) {
  if (!pull || !workflowRun) {
    return false;
  }
  if (
    workflowRun.head_sha &&
    pull.head &&
    pull.head.sha === workflowRun.head_sha
  ) {
    return true;
  }
  if (
    workflowRun.head_repository &&
    workflowRun.head_repository.full_name &&
    workflowRun.head_branch &&
    pull.head &&
    pull.head.repo &&
    pull.head.repo.full_name === workflowRun.head_repository.full_name &&
    pull.head.ref === workflowRun.head_branch
  ) {
    return true;
  }
  return false;
}

/**
 * Reads and validates the `pr-signal-event` JSON artifact uploaded by
 * `.github/workflows/pr_signal.yml`, cross-checks the PR against GitHub's
 * authoritative `workflow_run` metadata, and exposes the validated fields as
 * step outputs and `PR_SIGNAL_*` environment variables.
 */
async function readPrSignalEvent({
  github,
  context,
  core,
  env = process.env,
  artifactPath,
}) {
  const resolvedPath =
    artifactPath ||
    path.join(env.RUNNER_TEMP || '', 'pr-signal-event', 'pr-signal-event.json');

  let raw;
  try {
    raw = JSON.parse(fs.readFileSync(resolvedPath, 'utf8'));
  } catch (err) {
    core.warning(
      `Unable to read PR signal artifact at ${resolvedPath}: ${err.message}`
    );
    return setResult(core, null);
  }

  const prNumber = raw && raw.pr_number;
  const action = raw && raw.action;
  if (!Number.isSafeInteger(prNumber) || prNumber <= 0) {
    core.warning(`Ignoring PR signal artifact with invalid pr_number: ${prNumber}`);
    return setResult(core, null);
  }
  if (typeof action !== 'string' || !ALLOWED_ACTIONS.has(action)) {
    core.warning(`Ignoring PR signal artifact with unsupported action: ${action}`);
    return setResult(core, null);
  }

  const workflowRun = context.payload && context.payload.workflow_run;
  const { owner, repo } = context.repo;
  const { data: pull } = await github.rest.pulls.get({
    owner,
    repo,
    pull_number: prNumber,
  });

  if (pull.state !== 'open') {
    core.info(`PR #${prNumber} is ${pull.state}; skipping.`);
    return setResult(core, null);
  }

  if (!doesPullMatchWorkflowRun(pull, workflowRun)) {
    core.warning(
      `Rejecting PR signal artifact: PR #${prNumber} does not match triggering workflow_run.`
    );
    return setResult(core, null);
  }

  let requestedReviewerLogin = '';
  let requestedReviewerType = '';
  if (
    action === 'review_requested' &&
    typeof raw.requested_reviewer_login === 'string' &&
    raw.requested_reviewer_login.length > 0
  ) {
    const matchedReviewer = (pull.requested_reviewers || []).find(
      (r) => r && r.login === raw.requested_reviewer_login
    );
    if (matchedReviewer) {
      requestedReviewerLogin = matchedReviewer.login;
      requestedReviewerType = matchedReviewer.type || '';
    } else if (
      typeof github.paginate === 'function' &&
      github.rest &&
      github.rest.pulls &&
      github.rest.pulls.listReviews
    ) {
      // GitHub removes a user from pull.requested_reviewers as soon as they
      // submit a review; fall back to submitted reviews so delayed runs don't
      // lose the reviewer identity.
      const reviews = await github.paginate(github.rest.pulls.listReviews, {
        owner,
        repo,
        pull_number: prNumber,
        per_page: 100,
      });
      const matchedReview = reviews.find(
        (r) => r && r.user && r.user.login === raw.requested_reviewer_login
      );
      if (matchedReview) {
        requestedReviewerLogin = matchedReview.user.login;
        requestedReviewerType = matchedReview.user.type || '';
      }
    }
  }

  const result = {
    prNumber,
    action,
    draft: Boolean(pull.draft),
    requestedReviewerLogin,
    requestedReviewerType,
  };
  core.info(
    `Validated PR signal event: PR #${prNumber}, action=${action}, draft=${result.draft}`
  );
  return setResult(core, result);
}

readPrSignalEvent.ALLOWED_ACTIONS = ALLOWED_ACTIONS;
readPrSignalEvent.doesPullMatchWorkflowRun = doesPullMatchWorkflowRun;

module.exports = readPrSignalEvent;
