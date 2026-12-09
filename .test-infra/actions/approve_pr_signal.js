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

const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const findOpenPrsByHeadSha = require('./find_open_prs_by_head_sha.js');

const SIGNAL_WORKFLOW_FILE = 'pr_signal.yml';
const SIGNAL_WORKFLOW_PATH = '.github/workflows/pr_signal.yml';
const GITHUB_LIST_FILES_LIMIT = 3000;

function sha256(buf) {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

/**
 * Verifies that a fork PR did not modify `.github/workflows/pr_signal.yml`.
 * Uses pulls.listFiles first (which accurately reflects the PR merge diff even
 * for forks branched before pr_signal.yml existed on master). If the PR hits
 * GitHub's 3,000-file listFiles truncation cap, falls back to hashing
 * `.github/workflows/pr_signal.yml` at the fork head SHA and requiring either
 * 404 (not present in fork) or exact SHA-256 match with master.
 */
async function isSignalWorkflowUnmodified({
  github,
  owner,
  repo,
  prNumber,
  run,
  trustedSignalHash,
  core,
}) {
  const files = await github.paginate(github.rest.pulls.listFiles, {
    owner,
    repo,
    pull_number: prNumber,
    per_page: 100,
  });

  const touchesSignal = files.some(
    (f) =>
      f.filename === SIGNAL_WORKFLOW_PATH ||
      f.previous_filename === SIGNAL_WORKFLOW_PATH
  );
  if (touchesSignal) {
    core.warning(
      `Skipping run ${run.id} (PR #${prNumber}): PR modifies ${SIGNAL_WORKFLOW_PATH}`
    );
    return false;
  }

  if (files.length >= GITHUB_LIST_FILES_LIMIT) {
    if (!run.head_repository || !run.head_repository.owner) {
      core.warning(
        `Skipping run ${run.id} (PR #${prNumber}): diff truncated and head_repository unavailable`
      );
      return false;
    }
    try {
      const contentResp = await github.rest.repos.getContent({
        owner: run.head_repository.owner.login,
        repo: run.head_repository.name,
        path: SIGNAL_WORKFLOW_PATH,
        ref: run.head_sha,
      });
      if (!contentResp.data || typeof contentResp.data.content !== 'string') {
        core.warning(
          `Skipping run ${run.id} (PR #${prNumber}): unexpected getContent response for ${SIGNAL_WORKFLOW_PATH}`
        );
        return false;
      }
      const forkBytes = Buffer.from(
        contentResp.data.content,
        contentResp.data.encoding || 'base64'
      );
      if (sha256(forkBytes) !== trustedSignalHash) {
        core.warning(
          `Skipping run ${run.id} (PR #${prNumber}): fork ${SIGNAL_WORKFLOW_PATH} differs from master`
        );
        return false;
      }
    } catch (err) {
      // 404 means the fork branch predates pr_signal.yml on master, so the
      // merge commit will use master's unmodified pr_signal.yml.
      if (err.status !== 404) {
        core.warning(
          `Skipping run ${run.id} (PR #${prNumber}): unable to verify ${SIGNAL_WORKFLOW_PATH}: ${err.message}`
        );
        return false;
      }
    }
  }

  return true;
}

/**
 * Lists pending (action_required) runs of `.github/workflows/pr_signal.yml`
 * and approves each run whose associated open PR does not modify
 * `.github/workflows/pr_signal.yml`.
 */
async function approvePrSignal({
  github,
  context,
  core,
  trustedWorkflowPath = path.resolve(SIGNAL_WORKFLOW_PATH),
}) {
  const { owner, repo } = context.repo;
  const trustedSignalHash = sha256(fs.readFileSync(trustedWorkflowPath));

  const runs = await github.paginate(github.rest.actions.listWorkflowRuns, {
    owner,
    repo,
    workflow_id: SIGNAL_WORKFLOW_FILE,
    event: 'pull_request',
    status: 'action_required',
    per_page: 100,
  });

  const pendingRuns = runs.filter(
    (run) =>
      run.path === SIGNAL_WORKFLOW_PATH &&
      run.event === 'pull_request' &&
      run.conclusion === 'action_required'
  );

  if (pendingRuns.length === 0) {
    core.info('No pending PR Signal workflow runs requiring approval.');
    return { approved: [], skipped: [] };
  }

  core.info(
    `Found ${pendingRuns.length} pending PR Signal run(s) awaiting approval.`
  );

  const approved = [];
  const skipped = [];

  for (const run of pendingRuns) {
    try {
      if (
        run.head_repository &&
        run.head_repository.full_name === `${owner}/${repo}`
      ) {
        core.info(`Skipping run ${run.id}: not from a fork repository`);
        skipped.push(run.id);
        continue;
      }

      if (!run.head_sha || !/^[0-9a-f]{40}$/.test(run.head_sha)) {
        core.warning(`Skipping run ${run.id}: invalid head_sha`);
        skipped.push(run.id);
        continue;
      }

      const openPrs = await findOpenPrsByHeadSha({
        github,
        owner,
        repo,
        headSha: run.head_sha,
      });

      if (openPrs.length === 0) {
        core.info(
          `Skipping run ${run.id}: no open PR with current head ${run.head_sha}`
        );
        skipped.push(run.id);
        continue;
      }

      let safe = true;
      for (const pr of openPrs) {
        if (!pr.base || pr.base.ref !== 'master') {
          core.warning(
            `Skipping run ${run.id} (PR #${pr.number}): target base branch '${pr.base ? pr.base.ref : ''}' is not master`
          );
          safe = false;
          break;
        }
        const unmodified = await isSignalWorkflowUnmodified({
          github,
          owner,
          repo,
          prNumber: pr.number,
          run,
          trustedSignalHash,
          core,
        });
        if (!unmodified) {
          safe = false;
          break;
        }
      }

      if (!safe) {
        skipped.push(run.id);
        continue;
      }

      await github.rest.actions.approveWorkflowRun({
        owner,
        repo,
        run_id: run.id,
      });
      approved.push(run.id);
      core.info(
        `Approved PR Signal run ${run.id} for PR(s) #${openPrs.map((p) => p.number).join(', #')}`
      );
    } catch (err) {
      skipped.push(run.id);
      core.warning(`Failed to approve PR Signal run ${run.id}: ${err.message}`);
    }
  }

  return { approved, skipped };
}

approvePrSignal.SIGNAL_WORKFLOW_PATH = SIGNAL_WORKFLOW_PATH;
approvePrSignal.isSignalWorkflowUnmodified = isSignalWorkflowUnmodified;

module.exports = approvePrSignal;
