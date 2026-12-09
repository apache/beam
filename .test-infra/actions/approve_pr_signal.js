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
const SHA_RE = /^[0-9a-f]{40}$/;

function sha256(buf) {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

/**
 * Fetches `.github/workflows/pr_signal.yml` at an immutable commit SHA on
 * `owner/repo`, rejecting symlinks/directories/submodules and failing closed
 * on non-404 errors.
 */
async function fetchSignalFile({ github, owner, repo, ref }) {
  try {
    const resp = await github.rest.repos.getContent({
      owner,
      repo,
      path: SIGNAL_WORKFLOW_PATH,
      ref,
    });
    const data = resp && resp.data;
    if (
      !data ||
      Array.isArray(data) ||
      data.type !== 'file' ||
      typeof data.sha !== 'string' ||
      !SHA_RE.test(data.sha) ||
      typeof data.content !== 'string'
    ) {
      return {
        status: 'invalid',
        reason: `unexpected getContent response (type=${data && data.type}) at ${ref}`,
      };
    }
    return {
      status: 'file',
      sha: data.sha,
      bytes: Buffer.from(data.content, data.encoding || 'base64'),
    };
  } catch (err) {
    if (err && err.status === 404) {
      return { status: 'missing' };
    }
    return {
      status: 'error',
      reason: err ? err.message : String(err),
    };
  }
}

/**
 * Verifies that the immutable commit `run.head_sha` did not modify
 * `.github/workflows/pr_signal.yml` relative to its merge base with `master`
 * (or matches `master`'s current `trustedSignalHash` byte-for-byte).
 *
 * Inspecting the immutable commit SHA directly on `owner/repo` eliminates
 * TOCTOU races from force-pushing between PR lookup and file inspection and
 * avoids GitHub's `pulls.listFiles` 3,000-file truncation limit.
 */
async function isSignalWorkflowUnmodified({
  github,
  owner,
  repo,
  run,
  trustedSignalHash,
  core,
}) {
  let mergeBaseSha;
  try {
    const compareResp = await github.rest.repos.compareCommitsWithBasehead({
      owner,
      repo,
      basehead: `master...${run.head_sha}`,
    });
    mergeBaseSha =
      compareResp &&
      compareResp.data &&
      compareResp.data.merge_base_commit &&
      compareResp.data.merge_base_commit.sha;
  } catch (err) {
    core.warning(
      `Skipping run ${run.id}: failed to compare master...${run.head_sha}: ${err.message}`
    );
    return false;
  }

  if (typeof mergeBaseSha !== 'string' || !SHA_RE.test(mergeBaseSha)) {
    core.warning(
      `Skipping run ${run.id}: unable to resolve merge_base_commit for ${run.head_sha}`
    );
    return false;
  }

  const headFile = await fetchSignalFile({
    github,
    owner,
    repo,
    ref: run.head_sha,
  });
  if (headFile.status === 'invalid' || headFile.status === 'error') {
    core.warning(
      `Skipping run ${run.id}: unable to verify ${SIGNAL_WORKFLOW_PATH} at ${run.head_sha}: ${headFile.reason}`
    );
    return false;
  }

  // Fast path: head's regular file matches current master byte-for-byte.
  if (headFile.status === 'file' && sha256(headFile.bytes) === trustedSignalHash) {
    return true;
  }

  const baseFile = await fetchSignalFile({
    github,
    owner,
    repo,
    ref: mergeBaseSha,
  });
  if (baseFile.status === 'invalid' || baseFile.status === 'error') {
    core.warning(
      `Skipping run ${run.id}: unable to verify ${SIGNAL_WORKFLOW_PATH} at merge base ${mergeBaseSha}: ${baseFile.reason}`
    );
    return false;
  }

  // Both absent: fork predates pr_signal.yml on master and did not add it.
  if (headFile.status === 'missing' && baseFile.status === 'missing') {
    return true;
  }

  // Unmodified relative to merge base on master: 3-way merge keeps master's file.
  if (
    headFile.status === 'file' &&
    baseFile.status === 'file' &&
    headFile.sha === baseFile.sha
  ) {
    return true;
  }

  core.warning(
    `Skipping run ${run.id}: commit ${run.head_sha} modifies ${SIGNAL_WORKFLOW_PATH} relative to merge base ${mergeBaseSha}`
  );
  return false;
}

/**
 * Lists pending (action_required) runs of `.github/workflows/pr_signal.yml`
 * and approves each run whose associated open PR targets `master` and whose
 * immutable `head_sha` does not modify `.github/workflows/pr_signal.yml`.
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

      if (!run.head_sha || !SHA_RE.test(run.head_sha)) {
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

      const nonMasterPr = openPrs.find(
        (pr) => !pr.base || pr.base.ref !== 'master'
      );
      if (nonMasterPr) {
        core.warning(
          `Skipping run ${run.id} (PR #${nonMasterPr.number}): target base branch '${nonMasterPr.base ? nonMasterPr.base.ref : ''}' is not master`
        );
        skipped.push(run.id);
        continue;
      }

      const unmodified = await isSignalWorkflowUnmodified({
        github,
        owner,
        repo,
        run,
        trustedSignalHash,
        core,
      });
      if (!unmodified) {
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
approvePrSignal.fetchSignalFile = fetchSignalFile;
approvePrSignal.isSignalWorkflowUnmodified = isSignalWorkflowUnmodified;

module.exports = approvePrSignal;
