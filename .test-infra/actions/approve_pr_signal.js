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

const SIGNAL_WORKFLOW_FILE = 'pr_signal.yml';
const GITHUB_DIR_PATH = '.github';
const WORKFLOWS_DIR_NAME = 'workflows';
const SIGNAL_WORKFLOW_PATH = `${GITHUB_DIR_PATH}/${WORKFLOWS_DIR_NAME}/${SIGNAL_WORKFLOW_FILE}`;
const SHA_RE = /^[0-9a-f]{40}$/;
const DEFAULT_LOOKBACK_DAYS = 7;

function sha256(buf) {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

/**
 * Fetches `.github/workflows/pr_signal.yml` at an immutable commit SHA on
 * `owner/repo`, rejecting symlinks/directories/submodules and distinguishing
 * HTTP 404 (`not_found`) from other API errors (`error`).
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
      return {
        status: 'not_found',
        reason: err.message || 'Not Found',
      };
    }
    return {
      status: 'error',
      reason: err ? err.message : String(err),
    };
  }
}

/**
 * Verifies that `.github` and `.github/workflows` are real git directories
 * (not symlinks, regular files, submodules, or missing) at an immutable commit
 * SHA. This ensures a 404 on `.github/workflows/pr_signal.yml` is genuine file
 * absence rather than a parent-path symlink/file replacement or missing ref.
 */
async function verifyWorkflowsParentDirs({ github, owner, repo, ref }) {
  let resp;
  try {
    resp = await github.rest.repos.getContent({
      owner,
      repo,
      path: GITHUB_DIR_PATH,
      ref,
    });
  } catch (err) {
    return {
      ok: false,
      reason: `failed to inspect ${GITHUB_DIR_PATH} at ${ref}: ${err ? err.message : String(err)}`,
    };
  }

  const entries = resp && resp.data;
  if (!Array.isArray(entries)) {
    return {
      ok: false,
      reason: `${GITHUB_DIR_PATH} at ${ref} is not a directory (type=${entries && entries.type})`,
    };
  }

  const workflowsEntry = entries.find(
    (entry) => entry && entry.name === WORKFLOWS_DIR_NAME
  );
  if (
    !workflowsEntry ||
    workflowsEntry.type !== 'dir' ||
    typeof workflowsEntry.sha !== 'string' ||
    !SHA_RE.test(workflowsEntry.sha)
  ) {
    return {
      ok: false,
      reason: `${GITHUB_DIR_PATH}/${WORKFLOWS_DIR_NAME} at ${ref} is not a real directory (type=${workflowsEntry ? workflowsEntry.type : 'missing'}, sha=${workflowsEntry ? workflowsEntry.sha : 'missing'})`,
    };
  }

  return { ok: true };
}

/**
 * Verifies that the immutable commit `run.head_sha` leaves
 * `.github/workflows/pr_signal.yml` unmodified relative to its merge base with
 * `master` (matching `master`'s current `trustedSignalHash`, matching the
 * merge-base blob SHA, or absent at both `run.head_sha` and `merge_base` with
 * real `.github` and `.github/workflows` directories at both commits so a
 * 3-way merge keeps `master`'s untouched workflow).
 *
 * Inspecting the immutable commit SHA directly on `owner/repo` eliminates
 * TOCTOU races from force-pushing between PR lookup and file inspection,
 * avoids GitHub's `pulls.listFiles` 3,000-file truncation limit, and fails
 * closed on deletions, symlinks/submodules, or API errors.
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

  if (headFile.status === 'not_found') {
    const baseFile = await fetchSignalFile({
      github,
      owner,
      repo,
      ref: mergeBaseSha,
    });
    if (baseFile.status !== 'not_found') {
      const detail =
        baseFile.status === 'file'
          ? `commit ${run.head_sha} deletes ${SIGNAL_WORKFLOW_PATH} relative to merge base ${mergeBaseSha}`
          : `unable to verify ${SIGNAL_WORKFLOW_PATH} at merge base ${mergeBaseSha}: ${baseFile.reason}`;
      core.warning(`Skipping run ${run.id}: ${detail}`);
      return false;
    }

    const headParentCheck = await verifyWorkflowsParentDirs({
      github,
      owner,
      repo,
      ref: run.head_sha,
    });
    if (!headParentCheck.ok) {
      core.warning(`Skipping run ${run.id}: ${headParentCheck.reason}`);
      return false;
    }

    const baseParentCheck = await verifyWorkflowsParentDirs({
      github,
      owner,
      repo,
      ref: mergeBaseSha,
    });
    if (!baseParentCheck.ok) {
      core.warning(`Skipping run ${run.id}: ${baseParentCheck.reason}`);
      return false;
    }

    return true;
  }

  if (headFile.status !== 'file') {
    core.warning(
      `Skipping run ${run.id}: unable to verify ${SIGNAL_WORKFLOW_PATH} at ${run.head_sha}: ${headFile.reason}`
    );
    return false;
  }

  // Fast path: head's regular file matches current master byte-for-byte.
  if (sha256(headFile.bytes) === trustedSignalHash) {
    return true;
  }

  const baseFile = await fetchSignalFile({
    github,
    owner,
    repo,
    ref: mergeBaseSha,
  });
  if (baseFile.status !== 'file') {
    core.warning(
      `Skipping run ${run.id}: unable to verify ${SIGNAL_WORKFLOW_PATH} at merge base ${mergeBaseSha}: ${baseFile.reason}`
    );
    return false;
  }

  // Unmodified relative to merge base on master: 3-way merge keeps master's file.
  if (headFile.sha === baseFile.sha) {
    return true;
  }

  core.warning(
    `Skipping run ${run.id}: commit ${run.head_sha} modifies ${SIGNAL_WORKFLOW_PATH} relative to merge base ${mergeBaseSha}`
  );
  return false;
}

/**
 * Lists recent pending (`action_required`) runs of `.github/workflows/pr_signal.yml`,
 * loads open PRs once into an in-memory map keyed by `head.sha`, and approves each
 * run whose associated open PR targets `master` and whose immutable `head_sha`
 * leaves `.github/workflows/pr_signal.yml` unmodified relative to its merge base
 * with `master` (including pre-`pr_signal.yml` forks with real parent directories).
 */
async function approvePrSignal({
  github,
  context,
  core,
  trustedWorkflowPath = path.resolve(SIGNAL_WORKFLOW_PATH),
  nowMs = Date.now(),
  lookbackDays = DEFAULT_LOOKBACK_DAYS,
}) {
  const { owner, repo } = context.repo;
  const trustedSignalHash = sha256(fs.readFileSync(trustedWorkflowPath));

  const cutoffIso = new Date(nowMs - lookbackDays * 24 * 60 * 60 * 1000)
    .toISOString()
    .replace(/\.\d{3}Z$/, 'Z');

  const runs = await github.paginate(github.rest.actions.listWorkflowRuns, {
    owner,
    repo,
    workflow_id: SIGNAL_WORKFLOW_FILE,
    event: 'pull_request',
    status: 'action_required',
    created: `>=${cutoffIso}`,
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

  const openPulls = await github.paginate(github.rest.pulls.list, {
    owner,
    repo,
    state: 'open',
    per_page: 100,
  });
  const openPrsBySha = new Map();
  for (const pr of openPulls) {
    const sha = pr && pr.head && pr.head.sha;
    if (sha && SHA_RE.test(sha)) {
      if (!openPrsBySha.has(sha)) {
        openPrsBySha.set(sha, []);
      }
      openPrsBySha.get(sha).push(pr);
    }
  }

  const shaVerificationCache = new Map();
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

      const openPrs = openPrsBySha.get(run.head_sha) || [];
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

      let unmodified;
      if (shaVerificationCache.has(run.head_sha)) {
        unmodified = shaVerificationCache.get(run.head_sha);
      } else {
        unmodified = await isSignalWorkflowUnmodified({
          github,
          owner,
          repo,
          run,
          trustedSignalHash,
          core,
        });
        shaVerificationCache.set(run.head_sha, unmodified);
      }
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
approvePrSignal.DEFAULT_LOOKBACK_DAYS = DEFAULT_LOOKBACK_DAYS;
approvePrSignal.fetchSignalFile = fetchSignalFile;
approvePrSignal.verifyWorkflowsParentDirs = verifyWorkflowsParentDirs;
approvePrSignal.isSignalWorkflowUnmodified = isSignalWorkflowUnmodified;

module.exports = approvePrSignal;
