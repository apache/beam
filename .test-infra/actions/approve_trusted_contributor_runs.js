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
const {
  SIGNAL_WORKFLOW_PATH,
  DEFAULT_LOOKBACK_DAYS,
} = require('./approve_pr_signal.js');

const REVIEWERS_PATH = '.github/REVIEWERS.yml';
const ALLOWLIST_KEY = 'trustedContributors';
const SHA_RE = /^[0-9a-f]{40}$/;
// GitHub usernames: 1-39 alphanumeric chars or single interior hyphens.
const GITHUB_LOGIN_RE = /^[a-z0-9](?:[a-z0-9]|-(?=[a-z0-9])){0,38}$/i;

const PROTECTED_PATHS = [
  { path: '.github/workflows', type: 'tree' },
  { path: '.github/actions', type: 'tree' },
  { path: '.test-infra/actions', type: 'tree' },
  { path: '.asf.yaml', type: 'blob' },
  { path: '.github/REVIEWERS.yml', type: 'blob' },
];

/**
 * Parses the top-level `trustedContributors` YAML list (`[]` or block list)
 * without external dependencies, failing closed on unexpected syntax or logins.
 */
function parseTrustedContributors(yamlText) {
  const lines = yamlText.replace(/\r\n/g, '\n').split('\n');
  const logins = new Set();
  let found = false;

  for (let i = 0; i < lines.length; i++) {
    const match = lines[i].match(/^trustedContributors\s*:(.*)$/);
    if (!match) {
      continue;
    }
    if (found) {
      throw new Error(`Duplicate ${ALLOWLIST_KEY} key in ${REVIEWERS_PATH}`);
    }
    found = true;

    const rest = match[1].replace(/\s*#.*$/, '').trim();
    if (rest === '[]') {
      continue;
    }
    if (rest !== '') {
      throw new Error(
        `Unsupported inline value for ${ALLOWLIST_KEY}: ${rest}`
      );
    }

    for (let j = i + 1; j < lines.length; j++) {
      const line = lines[j];
      if (/^\s*(?:#.*)?$/.test(line)) {
        continue;
      }
      if (/^\S/.test(line)) {
        i = j - 1;
        break;
      }
      const itemMatch = line.match(/^\s+-\s+(.+)$/);
      if (!itemMatch) {
        throw new Error(
          `Invalid ${ALLOWLIST_KEY} entry on line ${j + 1}: ${line.trim()}`
        );
      }
      const raw = itemMatch[1].replace(/\s*#.*$/, '').trim();
      const unquoted = raw.replace(/^(['"])(.*)\1$/, '$2');
      if (!GITHUB_LOGIN_RE.test(unquoted)) {
        throw new Error(
          `Invalid GitHub login in ${ALLOWLIST_KEY} on line ${j + 1}: ${raw}`
        );
      }
      logins.add(unquoted.toLowerCase());
      i = j;
    }
  }

  return logins;
}

function isTrustedUser(user, trustedLogins) {
  return Boolean(
    user &&
      user.type === 'User' &&
      typeof user.login === 'string' &&
      trustedLogins.has(user.login.toLowerCase())
  );
}

async function getTree({ github, owner, repo, treeSha, treeCache }) {
  if (treeCache.has(treeSha)) {
    return treeCache.get(treeSha);
  }
  const resp = await github.rest.git.getTree({
    owner,
    repo,
    tree_sha: treeSha,
  });
  const data = resp && resp.data;
  if (!data || data.truncated || !Array.isArray(data.tree)) {
    throw new Error(`Incomplete or invalid git tree at ${treeSha}`);
  }
  treeCache.set(treeSha, data.tree);
  return data.tree;
}

async function getPathSha({
  github,
  owner,
  repo,
  commitSha,
  targetPath,
  expectedType,
  treeCache,
}) {
  const parts = targetPath.split('/');
  let currentSha = commitSha;

  for (let i = 0; i < parts.length; i++) {
    const entries = await getTree({
      github,
      owner,
      repo,
      treeSha: currentSha,
      treeCache,
    });
    const entry = entries.find((e) => e.path === parts[i]);
    const wantType = i < parts.length - 1 ? 'tree' : expectedType;
    const validMode =
      wantType === 'tree'
        ? entry && entry.mode === '040000'
        : entry && (entry.mode === '100644' || entry.mode === '100755');
    if (
      !entry ||
      entry.type !== wantType ||
      !validMode ||
      typeof entry.sha !== 'string' ||
      !SHA_RE.test(entry.sha)
    ) {
      throw new Error(
        `Missing or invalid ${wantType} at ${targetPath} (${commitSha})`
      );
    }
    currentSha = entry.sha;
  }

  return currentSha;
}

/**
 * Verifies every protected path at immutable `headSha` matches its merge base
 * with `master` (or current `master`), avoiding TOCTOU and file-list truncation.
 */
async function areProtectedPathsUnmodified({
  github,
  owner,
  repo,
  headSha,
  treeCache,
  core,
}) {
  try {
    const compare = await github.rest.repos.compareCommitsWithBasehead({
      owner,
      repo,
      basehead: `master...${headSha}`,
    });
    const data = compare && compare.data;
    const mergeBaseSha = data && data.merge_base_commit && data.merge_base_commit.sha;
    const baseSha = data && data.base_commit && data.base_commit.sha;
    if (!SHA_RE.test(mergeBaseSha || '') || !SHA_RE.test(baseSha || '')) {
      throw new Error(`Unable to resolve base/merge-base SHAs for ${headSha}`);
    }

    for (const { path: targetPath, type } of PROTECTED_PATHS) {
      const headEntrySha = await getPathSha({
        github,
        owner,
        repo,
        commitSha: headSha,
        targetPath,
        expectedType: type,
        treeCache,
      });
      const mergeBaseEntrySha = await getPathSha({
        github,
        owner,
        repo,
        commitSha: mergeBaseSha,
        targetPath,
        expectedType: type,
        treeCache,
      });
      if (headEntrySha === mergeBaseEntrySha) {
        continue;
      }
      const baseEntrySha = await getPathSha({
        github,
        owner,
        repo,
        commitSha: baseSha,
        targetPath,
        expectedType: type,
        treeCache,
      });
      if (headEntrySha !== baseEntrySha) {
        core.warning(
          `Skipping ${headSha}: modifies protected path ${targetPath} relative to merge base ${mergeBaseSha}`
        );
        return false;
      }
    }
    return true;
  } catch (err) {
    core.warning(
      `Skipping ${headSha}: failed to verify protected paths: ${err.message}`
    );
    return false;
  }
}

/**
 * Approves pending (`action_required`) `pull_request` CI runs on ready-for-review
 * fork PRs targeting `master` from users listed in `trustedContributors` in
 * `.github/REVIEWERS.yml`, provided no protected path was modified.
 */
async function approveTrustedContributorRuns({
  github,
  context,
  core,
  reviewersPath = path.resolve(REVIEWERS_PATH),
  nowMs = Date.now(),
  lookbackDays = DEFAULT_LOOKBACK_DAYS,
}) {
  const trustedLogins = parseTrustedContributors(
    fs.readFileSync(reviewersPath, 'utf8')
  );
  if (trustedLogins.size === 0) {
    core.info(`No users configured in ${ALLOWLIST_KEY}; skipping.`);
    return { approved: [], skipped: [] };
  }

  const { owner, repo } = context.repo;
  const baseFullName = `${owner}/${repo}`;
  const cutoffIso = new Date(nowMs - lookbackDays * 24 * 60 * 60 * 1000)
    .toISOString()
    .replace(/\.\d{3}Z$/, 'Z');

  const openPulls = await github.paginate(github.rest.pulls.list, {
    owner,
    repo,
    state: 'open',
    base: 'master',
    per_page: 100,
  });

  const eligiblePulls = openPulls.filter(
    (pr) =>
      pr &&
      !pr.draft &&
      pr.base &&
      pr.base.ref === 'master' &&
      pr.head &&
      SHA_RE.test(pr.head.sha || '') &&
      typeof pr.head.ref === 'string' &&
      pr.head.ref.length > 0 &&
      pr.head.repo &&
      typeof pr.head.repo.full_name === 'string' &&
      pr.head.repo.full_name !== baseFullName &&
      isTrustedUser(pr.user, trustedLogins) &&
      isTrustedUser(pr.head.repo.owner, trustedLogins)
  );

  if (eligiblePulls.length === 0) {
    core.info('No eligible ready-for-review fork PRs from trusted contributors.');
    return { approved: [], skipped: [] };
  }

  const treeCache = new Map();
  const shaVerifiedCache = new Map();
  const approved = [];
  const skipped = [];

  for (const pr of eligiblePulls) {
    const headSha = pr.head.sha;
    const runs = await github.paginate(
      github.rest.actions.listWorkflowRunsForRepo,
      {
        owner,
        repo,
        event: 'pull_request',
        status: 'action_required',
        head_sha: headSha,
        created: `>=${cutoffIso}`,
        per_page: 100,
      }
    );

    const pendingRuns = runs.filter(
      (run) =>
        run &&
        run.event === 'pull_request' &&
        run.conclusion === 'action_required' &&
        run.head_sha === headSha &&
        typeof run.path === 'string' &&
        run.path.startsWith('.github/workflows/') &&
        run.path !== SIGNAL_WORKFLOW_PATH &&
        run.head_repository &&
        run.head_repository.full_name === pr.head.repo.full_name &&
        run.head_branch === pr.head.ref
    );

    const candidateRuns = [];
    for (const run of pendingRuns) {
      if (
        !isTrustedUser(run.actor, trustedLogins) ||
        !isTrustedUser(run.triggering_actor, trustedLogins)
      ) {
        core.warning(
          `Skipping run ${run.id} (PR #${pr.number}): untrusted actor or triggering_actor`
        );
        skipped.push(run.id);
        continue;
      }
      candidateRuns.push(run);
    }

    if (candidateRuns.length === 0) {
      continue;
    }

    let safe;
    if (shaVerifiedCache.has(headSha)) {
      safe = shaVerifiedCache.get(headSha);
    } else {
      safe = await areProtectedPathsUnmodified({
        github,
        owner,
        repo,
        headSha,
        treeCache,
        core,
      });
      shaVerifiedCache.set(headSha, safe);
    }

    if (!safe) {
      for (const run of candidateRuns) {
        skipped.push(run.id);
      }
      continue;
    }

    for (const run of candidateRuns) {
      try {
        await github.rest.actions.approveWorkflowRun({
          owner,
          repo,
          run_id: run.id,
        });
        approved.push(run.id);
        core.info(`Approved run ${run.id} (${run.path}) for PR #${pr.number}`);
      } catch (err) {
        skipped.push(run.id);
        core.warning(
          `Failed to approve run ${run.id} for PR #${pr.number}: ${err.message}`
        );
      }
    }
  }

  return { approved, skipped };
}

approveTrustedContributorRuns.PROTECTED_PATHS = PROTECTED_PATHS;
approveTrustedContributorRuns.parseTrustedContributors =
  parseTrustedContributors;
approveTrustedContributorRuns.areProtectedPathsUnmodified =
  areProtectedPathsUnmodified;

module.exports = approveTrustedContributorRuns;
