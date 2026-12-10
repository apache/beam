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

const NEEDS_ATTESTATION_LABEL = 'needs-author-attestation';

const USER_IMPACT_PATTERNS = [
  {
    label: 'user-impact: bug',
    pattern:
      /^\s*-\s*\[[xX]\]\s+I am a Beam user fixing a real production bug\s*$/im,
  },
  {
    label: 'user-impact: config',
    pattern:
      /^\s*-\s*\[[xX]\]\s+I am a Beam user adding\/exposing configuration to unblock my use case\s*$/im,
  },
  {
    label: 'user-impact: feature',
    pattern:
      /^\s*-\s*\[[xX]\]\s+I am a Beam user adding a feature to unblock my use case\s*$/im,
  },
];

const ATTESTATION_PATTERN =
  /^\s*-\s*\[[xX]\]\s+I,\s*the PR author,\s*have personally reviewed every line of this PR\.?\s*$/im;

function isBotUser(user) {
  if (!user) return false;
  if (user.type === 'Bot') return true;
  return typeof user.login === 'string' && user.login.endsWith('[bot]');
}

function hasAuthorReviewAttestation(body) {
  return ATTESTATION_PATTERN.test(String(body || ''));
}

function parseUserImpactLabels(body) {
  const text = String(body || '');
  const labels = [];
  for (const { label, pattern } of USER_IMPACT_PATTERNS) {
    if (pattern.test(text)) {
      labels.push(label);
    }
  }
  return labels;
}

/**
 * Returns the set of user-impact:* labels that were manually removed by a
 * non-bot user on this PR so subsequent PR Signal runs respect committer
 * triage overrides.
 */
async function getManuallyRemovedUserImpactLabels(github, owner, repo, prNumber) {
  const manuallyRemoved = new Set();
  const events = await github.paginate(github.rest.issues.listEvents, {
    owner,
    repo,
    issue_number: prNumber,
    per_page: 100,
  });
  for (const event of events) {
    if (
      event.event === 'unlabeled' &&
      event.label &&
      typeof event.label.name === 'string' &&
      USER_IMPACT_PATTERNS.some((p) => p.label === event.label.name) &&
      !isBotUser(event.actor)
    ) {
      manuallyRemoved.add(event.label.name);
    } else if (
      event.event === 'labeled' &&
      event.label &&
      typeof event.label.name === 'string' &&
      !isBotUser(event.actor)
    ) {
      manuallyRemoved.delete(event.label.name);
    }
  }
  return manuallyRemoved;
}

async function removeLabelSafe(github, owner, repo, prNumber, name) {
  try {
    await github.rest.issues.removeLabel({
      owner,
      repo,
      issue_number: prNumber,
      name,
    });
  } catch (err) {
    if (err.status !== 404) {
      throw err;
    }
  }
}

/**
 * Syncs `needs-author-attestation` (for all human PRs) and `user-impact:*`
 * labels from `.github/PULL_REQUEST_TEMPLATE.md` checkboxes for the PR number
 * passed via env.PR_NUMBER.
 */
async function syncPrTemplateLabels({
  github,
  context,
  core,
  env = process.env,
}) {
  const { owner, repo } = context.repo;
  const rawPrNumber = String(env.PR_NUMBER || '').trim();
  if (!/^[0-9]+$/.test(rawPrNumber)) {
    core.info('No valid PR_NUMBER provided; skipping PR template label sync.');
    return;
  }
  const prNumber = Number(rawPrNumber);
  if (!Number.isSafeInteger(prNumber) || prNumber <= 0) {
    core.warning(`Ignoring invalid PR_NUMBER: ${rawPrNumber}`);
    return;
  }

  const prNumbers = [prNumber];

  for (const prNumber of prNumbers) {
    try {
      const pull = (
        await github.rest.pulls.get({
          owner,
          repo,
          pull_number: prNumber,
        })
      ).data;

      const existingLabels = new Set(
        (pull.labels || []).map((l) => (typeof l === 'string' ? l : l.name))
      );

      const toAdd = [];
      const toRemove = [];

      // 1. Human-review attestation label (applies to all human PRs; bots exempt)
      const needsAttestation =
        !isBotUser(pull.user) && !hasAuthorReviewAttestation(pull.body);
      if (needsAttestation && !existingLabels.has(NEEDS_ATTESTATION_LABEL)) {
        toAdd.push(NEEDS_ATTESTATION_LABEL);
      } else if (
        !needsAttestation &&
        existingLabels.has(NEEDS_ATTESTATION_LABEL)
      ) {
        toRemove.push(NEEDS_ATTESTATION_LABEL);
      }

      // 2. Beam-user impact labels
      const desiredUserImpact = new Set(parseUserImpactLabels(pull.body));
      const missingDesiredUserImpact = [...desiredUserImpact].filter(
        (label) => !existingLabels.has(label)
      );

      let manuallyRemoved = new Set();
      if (missingDesiredUserImpact.length > 0) {
        manuallyRemoved = await getManuallyRemovedUserImpactLabels(
          github,
          owner,
          repo,
          prNumber
        );
      }

      for (const { label } of USER_IMPACT_PATTERNS) {
        if (desiredUserImpact.has(label)) {
          if (!existingLabels.has(label) && !manuallyRemoved.has(label)) {
            toAdd.push(label);
          }
        } else if (existingLabels.has(label)) {
          toRemove.push(label);
        }
      }

      if (toAdd.length === 0 && toRemove.length === 0) {
        core.info(`PR #${prNumber}: PR template labels already up to date`);
        continue;
      }

      for (const label of toRemove) {
        await removeLabelSafe(github, owner, repo, prNumber, label);
      }
      if (toAdd.length > 0) {
        await github.rest.issues.addLabels({
          owner,
          repo,
          issue_number: prNumber,
          labels: toAdd,
        });
      }

      core.info(
        `PR #${prNumber}: template labels synced (added=[${toAdd.join(', ')}], removed=[${toRemove.join(', ')}])`
      );
    } catch (err) {
      core.warning(
        `Failed to sync PR template labels for PR #${prNumber}: ${err.message}`
      );
    }
  }
}

syncPrTemplateLabels.NEEDS_ATTESTATION_LABEL = NEEDS_ATTESTATION_LABEL;
syncPrTemplateLabels.USER_IMPACT_PATTERNS = USER_IMPACT_PATTERNS;
syncPrTemplateLabels.isBotUser = isBotUser;
syncPrTemplateLabels.hasAuthorReviewAttestation = hasAuthorReviewAttestation;
syncPrTemplateLabels.parseUserImpactLabels = parseUserImpactLabels;

module.exports = syncPrTemplateLabels;
