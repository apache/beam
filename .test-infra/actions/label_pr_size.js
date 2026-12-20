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

const SIZE_LABELS = new Set([
  'size/xs',
  'size/s',
  'size/m',
  'size/l',
  'size/xl',
]);

function sizeLabelForLines(linesChanged) {
  if (linesChanged < 10) {
    return 'size/xs';
  }
  if (linesChanged < 50) {
    return 'size/s';
  }
  if (linesChanged < 250) {
    return 'size/m';
  }
  if (linesChanged < 1000) {
    return 'size/l';
  }
  return 'size/xl';
}

/**
 * Applies the matching `size/*` label to an open pull request based on
 * `additions + deletions`, removing any stale `size/*` labels.
 */
async function labelPrSize({ github, context, core, prNumber }) {
  const num = Number(prNumber);
  if (!Number.isSafeInteger(num) || num <= 0) {
    core.warning(`Ignoring invalid PR number: ${prNumber}`);
    return null;
  }

  const { owner, repo } = context.repo;
  const { data: pull } = await github.rest.pulls.get({
    owner,
    repo,
    pull_number: num,
  });

  if (pull.state !== 'open') {
    core.info(`PR #${num} is ${pull.state}; skipping size label.`);
    return null;
  }

  const linesChanged = (pull.additions || 0) + (pull.deletions || 0);
  const target = sizeLabelForLines(linesChanged);
  const existing = (pull.labels || [])
    .map((l) => (l && typeof l === 'object' ? l.name : l))
    .filter((name) => SIZE_LABELS.has(name));

  for (const oldLabel of existing) {
    if (oldLabel === target) {
      continue;
    }
    try {
      await github.rest.issues.removeLabel({
        owner,
        repo,
        issue_number: num,
        name: oldLabel,
      });
    } catch (err) {
      if (!err || err.status !== 404) {
        throw err;
      }
    }
  }

  if (!existing.includes(target)) {
    await github.rest.issues.addLabels({
      owner,
      repo,
      issue_number: num,
      labels: [target],
    });
    core.info(`Applied ${target} to PR #${num} (${linesChanged} lines changed).`);
  } else {
    core.info(`PR #${num} already has ${target} (${linesChanged} lines changed).`);
  }

  return target;
}

labelPrSize.SIZE_LABELS = SIZE_LABELS;
labelPrSize.sizeLabelForLines = sizeLabelForLines;

module.exports = labelPrSize;
