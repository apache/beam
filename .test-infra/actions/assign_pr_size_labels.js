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

const SIZE_LABELS = ['size/xs', 'size/s', 'size/m', 'size/l', 'size/xl'];
const MAX_CUTOFF = 1000;

function labelForSize(totalModifications) {
  if (totalModifications < 10) return 'size/xs';
  if (totalModifications < 100) return 'size/s';
  if (totalModifications < 500) return 'size/m';
  if (totalModifications < 1000) return 'size/l';
  return 'size/xl';
}

/**
 * Assigns size/xs..size/xl labels to one or more PR numbers passed via
 * env.PR_NUMBERS (newline-separated), ignoring deleted files to match the
 * previous codelytv/pr-size-labeler configuration (ignore_file_deletions: true).
 */
async function assignPrSizeLabels({
  github,
  context,
  core,
  env = process.env,
}) {
  const { owner, repo } = context.repo;
  const prNumbers = (env.PR_NUMBERS || '')
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter((s) => /^[0-9]+$/.test(s))
    .map(Number);

  for (const prNumber of prNumbers) {
    try {
      let totalModifications = 0;
      const iterator = github.paginate.iterator(github.rest.pulls.listFiles, {
        owner,
        repo,
        pull_number: prNumber,
        per_page: 100,
      });

      for await (const { data: files } of iterator) {
        for (const file of files) {
          // Match ignore_file_deletions: true behavior
          if (file.status === 'removed') {
            continue;
          }
          totalModifications += (file.additions || 0) + (file.deletions || 0);
          if (totalModifications >= MAX_CUTOFF) {
            break;
          }
        }
        if (totalModifications >= MAX_CUTOFF) {
          break;
        }
      }

      const targetLabel = labelForSize(totalModifications);
      const existingLabels = (
        await github.paginate(github.rest.issues.listLabelsOnIssue, {
          owner,
          repo,
          issue_number: prNumber,
          per_page: 100,
        })
      ).map((l) => l.name);

      const existingSizeLabels = existingLabels.filter((l) =>
        SIZE_LABELS.includes(l)
      );
      if (
        existingSizeLabels.length === 1 &&
        existingSizeLabels[0] === targetLabel
      ) {
        core.info(
          `PR #${prNumber}: already has ${targetLabel} (${totalModifications} lines)`
        );
        continue;
      }

      for (const oldLabel of existingSizeLabels) {
        if (oldLabel !== targetLabel) {
          try {
            await github.rest.issues.removeLabel({
              owner,
              repo,
              issue_number: prNumber,
              name: oldLabel,
            });
          } catch (err) {
            if (err.status !== 404) {
              throw err;
            }
          }
        }
      }

      if (!existingSizeLabels.includes(targetLabel)) {
        await github.rest.issues.addLabels({
          owner,
          repo,
          issue_number: prNumber,
          labels: [targetLabel],
        });
      }

      core.info(
        `PR #${prNumber}: applied ${targetLabel} (${totalModifications} lines)`
      );
    } catch (err) {
      core.warning(
        `Failed to assign size label for PR #${prNumber}: ${err.message}`
      );
    }
  }
}

assignPrSizeLabels.labelForSize = labelForSize;
assignPrSizeLabels.SIZE_LABELS = SIZE_LABELS;

module.exports = assignPrSizeLabels;
