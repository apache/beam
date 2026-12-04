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

const DEFAULT_LOOKBACK_MS = 35 * 60 * 1000;
const DEFAULT_MAX_PRS_PER_RUN = 50;

/**
 * Resolves the target pull request number(s) for LabelPrs based on the trigger
 * event (workflow_run, workflow_dispatch, or schedule) and exports them to the
 * `pr_numbers` step output (newline-separated for actions/labeler).
 */
async function resolveLabelerPrs({
  github,
  context,
  core,
  env = process.env,
  nowMs = Date.now(),
  lookbackMs = DEFAULT_LOOKBACK_MS,
  maxPrsPerRun = DEFAULT_MAX_PRS_PER_RUN,
}) {
  const { owner, repo } = context.repo;
  const eventName = env.EVENT_NAME;
  const headSha = (env.HEAD_SHA || '').trim();
  const inputPr = (env.INPUT_PR || '').trim();

  let prNumbers = [];

  if (eventName === 'workflow_run') {
    if (!/^[0-9a-f]{40}$/.test(headSha)) {
      core.setFailed(`Invalid head SHA: ${headSha}`);
      return [];
    }
    // Check recently updated open PRs first to avoid GitHub Search indexing lag.
    const recent = await github.rest.pulls.list({
      owner,
      repo,
      state: 'open',
      sort: 'updated',
      direction: 'desc',
      per_page: 100,
    });
    prNumbers = recent.data
      .filter((pr) => pr.head && pr.head.sha === headSha)
      .map((pr) => pr.number);

    if (prNumbers.length === 0) {
      const search = await github.rest.search.issuesAndPullRequests({
        q: `repo:${owner}/${repo} is:pr is:open ${headSha}`,
        per_page: 10,
      });
      for (const item of search.data.items) {
        const pr = (
          await github.rest.pulls.get({
            owner,
            repo,
            pull_number: item.number,
          })
        ).data;
        if (pr.head && pr.head.sha === headSha) {
          prNumbers.push(pr.number);
        }
      }
    }
  } else if (eventName === 'workflow_dispatch' && inputPr !== '') {
    if (!/^[0-9]+$/.test(inputPr)) {
      core.setFailed(`Invalid pr_number input: ${inputPr}`);
      return [];
    }
    prNumbers = [Number(inputPr)];
  } else {
    // Schedule (or workflow_dispatch without pr_number):
    // label open PRs updated within the lookback window or missing a size/* label.
    const cutoffMs = nowMs - lookbackMs;
    const openPulls = await github.paginate(github.rest.pulls.list, {
      owner,
      repo,
      state: 'open',
      sort: 'updated',
      direction: 'desc',
      per_page: 100,
    });

    for (const pr of openPulls) {
      const updatedRecently = new Date(pr.updated_at).getTime() >= cutoffMs;
      const hasSizeLabel = (pr.labels || []).some(
        (l) => typeof l.name === 'string' && l.name.startsWith('size/')
      );
      if (updatedRecently || !hasSizeLabel) {
        prNumbers.push(pr.number);
        if (prNumbers.length >= maxPrsPerRun) {
          break;
        }
      }
    }
  }

  const uniquePrNumbers = [...new Set(prNumbers)];
  core.info(
    `Resolved ${uniquePrNumbers.length} PR(s) to label: ${uniquePrNumbers.join(', ')}`
  );
  core.setOutput('pr_numbers', uniquePrNumbers.join('\n'));
  return uniquePrNumbers;
}

module.exports = resolveLabelerPrs;
