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

/**
 * Finds open pull requests whose current head commit matches `headSha`.
 * Checks recently updated open PRs first (avoiding GitHub Search indexing lag)
 * and falls back to the Search API for older open PRs.
 */
async function findOpenPrsByHeadSha({ github, owner, repo, headSha }) {
  if (!/^[0-9a-f]{40}$/.test(headSha)) {
    throw new Error(`Invalid head SHA: ${headSha}`);
  }

  const recent = await github.rest.pulls.list({
    owner,
    repo,
    state: 'open',
    sort: 'updated',
    direction: 'desc',
    per_page: 100,
  });
  const matches = recent.data.filter(
    (pr) => pr.head && pr.head.sha === headSha
  );
  if (matches.length > 0) {
    return matches;
  }

  const search = await github.rest.search.issuesAndPullRequests({
    q: `repo:${owner}/${repo} is:pr is:open ${headSha}`,
    per_page: 10,
  });
  const fallbackMatches = [];
  for (const item of search.data.items) {
    const pr = (
      await github.rest.pulls.get({
        owner,
        repo,
        pull_number: item.number,
      })
    ).data;
    if (pr.head && pr.head.sha === headSha) {
      fallbackMatches.push(pr);
    }
  }
  return fallbackMatches;
}

module.exports = findOpenPrsByHeadSha;
