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

const findOpenPrsByHeadSha = require('./find_open_prs_by_head_sha.js');

/**
 * Resolves the target pull request number(s) for LabelPrs from a workflow_run
 * head SHA or workflow_dispatch input and exports them to the `pr_numbers`
 * output (newline-separated for actions/labeler).
 */
async function resolveLabelerPrs({
  github,
  context,
  core,
  env = process.env,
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
    const openPrs = await findOpenPrsByHeadSha({
      github,
      owner,
      repo,
      headSha,
    });
    prNumbers = openPrs.map((pr) => pr.number);
  } else if (eventName === 'workflow_dispatch') {
    if (!/^[0-9]+$/.test(inputPr)) {
      core.setFailed(`Invalid pr_number input: ${inputPr}`);
      return [];
    }
    prNumbers = [Number(inputPr)];
  } else {
    core.warning(`Unsupported event for LabelPrs: ${eventName}`);
  }

  const uniquePrNumbers = [...new Set(prNumbers)];
  core.info(
    `Resolved ${uniquePrNumbers.length} PR(s) to label: ${uniquePrNumbers.join(', ')}`
  );
  core.setOutput('pr_numbers', uniquePrNumbers.join('\n'));
  return uniquePrNumbers;
}

module.exports = resolveLabelerPrs;
