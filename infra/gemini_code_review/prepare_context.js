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

module.exports = async function prepareContext({ github, context, core }) {
  const fs = require('fs');
  const path = require('path');

  const owner = context.repo.owner;
  const repo = context.repo.repo;
  const prNumber = Number(process.env.PR_NUMBER);

  const ctxDir = path.resolve('pr_context');
  const headFilesDir = path.join(ctxDir, 'head_files');
  fs.rmSync(ctxDir, { recursive: true, force: true });
  fs.mkdirSync(headFilesDir, { recursive: true });

  function parseDiffHunks(patch) {
    const right = [];
    const left = [];
    if (!patch) return { right, left };
    let rCur = null;
    let lCur = null;
    let rHunk = null;
    let lHunk = null;
    const flush = () => {
      if (rHunk && rHunk.length > 0) {
        right.push([rHunk[0], rHunk[rHunk.length - 1]]);
      }
      if (lHunk && lHunk.length > 0) {
        left.push([lHunk[0], lHunk[lHunk.length - 1]]);
      }
      rHunk = null;
      lHunk = null;
    };
    for (const line of patch.split('\n')) {
      const match = line.match(/^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@/);
      if (match) {
        flush();
        lCur = Number(match[1]);
        rCur = Number(match[2]);
        rHunk = [];
        lHunk = [];
        continue;
      }
      if (rCur === null) continue;
      if (line.startsWith('+')) {
        rHunk.push(rCur++);
      } else if (line.startsWith('-')) {
        lHunk.push(lCur++);
      } else if (line.startsWith(' ')) {
        rHunk.push(rCur++);
        lHunk.push(lCur++);
      }
    }
    flush();
    return { right, left };
  }

  function truncateText(text, maxBytes, label) {
    const buf = Buffer.from(text, 'utf8');
    if (buf.length <= maxBytes) return text;
    const decoder = new TextDecoder('utf-8');
    return (
      decoder.decode(buf.subarray(0, maxBytes), { stream: true }) +
      `\n\n[... ${label} truncated at ${maxBytes} bytes (total ${buf.length} bytes) ...]\n`
    );
  }

  const { data: pr } = await github.rest.pulls.get({
    owner,
    repo,
    pull_number: prNumber,
  });
  const headSha = pr.head.sha;
  fs.writeFileSync(path.join(ctxDir, 'head_sha.txt'), headSha, 'utf8');

  const [commits, files, reviews, reviewComments, issueComments] = await Promise.all([
    github.paginate(github.rest.pulls.listCommits, {
      owner,
      repo,
      pull_number: prNumber,
      per_page: 100,
    }),
    github.paginate(github.rest.pulls.listFiles, {
      owner,
      repo,
      pull_number: prNumber,
      per_page: 100,
    }),
    github.paginate(github.rest.pulls.listReviews, {
      owner,
      repo,
      pull_number: prNumber,
      per_page: 100,
    }),
    github.paginate(github.rest.pulls.listReviewComments, {
      owner,
      repo,
      pull_number: prNumber,
      per_page: 100,
    }),
    github.paginate(github.rest.issues.listComments, {
      owner,
      repo,
      issue_number: prNumber,
      per_page: 100,
    }),
  ]);

  const validLines = {};
  const longJavaLines = [];
  for (const f of files) {
    validLines[f.filename] = parseDiffHunks(f.patch);
    if (f.filename.endsWith('.java') && f.patch) {
      let rCur = null;
      for (const line of f.patch.split('\n')) {
        const match = line.match(/^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@/);
        if (match) {
          rCur = Number(match[1]);
          continue;
        }
        if (rCur === null) continue;
        if (line.startsWith('+')) {
          const content = line.slice(1).replace(/\r$/, '');
          const trimmed = content.trim();
          if (
            content.length > 100 &&
            !trimmed.startsWith('import ') &&
            !trimmed.startsWith('package ') &&
            !content.includes('http://') &&
            !content.includes('https://')
          ) {
            longJavaLines.push(`${f.filename}:${rCur} (${content.length} chars): ${content}`);
          }
          rCur++;
        } else if (line.startsWith(' ')) {
          rCur++;
        }
      }
    }
  }
  fs.writeFileSync(
    path.join(ctxDir, 'valid_lines.json'),
    JSON.stringify(validLines, null, 2),
    'utf8'
  );
  fs.writeFileSync(
    path.join(ctxDir, 'java_line_length.txt'),
    longJavaLines.length ? longJavaLines.join('\n') + '\n' : '',
    'utf8'
  );

  function addDiffLineNumbers(diffText) {
    let lCur = null;
    let rCur = null;
    let lRem = 0;
    let rRem = 0;
    const out = [];
    for (const line of diffText.split('\n')) {
      if (line.startsWith('diff --git ') || line.startsWith('--- ') || line.startsWith('+++ ')) {
        lCur = null;
        rCur = null;
        lRem = 0;
        rRem = 0;
        out.push(line);
        continue;
      }
      const match = line.match(/^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/);
      if (match) {
        lCur = Number(match[1]);
        lRem = match[2] === undefined ? 1 : Number(match[2]);
        rCur = Number(match[3]);
        rRem = match[4] === undefined ? 1 : Number(match[4]);
        out.push(line);
        continue;
      }
      if (lCur === null || rCur === null) {
        out.push(line);
      } else if (line.startsWith('\\')) {
        out.push(line);
      } else if (line.startsWith('+') && rRem > 0) {
        out.push(`[L    |R${String(rCur++).padStart(4)}] ${line}`);
        rRem--;
      } else if (line.startsWith('-') && lRem > 0) {
        out.push(`[L${String(lCur++).padStart(4)}|R    ] ${line}`);
        lRem--;
      } else if (line.startsWith(' ') && lRem > 0 && rRem > 0) {
        out.push(`[L${String(lCur++).padStart(4)}|R${String(rCur++).padStart(4)}] ${line}`);
        lRem--;
        rRem--;
      } else {
        lCur = null;
        rCur = null;
        lRem = 0;
        rRem = 0;
        out.push(line);
      }
    }
    return out.join('\n');
  }

  // Unified PR diff (with fallback to assembling per-file patches when GitHub returns 406).
  let fullDiff = '';
  try {
    const diffResp = await github.rest.pulls.get({
      owner,
      repo,
      pull_number: prNumber,
      mediaType: { format: 'diff' },
    });
    fullDiff = typeof diffResp.data === 'string' ? diffResp.data : '';
  } catch (err) {
    core.info(`Could not fetch unified PR diff (${err.message}); falling back to file patches.`);
    fullDiff = files
      .filter(f => f.patch)
      .map(f => `diff --git a/${f.filename} b/${f.filename}\n${f.patch}`)
      .join('\n\n');
  }
  fs.writeFileSync(
    path.join(ctxDir, 'pr.diff'),
    truncateText(fullDiff, 500_000, 'pr.diff'),
    'utf8'
  );
  fs.writeFileSync(
    path.join(ctxDir, 'pr.numbered.diff'),
    truncateText(addDiffLineNumbers(fullDiff), 600_000, 'pr.numbered.diff'),
    'utf8'
  );

  // Incremental diff since the most recent Gemini review, if any.
  const priorGeminiReviews = reviews
    .filter(
      r =>
        r.user &&
        r.user.login === 'github-actions[bot]' &&
        typeof r.body === 'string' &&
        r.body.includes('/gemini review') &&
        r.commit_id
    )
    .sort((a, b) => String(a.submitted_at || '').localeCompare(String(b.submitted_at || '')));
  const lastGeminiReview = priorGeminiReviews.length > 0
    ? priorGeminiReviews[priorGeminiReviews.length - 1]
    : null;
  const lastGeminiSha = lastGeminiReview ? lastGeminiReview.commit_id : null;

  if (lastGeminiSha && lastGeminiSha !== headSha) {
    try {
      const incResp = await github.rest.repos.compareCommitsWithBasehead({
        owner,
        repo,
        basehead: `${lastGeminiSha}...${headSha}`,
        mediaType: { format: 'diff' },
      });
      const incDiff = typeof incResp.data === 'string' ? incResp.data : '';
      if (incDiff) {
        fs.writeFileSync(
          path.join(ctxDir, 'incremental.diff'),
          truncateText(incDiff, 250_000, 'incremental.diff'),
          'utf8'
        );
      }
    } catch (err) {
      core.info(`Could not compute incremental diff ${lastGeminiSha}...${headSha}: ${err.message}`);
    }
  }

  // Copy full head-SHA contents of modified/added non-binary files for surrounding context.
  const MAX_HEAD_FILES = 40;
  const MAX_FILE_BYTES = 250_000;
  const fetchedHeadFiles = [];
  const skippedHeadFiles = [];
  const headOwner = pr.head.repo ? pr.head.repo.owner.login : owner;
  const headRepo = pr.head.repo ? pr.head.repo.name : repo;

  for (const f of files) {
    if (f.status === 'removed') continue;
    if (fetchedHeadFiles.length >= MAX_HEAD_FILES) {
      skippedHeadFiles.push({ filename: f.filename, reason: 'max_files_cap' });
      continue;
    }
    if (!f.patch) {
      skippedHeadFiles.push({ filename: f.filename, reason: 'binary_or_large_patch' });
      continue;
    }
    const destPath = path.resolve(headFilesDir, f.filename);
    if (!destPath.startsWith(headFilesDir + path.sep)) {
      skippedHeadFiles.push({ filename: f.filename, reason: 'invalid_path' });
      continue;
    }
    try {
      const { data } = await github.rest.repos.getContent({
        owner: headOwner,
        repo: headRepo,
        path: f.filename,
        ref: headSha,
      });
      if (!Array.isArray(data) && data.type === 'file' && data.encoding === 'base64' && typeof data.content === 'string') {
        if (data.size > MAX_FILE_BYTES) {
          skippedHeadFiles.push({ filename: f.filename, reason: `size_${data.size}` });
          continue;
        }
        const decoded = Buffer.from(data.content, 'base64');
        if (decoded.includes(0)) {
          skippedHeadFiles.push({ filename: f.filename, reason: 'binary_content' });
          continue;
        }
        fs.mkdirSync(path.dirname(destPath), { recursive: true });
        fs.writeFileSync(destPath, decoded);
        fetchedHeadFiles.push(f.filename);
      } else {
        skippedHeadFiles.push({ filename: f.filename, reason: 'non_file_entry' });
      }
    } catch (err) {
      skippedHeadFiles.push({ filename: f.filename, reason: `fetch_error: ${err.message}` });
    }
  }

  const safeChangedFiles = files
    .map(f => f.filename)
    .filter(name => path.resolve(headFilesDir, name).startsWith(headFilesDir + path.sep));
  fs.writeFileSync(
    path.join(ctxDir, 'changed_files.txt'),
    safeChangedFiles.join('\n') + (safeChangedFiles.length ? '\n' : ''),
    'utf8'
  );

  // Fetch review thread resolution metadata via GraphQL when available.
  const threadStateByCommentId = {};
  try {
    const gql = await github.graphql(
      `query($owner: String!, $repo: String!, $prNumber: Int!) {
        repository(owner: $owner, name: $repo) {
          pullRequest(number: $prNumber) {
            reviewThreads(first: 100) {
              nodes {
                isResolved
                isOutdated
                comments(first: 50) {
                  nodes {
                    databaseId
                  }
                }
              }
            }
          }
        }
      }`,
      { owner, repo, prNumber }
    );
    const nodes = gql?.repository?.pullRequest?.reviewThreads?.nodes || [];
    for (const t of nodes) {
      for (const c of (t.comments?.nodes || [])) {
        if (c && c.databaseId) {
          threadStateByCommentId[c.databaseId] = {
            isResolved: Boolean(t.isResolved),
            isOutdated: Boolean(t.isOutdated),
          };
        }
      }
    }
  } catch (err) {
    core.info(`GraphQL reviewThreads query unavailable: ${err.message}`);
  }

  const threadsPayload = {
    reviews: reviews.map(r => {
      const isPriorGeminiBot =
        r.user?.login === 'github-actions[bot]' &&
        typeof r.body === 'string' &&
        r.body.includes('/gemini review');
      return {
        id: r.id,
        user: r.user?.login || null,
        state: r.state,
        commit_id: r.commit_id,
        submitted_at: r.submitted_at,
        // Omit prior bot summary prose so re-reviews analyze independently without parroting.
        body: isPriorGeminiBot ? null : truncateText(String(r.body || ''), 4000, 'review body'),
      };
    }),
    inline_comments: reviewComments.map(c => ({
      id: c.id,
      in_reply_to_id: c.in_reply_to_id || null,
      user: c.user?.login || null,
      path: c.path,
      line: c.line || c.original_line || null,
      side: c.side || null,
      commit_id: c.commit_id,
      created_at: c.created_at,
      ...(threadStateByCommentId[c.id] || {}),
      body: truncateText(String(c.body || ''), 4000, 'inline comment'),
    })),
    issue_comments: issueComments.slice(-30).map(c => ({
      id: c.id,
      user: c.user?.login || null,
      created_at: c.created_at,
      body: truncateText(String(c.body || ''), 4000, 'issue comment'),
    })),
  };
  // Stage threads.json outside the workspace during Pass 1 (Hunter) so prior
  // human/bot threads cannot physically be read or anchor the blind bug hunt.
  const threadsOutPath = process.env.RUNNER_TEMP
    ? path.join(process.env.RUNNER_TEMP, 'gemini_review_threads.json')
    : path.resolve('verifier_only', 'threads.json');
  fs.mkdirSync(path.dirname(threadsOutPath), { recursive: true });
  fs.writeFileSync(
    threadsOutPath,
    JSON.stringify(threadsPayload, null, 2),
    'utf8'
  );

  // Check runs & annotations on headSha (pure metadata API, no artifact extraction).
  const checksSummary = { head_sha: headSha, totals: {}, failed: [] };
  try {
    const checkRuns = await github.paginate(github.rest.checks.listForRef, {
      owner,
      repo,
      ref: headSha,
      per_page: 100,
    });
    for (const cr of checkRuns) {
      const key = cr.status === 'completed' ? (cr.conclusion || 'unknown') : cr.status;
      checksSummary.totals[key] = (checksSummary.totals[key] || 0) + 1;
      if (cr.status === 'completed' && ['failure', 'timed_out', 'startup_failure'].includes(cr.conclusion)) {
        const entry = {
          name: cr.name,
          conclusion: cr.conclusion,
          html_url: cr.html_url,
          title: cr.output?.title || null,
          summary: truncateText(String(cr.output?.summary || ''), 2000, 'check summary'),
          annotations: [],
        };
        if (checksSummary.failed.length < 5 && (cr.output?.annotations_count || 0) > 0) {
          try {
            const { data: anns } = await github.rest.checks.listAnnotations({
              owner,
              repo,
              check_run_id: cr.id,
              per_page: 20,
            });
            entry.annotations = anns.map(a => ({
              path: a.path,
              start_line: a.start_line,
              end_line: a.end_line,
              annotation_level: a.annotation_level,
              message: truncateText(String(a.message || ''), 500, 'annotation'),
            }));
          } catch (annErr) {
            core.info(`Could not fetch annotations for check ${cr.id}: ${annErr.message}`);
          }
        }
        checksSummary.failed.push(entry);
      }
    }
  } catch (err) {
    core.info(`Could not fetch check runs for ${headSha}: ${err.message}`);
  }
  fs.writeFileSync(
    path.join(ctxDir, 'checks.json'),
    JSON.stringify(checksSummary, null, 2),
    'utf8'
  );

  // GitHub computes PR mergeability lazily on the first pulls.get request.
  // Re-fetch once now that the other API calls have completed if it was unknown.
  let mergeable = pr.mergeable;
  let mergeableState = pr.mergeable_state;
  if (mergeable === null && mergeableState === 'unknown') {
    try {
      const { data: refreshedPr } = await github.rest.pulls.get({
        owner,
        repo,
        pull_number: prNumber,
      });
      mergeable = refreshedPr.mergeable;
      mergeableState = refreshedPr.mergeable_state;
    } catch (err) {
      core.info(`Could not refresh PR mergeability state: ${err.message}`);
    }
  }

  const metadata = {
    number: pr.number,
    url: pr.html_url,
    title: pr.title,
    author: pr.user?.login || null,
    author_association: pr.author_association,
    draft: pr.draft,
    base_ref: pr.base.ref,
    base_sha: pr.base.sha,
    head_sha: headSha,
    mergeable,
    mergeable_state: mergeableState,
    additions: pr.additions,
    deletions: pr.deletions,
    changed_files_count: pr.changed_files,
    last_gemini_review_sha: lastGeminiSha,
    last_gemini_review_at: lastGeminiReview ? lastGeminiReview.submitted_at : null,
    fetched_head_files: fetchedHeadFiles,
    skipped_head_files: skippedHeadFiles,
    changed_files: files.map(f => ({
      filename: f.filename,
      status: f.status,
      additions: f.additions,
      deletions: f.deletions,
      previous_filename: f.previous_filename || undefined,
    })),
    commits: commits.map(c => ({
      sha: c.sha,
      date: c.commit.committer?.date || c.commit.author?.date || null,
      message: truncateText(String(c.commit.message || ''), 500, 'commit message'),
    })),
    body: truncateText(String(pr.body || ''), 12_000, 'PR body'),
  };
  fs.writeFileSync(
    path.join(ctxDir, 'metadata.json'),
    JSON.stringify(metadata, null, 2),
    'utf8'
  );

  core.info(
    `Prepared PR #${prNumber} context: ${files.length} file(s), ${fetchedHeadFiles.length} full head file(s), ` +
    `lastGeminiSha=${lastGeminiSha || 'none'}.`
  );
};
