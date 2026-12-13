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

module.exports = async function postReview({ github, context, core }) {
  const fs = require('fs');
  const prNumber = Number(process.env.PR_NUMBER);
  const rawResponse = fs.existsSync('gemini_response.txt')
    ? fs.readFileSync('gemini_response.txt', 'utf8').trim()
    : '';
  if (!rawResponse) {
    core.warning('Gemini agent returned an empty response; skipping PR review submission.');
    return;
  }

  const headSha = fs.existsSync('pr_context/head_sha.txt')
    ? fs.readFileSync('pr_context/head_sha.txt', 'utf8').trim()
    : '';
  const validLines = fs.existsSync('pr_context/valid_lines.json')
    ? JSON.parse(fs.readFileSync('pr_context/valid_lines.json', 'utf8'))
    : {};

  function findContainingHunk(filePath, side, lineNum) {
    const entry = validLines[filePath];
    if (!entry) return null;
    const hunks = side === 'LEFT' ? entry.left : entry.right;
    if (!Array.isArray(hunks)) return null;
    return hunks.find(([start, end]) => lineNum >= start && lineNum <= end) || null;
  }

  let parsed;
  const fencedMatch = rawResponse.match(/^```(?:json)?\s*([\s\S]*?)```$/i);
  const candidateJson = fencedMatch ? fencedMatch[1].trim() : rawResponse;
  try {
    parsed = JSON.parse(candidateJson);
  } catch (firstErr) {
    const firstBrace = rawResponse.indexOf('{');
    const lastBrace = rawResponse.lastIndexOf('}');
    if (firstBrace !== -1 && lastBrace > firstBrace) {
      try {
        parsed = JSON.parse(rawResponse.slice(firstBrace, lastBrace + 1));
      } catch (secondErr) {
        core.warning(`Failed to parse Gemini JSON response (${secondErr.message}); falling back to summary-only output.`);
        parsed = { summary: rawResponse, comments: [] };
      }
    } else {
      core.warning(`Failed to parse Gemini JSON response (${firstErr.message}); falling back to summary-only output.`);
      parsed = { summary: rawResponse, comments: [] };
    }
  }

  const inlineComments = [];
  const unplacedNotes = [];
  if (Array.isArray(parsed.comments)) {
    for (const item of parsed.comments) {
      if (!item || !item.path || !item.body) {
        continue;
      }
      const side = item.side === 'LEFT' ? 'LEFT' : 'RIGHT';
      const line = Number(item.line);
      const severityPrefix = item.severity ? `**${item.severity}**: ` : '';
      let commentBody = `${severityPrefix}${String(item.body).trim()}`;

      const hasSuggestion =
        item.suggestion !== null &&
        item.suggestion !== undefined &&
        String(item.suggestion).trim() !== '' &&
        String(item.suggestion).trim() !== 'null';

      const isValidLine = Number.isInteger(line) && line > 0;
      const endHunk = isValidLine ? findContainingHunk(item.path, side, line) : null;

      if (!endHunk) {
        const lineLabel = isValidLine ? ` (line ${line})` : '';
        unplacedNotes.push(`- **\`${item.path}\`${lineLabel}**: ${commentBody}`);
        continue;
      }

      const commentObj = {
        path: item.path,
        line,
        side,
        body: commentBody,
      };

      const hasStartLine =
        item.start_line !== null &&
        item.start_line !== undefined &&
        String(item.start_line).trim() !== '' &&
        String(item.start_line).trim() !== 'null';

      let validRange = true;
      if (hasStartLine) {
        const startLine = Number(item.start_line);
        const startSide =
          item.start_side === 'LEFT' || item.start_side === 'RIGHT'
            ? item.start_side
            : side;
        const sameHunk =
          startSide === side &&
          Number.isInteger(startLine) &&
          startLine > 0 &&
          startLine < line &&
          startLine >= endHunk[0] &&
          startLine <= endHunk[1];
        if (sameHunk) {
          commentObj.start_line = startLine;
          commentObj.start_side = startSide;
        } else if (startLine !== line || startSide !== side) {
          validRange = false;
        }
      }

      if (hasSuggestion && validRange) {
        commentObj.body += `\n\n\`\`\`suggestion\n${String(item.suggestion).replace(/\r\n/g, '\n')}\n\`\`\``;
      }

      inlineComments.push(commentObj);
    }
  }

  const baseSummary = parsed.summary
    ? String(parsed.summary).trim()
    : '## 📋 Review Summary\n\nAutomated code review completed.';
  const sections = [baseSummary];
  if (unplacedNotes.length > 0) {
    sections.push('## 💬 Additional Findings (Outside Diff Hunks)\n\n' + unplacedNotes.join('\n\n'));
  }
  sections.push('---\n*💡 Tip: Comment `/gemini review` on this pull request to trigger a new Gemini code review.*');
  const reviewBody = sections.join('\n\n');

  const reviewPayload = {
    owner: context.repo.owner,
    repo: context.repo.repo,
    pull_number: prNumber,
    event: 'COMMENT',
    body: reviewBody,
    comments: inlineComments,
  };
  if (headSha) {
    reviewPayload.commit_id = headSha;
  }

  if (process.env.DRY_RUN === 'true') {
    const headerLines = [
      '========== GEMINI CODE REVIEW DRY RUN (NOT POSTED) ==========',
      `PR: #${prNumber}`,
      `Commit: ${headSha || 'latest'}`,
      `Validated inline comments: ${inlineComments.length}`,
      `Unplaced notes: ${unplacedNotes.length}`,
      '--- REVIEW BODY ---',
      reviewBody,
      '--- INLINE COMMENTS ---',
    ];
    if (inlineComments.length === 0) {
      headerLines.push('(none)');
    } else {
      inlineComments.forEach((c, idx) => {
        const range = c.start_line ? `${c.start_line}-${c.line}` : `${c.line}`;
        headerLines.push(`\n[${idx + 1}/${inlineComments.length}] ${c.path}:${range} (${c.side})\n${c.body}`);
      });
    }
    headerLines.push('========== END GEMINI CODE REVIEW DRY RUN ==========');
    core.info(headerLines.join('\n'));
    core.info('::group::Dry-run reviewPayload JSON');
    core.info(JSON.stringify(reviewPayload, null, 2));
    core.info('::endgroup::');

    if (process.env.GITHUB_STEP_SUMMARY) {
      const mdParts = [
        `# Gemini Code Review Dry Run — PR #${prNumber}`,
        `- **Commit:** \`${headSha || 'latest'}\``,
        `- **Validated inline comments:** ${inlineComments.length}`,
        `- **Unplaced notes:** ${unplacedNotes.length}`,
        '- **Posted to GitHub:** No (`dry_run=true`)',
        '',
        reviewBody,
      ];
      if (inlineComments.length > 0) {
        mdParts.push('', '## Validated Inline Comments');
        inlineComments.forEach((c, idx) => {
          const range = c.start_line ? `lines ${c.start_line}-${c.line}` : `line ${c.line}`;
          mdParts.push('', `### ${idx + 1}. \`${c.path}\` (${range}, \`${c.side}\`)`, '', c.body);
        });
      }
      fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, mdParts.join('\n') + '\n', 'utf8');
    }
    return;
  }

  try {
    await github.rest.pulls.createReview(reviewPayload);
    core.info(
      `Posted Gemini review on PR #${prNumber} (${headSha || 'latest'}) with ` +
      `${inlineComments.length} inline comment(s) and ${unplacedNotes.length} summary note(s).`
    );
  } catch (reviewErr) {
    core.warning(`Failed to post inline review comments (${reviewErr.message}); falling back to summary-only review.`);
    const allNotes = inlineComments.map(
      c => `- **\`${c.path}\` (${c.start_line ? `lines ${c.start_line}-${c.line}` : `line ${c.line}`})**: ${c.body}`
    );
    const fallbackSections = [baseSummary];
    const combined = [...allNotes, ...unplacedNotes];
    if (combined.length > 0) {
      fallbackSections.push('## 💬 Inline Findings\n\n' + combined.join('\n\n'));
    }
    fallbackSections.push('---\n*💡 Tip: Comment `/gemini review` on this pull request to trigger a new Gemini code review.*');

    const fallbackPayload = {
      owner: context.repo.owner,
      repo: context.repo.repo,
      pull_number: prNumber,
      event: 'COMMENT',
      body: fallbackSections.join('\n\n'),
    };
    if (headSha) {
      fallbackPayload.commit_id = headSha;
    }
    await github.rest.pulls.createReview(fallbackPayload);
  }
};
