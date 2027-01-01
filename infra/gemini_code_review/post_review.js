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

const READY_FOR_HUMAN_LABEL = 'ready-for-human';
const REVIEWED_BY_GEMINI_LABEL = 'reviewed-by-gemini';
const NEXT_ACTION_AUTHOR_LABEL = 'Next Action: Author';
const NEXT_ACTION_REVIEWERS_LABEL = 'Next Action: Reviewers';
const WAITING_ON_AUTHOR_COMMENT =
  'waiting on author (reviewer may not respond until Gemini medium/high comments are resolved)';
const TURN_LIMITED_PATH = path.join('pr_context', 'gemini_turn_limited.txt');
const BOT_LOGIN = 'github-actions[bot]';
const BOT_NAME = 'github-actions';
const PR_BOT_STATE_BRANCH = 'pr-bot-state';
const PR_BOT_STATE_DIR = 'scripts/ci/pr-bot/state/pr-state';
const BLOCKING_SEVERITY_RE = /\b(critical|high|medium)\b/i;
const BLOCKING_BODY_PREFIX_RE = /^\s*\*\*[^*\n]*\b(critical|high|medium)\b[^*\n]*\*\*\s*:/i;

function isBotUser(user) {
  if (!user) {
    return false;
  }
  const login = typeof user.login === 'string' ? user.login.toLowerCase() : '';
  return (
    user.type === 'Bot' || login.endsWith('[bot]') || login === BOT_NAME
  );
}

function hasLabel(pull, labelName) {
  const target = labelName.toLowerCase();
  return (pull && Array.isArray(pull.labels) ? pull.labels : []).some(
    (label) =>
      (typeof label === 'string' ? label : (label && label.name) || '')
        .toLowerCase() === target
  );
}

async function hasAssignedHumanReviewer({
  github,
  context,
  core,
  pull,
  prNumber,
}) {
  const hasRequestedHuman = (pull.requested_reviewers || []).some(
    (r) => r && r.login && !isBotUser(r)
  );
  if (hasRequestedHuman) {
    return true;
  }
  if (
    github &&
    github.rest &&
    github.rest.repos &&
    typeof github.rest.repos.getContent === 'function'
  ) {
    try {
      const { data } = await github.rest.repos.getContent({
        owner: context.repo.owner,
        repo: context.repo.repo,
        path: `${PR_BOT_STATE_DIR}/pr-${prNumber}.json`,
        ref: PR_BOT_STATE_BRANCH,
      });
      if (data && typeof data.content === 'string') {
        const state = JSON.parse(
          Buffer.from(data.content, data.encoding || 'base64').toString('utf8')
        );
        if (
          state &&
          state.reviewersAssignedForLabels &&
          Object.values(state.reviewersAssignedForLabels).some(
            (r) =>
              typeof r === 'string' &&
              r.trim().length > 0 &&
              !isBotUser({ login: r.trim() })
          )
        ) {
          return true;
        }
      }
    } catch (err) {
      if (!err || err.status !== 404) {
        core.warning(
          `Unable to read ${PR_BOT_STATE_BRANCH} for PR #${prNumber}: ${err && err.message ? err.message : err}`
        );
      }
    }
  }
  return false;
}

async function shouldRestoreNextActionReviewers({
  github,
  context,
  core,
  prNumber,
}) {
  if (
    !github ||
    !github.rest ||
    !github.rest.pulls ||
    typeof github.rest.pulls.get !== 'function'
  ) {
    return false;
  }
  let pull;
  try {
    ({ data: pull } = await github.rest.pulls.get({
      owner: context.repo.owner,
      repo: context.repo.repo,
      pull_number: prNumber,
    }));
  } catch (err) {
    core.warning(
      `Unable to inspect PR #${prNumber} before syncing review labels: ${err && err.message ? err.message : err}`
    );
    return false;
  }
  if (!pull || pull.draft || (pull.state && pull.state !== 'open')) {
    return false;
  }
  const hadReviewedByGemini = hasLabel(pull, REVIEWED_BY_GEMINI_LABEL);
  const hadReadyForHuman = hasLabel(pull, READY_FOR_HUMAN_LABEL);
  const hadNextActionAuthor = hasLabel(pull, NEXT_ACTION_AUTHOR_LABEL);
  if (!hadReviewedByGemini || hadReadyForHuman || !hadNextActionAuthor) {
    return false;
  }
  return await hasAssignedHumanReviewer({
    github,
    context,
    core,
    pull,
    prNumber,
  });
}

function isBlockingSeverity(severity) {
  return typeof severity === 'string' && BLOCKING_SEVERITY_RE.test(severity);
}

function isPriorBlockingBotComment(comment) {
  if (!comment || comment.user !== BOT_LOGIN) {
    return false;
  }
  if (comment.in_reply_to_id) {
    return false;
  }
  if (comment.isResolved === true || comment.isOutdated === true) {
    return false;
  }
  return (
    typeof comment.body === 'string' &&
    BLOCKING_BODY_PREFIX_RE.test(comment.body)
  );
}

function countPriorUnresolvedBlockingThreads(threadsData) {
  if (!threadsData || !Array.isArray(threadsData.inline_comments)) {
    return 0;
  }
  return threadsData.inline_comments.filter(isPriorBlockingBotComment).length;
}

function resolveThreadsPath(env = process.env) {
  // run_review_agent.sh moves staged threads.json into pr_context/threads.json before Pass 2.
  const prContextPath = path.resolve('pr_context', 'threads.json');
  if (fs.existsSync(prContextPath)) {
    return prContextPath;
  }
  if (env.RUNNER_TEMP) {
    const tempPath = path.join(env.RUNNER_TEMP, 'gemini_review_threads.json');
    if (fs.existsSync(tempPath)) {
      return tempPath;
    }
  }
  const fallback = path.resolve('verifier_only', 'threads.json');
  return fs.existsSync(fallback) ? fallback : null;
}

function isValidReviewPayload(obj) {
  return Boolean(
    obj &&
      typeof obj === 'object' &&
      typeof obj.summary === 'string' &&
      Array.isArray(obj.comments)
  );
}

async function removeLabelIfPresent({ github, context, core, prNumber, name }) {
  try {
    await github.rest.issues.removeLabel({
      owner: context.repo.owner,
      repo: context.repo.repo,
      issue_number: prNumber,
      name,
    });
    core.info(`Removed label \`${name}\` on PR #${prNumber}.`);
  } catch (err) {
    if (err && err.status === 404) {
      core.info(
        `Label \`${name}\` not present on PR #${prNumber}; nothing to remove.`
      );
    } else {
      throw err;
    }
  }
}

async function syncReviewLabels({
  github,
  context,
  core,
  prNumber,
  shouldApplyReadyForHuman,
}) {
  if (shouldApplyReadyForHuman) {
    const labels = [REVIEWED_BY_GEMINI_LABEL, READY_FOR_HUMAN_LABEL];
    await github.rest.issues.addLabels({
      owner: context.repo.owner,
      repo: context.repo.repo,
      issue_number: prNumber,
      labels,
    });
    core.info(
      `Added labels \`${REVIEWED_BY_GEMINI_LABEL}\` and \`${READY_FOR_HUMAN_LABEL}\` on PR #${prNumber}.`
    );
  } else {
    await removeLabelIfPresent({
      github,
      context,
      core,
      prNumber,
      name: READY_FOR_HUMAN_LABEL,
    });
    await github.rest.issues.addLabels({
      owner: context.repo.owner,
      repo: context.repo.repo,
      issue_number: prNumber,
      labels: [REVIEWED_BY_GEMINI_LABEL],
    });
    core.info(
      `Added label \`${REVIEWED_BY_GEMINI_LABEL}\` on PR #${prNumber}.`
    );
  }
}

async function setWaitingOnAuthor({ github, context, core, prNumber, dryRun }) {
  if (dryRun) {
    core.info(
      `[DRY RUN] Would set label \`${NEXT_ACTION_AUTHOR_LABEL}\` (removing \`${NEXT_ACTION_REVIEWERS_LABEL}\`) and comment \`${WAITING_ON_AUTHOR_COMMENT}\` on PR #${prNumber}.`
    );
    return;
  }

  await removeLabelIfPresent({
    github,
    context,
    core,
    prNumber,
    name: NEXT_ACTION_REVIEWERS_LABEL,
  });
  await github.rest.issues.addLabels({
    owner: context.repo.owner,
    repo: context.repo.repo,
    issue_number: prNumber,
    labels: [NEXT_ACTION_AUTHOR_LABEL],
  });
  core.info(`Added label \`${NEXT_ACTION_AUTHOR_LABEL}\` on PR #${prNumber}.`);

  await github.rest.issues.createComment({
    owner: context.repo.owner,
    repo: context.repo.repo,
    issue_number: prNumber,
    body: WAITING_ON_AUTHOR_COMMENT,
  });
  core.info(`Posted waiting-on-author comment on PR #${prNumber}.`);
}

async function restoreNextActionReviewers({
  github,
  context,
  core,
  prNumber,
  dryRun,
}) {
  if (dryRun) {
    core.info(
      `[DRY RUN] Would restore label \`${NEXT_ACTION_REVIEWERS_LABEL}\` (removing \`${NEXT_ACTION_AUTHOR_LABEL}\`) on PR #${prNumber}.`
    );
    return;
  }

  await removeLabelIfPresent({
    github,
    context,
    core,
    prNumber,
    name: NEXT_ACTION_AUTHOR_LABEL,
  });
  await github.rest.issues.addLabels({
    owner: context.repo.owner,
    repo: context.repo.repo,
    issue_number: prNumber,
    labels: [NEXT_ACTION_REVIEWERS_LABEL],
  });
  core.info(
    `Restored label \`${NEXT_ACTION_REVIEWERS_LABEL}\` on PR #${prNumber}.`
  );
}

async function postReview({ github, context, core, env = process.env }) {
  const prNumber = Number(env.PR_NUMBER);
  const dryRun = env.DRY_RUN === 'true';
  const turnLimitedNotice = fs.existsSync(TURN_LIMITED_PATH)
    ? fs.readFileSync(TURN_LIMITED_PATH, 'utf8').trim()
    : '';
  if (turnLimitedNotice) {
    const threadsPath = resolveThreadsPath(env);
    const threadsData = threadsPath
      ? JSON.parse(fs.readFileSync(threadsPath, 'utf8'))
      : null;
    const priorBlockingCount = countPriorUnresolvedBlockingThreads(threadsData);
    const shouldApply = priorBlockingCount === 0;
    const shouldRestoreReviewers = shouldApply
      ? await shouldRestoreNextActionReviewers({
          github,
          context,
          core,
          prNumber,
        })
      : false;
    const statusSentence = shouldApply
      ? `The \`${READY_FOR_HUMAN_LABEL}\` label has been added so this PR can proceed to human review; you can also comment \`/gemini review\` to retry.`
      : `Because ${priorBlockingCount} prior unresolved Critical/High/Medium review thread(s) remain, \`${READY_FOR_HUMAN_LABEL}\` was not applied. Please resolve those threads and comment \`/gemini review\` to retry.`;
    const fullNotice = `${turnLimitedNotice}\n\n${statusSentence}`;

    if (dryRun) {
      core.info(
        `[DRY RUN] Gemini review hit session turn limit on PR #${prNumber}; would post issue comment, ${shouldApply ? 'add' : 'remove'} \`${READY_FOR_HUMAN_LABEL}\`, ${shouldApply ? 'not ' : ''}set \`${NEXT_ACTION_AUTHOR_LABEL}\`, and ${shouldRestoreReviewers ? '' : 'not '}restore \`${NEXT_ACTION_REVIEWERS_LABEL}\` (priorBlocking=${priorBlockingCount}).\n${fullNotice}`
      );
      if (env.GITHUB_STEP_SUMMARY) {
        fs.appendFileSync(
          env.GITHUB_STEP_SUMMARY,
          `# Gemini Code Review Dry Run — PR #${prNumber}\n\n- **Status:** Turn-limited (incomplete)\n- **Prior unresolved blocking threads:** ${priorBlockingCount}\n- **Would apply \`${READY_FOR_HUMAN_LABEL}\`:** ${shouldApply}\n- **Would set \`${NEXT_ACTION_AUTHOR_LABEL}\` and comment waiting on author:** ${!shouldApply}\n- **Would restore \`${NEXT_ACTION_REVIEWERS_LABEL}\`:** ${shouldRestoreReviewers}\n\n${fullNotice}\n`,
          'utf8'
        );
      }
      return;
    }

    if (shouldApply) {
      await github.rest.issues.createComment({
        owner: context.repo.owner,
        repo: context.repo.repo,
        issue_number: prNumber,
        body: fullNotice,
      });
      await github.rest.issues.addLabels({
        owner: context.repo.owner,
        repo: context.repo.repo,
        issue_number: prNumber,
        labels: [READY_FOR_HUMAN_LABEL],
      });
      if (shouldRestoreReviewers) {
        await restoreNextActionReviewers({
          github,
          context,
          core,
          prNumber,
          dryRun,
        });
      }
    } else {
      await removeLabelIfPresent({
        github,
        context,
        core,
        prNumber,
        name: READY_FOR_HUMAN_LABEL,
      });
      await github.rest.issues.createComment({
        owner: context.repo.owner,
        repo: context.repo.repo,
        issue_number: prNumber,
        body: fullNotice,
      });
      await setWaitingOnAuthor({
        github,
        context,
        core,
        prNumber,
        dryRun,
      });
    }
    core.warning(
      `Posted turn-limited incomplete-review issue comment on PR #${prNumber} (${shouldApply ? 'added' : 'removed'} \`${READY_FOR_HUMAN_LABEL}\`, priorBlocking=${priorBlockingCount}; not a PR review on headSha).`
    );
    return;
  }

  const rawResponse = fs.existsSync('gemini_response.txt')
    ? fs.readFileSync('gemini_response.txt', 'utf8').trim()
    : '';
  if (!rawResponse) {
    core.warning(
      'Gemini agent returned an empty response; skipping PR review submission.'
    );
    return;
  }

  const headSha = fs.existsSync('pr_context/head_sha.txt')
    ? fs.readFileSync('pr_context/head_sha.txt', 'utf8').trim()
    : '';
  const validLines = fs.existsSync('pr_context/valid_lines.json')
    ? JSON.parse(fs.readFileSync('pr_context/valid_lines.json', 'utf8'))
    : {};
  const threadsPath = resolveThreadsPath(env);
  const threadsData = threadsPath
    ? JSON.parse(fs.readFileSync(threadsPath, 'utf8'))
    : null;

  function findContainingHunk(filePath, side, lineNum) {
    const entry = validLines[filePath];
    if (!entry) return null;
    const hunks = side === 'LEFT' ? entry.left : entry.right;
    if (!Array.isArray(hunks)) return null;
    return (
      hunks.find(([start, end]) => lineNum >= start && lineNum <= end) || null
    );
  }

  let parsed = null;
  let parseFailed = false;
  const fencedMatch = rawResponse.match(/^```(?:json)?\s*([\s\S]*?)```$/i);
  const candidates = [fencedMatch ? fencedMatch[1].trim() : rawResponse];
  const firstBrace = rawResponse.indexOf('{');
  const lastBrace = rawResponse.lastIndexOf('}');
  if (firstBrace !== -1 && lastBrace > firstBrace) {
    candidates.push(rawResponse.slice(firstBrace, lastBrace + 1));
  }
  let lastParseErr = 'missing string summary or array comments';
  for (const candidate of candidates) {
    try {
      const obj = JSON.parse(candidate);
      if (isValidReviewPayload(obj)) {
        parsed = obj;
        break;
      }
      lastParseErr = 'missing string summary or array comments';
    } catch (err) {
      lastParseErr = err.message;
    }
  }
  if (!parsed) {
    parseFailed = true;
    core.warning(
      `Failed to parse Gemini review JSON response (${lastParseErr}); falling back to summary-only output.`
    );
    parsed = { summary: rawResponse, comments: [] };
  }

  const inlineComments = [];
  const unplacedNotes = [];
  let newBlockingCount = 0;
  if (Array.isArray(parsed.comments)) {
    for (const item of parsed.comments) {
      if (!item || !item.path || !item.body) {
        continue;
      }
      if (
        isBlockingSeverity(item.severity) ||
        BLOCKING_BODY_PREFIX_RE.test(String(item.body))
      ) {
        newBlockingCount += 1;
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
      const endHunk = isValidLine
        ? findContainingHunk(item.path, side, line)
        : null;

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

  const priorBlockingCount = countPriorUnresolvedBlockingThreads(threadsData);
  const totalBlockingCount = newBlockingCount + priorBlockingCount;
  const readyForHuman = !parseFailed && totalBlockingCount === 0;

  const baseSummary = parsed.summary
    ? String(parsed.summary).trim()
    : '## 📋 Review Summary\n\nAutomated code review completed.';
  const sections = [baseSummary];
  if (unplacedNotes.length > 0) {
    sections.push(
      '## 💬 Additional Findings (Outside Diff Hunks)\n\n' +
        unplacedNotes.join('\n\n')
    );
  }
  const footerLines = [];
  if (totalBlockingCount > 0) {
    const scopeNote =
      newBlockingCount > 0
        ? 'please address the Critical/High/Medium finding(s) above (and mark addressed review threads as resolved)'
        : 'please resolve the remaining unresolved Critical/High/Medium finding(s) on this PR (marking the review threads as resolved)';
    footerLines.push(
      `*Action required before human review: ${scopeNote} and comment \`/gemini review\` to re-verify and add the \`${READY_FOR_HUMAN_LABEL}\` label. Our reviewer-assignment bot may not assign a human reviewer until these issues are resolved; if you need help working through the findings, please reach out to [dev@beam.apache.org](https://beam.apache.org/community/contact-us/).*`
    );
  }
  footerLines.push(
    '*💡 Tip: Comment `/gemini review` on this pull request to trigger a new Gemini code review.*'
  );
  sections.push(`---\n${footerLines.join('\n')}`);
  const reviewBody = sections.join('\n\n');

  // Advisory bot invariant: event is always COMMENT (never APPROVE).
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

  const shouldRestoreReviewers = readyForHuman
    ? await shouldRestoreNextActionReviewers({
        github,
        context,
        core,
        prNumber,
      })
    : false;

  if (dryRun) {
    const headerLines = [
      '========== GEMINI CODE REVIEW DRY RUN (NOT POSTED) ==========',
      `PR: #${prNumber}`,
      `Commit: ${headSha || 'latest'}`,
      `Validated inline comments: ${inlineComments.length}`,
      `Unplaced notes: ${unplacedNotes.length}`,
      `Blocking findings (new=${newBlockingCount}, prior=${priorBlockingCount}): ${totalBlockingCount}`,
      `Would apply \`${REVIEWED_BY_GEMINI_LABEL}\`: ${!parseFailed}`,
      `Would apply \`${READY_FOR_HUMAN_LABEL}\`: ${readyForHuman}`,
      `Would set \`${NEXT_ACTION_AUTHOR_LABEL}\` and comment waiting on author: ${!parseFailed && totalBlockingCount > 0}`,
      `Would restore \`${NEXT_ACTION_REVIEWERS_LABEL}\`: ${shouldRestoreReviewers}`,
      '--- REVIEW BODY ---',
      reviewBody,
      '--- INLINE COMMENTS ---',
    ];
    if (inlineComments.length === 0) {
      headerLines.push('(none)');
    } else {
      inlineComments.forEach((c, idx) => {
        const range = c.start_line ? `${c.start_line}-${c.line}` : `${c.line}`;
        headerLines.push(
          `\n[${idx + 1}/${inlineComments.length}] ${c.path}:${range} (${c.side})\n${c.body}`
        );
      });
    }
    headerLines.push('========== END GEMINI CODE REVIEW DRY RUN ==========');
    core.info(headerLines.join('\n'));
    core.info('::group::Dry-run reviewPayload JSON');
    core.info(JSON.stringify(reviewPayload, null, 2));
    core.info('::endgroup::');

    if (env.GITHUB_STEP_SUMMARY) {
      const mdParts = [
        `# Gemini Code Review Dry Run — PR #${prNumber}`,
        `- **Commit:** \`${headSha || 'latest'}\``,
        `- **Validated inline comments:** ${inlineComments.length}`,
        `- **Unplaced notes:** ${unplacedNotes.length}`,
        `- **Blocking findings (Critical/High/Medium):** ${totalBlockingCount} (new=${newBlockingCount}, prior=${priorBlockingCount})`,
        `- **Would apply \`${REVIEWED_BY_GEMINI_LABEL}\`:** ${!parseFailed}`,
        `- **Would apply \`${READY_FOR_HUMAN_LABEL}\`:** ${readyForHuman}`,
        `- **Would set \`${NEXT_ACTION_AUTHOR_LABEL}\` and comment waiting on author:** ${!parseFailed && totalBlockingCount > 0}`,
        `- **Would restore \`${NEXT_ACTION_REVIEWERS_LABEL}\`:** ${shouldRestoreReviewers}`,
        '- **Posted to GitHub:** No (`dry_run=true`)',
        '',
        reviewBody,
      ];
      if (inlineComments.length > 0) {
        mdParts.push('', '## Validated Inline Comments');
        inlineComments.forEach((c, idx) => {
          const range = c.start_line
            ? `lines ${c.start_line}-${c.line}`
            : `line ${c.line}`;
          mdParts.push(
            '',
            `### ${idx + 1}. \`${c.path}\` (${range}, \`${c.side}\`)`,
            '',
            c.body
          );
        });
      }
      fs.appendFileSync(env.GITHUB_STEP_SUMMARY, mdParts.join('\n') + '\n', 'utf8');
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
    core.warning(
      `Failed to post inline review comments (${reviewErr.message}); falling back to summary-only review.`
    );
    const allNotes = inlineComments.map(
      (c) =>
        `- **\`${c.path}\` (${c.start_line ? `lines ${c.start_line}-${c.line}` : `line ${c.line}`})**: ${c.body}`
    );
    const fallbackSections = [baseSummary];
    const combined = [...allNotes, ...unplacedNotes];
    if (combined.length > 0) {
      fallbackSections.push('## 💬 Inline Findings\n\n' + combined.join('\n\n'));
    }
    fallbackSections.push(`---\n${footerLines.join('\n')}`);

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

  if (!parseFailed) {
    await syncReviewLabels({
      github,
      context,
      core,
      prNumber,
      shouldApplyReadyForHuman: readyForHuman,
    });
    if (totalBlockingCount > 0) {
      await setWaitingOnAuthor({
        github,
        context,
        core,
        prNumber,
        dryRun,
      });
    } else if (shouldRestoreReviewers) {
      await restoreNextActionReviewers({
        github,
        context,
        core,
        prNumber,
        dryRun,
      });
    }
  }
}

postReview.READY_FOR_HUMAN_LABEL = READY_FOR_HUMAN_LABEL;
postReview.REVIEWED_BY_GEMINI_LABEL = REVIEWED_BY_GEMINI_LABEL;
postReview.NEXT_ACTION_AUTHOR_LABEL = NEXT_ACTION_AUTHOR_LABEL;
postReview.NEXT_ACTION_REVIEWERS_LABEL = NEXT_ACTION_REVIEWERS_LABEL;
postReview.WAITING_ON_AUTHOR_COMMENT = WAITING_ON_AUTHOR_COMMENT;
postReview.isBlockingSeverity = isBlockingSeverity;
postReview.isPriorBlockingBotComment = isPriorBlockingBotComment;
postReview.countPriorUnresolvedBlockingThreads =
  countPriorUnresolvedBlockingThreads;
postReview.resolveThreadsPath = resolveThreadsPath;
postReview.isValidReviewPayload = isValidReviewPayload;
postReview.isBotUser = isBotUser;
postReview.hasAssignedHumanReviewer = hasAssignedHumanReviewer;
postReview.shouldRestoreNextActionReviewers = shouldRestoreNextActionReviewers;
postReview.setWaitingOnAuthor = setWaitingOnAuthor;
postReview.restoreNextActionReviewers = restoreNextActionReviewers;

module.exports = postReview;
