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

import { Label } from "./githubUtils";
const { NO_MATCHING_LABEL, MANUAL_REVIEW_COMMAND } = require("./constants");

export interface AssignReviewerOptions {
  labels?: (string | Label)[];
  notices?: string[];
  backupReviewers?: { [label: string]: string };
}

// Custom notices for specific labels
const LABEL_NOTICES: Record<string, string> = {
  core: 'This pull request likely touches a core component ("core" label). Please review with scrutiny.',
};

function formatNotices(
  labelToReviewerMapping: any,
  options?: AssignReviewerOptions
): string {
  const notices = [...(options?.notices || [])];
  const labels = [
    ...(options?.labels || []),
    ...Object.keys(labelToReviewerMapping),
  ];
  for (const label of labels) {
    const name = (typeof label === "string" ? label : label.name).toLowerCase();
    if (LABEL_NOTICES[name] && !notices.includes(LABEL_NOTICES[name])) {
      notices.push(LABEL_NOTICES[name]);
    }
  }
  return notices.length ? `\n${notices.join("\n\n")}\n` : "";
}

export function allChecksPassed(reviewersToNotify: string[]): string {
  return `All checks have passed: @${reviewersToNotify.join(" ")}`;
}

export function assignCommitter(committer: string): string {
  return `R: @${committer} for final approval`;
}

export function assignReviewer(
  labelToReviewerMapping: any,
  options?: AssignReviewerOptions
): string {
  let commentString = "Assigning reviewers:\n\n";

  for (let label in labelToReviewerMapping) {
    let reviewer = labelToReviewerMapping[label];
    let backupReviewer = options?.backupReviewers?.[label];
    if (label === NO_MATCHING_LABEL) {
      commentString += `R: @${reviewer} added as fallback since no labels match configuration\n`;
    } else {
      commentString += `R: @${reviewer} for label ${label}.\n`;
    }
    if (backupReviewer) {
      commentString += `Backup reviewer: ${backupReviewer} (if the main reviewer is unresponsive, you can escalate to them by tagging their username)\n`;
    }
  }

  commentString += formatNotices(labelToReviewerMapping, options);

  commentString += `

Note: If you would like to opt out of this review, comment \`assign to next reviewer\`.

Available commands:
- \`stop reviewer notifications\` - opt out of the automated review tooling (committers and trusted contributors only)
- \`remind me after tests pass\` - tag the comment author after tests pass
- \`waiting on author\` - shift the attention set back to the author (any comment or push by the author will return the attention set to the reviewers)

The PR bot will only process comments in the main thread (not review comments).`;
  return commentString;
}

export function failingChecksCantAssign(): string {
  return "Checks are failing. Will not request review until checks are succeeding. Committers and trusted contributors can override this behavior by commenting `assign set of reviewers`.";
}

export function someChecksFailing(reviewersToNotify: string[]): string {
  return `Some checks have failed: @${reviewersToNotify.join(" ")}`;
}

export function stopNotifications(reason: string): string {
  return `Stopping reviewer notifications for this pull request: ${reason}. Committers and trusted contributors can restart notifications by commenting \`assign set of reviewers\`.`;
}

export function remindReviewerAfterTestsPass(requester: string): string {
  return `Ok - I'll remind @${requester} after tests pass`;
}

export function reviewersAlreadyAssigned(reviewers: string[]): string {
  return `Reviewers are already assigned to this PR: ${reviewers
    .map((reviewer) => "@" + reviewer)
    .join(" ")}`;
}

export function noLegalReviewers(): string {
  return "No reviewers could be found from any of the labels on the PR or in the fallback reviewers list. Check the config file to make sure reviewers are configured";
}

export function updateReviewerConfig(
  reviewersAddedForLabels: { [reviewer: string]: string[] },
  reviewersRemovedForLabels: { [reviewer: string]: string[] }
) {
  let commentString = `Adds and/or removes reviewers based on activity in the repo.
If you have been added and would prefer not to be, you can avoid getting repeatedly suggested by adding yourself to that label's exclusionList.
`;

  if (Object.keys(reviewersAddedForLabels).length > 0) {
    commentString += `
The following users have been added as reviewers to the configuration.
If you choose to accept being added, you will be added to the rotation of users who are automatically added to pull requests for an initial review.
A committer will still have to approve after your review (if you are not a committer), but you will be the initial touchpoint for PRs to which you are assigned.
`;
    for (const reviewer of Object.keys(reviewersAddedForLabels)) {
      commentString += `${reviewer} added for label(s): ${reviewersAddedForLabels[
        reviewer
      ].join(",")}\n`;
    }
  }

  if (Object.keys(reviewersRemovedForLabels).length > 0) {
    commentString += `
The following users have been removed as reviewers from the configuration.
Users are removed if they haven't reviewed or completed a PR in the last 3 months.
`;
    for (const reviewer of Object.keys(reviewersRemovedForLabels)) {
      commentString += `@${reviewer} removed for label(s): ${reviewersRemovedForLabels[
        reviewer
      ].join(",")}\n`;
    }
  }

  return commentString;
}

export function assignNewReviewer(
  labelToReviewerMapping: {
    [label: string]: string;
  },
  options?: AssignReviewerOptions
): string {
  let commentString =
    "Assigning new set of reviewers because Pr has gone too long without review. If you would like to opt out of this review, comment `assign to next reviewer`:\n\n";

  for (const label in labelToReviewerMapping) {
    const reviewer = labelToReviewerMapping[label];
    const backupReviewer = options?.backupReviewers?.[label];
    if (label === NO_MATCHING_LABEL) {
      commentString += `R: @${reviewer} added as fallback since no labels match configuration\n`;
    } else {
      commentString += `R: @${reviewer} for label ${label}.\n`;
    }
    if (backupReviewer) {
      commentString += `Backup reviewer: ${backupReviewer} (if the main reviewer is unresponsive, you can escalate to them by tagging their username)\n`;
    }
  }

  commentString += formatNotices(labelToReviewerMapping, options);

  commentString += `
Available commands:
- \`stop reviewer notifications\` - opt out of the automated review tooling (committers and trusted contributors only)
- \`remind me after tests pass\` - tag the comment author after tests pass
- \`waiting on author\` - shift the attention set back to the author (any comment or push by the author will return the attention set to the reviewers)`;
  return commentString;
}

export function slowReview(reviewers: string[]): string {
  let commentString = `Reminder, please take a look at this pr: `;
  for (const reviewer of reviewers) {
    commentString += `@${reviewer} `;
  }

  return commentString;
}

export function externalCommandNotAllowed(
  command: string,
  assignedReviewers: string[] = [],
  stopReviewerNotifications: boolean = false
): string {
  const seen = new Set<string>();
  const reviewers: string[] = [];
  for (const reviewer of assignedReviewers || []) {
    if (reviewer && !seen.has(reviewer.toLowerCase())) {
      seen.add(reviewer.toLowerCase());
      reviewers.push(reviewer);
    }
  }
  const formatted = reviewers.map((r) => `\`${r}\``).join(", ");

  if (stopReviewerNotifications) {
    const assignedNote =
      reviewers.length > 0
        ? ` Reviewers currently assigned to this PR: ${formatted}.`
        : "";
    return (
      `The \`${command}\` command is limited to Beam committers and trusted contributors. ` +
      `Automated reviewer notifications are currently stopped for this PR and can only be restarted by a Beam committer or trusted contributor.${assignedNote}`
    );
  }

  if (command === MANUAL_REVIEW_COMMAND) {
    if (reviewers.length > 0) {
      return (
        `The \`${command}\` command is limited to Beam committers and trusted contributors. ` +
        `Please do not manually request reviewers so \`pr-bot\` can keep managing reviewer assignment. ` +
        `Reviewers are already assigned to this PR: ${formatted}.`
      );
    }
    return (
      `The \`${command}\` command is limited to Beam committers and trusted contributors. ` +
      `Please do not manually request reviewers so \`pr-bot\` can manage reviewer assignment once checks and prerequisites are ready.`
    );
  }

  if (reviewers.length > 0) {
    return (
      `The \`${command}\` command is limited to Beam committers and trusted contributors. ` +
      `\`pr-bot\` is already managing reviewer assignment for this PR. ` +
      `Reviewers are already assigned to this PR: ${formatted}.`
    );
  }
  return (
    `The \`${command}\` command is limited to Beam committers and trusted contributors. ` +
    `Reviewers will be assigned automatically by \`pr-bot\` once checks and prerequisites are ready.`
  );
}

export function missingAuthorAttestation(): string {
  return (
    `Holding human reviewer assignment until the author review attestation in the PR description is checked:\n\n` +
    `\`- [x] I, the PR author, have personally reviewed every line of this PR.\`\n\n` +
    `Please edit the PR description to confirm you have reviewed every line of the change — you can copy the checked line above into your PR description (or check the matching checkbox in the PR template; see [AI_POLICY.md](https://github.com/apache/beam/blob/master/AI_POLICY.md)). ` +
    `Once checked, \`pr-bot\` will proceed with reviewer assignment once automated review (\`ready-for-human\`) and CI checks pass.`
  );
}

export function awaitingAutomatedReview(
  hasReviewedByGemini: boolean = true
): string {
  if (!hasReviewedByGemini) {
    return (
      `Holding human reviewer assignment because this PR does not yet have the \`ready-for-human\` label and automated review has not completed. ` +
      `Please comment \`/gemini review\` to trigger automated review (or ask a Beam committer to apply \`ready-for-human\` directly). ` +
      `If you need help, please reach out to [dev@beam.apache.org](https://beam.apache.org/community/contact-us/).`
    );
  }
  return (
    `Holding human reviewer assignment while automated review findings remain open (this PR does not yet have the \`ready-for-human\` label). ` +
    `Please address the Critical/High/Medium findings posted by the automated review (and mark addressed review threads as resolved) and re-run \`/gemini review\` so \`ready-for-human\` can be applied.`
  );
}

export function queuedForReview(
  label: string,
  maxReviewsPerWindow: number,
  windowDays: number,
  needsCommitter: boolean = false
): string {
  const role = needsCommitter ? "committers" : "reviewers";
  const subject =
    label === NO_MATCHING_LABEL
      ? `All configured fallback ${role}`
      : `All configured ${role} for \`${label}\` (and any other matching labels or fallback ${role})`;
  return (
    `${subject} are currently at their rolling review capacity ` +
    `(${maxReviewsPerWindow} reviews per ${windowDays} days). ` +
    `This PR has been added to the \`pending-review-queue\` (which is exempt from stale-PR auto-closing) ` +
    `and will be assigned automatically in priority and FIFO order as soon as reviewer capacity opens up.`
  );
}

export function reviewerRemovedNoReplacement(
  removedReviewer: string,
  label: string,
  maxReviewsPerWindow: number,
  windowDays: number
): string {
  const area =
    label === NO_MATCHING_LABEL
      ? "fallback reviewers"
      : `\`${label}\` (and any other eligible matching labels or fallback reviewers)`;
  return (
    `Removed \`${removedReviewer}\` from this PR and refunded their review slot. ` +
    `All other configured reviewers for ${area} are currently at their rolling review capacity ` +
    `(${maxReviewsPerWindow} reviews per ${windowDays} days), so no replacement was assigned while other reviewer(s) remain on this PR.`
  );
}
