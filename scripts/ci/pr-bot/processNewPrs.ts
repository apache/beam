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

const github = require("./shared/githubUtils");
const { getChecksStatus } = require("./shared/checks");
const commentStrings = require("./shared/commentStrings");
const { ReviewerConfig } = require("./shared/reviewerConfig");
const { PersistentState } = require("./shared/persistentState");
const { Pr } = require("./shared/pr");
const {
  REPO_OWNER,
  REPO,
  PATH_TO_CONFIG_FILE,
  REVIEWERS_ACTION,
  AWAITING_TRIAGE_LABEL,
  NO_MATCHING_LABEL,
  READY_FOR_HUMAN_LABEL,
  REVIEWED_BY_GEMINI_LABEL,
} = require("./shared/constants");
import { CheckStatus } from "./shared/checks";

const AUTHOR_ATTESTATION_CHECKED_REGEX =
  /^ {0,3}[-*+][ \t]+\[[xX]\][ \t]+I,[ \t]*the PR author,[ \t]*have personally reviewed every line of this PR\.?[ \t]*$/im;

const GATE_REMINDER_INTERVAL_MS = 7 * 24 * 60 * 60 * 1000;
const AUTOMATED_REVIEW_FALLBACK_GRACE_MS = 2 * 60 * 60 * 1000;

export interface ProcessPullDeps {
  getChecksStatusFn?: (
    owner: string,
    repo: string,
    checkSha: string
  ) => Promise<CheckStatus>;
  addPrCommentFn?: (pullNumber: number, body: string) => Promise<void>;
  requestPrReviewersFn?: (
    pullNumber: number,
    reviewers: string[]
  ) => Promise<void>;
  nextActionReviewersFn?: (
    pullNumber: number,
    existingLabels: any[]
  ) => Promise<void>;
  nowMs?: number;
}

function stripFencesAndBlockHtmlComments(markdown: string): string {
  const lines = markdown.split(/\r?\n/);
  const out: string[] = [];
  let inFenceChar = "";
  let inFenceLen = 0;
  let inBlockHtmlComment = false;

  for (const line of lines) {
    if (inBlockHtmlComment) {
      if (line.lastIndexOf("-->") > line.lastIndexOf("<!--")) {
        inBlockHtmlComment = false;
        out.push("");
      }
      continue;
    }

    if (inFenceChar) {
      const closeMatch = line.match(/^ {0,3}(`{3,}|~{3,})[ \t]*$/);
      if (
        closeMatch &&
        closeMatch[1][0] === inFenceChar &&
        closeMatch[1].length >= inFenceLen
      ) {
        inFenceChar = "";
        inFenceLen = 0;
        out.push("");
      }
      continue;
    }

    // CommonMark §4.6 HTML block type 2: line starting with `<!--` hides the
    // entire line (and subsequent lines until a line containing `-->` or EOF).
    if (/^ {0,3}<!--/.test(line)) {
      if (line.lastIndexOf("<!--") > line.lastIndexOf("-->")) {
        inBlockHtmlComment = true;
      }
      out.push("");
      continue;
    }

    const openMatch = line.match(/^ {0,3}(`{3,}|~{3,})(.*)$/);
    if (openMatch) {
      const fence = openMatch[1];
      const info = openMatch[2];
      // CommonMark: backtick info strings cannot contain backticks.
      if (fence[0] !== "`" || !info.includes("`")) {
        inFenceChar = fence[0];
        inFenceLen = fence.length;
        out.push("");
        continue;
      }
    }

    out.push(line);
  }

  return out.join("\n");
}

function stripInlineCodeAndComments(markdown: string): string {
  // Split into CommonMark inline-scannable segments separated by blank lines or
  // block-interrupting lines (ATX headings and unordered list items) so an
  // unclosed backtick in one block cannot pair across a heading or list item.
  const lines = markdown.split(/\r?\n/);
  const segments: string[][] = [];
  let current: string[] = [];
  const flush = () => {
    if (current.length > 0) {
      segments.push(current);
      current = [];
    }
  };
  for (const line of lines) {
    if (/^[ \t]*$/.test(line)) {
      flush();
      segments.push([""]);
      continue;
    }
    if (/^ {0,3}(?:#{1,6}(?:[ \t]|$)|[-*+][ \t])/.test(line)) {
      flush();
    }
    current.push(line);
  }
  flush();

  const stripSegment = (seg: string): string => {
    let out = "";
    let i = 0;
    while (i < seg.length) {
      if (
        seg[i] === "\\" &&
        i + 1 < seg.length &&
        (seg[i + 1] === "\\" || seg[i + 1] === "`")
      ) {
        out += seg.slice(i, i + 2);
        i += 2;
        continue;
      }
      if (seg.startsWith("<!--", i)) {
        const closeIdx = seg.indexOf("-->", i + 4);
        if (closeIdx !== -1) {
          i = closeIdx + 3;
          continue;
        }
      }
      if (seg[i] === "`") {
        let openEnd = i;
        while (openEnd < seg.length && seg[openEnd] === "`") {
          openEnd++;
        }
        const tickLen = openEnd - i;
        let j = openEnd;
        let closeStart = -1;
        while (j < seg.length) {
          if (seg[j] === "`") {
            let runEnd = j;
            while (runEnd < seg.length && seg[runEnd] === "`") {
              runEnd++;
            }
            if (runEnd - j === tickLen) {
              closeStart = j;
              j = runEnd;
              break;
            }
            j = runEnd;
          } else {
            j++;
          }
        }
        if (closeStart !== -1) {
          out += "\uFFFD";
          i = j;
        } else {
          out += seg.slice(i, openEnd);
          i = openEnd;
        }
        continue;
      }
      out += seg[i];
      i++;
    }
    return out;
  };

  return segments.map((segLines) => stripSegment(segLines.join("\n"))).join("\n");
}

export function hasAuthorReviewAttestation(body?: string): boolean {
  const withoutBlocks = stripFencesAndBlockHtmlComments(body || "");
  const sanitized = stripInlineCodeAndComments(withoutBlocks);
  return AUTHOR_ATTESTATION_CHECKED_REGEX.test(sanitized);
}

/*
 * Returns true if the pr needs to be processed or false otherwise.
 * We don't need to process PRs that:
 * 1) Have WIP in their name
 * 2) Are less than 20 minutes old without non-gate labels
 * 3) Are draft prs
 * 4) Are closed
 * 5) Have already been processed
 * 6) Have notifications stopped
 * 8) The pr happens after the date we turn on the automation. TODO(damccorm) - remove this once this has been rolled out for a while.
 * unless we're supposed to remind the user after tests pass
 * (in which case that's all we need to do).
 */
export function needsProcessed(
  pull: any,
  prState: typeof Pr,
  nowMs: number = Date.now()
): boolean {
  if (github.hasLabel(pull, AWAITING_TRIAGE_LABEL)) {
    console.log(
      `Skipping PR ${pull.number} because it has awaiting triage label`
    );
    return false;
  }
  const firstPythonPrToProcess = new Date(2022, 5, 16, 14); // June 16 2022, 14:00 UTC (note that JavaScript months are 0 indexed)
  const firstPrToProcess = new Date(2022, 6, 15, 23); // July 15 2022, 23:00 UTC (note that JavaScript months are 0 indexed)
  const createdAt = new Date(pull.created_at);
  if (
    createdAt < firstPrToProcess &&
    !pull.labels.find((label) => label.name.toLowerCase() === "go")
  ) {
    if (
      createdAt < firstPythonPrToProcess ||
      !pull.labels.find((label) => label.name.toLowerCase() === "python")
    ) {
      console.log(
        `Skipping PR ${pull.number} because it was created at ${createdAt}, before the first pr to process date of ${firstPrToProcess}`
      );
      return false;
    }
  }
  if (prState.remindAfterTestsPass && prState.remindAfterTestsPass.length > 0) {
    return true;
  }
  if (pull.title.toLowerCase().indexOf("wip") >= 0) {
    console.log(`Skipping PR ${pull.number} because it is a WIP`);
    return false;
  }
  // Wait 20 minutes before processing unlabeled PRs so the LabelPrs workflow
  // has time to apply path-based labels before falling back to no-matching-label.
  let timeCutoff = new Date(nowMs - 20 * 60000);
  const hasNonGateLabel = (pull.labels || []).some((l: any) => {
    const name = (typeof l === "string" ? l : l?.name || "")
      .trim()
      .toLowerCase();
    return (
      name.length > 0 &&
      name !== READY_FOR_HUMAN_LABEL.toLowerCase() &&
      name !== REVIEWED_BY_GEMINI_LABEL.toLowerCase() &&
      !name.startsWith("next action:")
    );
  });
  if (!hasNonGateLabel && new Date(pull.created_at) > timeCutoff) {
    console.log(
      `Skipping PR ${pull.number} because it was created less than 20 minutes ago`
    );
    return false;
  }
  if (pull.state.toLowerCase() !== "open") {
    console.log(`Skipping PR ${pull.number} because it is closed`);
    return false;
  }
  if (pull.draft) {
    console.log(`Skipping PR ${pull.number} because it is a draft`);
    return false;
  }
  if (prState.stopReviewerNotifications) {
    console.log(
      `Skipping PR ${pull.number} because reviewer notifications have been stopped`
    );
    return false;
  }

  return true;
}

/*
 * If the checks passed in via checkstate have completed, notifies the users who have configured notifications.
 */
async function remindIfChecksCompleted(
  pull: any,
  stateClient: typeof PersistentState,
  checkState: CheckStatus,
  prState: typeof Pr,
  addPrComment: (pullNumber: number, body: string) => Promise<void> = github.addPrComment
) {
  console.log(
    `Notifying reviewers if checks for PR ${pull.number} have completed, then returning`
  );
  if (!checkState.completed) {
    return;
  }
  if (checkState.succeeded) {
    await addPrComment(
      pull.number,
      commentStrings.allChecksPassed(prState.remindAfterTestsPass)
    );
  } else {
    await addPrComment(
      pull.number,
      commentStrings.someChecksFailing(prState.remindAfterTestsPass)
    );
  }
  prState.remindAfterTestsPass = [];
  await stateClient.writePrState(pull.number, prState);
}

/*
 * If we haven't already, let the author know checks are failing.
 */
async function notifyChecksFailed(
  pull: any,
  stateClient: typeof PersistentState,
  prState: typeof Pr,
  addPrComment: (pullNumber: number, body: string) => Promise<void> = github.addPrComment
) {
  console.log(
    `Checks are failing for PR ${pull.number}. Commenting if we haven't already and skipping.`
  );
  if (!prState.commentedAboutFailingChecks) {
    await addPrComment(pull.number, commentStrings.failingChecksCantAssign());
  }
  prState.commentedAboutFailingChecks = true;
  await stateClient.writePrState(pull.number, prState);
}

async function approvedBy(pull: any): Promise<string[]> {
  const reviews = await github.getGitHubClient().rest.pulls.listReviews({
    owner: REPO_OWNER,
    repo: REPO,
    pull_number: pull.number,
  });

  return reviews.data
    .filter((review) => review.state == "APPROVED")
    .map((review) => review.user.login);
}

/*
 * Performs all the business logic of processing a new pull request, including:
 * 1) Checking if it needs processed
 * 2) Reminding reviewers if checks have completed (if they've subscribed to that)
 * 3) Picking/assigning reviewers
 * 4) Adding "Next Action: Reviewers label"
 * 5) Storing the state of the pull request/reviewers in a dedicated branch.
 */
async function isAnyGithubReviewerCommitter(pull: any): Promise<boolean> {
  let reviewers: string[] = [];
  if (pull.requested_reviewers && pull.requested_reviewers.length > 0) {
    reviewers = reviewers.concat(
      pull.requested_reviewers
        .filter((r: any) => r?.login && !github.isBotUser(r))
        .map((r: any) => r.login)
    );
  }
  for (const reviewer of reviewers) {
    if (await github.checkIfCommitter(reviewer)) {
      return true;
    }
  }
  return false;
}

export async function processPull(
  pull: any,
  reviewerConfig: typeof ReviewerConfig,
  stateClient: typeof PersistentState,
  deps: ProcessPullDeps = {}
) {
  const nowMs = deps.nowMs ?? Date.now();
  const getChecksStatusFn = deps.getChecksStatusFn ?? getChecksStatus;
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const requestPrReviewers =
    deps.requestPrReviewersFn ?? github.requestPrReviewers;
  const nextActionReviewers =
    deps.nextActionReviewersFn ?? github.nextActionReviewers;

  if (pull.user.login === "dependabot[bot]") {
    const files = await github.getPrFiles(pull.number);
    const touchesContainer = files.some((file: string) =>
      file.startsWith("sdks/python/container/")
    );
    if (touchesContainer) {
      console.log(
        `Closing PR ${pull.number} because it is a dependabot PR touching container/`
      );
      await addPrComment(
        pull.number,
        "Closing this PR because dependabot updates for container/** are not allowed due to generated files " +
          "and excluded_paths is disabled due to dependabot/dependabot-core#14408. " +
          "Once issue is resolved, please remove this step."
      );
      await github.closePr(pull.number);
      return;
    }
  }

  let prState = await stateClient.getPrState(pull.number);
  if (!needsProcessed(pull, prState, nowMs)) {
    return;
  }

  console.log(`Processing PR ${pull.number}`);

  // If reviewers are already assigned, we just need to check if we should assign a committer.
  const hasReviewersAssignedForLabels =
    Object.keys(prState.reviewersAssignedForLabels).length > 0;
  const hasGithubReviewers =
    pull.requested_reviewers &&
    pull.requested_reviewers.some(
      (r: any) => Boolean(r?.login) && !github.isBotUser(r)
    );

  if (hasReviewersAssignedForLabels || hasGithubReviewers) {
    if (prState.committerAssigned) {
      console.log(
        `Skipping PR ${pull.number} because a committer has been assigned`
      );
      return;
    }

    const approvers = await approvedBy(pull);
    if (!approvers || approvers.length == 0) {
      console.log(
        `Skipping PR ${pull.number} because reviewers are assigned but haven't approved`
      );
      return;
    }

    // TODO(https://github.com/apache/beam/issues/21417) - also check if the author is a committer, if they are don't auto-assign a committer
    for (const approver of approvers) {
      let labelOfReviewer = prState.getLabelForReviewer(approver);

      // If the approver is a GitHub assigned reviewer but not in our label map,
      // we can try to guess a label from the PR to assign a committer to.
      if (!labelOfReviewer || labelOfReviewer === NO_MATCHING_LABEL) {
        let isGithubReviewer = labelOfReviewer === NO_MATCHING_LABEL;
        if (
          pull.requested_reviewers &&
          pull.requested_reviewers.some((r: any) => r.login === approver)
        )
          isGithubReviewer = true;

        if (isGithubReviewer && pull.labels && pull.labels.length > 0) {
          const validLabels = reviewerConfig.getReviewersForAllLabels();
          const matchingLabel = pull.labels.find(
            (label) => validLabels[label.name.toLowerCase()]
          );
          if (matchingLabel) {
            labelOfReviewer = matchingLabel.name;
          }
        }
      }

      if (labelOfReviewer) {
        if (
          (await github.checkIfCommitter(pull.user.login)) ||
          (await prState.isAnyAssignedReviewerCommitter()) ||
          (await github.checkIfCommitter(approver)) ||
          (await isAnyGithubReviewerCommitter(pull))
        ) {
          console.log(
            "Author or reviewer is committer, not forwarding to another committer"
          );
          // Cache this result so we don't need to keep looking it up.
          prState.committerAssigned = true;
          await stateClient.writePrState(pull.number, prState);
          return;
        }

        console.log(`Assigning a committer for label ${labelOfReviewer}`);
        let reviewersState = await stateClient.getReviewersForLabelState(
          labelOfReviewer
        );
        const availableReviewers =
          reviewerConfig.getReviewersForLabel(labelOfReviewer);
        const fallbackReviewers = reviewerConfig.getFallbackReviewers();
        const chosenCommitter = await reviewersState.assignNextCommitter(
          availableReviewers,
          fallbackReviewers
        );
        prState.reviewersAssignedForLabels[labelOfReviewer] = chosenCommitter;
        prState.committerAssigned = true;

        // Set next action to committer
        await addPrComment(
          pull.number,
          commentStrings.assignCommitter(chosenCommitter)
        );
        await requestPrReviewers(pull.number, [chosenCommitter]);
        await nextActionReviewers(pull.number, pull.labels);
        prState.nextAction = REVIEWERS_ACTION;

        // Persist state
        await stateClient.writePrState(pull.number, prState);
        await stateClient.writeReviewersForLabelState(
          labelOfReviewer,
          reviewersState
        );

        return;
      }
    }
    // If none of the approvers were assigned to the pr, no-op.
    return;
  }

  if (prState.remindAfterTestsPass && prState.remindAfterTestsPass.length > 0) {
    let remindCheckState = await getChecksStatusFn(
      REPO_OWNER,
      REPO,
      pull.head.sha
    );
    return await remindIfChecksCompleted(
      pull,
      stateClient,
      remindCheckState,
      prState,
      addPrComment
    );
  }

  const isBotPr = github.isBotUser(pull.user);

  // Gate 1: Require explicit human-review attestation for all human PRs
  // (both committers and non-committers; automated bots are exempt).
  if (!isBotPr && !hasAuthorReviewAttestation(pull.body)) {
    console.log(
      `PR ${pull.number}: holding reviewer assignment until author attestation checkbox is checked`
    );
    let gate1StateChanged = false;
    if (
      prState.firstAwaitingAutomatedReviewAt ||
      prState.lastAutomatedReviewFallbackCommentAt
    ) {
      prState.firstAwaitingAutomatedReviewAt = 0;
      prState.lastAutomatedReviewFallbackCommentAt = 0;
      gate1StateChanged = true;
    }
    if (
      !prState.lastMissingAttestationCommentAt ||
      nowMs - prState.lastMissingAttestationCommentAt >=
        GATE_REMINDER_INTERVAL_MS
    ) {
      await addPrComment(
        pull.number,
        commentStrings.missingAuthorAttestation()
      );
      prState.lastMissingAttestationCommentAt = nowMs;
      gate1StateChanged = true;
    }
    if (gate1StateChanged) {
      await stateClient.writePrState(pull.number, prState);
    }
    return;
  }
  let stateDirty = false;
  if (prState.lastMissingAttestationCommentAt) {
    prState.lastMissingAttestationCommentAt = 0;
    stateDirty = true;
  }

  // Gate 2: Require the `ready-for-human` label (applied by Gemini review when
  // 0 Critical/High/Medium findings remain, or by a committer) for all human PRs.
  if (!isBotPr && !github.hasLabel(pull, READY_FOR_HUMAN_LABEL)) {
    console.log(
      `PR ${pull.number}: holding reviewer assignment until '${READY_FOR_HUMAN_LABEL}' label is present`
    );
    if (!prState.firstAwaitingAutomatedReviewAt) {
      prState.firstAwaitingAutomatedReviewAt = nowMs;
      stateDirty = true;
    }
    const hasReviewedByGemini = github.hasLabel(pull, REVIEWED_BY_GEMINI_LABEL);
    if (hasReviewedByGemini) {
      if (
        !prState.lastAutomatedReviewCommentAt ||
        nowMs - prState.lastAutomatedReviewCommentAt >=
          GATE_REMINDER_INTERVAL_MS
      ) {
        await addPrComment(
          pull.number,
          commentStrings.awaitingAutomatedReview(true)
        );
        prState.lastAutomatedReviewCommentAt = nowMs;
        stateDirty = true;
      }
    } else if (
      nowMs - prState.firstAwaitingAutomatedReviewAt >=
        AUTOMATED_REVIEW_FALLBACK_GRACE_MS &&
      (!prState.lastAutomatedReviewFallbackCommentAt ||
        nowMs - prState.lastAutomatedReviewFallbackCommentAt >=
          GATE_REMINDER_INTERVAL_MS)
    ) {
      await addPrComment(
        pull.number,
        commentStrings.awaitingAutomatedReview(false)
      );
      prState.lastAutomatedReviewFallbackCommentAt = nowMs;
      stateDirty = true;
    }
    if (stateDirty) {
      await stateClient.writePrState(pull.number, prState);
    }
    return;
  }
  if (
    prState.lastAutomatedReviewCommentAt ||
    prState.firstAwaitingAutomatedReviewAt ||
    prState.lastAutomatedReviewFallbackCommentAt
  ) {
    prState.lastAutomatedReviewCommentAt = 0;
    prState.firstAwaitingAutomatedReviewAt = 0;
    prState.lastAutomatedReviewFallbackCommentAt = 0;
    stateDirty = true;
  }

  // Gate 3: Require passing CI checks.
  let checkState = await getChecksStatusFn(
    REPO_OWNER,
    REPO,
    pull.head.sha
  );

  if (!checkState.succeeded) {
    if (!checkState.completed) {
      if (stateDirty) {
        await stateClient.writePrState(pull.number, prState);
      }
      return;
    }
    return await notifyChecksFailed(pull, stateClient, prState, addPrComment);
  }
  prState.commentedAboutFailingChecks = false;

  // Pick reviewers to assign. Store them in reviewerStateToUpdate and update the prState object with those reviewers (and their associated labels)
  let reviewerStateToUpdate: { [key: string]: typeof ReviewersForLabel } = {};
  let backupReviewersForLabels: { [key: string]: string } = {};
  const exclusionList = [pull.user.login];
  const reviewersForLabels: { [key: string]: string[] } =
    reviewerConfig.getReviewersForLabels(pull.labels, exclusionList);
  const fallbackReviewers = reviewerConfig.getFallbackReviewers(exclusionList);
  var labels = Object.keys(reviewersForLabels);
  if (!labels || labels.length === 0) {
    if (stateDirty) {
      await stateClient.writePrState(pull.number, prState);
    }
    return;
  }
  for (const label of labels) {
    let availableReviewers = reviewersForLabels[label];
    let reviewersState = await stateClient.getReviewersForLabelState(label);
    let chosenReviewer = reviewersState.assignNextReviewer(availableReviewers);
    let backupReviewer = reviewersState.getBackupReviewer(
      availableReviewers,
      chosenReviewer,
      fallbackReviewers
    );
    reviewerStateToUpdate[label] = reviewersState;
    prState.reviewersAssignedForLabels[label] = chosenReviewer;
    if (backupReviewer) {
      backupReviewersForLabels[label] = backupReviewer;
    }
  }

  console.log(`Assigning reviewers for PR ${pull.number}`);
  await addPrComment(
    pull.number,
    commentStrings.assignReviewer(prState.reviewersAssignedForLabels, {
      labels: pull.labels,
      backupReviewers: backupReviewersForLabels,
    })
  );
  await requestPrReviewers(
    pull.number,
    Object.values(prState.reviewersAssignedForLabels)
  );

  await nextActionReviewers(pull.number, pull.labels);
  prState.nextAction = "Reviewers";
  prState.reviewersAssignedAt = nowMs;

  await stateClient.writePrState(pull.number, prState);
  let labelsToUpdate = Object.keys(reviewerStateToUpdate);
  for (const label of labelsToUpdate) {
    await stateClient.writeReviewersForLabelState(
      label,
      reviewerStateToUpdate[label]
    );
  }
}

async function processNewPrs() {
  const githubClient = github.getGitHubClient();
  let reviewerConfig = new ReviewerConfig(PATH_TO_CONFIG_FILE);
  let stateClient = new PersistentState();

  let openPulls = await githubClient.paginate(
    "GET /repos/{owner}/{repo}/pulls",
    {
      owner: REPO_OWNER,
      repo: REPO,
    }
  );

  for (const pull of openPulls) {
    await processPull(pull, reviewerConfig, stateClient);
  }
}

// Only run processNewPrs() when executed directly so other modules (e.g. processPrUpdate)
// can import helper functions like processPull without scanning all open PRs.
if (require.main === module) {
  processNewPrs();
}

export {};
