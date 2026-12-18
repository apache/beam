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
const { ReviewerRateLimiter } = require("./shared/reviewerRateLimiter");
const {
  REPO_OWNER,
  REPO,
  PATH_TO_CONFIG_FILE,
  REVIEWERS_ACTION,
  AWAITING_TRIAGE_LABEL,
  NO_MATCHING_LABEL,
  READY_FOR_HUMAN_LABEL,
  REVIEWED_BY_GEMINI_LABEL,
  PENDING_REVIEW_QUEUE_LABEL,
  USER_IMPACT_BUG_LABEL,
  USER_IMPACT_CONFIG_LABEL,
  USER_IMPACT_FEATURE_LABEL,
  DEFAULT_MAX_REVIEWS_PER_WINDOW,
  DEFAULT_RATE_LIMIT_WINDOW_DAYS,
} = require("./shared/constants");
import { CheckStatus } from "./shared/checks";
import { RateLimitConfig } from "./shared/reviewerConfig";

const AUTHOR_ATTESTATION_CHECKED_REGEX =
  /^ {0,3}[-*+][ \t]+\[[xX]\][ \t]+I,[ \t]*the PR author,[ \t]*have personally reviewed every line of this PR\.?[ \t]*$/im;

const GATE_REMINDER_INTERVAL_MS = 7 * 24 * 60 * 60 * 1000;
const AUTOMATED_REVIEW_FALLBACK_GRACE_MS = 2 * 60 * 60 * 1000;

export interface ProcessPullDeps {
  githubClient?: any;
  reviewerAssignments?: any;
  isCommitterFn?: (username: string) => Promise<boolean>;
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
  addLabelsFn?: (pullNumber: number, labels: string[]) => Promise<void>;
  removeLabelFn?: (pullNumber: number, labelName: string) => Promise<void>;
  approvedByFn?: (pull: any) => Promise<string[]>;
  getPrFilesFn?: (pullNumber: number) => Promise<string[]>;
  closePrFn?: (pullNumber: number) => Promise<void>;
  nowMs?: number;
}

export interface PrioritizedPullEntry {
  pull: any;
  tier: number;
  queuedAt: number;
}

function resolveRateLimitConfig(reviewerConfig: any): RateLimitConfig {
  if (typeof reviewerConfig?.getRateLimitConfig === "function") {
    return reviewerConfig.getRateLimitConfig();
  }
  return {
    maxReviewsPerWindow: DEFAULT_MAX_REVIEWS_PER_WINDOW,
    windowDays: DEFAULT_RATE_LIMIT_WINDOW_DAYS,
    reviewerOverrides: {},
  };
}

async function loadReviewerAssignments(
  stateClient: any,
  provided?: any
): Promise<any> {
  if (provided) {
    return provided;
  }
  if (typeof stateClient?.getReviewerAssignmentsState === "function") {
    return await stateClient.getReviewerAssignmentsState();
  }
  return new ReviewerRateLimiter({});
}

async function hasAnyEligibleCommitter(
  candidatePools: { label: string; reviewers: string[] }[],
  fallbackReviewers: string[],
  isCommitterFn: (username: string) => Promise<boolean>
): Promise<boolean> {
  const seen = new Set<string>();
  const allCandidates: string[] = [];
  for (const pool of candidatePools || []) {
    for (const r of pool?.reviewers || []) {
      const key = (r || "").toLowerCase();
      if (key && !seen.has(key)) {
        seen.add(key);
        allCandidates.push(r);
      }
    }
  }
  for (const r of fallbackReviewers || []) {
    const key = (r || "").toLowerCase();
    if (key && !seen.has(key)) {
      seen.add(key);
      allCandidates.push(r);
    }
  }
  for (const candidate of allCandidates) {
    if (await isCommitterFn(candidate)) {
      return true;
    }
  }
  return false;
}

// Classifies PR priority for queue draining (lower number = higher priority):
//   0: Committers and trustedContributors
//   1: External user-impact: bug
//   2: External user-impact: config
//   3: External user-impact: feature
//   4: Other external / bot PRs
export async function getPrPriorityTier(
  pull: any,
  reviewerConfig: any,
  isCommitterFn: (username: string) => Promise<boolean> = github.checkIfCommitter
): Promise<number> {
  const author = pull?.user?.login || "";
  if (
    author &&
    !github.isBotUser(pull?.user) &&
    (await github.isCommitterOrTrustedContributor(
      author,
      reviewerConfig,
      isCommitterFn
    ))
  ) {
    return 0;
  }
  if (github.hasLabel(pull, USER_IMPACT_BUG_LABEL)) {
    return 1;
  }
  if (github.hasLabel(pull, USER_IMPACT_CONFIG_LABEL)) {
    return 2;
  }
  if (github.hasLabel(pull, USER_IMPACT_FEATURE_LABEL)) {
    return 3;
  }
  return 4;
}

// Orders PRs by priority tier ascending, then queued PRs ahead of unqueued PRs
// within each tier (earliest queuedAt among queued PRs, earliest created_at among
// unqueued PRs, tie-broken by PR number).
export function sortPullsByPriority(
  entries: PrioritizedPullEntry[]
): PrioritizedPullEntry[] {
  return [...entries].sort((a, b) => {
    if (a.tier !== b.tier) {
      return a.tier - b.tier;
    }
    const aQueued = a.queuedAt > 0;
    const bQueued = b.queuedAt > 0;
    if (aQueued !== bQueued) {
      return aQueued ? -1 : 1;
    }
    const aTime = aQueued
      ? a.queuedAt
      : Date.parse(a.pull?.created_at || "") || 0;
    const bTime = bQueued
      ? b.queuedAt
      : Date.parse(b.pull?.created_at || "") || 0;
    if (aTime !== bTime) {
      return aTime - bTime;
    }
    return (a.pull?.number || 0) - (b.pull?.number || 0);
  });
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

async function approvedBy(
  pull: any,
  githubClient?: any
): Promise<string[]> {
  return await github.getActiveApprovedReviewers(pull.number, githubClient);
}

/*
 * Performs all the business logic of processing a new pull request, including:
 * 1) Checking if it needs processed
 * 2) Reminding reviewers if checks have completed (if they've subscribed to that)
 * 3) Picking/assigning reviewers
 * 4) Adding "Next Action: Reviewers label"
 * 5) Storing the state of the pull request/reviewers in a dedicated branch.
 */
async function isAnyGithubReviewerCommitter(
  pull: any,
  isCommitterFn: (username: string) => Promise<boolean> = github.checkIfCommitter
): Promise<boolean> {
  let reviewers: string[] = [];
  if (pull.requested_reviewers && pull.requested_reviewers.length > 0) {
    reviewers = reviewers.concat(
      pull.requested_reviewers
        .filter((r: any) => r?.login && !github.isBotUser(r))
        .map((r: any) => r.login)
    );
  }
  for (const reviewer of reviewers) {
    if (await isCommitterFn(reviewer)) {
      return true;
    }
  }
  return false;
}

async function clearPendingQueueLabelAndFields(
  pull: any,
  prState: typeof Pr,
  removeLabel: (pullNumber: number, labelName: string) => Promise<void>
): Promise<boolean> {
  if (github.hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL)) {
    await removeLabel(pull.number, PENDING_REVIEW_QUEUE_LABEL);
    pull.labels = (pull.labels || []).filter(
      (l: any) =>
        (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
        PENDING_REVIEW_QUEUE_LABEL.toLowerCase()
    );
  }
  let stateChanged = false;
  if (prState.queuedAt) {
    prState.queuedAt = 0;
    stateChanged = true;
  }
  if (prState.commentedAboutQueue) {
    prState.commentedAboutQueue = false;
    stateChanged = true;
  }
  if (prState.bypassGatesForQueue) {
    prState.bypassGatesForQueue = false;
    stateChanged = true;
  }
  return stateChanged;
}

async function queueDeferredCommitterEscalation(
  pull: any,
  prState: typeof Pr,
  label: string,
  rateLimitConfig: RateLimitConfig,
  nowMs: number,
  addLabels: (pullNumber: number, labels: string[]) => Promise<void>,
  addPrComment: (pullNumber: number, body: string) => Promise<void>
): Promise<boolean> {
  let stateChanged = false;
  if (!prState.needsCommitter) {
    prState.needsCommitter = true;
    stateChanged = true;
  }
  if (!prState.queuedAt) {
    prState.queuedAt = nowMs;
    stateChanged = true;
  }
  if (!github.hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL)) {
    await addLabels(pull.number, [PENDING_REVIEW_QUEUE_LABEL]);
    pull.labels = (pull.labels || []).concat([
      { name: PENDING_REVIEW_QUEUE_LABEL },
    ]);
  }
  if (!prState.commentedAboutQueue) {
    await addPrComment(
      pull.number,
      commentStrings.queuedForReview(
        label,
        rateLimitConfig.maxReviewsPerWindow,
        rateLimitConfig.windowDays,
        true
      )
    );
    prState.commentedAboutQueue = true;
    stateChanged = true;
  }
  return stateChanged;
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
  const addLabels =
    deps.addLabelsFn ??
    ((prNum: number, labels: string[]) =>
      github.addLabels(prNum, labels, deps.githubClient));
  const removeLabel =
    deps.removeLabelFn ??
    ((prNum: number, labelName: string) =>
      github.removeLabelSafe(prNum, labelName, deps.githubClient));
  const getPrFiles = deps.getPrFilesFn ?? github.getPrFiles;
  const closePr = deps.closePrFn ?? github.closePr;
  const getApprovers =
    deps.approvedByFn ?? ((p: any) => approvedBy(p, deps.githubClient));
  const rateLimitConfig = resolveRateLimitConfig(reviewerConfig);
  const isCommitter = deps.isCommitterFn ?? github.checkIfCommitter;

  if (pull.user.login === "dependabot[bot]") {
    const files = await getPrFiles(pull.number);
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
      await closePr(pull.number);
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

  if (
    hasReviewersAssignedForLabels ||
    hasGithubReviewers ||
    prState.needsCommitter
  ) {
    if (!prState.needsCommitter) {
      const queueClearedForAssigned = await clearPendingQueueLabelAndFields(
        pull,
        prState,
        removeLabel
      );
      if (queueClearedForAssigned) {
        await stateClient.writePrState(pull.number, prState);
      }
    }

    if (prState.committerAssigned) {
      console.log(
        `Skipping PR ${pull.number} because a committer has been assigned`
      );
      return;
    }

    const approvers = await getApprovers(pull);

    // If a prior committer escalation was deferred due to capacity or a
    // committer opted out while another non-committer remains assigned,
    // assign a committer directly instead of requiring an approver to still
    // appear in reviewersAssignedForLabels / requested_reviewers.
    if (prState.needsCommitter) {
      let anyAssignedCommitter = false;
      for (const assigned of Object.values(
        prState.reviewersAssignedForLabels || {}
      ) as string[]) {
        if (await isCommitter(assigned)) {
          anyAssignedCommitter = true;
          break;
        }
      }
      let anyApproverCommitter = false;
      for (const approver of approvers || []) {
        if (await isCommitter(approver)) {
          anyApproverCommitter = true;
          break;
        }
      }
      if (
        (await isCommitter(pull.user.login)) ||
        anyAssignedCommitter ||
        anyApproverCommitter ||
        (await isAnyGithubReviewerCommitter(pull, isCommitter))
      ) {
        console.log(
          "Author or reviewer is committer, not forwarding to another committer"
        );
        prState.committerAssigned = true;
        prState.needsCommitter = false;
        await clearPendingQueueLabelAndFields(pull, prState, removeLabel);
        await stateClient.writePrState(pull.number, prState);
        return;
      }

      const exclusionList = [
        pull.user.login,
        ...(approvers || []),
        ...(prState.optedOutReviewers || []),
        ...(Object.values(
          prState.reviewersAssignedForLabels || {}
        ) as string[]),
        ...((pull.requested_reviewers || [])
          .filter((r: any) => Boolean(r?.login) && !github.isBotUser(r))
          .map((r: any) => r.login) as string[]),
      ].filter(Boolean);
      const orderedCandidates: { label: string; reviewers: string[] }[] =
        typeof reviewerConfig.getOrderedReviewersForLabels === "function"
          ? reviewerConfig.getOrderedReviewersForLabels(
              pull.labels,
              exclusionList
            )
          : Object.entries(
              reviewerConfig.getReviewersForLabels(pull.labels, exclusionList)
            ).map(([label, reviewers]) => ({
              label,
              reviewers: reviewers as string[],
            }));
      const fallbackReviewers =
        reviewerConfig.getFallbackReviewers(exclusionList);
      const reviewerAssignments = await loadReviewerAssignments(
        stateClient,
        deps.reviewerAssignments
      );

      let targetLabel = orderedCandidates[0]?.label || NO_MATCHING_LABEL;
      let reviewersState: any = null;
      let chosenCommitter = "";
      const loadedStates: { [label: string]: any } = {};

      for (const candidate of orderedCandidates) {
        const stateForLabel = await stateClient.getReviewersForLabelState(
          candidate.label
        );
        loadedStates[candidate.label] = stateForLabel;
        const picked = await reviewerAssignments.selectCommitterWithCapacity(
          candidate.reviewers,
          [],
          stateForLabel.dateOfLastReviewAssignment,
          rateLimitConfig,
          isCommitter,
          nowMs
        );
        if (picked) {
          targetLabel = candidate.label;
          reviewersState = stateForLabel;
          chosenCommitter = picked;
          break;
        }
      }

      if (!chosenCommitter) {
        const primaryState =
          loadedStates[targetLabel] ||
          (await stateClient.getReviewersForLabelState(targetLabel));
        if (targetLabel !== NO_MATCHING_LABEL || orderedCandidates.length === 0) {
          const picked = await reviewerAssignments.selectCommitterWithCapacity(
            [],
            fallbackReviewers,
            primaryState.dateOfLastReviewAssignment,
            rateLimitConfig,
            isCommitter,
            nowMs
          );
          if (picked) {
            reviewersState = primaryState;
            chosenCommitter = picked;
          }
        }
      }

      if (!chosenCommitter) {
        if (
          !(await hasAnyEligibleCommitter(
            orderedCandidates,
            fallbackReviewers,
            isCommitter
          ))
        ) {
          console.log(
            `PR ${pull.number}: no eligible committers exist after exclusions; clearing pending-review-queue`
          );
          const queueCleared = await clearPendingQueueLabelAndFields(
            pull,
            prState,
            removeLabel
          );
          if (queueCleared) {
            await stateClient.writePrState(pull.number, prState);
          }
          await addPrComment(pull.number, commentStrings.noLegalReviewers());
          return;
        }
        console.log(
          `PR ${pull.number}: all candidate committers for ${targetLabel} (and other matching/fallback labels) are at rolling review capacity; keeping committer escalation queued`
        );
        const queuedChanged = await queueDeferredCommitterEscalation(
          pull,
          prState,
          targetLabel,
          rateLimitConfig,
          nowMs,
          addLabels,
          addPrComment
        );
        if (queuedChanged) {
          await stateClient.writePrState(pull.number, prState);
        }
        return;
      }

      const storageLabel = prState.getCommitterStorageLabel(
        targetLabel,
        orderedCandidates.map((c) => c.label),
        approvers,
        NO_MATCHING_LABEL
      );
      prState.removeApprovedReviewers(approvers);
      reviewersState.dateOfLastReviewAssignment[chosenCommitter] = nowMs;
      prState.reviewersAssignedForLabels[storageLabel] = chosenCommitter;
      prState.committerAssigned = true;
      prState.needsCommitter = false;
      prState.reviewersAssignedAt = prState.reviewersAssignedAt || nowMs;
      reviewerAssignments.recordAssignment(chosenCommitter, pull.number, nowMs);

      await addPrComment(
        pull.number,
        commentStrings.assignCommitter(chosenCommitter)
      );
      await requestPrReviewers(pull.number, [chosenCommitter]);
      await clearPendingQueueLabelAndFields(pull, prState, removeLabel);
      await nextActionReviewers(pull.number, pull.labels);
      prState.nextAction = REVIEWERS_ACTION;

      if (typeof stateClient.writeReviewerAssignmentsState === "function") {
        await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
      }
      await stateClient.writePrState(pull.number, prState);
      await stateClient.writeReviewersForLabelState(
        targetLabel,
        reviewersState
      );
      return;
    }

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
        let anyAssignedCommitter = false;
        for (const assigned of Object.values(
          prState.reviewersAssignedForLabels || {}
        ) as string[]) {
          if (await isCommitter(assigned)) {
            anyAssignedCommitter = true;
            break;
          }
        }
        let anyApproverCommitter = false;
        for (const a of approvers || []) {
          if (await isCommitter(a)) {
            anyApproverCommitter = true;
            break;
          }
        }
        if (
          (await isCommitter(pull.user.login)) ||
          anyAssignedCommitter ||
          anyApproverCommitter ||
          (await isAnyGithubReviewerCommitter(pull, isCommitter))
        ) {
          console.log(
            "Author or reviewer is committer, not forwarding to another committer"
          );
          // Cache this result so we don't need to keep looking it up.
          prState.committerAssigned = true;
          prState.needsCommitter = false;
          await stateClient.writePrState(pull.number, prState);
          return;
        }

        console.log(`Assigning a committer for label ${labelOfReviewer}`);
        const reviewerAssignments = await loadReviewerAssignments(
          stateClient,
          deps.reviewerAssignments
        );
        const exclusionList = [
          pull.user.login,
          ...(approvers || []),
          ...(prState.optedOutReviewers || []),
          ...(Object.values(
            prState.reviewersAssignedForLabels || {}
          ) as string[]),
          ...((pull.requested_reviewers || [])
            .map((r: any) => r?.login)
            .filter(Boolean) as string[]),
        ].filter(Boolean);
        const fallbackReviewers =
          reviewerConfig.getFallbackReviewers(exclusionList);

        const primaryCandidates = reviewerConfig.getReviewersForLabel(
          labelOfReviewer,
          exclusionList
        );
        const orderedOtherCandidates: { label: string; reviewers: string[] }[] =
          typeof reviewerConfig.getOrderedReviewersForLabels === "function"
            ? reviewerConfig
                .getOrderedReviewersForLabels(pull.labels, exclusionList)
                .filter(
                  (c: { label: string; reviewers: string[] }) =>
                    c.label.toLowerCase() !== labelOfReviewer.toLowerCase() &&
                    c.label !== NO_MATCHING_LABEL
                )
            : [];
        const escalationCandidates: { label: string; reviewers: string[] }[] = [
          { label: labelOfReviewer, reviewers: primaryCandidates },
          ...orderedOtherCandidates,
        ];

        let targetLabel = labelOfReviewer;
        let reviewersState: any = null;
        let chosenCommitter = "";
        const loadedStates: { [label: string]: any } = {};

        for (const candidate of escalationCandidates) {
          const stateForLabel = await stateClient.getReviewersForLabelState(
            candidate.label
          );
          loadedStates[candidate.label] = stateForLabel;
          const picked = await reviewerAssignments.selectCommitterWithCapacity(
            candidate.reviewers,
            [],
            stateForLabel.dateOfLastReviewAssignment,
            rateLimitConfig,
            isCommitter,
            nowMs
          );
          if (picked) {
            targetLabel = candidate.label;
            reviewersState = stateForLabel;
            chosenCommitter = picked;
            break;
          }
        }

        if (!chosenCommitter) {
          const primaryState =
            loadedStates[labelOfReviewer] ||
            (await stateClient.getReviewersForLabelState(labelOfReviewer));
          const picked = await reviewerAssignments.selectCommitterWithCapacity(
            [],
            fallbackReviewers,
            primaryState.dateOfLastReviewAssignment,
            rateLimitConfig,
            isCommitter,
            nowMs
          );
          if (picked) {
            targetLabel = labelOfReviewer;
            reviewersState = primaryState;
            chosenCommitter = picked;
          }
        }

        if (!chosenCommitter) {
          if (
            !(await hasAnyEligibleCommitter(
              escalationCandidates,
              fallbackReviewers,
              isCommitter
            ))
          ) {
            console.log(
              `PR ${pull.number}: no eligible committers exist after exclusions; not queueing`
            );
            const queueCleared = await clearPendingQueueLabelAndFields(
              pull,
              prState,
              removeLabel
            );
            if (queueCleared) {
              await stateClient.writePrState(pull.number, prState);
            }
            await addPrComment(pull.number, commentStrings.noLegalReviewers());
            return;
          }
          console.log(
            `PR ${pull.number}: all candidate committers for ${labelOfReviewer} (and other matching/fallback labels) are at rolling review capacity; deferring final-approval assignment`
          );
          const queuedChanged = await queueDeferredCommitterEscalation(
            pull,
            prState,
            labelOfReviewer,
            rateLimitConfig,
            nowMs,
            addLabels,
            addPrComment
          );
          if (queuedChanged) {
            await stateClient.writePrState(pull.number, prState);
          }
          return;
        }
        const storageLabel = prState.getCommitterStorageLabel(
          targetLabel,
          escalationCandidates.map((c) => c.label),
          approvers,
          NO_MATCHING_LABEL
        );
        prState.removeApprovedReviewers(approvers);
        reviewersState.dateOfLastReviewAssignment[chosenCommitter] = nowMs;
        prState.reviewersAssignedForLabels[storageLabel] = chosenCommitter;
        prState.committerAssigned = true;
        prState.needsCommitter = false;
        reviewerAssignments.recordAssignment(
          chosenCommitter,
          pull.number,
          nowMs
        );

        // Set next action to committer
        await addPrComment(
          pull.number,
          commentStrings.assignCommitter(chosenCommitter)
        );
        await requestPrReviewers(pull.number, [chosenCommitter]);
        await clearPendingQueueLabelAndFields(pull, prState, removeLabel);
        await nextActionReviewers(pull.number, pull.labels);
        prState.nextAction = REVIEWERS_ACTION;

        // Persist state
        if (typeof stateClient.writeReviewerAssignmentsState === "function") {
          await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
        }
        await stateClient.writePrState(pull.number, prState);
        await stateClient.writeReviewersForLabelState(
          targetLabel,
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
  const bypassGates = Boolean(prState.bypassGatesForQueue);
  let stateDirty = false;

  if (!bypassGates) {
    // Gate 1: Require explicit human-review attestation for all human PRs
    // (both committers and non-committers; automated bots are exempt).
    if (!isBotPr && !hasAuthorReviewAttestation(pull.body)) {
      console.log(
        `PR ${pull.number}: holding reviewer assignment until author attestation checkbox is checked`
      );
      let stateChanged = await clearPendingQueueLabelAndFields(
        pull,
        prState,
        removeLabel
      );
      if (
        prState.firstAwaitingAutomatedReviewAt ||
        prState.lastAutomatedReviewFallbackCommentAt
      ) {
        prState.firstAwaitingAutomatedReviewAt = 0;
        prState.lastAutomatedReviewFallbackCommentAt = 0;
        stateChanged = true;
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
        stateChanged = true;
      }
      if (stateChanged) {
        await stateClient.writePrState(pull.number, prState);
      }
      return;
    }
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
      let stateChanged =
        (await clearPendingQueueLabelAndFields(pull, prState, removeLabel)) ||
        stateDirty;
      if (!prState.firstAwaitingAutomatedReviewAt) {
        prState.firstAwaitingAutomatedReviewAt = nowMs;
        stateChanged = true;
      }
      const hasReviewedByGemini = github.hasLabel(
        pull,
        REVIEWED_BY_GEMINI_LABEL
      );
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
          stateChanged = true;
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
        stateChanged = true;
      }
      if (stateChanged) {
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
      const queueCleared = await clearPendingQueueLabelAndFields(
        pull,
        prState,
        removeLabel
      );
      if (!checkState.completed) {
        if (queueCleared || stateDirty) {
          await stateClient.writePrState(pull.number, prState);
        }
        return;
      }
      if ((queueCleared || stateDirty) && prState.commentedAboutFailingChecks) {
        await stateClient.writePrState(pull.number, prState);
      }
      return await notifyChecksFailed(pull, stateClient, prState, addPrComment);
    }
    prState.commentedAboutFailingChecks = false;
  }

  // Pick reviewers to assign under the global rolling review cap (never
  // bypassed, even for Tier 0 committer PRs). Try matching labels in priority
  // order before falling back to fallbackReviewers; if all matching labels and
  // fallbackReviewers are at capacity, place the PR in pending-review-queue.
  const reviewerAssignments = await loadReviewerAssignments(
    stateClient,
    deps.reviewerAssignments
  );
  let reviewerStateToUpdate: { [key: string]: any } = {};
  let backupReviewersForLabels: { [key: string]: string } = {};
  const exclusionList = [
    pull.user.login,
    ...(prState.optedOutReviewers || []),
  ].filter(Boolean);
  const orderedCandidates: { label: string; reviewers: string[] }[] =
    typeof reviewerConfig.getOrderedReviewersForLabels === "function"
      ? reviewerConfig.getOrderedReviewersForLabels(pull.labels, exclusionList)
      : Object.entries(
          reviewerConfig.getReviewersForLabels(pull.labels, exclusionList)
        ).map(([label, reviewers]) => ({
          label,
          reviewers: reviewers as string[],
        }));
  const fallbackReviewers = reviewerConfig.getFallbackReviewers(exclusionList);
  if (orderedCandidates.length === 0) {
    const queueCleared = await clearPendingQueueLabelAndFields(
      pull,
      prState,
      removeLabel
    );
    if (queueCleared || stateDirty) {
      await stateClient.writePrState(pull.number, prState);
    }
    return;
  }

  let chosenLabel = "";
  let chosenReviewer = "";
  let chosenReviewersState: any = null;
  let chosenAvailableReviewers: string[] = [];
  const loadedStates: { [label: string]: any } = {};

  for (const candidate of orderedCandidates) {
    const reviewersState = await stateClient.getReviewersForLabelState(
      candidate.label
    );
    loadedStates[candidate.label] = reviewersState;
    const picked = reviewerAssignments.selectReviewerWithCapacity(
      candidate.reviewers,
      reviewersState.dateOfLastReviewAssignment,
      rateLimitConfig,
      nowMs
    );
    if (picked) {
      chosenLabel = candidate.label;
      chosenReviewer = picked;
      chosenReviewersState = reviewersState;
      chosenAvailableReviewers = candidate.reviewers;
      break;
    }
  }

  const primaryLabel = orderedCandidates[0].label;
  if (!chosenReviewer && primaryLabel !== NO_MATCHING_LABEL) {
    const primaryState =
      loadedStates[primaryLabel] ||
      (await stateClient.getReviewersForLabelState(primaryLabel));
    const picked = reviewerAssignments.selectReviewerWithCapacity(
      fallbackReviewers,
      primaryState.dateOfLastReviewAssignment,
      rateLimitConfig,
      nowMs
    );
    if (picked) {
      chosenLabel = primaryLabel;
      chosenReviewer = picked;
      chosenReviewersState = primaryState;
      chosenAvailableReviewers = orderedCandidates[0].reviewers;
    }
  }

  if (!chosenReviewer) {
    console.log(
      `PR ${pull.number}: all reviewers for label '${primaryLabel}' (and other matching/fallback labels) are at rolling capacity (${rateLimitConfig.maxReviewsPerWindow}/${rateLimitConfig.windowDays}d); queueing in '${PENDING_REVIEW_QUEUE_LABEL}'`
    );
    if (!github.hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL)) {
      await addLabels(pull.number, [PENDING_REVIEW_QUEUE_LABEL]);
      pull.labels = (pull.labels || []).concat([
        { name: PENDING_REVIEW_QUEUE_LABEL },
      ]);
    }
    if (!prState.queuedAt) {
      prState.queuedAt = nowMs;
    }
    if (!prState.commentedAboutQueue) {
      await addPrComment(
        pull.number,
        commentStrings.queuedForReview(
          primaryLabel,
          rateLimitConfig.maxReviewsPerWindow,
          rateLimitConfig.windowDays,
          false
        )
      );
      prState.commentedAboutQueue = true;
    }
    await stateClient.writePrState(pull.number, prState);
    return;
  }

  chosenReviewersState.dateOfLastReviewAssignment[chosenReviewer] = nowMs;
  const eligibleBackups = reviewerAssignments.filterEligibleReviewers(
    chosenAvailableReviewers,
    rateLimitConfig,
    nowMs
  );
  const eligibleFallbackBackups = reviewerAssignments.filterEligibleReviewers(
    fallbackReviewers,
    rateLimitConfig,
    nowMs
  );
  let backupReviewer = chosenReviewersState.getBackupReviewer(
    eligibleBackups,
    chosenReviewer,
    eligibleFallbackBackups
  );
  reviewerStateToUpdate[chosenLabel] = chosenReviewersState;
  prState.reviewersAssignedForLabels[chosenLabel] = chosenReviewer;
  if (backupReviewer) {
    backupReviewersForLabels[chosenLabel] = backupReviewer;
  }

  const assignedReviewers = Object.values(
    prState.reviewersAssignedForLabels
  ) as string[];
  for (const reviewer of assignedReviewers) {
    reviewerAssignments.recordAssignment(reviewer, pull.number, nowMs);
  }

  console.log(`Assigning reviewers for PR ${pull.number}`);
  await addPrComment(
    pull.number,
    commentStrings.assignReviewer(prState.reviewersAssignedForLabels, {
      labels: pull.labels,
      backupReviewers: backupReviewersForLabels,
    })
  );
  await requestPrReviewers(pull.number, assignedReviewers);

  if (github.hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL)) {
    await removeLabel(pull.number, PENDING_REVIEW_QUEUE_LABEL);
    pull.labels = (pull.labels || []).filter(
      (l: any) =>
        (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
        PENDING_REVIEW_QUEUE_LABEL.toLowerCase()
    );
  }
  await nextActionReviewers(pull.number, pull.labels);
  prState.nextAction = "Reviewers";
  prState.reviewersAssignedAt = prState.reviewersAssignedAt || nowMs;
  prState.queuedAt = 0;
  prState.commentedAboutQueue = false;
  prState.bypassGatesForQueue = false;

  if (typeof stateClient.writeReviewerAssignmentsState === "function") {
    await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
  }
  await stateClient.writePrState(pull.number, prState);
  let labelsToUpdate = Object.keys(reviewerStateToUpdate);
  for (const label of labelsToUpdate) {
    await stateClient.writeReviewersForLabelState(
      label,
      reviewerStateToUpdate[label]
    );
  }
}

export async function processOpenPulls(
  openPulls: any[],
  reviewerConfig: any,
  stateClient: any,
  deps: ProcessPullDeps = {}
): Promise<void> {
  const nowMs = deps.nowMs ?? Date.now();
  const rateLimitConfig = resolveRateLimitConfig(reviewerConfig);
  const reviewerAssignments = await loadReviewerAssignments(
    stateClient,
    deps.reviewerAssignments
  );
  reviewerAssignments.prune(rateLimitConfig.windowDays, nowMs);

  const isCommitterBase = deps.isCommitterFn ?? github.checkIfCommitter;
  const committerCache = new Map<string, boolean>();
  const cachedIsCommitter = async (username: string): Promise<boolean> => {
    const key = username.toLowerCase();
    if (!committerCache.has(key)) {
      committerCache.set(key, await isCommitterBase(username));
    }
    return committerCache.get(key)!;
  };

  const removeLabel =
    deps.removeLabelFn ??
    ((prNum: number, labelName: string) =>
      github.removeLabelSafe(prNum, labelName, deps.githubClient));

  const candidates: PrioritizedPullEntry[] = [];
  for (const pull of openPulls) {
    const prState = await stateClient.getPrState(pull.number);
    const isDependabotPr = pull?.user?.login === "dependabot[bot]";
    if (!isDependabotPr && !needsProcessed(pull, prState, nowMs)) {
      if (
        pull?.state?.toLowerCase() === "open" &&
        (github.hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL) ||
          prState.queuedAt ||
          prState.commentedAboutQueue ||
          prState.bypassGatesForQueue)
      ) {
        const cleared = await clearPendingQueueLabelAndFields(
          pull,
          prState,
          removeLabel
        );
        if (cleared) {
          await stateClient.writePrState(pull.number, prState);
        }
      }
      continue;
    }
    const hasReviewersAssignedForLabels =
      Object.keys(prState.reviewersAssignedForLabels || {}).length > 0;
    const hasGithubReviewers =
      pull.requested_reviewers &&
      pull.requested_reviewers.some(
        (r: any) => Boolean(r?.login) && !github.isBotUser(r)
      );
    const alreadyAssigned =
      hasReviewersAssignedForLabels || hasGithubReviewers;
    if (alreadyAssigned && prState.committerAssigned) {
      if (
        github.hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL) ||
        prState.queuedAt ||
        prState.commentedAboutQueue ||
        prState.bypassGatesForQueue
      ) {
        const cleared = await clearPendingQueueLabelAndFields(
          pull,
          prState,
          removeLabel
        );
        if (cleared) {
          await stateClient.writePrState(pull.number, prState);
        }
      }
      continue;
    }
    const tier =
      alreadyAssigned || prState.needsCommitter
        ? 0
        : await getPrPriorityTier(pull, reviewerConfig, cachedIsCommitter);
    candidates.push({
      pull,
      tier,
      queuedAt: prState.queuedAt || 0,
    });
  }

  const ordered = sortPullsByPriority(candidates);
  for (const entry of ordered) {
    if (typeof stateClient.syncReviewerAssignmentsFromDisk === "function") {
      stateClient.syncReviewerAssignmentsFromDisk(reviewerAssignments);
    }
    await processPull(entry.pull, reviewerConfig, stateClient, {
      ...deps,
      reviewerAssignments,
      isCommitterFn: cachedIsCommitter,
      nowMs,
    });
  }

  if (
    typeof stateClient.writeReviewerAssignmentsState === "function" &&
    typeof reviewerAssignments.getDirtyReviewers === "function" &&
    reviewerAssignments.getDirtyReviewers().length > 0
  ) {
    await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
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

  await processOpenPulls(openPulls, reviewerConfig, stateClient, {
    githubClient,
  });
}

// Only run processNewPrs() when executed directly so other modules (e.g. processPrUpdate)
// can import helper functions like processPull without scanning all open PRs.
if (require.main === module) {
  processNewPrs();
}

export {};
