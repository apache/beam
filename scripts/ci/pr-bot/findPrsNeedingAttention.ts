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
const commentStrings = require("./shared/commentStrings");
const { ReviewerConfig } = require("./shared/reviewerConfig");
const { PersistentState } = require("./shared/persistentState");
const {
  REPO_OWNER,
  REPO,
  PATH_TO_CONFIG_FILE,
  SLOW_REVIEW_LABEL,
  REASSIGNED_REVIEWERS_LABEL,
  AWAITING_TRIAGE_LABEL,
  PENDING_REVIEW_QUEUE_LABEL,
  NEXT_ACTION_REVIEWERS_LABEL,
  AUTHOR_ACTION,
  NO_MATCHING_LABEL,
} = require("./shared/constants");
const { hasLabel } = github;
const ONE_DAY_MS = 24 * 60 * 60 * 1000;

export interface FindPrsNeedingAttentionDeps {
  githubClient?: any;
  isCommitterFn?: (username: string) => Promise<boolean>;
  addPrCommentFn?: (pullNumber: number, body: string) => Promise<void>;
  requestPrReviewersFn?: (
    pullNumber: number,
    reviewers: string[]
  ) => Promise<void>;
  addLabelsFn?: (pullNumber: number, labels: string[]) => Promise<void>;
  removeLabelFn?: (pullNumber: number, labelName: string) => Promise<void>;
  nextActionAuthorFn?: (
    pullNumber: number,
    existingLabels: any[]
  ) => Promise<void>;
  isSlowReviewFn?: (pull: any) => Promise<boolean>;
  nowMs?: number;
}

function getTwoWeekdaysAgo(nowMs: number = Date.now()): Date {
  const twoWeekDaysAgo = new Date(nowMs - 2 * ONE_DAY_MS);
  const currentDay = new Date(nowMs).getDay();
  // If Saturday, sunday, monday, or tuesday, add extra time to account for weekend.
  if (currentDay === 6) {
    twoWeekDaysAgo.setDate(twoWeekDaysAgo.getDate() - 1);
  } else if (currentDay <= 2) {
    twoWeekDaysAgo.setDate(twoWeekDaysAgo.getDate() - 2);
  }

  return twoWeekDaysAgo;
}

async function isSlowReview(
  pull: any,
  nowMs: number = Date.now(),
  githubClient?: any
): Promise<boolean> {
  if (!hasLabel(pull, NEXT_ACTION_REVIEWERS_LABEL)) {
    return false;
  }
  const lastModified = new Date(pull.updated_at);
  const sevenDaysAgo = new Date(nowMs - 7 * ONE_DAY_MS);
  if (lastModified.getTime() < sevenDaysAgo.getTime()) {
    return true;
  }

  // If it has no comments from a non-bot/author in the last 2 weekdays, return true
  const twoWeekDaysAgo = getTwoWeekdaysAgo(nowMs);
  if (lastModified.getTime() >= twoWeekDaysAgo.getTime()) {
    return false;
  }
  const pullAuthor = pull.user.login;
  const client = githubClient || github.getGitHubClient();
  const comments = (
    await client.rest.issues.listComments({
      owner: REPO_OWNER,
      repo: REPO,
      issue_number: pull.number,
    })
  ).data;
  for (const comment of comments) {
    if (
      comment.user &&
      comment.user.login !== pullAuthor &&
      !github.isBotUser(comment.user)
    ) {
      return false;
    }
  }

  const reviewComments = (
    await client.rest.pulls.listReviewComments({
      owner: REPO_OWNER,
      repo: REPO,
      pull_number: pull.number,
    })
  ).data;
  for (const comment of reviewComments) {
    if (
      comment.user &&
      comment.user.login !== pullAuthor &&
      !github.isBotUser(comment.user)
    ) {
      return false;
    }
  }

  return true;
}

export async function assignToNewReviewers(
  pull: any,
  reviewerConfig: typeof ReviewerConfig,
  stateClient: typeof PersistentState,
  reviewerAssignments?: any,
  deps: FindPrsNeedingAttentionDeps = {}
): Promise<boolean> {
  const nowMs = deps.nowMs ?? Date.now();
  const isCommitter = deps.isCommitterFn ?? github.checkIfCommitter;
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const requestPrReviewers =
    deps.requestPrReviewersFn ?? github.requestPrReviewers;
  let prState = await stateClient.getPrState(pull.number);
  let reviewerStateToUpdate = {};
  const labelObjects = pull.labels;
  let reviewersToExclude: string[] = [
    ...(Object.values(prState.reviewersAssignedForLabels || {}) as string[]),
    ...(prState.optedOutReviewers || []),
  ];
  if (pull.requested_reviewers) {
    reviewersToExclude = reviewersToExclude.concat(
      pull.requested_reviewers.map((r: any) => r.login).filter(Boolean)
    );
  }
  reviewersToExclude.push(pull.user.login);
  const orderedCandidates: { label: string; reviewers: string[] }[] =
    typeof reviewerConfig.getOrderedReviewersForLabels === "function"
      ? reviewerConfig.getOrderedReviewersForLabels(
          labelObjects,
          reviewersToExclude
        )
      : Object.entries(
          reviewerConfig.getReviewersForLabels(labelObjects, reviewersToExclude)
        ).map(([label, reviewers]) => ({
          label,
          reviewers: reviewers as string[],
        }));
  const fallbackReviewers =
    reviewerConfig.getFallbackReviewers(reviewersToExclude);
  const rateLimitConfig = reviewerConfig.getRateLimitConfig();
  const assignmentsState =
    reviewerAssignments || (await stateClient.getReviewerAssignmentsState());
  let backupReviewersForLabels: { [key: string]: string } = {};
  const newReviewersAssigned: { [key: string]: string } = {};
  if (orderedCandidates.length === 0) {
    return false;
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
    const picked = await assignmentsState.selectCommitterWithCapacity(
      candidate.reviewers,
      [],
      reviewersState.dateOfLastReviewAssignment,
      rateLimitConfig,
      isCommitter,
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
    const picked = await assignmentsState.selectCommitterWithCapacity(
      [],
      fallbackReviewers,
      primaryState.dateOfLastReviewAssignment,
      rateLimitConfig,
      isCommitter,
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
      `PR ${pull.number}: no eligible committers under rolling capacity for '${primaryLabel}' (or other matching/fallback labels); deferring reassignment`
    );
    return false;
  }

  chosenReviewersState.dateOfLastReviewAssignment[chosenReviewer] = nowMs;
  const eligibleBackups = assignmentsState.filterEligibleReviewers(
    chosenAvailableReviewers,
    rateLimitConfig,
    nowMs
  );
  const eligibleFallback = assignmentsState.filterEligibleReviewers(
    fallbackReviewers,
    rateLimitConfig,
    nowMs
  );
  const backupReviewer = chosenReviewersState.getBackupReviewer(
    eligibleBackups,
    chosenReviewer,
    eligibleFallback
  );
  reviewerStateToUpdate[chosenLabel] = chosenReviewersState;
  newReviewersAssigned[chosenLabel] = chosenReviewer;
  if (backupReviewer) {
    backupReviewersForLabels[chosenLabel] = backupReviewer;
  }

  if (Object.keys(newReviewersAssigned).length === 0) {
    return false;
  }

  prState.reviewersAssignedForLabels = newReviewersAssigned;
  prState.committerAssigned = true;
  prState.needsCommitter = false;
  for (const reviewer of Object.values(newReviewersAssigned)) {
    assignmentsState.recordAssignment(reviewer, pull.number, nowMs);
  }

  console.log(`Assigning new reviewers for pr ${pull.number}`);
  await addPrComment(
    pull.number,
    commentStrings.assignNewReviewer(prState.reviewersAssignedForLabels, {
      labels: pull.labels,
      backupReviewers: backupReviewersForLabels,
    })
  );
  await requestPrReviewers(
    pull.number,
    Object.values(prState.reviewersAssignedForLabels)
  );

  if (typeof stateClient.writeReviewerAssignmentsState === "function") {
    await stateClient.writeReviewerAssignmentsState(assignmentsState);
  }
  await stateClient.writePrState(pull.number, prState);
  let labelsToUpdate = Object.keys(reviewerStateToUpdate);
  for (const label of labelsToUpdate) {
    await stateClient.writeReviewersForLabelState(
      label,
      reviewerStateToUpdate[label]
    );
  }
  return true;
}

// Flag any prs that have been awaiting reviewer action at least 7 days,
// or have been awaiting initial review for at least 2 days and ping the reviewers
// If there's still no action after 2 more days, assign a new set of committers.
export async function processPull(
  pull: any,
  reviewerConfig: typeof ReviewerConfig,
  stateClient: typeof PersistentState,
  reviewerAssignments?: any,
  deps: FindPrsNeedingAttentionDeps = {}
) {
  const nowMs = deps.nowMs ?? Date.now();
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const nextActionAuthor = deps.nextActionAuthorFn ?? github.nextActionAuthor;
  const addLabels =
    deps.addLabelsFn ??
    ((prNum: number, labels: string[]) =>
      github.addLabels(prNum, labels, deps.githubClient));
  const removeLabel =
    deps.removeLabelFn ??
    ((prNum: number, labelName: string) =>
      github.removeLabelSafe(prNum, labelName, deps.githubClient));
  const checkIsSlowReview =
    deps.isSlowReviewFn ??
    ((p: any) => isSlowReview(p, nowMs, deps.githubClient));

  const prState = await stateClient.getPrState(pull.number);
  if (prState.stopReviewerNotifications) {
    console.log(`Skipping PR ${pull.number} - notifications silenced`);
    return;
  }
  if (hasLabel(pull, AWAITING_TRIAGE_LABEL)) {
    console.log(`Skipping PR ${pull.number} - awaiting triage`);
    return;
  }
  if (pull.draft) {
    let stateChanged = false;
    if (hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL)) {
      await removeLabel(pull.number, PENDING_REVIEW_QUEUE_LABEL);
      pull.labels = (pull.labels || []).filter(
        (l: any) =>
          (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
          PENDING_REVIEW_QUEUE_LABEL.toLowerCase()
      );
    }
    if (
      prState.queuedAt ||
      prState.commentedAboutQueue ||
      prState.bypassGatesForQueue
    ) {
      prState.queuedAt = 0;
      prState.commentedAboutQueue = false;
      prState.bypassGatesForQueue = false;
      stateChanged = true;
    }
    if (hasLabel(pull, NEXT_ACTION_REVIEWERS_LABEL)) {
      await nextActionAuthor(pull.number, pull.labels);
      prState.nextAction = AUTHOR_ACTION;
      stateChanged = true;
    }
    if (stateChanged) {
      await stateClient.writePrState(pull.number, prState);
    }
    console.log(`Skipping PR ${pull.number} - draft`);
    return;
  }
  const hasAssignedReviewer =
    Object.keys(prState.reviewersAssignedForLabels || {}).length > 0 ||
    (pull.requested_reviewers || []).some(
      (r: any) => Boolean(r?.login) && !github.isBotUser(r)
    );
  if (
    (hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL) && !hasAssignedReviewer) ||
    (prState.needsCommitter && !prState.committerAssigned && prState.queuedAt > 0)
  ) {
    console.log(`Skipping PR ${pull.number} - in pending-review-queue`);
    return;
  }

  const sixtyDaysAgo = new Date(nowMs - 60 * ONE_DAY_MS);
  const initialReviewDate = prState.reviewersAssignedAt
    ? new Date(prState.reviewersAssignedAt)
    : new Date(pull.created_at);
  if (
    hasLabel(pull, REASSIGNED_REVIEWERS_LABEL) &&
    hasLabel(pull, NEXT_ACTION_REVIEWERS_LABEL) &&
    initialReviewDate.getTime() < sixtyDaysAgo.getTime()
  ) {
    console.log(
      `PR ${pull.number} has reassigned-reviewers and Next Action: Reviewers labels and review started >60 days ago - adding awaiting triage label`
    );
    await addLabels(pull.number, [AWAITING_TRIAGE_LABEL]);
    return;
  }

  if (
    hasLabel(pull, SLOW_REVIEW_LABEL) &&
    hasLabel(pull, NEXT_ACTION_REVIEWERS_LABEL)
  ) {
    const lastModified = new Date(pull.updated_at);
    const twoWeekDaysAgo = getTwoWeekdaysAgo(nowMs);
    console.log(
      `PR ${pull.number} has the slow review label. Last modified ${lastModified}`
    );
    if (lastModified.getTime() < twoWeekDaysAgo.getTime()) {
      console.log(
        `PR ${pull.number} still awaiting action - assigning new reviewers`
      );
      const reassigned = await assignToNewReviewers(
        pull,
        reviewerConfig,
        stateClient,
        reviewerAssignments,
        deps
      );
      if (reassigned) {
        await removeLabel(pull.number, SLOW_REVIEW_LABEL);
        await addLabels(pull.number, [REASSIGNED_REVIEWERS_LABEL]);
      }
    }

    return;
  }

  if (await checkIsSlowReview(pull)) {
    let reviewersToPing = Object.values(
      prState.reviewersAssignedForLabels || {}
    );
    if (pull.requested_reviewers) {
      reviewersToPing = reviewersToPing.concat(
        pull.requested_reviewers
          .filter((r: any) => r?.login && !github.isBotUser(r))
          .map((r: any) => r.login)
      );
    }
    reviewersToPing = [...new Set(reviewersToPing as string[])];

    if (reviewersToPing.length > 0) {
      console.log(
        `Flagging pr ${pull.number} as slow. Tagging reviewers ${reviewersToPing}`
      );
      await addPrComment(
        pull.number,
        commentStrings.slowReview(reviewersToPing)
      );
      await addLabels(pull.number, [SLOW_REVIEW_LABEL]);
    }
  }
}

async function processOldPrs() {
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

  const reviewerAssignments = await stateClient.getReviewerAssignmentsState();
  for (const pull of openPulls) {
    if (typeof stateClient.syncReviewerAssignmentsFromDisk === "function") {
      stateClient.syncReviewerAssignmentsFromDisk(reviewerAssignments);
    }
    await processPull(
      pull,
      reviewerConfig,
      stateClient,
      reviewerAssignments
    );
  }

  await stateClient.deleteStalePrStates(openPulls, 100);
}

if (require.main === module) {
  processOldPrs();
}

export {};
