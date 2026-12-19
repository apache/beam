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

const github = require("@actions/github");
const commentStrings = require("./shared/commentStrings");
const { processCommand } = require("./shared/userCommand");
const {
  addPrComment,
  checkIfCommitter,
  getActiveApprovedReviewers,
  getGitHubClient,
  hasLabel,
  isBotLogin,
  isBotUser,
  nextActionAuthor,
  nextActionReviewers,
  removeLabelSafe,
  getPullAuthorFromPayload,
  getPullNumberFromPayload,
  getPrActionFromPayload,
  getRequestedReviewerFromPayload,
} = require("./shared/githubUtils");
const { processPull } = require("./processNewPrs");
const { PersistentState } = require("./shared/persistentState");
const { ReviewerConfig } = require("./shared/reviewerConfig");
const {
  BOT_NAME,
  NO_MATCHING_LABEL,
  PATH_TO_CONFIG_FILE,
  PENDING_REVIEW_QUEUE_LABEL,
  READY_FOR_HUMAN_LABEL,
  REVIEWED_BY_GEMINI_LABEL,
  REPO_OWNER,
  REPO,
  SLOW_REVIEW_LABEL,
  REVIEWERS_ACTION,
  AUTHOR_ACTION,
} = require("./shared/constants");

// Removes the slow label if the pr has been reviewed and returns an updated payload.
async function removeSlowReviewLabel(payload: any) {
  let labels = payload.issue?.labels || payload.pull_request?.labels;
  if (labels.some((label) => label.name.toLowerCase() == SLOW_REVIEW_LABEL)) {
    const pullNumber = payload.issue?.number || payload.pull_request?.number;
    labels = (
      await getGitHubClient().rest.issues.removeLabel({
        owner: REPO_OWNER,
        repo: REPO,
        issue_number: pullNumber,
        name: "slow-review",
      })
    ).data;
    if (payload.issues) {
      payload.issues.labels = labels;
    }
    if (payload.pull_request) {
      payload.pull_request.labels = labels;
    }
  }
}

async function areReviewersAssigned(
  pull: any,
  stateClient: typeof PersistentState
): Promise<boolean> {
  const prState = await stateClient.getPrState(pull.number);
  if (Object.values(prState.reviewersAssignedForLabels).length > 0) {
    return true;
  }
  if (
    pull.requested_reviewers &&
    pull.requested_reviewers.some((r: any) => Boolean(r?.login) && !isBotUser(r))
  ) {
    return true;
  }
  return false;
}

async function processPrComment(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  reviewerConfig: typeof ReviewerConfig
) {
  const commentContents = payload.comment.body;
  const commentAuthor = payload.sender.login;
  if (
    commentAuthor === BOT_NAME ||
    isBotUser(payload.sender) ||
    isBotLogin(commentAuthor)
  ) {
    console.log(`Ignoring comment from bot user ${commentAuthor}`);
    return;
  }
  const pullAuthor = getPullAuthorFromPayload(payload);
  console.log(commentContents);
  const requestedReviewers = (pull?.requested_reviewers || [])
    .filter((r: any) => r?.login && !isBotUser(r))
    .map((r: any) => r.login);
  const processedCommand = await processCommand(
    payload,
    commentAuthor,
    commentContents,
    stateClient,
    reviewerConfig,
    { requestedReviewers }
  );

  // Check to see if notifications have been stopped before processing further.
  // Notifications can be stopped by an "R: reviewer" comment,
  // and then restarted by adding "assign set of reviewers" comment.
  if (
    (await stateClient.getPrState(getPullNumberFromPayload(payload)))
      .stopReviewerNotifications
  ) {
    console.log("Notifications have been paused for this pull - skipping");
    return;
  }

  // If there's been a comment by a non-author user, we can remove the slow review label
  if (commentAuthor !== pullAuthor) {
    await removeSlowReviewLabel(payload);
  }
  if (processedCommand) {
    // If we've processed a command, don't worry about trying to change the attention set.
    // This is not a meaningful push or comment from the author.
    console.log("Processed command");
    return;
  }

  // If comment was from the author, we should shift attention back to the reviewers.
  console.log(
    "No command to be processed, checking if we should shift attention to reviewers"
  );
  if (pullAuthor === commentAuthor) {
    await setNextActionReviewers(payload, pull, stateClient);
  } else {
    console.log(
      `Comment was from ${commentAuthor}, not author: ${pullAuthor}. No action to take.`
    );
  }
}

/*
 * On pr push, ready_for_review, or author comment, we should put the attention set back on the reviewers
 */
async function setNextActionReviewers(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState
) {
  if (pull.draft) {
    console.log("PR is a draft, not shifting attention to reviewers");
    return;
  }
  if (!(await areReviewersAssigned(pull, stateClient))) {
    console.log("No reviewers assigned, dont need to manipulate attention set");
    return;
  }
  const existingLabels =
    pull.labels || payload.issue?.labels || payload.pull_request?.labels;
  await nextActionReviewers(pull.number, existingLabels);
  let prState = await stateClient.getPrState(pull.number);
  prState.nextAction = REVIEWERS_ACTION;
  await stateClient.writePrState(pull.number, prState);
}

/*
 * Clears pending-review-queue label and queue metadata when a PR is manually
 * assigned a reviewer or converted back to draft so it does not keep stale
 * queue exemptions.
 */
export async function clearPendingQueueState(
  pull: any,
  stateClient: typeof PersistentState,
  removeLabelFn: (
    pullNumber: number,
    labelName: string
  ) => Promise<void> = removeLabelSafe
) {
  if (hasLabel(pull, PENDING_REVIEW_QUEUE_LABEL)) {
    await removeLabelFn(pull.number, PENDING_REVIEW_QUEUE_LABEL);
    pull.labels = (pull.labels || []).filter(
      (l: any) =>
        (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
        PENDING_REVIEW_QUEUE_LABEL.toLowerCase()
    );
  }
  const prState = await stateClient.getPrState(pull.number);
  if (
    prState.queuedAt ||
    prState.commentedAboutQueue ||
    prState.bypassGatesForQueue
  ) {
    prState.queuedAt = 0;
    prState.commentedAboutQueue = false;
    prState.bypassGatesForQueue = false;
    await stateClient.writePrState(pull.number, prState);
  }
}

export interface ReadyForReviewDeps {
  githubClient?: any;
  processPullFn?: typeof processPull;
  setNextActionReviewersFn?: typeof setNextActionReviewers;
}

export async function handleReadyForReview(
  payload: any,
  pull: any,
  reviewerConfig: typeof ReviewerConfig,
  stateClient: typeof PersistentState,
  deps: ReadyForReviewDeps = {}
) {
  const shiftToReviewers =
    deps.setNextActionReviewersFn ?? setNextActionReviewers;
  const runProcessPull = deps.processPullFn ?? processPull;
  if (await areReviewersAssigned(pull, stateClient)) {
    await shiftToReviewers(payload, pull, stateClient);
    return;
  }

  const client = deps.githubClient || getGitHubClient();
  let queuedSearch: any;
  try {
    queuedSearch = (
      await client.rest.search.issuesAndPullRequests({
        q: `repo:${REPO_OWNER}/${REPO} is:pr is:open is:unmerged -is:draft label:"${PENDING_REVIEW_QUEUE_LABEL}"`,
        per_page: 1,
      })
    ).data;
  } catch (err) {
    console.log(
      `PR ${pull.number}: unable to check '${PENDING_REVIEW_QUEUE_LABEL}' via Search API (${err}); deferring assignment to prioritized sweep`
    );
    return;
  }
  if (
    (queuedSearch?.total_count || 0) > 0 ||
    (queuedSearch?.items || []).length > 0
  ) {
    console.log(
      `PR ${pull.number}: PRs are waiting in '${PENDING_REVIEW_QUEUE_LABEL}'; deferring assignment to prioritized sweep`
    );
    return;
  }

  await runProcessPull(pull, reviewerConfig, stateClient);
}

export interface ReviewRequestedDeps {
  clearPendingQueueStateFn?: typeof clearPendingQueueState;
  setNextActionReviewersFn?: typeof setNextActionReviewers;
  isCommitterFn?: (username: string) => Promise<boolean>;
  approvedByFn?: (pull: any) => Promise<string[]>;
  nowMs?: number;
}

export async function handleReviewRequested(
  payload: any,
  pull: any,
  requestedReviewer: any,
  reviewerConfig: typeof ReviewerConfig,
  stateClient: typeof PersistentState,
  deps: ReviewRequestedDeps = {}
) {
  const clearQueue = deps.clearPendingQueueStateFn ?? clearPendingQueueState;
  const shiftToReviewers =
    deps.setNextActionReviewersFn ?? setNextActionReviewers;
  const isCommitter = deps.isCommitterFn ?? checkIfCommitter;
  if (requestedReviewer?.login && isBotUser(requestedReviewer)) {
    console.log(`Ignoring bot reviewer request for ${requestedReviewer.login}`);
    return;
  }
  if (!requestedReviewer?.login) {
    console.log(
      `Ignoring review_requested event on PR ${pull.number} with no resolved human reviewer`
    );
    return;
  }
  await recordManualReviewRequest(
    pull,
    requestedReviewer,
    reviewerConfig,
    stateClient,
    deps.nowMs
  );
  const prState = await stateClient.getPrState(pull.number);
  if (prState.needsCommitter && !prState.committerAssigned) {
    const candidateLogins = [
      requestedReviewer.login,
      ...((pull.requested_reviewers || [])
        .filter((r: any) => Boolean(r?.login) && !isBotUser(r))
        .map((r: any) => r.login) as string[]),
    ];
    let hasCommitter = false;
    for (const login of candidateLogins) {
      if (await isCommitter(login)) {
        hasCommitter = true;
        break;
      }
    }
    if (hasCommitter) {
      let approvers: string[] = [];
      try {
        approvers = deps.approvedByFn
          ? await deps.approvedByFn(pull)
          : await getActiveApprovedReviewers(pull.number);
      } catch (err) {
        console.log(
          `Unable to list existing approvals for PR ${pull.number} (best effort): ${err}`
        );
      }
      if (
        (await isCommitter(requestedReviewer.login)) &&
        !prState.getLabelForReviewer(requestedReviewer.login)
      ) {
        const orderedCandidates: { label: string; reviewers: string[] }[] =
          typeof reviewerConfig.getOrderedReviewersForLabels === "function"
            ? reviewerConfig.getOrderedReviewersForLabels(pull.labels, [
                pull.user.login,
              ])
            : Object.entries(
                reviewerConfig.getReviewersForLabels(pull.labels, [
                  pull.user.login,
                ])
              ).map(([label, reviewers]) => ({
                label,
                reviewers: reviewers as string[],
              }));
        const candidateLabels = orderedCandidates.map((c) => c.label);
        const preferredLabel = candidateLabels[0] || NO_MATCHING_LABEL;
        const storageLabel = prState.getCommitterStorageLabel(
          preferredLabel,
          candidateLabels,
          approvers,
          NO_MATCHING_LABEL
        );
        prState.removeApprovedReviewers(approvers);
        prState.reviewersAssignedForLabels[storageLabel] =
          requestedReviewer.login;
      } else {
        prState.removeApprovedReviewers(approvers);
      }
      prState.committerAssigned = true;
      prState.needsCommitter = false;
      await stateClient.writePrState(pull.number, prState);
      await clearQueue(pull, stateClient);
    }
  } else {
    await clearQueue(pull, stateClient);
  }
  await shiftToReviewers(payload, pull, stateClient);
}

export async function recordManualReviewRequest(
  pull: any,
  requestedReviewer: any,
  reviewerConfig: typeof ReviewerConfig,
  stateClient: typeof PersistentState,
  nowMs: number = Date.now()
) {
  if (!requestedReviewer?.login) {
    return;
  }
  let prState = await stateClient.getPrState(pull.number);
  const reviewersForLabels = reviewerConfig.getReviewersForLabels(pull.labels, [
    pull.user.login,
  ]);
  const label = Object.keys(reviewersForLabels)[0] || NO_MATCHING_LABEL;
  let stateChanged = false;
  if (
    !prState.getLabelForReviewer(requestedReviewer.login) &&
    !prState.reviewersAssignedForLabels[label]
  ) {
    prState.reviewersAssignedForLabels[label] = requestedReviewer.login;
    stateChanged = true;
  }
  if (!prState.reviewersAssignedAt) {
    prState.reviewersAssignedAt = nowMs;
    stateChanged = true;
  }
  if (stateChanged) {
    await stateClient.writePrState(pull.number, prState);
  }
}

/*
 * Clears any stale `reviewed-by-gemini` label left over from a draft review
 * when `ready-for-human` is absent so Gate 2 holds silently behind its 2-hour
 * grace timer while automatic Gemini review runs.
 */
export async function clearStaleReviewedByGeminiLabel(
  pull: any,
  removeLabelFn?: (pullNumber: number, labelName: string) => Promise<void>
): Promise<boolean> {
  if (
    !pull ||
    pull.draft ||
    pull.state?.toLowerCase() !== "open" ||
    hasLabel(pull, READY_FOR_HUMAN_LABEL) ||
    !hasLabel(pull, REVIEWED_BY_GEMINI_LABEL)
  ) {
    return false;
  }
  const removeLabel =
    removeLabelFn ??
    (async (pullNumber: number, labelName: string) => {
      await getGitHubClient().rest.issues.removeLabel({
        owner: REPO_OWNER,
        repo: REPO,
        issue_number: pullNumber,
        name: labelName,
      });
    });
  let removed = false;
  try {
    await removeLabel(pull.number, REVIEWED_BY_GEMINI_LABEL);
    removed = true;
  } catch (err: any) {
    if (err?.status === 404) {
      removed = true;
    } else {
      console.log(
        `Unable to remove stale '${REVIEWED_BY_GEMINI_LABEL}' label on PR ${pull.number} (best effort): ${err}`
      );
    }
  }
  if (removed) {
    pull.labels = (pull.labels || []).filter(
      (l: any) =>
        (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
        REVIEWED_BY_GEMINI_LABEL.toLowerCase()
    );
  }
  return removed;
}

/*
 * When a PR is marked as draft, set the next action state to Author
 */
async function setNextActionAuthor(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState
) {
  const existingLabels =
    pull.labels || payload.issue?.labels || payload.pull_request?.labels;
  await nextActionAuthor(pull.number, existingLabels);
  let prState = await stateClient.getPrState(pull.number);
  prState.nextAction = AUTHOR_ACTION;
  prState.firstAwaitingAutomatedReviewAt = 0;
  prState.lastAutomatedReviewFallbackCommentAt = 0;
  await stateClient.writePrState(pull.number, prState);
}

async function processPrUpdate() {
  const reviewerConfig = new ReviewerConfig(PATH_TO_CONFIG_FILE);
  const context = github.context;
  console.log("Event context:");
  console.log(context);
  const payload = context.payload;

  const pullNumber = getPullNumberFromPayload(payload);
  if (
    !pullNumber ||
    (context.eventName === "issue_comment" && !payload.issue?.pull_request)
  ) {
    console.log("Issue, not pull request - returning");
    return;
  }

  const stateClient = new PersistentState();

  switch (github.context.eventName) {
    case "issue_comment": {
      console.log("Processing comment event");
      if (payload.action !== "created") {
        console.log("Comment wasnt just created, skipping");
        return;
      }
      if (payload.issue?.state && payload.issue.state !== "open") {
        console.log(
          `Ignoring comment on ${payload.issue.state} PR ${pullNumber}`
        );
        return;
      }
      const commentAuthor = payload.sender?.login;
      if (
        commentAuthor === BOT_NAME ||
        isBotUser(payload.sender) ||
        isBotLogin(commentAuthor)
      ) {
        console.log(`Ignoring comment from bot user ${commentAuthor}`);
        return;
      }
      const pull = (
        await getGitHubClient().rest.pulls.get({
          owner: REPO_OWNER,
          repo: REPO,
          pull_number: pullNumber,
        })
      ).data;
      await processPrComment(payload, pull, stateClient, reviewerConfig);
      break;
    }
    case "pull_request_target":
    case "workflow_run":
    case "workflow_dispatch": {
      if (
        (await stateClient.getPrState(pullNumber)).stopReviewerNotifications
      ) {
        console.log("Notifications have been paused for this pull - skipping");
        return;
      }
      const pull = (
        await getGitHubClient().rest.pulls.get({
          owner: REPO_OWNER,
          repo: REPO,
          pull_number: pullNumber,
        })
      ).data;
      const action = getPrActionFromPayload(payload);
      if (action === "synchronize") {
        console.log("Processing synchronize action");
        await setNextActionReviewers(payload, pull, stateClient);
      } else if (action === "review_requested") {
        console.log("Processing review_requested action");
        const requestedReviewer = getRequestedReviewerFromPayload(payload);
        await handleReviewRequested(
          payload,
          pull,
          requestedReviewer,
          reviewerConfig,
          stateClient
        );
      } else if (action === "converted_to_draft") {
        console.log("Processing converted_to_draft action");
        await clearPendingQueueState(pull, stateClient);
        await setNextActionAuthor(payload, pull, stateClient);
      } else if (action === "ready_for_review") {
        console.log("Processing ready_for_review action");
        await clearStaleReviewedByGeminiLabel(pull);
        // If reviewers are already assigned, shift attention back to them.
        // Otherwise, try to assign initial reviewers immediately unless PRs are
        // waiting in pending-review-queue (in which case defer to the prioritized sweep).
        await handleReadyForReview(payload, pull, reviewerConfig, stateClient);
      }
      // TODO(damccorm) - it would be good to eventually handle the following events here, even though they're not part of the normal workflow
      // review requested, assigned, label added, label removed
      break;
    }
    default:
      console.log("Not a PR comment or push, doing nothing");
  }
}

if (require.main === module) {
  processPrUpdate();
}

export {};
