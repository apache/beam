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
  getGitHubClient,
  getLatestLabelAppliedAtMs,
  hasLabel,
  isBotLogin,
  isBotUser,
  nextActionAuthor,
  nextActionReviewers,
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
  REPO_OWNER,
  REPO,
  SLOW_REVIEW_LABEL,
  REVIEWERS_ACTION,
  AUTHOR_ACTION,
  NEXT_ACTION_AUTHOR_LABEL,
  READY_FOR_HUMAN_LABEL,
  REVIEWED_BY_GEMINI_LABEL,
} = require("./shared/constants");

const GEMINI_REVIEW_ONLY_COMMENT_REGEX = /^\s*\/gemini\s+review\s*$/i;

export interface ProcessPrUpdateDeps {
  nextActionReviewersFn?: (
    pullNumber: number,
    existingLabels: any[]
  ) => Promise<void>;
  nextActionAuthorFn?: (
    pullNumber: number,
    existingLabels: any[]
  ) => Promise<void>;
  getLatestLabelAppliedAtMsFn?: (
    pullNumber: number,
    labelName: string
  ) => Promise<number | null>;
  removeSlowReviewLabelFn?: (payload: any) => Promise<void>;
  processCommandFn?: (
    payload: any,
    commentAuthor: string,
    commentContents: string,
    stateClient: any,
    reviewerConfig: any,
    deps?: any
  ) => Promise<boolean>;
  processPullFn?: (
    pull: any,
    reviewerConfig: any,
    stateClient: any,
    deps?: any
  ) => Promise<void>;
}

export function isGeminiReviewOnlyComment(commentContents?: string): boolean {
  return GEMINI_REVIEW_ONLY_COMMENT_REGEX.test(commentContents || "");
}

export function hasBlockingAutomatedReview(pull: any): boolean {
  return (
    hasLabel(pull, REVIEWED_BY_GEMINI_LABEL) &&
    !hasLabel(pull, READY_FOR_HUMAN_LABEL)
  );
}

export function getTriggerTimestampMs(payload: any): number | null {
  const raw = payload?.workflow_run?.created_at || payload?.comment?.created_at;
  if (typeof raw !== "string" || !raw.trim()) {
    return null;
  }
  const parsed = Date.parse(raw);
  return Number.isNaN(parsed) ? null : parsed;
}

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
    pull.requested_reviewers.some(
      (r: any) => Boolean(r?.login) && !isBotUser(r)
    )
  ) {
    return true;
  }
  return false;
}

export async function processPrComment(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  reviewerConfig: typeof ReviewerConfig,
  deps: ProcessPrUpdateDeps = {}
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
  const runCommand = deps.processCommandFn ?? processCommand;
  const processedCommand = await runCommand(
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
    const clearSlowReview =
      deps.removeSlowReviewLabelFn ?? removeSlowReviewLabel;
    await clearSlowReview(payload);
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
    if (isGeminiReviewOnlyComment(commentContents)) {
      console.log(
        "Author comment only triggers /gemini review - not shifting attention to reviewers"
      );
      return;
    }
    await setNextActionReviewers(payload, pull, stateClient, deps);
  } else {
    console.log(
      `Comment was from ${commentAuthor}, not author: ${pullAuthor}. No action to take.`
    );
  }
}

/*
 * On pr push, ready_for_review, or author comment, we should put the attention set back on the reviewers
 */
export async function setNextActionReviewers(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  deps: ProcessPrUpdateDeps = {}
) {
  if (pull.draft) {
    console.log("PR is a draft, not shifting attention to reviewers");
    return;
  }
  if (!(await areReviewersAssigned(pull, stateClient))) {
    console.log("No reviewers assigned, dont need to manipulate attention set");
    return;
  }
  if (hasBlockingAutomatedReview(pull)) {
    console.log(
      `PR ${pull.number} has unresolved automated review findings (${REVIEWED_BY_GEMINI_LABEL} without ${READY_FOR_HUMAN_LABEL}), not shifting attention to reviewers`
    );
    return;
  }
  if (hasLabel(pull, NEXT_ACTION_AUTHOR_LABEL)) {
    const triggerTimeMs = getTriggerTimestampMs(payload);
    if (triggerTimeMs !== null) {
      const getLatestAppliedAt =
        deps.getLatestLabelAppliedAtMsFn ?? getLatestLabelAppliedAtMs;
      const latestNextActionAuthorAtMs = await getLatestAppliedAt(
        pull.number,
        NEXT_ACTION_AUTHOR_LABEL
      );
      if (
        latestNextActionAuthorAtMs !== null &&
        latestNextActionAuthorAtMs > triggerTimeMs
      ) {
        console.log(
          `PR ${pull.number}: ignoring stale event (${new Date(
            triggerTimeMs
          ).toISOString()}) superseded by '${NEXT_ACTION_AUTHOR_LABEL}' applied at ${new Date(
            latestNextActionAuthorAtMs
          ).toISOString()}`
        );
        return;
      }
    }
  }
  const existingLabels =
    pull.labels || payload.issue?.labels || payload.pull_request?.labels;
  const setReviewersLabel = deps.nextActionReviewersFn ?? nextActionReviewers;
  await setReviewersLabel(pull.number, existingLabels);
  let prState = await stateClient.getPrState(pull.number);
  prState.nextAction = REVIEWERS_ACTION;
  await stateClient.writePrState(pull.number, prState);
}

/*
 * When a PR is marked as draft, set the next action state to Author
 */
export async function setNextActionAuthor(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  deps: ProcessPrUpdateDeps = {}
) {
  const existingLabels =
    pull.labels || payload.issue?.labels || payload.pull_request?.labels;
  const setAuthorLabel = deps.nextActionAuthorFn ?? nextActionAuthor;
  await setAuthorLabel(pull.number, existingLabels);
  let prState = await stateClient.getPrState(pull.number);
  prState.nextAction = AUTHOR_ACTION;
  prState.firstAwaitingAutomatedReviewAt = 0;
  prState.lastAutomatedReviewFallbackCommentAt = 0;
  await stateClient.writePrState(pull.number, prState);
}

export async function processPrAction(
  action: string | undefined,
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  reviewerConfig: typeof ReviewerConfig,
  deps: ProcessPrUpdateDeps = {}
) {
  if (action === "synchronize") {
    console.log("Processing synchronize action");
    await setNextActionReviewers(payload, pull, stateClient, deps);
  } else if (action === "review_requested") {
    console.log("Processing review_requested action");
    const requestedReviewer = getRequestedReviewerFromPayload(payload);
    if (requestedReviewer?.login && isBotUser(requestedReviewer)) {
      console.log(
        `Ignoring bot reviewer request for ${requestedReviewer.login}`
      );
    } else {
      if (requestedReviewer?.login) {
        let prState = await stateClient.getPrState(pull.number);
        if (Object.keys(prState.reviewersAssignedForLabels).length === 0) {
          const reviewersForLabels = reviewerConfig.getReviewersForLabels(
            pull.labels,
            [pull.user.login]
          );
          const label = Object.keys(reviewersForLabels)[0] || NO_MATCHING_LABEL;
          prState.reviewersAssignedForLabels[label] = requestedReviewer.login;
          await stateClient.writePrState(pull.number, prState);
        }
      }
      await setNextActionReviewers(payload, pull, stateClient, deps);
    }
  } else if (action === "converted_to_draft") {
    console.log("Processing converted_to_draft action");
    if (!pull.draft) {
      console.log(
        `PR ${pull.number} is no longer a draft, ignoring stale converted_to_draft event`
      );
      return;
    }
    await setNextActionAuthor(payload, pull, stateClient, deps);
  } else if (action === "ready_for_review") {
    console.log("Processing ready_for_review action");
    // If reviewers are already assigned, shift attention back to them.
    // Otherwise, try to assign initial reviewers immediately (e.g. when a draft
    // PR with passing checks is marked ready for review) instead of waiting for cron,
    // resetting the Gate 2 grace timer so automatic Gemini review has 2 hours to run.
    if (await areReviewersAssigned(pull, stateClient)) {
      await setNextActionReviewers(payload, pull, stateClient, deps);
    } else {
      const runProcessPull = deps.processPullFn ?? processPull;
      await runProcessPull(pull, reviewerConfig, stateClient, {
        resetAutomatedReviewGraceTimer: true,
      });
    }
  }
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
      await processPrAction(action, payload, pull, stateClient, reviewerConfig);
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
