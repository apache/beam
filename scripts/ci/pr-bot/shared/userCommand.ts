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

const github = require("./githubUtils");
const commentStrings = require("./commentStrings");
const { BOT_NAME, MANUAL_REVIEW_COMMAND } = require("./constants");
const { StateClient } = require("./persistentState");
const { ReviewerConfig } = require("./reviewerConfig");

// Matches a manual reviewer request command such as `r: @alice` or `(r: @alice)`
// (expects lowercased input): requires start-of-string, whitespace, or an opening
// bracket/paren before `r:`, optional horizontal spaces/tabs, and `@` followed by
// an alphanumeric GitHub username prefix (avoiding false positives like `error: @foo`).
const MANUAL_REVIEW_REQUEST_REGEX = /(?:^|[\s([{])r:[ \t]*@[a-z0-9]/;

// Strips Markdown blockquotes (`> ...`) and fenced code blocks (``` or ~~~)
// line-by-line so quoted replies or code snippets mentioning bot commands
// (e.g., `R: @username`) are not treated as live commands.
function stripQuotedAndFencedLines(text: string): string {
  const keptLines: string[] = [];
  let activeFenceChar = "";
  let activeFenceLen = 0;

  for (const line of (text || "").split(/\r?\n/)) {
    const trimmed = line.trimStart();
    if (!activeFenceChar) {
      if (trimmed.startsWith(">")) {
        continue;
      }
      const fenceMatch = trimmed.match(/^(`{3,}|~{3,})(.*)$/);
      if (fenceMatch) {
        const fence = fenceMatch[1];
        const infoString = fenceMatch[2];
        // CommonMark: backtick fence info strings cannot contain backticks
        // (so inline literals like ```foo``` do not open a fenced block).
        if (fence[0] !== "`" || !infoString.includes("`")) {
          activeFenceChar = fence[0];
          activeFenceLen = fence.length;
          continue;
        }
      }
      keptLines.push(line);
    } else {
      const closingFence = trimmed.match(/^(`{3,}|~{3,})\s*$/);
      if (
        closingFence &&
        closingFence[1][0] === activeFenceChar &&
        closingFence[1].length >= activeFenceLen
      ) {
        activeFenceChar = "";
        activeFenceLen = 0;
      }
    }
  }
  return keptLines.join("\n");
}

export interface UserCommandDeps {
  isAuthorizedActorFn?: (username: string) => Promise<boolean>;
  addPrCommentFn?: (pullNumber: number, body: string) => Promise<void>;
  requestPrReviewersFn?: (
    pullNumber: number,
    reviewers: string[]
  ) => Promise<void>;
  nextActionReviewersFn?: (
    pullNumber: number,
    existingLabels: any[]
  ) => Promise<void>;
  nextActionAuthorFn?: (
    pullNumber: number,
    existingLabels: any[]
  ) => Promise<void>;
  requestedReviewers?: string[];
}

// Reads the comment and processes the command if one is contained in it.
// Returns true if it runs a command, false otherwise.
export async function processCommand(
  payload: any,
  commentAuthor: string,
  commentText: string,
  stateClient: typeof StateClient,
  reviewerConfig: typeof ReviewerConfig,
  deps: UserCommandDeps = {}
) {
  // Don't process any commands from our bot or other automated bot accounts.
  if (
    commentAuthor === BOT_NAME ||
    github.isBotUser(payload?.sender) ||
    github.isBotLogin(commentAuthor)
  ) {
    return false;
  }
  console.log(commentAuthor);

  const isAuthorizedActor =
    deps.isAuthorizedActorFn ??
    ((username: string) =>
      github.isCommitterOrTrustedContributor(username, reviewerConfig));
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;

  const pullNumber = payload.issue?.number || payload.pull_request?.number;
  commentText = stripQuotedAndFencedLines(commentText).toLowerCase();

  let prState = await stateClient.getPrState(pullNumber);
  const assignedByLower = new Map<string, string>();
  for (const reviewer of [
    ...(Object.values(prState.reviewersAssignedForLabels || {}) as string[]),
    ...(deps.requestedReviewers || []),
  ]) {
    if (reviewer && !assignedByLower.has(reviewer.toLowerCase())) {
      assignedByLower.set(reviewer.toLowerCase(), reviewer);
    }
  }
  const assignedReviewers = Array.from(assignedByLower.values());
  if (prState.stopReviewerNotifications) {
    // Notifications stopped, only allow "assign set of reviewers"
    if (commentText.indexOf("assign set of reviewers") > -1) {
      if (!(await isAuthorizedActor(commentAuthor))) {
        await addPrComment(
          pullNumber,
          commentStrings.externalCommandNotAllowed(
            "assign set of reviewers",
            assignedReviewers,
            true
          )
        );
        return false;
      }
      await assignReviewerSet(
        payload,
        pullNumber,
        stateClient,
        reviewerConfig,
        deps
      );
    } else {
      return false;
    }
  } else {
    if (MANUAL_REVIEW_REQUEST_REGEX.test(commentText)) {
      if (!(await isAuthorizedActor(commentAuthor))) {
        await addPrComment(
          pullNumber,
          commentStrings.externalCommandNotAllowed(
            MANUAL_REVIEW_COMMAND,
            assignedReviewers,
            false
          )
        );
        return false;
      }
      await manuallyAssignedToReviewer(pullNumber, stateClient, deps);
    } else if (commentText.indexOf("assign to next reviewer") > -1) {
      await assignToNextReviewer(
        payload,
        commentAuthor,
        pullNumber,
        stateClient,
        reviewerConfig,
        deps
      );
    } else if (commentText.indexOf("stop reviewer notifications") > -1) {
      if (!(await isAuthorizedActor(commentAuthor))) {
        await addPrComment(
          pullNumber,
          commentStrings.externalCommandNotAllowed(
            "stop reviewer notifications",
            assignedReviewers,
            false
          )
        );
        return false;
      }
      await stopReviewerNotifications(
        pullNumber,
        stateClient,
        "requested by reviewer",
        deps
      );
    } else if (commentText.indexOf("remind me after tests pass") > -1) {
      await remindAfterTestsPass(pullNumber, commentAuthor, stateClient, deps);
    } else if (commentText.indexOf("waiting on author") > -1) {
      await waitOnAuthor(payload, pullNumber, stateClient, deps);
    } else if (commentText.indexOf("assign set of reviewers") > -1) {
      if (!(await isAuthorizedActor(commentAuthor))) {
        await addPrComment(
          pullNumber,
          commentStrings.externalCommandNotAllowed(
            "assign set of reviewers",
            assignedReviewers,
            false
          )
        );
        return false;
      }
      await assignReviewerSet(
        payload,
        pullNumber,
        stateClient,
        reviewerConfig,
        deps
      );
    } else {
      return false;
    }
  }
  return true;
}

async function assignToNextReviewer(
  payload: any,
  commentAuthor: string,
  pullNumber: number,
  stateClient: typeof StateClient,
  reviewerConfig: typeof ReviewerConfig,
  deps: UserCommandDeps = {}
) {
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const requestPrReviewers =
    deps.requestPrReviewersFn ?? github.requestPrReviewers;
  const nextActionReviewers =
    deps.nextActionReviewersFn ?? github.nextActionReviewers;
  let prState = await stateClient.getPrState(pullNumber);
  let labelOfReviewer = prState.getLabelForReviewer(payload.sender.login);
  if (labelOfReviewer) {
    let reviewersState = await stateClient.getReviewersForLabelState(
      labelOfReviewer
    );
    const pullAuthor = github.getPullAuthorFromPayload(payload);
    const exclusionList = [commentAuthor, pullAuthor];
    let availableReviewers = reviewerConfig.getReviewersForLabel(
      labelOfReviewer,
      exclusionList
    );
    const fallbackReviewers =
      reviewerConfig.getFallbackReviewers(exclusionList);
    let chosenReviewer = reviewersState.assignNextReviewer(availableReviewers);
    let backupReviewer = reviewersState.getBackupReviewer(
      availableReviewers,
      chosenReviewer,
      fallbackReviewers
    );
    prState.reviewersAssignedForLabels[labelOfReviewer] = chosenReviewer;
    const backupReviewersForLabels: { [key: string]: string } = backupReviewer
      ? { [labelOfReviewer]: backupReviewer }
      : {};

    // Comment assigning reviewer
    console.log(`Assigning ${chosenReviewer}`);
    const existingLabels =
      payload.issue?.labels || payload.pull_request?.labels;
    await addPrComment(
      pullNumber,
      commentStrings.assignReviewer(prState.reviewersAssignedForLabels, {
        labels: existingLabels,
        backupReviewers: backupReviewersForLabels,
      })
    );
    await requestPrReviewers(pullNumber, [chosenReviewer]);

    // Set next action to reviewer
    await nextActionReviewers(pullNumber, existingLabels);
    prState.nextAction = "Reviewers";

    // Persist state
    await stateClient.writePrState(pullNumber, prState);
    await stateClient.writeReviewersForLabelState(
      labelOfReviewer,
      reviewersState
    );
  }
}

// If they've manually assigned a reviewer, just silence notifications and ignore this pr going forward.
// TODO(damccorm) - we could try to do something more intelligent here like figuring out which label that reviewer belongs to.
async function manuallyAssignedToReviewer(
  pullNumber: number,
  stateClient: typeof StateClient,
  deps: UserCommandDeps = {}
) {
  await stopReviewerNotifications(
    pullNumber,
    stateClient,
    "review requested by someone other than the bot, ceding control",
    deps
  );
}

async function stopReviewerNotifications(
  pullNumber: number,
  stateClient: typeof StateClient,
  reason: string,
  deps: UserCommandDeps = {}
) {
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  let prState = await stateClient.getPrState(pullNumber);
  prState.stopReviewerNotifications = true;
  await stateClient.writePrState(pullNumber, prState);

  // Comment acknowledging command
  await addPrComment(pullNumber, commentStrings.stopNotifications(reason));
}

async function remindAfterTestsPass(
  pullNumber: number,
  username: string,
  stateClient: typeof StateClient,
  deps: UserCommandDeps = {}
) {
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  let prState = await stateClient.getPrState(pullNumber);
  prState.remindAfterTestsPass.push(username);
  await stateClient.writePrState(pullNumber, prState);

  // Comment acknowledging command
  await addPrComment(
    pullNumber,
    commentStrings.remindReviewerAfterTestsPass(username)
  );
}

async function waitOnAuthor(
  payload: any,
  pullNumber: number,
  stateClient: typeof StateClient,
  deps: UserCommandDeps = {}
) {
  const nextActionAuthor = deps.nextActionAuthorFn ?? github.nextActionAuthor;
  const existingLabels = payload.issue?.labels || payload.pull_request?.labels;
  await nextActionAuthor(pullNumber, existingLabels);
  let prState = await stateClient.getPrState(pullNumber);
  prState.nextAction = "Author";
  await stateClient.writePrState(pullNumber, prState);
}

async function assignReviewerSet(
  payload: any,
  pullNumber: number,
  stateClient: typeof StateClient,
  reviewerConfig: typeof ReviewerConfig,
  deps: UserCommandDeps = {}
) {
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const requestPrReviewers =
    deps.requestPrReviewersFn ?? github.requestPrReviewers;
  const nextActionReviewers =
    deps.nextActionReviewersFn ?? github.nextActionReviewers;
  let prState = await stateClient.getPrState(pullNumber);
  if (prState.stopReviewerNotifications) {
    // Restore notifications, and clear any existing reviewer set to
    // allow new reviewers to be assigned.
    prState.stopReviewerNotifications = false;
    prState.reviewersAssignedForLabels = {};
  }
  if (Object.values(prState.reviewersAssignedForLabels).length > 0) {
    await addPrComment(
      pullNumber,
      commentStrings.reviewersAlreadyAssigned(
        Object.values(prState.reviewersAssignedForLabels)
      )
    );
    return;
  }

  const existingLabels = payload.issue?.labels || payload.pull_request?.labels;
  const pullAuthor = github.getPullAuthorFromPayload(payload);
  const exclusionList = [pullAuthor];
  const reviewersForLabels = reviewerConfig.getReviewersForLabels(
    existingLabels,
    exclusionList
  );
  const fallbackReviewers = reviewerConfig.getFallbackReviewers(exclusionList);
  let reviewerStateToUpdate = {};
  let backupReviewersForLabels: { [key: string]: string } = {};
  var labels = Object.keys(reviewersForLabels);
  if (!labels || labels.length == 0) {
    await addPrComment(
      pullNumber,
      commentStrings.noLegalReviewers(existingLabels)
    );
    return;
  }
  for (let i = 0; i < labels.length; i++) {
    let label = labels[i];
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
  console.log(`Assigning reviewers for pr ${pullNumber}`);
  await addPrComment(
    pullNumber,
    commentStrings.assignReviewer(prState.reviewersAssignedForLabels, {
      labels: existingLabels,
      backupReviewers: backupReviewersForLabels,
    })
  );
  await requestPrReviewers(
    pullNumber,
    Object.values(prState.reviewersAssignedForLabels)
  );

  await nextActionReviewers(pullNumber, existingLabels);
  prState.nextAction = "Reviewers";

  await stateClient.writePrState(pullNumber, prState);
  let labelsToUpdate = Object.keys(reviewerStateToUpdate);
  for (let i = 0; i < labelsToUpdate.length; i++) {
    let label = labelsToUpdate[i];
    await stateClient.writeReviewersForLabelState(
      label,
      reviewerStateToUpdate[label]
    );
  }
}
