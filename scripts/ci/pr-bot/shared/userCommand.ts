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
const {
  BOT_NAME,
  MANUAL_REVIEW_COMMAND,
  REPO_OWNER,
  REPO,
  NEXT_ACTION_REVIEWERS_LABEL,
  PENDING_REVIEW_QUEUE_LABEL,
  NO_MATCHING_LABEL,
  DEFAULT_MAX_REVIEWS_PER_WINDOW,
  DEFAULT_RATE_LIMIT_WINDOW_DAYS,
} = require("./constants");
const { StateClient } = require("./persistentState");
const { ReviewerConfig } = require("./reviewerConfig");
const { ReviewerRateLimiter } = require("./reviewerRateLimiter");

// Matches a manual reviewer request command such as `r: @alice`, `(r: @alice)`, or `**r: @alice**`
// (expects lowercased input): requires start-of-string, whitespace, `*`, or an opening
// bracket/paren before `r:`, optional horizontal spaces/tabs, and `@` followed by
// an alphanumeric GitHub username prefix (avoiding false positives like `error: @foo`).
const MANUAL_REVIEW_REQUEST_REGEX = /(?:^|[\s([{*])r:[ \t]*@[a-z0-9]/;

export interface UserCommandDeps {
  isAuthorizedActorFn?: (username: string) => Promise<boolean>;
  isCommitterFn?: (username: string) => Promise<boolean>;
  approvedByFn?: (pullNumber: number) => Promise<string[]>;
  addPrCommentFn?: (pullNumber: number, body: string) => Promise<void>;
  requestPrReviewersFn?: (
    pullNumber: number,
    reviewers: string[]
  ) => Promise<void>;
  removeRequestedReviewersFn?: (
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
  addLabelsFn?: (pullNumber: number, labels: string[]) => Promise<void>;
  removeLabelFn?: (pullNumber: number, labelName: string) => Promise<void>;
  reviewerAssignments?: any;
  requestedReviewers?: string[];
  nowMs?: number;
}

function resolveRateLimitConfig(reviewerConfig: any) {
  if (typeof reviewerConfig?.getRateLimitConfig === "function") {
    return reviewerConfig.getRateLimitConfig();
  }
  return {
    maxReviewsPerWindow: DEFAULT_MAX_REVIEWS_PER_WINDOW,
    windowDays: DEFAULT_RATE_LIMIT_WINDOW_DAYS,
    reviewerOverrides: {},
  };
}

async function loadReviewerAssignments(stateClient: any, provided?: any) {
  if (provided) {
    return provided;
  }
  if (typeof stateClient?.getReviewerAssignmentsState === "function") {
    return await stateClient.getReviewerAssignmentsState();
  }
  return new ReviewerRateLimiter({});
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
  commentText = (commentText || "").toLowerCase();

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
      await manuallyAssignedToReviewer(payload, pullNumber, stateClient, deps);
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
        payload,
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

async function getApprovedReviewers(
  pullNumber: number,
  deps: UserCommandDeps = {}
): Promise<string[]> {
  if (deps.approvedByFn) {
    return await deps.approvedByFn(pullNumber);
  }
  try {
    return await github.getActiveApprovedReviewers(pullNumber);
  } catch (err) {
    console.log(
      `Unable to list existing approvals for PR ${pullNumber} (best effort): ${err}`
    );
    return [];
  }
}

async function hasAnyEligibleCandidate(
  candidatePools: { label: string; reviewers: string[] }[],
  fallbackReviewers: string[],
  committerOnly: boolean,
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
  if (!committerOnly) {
    return allCandidates.length > 0;
  }
  for (const candidate of allCandidates) {
    if (await isCommitterFn(candidate)) {
      return true;
    }
  }
  return false;
}

async function assignToNextReviewer(
  payload: any,
  commentAuthor: string,
  pullNumber: number,
  stateClient: typeof StateClient,
  reviewerConfig: typeof ReviewerConfig,
  deps: UserCommandDeps = {}
) {
  const nowMs = deps.nowMs ?? Date.now();
  const isCommitter = deps.isCommitterFn ?? github.checkIfCommitter;
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const requestPrReviewers =
    deps.requestPrReviewersFn ?? github.requestPrReviewers;
  const removeRequestedReviewers =
    deps.removeRequestedReviewersFn ?? github.removeRequestedReviewers;
  const nextActionReviewers =
    deps.nextActionReviewersFn ?? github.nextActionReviewers;
  const addLabels = deps.addLabelsFn ?? github.addLabels;
  const removeLabel = deps.removeLabelFn ?? github.removeLabelSafe;
  let prState = await stateClient.getPrState(pullNumber);
  let labelOfReviewer = prState.getLabelForReviewer(commentAuthor);
  if (labelOfReviewer) {
    let reviewersState = await stateClient.getReviewersForLabelState(
      labelOfReviewer
    );
    const reviewerAssignments = await loadReviewerAssignments(
      stateClient,
      deps.reviewerAssignments
    );
    const rateLimitConfig = resolveRateLimitConfig(reviewerConfig);
    // Record opt-out so the reviewer is not immediately re-selected on subsequent queue drains,
    // refund their quota slot, and remove their GitHub review request.
    if (!Array.isArray(prState.optedOutReviewers)) {
      prState.optedOutReviewers = [];
    }
    if (
      !prState.optedOutReviewers.some(
        (r: string) => r.toLowerCase() === commentAuthor.toLowerCase()
      )
    ) {
      prState.optedOutReviewers.push(commentAuthor);
    }
    reviewerAssignments.removeAssignment(commentAuthor, pullNumber);
    await removeRequestedReviewers(pullNumber, [commentAuthor]);

    const pullAuthor = github.getPullAuthorFromPayload(payload);
    const remainingAssigned = Object.entries(
      prState.reviewersAssignedForLabels || {}
    )
      .filter(([label]) => label !== labelOfReviewer)
      .map(([, reviewer]) => reviewer as string);
    const otherRequestedReviewers = (deps.requestedReviewers || []).filter(
      (r: string) =>
        Boolean(r) &&
        !github.isBotLogin(r) &&
        r.toLowerCase() !== commentAuthor.toLowerCase()
    );
    const priorApprovers =
      prState.committerAssigned || prState.needsCommitter
        ? await getApprovedReviewers(pullNumber, deps)
        : [];

    // If a committer was previously recorded as assigned and neither the PR
    // author, any other remaining/requested reviewer, nor any prior approver
    // is a committer, the opting-out reviewer satisfied the committer
    // requirement and must be replaced by another committer (or marked
    // needsCommitter if queued).
    let needsCommitterReplacement = false;
    if (prState.committerAssigned) {
      const otherApprovers = priorApprovers.filter(
        (r: string) => r.toLowerCase() !== commentAuthor.toLowerCase()
      );
      const otherCandidates = [
        pullAuthor,
        ...remainingAssigned,
        ...otherRequestedReviewers,
        ...otherApprovers,
      ].filter(Boolean);
      let hasOtherCommitter = false;
      for (const candidate of otherCandidates) {
        if (await isCommitter(candidate)) {
          hasOtherCommitter = true;
          break;
        }
      }
      needsCommitterReplacement = !hasOtherCommitter;
    }

    const exclusionList = [
      commentAuthor,
      pullAuthor,
      ...prState.optedOutReviewers,
      ...remainingAssigned,
      ...otherRequestedReviewers,
      ...priorApprovers,
    ].filter(Boolean);
    const primaryReviewers = reviewerConfig.getReviewersForLabel(
      labelOfReviewer,
      exclusionList
    );
    const fallbackReviewers =
      reviewerConfig.getFallbackReviewers(exclusionList);
    const existingLabels =
      payload.issue?.labels || payload.pull_request?.labels || [];
    const occupiedLabels = new Set(
      Object.keys(prState.reviewersAssignedForLabels || {})
        .filter((l) => l.toLowerCase() !== labelOfReviewer.toLowerCase())
        .map((l) => l.toLowerCase())
    );
    const otherLabelCandidates: { label: string; reviewers: string[] }[] =
      typeof reviewerConfig.getOrderedReviewersForLabels === "function"
        ? reviewerConfig
            .getOrderedReviewersForLabels(existingLabels, exclusionList)
            .filter(
              (c: { label: string; reviewers: string[] }) =>
                c.label.toLowerCase() !== labelOfReviewer.toLowerCase() &&
                c.label !== NO_MATCHING_LABEL &&
                (needsCommitterReplacement ||
                  !occupiedLabels.has(c.label.toLowerCase()))
            )
        : [];
    const candidatePools: { label: string; reviewers: string[] }[] = [
      { label: labelOfReviewer, reviewers: primaryReviewers },
      ...otherLabelCandidates,
    ];

    let targetLabel = labelOfReviewer;
    let targetReviewersState = reviewersState;
    let targetAvailableReviewers = primaryReviewers;
    let chosenReviewer = "";

    for (const candidate of candidatePools) {
      const stateForLabel =
        candidate.label === labelOfReviewer
          ? reviewersState
          : await stateClient.getReviewersForLabelState(candidate.label);
      const picked = needsCommitterReplacement
        ? await reviewerAssignments.selectCommitterWithCapacity(
            candidate.reviewers,
            [],
            stateForLabel.dateOfLastReviewAssignment,
            rateLimitConfig,
            isCommitter,
            nowMs
          )
        : reviewerAssignments.selectReviewerWithCapacity(
            candidate.reviewers,
            stateForLabel.dateOfLastReviewAssignment,
            rateLimitConfig,
            nowMs
          );
      if (picked) {
        targetLabel = candidate.label;
        targetReviewersState = stateForLabel;
        targetAvailableReviewers = candidate.reviewers;
        chosenReviewer = picked;
        break;
      }
    }

    if (!chosenReviewer) {
      chosenReviewer = needsCommitterReplacement
        ? await reviewerAssignments.selectCommitterWithCapacity(
            [],
            fallbackReviewers,
            reviewersState.dateOfLastReviewAssignment,
            rateLimitConfig,
            isCommitter,
            nowMs
          )
        : reviewerAssignments.selectReviewerWithCapacity(
            fallbackReviewers,
            reviewersState.dateOfLastReviewAssignment,
            rateLimitConfig,
            nowMs
          );
    }

    if (!chosenReviewer) {
      delete prState.reviewersAssignedForLabels[labelOfReviewer];
      const hasRemainingHumanReviewers =
        Object.keys(prState.reviewersAssignedForLabels).length > 0 ||
        otherRequestedReviewers.length > 0;
      const anyEligible = await hasAnyEligibleCandidate(
        candidatePools,
        fallbackReviewers,
        needsCommitterReplacement,
        isCommitter
      );
      if (!anyEligible) {
        if (needsCommitterReplacement) {
          prState.committerAssigned = false;
          prState.needsCommitter = true;
        }
        if (!hasRemainingHumanReviewers) {
          if (
            github.hasLabel(
              { labels: existingLabels },
              NEXT_ACTION_REVIEWERS_LABEL
            )
          ) {
            await removeLabel(pullNumber, NEXT_ACTION_REVIEWERS_LABEL);
          }
          prState.nextAction = "";
        }
        if (
          github.hasLabel(
            { labels: existingLabels },
            PENDING_REVIEW_QUEUE_LABEL
          )
        ) {
          await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
        }
        prState.queuedAt = 0;
        prState.commentedAboutQueue = false;
        prState.bypassGatesForQueue = false;
        await addPrComment(pullNumber, commentStrings.noLegalReviewers());
        if (typeof stateClient.writeReviewerAssignmentsState === "function") {
          await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
        }
        await stateClient.writePrState(pullNumber, prState);
        return;
      }
      if (needsCommitterReplacement) {
        prState.committerAssigned = false;
        prState.needsCommitter = true;
        prState.queuedAt = prState.queuedAt || nowMs;
      }
      if (!hasRemainingHumanReviewers || needsCommitterReplacement) {
        if (!hasRemainingHumanReviewers) {
          if (
            github.hasLabel(
              { labels: existingLabels },
              NEXT_ACTION_REVIEWERS_LABEL
            )
          ) {
            await removeLabel(pullNumber, NEXT_ACTION_REVIEWERS_LABEL);
          }
          prState.nextAction = "";
        }
        if (
          !github.hasLabel(
            { labels: existingLabels },
            PENDING_REVIEW_QUEUE_LABEL
          )
        ) {
          await addLabels(pullNumber, [PENDING_REVIEW_QUEUE_LABEL]);
        }
        prState.queuedAt = prState.queuedAt || nowMs;
        prState.commentedAboutQueue = true;
        prState.bypassGatesForQueue = true;
        const queueDisplayLabel =
          labelOfReviewer === NO_MATCHING_LABEL
            ? otherLabelCandidates[0]?.label || labelOfReviewer
            : labelOfReviewer;
        await addPrComment(
          pullNumber,
          commentStrings.queuedForReview(
            queueDisplayLabel,
            rateLimitConfig.maxReviewsPerWindow,
            rateLimitConfig.windowDays,
            needsCommitterReplacement || Boolean(prState.needsCommitter)
          )
        );
      } else {
        await addPrComment(
          pullNumber,
          commentStrings.reviewerRemovedNoReplacement(
            commentAuthor,
            labelOfReviewer,
            rateLimitConfig.maxReviewsPerWindow,
            rateLimitConfig.windowDays
          )
        );
      }
      if (typeof stateClient.writeReviewerAssignmentsState === "function") {
        await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
      }
      await stateClient.writePrState(pullNumber, prState);
      return;
    }

    targetReviewersState.dateOfLastReviewAssignment[chosenReviewer] = nowMs;
    reviewerAssignments.recordAssignment(chosenReviewer, pullNumber, nowMs);
    const eligibleBackups = reviewerAssignments.filterEligibleReviewers(
      targetAvailableReviewers,
      rateLimitConfig,
      nowMs
    );
    const eligibleFallbackBackups = reviewerAssignments.filterEligibleReviewers(
      fallbackReviewers,
      rateLimitConfig,
      nowMs
    );
    let backupReviewer = targetReviewersState.getBackupReviewer(
      eligibleBackups,
      chosenReviewer,
      eligibleFallbackBackups
    );
    delete prState.reviewersAssignedForLabels[labelOfReviewer];
    const satisfiesCommitterNeed =
      needsCommitterReplacement ||
      (prState.needsCommitter && (await isCommitter(chosenReviewer)));
    const storageLabel = satisfiesCommitterNeed
      ? prState.getCommitterStorageLabel(
          targetLabel,
          candidatePools.map((c) => c.label),
          priorApprovers,
          NO_MATCHING_LABEL
        )
      : targetLabel;
    if (satisfiesCommitterNeed) {
      prState.removeApprovedReviewers(priorApprovers);
    }
    prState.reviewersAssignedForLabels[storageLabel] = chosenReviewer;
    if (satisfiesCommitterNeed) {
      prState.committerAssigned = true;
      prState.needsCommitter = false;
    }
    const backupReviewersForLabels: { [key: string]: string } = backupReviewer
      ? { [storageLabel]: backupReviewer }
      : {};

    // Comment assigning reviewer
    console.log(`Assigning ${chosenReviewer}`);
    if (needsCommitterReplacement) {
      await addPrComment(
        pullNumber,
        commentStrings.assignCommitter(chosenReviewer)
      );
    } else {
      await addPrComment(
        pullNumber,
        commentStrings.assignReviewer(prState.reviewersAssignedForLabels, {
          labels: existingLabels,
          backupReviewers: backupReviewersForLabels,
        })
      );
    }
    await requestPrReviewers(pullNumber, [chosenReviewer]);

    let labelsForNextAction = existingLabels;
    if (!prState.needsCommitter) {
      if (
        github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)
      ) {
        await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
        labelsForNextAction = existingLabels.filter(
          (l: any) =>
            (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
            PENDING_REVIEW_QUEUE_LABEL.toLowerCase()
        );
      }
      prState.queuedAt = 0;
      prState.commentedAboutQueue = false;
      prState.bypassGatesForQueue = false;
    }

    // Set next action to reviewer
    await nextActionReviewers(pullNumber, labelsForNextAction);
    prState.nextAction = "Reviewers";
    prState.reviewersAssignedAt = prState.reviewersAssignedAt || nowMs;

    // Persist state (write reviewer assignments before PR state so immediate
    // opt-out events see the recorded assignment).
    if (typeof stateClient.writeReviewerAssignmentsState === "function") {
      await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
    }
    await stateClient.writePrState(pullNumber, prState);
    await stateClient.writeReviewersForLabelState(
      targetLabel,
      targetReviewersState
    );
  }
}

// If they've manually assigned a reviewer, just silence notifications and ignore this pr going forward.
// TODO(damccorm) - we could try to do something more intelligent here like figuring out which label that reviewer belongs to.
async function manuallyAssignedToReviewer(
  payload: any,
  pullNumber: number,
  stateClient: typeof StateClient,
  deps: UserCommandDeps = {}
) {
  await stopReviewerNotifications(
    payload,
    pullNumber,
    stateClient,
    "review requested by someone other than the bot, ceding control",
    deps
  );
}

async function stopReviewerNotifications(
  payload: any,
  pullNumber: number,
  stateClient: typeof StateClient,
  reason: string,
  deps: UserCommandDeps = {}
) {
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const removeLabel = deps.removeLabelFn ?? github.removeLabelSafe;
  const existingLabels =
    payload?.issue?.labels || payload?.pull_request?.labels || [];
  if (github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)) {
    await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
  }
  let prState = await stateClient.getPrState(pullNumber);
  prState.stopReviewerNotifications = true;
  prState.queuedAt = 0;
  prState.commentedAboutQueue = false;
  prState.bypassGatesForQueue = false;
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
  const nowMs = deps.nowMs ?? Date.now();
  const isCommitter = deps.isCommitterFn ?? github.checkIfCommitter;
  const addPrComment = deps.addPrCommentFn ?? github.addPrComment;
  const requestPrReviewers =
    deps.requestPrReviewersFn ?? github.requestPrReviewers;
  const removeRequestedReviewers =
    deps.removeRequestedReviewersFn ?? github.removeRequestedReviewers;
  const nextActionReviewers =
    deps.nextActionReviewersFn ?? github.nextActionReviewers;
  const addLabels = deps.addLabelsFn ?? github.addLabels;
  const removeLabel = deps.removeLabelFn ?? github.removeLabelSafe;
  let prState = await stateClient.getPrState(pullNumber);
  let notificationsRestored = false;
  if (prState.stopReviewerNotifications) {
    // Restore notifications, and clear any existing reviewer set to
    // allow new reviewers to be assigned.
    prState.stopReviewerNotifications = false;
    prState.reviewersAssignedForLabels = {};
    prState.committerAssigned = false;
    prState.needsCommitter = false;
    notificationsRestored = true;
  }
  if (
    !prState.needsCommitter &&
    Object.values(prState.reviewersAssignedForLabels).length > 0
  ) {
    await addPrComment(
      pullNumber,
      commentStrings.reviewersAlreadyAssigned(
        Object.values(prState.reviewersAssignedForLabels)
      )
    );
    return;
  }

  const existingLabels =
    payload.issue?.labels || payload.pull_request?.labels || [];
  const pullAuthor = github.getPullAuthorFromPayload(payload);
  const priorApprovers = prState.needsCommitter
    ? await getApprovedReviewers(pullNumber, deps)
    : [];
  const existingAssignedReviewers = prState.needsCommitter
    ? (Object.values(prState.reviewersAssignedForLabels || {}) as string[])
    : [];
  const existingRequestedReviewers = (deps.requestedReviewers || []).filter(
    (r: string) => Boolean(r) && !github.isBotLogin(r)
  );
  if (
    !notificationsRestored &&
    !prState.needsCommitter &&
    existingRequestedReviewers.length > 0
  ) {
    await addPrComment(
      pullNumber,
      commentStrings.reviewersAlreadyAssigned(existingRequestedReviewers)
    );
    return;
  }
  if (prState.needsCommitter) {
    const alreadyCommitterCandidates = [
      pullAuthor,
      ...existingAssignedReviewers,
      ...existingRequestedReviewers,
      ...priorApprovers,
    ].filter(Boolean);
    let alreadyHasCommitter = false;
    for (const candidate of alreadyCommitterCandidates) {
      if (await isCommitter(candidate)) {
        alreadyHasCommitter = true;
        break;
      }
    }
    if (alreadyHasCommitter) {
      prState.committerAssigned = true;
      prState.needsCommitter = false;
      if (
        github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)
      ) {
        await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
      }
      prState.queuedAt = 0;
      prState.commentedAboutQueue = false;
      prState.bypassGatesForQueue = false;
      await stateClient.writePrState(pullNumber, prState);
      return;
    }
  }
  const exclusionList = [
    pullAuthor,
    ...(prState.optedOutReviewers || []),
    ...priorApprovers,
    ...existingAssignedReviewers,
    ...existingRequestedReviewers,
  ].filter(Boolean);
  const orderedCandidates: { label: string; reviewers: string[] }[] =
    typeof reviewerConfig.getOrderedReviewersForLabels === "function"
      ? reviewerConfig.getOrderedReviewersForLabels(
          existingLabels,
          exclusionList
        )
      : Object.entries(
          reviewerConfig.getReviewersForLabels(existingLabels, exclusionList)
        ).map(([label, reviewers]) => ({
          label,
          reviewers: reviewers as string[],
        }));
  const fallbackReviewers = reviewerConfig.getFallbackReviewers(exclusionList);
  const reviewerAssignments = await loadReviewerAssignments(
    stateClient,
    deps.reviewerAssignments
  );
  const rateLimitConfig = resolveRateLimitConfig(reviewerConfig);
  let reviewerStateToUpdate = {};
  let backupReviewersForLabels: { [key: string]: string } = {};
  if (orderedCandidates.length === 0) {
    let queueCleared = false;
    if (
      github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)
    ) {
      await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
      queueCleared = true;
    }
    if (
      prState.queuedAt ||
      prState.commentedAboutQueue ||
      prState.bypassGatesForQueue
    ) {
      prState.queuedAt = 0;
      prState.commentedAboutQueue = false;
      prState.bypassGatesForQueue = false;
      queueCleared = true;
    }
    if (notificationsRestored || queueCleared) {
      await stateClient.writePrState(pullNumber, prState);
    }
    await addPrComment(pullNumber, commentStrings.noLegalReviewers());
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
    const picked = prState.needsCommitter
      ? await reviewerAssignments.selectCommitterWithCapacity(
          candidate.reviewers,
          [],
          reviewersState.dateOfLastReviewAssignment,
          rateLimitConfig,
          isCommitter,
          nowMs
        )
      : reviewerAssignments.selectReviewerWithCapacity(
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
    const picked = prState.needsCommitter
      ? await reviewerAssignments.selectCommitterWithCapacity(
          [],
          fallbackReviewers,
          primaryState.dateOfLastReviewAssignment,
          rateLimitConfig,
          isCommitter,
          nowMs
        )
      : reviewerAssignments.selectReviewerWithCapacity(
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
    const anyEligible = await hasAnyEligibleCandidate(
      orderedCandidates,
      fallbackReviewers,
      Boolean(prState.needsCommitter),
      isCommitter
    );
    if (!anyEligible) {
      if (
        github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)
      ) {
        await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
      }
      prState.queuedAt = 0;
      prState.commentedAboutQueue = false;
      prState.bypassGatesForQueue = false;
      await stateClient.writePrState(pullNumber, prState);
      await addPrComment(pullNumber, commentStrings.noLegalReviewers());
      return;
    }
    if (notificationsRestored && existingRequestedReviewers.length > 0) {
      await removeRequestedReviewers(pullNumber, existingRequestedReviewers);
      existingRequestedReviewers.length = 0;
    }
    const hasRemainingHumanReviewers =
      existingAssignedReviewers.length > 0 ||
      existingRequestedReviewers.length > 0;
    if (!hasRemainingHumanReviewers) {
      if (
        github.hasLabel({ labels: existingLabels }, NEXT_ACTION_REVIEWERS_LABEL)
      ) {
        await removeLabel(pullNumber, NEXT_ACTION_REVIEWERS_LABEL);
      }
      prState.nextAction = "";
    }
    if (
      !github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)
    ) {
      await addLabels(pullNumber, [PENDING_REVIEW_QUEUE_LABEL]);
    }
    prState.queuedAt = prState.queuedAt || nowMs;
    prState.commentedAboutQueue = true;
    prState.bypassGatesForQueue = true;
    await addPrComment(
      pullNumber,
      commentStrings.queuedForReview(
        primaryLabel,
        rateLimitConfig.maxReviewsPerWindow,
        rateLimitConfig.windowDays,
        Boolean(prState.needsCommitter)
      )
    );
    await stateClient.writePrState(pullNumber, prState);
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
  const storageLabel = prState.needsCommitter
    ? prState.getCommitterStorageLabel(
        chosenLabel,
        orderedCandidates.map((c) => c.label),
        priorApprovers,
        NO_MATCHING_LABEL
      )
    : chosenLabel;
  if (prState.needsCommitter) {
    prState.removeApprovedReviewers(priorApprovers);
  }
  reviewerStateToUpdate[chosenLabel] = chosenReviewersState;
  prState.reviewersAssignedForLabels[storageLabel] = chosenReviewer;
  if (backupReviewer) {
    backupReviewersForLabels[storageLabel] = backupReviewer;
  }

  const newlyAssignedReviewers = prState.needsCommitter
    ? [chosenReviewer]
    : (Object.values(prState.reviewersAssignedForLabels) as string[]);
  for (const reviewer of newlyAssignedReviewers) {
    reviewerAssignments.recordAssignment(reviewer, pullNumber, nowMs);
  }

  console.log(`Assigning reviewers for pr ${pullNumber}`);
  if (prState.needsCommitter) {
    await addPrComment(
      pullNumber,
      commentStrings.assignCommitter(chosenReviewer)
    );
  } else {
    await addPrComment(
      pullNumber,
      commentStrings.assignReviewer(prState.reviewersAssignedForLabels, {
        labels: existingLabels,
        backupReviewers: backupReviewersForLabels,
      })
    );
  }
  await requestPrReviewers(pullNumber, newlyAssignedReviewers);

  let labelsForNextAction = existingLabels;
  if (github.hasLabel({ labels: existingLabels }, PENDING_REVIEW_QUEUE_LABEL)) {
    await removeLabel(pullNumber, PENDING_REVIEW_QUEUE_LABEL);
    labelsForNextAction = existingLabels.filter(
      (l: any) =>
        (typeof l === "string" ? l : l?.name || "").toLowerCase() !==
        PENDING_REVIEW_QUEUE_LABEL.toLowerCase()
    );
  }

  await nextActionReviewers(pullNumber, labelsForNextAction);
  prState.nextAction = "Reviewers";
  prState.reviewersAssignedAt = prState.needsCommitter
    ? prState.reviewersAssignedAt || nowMs
    : nowMs;
  prState.queuedAt = 0;
  prState.commentedAboutQueue = false;
  prState.bypassGatesForQueue = false;
  if (prState.needsCommitter) {
    prState.committerAssigned = true;
    prState.needsCommitter = false;
  }

  if (typeof stateClient.writeReviewerAssignmentsState === "function") {
    await stateClient.writeReviewerAssignmentsState(reviewerAssignments);
  }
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
