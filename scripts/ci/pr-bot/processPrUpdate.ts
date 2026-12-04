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
  hasLabel,
  isBotUser,
  isCommitterOrTrustedContributor,
  nextActionAuthor,
  nextActionReviewers,
  removeRequestedReviewers,
  getPullAuthorFromPayload,
  getPullNumberFromPayload,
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
  NEXT_ACTION_REVIEWERS_LABEL,
  NEXT_ACTION_AUTHOR_LABEL,
} = require("./shared/constants");

const DEFAULT_SCHEDULE_LOOKBACK_MS = 35 * 60 * 1000;
const DEFAULT_EVENT_LOOKBACK_MS = 45 * 60 * 1000;
const MAX_SCHEDULE_PRS_PER_RUN = 100;
const RELEVANT_ISSUE_EVENTS = new Set([
  "convert_to_draft",
  "ready_for_review",
  "review_requested",
]);

export interface StateTrackingUpdate {
  lastProcessedEventId?: number;
  lastHeadSha?: string;
}

export interface ReconcileOptions {
  isWorkflowRun?: boolean;
  eventLookbackMs?: number;
  nowMs?: number;
  githubClient?: any;
  setNextActionReviewersFn?: typeof setNextActionReviewers;
  setNextActionAuthorFn?: typeof setNextActionAuthor;
  processPullFn?: typeof processPull;
  isAuthorizedActorFn?: (username: string) => Promise<boolean>;
  removeRequestedReviewersFn?: (
    pullNumber: number,
    reviewers: string[],
    githubClient?: any
  ) => Promise<void>;
  addPrCommentFn?: (pullNumber: number, body: string) => Promise<void>;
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

export async function areReviewersAssigned(
  pull: any,
  stateClient: typeof PersistentState
): Promise<boolean> {
  const prState = await stateClient.getPrState(pull.number);
  if (Object.values(prState.reviewersAssignedForLabels).length > 0) {
    return true;
  }
  if (pull.requested_reviewers && pull.requested_reviewers.length > 0) {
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
  const pullAuthor = getPullAuthorFromPayload(payload);
  console.log(commentContents);
  const processedCommand = await processCommand(
    payload,
    commentAuthor,
    commentContents,
    stateClient,
    reviewerConfig,
    pull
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

  // If there's been a comment by a non-author, we can remove the slow review label
  if (commentAuthor !== pullAuthor && commentAuthor !== BOT_NAME) {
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
export async function setNextActionReviewers(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  tracking?: StateTrackingUpdate,
  nowMs: number = Date.now()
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
  const alreadyReviewers =
    hasLabel(pull, NEXT_ACTION_REVIEWERS_LABEL) &&
    !hasLabel(pull, NEXT_ACTION_AUTHOR_LABEL);
  if (!alreadyReviewers) {
    await nextActionReviewers(pull.number, existingLabels);
  }
  let prState = await stateClient.getPrState(pull.number);
  const nextEventId = Math.max(
    prState.lastProcessedEventId,
    tracking?.lastProcessedEventId || 0
  );
  const nextHeadSha =
    tracking?.lastHeadSha || pull.head?.sha || prState.lastHeadSha;
  const stateChanged =
    prState.nextAction !== REVIEWERS_ACTION ||
    nextEventId !== prState.lastProcessedEventId ||
    nextHeadSha !== prState.lastHeadSha ||
    !alreadyReviewers;
  if (!stateChanged) {
    return;
  }
  prState.nextAction = REVIEWERS_ACTION;
  prState.lastProcessedEventId = nextEventId;
  prState.lastHeadSha = nextHeadSha;
  prState.lastActionAt = nowMs;
  await stateClient.writePrState(pull.number, prState);
}

/*
 * When a PR is marked as draft, set the next action state to Author
 */
export async function setNextActionAuthor(
  payload: any,
  pull: any,
  stateClient: typeof PersistentState,
  tracking?: StateTrackingUpdate,
  nowMs: number = Date.now()
) {
  const existingLabels =
    pull.labels || payload.issue?.labels || payload.pull_request?.labels;
  const alreadyAuthor =
    hasLabel(pull, NEXT_ACTION_AUTHOR_LABEL) &&
    !hasLabel(pull, NEXT_ACTION_REVIEWERS_LABEL);
  if (!alreadyAuthor) {
    await nextActionAuthor(pull.number, existingLabels);
  }
  let prState = await stateClient.getPrState(pull.number);
  const nextEventId = Math.max(
    prState.lastProcessedEventId,
    tracking?.lastProcessedEventId || 0
  );
  const nextHeadSha =
    tracking?.lastHeadSha || pull.head?.sha || prState.lastHeadSha;
  const stateChanged =
    prState.nextAction !== AUTHOR_ACTION ||
    nextEventId !== prState.lastProcessedEventId ||
    nextHeadSha !== prState.lastHeadSha ||
    !alreadyAuthor;
  if (!stateChanged) {
    return;
  }
  prState.nextAction = AUTHOR_ACTION;
  prState.lastProcessedEventId = nextEventId;
  prState.lastHeadSha = nextHeadSha;
  prState.lastActionAt = nowMs;
  await stateClient.writePrState(pull.number, prState);
}

export async function findOpenPullsByHeadSha(
  githubClient: any,
  headSha: string
): Promise<any[]> {
  if (!/^[0-9a-f]{40}$/.test(headSha)) {
    throw new Error(`Invalid head SHA: ${headSha}`);
  }
  // Check recently updated open PRs first to avoid GitHub Search indexing lag.
  const recent = await githubClient.rest.pulls.list({
    owner: REPO_OWNER,
    repo: REPO,
    state: "open",
    sort: "updated",
    direction: "desc",
    per_page: 100,
  });
  const matches = recent.data.filter(
    (pr: any) => pr.head && pr.head.sha === headSha
  );
  if (matches.length > 0) {
    return matches;
  }

  const search = await githubClient.rest.search.issuesAndPullRequests({
    q: `repo:${REPO_OWNER}/${REPO} is:pr is:open ${headSha}`,
    per_page: 10,
  });
  const fallbackMatches: any[] = [];
  for (const item of search.data.items) {
    const pr = (
      await githubClient.rest.pulls.get({
        owner: REPO_OWNER,
        repo: REPO,
        pull_number: item.number,
      })
    ).data;
    if (pr.head && pr.head.sha === headSha) {
      fallbackMatches.push(pr);
    }
  }
  return fallbackMatches;
}

export async function findRecentlyUpdatedOpenPulls(
  githubClient: any,
  lookbackMs: number = DEFAULT_SCHEDULE_LOOKBACK_MS,
  maxPulls: number = MAX_SCHEDULE_PRS_PER_RUN,
  nowMs: number = Date.now()
): Promise<any[]> {
  const cutoffMs = nowMs - lookbackMs;
  const recentPulls: any[] = [];
  const iterator = githubClient.paginate.iterator(
    githubClient.rest.pulls.list,
    {
      owner: REPO_OWNER,
      repo: REPO,
      state: "open",
      sort: "updated",
      direction: "desc",
      per_page: 100,
    }
  );
  for await (const { data: pulls } of iterator) {
    for (const pull of pulls) {
      if (new Date(pull.updated_at).getTime() < cutoffMs) {
        return recentPulls;
      }
      recentPulls.push(pull);
      if (recentPulls.length >= maxPulls) {
        return recentPulls;
      }
    }
  }
  return recentPulls;
}

/*
 * Reconciles PR state transitions (synchronize, review_requested, converted_to_draft,
 * ready_for_review) using the GitHub API and persisted pr-bot state, without relying on
 * pull_request_target event payloads.
 */
export async function reconcilePullUpdate(
  pull: any,
  stateClient: typeof PersistentState,
  reviewerConfig: typeof ReviewerConfig,
  options: ReconcileOptions = {}
): Promise<void> {
  const nowMs = options.nowMs ?? Date.now();
  const eventLookbackMs = options.eventLookbackMs ?? DEFAULT_EVENT_LOOKBACK_MS;
  const githubClient = options.githubClient ?? getGitHubClient();
  const setReviewers =
    options.setNextActionReviewersFn ?? setNextActionReviewers;
  const setAuthor = options.setNextActionAuthorFn ?? setNextActionAuthor;
  const runProcessPull = options.processPullFn ?? processPull;
  const isAuthorizedActor =
    options.isAuthorizedActorFn ??
    ((username: string) =>
      isCommitterOrTrustedContributor(username, reviewerConfig));
  const removeReviewers =
    options.removeRequestedReviewersFn ?? removeRequestedReviewers;
  const addComment = options.addPrCommentFn ?? addPrComment;

  let prState = await stateClient.getPrState(pull.number);
  if (prState.stopReviewerNotifications) {
    console.log(
      `Notifications have been paused for PR ${pull.number} - skipping`
    );
    return;
  }

  const allEvents = await githubClient.paginate(
    githubClient.rest.issues.listEvents,
    {
      owner: REPO_OWNER,
      repo: REPO,
      issue_number: pull.number,
      per_page: 100,
    }
  );
  const relevantEvents = allEvents.filter((e: any) =>
    RELEVANT_ISSUE_EVENTS.has(e.event)
  );
  const cutoffMs = nowMs - eventLookbackMs;
  const unprocessedEvents = relevantEvents.filter((e: any) => {
    const eventTimeMs = new Date(e.created_at).getTime();
    if (prState.lastActionAt > 0 && eventTimeMs <= prState.lastActionAt) {
      return false;
    }
    if (prState.lastProcessedEventId > 0) {
      return e.id > prState.lastProcessedEventId;
    }
    return eventTimeMs >= cutoffMs;
  });

  const maxRelevantEventId = relevantEvents.reduce(
    (maxId: number, e: any) => Math.max(maxId, e.id || 0),
    prState.lastProcessedEventId
  );
  const currentHeadSha: string = pull.head?.sha || "";
  const headShaChanged = Boolean(
    currentHeadSha &&
      prState.lastHeadSha &&
      currentHeadSha !== prState.lastHeadSha
  );

  let hadReviewRequested = false;
  let prStateModified = false;
  const actorAuthCache = new Map<string, boolean>();
  const unauthorizedByLower = new Map<string, string>();
  const checkActorAuthorized = async (login: string): Promise<boolean> => {
    const key = login.toLowerCase();
    if (!actorAuthCache.has(key)) {
      actorAuthCache.set(key, await isAuthorizedActor(login));
    }
    return actorAuthCache.get(key)!;
  };

  for (const event of unprocessedEvents) {
    if (event.event === "review_requested") {
      if (
        !event.requested_reviewer?.login ||
        isBotUser(event.requested_reviewer)
      ) {
        continue;
      }
      const reviewerLogin: string = event.requested_reviewer.login;
      const requester = event.review_requester || event.actor;
      const requesterLogin: string = requester?.login || "";
      const isAlreadyAssigned = prState.isReviewerAssigned(reviewerLogin);
      const isAuthorized =
        isAlreadyAssigned ||
        (requester && isBotUser(requester)) ||
        (Boolean(requesterLogin) &&
          (await checkActorAuthorized(requesterLogin)));

      if (!isAuthorized) {
        unauthorizedByLower.set(reviewerLogin.toLowerCase(), reviewerLogin);
        continue;
      }

      unauthorizedByLower.delete(reviewerLogin.toLowerCase());
      hadReviewRequested = true;
      const reviewersForLabels = reviewerConfig.getReviewersForLabels(
        pull.labels,
        [pull.user.login]
      );
      const label = Object.keys(reviewersForLabels)[0] || NO_MATCHING_LABEL;
      if (!prState.reviewersAssignedForLabels[label]) {
        prState.reviewersAssignedForLabels[label] = reviewerLogin;
        prStateModified = true;
      }
    }
  }

  if (unauthorizedByLower.size > 0) {
    const currentRequestedByLower = new Map<string, string>();
    for (const req of pull.requested_reviewers || []) {
      if (req?.login && !isBotUser(req)) {
        currentRequestedByLower.set(req.login.toLowerCase(), req.login);
      }
    }
    const reviewersToRemove: string[] = [];
    for (const lower of unauthorizedByLower.keys()) {
      const currentLogin = currentRequestedByLower.get(lower);
      if (currentLogin) {
        reviewersToRemove.push(currentLogin);
      }
    }
    if (reviewersToRemove.length > 0) {
      console.log(
        `PR ${pull.number}: removing unauthorized direct reviewer request(s): ${reviewersToRemove.join(", ")}`
      );
      await removeReviewers(pull.number, reviewersToRemove, githubClient);
      const removedLower = new Set(
        reviewersToRemove.map((r) => r.toLowerCase())
      );
      pull.requested_reviewers = (pull.requested_reviewers || []).filter(
        (req: any) => !req?.login || !removedLower.has(req.login.toLowerCase())
      );
      if (!prState.commentedAboutDirectReviewerRequest) {
        await addComment(
          pull.number,
          commentStrings.externalDirectReviewerRequestRemoved(reviewersToRemove)
        );
        prState.commentedAboutDirectReviewerRequest = true;
      }
    }
    prStateModified = true;
  }

  if (prStateModified) {
    prState.lastProcessedEventId = maxRelevantEventId;
    if (currentHeadSha) {
      prState.lastHeadSha = currentHeadSha;
    }
    prState.lastActionAt = nowMs;
    await stateClient.writePrState(pull.number, prState);
  }

  const draftEvents = unprocessedEvents.filter(
    (e: any) => e.event === "convert_to_draft" || e.event === "ready_for_review"
  );
  const lastDraftEvent =
    draftEvents.length > 0 ? draftEvents[draftEvents.length - 1] : null;
  const convertedToDraft =
    lastDraftEvent?.event === "convert_to_draft" && Boolean(pull.draft);
  const markedReadyForReview =
    lastDraftEvent?.event === "ready_for_review" && !pull.draft;

  const tracking: StateTrackingUpdate = {
    lastProcessedEventId: maxRelevantEventId,
    lastHeadSha: currentHeadSha,
  };
  const payload = { pull_request: pull };

  if (convertedToDraft) {
    console.log(`PR ${pull.number}: processing converted_to_draft transition`);
    await setAuthor(payload, pull, stateClient, tracking, nowMs);
    return;
  }

  if (markedReadyForReview) {
    console.log(`PR ${pull.number}: processing ready_for_review transition`);
    if (await areReviewersAssigned(pull, stateClient)) {
      await setReviewers(payload, pull, stateClient, tracking, nowMs);
    } else {
      await runProcessPull(pull, reviewerConfig, stateClient);
    }
    return;
  }

  // If a workflow_run fired for a legacy PR whose lastHeadSha wasn't seeded yet
  // and no draft/review_requested event occurred, treat it as a synchronize event.
  const legacyWorkflowSync = Boolean(
    options.isWorkflowRun &&
      !prState.lastHeadSha &&
      !pull.draft &&
      unprocessedEvents.length === 0
  );

  if (hadReviewRequested || headShaChanged || legacyWorkflowSync) {
    console.log(
      `PR ${pull.number}: processing update (reviewRequested=${hadReviewRequested}, headShaChanged=${headShaChanged}, legacyWorkflowSync=${legacyWorkflowSync})`
    );
    if (!pull.draft && (await areReviewersAssigned(pull, stateClient))) {
      await setReviewers(payload, pull, stateClient, tracking, nowMs);
    } else if (
      prState.lastHeadSha &&
      currentHeadSha &&
      currentHeadSha !== prState.lastHeadSha
    ) {
      // Advance lastHeadSha on drafts so a push while in draft is not treated
      // as a fresh synchronize later.
      prState = await stateClient.getPrState(pull.number);
      prState.lastHeadSha = currentHeadSha;
      prState.lastProcessedEventId = maxRelevantEventId;
      await stateClient.writePrState(pull.number, prState);
    }
    return;
  }

  // Seed tracking fields once for already-assigned legacy PRs so subsequent
  // pushes are detected on scheduled sweeps without false replays.
  if (
    currentHeadSha &&
    !prState.lastHeadSha &&
    (await areReviewersAssigned(pull, stateClient))
  ) {
    prState.lastHeadSha = currentHeadSha;
    prState.lastProcessedEventId = maxRelevantEventId;
    await stateClient.writePrState(pull.number, prState);
  }
}

async function processPrUpdate() {
  const reviewerConfig = new ReviewerConfig(PATH_TO_CONFIG_FILE);
  const context = github.context;
  console.log("Event context:");
  console.log(context);
  const payload = context.payload;
  const stateClient = new PersistentState();
  stateClient.beginBatch();

  try {
    switch (github.context.eventName) {
    case "issue_comment": {
      if (!payload.issue?.pull_request && !payload.pull_request) {
        console.log("Issue, not pull request - returning");
        return;
      }
      console.log("Processing comment event");
      if (payload.action !== "created") {
        console.log("Comment wasnt just created, skipping");
        return;
      }
      const pullNumber = getPullNumberFromPayload(payload);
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
    case "workflow_run": {
      const headSha = (
        process.env["WORKFLOW_RUN_HEAD_SHA"] ||
        payload.workflow_run?.head_sha ||
        ""
      ).trim();
      if (!headSha) {
        console.log("No workflow_run head_sha found, skipping");
        return;
      }
      const pulls = await findOpenPullsByHeadSha(getGitHubClient(), headSha);
      if (pulls.length === 0) {
        console.log(`No open PR found matching head SHA ${headSha}, skipping`);
        return;
      }
      for (const pull of pulls) {
        await reconcilePullUpdate(pull, stateClient, reviewerConfig, {
          isWorkflowRun: true,
        });
      }
      break;
    }
    case "schedule":
    case "workflow_dispatch": {
      const inputPr = (process.env["WORKFLOW_DISPATCH_PR_NUMBER"] || "").trim();
      const githubClient = getGitHubClient();
      let pulls: any[];
      if (github.context.eventName === "workflow_dispatch" && inputPr) {
        if (!/^[0-9]+$/.test(inputPr)) {
          throw new Error(`Invalid pr_number input: ${inputPr}`);
        }
        const pull = (
          await githubClient.rest.pulls.get({
            owner: REPO_OWNER,
            repo: REPO,
            pull_number: Number(inputPr),
          })
        ).data;
        pulls = [pull];
      } else {
        pulls = await findRecentlyUpdatedOpenPulls(githubClient);
      }
      console.log(`Reconciling ${pulls.length} open PR(s)`);
      for (const pull of pulls) {
        try {
          await reconcilePullUpdate(pull, stateClient, reviewerConfig, {
            githubClient,
          });
        } catch (err) {
          console.error(`Failed to reconcile PR ${pull.number}: ${err}`);
        }
      }
      break;
    }
    default:
      console.log(
        `Unsupported event ${github.context.eventName}, doing nothing`
      );
    }
  } finally {
    await stateClient.flush();
  }
}

if (require.main === module) {
  processPrUpdate();
}

export {};
