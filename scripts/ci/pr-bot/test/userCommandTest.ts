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

const assert = require("assert");
const { Pr } = require("../shared/pr");
const { ReviewersForLabel } = require("../shared/reviewersForLabel");
const { ReviewerRateLimiter } = require("../shared/reviewerRateLimiter");
const { processCommand } = require("../shared/userCommand");

class FakeStateClient {
  public states: Map<number, any> = new Map();
  public labelStates: Map<string, any> = new Map();
  public reviewerAssignments: any = new ReviewerRateLimiter({});

  constructor(initialStates: Record<number, any> = {}) {
    for (const [k, v] of Object.entries(initialStates)) {
      this.states.set(Number(k), new Pr(v));
    }
  }

  async getPrState(prNumber: number) {
    return new Pr(this.states.get(prNumber) || {});
  }

  async writePrState(prNumber: number, newState: any) {
    this.states.set(prNumber, new Pr(newState));
  }

  async getReviewersForLabelState(label: string) {
    return (
      this.labelStates.get(label) || new ReviewersForLabel(label, {})
    );
  }

  async writeReviewersForLabelState(label: string, state: any) {
    this.labelStates.set(label, state);
  }

  async getReviewerAssignmentsState() {
    return this.reviewerAssignments;
  }

  async writeReviewerAssignmentsState(state: any) {
    this.reviewerAssignments = state;
  }
}

function makePayload(
  prNumber: number,
  sender: string,
  author: string = "external-author"
) {
  return {
    sender: { login: sender },
    issue: {
      number: prNumber,
      user: { login: author },
      labels: [{ name: "Python" }],
    },
  };
}

describe("userCommand authorization", function () {
  const fakeReviewerConfig = {
    getReviewersForLabels: () => ({ Python: ["alice", "bob"] }),
    getReviewersForLabel: () => ["alice", "bob"],
    getFallbackReviewers: () => ["carol"],
    isTrustedContributor: (u: string) => u.toLowerCase() === "trusteddev",
  };

  it("ignores R: @username from non-committers without pausing bot notifications", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];

    const processed = await processCommand(
      makePayload(201, "external-author"),
      "external-author",
      "R: @alice please review",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );

    assert.equal(processed, false);
    const saved = await stateClient.getPrState(201);
    assert.equal(saved.stopReviewerNotifications, false);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("limited to Beam committers and trusted contributors"));
    assert(comments[0].includes("do not manually request reviewers"));
  });

  it("tells external authors when reviewers are already assigned on rejected R: @username", async function () {
    const stateClient = new FakeStateClient({
      209: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    const comments: string[] = [];

    const processed = await processCommand(
      makePayload(209, "external-author"),
      "external-author",
      "R: @bob please review",
      stateClient,
      fakeReviewerConfig,
      {
        requestedReviewers: ["ui-reviewer", "Alice"],
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );

    assert.equal(processed, false);
    const saved = await stateClient.getPrState(209);
    assert.equal(saved.stopReviewerNotifications, false);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("Reviewers are already assigned to this PR"));
    assert(comments[0].includes("`alice`"));
    assert(comments[0].includes("`ui-reviewer`"));
    assert.equal((comments[0].match(/`alice`/gi) || []).length, 1);
  });

  it("ignores non-command prose, quoted mentions, bare r: @, and cross-line r:", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];

    const proseProcessed = await processCommand(
      makePayload(210, "external-author"),
      "external-author",
      'Reviewer: @alice and author: @bob please see error: @carol; avoid R: @ without a username; do not write "R: @alice" or \'R: @bob\'\nR:\n@alice',
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );
    assert.equal(proseProcessed, false);
    assert.deepEqual(comments, []);

    // Positive boundary inputs for MANUAL_REVIEW_REQUEST_REGEX should be recognized.
    for (const input of [
      "(R: @alice)",
      "[R: @alice]",
      "R:@alice",
      "**R: @alice**",
    ]) {
      const boundaryComments: string[] = [];
      const res = await processCommand(
        makePayload(210, "external-author"),
        "external-author",
        input,
        stateClient,
        fakeReviewerConfig,
        {
          isAuthorizedActorFn: async () => false,
          addPrCommentFn: async (_pr, body) => {
            boundaryComments.push(body);
          },
        }
      );
      assert.equal(res, false);
      assert.equal(boundaryComments.length, 1);
    }
  });

  it("rejects assign set of reviewers and stop reviewer notifications from non-committers", async function () {
    const stateClient = new FakeStateClient({
      202: { stopReviewerNotifications: true },
    });
    const comments: string[] = [];
    const requested: string[][] = [];

    const processedRestart = await processCommand(
      makePayload(202, "external-author"),
      "external-author",
      "assign set of reviewers",
      stateClient,
      fakeReviewerConfig,
      {
        requestedReviewers: ["alice"],
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
      }
    );

    assert.equal(processedRestart, false);
    assert.deepEqual(requested, []);
    assert.equal(
      (await stateClient.getPrState(202)).stopReviewerNotifications,
      true
    );
    assert(
      comments[0].includes("Automated reviewer notifications are currently stopped")
    );
    assert(comments[0].includes("Reviewers currently assigned to this PR: `alice`."));

    // With stopReviewerNotifications: true and no assigned/requested reviewers, omit assigned suffix.
    const noReviewerComments: string[] = [];
    await processCommand(
      makePayload(202, "external-author"),
      "external-author",
      "assign set of reviewers",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          noReviewerComments.push(body);
        },
      }
    );
    assert.equal(noReviewerComments.length, 1);
    assert(
      noReviewerComments[0].includes(
        "Automated reviewer notifications are currently stopped"
      )
    );
    assert(
      !noReviewerComments[0].includes("Reviewers currently assigned to this PR")
    );

    const stateClient2 = new FakeStateClient({
      203: { reviewersAssignedForLabels: { Python: "bob" } },
    });
    const processedStop = await processCommand(
      makePayload(203, "external-author"),
      "external-author",
      "stop reviewer notifications",
      stateClient2,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );

    assert.equal(processedStop, false);
    assert.equal(
      (await stateClient2.getPrState(203)).stopReviewerNotifications,
      false
    );
    assert(
      comments[1].includes("Reviewers are already assigned to this PR: `bob`.")
    );

    const stateClientUnassigned = new FakeStateClient({});
    const processedAssignActive = await processCommand(
      makePayload(208, "external-author"),
      "external-author",
      "assign set of reviewers",
      stateClientUnassigned,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
      }
    );

    assert.equal(processedAssignActive, false);
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 3);
    assert(
      comments[2].includes("Reviewers will be assigned automatically by `pr-bot`")
    );
  });

  it("allows committers and trusted contributors to run R: @, stop, and assign set of reviewers", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    const requested: string[][] = [];

    await processCommand(
      makePayload(204, "trustedDev"),
      "trustedDev",
      "R: @alice",
      stateClient,
      fakeReviewerConfig,
      {
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );
    assert.equal(
      (await stateClient.getPrState(204)).stopReviewerNotifications,
      true
    );

    await processCommand(
      makePayload(204, "committer1"),
      "committer1",
      "assign set of reviewers",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => true,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
        nextActionReviewersFn: async () => {},
      }
    );

    const saved = await stateClient.getPrState(204);
    assert.equal(saved.stopReviewerNotifications, false);
    assert.equal(requested.length, 1);
    assert.equal(Object.values(saved.reviewersAssignedForLabels).length, 1);

    // Authorized stop reviewer notifications
    await processCommand(
      makePayload(204, "committer1"),
      "committer1",
      "stop reviewer notifications",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => true,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );
    assert.equal(
      (await stateClient.getPrState(204)).stopReviewerNotifications,
      true
    );

    // Authorized assign set of reviewers when notifications are active
    const stateClientActive = new FakeStateClient({});
    await processCommand(
      makePayload(211, "committer1"),
      "committer1",
      "assign set of reviewers",
      stateClientActive,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => true,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
        nextActionReviewersFn: async () => {},
      }
    );
    assert.equal(
      Object.values(
        (await stateClientActive.getPrState(211)).reviewersAssignedForLabels
      ).length,
      1
    );
  });

  it("allows non-restricted commands from external users", async function () {
    const stateClient = new FakeStateClient({
      212: { reviewersAssignedForLabels: { Python: "ext-reviewer" } },
    });
    const comments: string[] = [];
    const requested: string[][] = [];
    let waitedOnAuthor = false;

    const remindProcessed = await processCommand(
      makePayload(212, "external-author"),
      "external-author",
      "remind me after tests pass",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );
    assert.equal(remindProcessed, true);
    assert.deepEqual(
      (await stateClient.getPrState(212)).remindAfterTestsPass,
      ["external-author"]
    );

    const waitProcessed = await processCommand(
      makePayload(212, "external-author"),
      "external-author",
      "waiting on author",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        nextActionAuthorFn: async () => {
          waitedOnAuthor = true;
        },
      }
    );
    assert.equal(waitProcessed, true);
    assert.equal(waitedOnAuthor, true);

    const nextProcessed = await processCommand(
      makePayload(212, "ext-reviewer"),
      "ext-reviewer",
      "assign to next reviewer",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        removeRequestedReviewersFn: async () => {},
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
        nextActionReviewersFn: async () => {},
      }
    );
    assert.equal(nextProcessed, true);
    assert.equal(requested.length, 1);
  });

  it("ignores commands from bot accounts including github-actions[bot] and type Bot senders without [bot] suffix", async function () {
    const stateClient = new FakeStateClient({});
    const processed = await processCommand(
      makePayload(205, "github-actions[bot]"),
      "github-actions[bot]",
      "Assigning reviewers:\n\nR: @alice for label Python.",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => true,
      }
    );
    assert.equal(processed, false);
    assert.equal(
      (await stateClient.getPrState(205)).stopReviewerNotifications,
      false
    );

    const botTypedPayload = makePayload(205, "Copilot");
    (botTypedPayload.sender as any).type = "Bot";
    const processedBotType = await processCommand(
      botTypedPayload,
      "Copilot",
      "R: @alice",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => true,
      }
    );
    assert.equal(processedBotType, false);
    assert.equal(
      (await stateClient.getPrState(205)).stopReviewerNotifications,
      false
    );
  });

  it("refunds opting-out reviewer quota on assign to next reviewer, removes GitHub review request, and respects cap", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      206: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    stateClient.reviewerAssignments.recordAssignment("alice", 206, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("bob", 199, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("carol", 198, NOW - 1000);

    const limitedConfig = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["alice", "bob"].filter((r) => !exclude.includes(r)),
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };

    const payload = makePayload(206, "alice");
    payload.issue.labels.push({ name: "Next Action: Reviewers" });
    const addedLabels: string[] = [];
    const removedLabels: string[] = [];
    const removedReviewers: string[][] = [];
    const comments: string[] = [];
    await processCommand(
      payload,
      "alice",
      "assign to next reviewer",
      stateClient,
      limitedConfig,
      {
        nowMs: NOW,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removedReviewers.push(reviewers);
        },
        addLabelsFn: async (_pr, labels) => {
          addedLabels.push(...labels);
        },
        removeLabelFn: async (_pr, labelName) => {
          removedLabels.push(labelName);
        },
      }
    );

    // alice's quota slot and GitHub review request for PR 206 are removed;
    // bob is already at 1/1 cap so PR queues and Next Action: Reviewers is cleared.
    assert.equal(
      stateClient.reviewerAssignments.getRecentCount("alice", 10, NOW),
      0
    );
    assert.deepEqual(removedReviewers, [["alice"]]);
    assert.deepEqual(removedLabels, ["Next Action: Reviewers"]);
    assert.deepEqual(addedLabels, ["pending-review-queue"]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("pending-review-queue"));
    const saved = await stateClient.getPrState(206);
    assert.deepEqual(saved.reviewersAssignedForLabels, {});
  });

  it("replaces opting-out reviewer when another reviewer has capacity and clears pending-review-queue", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      207: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    stateClient.reviewerAssignments.recordAssignment("alice", 207, NOW - 1000);

    const config = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["alice", "bob", "ooo-dev"].filter((r) => !exclude.includes(r)),
      getFallbackReviewers: (_exclude: string[]) => ["carol"],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 2,
        windowDays: 10,
        reviewerOverrides: { "ooo-dev": 0 },
      }),
    };

    const payload = makePayload(207, "alice");
    payload.issue.labels.push({ name: "pending-review-queue" });
    const removedReviewers: string[][] = [];
    const requestedReviewers: string[][] = [];
    const removedLabels: string[] = [];
    const comments: string[] = [];

    await processCommand(
      payload,
      "alice",
      "assign to next reviewer",
      stateClient,
      config,
      {
        nowMs: NOW,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removedReviewers.push(reviewers);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requestedReviewers.push(reviewers);
        },
        removeLabelFn: async (_pr, labelName) => {
          removedLabels.push(labelName);
        },
        nextActionReviewersFn: async () => {},
      }
    );

    assert.equal(
      stateClient.reviewerAssignments.getRecentCount("alice", 10, NOW),
      0
    );
    assert.equal(
      stateClient.reviewerAssignments.getRecentCount("bob", 10, NOW),
      1
    );
    assert.deepEqual(removedReviewers, [["alice"]]);
    assert.deepEqual(requestedReviewers, [["bob"]]);
    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("Backup reviewer: carol"));
    assert(!comments[0].includes("ooo-dev"));
    const saved = await stateClient.getPrState(207);
    assert.equal(saved.reviewersAssignedForLabels["Python"], "bob");
    assert.equal(saved.reviewersAssignedAt, NOW);
    assert.equal(saved.queuedAt, 0);
  });

  it("falls back to fallbackReviewers on assign to next reviewer when label pool has no remaining capacity", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      210: { reviewersAssignedForLabels: { spanner: "nielm" } },
    });
    stateClient.reviewerAssignments.recordAssignment("nielm", 210, NOW - 1000);

    const singleReviewerConfig = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["nielm"].filter((r) => !exclude.includes(r)),
      getFallbackReviewers: (_exclude: string[]) => ["carol"],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 2,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };

    const requestedReviewers: string[][] = [];
    const removedReviewers: string[][] = [];
    await processCommand(
      makePayload(210, "nielm"),
      "nielm",
      "assign to next reviewer",
      stateClient,
      singleReviewerConfig,
      {
        nowMs: NOW,
        addPrCommentFn: async () => {},
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removedReviewers.push(reviewers);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requestedReviewers.push(reviewers);
        },
        nextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(removedReviewers, [["nielm"]]);
    assert.deepEqual(requestedReviewers, [["carol"]]);
    const saved = await stateClient.getPrState(210);
    assert.equal(saved.reviewersAssignedForLabels["spanner"], "carol");
    assert.equal(saved.reviewersAssignedAt, NOW);
  });

  it("queues PR on assign set of reviewers when all eligible reviewers are at capacity", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({});
    stateClient.reviewerAssignments.recordAssignment("alice", 101, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("bob", 102, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("carol", 103, NOW - 1000);

    const limitedConfig = {
      ...fakeReviewerConfig,
      getReviewersForLabels: () => ({ Python: ["alice", "bob"] }),
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };

    const payload = makePayload(208, "committer1");
    payload.issue.labels.push({ name: "Next Action: Reviewers" });
    const addedLabels: string[] = [];
    const removedLabels: string[] = [];
    const requestedReviewers: string[][] = [];
    const comments: string[] = [];

    await processCommand(
      payload,
      "committer1",
      "assign set of reviewers",
      stateClient,
      limitedConfig,
      {
        nowMs: NOW,
        isAuthorizedActorFn: async () => true,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, reviewers) => {
          requestedReviewers.push(reviewers);
        },
        addLabelsFn: async (_pr, labels) => {
          addedLabels.push(...labels);
        },
        removeLabelFn: async (_pr, labelName) => {
          removedLabels.push(labelName);
        },
        nextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(requestedReviewers, []);
    assert.deepEqual(removedLabels, ["Next Action: Reviewers"]);
    assert.deepEqual(addedLabels, ["pending-review-queue"]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("pending-review-queue"));
    const saved = await stateClient.getPrState(208);
    assert.equal(saved.nextAction, "");
    assert.equal(saved.queuedAt, NOW);
    assert.equal(saved.commentedAboutQueue, true);
  });

  it("records optedOutReviewers on opt-out and excludes them on subsequent assign set of reviewers", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      213: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    stateClient.reviewerAssignments.recordAssignment("alice", 213, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("bob", 199, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("carol", 198, NOW - 1000);

    const limitedConfig = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["alice", "bob"].filter((r) => !exclude.includes(r)),
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["alice", "bob"].filter((r) => !exclude.includes(r)),
      }),
      getFallbackReviewers: (exclude: string[]) =>
        ["carol"].filter((r) => !exclude.includes(r)),
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };

    // alice opts out while bob & carol are capped -> PR queues and records alice as opted out.
    await processCommand(
      makePayload(213, "alice"),
      "alice",
      "assign to next reviewer",
      stateClient,
      limitedConfig,
      {
        nowMs: NOW,
        addPrCommentFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        addLabelsFn: async () => {},
        removeLabelFn: async () => {},
      }
    );
    assert.deepEqual(
      (await stateClient.getPrState(213)).optedOutReviewers,
      ["alice"]
    );

    // Even though alice's slot was refunded (0/1), assign set of reviewers must not re-pick alice.
    const requested: string[][] = [];
    await processCommand(
      makePayload(213, "committer1"),
      "committer1",
      "assign set of reviewers",
      stateClient,
      limitedConfig,
      {
        nowMs: NOW,
        isAuthorizedActorFn: async () => true,
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
        addLabelsFn: async () => {},
        removeLabelFn: async () => {},
        nextActionReviewersFn: async () => {},
      }
    );
    assert.deepEqual(requested, []);
  });

  it("preserves committer requirement when a committer opts out and clears committerAssigned if queued", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const config = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["committer1", "non-committer", "committer2"].filter(
          (r) => !exclude.includes(r)
        ),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const isCommitterFn = async (u: string) =>
      u === "committer1" || u === "committer2";

    // Case 1: committer2 has capacity -> picks committer2 (skipping non-committer) and keeps committerAssigned=true.
    const stateClient1 = new FakeStateClient({
      214: {
        reviewersAssignedForLabels: { Python: "committer1" },
        committerAssigned: true,
      },
    });
    stateClient1.reviewerAssignments.recordAssignment("committer1", 214, NOW - 1000);
    const requested1: string[][] = [];
    await processCommand(
      makePayload(214, "committer1", "external-author"),
      "committer1",
      "assign to next reviewer",
      stateClient1,
      config,
      {
        nowMs: NOW,
        isCommitterFn,
        addPrCommentFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested1.push(reviewers);
        },
        nextActionReviewersFn: async () => {},
      }
    );
    assert.deepEqual(requested1, [["committer2"]]);
    assert.equal((await stateClient1.getPrState(214)).committerAssigned, true);

    // Case 2: committer2 is also capped -> queues PR instead of picking non-committer and clears committerAssigned=false.
    const stateClient2 = new FakeStateClient({
      215: {
        reviewersAssignedForLabels: { Python: "committer1" },
        committerAssigned: true,
      },
    });
    stateClient2.reviewerAssignments.recordAssignment("committer1", 215, NOW - 1000);
    stateClient2.reviewerAssignments.recordAssignment("committer2", 999, NOW - 1000);
    const requested2: string[][] = [];
    const addedLabels2: string[] = [];
    await processCommand(
      makePayload(215, "committer1", "external-author"),
      "committer1",
      "assign to next reviewer",
      stateClient2,
      config,
      {
        nowMs: NOW,
        isCommitterFn,
        addPrCommentFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested2.push(reviewers);
        },
        addLabelsFn: async (_pr, labels) => {
          addedLabels2.push(...labels);
        },
        removeLabelFn: async () => {},
      }
    );
    assert.deepEqual(requested2, []);
    assert.deepEqual(addedLabels2, ["pending-review-queue"]);
    const saved2 = await stateClient2.getPrState(215);
    assert.equal(saved2.committerAssigned, false);
    assert.deepEqual(saved2.reviewersAssignedForLabels, {});
  });

  it("clears pending-review-queue label and queue state on stop reviewer notifications", async function () {
    const stateClient = new FakeStateClient({
      216: { queuedAt: 123456, commentedAboutQueue: true },
    });
    const payload = makePayload(216, "committer1");
    payload.issue.labels.push({ name: "pending-review-queue" });
    const removedLabels: string[] = [];

    await processCommand(
      payload,
      "committer1",
      "stop reviewer notifications",
      stateClient,
      fakeReviewerConfig,
      {
        isAuthorizedActorFn: async () => true,
        addPrCommentFn: async () => {},
        removeLabelFn: async (_pr, labelName) => {
          removedLabels.push(labelName);
        },
      }
    );

    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    const saved = await stateClient.getPrState(216);
    assert.equal(saved.stopReviewerNotifications, true);
    assert.equal(saved.queuedAt, 0);
    assert.equal(saved.commentedAboutQueue, false);
  });

  it("matches opting-out reviewer case-insensitively via commentAuthor and does not queue when another reviewer remains assigned", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      217: {
        reviewersAssignedForLabels: { Python: "Alice", Go: "other-reviewer" },
      },
    });
    stateClient.reviewerAssignments.recordAssignment("Alice", 217, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("bob", 199, NOW - 1000);

    const limitedConfig = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["Alice", "bob"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };

    const payload = makePayload(217, "other-sender");
    const addedLabels: string[] = [];
    const removedReviewers: string[][] = [];
    const comments: string[] = [];
    await processCommand(
      payload,
      "alice",
      "assign to next reviewer",
      stateClient,
      limitedConfig,
      {
        nowMs: NOW,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removedReviewers.push(reviewers);
        },
        addLabelsFn: async (_pr, labels) => {
          addedLabels.push(...labels);
        },
        removeLabelFn: async () => {},
      }
    );

    assert.deepEqual(removedReviewers, [["alice"]]);
    assert.equal(
      stateClient.reviewerAssignments.getRecentCount("alice", 10, NOW),
      0
    );
    // Go still has other-reviewer assigned, so pending-review-queue is not added,
    // and an explicit acknowledgement comment is posted.
    assert.deepEqual(addedLabels, []);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("Removed `alice`"));
    const saved = await stateClient.getPrState(217);
    assert.deepEqual(saved.reviewersAssignedForLabels, { Go: "other-reviewer" });
    assert.equal(saved.queuedAt, 0);
  });

  it("honors needsCommitter on assign set of reviewers after a queued committer opt-out", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      218: {
        reviewersAssignedForLabels: {},
        committerAssigned: false,
        needsCommitter: true,
        optedOutReviewers: ["committer1"],
        queuedAt: NOW - 1000,
      },
    });
    const config = {
      ...fakeReviewerConfig,
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["committer1", "prior-approver", "non-committer", "committer2"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      }),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 2,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const requested: string[][] = [];

    await processCommand(
      makePayload(218, "committer1"),
      "committer1",
      "assign set of reviewers",
      stateClient,
      config,
      {
        nowMs: NOW,
        isAuthorizedActorFn: async () => true,
        isCommitterFn: async (u) => u === "committer1" || u === "committer2",
        approvedByFn: async () => ["prior-approver"],
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
        removeLabelFn: async () => {},
        nextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(requested, [["committer2"]]);
    const saved = await stateClient.getPrState(218);
    assert.equal(saved.committerAssigned, true);
    assert.equal(saved.needsCommitter, false);
  });

  it("excludes prior committer approver on assign to next reviewer and uses committer wording when queueing", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      219: {
        reviewersAssignedForLabels: { Python: "non-committer1" },
        committerAssigned: true,
      },
    });
    const config = {
      ...fakeReviewerConfig,
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["non-committer1", "committer-approver", "bob"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 2,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const requested: string[][] = [];
    await processCommand(
      makePayload(219, "non-committer1"),
      "non-committer1",
      "assign to next reviewer",
      stateClient,
      config,
      {
        nowMs: NOW,
        isCommitterFn: async (u) => u === "committer-approver",
        approvedByFn: async () => ["committer-approver"],
        addPrCommentFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        requestPrReviewersFn: async (_pr, reviewers) => {
          requested.push(reviewers);
        },
        nextActionReviewersFn: async () => {},
      }
    );
    // committer-approver already approved so committer requirement is satisfied and they are excluded; picks bob.
    assert.deepEqual(requested, [["bob"]]);

    // When a committer opts out and all remaining committers are capped, queue comment says "All configured committers".
    const stateClient2 = new FakeStateClient({
      220: {
        reviewersAssignedForLabels: { Python: "committer1" },
        committerAssigned: true,
      },
    });
    stateClient2.reviewerAssignments.recordAssignment(
      "committer2",
      999,
      NOW - 1000
    );
    const comments2: string[] = [];
    await processCommand(
      makePayload(220, "committer1"),
      "committer1",
      "assign to next reviewer",
      stateClient2,
      {
        ...fakeReviewerConfig,
        getReviewersForLabel: (_label: string, exclude: string[]) =>
          ["committer1", "committer2"].filter((r) => !exclude.includes(r)),
        getFallbackReviewers: () => [],
        getRateLimitConfig: () => ({
          maxReviewsPerWindow: 1,
          windowDays: 10,
          reviewerOverrides: {},
        }),
      },
      {
        nowMs: NOW,
        isCommitterFn: async (u) => u === "committer1" || u === "committer2",
        approvedByFn: async () => [],
        addPrCommentFn: async (_pr, body) => {
          comments2.push(body);
        },
        removeRequestedReviewersFn: async () => {},
        addLabelsFn: async () => {},
        removeLabelFn: async () => {},
      }
    );
    assert.equal(comments2.length, 1);
    assert(comments2[0].includes("All configured committers"));
  });

  it("preserves pending-review-queue when a non-committer opts out on a needsCommitter PR unless replacement is a committer", async function () {
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    const T1 = NOW - 3600 * 1000;
    const stateClient = new FakeStateClient({
      221: {
        reviewersAssignedForLabels: { Go: "alice", Python: "bob" },
        committerAssigned: false,
        needsCommitter: true,
        queuedAt: T1,
        commentedAboutQueue: true,
      },
    });
    const removedLabels: string[] = [];
    const payload = makePayload(221, "bob");
    payload.issue.labels = [
      { name: "Go" },
      { name: "Python" },
      { name: "pending-review-queue" },
    ];

    // Replacement carol is a non-committer -> queue metadata must be preserved.
    await processCommand(
      payload,
      "bob",
      "assign to next reviewer",
      stateClient,
      {
        ...fakeReviewerConfig,
        getReviewersForLabel: () => ["carol"],
        getFallbackReviewers: () => [],
      },
      {
        nowMs: NOW,
        isCommitterFn: async (u) => u === "committer-d",
        approvedByFn: async () => ["alice"],
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        removeLabelFn: async (_pr, label) => {
          removedLabels.push(label);
        },
        nextActionReviewersFn: async () => {},
      }
    );
    assert.deepEqual(removedLabels, []);
    const saved1 = await stateClient.getPrState(221);
    assert.equal(saved1.needsCommitter, true);
    assert.equal(saved1.committerAssigned, false);
    assert.equal(saved1.queuedAt, T1);
    assert.equal(saved1.commentedAboutQueue, true);

    // If carol then opts out and replacement committer-d IS a committer -> clears needsCommitter and queue.
    await processCommand(
      payload,
      "carol",
      "assign to next reviewer",
      stateClient,
      {
        ...fakeReviewerConfig,
        getReviewersForLabel: () => ["committer-d"],
        getFallbackReviewers: () => [],
      },
      {
        nowMs: NOW,
        isCommitterFn: async (u) => u === "committer-d",
        approvedByFn: async () => ["alice"],
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        removeLabelFn: async (_pr, label) => {
          removedLabels.push(label);
        },
        nextActionReviewersFn: async () => {},
      }
    );
    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    const saved2 = await stateClient.getPrState(221);
    assert.equal(saved2.needsCommitter, false);
    assert.equal(saved2.committerAssigned, true);
    assert.equal(saved2.queuedAt, 0);
    assert.equal(saved2.commentedAboutQueue, false);
  });

  it("checks other matching labels before fallbackReviewers on assign to next reviewer and moves the label key", async function () {
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    const stateClient = new FakeStateClient({
      222: {
        reviewersAssignedForLabels: { spanner: "nielm" },
      },
    });
    const requested: string[][] = [];
    const payload = makePayload(222, "nielm");
    payload.issue.labels = [{ name: "spanner" }, { name: "bigtable" }];

    await processCommand(
      payload,
      "nielm",
      "assign to next reviewer",
      stateClient,
      {
        ...fakeReviewerConfig,
        getReviewersForLabel: (label: string) =>
          label === "spanner" ? [] : ["igorbernstein2"],
        getOrderedReviewersForLabels: () => [
          { label: "spanner", reviewers: [] },
          { label: "bigtable", reviewers: ["igorbernstein2"] },
        ],
        getFallbackReviewers: () => ["fallback-committer"],
      },
      {
        nowMs: NOW,
        isCommitterFn: async () => false,
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async (_pr, revs) => {
          requested.push(revs);
        },
        removeRequestedReviewersFn: async () => {},
        nextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(requested, [["igorbernstein2"]]);
    const saved = await stateClient.getPrState(222);
    assert.deepEqual(saved.reviewersAssignedForLabels, {
      bigtable: "igorbernstein2",
    });
  });

  it("excludes prior approvers and uses committer wording when needsCommitter is true on assign to next reviewer", async function () {
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    const stateClient = new FakeStateClient({
      223: {
        reviewersAssignedForLabels: { Python: "bob" },
        committerAssigned: false,
        needsCommitter: true,
      },
    });
    stateClient.reviewerAssignments.recordAssignment(
      "capped-reviewer",
      999,
      NOW - 1000
    );
    const comments: string[] = [];
    const requested: string[][] = [];
    const payload = makePayload(223, "bob");
    payload.issue.labels = [{ name: "Python" }];

    await processCommand(
      payload,
      "bob",
      "assign to next reviewer",
      stateClient,
      {
        ...fakeReviewerConfig,
        getReviewersForLabel: (_label: string, exclusionList: string[]) =>
          ["alice", "capped-reviewer"].filter((r) => !exclusionList.includes(r)),
        getFallbackReviewers: () => [],
        getRateLimitConfig: () => ({
          maxReviewsPerWindow: 1,
          windowDays: 10,
          reviewerOverrides: {},
        }),
      },
      {
        nowMs: NOW,
        isCommitterFn: async () => false,
        approvedByFn: async () => ["alice"],
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, revs) => {
          requested.push(revs);
        },
        removeRequestedReviewersFn: async () => {},
        addLabelsFn: async () => {},
        removeLabelFn: async () => {},
      }
    );

    // alice was excluded because she already approved; no other reviewer exists, so PR queues with committer wording.
    assert.equal(requested.length, 0);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("All configured committers"));
    const saved223 = await stateClient.getPrState(223);
    assert.equal(saved223.bypassGatesForQueue, true);
  });

  it("allows assign set of reviewers on needsCommitter PRs with an existing non-committer and only requests/charges the new committer", async function () {
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    const stateClient = new FakeStateClient({
      224: {
        reviewersAssignedForLabels: { Go: "alice" },
        committerAssigned: false,
        needsCommitter: true,
        queuedAt: NOW - 1000,
      },
    });
    const requested: string[][] = [];
    const comments: string[] = [];
    const payload = makePayload(224, "committer1");
    payload.issue.labels = [{ name: "Python" }, { name: "pending-review-queue" }];

    await processCommand(
      payload,
      "committer1",
      "assign set of reviewers",
      stateClient,
      {
        ...fakeReviewerConfig,
        getOrderedReviewersForLabels: (_labels: any, exclusionList: string[]) => [
          {
            label: "Python",
            reviewers: ["alice", "committer2"].filter(
              (r) => !exclusionList.includes(r)
            ),
          },
        ],
        getFallbackReviewers: () => [],
      },
      {
        nowMs: NOW,
        isAuthorizedActorFn: async () => true,
        isCommitterFn: async (u) => u.startsWith("committer"),
        approvedByFn: async () => ["alice"],
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        requestPrReviewersFn: async (_pr, revs) => {
          requested.push(revs);
        },
        removeLabelFn: async () => {},
        nextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(requested, [["committer2"]]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("@committer2"));
    assert.equal(stateClient.reviewerAssignments.getRecentCount("committer2", 10, NOW), 1);
    assert.equal(stateClient.reviewerAssignments.getRecentCount("alice", 10, NOW), 0);
    const saved224 = await stateClient.getPrState(224);
    assert.equal(saved224.committerAssigned, true);
    assert.equal(saved224.needsCommitter, false);
    assert.equal(saved224.queuedAt, 0);
  });

  it("searches occupied area labels on committer opt-out without clobbering active non-approving reviewers", async function () {
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    const stateClient = new FakeStateClient({
      225: {
        reviewersAssignedForLabels: {
          Go: "non-committer-a",
          "no-matching-label": "committer1",
        },
        committerAssigned: true,
      },
    });
    const requested: string[][] = [];
    const payload = makePayload(225, "committer1");
    payload.issue.labels = [{ name: "Go" }];

    await processCommand(
      payload,
      "committer1",
      "assign to next reviewer",
      stateClient,
      {
        ...fakeReviewerConfig,
        getReviewersForLabel: () => [],
        getOrderedReviewersForLabels: (_labels: any, exclusionList: string[]) => [
          {
            label: "Go",
            reviewers: ["go-committer"].filter(
              (r) => !exclusionList.includes(r)
            ),
          },
        ],
        getFallbackReviewers: () => ["fallback-committer"],
      },
      {
        nowMs: NOW,
        isCommitterFn: async (u) =>
          u === "committer1" || u === "go-committer" || u === "fallback-committer",
        approvedByFn: async () => [],
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async (_pr, revs) => {
          requested.push(revs);
        },
        removeRequestedReviewersFn: async () => {},
        nextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(requested, [["go-committer"]]);
    const saved = await stateClient.getPrState(225);
    assert.equal(saved.reviewersAssignedForLabels.Go, "non-committer-a");
    assert.equal(
      saved.reviewersAssignedForLabels["no-matching-label"],
      "go-committer"
    );
    assert.equal(saved.committerAssigned, true);
  });
});

export {};
