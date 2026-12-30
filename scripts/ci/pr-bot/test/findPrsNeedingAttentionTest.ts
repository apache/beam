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
const { processPull } = require("../findPrsNeedingAttention");

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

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
    return this.labelStates.get(label) || new ReviewersForLabel(label, {});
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

describe("findPrsNeedingAttention", function () {
  // Thursday so two weekdays ago is Tuesday (48 hours).
  const NOW = Date.parse("2026-12-17T12:00:00Z");

  function makeConfig(maxReviewsPerWindow: number = 2) {
    return {
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["alice", "committer1", "committer2", "opted-out-committer"].filter(
          (r) => !exclude.includes(r)
        ),
      }),
      getFallbackReviewers: (exclude: string[]) =>
        ["fallback-committer"].filter((r) => !exclude.includes(r)),
      getRateLimitConfig: () => ({
        maxReviewsPerWindow,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
  }

  it("skips unassigned pending-review-queue PRs", async function () {
    const stateClient = new FakeStateClient({});
    const addedLabels: string[] = [];
    const comments: string[] = [];
    let slowReviewChecked = false;

    const pull = {
      number: 501,
      draft: false,
      user: { login: "author1", type: "User" },
      labels: [
        { name: "Python" },
        { name: "pending-review-queue" },
        { name: "Next Action: Reviewers" },
      ],
      requested_reviewers: [{ login: "gemini-code-assist[bot]", type: "Bot" }],
      created_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
      updated_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
    };

    await processPull(pull, makeConfig(), stateClient, stateClient.reviewerAssignments, {
      nowMs: NOW,
      isSlowReviewFn: async () => {
        slowReviewChecked = true;
        return true;
      },
      addPrCommentFn: async (_pr, body) => {
        comments.push(body);
      },
      addLabelsFn: async (_pr, labels) => {
        addedLabels.push(...labels);
      },
    });

    assert.equal(slowReviewChecked, false);
    assert.deepEqual(addedLabels, []);
    assert.deepEqual(comments, []);
  });

  it("flags slow review when pending-review-queue is present alongside an assigned human reviewer", async function () {
    const stateClient = new FakeStateClient({
      502: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    const addedLabels: string[] = [];
    const comments: string[] = [];

    const pull = {
      number: 502,
      draft: false,
      user: { login: "author1", type: "User" },
      labels: [
        { name: "Python" },
        { name: "pending-review-queue" },
        { name: "Next Action: Reviewers" },
      ],
      requested_reviewers: [
        { login: "alice", type: "User" },
        { login: "gemini-code-assist[bot]", type: "Bot" },
      ],
      created_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
      updated_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
    };

    await processPull(pull, makeConfig(), stateClient, stateClient.reviewerAssignments, {
      nowMs: NOW,
      isSlowReviewFn: async () => true,
      addPrCommentFn: async (_pr, body) => {
        comments.push(body);
      },
      addLabelsFn: async (_pr, labels) => {
        addedLabels.push(...labels);
      },
    });

    assert.deepEqual(addedLabels, ["slow-review"]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("@alice"));
    assert(!comments[0].includes("gemini-code-assist"));
  });

  it("defers slow-review reassignment and preserves slow-review label when all committers are capped", async function () {
    const stateClient = new FakeStateClient({
      503: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    stateClient.reviewerAssignments.recordAssignment("committer1", 900, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("committer2", 901, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("opted-out-committer", 902, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("fallback-committer", 903, NOW - 1000);

    const addedLabels: string[] = [];
    const removedLabels: string[] = [];
    const requested: string[][] = [];
    const comments: string[] = [];

    const pull = {
      number: 503,
      draft: false,
      user: { login: "author1", type: "User" },
      labels: [
        { name: "Python" },
        { name: "slow-review" },
        { name: "Next Action: Reviewers" },
      ],
      requested_reviewers: [{ login: "alice", type: "User" }],
      created_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
      updated_at: new Date(NOW - 4 * ONE_DAY_MS).toISOString(),
    };

    await processPull(pull, makeConfig(1), stateClient, stateClient.reviewerAssignments, {
      nowMs: NOW,
      isCommitterFn: async (u) => u !== "alice",
      addPrCommentFn: async (_pr, body) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr, reviewers) => {
        requested.push(reviewers);
      },
      addLabelsFn: async (_pr, labels) => {
        addedLabels.push(...labels);
      },
      removeLabelFn: async (_pr, labelName) => {
        removedLabels.push(labelName);
      },
    });

    assert.deepEqual(requested, []);
    assert.deepEqual(removedLabels, []);
    assert.deepEqual(addedLabels, []);
    assert.deepEqual(comments, []);
    assert.equal(
      (await stateClient.getPrState(503)).reviewersAssignedForLabels["Python"],
      "alice"
    );
  });

  it("reassigns slow-review PR to lowest-count eligible committer, excludes opted-out reviewers, and updates labels", async function () {
    const stateClient = new FakeStateClient({
      504: {
        reviewersAssignedForLabels: { Python: "alice" },
        optedOutReviewers: ["opted-out-committer"],
      },
    });
    // committer1 has 1 assignment; committer2 has 0; opted-out-committer is excluded.
    stateClient.reviewerAssignments.recordAssignment("committer1", 900, NOW - 1000);

    const addedLabels: string[] = [];
    const removedLabels: string[] = [];
    const requested: string[][] = [];
    const comments: string[] = [];

    const pull = {
      number: 504,
      draft: false,
      user: { login: "author1", type: "User" },
      labels: [
        { name: "Python" },
        { name: "slow-review" },
        { name: "Next Action: Reviewers" },
      ],
      requested_reviewers: [{ login: "alice", type: "User" }],
      created_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
      updated_at: new Date(NOW - 4 * ONE_DAY_MS).toISOString(),
    };

    await processPull(pull, makeConfig(2), stateClient, stateClient.reviewerAssignments, {
      nowMs: NOW,
      isCommitterFn: async (u) => u !== "alice",
      addPrCommentFn: async (_pr, body) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr, reviewers) => {
        requested.push(reviewers);
      },
      addLabelsFn: async (_pr, labels) => {
        addedLabels.push(...labels);
      },
      removeLabelFn: async (_pr, labelName) => {
        removedLabels.push(labelName);
      },
    });

    assert.deepEqual(requested, [["committer2"]]);
    assert.deepEqual(removedLabels, ["slow-review"]);
    assert.deepEqual(addedLabels, ["reassigned-reviewers"]);
    assert.equal(comments.length, 1);
    assert.equal(
      stateClient.reviewerAssignments.getRecentCount("committer2", 10, NOW),
      1
    );
    const saved = await stateClient.getPrState(504);
    assert.equal(saved.reviewersAssignedForLabels["Python"], "committer2");
    assert.equal(saved.committerAssigned, true);
  });

  it("clears pending-review-queue and shifts Next Action to Author for draft PRs carrying queue label", async function () {
    const stateClient = new FakeStateClient({
      505: { queuedAt: NOW - 1000, commentedAboutQueue: true },
    });
    const removedLabels: string[] = [];
    let nextActionAuthorCalled = false;

    const pull = {
      number: 505,
      draft: true,
      user: { login: "author1", type: "User" },
      labels: [
        { name: "Python" },
        { name: "pending-review-queue" },
        { name: "Next Action: Reviewers" },
      ],
      requested_reviewers: [],
      created_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
      updated_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
    };

    await processPull(pull, makeConfig(), stateClient, stateClient.reviewerAssignments, {
      nowMs: NOW,
      removeLabelFn: async (_pr, labelName) => {
        removedLabels.push(labelName);
      },
      nextActionAuthorFn: async () => {
        nextActionAuthorCalled = true;
      },
    });

    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    assert.equal(nextActionAuthorCalled, true);
    const saved = await stateClient.getPrState(505);
    assert.equal(saved.queuedAt, 0);
    assert.equal(saved.commentedAboutQueue, false);
    assert.equal(saved.nextAction, "Author");
  });

  it("skips slow-review flagging when a PR is queued waiting for committer capacity", async function () {
    const stateClient = new FakeStateClient({
      506: {
        reviewersAssignedForLabels: { Python: "non-committer" },
        committerAssigned: false,
        needsCommitter: true,
        queuedAt: NOW - 8 * ONE_DAY_MS,
      },
    });
    let slowReviewChecked = false;
    const pull = {
      number: 506,
      draft: false,
      user: { login: "author1", type: "User" },
      labels: [{ name: "Python" }, { name: "Next Action: Reviewers" }],
      requested_reviewers: [{ login: "non-committer", type: "User" }],
      created_at: new Date(NOW - 10 * ONE_DAY_MS).toISOString(),
      updated_at: new Date(NOW - 8 * ONE_DAY_MS).toISOString(),
    };

    await processPull(pull, makeConfig(), stateClient, stateClient.reviewerAssignments, {
      nowMs: NOW,
      isSlowReviewFn: async () => {
        slowReviewChecked = true;
        return true;
      },
    });

    assert.equal(slowReviewChecked, false);
  });
});

export {};
