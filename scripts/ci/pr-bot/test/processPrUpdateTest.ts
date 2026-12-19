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
const {
  clearPendingQueueState,
  clearStaleReviewedByGeminiLabel,
  handleReadyForReview,
  handleReviewRequested,
  recordManualReviewRequest,
} = require("../processPrUpdate");

class FakeStateClient {
  public states: Map<number, any> = new Map();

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
}

describe("processPrUpdate queue handling", function () {
  it("clearPendingQueueState removes pending-review-queue label and resets queue metadata", async function () {
    const stateClient = new FakeStateClient({
      601: { queuedAt: 123456789, commentedAboutQueue: true },
    });
    const removedLabels: string[] = [];
    const pull = {
      number: 601,
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
    };

    await clearPendingQueueState(pull, stateClient, async (_pr, label) => {
      removedLabels.push(label);
    });

    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    assert.deepEqual(pull.labels, [{ name: "Python" }]);
    const saved = await stateClient.getPrState(601);
    assert.equal(saved.queuedAt, 0);
    assert.equal(saved.commentedAboutQueue, false);
  });

  it("handleReadyForReview defers to prioritized sweep when open non-draft PRs are waiting in pending-review-queue", async function () {
    const stateClient = new FakeStateClient({});
    let processPullCalled = false;
    let seenQuery = "";
    const pull = {
      number: 602,
      draft: false,
      labels: [{ name: "Python" }],
      requested_reviewers: [],
    };
    const mockClient = {
      rest: {
        search: {
          issuesAndPullRequests: async ({ q }: { q: string }) => {
            seenQuery = q;
            return { data: { total_count: 1, items: [{ number: 599 }] } };
          },
        },
      },
    };

    await handleReadyForReview({}, pull, {}, stateClient, {
      githubClient: mockClient,
      processPullFn: async () => {
        processPullCalled = true;
      },
    });

    assert.equal(processPullCalled, false);
    assert(seenQuery.includes("is:pr is:open is:unmerged -is:draft"));
    assert(seenQuery.includes('label:"pending-review-queue"'));
  });

  it("handleReadyForReview processes PR immediately when no non-draft PRs are in pending-review-queue", async function () {
    const stateClient = new FakeStateClient({});
    let processPullCalled = false;
    const pull = {
      number: 603,
      draft: false,
      labels: [{ name: "Python" }],
      requested_reviewers: [],
    };
    const mockClient = {
      rest: {
        search: {
          issuesAndPullRequests: async () => ({
            data: { total_count: 0, items: [] },
          }),
        },
      },
    };

    await handleReadyForReview({}, pull, {}, stateClient, {
      githubClient: mockClient,
      processPullFn: async () => {
        processPullCalled = true;
      },
    });

    assert.equal(processPullCalled, true);
  });

  it("recordManualReviewRequest stamps reviewersAssignedAt when recording the first reviewer", async function () {
    const NOW = Date.parse("2026-12-16T12:00:00Z");
    const stateClient = new FakeStateClient({});
    const pull = {
      number: 604,
      user: { login: "author1" },
      labels: [{ name: "Python" }],
    };
    const fakeReviewerConfig = {
      getReviewersForLabels: () => ({ Python: ["alice"] }),
    };

    await recordManualReviewRequest(
      pull,
      { login: "alice" },
      fakeReviewerConfig,
      stateClient,
      NOW
    );

    const saved = await stateClient.getPrState(604);
    assert.equal(saved.reviewersAssignedForLabels["Python"], "alice");
    assert.equal(saved.reviewersAssignedAt, NOW);
  });

  it("handleReadyForReview fails closed and defers when Search API throws a rate-limit error", async function () {
    const stateClient = new FakeStateClient({});
    let processPullCalled = false;
    const pull = {
      number: 605,
      draft: false,
      labels: [{ name: "Python" }],
      requested_reviewers: [],
    };
    const mockClient = {
      rest: {
        search: {
          issuesAndPullRequests: async () => {
            throw Object.assign(new Error("API rate limit exceeded"), {
              status: 403,
            });
          },
        },
      },
    };

    await handleReadyForReview({}, pull, {}, stateClient, {
      githubClient: mockClient,
      processPullFn: async () => {
        processPullCalled = true;
      },
    });

    assert.equal(processPullCalled, false);
  });

  it("handleReviewRequested does not clear pending-review-queue when requestedReviewer is undefined and no reviewers are assigned", async function () {
    const stateClient = new FakeStateClient({
      606: { queuedAt: 123456789, commentedAboutQueue: true },
    });
    let cleared = false;
    let shifted = false;
    const pull = {
      number: 606,
      user: { login: "author1" },
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
      requested_reviewers: [],
    };

    await handleReviewRequested({}, pull, undefined, {}, stateClient, {
      clearPendingQueueStateFn: async () => {
        cleared = true;
      },
      setNextActionReviewersFn: async () => {
        shifted = true;
      },
    });

    assert.equal(cleared, false);
    assert.equal(shifted, false);
    assert.equal((await stateClient.getPrState(606)).queuedAt, 123456789);
  });

  it("handleReviewRequested preserves needsCommitter queue state on non-committer or team requests and clears it when a committer is requested", async function () {
    const stateClient = new FakeStateClient({
      607: {
        reviewersAssignedForLabels: { Python: "non-committer-a" },
        committerAssigned: false,
        needsCommitter: true,
        queuedAt: 123456789,
        commentedAboutQueue: true,
      },
    });
    const fakeConfig = {
      getReviewersForLabels: () => ({ Python: ["non-committer-a", "committer1"] }),
    };
    let clearedCount = 0;
    const pull = {
      number: 607,
      user: { login: "ext-author" },
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
      requested_reviewers: [{ login: "non-committer-b", type: "User" }],
    };

    // Team review request (requestedReviewer === undefined) must NOT clear queue even when alice is assigned.
    await handleReviewRequested({}, pull, undefined, fakeConfig, stateClient, {
      isCommitterFn: async (u) => u === "committer1",
      clearPendingQueueStateFn: async () => {
        clearedCount += 1;
      },
      setNextActionReviewersFn: async () => {},
    });
    assert.equal(clearedCount, 0);

    // Non-committer manual request must NOT clear needsCommitter queue state.
    await handleReviewRequested(
      {},
      pull,
      { login: "non-committer-b", type: "User" },
      fakeConfig,
      stateClient,
      {
        isCommitterFn: async (u) => u === "committer1",
        clearPendingQueueStateFn: async () => {
          clearedCount += 1;
        },
        setNextActionReviewersFn: async () => {},
      }
    );
    assert.equal(clearedCount, 0);
    assert.equal((await stateClient.getPrState(607)).needsCommitter, true);

    // Committer manual request satisfies needsCommitter and clears queue state.
    await handleReviewRequested(
      {},
      pull,
      { login: "committer1", type: "User" },
      fakeConfig,
      stateClient,
      {
        isCommitterFn: async (u) => u === "committer1",
        clearPendingQueueStateFn: async () => {
          clearedCount += 1;
        },
        setNextActionReviewersFn: async () => {},
      }
    );
    assert.equal(clearedCount, 1);
    const saved = await stateClient.getPrState(607);
    assert.equal(saved.committerAssigned, true);
    assert.equal(saved.needsCommitter, false);
    assert.equal(saved.reviewersAssignedForLabels.Python, "non-committer-a");
    assert(saved.getLabelForReviewer("committer1"));
  });

  it("does not add a duplicate label entry when re-requesting an already-assigned reviewer on a multi-label PR", async function () {
    const stateClient = new FakeStateClient({
      608: {
        reviewersAssignedForLabels: { Java: "java-rev" },
      },
    });
    const multiLabelConfig = {
      getReviewersForLabels: () => ({ spanner: ["nielm"] }),
    };
    const pull = {
      number: 608,
      user: { login: "author1" },
      labels: [{ name: "spanner" }, { name: "Java" }],
      requested_reviewers: [{ login: "java-rev", type: "User" }],
    };

    await handleReviewRequested(
      {},
      pull,
      { login: "java-rev", type: "User" },
      multiLabelConfig,
      stateClient,
      {
        clearPendingQueueStateFn: async () => {},
        setNextActionReviewersFn: async () => {},
      }
    );
    const saved = await stateClient.getPrState(608);
    assert.deepEqual(saved.reviewersAssignedForLabels, { Java: "java-rev" });
  });
});

describe("clearStaleReviewedByGeminiLabel", function () {
  it("removes stale reviewed-by-gemini on open non-draft PRs without ready-for-human", async function () {
    const removed: [number, string][] = [];
    const pull = {
      number: 501,
      state: "open",
      draft: false,
      labels: [{ name: "Python" }, { name: "reviewed-by-gemini" }],
    };

    const result = await clearStaleReviewedByGeminiLabel(
      pull,
      async (prNum: number, label: string) => {
        removed.push([prNum, label]);
      }
    );

    assert.equal(result, true);
    assert.deepEqual(removed, [[501, "reviewed-by-gemini"]]);
    assert.deepEqual(pull.labels, [{ name: "Python" }]);
  });

  it("preserves reviewed-by-gemini when ready-for-human is already present", async function () {
    const removed: [number, string][] = [];
    const pull = {
      number: 502,
      state: "open",
      draft: false,
      labels: [
        { name: "Python" },
        { name: "reviewed-by-gemini" },
        { name: "ready-for-human" },
      ],
    };

    const result = await clearStaleReviewedByGeminiLabel(
      pull,
      async (prNum: number, label: string) => {
        removed.push([prNum, label]);
      }
    );

    assert.equal(result, false);
    assert.deepEqual(removed, []);
    assert.equal(pull.labels.length, 3);
  });

  it("skips draft or non-open PRs without mutating labels", async function () {
    const removed: [number, string][] = [];
    const draftPull = {
      number: 503,
      state: "open",
      draft: true,
      labels: [{ name: "reviewed-by-gemini" }],
    };
    const closedPull = {
      number: 504,
      state: "closed",
      draft: false,
      labels: [{ name: "reviewed-by-gemini" }],
    };

    assert.equal(
      await clearStaleReviewedByGeminiLabel(
        draftPull,
        async (prNum: number, label: string) => {
          removed.push([prNum, label]);
        }
      ),
      false
    );
    assert.equal(
      await clearStaleReviewedByGeminiLabel(
        closedPull,
        async (prNum: number, label: string) => {
          removed.push([prNum, label]);
        }
      ),
      false
    );
    assert.deepEqual(removed, []);
    assert.equal(draftPull.labels.length, 1);
    assert.equal(closedPull.labels.length, 1);
  });

  it("filters in-memory labels on 404 but preserves them on non-404 errors", async function () {
    const pull404 = {
      number: 505,
      state: "open",
      draft: false,
      labels: [{ name: "Python" }, { name: "reviewed-by-gemini" }],
    };
    const res404 = await clearStaleReviewedByGeminiLabel(pull404, async () => {
      const err: any = new Error("Not Found");
      err.status = 404;
      throw err;
    });
    assert.equal(res404, true);
    assert.deepEqual(pull404.labels, [{ name: "Python" }]);

    const pull500 = {
      number: 506,
      state: "open",
      draft: false,
      labels: [{ name: "Python" }, { name: "reviewed-by-gemini" }],
    };
    const res500 = await clearStaleReviewedByGeminiLabel(pull500, async () => {
      const err: any = new Error("Internal Server Error");
      err.status = 500;
      throw err;
    });
    assert.equal(res500, false);
    assert.deepEqual(pull500.labels, [
      { name: "Python" },
      { name: "reviewed-by-gemini" },
    ]);
  });
});

export {};
