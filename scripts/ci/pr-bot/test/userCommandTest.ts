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
      undefined,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );

    assert.equal(processed, true);
    const saved = await stateClient.getPrState(201);
    assert.equal(saved.stopReviewerNotifications, false);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("limited to Beam committers and trusted contributors"));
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
      undefined,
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

    assert.equal(processedRestart, true);
    assert.deepEqual(requested, []);
    assert.equal(
      (await stateClient.getPrState(202)).stopReviewerNotifications,
      true
    );

    const stateClient2 = new FakeStateClient({});
    const processedStop = await processCommand(
      makePayload(203, "external-author"),
      "external-author",
      "stop reviewer notifications",
      stateClient2,
      fakeReviewerConfig,
      undefined,
      {
        isAuthorizedActorFn: async () => false,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
      }
    );

    assert.equal(processedStop, true);
    assert.equal(
      (await stateClient2.getPrState(203)).stopReviewerNotifications,
      false
    );
    assert.equal(comments.length, 2);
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
      undefined,
      {
        isAuthorizedActorFn: async (u) =>
          fakeReviewerConfig.isTrustedContributor(u),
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
      undefined,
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
  });

  it("ignores commands from bot accounts including github-actions[bot]", async function () {
    const stateClient = new FakeStateClient({});
    const processed = await processCommand(
      makePayload(205, "github-actions[bot]"),
      "github-actions[bot]",
      "Assigning reviewers:\n\nR: @alice for label Python.",
      stateClient,
      fakeReviewerConfig,
      undefined,
      {
        isAuthorizedActorFn: async () => true,
      }
    );
    assert.equal(processed, false);
    assert.equal(
      (await stateClient.getPrState(205)).stopReviewerNotifications,
      false
    );
  });

  it("refunds opting-out reviewer quota on assign to next reviewer and respects cap", async function () {
    const NOW = Date.parse("2026-12-10T12:00:00Z");
    const stateClient = new FakeStateClient({
      206: { reviewersAssignedForLabels: { Python: "alice" } },
    });
    stateClient.reviewerAssignments.recordAssignment("alice", 206, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("bob", 199, NOW - 1000);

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

    const addedLabels: string[] = [];
    const comments: string[] = [];
    await processCommand(
      makePayload(206, "alice"),
      "alice",
      "assign to next reviewer",
      stateClient,
      limitedConfig,
      undefined,
      {
        nowMs: NOW,
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        addLabelsFn: async (_pr, labels) => {
          addedLabels.push(...labels);
        },
      }
    );

    // alice's quota slot for PR 206 is refunded; bob is already at 1/1 cap so PR queues.
    assert.equal(
      stateClient.reviewerAssignments.getRecentCount("alice", 10, NOW),
      0
    );
    assert.deepEqual(addedLabels, ["pending-review-queue"]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("pending-review-queue"));
  });
});

export {};
