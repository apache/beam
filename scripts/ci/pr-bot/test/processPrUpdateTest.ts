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
const { handleReviewRequested } = require("../processPrUpdate");

class FakeStateClient {
  public states: Map<number, any> = new Map();
  public writeCount = 0;

  constructor(initialStates: Record<number, any> = {}) {
    for (const [k, v] of Object.entries(initialStates)) {
      this.states.set(Number(k), new Pr(v));
    }
  }

  async getPrState(prNumber: number) {
    return new Pr(this.states.get(prNumber) || {});
  }

  async writePrState(prNumber: number, newState: any) {
    this.writeCount += 1;
    this.states.set(prNumber, new Pr(newState));
  }
}

function makeFakeGitHubClient(events: any[] = [], reviews: any[] = []) {
  return {
    rest: {
      issues: {
        listEvents: "listEvents",
      },
      pulls: {
        listReviews: "listReviews",
      },
    },
    paginate: async (endpoint: any) =>
      endpoint === "listReviews" ? reviews : events,
  };
}

function makeFakeReviewerConfig(labelMap: Record<string, string[]> = {}) {
  return {
    getReviewersForLabels: () => labelMap,
  };
}

describe("processPrUpdate handleReviewRequested", function () {
  it("auto-unassigns direct reviewer request from non-committer and comments once", async function () {
    const stateClient = new FakeStateClient({});
    const removed: string[][] = [];
    const comments: string[] = [];
    let shiftedToReviewers = false;
    const pull = {
      number: 501,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "python" }],
      requested_reviewers: [{ login: "committer1", type: "User" }],
    };
    const events = [
      {
        id: 1,
        event: "review_requested",
        requested_reviewer: { login: "committer1", type: "User" },
        review_requester: { login: "ext-author", type: "User" },
      },
    ];

    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["committer1"] }),
      {
        githubClient: makeFakeGitHubClient(events),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "committer1",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        addPrCommentFn: async (_num, body) => {
          comments.push(body);
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );

    assert.deepEqual(removed, [["committer1"]]);
    assert.equal(comments.length, 1);
    assert.ok(comments[0].includes("committer1"));
    assert.equal(shiftedToReviewers, false);
    assert.deepEqual(pull.requested_reviewers, []);
    const saved = await stateClient.getPrState(501);
    assert.equal(saved.commentedAboutDirectReviewerRequest, true);
    assert.deepEqual(saved.reviewersAssignedForLabels, {});

    // Second unauthorized direct request on the same PR removes silently without re-commenting.
    pull.requested_reviewers = [{ login: "committer2", type: "User" }];
    events.push({
      id: 2,
      event: "review_requested",
      requested_reviewer: { login: "committer2", type: "User" },
      review_requester: { login: "ext-author", type: "User" },
    });
    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["committer2"] }),
      {
        githubClient: makeFakeGitHubClient(events),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "committer2",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        addPrCommentFn: async (_num, body) => {
          comments.push(body);
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );
    assert.deepEqual(removed, [["committer1"], ["committer2"]]);
    assert.equal(comments.length, 1);
  });

  it("allows direct reviewer request from committer or trusted contributor", async function () {
    const stateClient = new FakeStateClient({});
    const removed: string[][] = [];
    let shiftedToReviewers = false;
    const pull = {
      number: 502,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "java" }],
      requested_reviewers: [{ login: "committer2", type: "User" }],
    };
    const events = [
      {
        id: 10,
        event: "review_requested",
        requested_reviewer: { login: "committer2", type: "User" },
        review_requester: { login: "trusted-dev", type: "User" },
      },
    ];

    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ java: ["committer2"] }),
      {
        githubClient: makeFakeGitHubClient(events),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "committer2",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async (u) => u === "trusted-dev",
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        addPrCommentFn: async () => {
          throw new Error("Should not comment on authorized request");
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );

    assert.deepEqual(removed, []);
    assert.equal(shiftedToReviewers, true);
    const saved = await stateClient.getPrState(502);
    assert.equal(saved.reviewersAssignedForLabels["java"], "committer2");
  });

  it("allows external author to re-request review from an already-assigned reviewer", async function () {
    const stateClient = new FakeStateClient({
      503: {
        reviewersAssignedForLabels: { python: "alice" },
        nextAction: "Author",
      },
    });
    const removed: string[][] = [];
    let shiftedToReviewers = false;
    let paginateCalled = false;
    const pull = {
      number: 503,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "python" }],
      requested_reviewers: [{ login: "alice", type: "User" }],
    };

    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["alice"] }),
      {
        githubClient: {
          rest: { issues: { listEvents: "listEvents" } },
          paginate: async () => {
            paginateCalled = true;
            return [];
          },
        },
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "alice",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );

    assert.equal(paginateCalled, false);
    assert.deepEqual(removed, []);
    assert.equal(shiftedToReviewers, true);
  });

  it("allows bot-originated requests and ignores bot reviewers", async function () {
    const stateClient = new FakeStateClient({});
    const removed: string[][] = [];
    let shiftedToReviewers = false;
    const pull = {
      number: 504,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "go" }],
      requested_reviewers: [
        { login: "gemini-code-assist[bot]", type: "Bot" },
        { login: "go-reviewer", type: "User" },
      ],
    };

    // Bot reviewer ignored
    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ go: ["go-reviewer"] }),
      {
        githubClient: makeFakeGitHubClient([]),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "gemini-code-assist[bot]",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "Bot",
        },
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );
    assert.deepEqual(removed, []);
    assert.equal(shiftedToReviewers, false);

    // Bot requester allowed
    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ go: ["go-reviewer"] }),
      {
        githubClient: makeFakeGitHubClient([
          {
            id: 20,
            event: "review_requested",
            requested_reviewer: { login: "go-reviewer", type: "User" },
            review_requester: { login: "github-actions[bot]", type: "Bot" },
          },
        ]),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "go-reviewer",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );
    assert.deepEqual(removed, []);
    assert.equal(shiftedToReviewers, true);
  });

  it("inspects pull.requested_reviewers on workflow_dispatch when PR_SIGNAL_REQUESTED_REVIEWER_LOGIN is absent", async function () {
    const stateClient = new FakeStateClient({});
    const removed: string[][] = [];
    const pull = {
      number: 505,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "python" }],
      requested_reviewers: [{ login: "committer1", type: "User" }],
    };

    await handleReviewRequested(
      {},
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["committer1"] }),
      {
        githubClient: makeFakeGitHubClient([
          {
            id: 30,
            event: "review_requested",
            requested_reviewer: { login: "committer1", type: "User" },
            review_requester: { login: "ext-author", type: "User" },
          },
        ]),
        env: {},
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        addPrCommentFn: async () => {},
        setNextActionReviewersFn: async () => {},
      }
    );

    assert.deepEqual(removed, [["committer1"]]);
  });

  it("allows external author to re-request a second reviewer previously requested by a committer", async function () {
    const stateClient = new FakeStateClient({
      506: {
        reviewersAssignedForLabels: { python: "alice" },
      },
    });
    const removed: string[][] = [];
    let shiftedToReviewers = false;
    const pull = {
      number: 506,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "python" }],
      requested_reviewers: [
        { login: "alice", type: "User" },
        { login: "bob", type: "User" },
      ],
    };
    const events = [
      {
        id: 40,
        event: "review_requested",
        requested_reviewer: { login: "bob", type: "User" },
        review_requester: { login: "committer1", type: "User" },
      },
      {
        id: 41,
        event: "review_requested",
        requested_reviewer: { login: "bob", type: "User" },
        review_requester: { login: "ext-author", type: "User" },
      },
    ];

    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["alice", "bob"] }),
      {
        githubClient: makeFakeGitHubClient(events),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "bob",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async (u) => u === "committer1",
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        addPrCommentFn: async () => {
          throw new Error("Should not comment on legitimate re-request");
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );

    assert.deepEqual(removed, []);
    assert.equal(shiftedToReviewers, true);
  });

  it("allows external author to re-request a spontaneous reviewer who already submitted a review", async function () {
    const stateClient = new FakeStateClient({});
    const removed: string[][] = [];
    let shiftedToReviewers = false;
    const pull = {
      number: 507,
      draft: false,
      user: { login: "ext-author" },
      labels: [{ name: "java" }],
      requested_reviewers: [{ login: "spontaneous-committer", type: "User" }],
    };
    const events = [
      {
        id: 50,
        event: "review_requested",
        requested_reviewer: { login: "spontaneous-committer", type: "User" },
        review_requester: { login: "ext-author", type: "User" },
      },
    ];
    const reviews = [
      {
        id: 500,
        user: { login: "spontaneous-committer", type: "User" },
        state: "COMMENTED",
      },
    ];

    await handleReviewRequested(
      { workflow_run: {} },
      pull,
      stateClient,
      makeFakeReviewerConfig({ java: ["spontaneous-committer"] }),
      {
        githubClient: makeFakeGitHubClient(events, reviews),
        env: {
          PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "spontaneous-committer",
          PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
        },
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_num, revs) => {
          removed.push(revs);
        },
        addPrCommentFn: async () => {
          throw new Error("Should not comment on spontaneous reviewer re-request");
        },
        setNextActionReviewersFn: async () => {
          shiftedToReviewers = true;
        },
      }
    );

    assert.deepEqual(removed, []);
    assert.equal(shiftedToReviewers, true);
  });
});

export {};
