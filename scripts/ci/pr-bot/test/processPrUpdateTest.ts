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
  reconcilePullUpdate,
  findOpenPullsByHeadSha,
  findRecentlyUpdatedOpenPulls,
} = require("../processPrUpdate");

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

function makeFakeGitHubClient(events: any[] = []) {
  return {
    rest: {
      issues: {
        listEvents: "listEvents",
      },
    },
    paginate: async () => events,
  };
}

function makeFakeReviewerConfig(labelMap: Record<string, string[]> = {}) {
  return {
    getReviewersForLabels: () => labelMap,
  };
}

describe("processPrUpdate reconciliation", function () {
  const NOW = Date.parse("2026-12-03T18:00:00Z");
  const SHA_1 = "1111111111111111111111111111111111111111";
  const SHA_2 = "2222222222222222222222222222222222222222";

  it("shifts attention to reviewers on head SHA change (synchronize)", async function () {
    const stateClient = new FakeStateClient({
      101: {
        reviewersAssignedForLabels: { python: "alice" },
        nextAction: "Author",
        lastHeadSha: SHA_1,
        lastProcessedEventId: 10,
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 101,
      draft: false,
      head: { sha: SHA_2 },
      user: { login: "author" },
      labels: [{ name: "Next Action: Author" }, { name: "python" }],
      requested_reviewers: [],
    };

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient([]),
      setNextActionReviewersFn: async (_p, _pull, _sc, tracking) => {
        calls.push(`reviewers:${tracking?.lastHeadSha}`);
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, [`reviewers:${SHA_2}`]);
  });

  it("shifts attention to author on convert_to_draft when PR is draft", async function () {
    const stateClient = new FakeStateClient({
      102: {
        reviewersAssignedForLabels: { java: "bob" },
        nextAction: "Reviewers",
        lastHeadSha: SHA_1,
        lastProcessedEventId: 10,
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 102,
      draft: true,
      head: { sha: SHA_1 },
      user: { login: "author" },
      labels: [{ name: "Next Action: Reviewers" }],
      requested_reviewers: [],
    };
    const events = [
      {
        id: 20,
        event: "convert_to_draft",
        created_at: "2026-12-03T17:55:00Z",
      },
    ];

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient(events),
      setNextActionReviewersFn: async () => {
        calls.push("reviewers");
      },
      setNextActionAuthorFn: async (_p, _pull, _sc, tracking) => {
        calls.push(`author:${tracking?.lastProcessedEventId}`);
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, ["author:20"]);
  });

  it("calls processPull on ready_for_review when no reviewers are assigned", async function () {
    const stateClient = new FakeStateClient({});
    const calls: string[] = [];
    const pull = {
      number: 103,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "author" },
      labels: [{ name: "rust" }],
      requested_reviewers: [],
    };
    const events = [
      {
        id: 30,
        event: "ready_for_review",
        created_at: "2026-12-03T17:58:00Z",
      },
    ];

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient(events),
      setNextActionReviewersFn: async () => {
        calls.push("reviewers");
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async (p) => {
        calls.push(`processPull:${p.number}`);
      },
    });

    assert.deepEqual(calls, ["processPull:103"]);
  });

  it("records human reviewer and shifts attention on review_requested by committer/trusted actor", async function () {
    const stateClient = new FakeStateClient({});
    const calls: string[] = [];
    const pull = {
      number: 104,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "external-author" },
      labels: [{ name: "python" }],
      requested_reviewers: [{ login: "carol", type: "User" }],
    };
    const events = [
      {
        id: 40,
        event: "review_requested",
        created_at: "2026-12-03T17:50:00Z",
        actor: { login: "committer1", type: "User" },
        requested_reviewer: { login: "dependabot[bot]", type: "Bot" },
      },
      {
        id: 41,
        event: "review_requested",
        created_at: "2026-12-03T17:51:00Z",
        actor: { login: "committer1", type: "User" },
        requested_reviewer: { login: "carol", type: "User" },
      },
    ];

    await reconcilePullUpdate(
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["carol"] }),
      {
        nowMs: NOW,
        githubClient: makeFakeGitHubClient(events),
        isAuthorizedActorFn: async (login) => login === "committer1",
        removeRequestedReviewersFn: async () => {
          calls.push("remove");
        },
        addPrCommentFn: async () => {
          calls.push("comment");
        },
        setNextActionReviewersFn: async (_p, _pull, _sc, tracking) => {
          calls.push(`reviewers:${tracking?.lastProcessedEventId}`);
        },
        setNextActionAuthorFn: async () => {
          calls.push("author");
        },
        processPullFn: async () => {
          calls.push("processPull");
        },
      }
    );

    const saved = await stateClient.getPrState(104);
    assert.equal(saved.reviewersAssignedForLabels["python"], "carol");
    assert.deepEqual(calls, ["reviewers:41"]);
  });

  it("auto-unassigns direct reviewer requests from non-committers and posts one-time notice", async function () {
    const stateClient = new FakeStateClient({});
    const removed: string[][] = [];
    const comments: string[] = [];
    const calls: string[] = [];
    const pull = {
      number: 110,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "external-author" },
      labels: [{ name: "python" }],
      requested_reviewers: [
        { login: "carol", type: "User" },
        { login: "dave", type: "User" },
      ],
    };
    const events = [
      {
        id: 42,
        event: "review_requested",
        created_at: "2026-12-03T17:51:00Z",
        actor: { login: "external-author", type: "User" },
        requested_reviewer: { login: "carol", type: "User" },
      },
      {
        id: 43,
        event: "review_requested",
        created_at: "2026-12-03T17:52:00Z",
        actor: { login: "external-author", type: "User" },
        requested_reviewer: { login: "dave", type: "User" },
      },
    ];

    await reconcilePullUpdate(
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["carol"] }),
      {
        nowMs: NOW,
        githubClient: makeFakeGitHubClient(events),
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removed.push(reviewers);
        },
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        setNextActionReviewersFn: async () => {
          calls.push("reviewers");
        },
        setNextActionAuthorFn: async () => {
          calls.push("author");
        },
        processPullFn: async () => {
          calls.push("processPull");
        },
      }
    );

    const saved = await stateClient.getPrState(110);
    assert.deepEqual(removed, [["carol", "dave"]]);
    assert.equal(comments.length, 1);
    assert.equal(saved.commentedAboutDirectReviewerRequest, true);
    assert.deepEqual(saved.reviewersAssignedForLabels, {});
    assert.deepEqual(pull.requested_reviewers, []);
    assert.deepEqual(calls, []);

    // A second unauthorized request later should still unassign without re-commenting.
    pull.requested_reviewers = [{ login: "eve", type: "User" }];
    const laterEvents = [
      ...events,
      {
        id: 44,
        event: "review_requested",
        created_at: "2026-12-03T18:05:00Z",
        actor: { login: "external-author", type: "User" },
        requested_reviewer: { login: "eve", type: "User" },
      },
    ];
    await reconcilePullUpdate(
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["eve"] }),
      {
        nowMs: NOW + 10 * 60 * 1000,
        githubClient: makeFakeGitHubClient(laterEvents),
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removed.push(reviewers);
        },
        addPrCommentFn: async (_pr, body) => {
          comments.push(body);
        },
        setNextActionReviewersFn: async () => {
          calls.push("reviewers");
        },
        setNextActionAuthorFn: async () => {
          calls.push("author");
        },
        processPullFn: async () => {
          calls.push("processPull");
        },
      }
    );

    assert.deepEqual(removed, [["carol", "dave"], ["eve"]]);
    assert.equal(comments.length, 1);
    assert.deepEqual(calls, []);
  });

  it("allows external author to re-request review from an already-assigned reviewer", async function () {
    const stateClient = new FakeStateClient({
      111: {
        reviewersAssignedForLabels: { python: "carol" },
        nextAction: "Author",
        lastHeadSha: SHA_1,
        lastProcessedEventId: 10,
      },
    });
    const removed: string[][] = [];
    const calls: string[] = [];
    const pull = {
      number: 111,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "external-author" },
      labels: [{ name: "python" }, { name: "Next Action: Author" }],
      requested_reviewers: [{ login: "carol", type: "User" }],
    };
    const events = [
      {
        id: 45,
        event: "review_requested",
        created_at: "2026-12-03T17:55:00Z",
        actor: { login: "external-author", type: "User" },
        requested_reviewer: { login: "carol", type: "User" },
      },
    ];

    await reconcilePullUpdate(
      pull,
      stateClient,
      makeFakeReviewerConfig({ python: ["carol"] }),
      {
        nowMs: NOW,
        githubClient: makeFakeGitHubClient(events),
        isAuthorizedActorFn: async () => false,
        removeRequestedReviewersFn: async (_pr, reviewers) => {
          removed.push(reviewers);
        },
        addPrCommentFn: async () => {
          calls.push("comment");
        },
        setNextActionReviewersFn: async (_p, _pull, _sc, tracking) => {
          calls.push(`reviewers:${tracking?.lastProcessedEventId}`);
        },
        setNextActionAuthorFn: async () => {
          calls.push("author");
        },
        processPullFn: async () => {
          calls.push("processPull");
        },
      }
    );

    assert.deepEqual(removed, []);
    assert.deepEqual(calls, ["reviewers:45"]);
  });

  it("does not replay events predating lastActionAt (e.g. after waiting on author comment)", async function () {
    const stateClient = new FakeStateClient({
      105: {
        reviewersAssignedForLabels: { go: "dave" },
        nextAction: "Author",
        lastHeadSha: SHA_1,
        lastProcessedEventId: 0,
        lastActionAt: Date.parse("2026-12-03T17:55:00Z"),
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 105,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "author" },
      labels: [{ name: "Next Action: Author" }],
      requested_reviewers: [],
    };
    const events = [
      {
        id: 50,
        event: "ready_for_review",
        created_at: "2026-12-03T17:50:00Z",
      },
    ];

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient(events),
      setNextActionReviewersFn: async () => {
        calls.push("reviewers");
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, []);
    assert.equal(stateClient.writeCount, 0);
  });

  it("is a complete no-op when nothing changed on a tracked PR", async function () {
    const stateClient = new FakeStateClient({
      106: {
        reviewersAssignedForLabels: { python: "alice" },
        nextAction: "Reviewers",
        lastHeadSha: SHA_1,
        lastProcessedEventId: 60,
        lastActionAt: Date.parse("2026-12-03T17:00:00Z"),
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 106,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "author" },
      labels: [{ name: "Next Action: Reviewers" }],
      requested_reviewers: [],
    };
    const events = [
      {
        id: 60,
        event: "ready_for_review",
        created_at: "2026-12-03T16:59:00Z",
      },
    ];

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient(events),
      setNextActionReviewersFn: async () => {
        calls.push("reviewers");
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, []);
    assert.equal(stateClient.writeCount, 0);
  });

  it("handles convert_to_draft followed by ready_for_review without flapping to Author", async function () {
    const stateClient = new FakeStateClient({
      107: {
        reviewersAssignedForLabels: { python: "alice" },
        nextAction: "Author",
        lastHeadSha: SHA_1,
        lastProcessedEventId: 10,
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 107,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "author" },
      labels: [{ name: "Next Action: Author" }],
      requested_reviewers: [],
    };
    const events = [
      {
        id: 70,
        event: "convert_to_draft",
        created_at: "2026-12-03T17:50:00Z",
      },
      {
        id: 71,
        event: "ready_for_review",
        created_at: "2026-12-03T17:52:00Z",
      },
    ];

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient(events),
      setNextActionReviewersFn: async (_p, _pull, _sc, tracking) => {
        calls.push(`reviewers:${tracking?.lastProcessedEventId}`);
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, ["reviewers:71"]);
  });

  it("skips PRs when stopReviewerNotifications is true", async function () {
    const stateClient = new FakeStateClient({
      108: {
        stopReviewerNotifications: true,
        lastHeadSha: SHA_1,
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 108,
      draft: false,
      head: { sha: SHA_2 },
      user: { login: "author" },
      labels: [],
      requested_reviewers: [],
    };

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      githubClient: makeFakeGitHubClient([]),
      setNextActionReviewersFn: async () => {
        calls.push("reviewers");
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, []);
    assert.equal(stateClient.writeCount, 0);
  });

  it("seeds lastHeadSha once for legacy PRs on schedule without replaying old events", async function () {
    const stateClient = new FakeStateClient({
      109: {
        reviewersAssignedForLabels: { python: "alice" },
        nextAction: "Author",
      },
    });
    const calls: string[] = [];
    const pull = {
      number: 109,
      draft: false,
      head: { sha: SHA_1 },
      user: { login: "author" },
      labels: [{ name: "Next Action: Author" }],
      requested_reviewers: [],
    };
    const events = [
      {
        id: 90,
        event: "ready_for_review",
        created_at: "2026-11-20T12:00:00Z", // Older than lookback window
      },
    ];

    await reconcilePullUpdate(pull, stateClient, makeFakeReviewerConfig(), {
      nowMs: NOW,
      isWorkflowRun: false,
      githubClient: makeFakeGitHubClient(events),
      setNextActionReviewersFn: async () => {
        calls.push("reviewers");
      },
      setNextActionAuthorFn: async () => {
        calls.push("author");
      },
      processPullFn: async () => {
        calls.push("processPull");
      },
    });

    assert.deepEqual(calls, []);
    assert.equal(stateClient.writeCount, 1);
    const saved = await stateClient.getPrState(109);
    assert.equal(saved.lastHeadSha, SHA_1);
    assert.equal(saved.lastProcessedEventId, 90);
  });

  it("resolves open PRs by head SHA using pulls.list before search fallback", async function () {
    let searchCalled = false;
    const fakeClient = {
      rest: {
        pulls: {
          list: async () => ({
            data: [
              { number: 200, head: { sha: SHA_1 } },
              { number: 201, head: { sha: SHA_2 } },
            ],
          }),
        },
        search: {
          issuesAndPullRequests: async () => {
            searchCalled = true;
            return { data: { items: [] } };
          },
        },
      },
    };

    const matches = await findOpenPullsByHeadSha(fakeClient, SHA_2);
    assert.equal(searchCalled, false);
    assert.deepEqual(
      matches.map((p: any) => p.number),
      [201]
    );
  });

  it("stops paginating findRecentlyUpdatedOpenPulls once updated_at passes cutoff", async function () {
    let pagesRead = 0;
    const fakeClient = {
      rest: { pulls: { list: "list" } },
      paginate: {
        iterator: async function* () {
          pagesRead += 1;
          yield {
            data: [
              { number: 301, updated_at: "2026-12-03T17:55:00Z" },
              { number: 302, updated_at: "2026-12-03T17:40:00Z" },
              { number: 303, updated_at: "2026-12-03T16:00:00Z" },
            ],
          };
          pagesRead += 1;
          yield {
            data: [{ number: 304, updated_at: "2026-12-03T15:00:00Z" }],
          };
        },
      },
    };

    const recent = await findRecentlyUpdatedOpenPulls(
      fakeClient,
      35 * 60 * 1000,
      100,
      NOW
    );
    assert.equal(pagesRead, 1);
    assert.deepEqual(
      recent.map((p: any) => p.number),
      [301, 302]
    );
  });
});

export {};
