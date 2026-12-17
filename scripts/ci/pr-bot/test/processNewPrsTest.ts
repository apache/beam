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
const {
  hasAuthorReviewAttestation,
  hasAutomatedReviewBeenPosted,
  needsProcessed,
  processPull,
} = require("../processNewPrs");

class FakeStateClient {
  public states: Map<number, any> = new Map();
  public labelStates: Map<string, any> = new Map();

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
}

const ATTESTED_BODY =
  "Summary\n\n- [x] I, the PR author, have personally reviewed every line of this PR.\n";
const UNATTESTED_BODY =
  "Summary\n\n- [ ] I, the PR author, have personally reviewed every line of this PR.\n";

function makePull(overrides: any = {}) {
  return {
    number: 301,
    title: "Fix pipeline bug",
    state: "open",
    draft: false,
    created_at: "2026-12-03T12:00:00Z",
    head: { sha: "1111111111111111111111111111111111111111" },
    user: { login: "human-author", type: "User" },
    labels: [{ name: "Python" }, { name: "ready-for-human" }],
    requested_reviewers: [],
    body: ATTESTED_BODY,
    ...overrides,
  };
}

describe("processNewPrs gating", function () {
  const NOW = Date.parse("2026-12-03T18:00:00Z");
  const fakeReviewerConfig = {
    getReviewersForLabels: () => ({ Python: ["alice", "bob"] }),
    getFallbackReviewers: () => ["carol"],
  };

  it("matches checked author review attestation case-insensitively", function () {
    assert.equal(hasAuthorReviewAttestation(ATTESTED_BODY), true);
    assert.equal(
      hasAuthorReviewAttestation(
        "- [X] I, the PR author, have personally reviewed every line of this PR."
      ),
      true
    );
    assert.equal(hasAuthorReviewAttestation(UNATTESTED_BODY), false);
    assert.equal(hasAuthorReviewAttestation(""), false);
  });

  it("matches automated blocking reviews only for the current head commit SHA and newest Gemini review", async function () {
    const mockClient = {
      rest: { pulls: { listReviews: "listReviews" } },
      paginate: async () => [
        {
          id: 1,
          user: { login: "github-actions[bot]" },
          commit_id: "oldsha",
          submitted_at: "2026-12-03T10:00:00Z",
          body: "Review summary\n*Action required before human review: fix issues*\n*Tip: Comment `/gemini review`*",
        },
        {
          id: 2,
          user: { login: "github-actions[bot]" },
          commit_id: "newsha",
          submitted_at: "2026-12-03T11:00:00Z",
          body: "Unrelated bot workflow review",
        },
        {
          id: 3,
          user: { login: "gemini-code-assist[bot]" },
          commit_id: "newsha",
          submitted_at: "2026-12-03T11:05:00Z",
          body: "Marketplace app review",
        },
        {
          id: 4,
          user: { login: "github-actions[bot]" },
          commit_id: "cleansha",
          submitted_at: "2026-12-03T11:10:00Z",
          body: "Review summary\n*Action required before human review: fix issues*\n*Tip: Comment `/gemini review`*",
        },
        {
          id: 5,
          user: { login: "github-actions[bot]" },
          commit_id: "cleansha",
          submitted_at: "2026-12-03T11:20:00Z",
          body: "Looks good!\n*Tip: Comment `/gemini review`*",
        },
        {
          id: 6,
          user: { login: "github-actions[bot]" },
          commit_id: null,
          submitted_at: "2026-12-03T11:30:00Z",
          body: "Review summary\n*Action required before human review: fix issues*\n*Tip: Comment `/gemini review`*",
        },
      ],
    };

    assert.equal(
      await hasAutomatedReviewBeenPosted(
        makePull({ head: { sha: "newsha" } }),
        mockClient
      ),
      false
    );
    // Latest review on cleansha has no blocking footer (e.g. clean re-review racing with stale labels).
    assert.equal(
      await hasAutomatedReviewBeenPosted(
        makePull({ head: { sha: "cleansha" } }),
        mockClient
      ),
      false
    );
    assert.equal(
      await hasAutomatedReviewBeenPosted(
        makePull({ head: { sha: "oldsha" } }),
        mockClient
      ),
      true
    );
  });

  it("holds human PRs (committers and non-committers) without attestation and posts one-time notice", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    const requested: string[][] = [];
    const pull = makePull({
      number: 301,
      user: { login: "committer1", type: "User" },
      body: UNATTESTED_BODY,
    });

    const deps = {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    };

    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("personally reviewed every line"));

    // Running again while still unchecked must not post a duplicate comment.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 1);

    // Checking the attestation unblocks assignment.
    pull.body = ATTESTED_BODY;
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(requested.length, 1);
    assert.equal(
      (await stateClient.getPrState(301)).commentedAboutMissingAttestation,
      false
    );
  });

  it("exempts bot PRs from attestation and ready-for-human gates", async function () {
    const stateClient = new FakeStateClient({});
    const requested: string[][] = [];
    const pull = makePull({
      number: 302,
      user: { login: "renovate[bot]", type: "Bot" },
      labels: [{ name: "Python" }], // No ready-for-human label
      body: "Automated dependency bump", // No attestation checkbox
    });

    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });

    assert.equal(requested.length, 1);
  });

  it("holds human PRs until ready-for-human label is applied and comments only once after automated review posts", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    const requested: string[][] = [];
    let automatedReviewExists = false;
    const pull = makePull({
      number: 303,
      labels: [{ name: "Python" }],
    });

    const deps = {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => automatedReviewExists,
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    };

    // Automated review still pending -> hold silently without commenting.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 0);

    // Automated review posted blocking findings (no ready-for-human) -> post one-time notice.
    automatedReviewExists = true;
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("ready-for-human"));

    // Subsequent sweep does not duplicate the notice.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(comments.length, 1);

    // Adding ready-for-human unblocks assignment.
    pull.labels.push({ name: "ready-for-human" });
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(requested.length, 1);
    assert.equal(
      (await stateClient.getPrState(303)).commentedAboutAutomatedReview,
      false
    );
  });

  it("auto-retries failed PreCommit runs once before posting failing-checks comment", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    const requested: string[][] = [];
    let retryCalls = 0;
    const pull = makePull({ number: 304 });

    const deps = {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: false }),
      retryFailedPreCommitRunsFn: async (
        _o: string,
        _r: string,
        sha: string,
        prState: any
      ) => {
        retryCalls += 1;
        const key = `${sha}:777`;
        if (!prState.autoRetriedRuns[key]) {
          prState.autoRetriedRuns[key] = 1;
          return { retriedRunIds: [777] };
        }
        return { retriedRunIds: [] };
      },
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    };

    // First failure -> triggers retry and suppresses failing-checks comment.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(retryCalls, 1);
    assert.deepEqual(comments, []);
    assert.deepEqual(requested, []);

    // Second failure -> retry budget exhausted, posts failing-checks notice.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(retryCalls, 2);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("Checks are failing"));
    assert.deepEqual(requested, []);

    // Transient retry error (deferredRetry: true) must NOT post failing-checks notice.
    const deferredState = new FakeStateClient({});
    const deferredComments: string[] = [];
    await processPull(makePull({ number: 308 }), fakeReviewerConfig, deferredState, {
      ...deps,
      retryFailedPreCommitRunsFn: async () => ({
        retriedRunIds: [],
        deferredRetry: true,
      }),
      addPrCommentFn: async (_pr: number, body: string) => {
        deferredComments.push(body);
      },
    });
    assert.deepEqual(deferredComments, []);
    assert.equal(
      (await deferredState.getPrState(308)).commentedAboutFailingChecks,
      false
    );
  });

  it("persists cleared gate flags before early return and ignores bot-only requested_reviewers", async function () {
    const stateClient = new FakeStateClient({
      305: {
        commentedAboutMissingAttestation: true,
        commentedAboutAutomatedReview: true,
      },
    });
    const requested: string[][] = [];
    const pull = makePull({
      number: 305,
      labels: [{ name: "Python" }],
      requested_reviewers: [{ login: "gemini-code-assist[bot]", type: "Bot" }],
    });

    // Gate 1 clears commentedAboutMissingAttestation and persists even though Gate 2 returns early.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: false, succeeded: false }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });
    assert.equal(
      (await stateClient.getPrState(305)).commentedAboutMissingAttestation,
      false
    );
    assert.equal(
      (await stateClient.getPrState(305)).commentedAboutAutomatedReview,
      true
    );

    // Gate 2 clears commentedAboutAutomatedReview and persists even though CI checks are still in_progress.
    pull.labels.push({ name: "ready-for-human" });
    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: false, succeeded: false }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });
    assert.equal(
      (await stateClient.getPrState(305)).commentedAboutAutomatedReview,
      false
    );
    assert.deepEqual(requested, []);

    // Once CI succeeds, bot-only requested_reviewers must not block human reviewer assignment.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });
    assert.equal(requested.length, 1);
  });

  it("keeps 20-minute LabelPrs grace period when only ready-for-human, Next Action, or empty labels are present", function () {
    const recentPull = makePull({
      number: 306,
      created_at: new Date(NOW - 5 * 60000).toISOString(),
      labels: [
        { name: "ready-for-human" },
        { name: "Next Action: Author" },
        { name: "" },
      ],
    });
    assert.equal(needsProcessed(recentPull, new Pr({}), NOW), false);

    recentPull.labels.push({ name: "Python" });
    assert.equal(needsProcessed(recentPull, new Pr({}), NOW), true);
  });

  it("reminds reviewers subscribed to remindAfterTestsPass even before attestation or ready-for-human gates pass", async function () {
    const stateClient = new FakeStateClient({
      307: { remindAfterTestsPass: ["reviewer1"] },
    });
    const comments: string[] = [];
    const requested: string[][] = [];
    const pull = makePull({
      number: 307,
      body: UNATTESTED_BODY,
      labels: [{ name: "Python" }], // No ready-for-human label
    });

    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      retryFailedPreCommitRunsFn: async () => ({ retriedRunIds: [] }),
      hasAutomatedReviewFn: async () => false,
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });

    assert.equal(comments.length, 1);
    assert(comments[0].includes("@reviewer1"));
    assert.deepEqual(requested, []);
    assert.deepEqual(
      (await stateClient.getPrState(307)).remindAfterTestsPass,
      []
    );
  });
});

export {};
