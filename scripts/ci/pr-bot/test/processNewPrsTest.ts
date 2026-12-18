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
const {
  getPrPriorityTier,
  hasAuthorReviewAttestation,
  needsProcessed,
  processOpenPulls,
  processPull,
  sortPullsByPriority,
} = require("../processNewPrs");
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

  it("matches checked author review attestation case-insensitively and ignores comments/code blocks", function () {
    assert.equal(hasAuthorReviewAttestation(ATTESTED_BODY), true);
    assert.equal(
      hasAuthorReviewAttestation(
        "- [X] I, the PR author, have personally reviewed every line of this PR."
      ),
      true
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "* [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      true
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "+ [x] I, the PR author, have personally reviewed every line of this PR. <!-- note -->"
      ),
      true
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "<!-- - [x] I, the PR author, have personally reviewed every line of this PR. -->\n- [ ] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "```md\n- [x] I, the PR author, have personally reviewed every line of this PR.\n```\n- [ ] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    // Unclosed fenced block extends to EOF in CommonMark.
    assert.equal(
      hasAuthorReviewAttestation(
        "```md\n- [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    // Longer closing fence closes a shorter opening fence.
    assert.equal(
      hasAuthorReviewAttestation(
        "```\n- [x] I, the PR author, have personally reviewed every line of this PR.\n````\n"
      ),
      false
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "```\ncode\n````\n- [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      true
    );
    // Empty fenced block does not swallow subsequent attestation.
    assert.equal(
      hasAuthorReviewAttestation(
        "```\n```\n- [x] I, the PR author, have personally reviewed every line of this PR.\n```\nmore code\n```"
      ),
      true
    );
    // Inline code or fenced block containing `<!--` does not swallow attestation before template footer comment.
    assert.equal(
      hasAuthorReviewAttestation(
        "Fixes parsing of `<!--` markers.\n\n- [x] I, the PR author, have personally reviewed every line of this PR.\n<!-- Required for all human PRs -->"
      ),
      true
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "```html\n<!-- unclosed in code\n```\n\n- [x] I, the PR author, have personally reviewed every line of this PR.\n<!-- footer -->"
      ),
      true
    );
    // Multi-backtick inline code span wrapping a longer backtick run does not swallow attestation.
    assert.equal(
      hasAuthorReviewAttestation(
        "Discusses `` ``` `` fences.\n\n- [x] I, the PR author, have personally reviewed every line of this PR.\n\nRan `npm test`."
      ),
      true
    );
    // Escaped or stray backtick before attestation does not swallow across paragraphs.
    assert.equal(
      hasAuthorReviewAttestation(
        "Mentions \\` backtick.\n\n- [x] I, the PR author, have personally reviewed every line of this PR.\n\nRan `npm test`."
      ),
      true
    );
    // Unclosed block HTML comment at line start hides attestation to EOF.
    assert.equal(
      hasAuthorReviewAttestation(
        "<!-- unclosed block comment\n- [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    // Unclosed triple-backtick inside a closed HTML comment does not swallow attestation below.
    assert.equal(
      hasAuthorReviewAttestation(
        "<!--\n```md\n-->\n- [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      true
    );
    // CommonMark §4.6 HTML block type 2: trailing text on closing `-->` line is still raw HTML.
    assert.equal(
      hasAuthorReviewAttestation(
        "<!-- note --> - [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    assert.equal(
      hasAuthorReviewAttestation(
        "<!-- note --> <!--\n- [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    // Stripped fence without surrounding blank lines does not merge paragraphs and swallow attestation.
    assert.equal(
      hasAuthorReviewAttestation(
        "Fixes ` backtick handling:\n```\ncode\n```\n- [x] I, the PR author, have personally reviewed every line of this PR.\nVerified with `npm test`."
      ),
      true
    );
    // Inline HTML comment containing an odd backtick does not swallow attestation.
    assert.equal(
      hasAuthorReviewAttestation(
        "Summary <!-- note ` -->\n- [x] I, the PR author, have personally reviewed every line of this PR.\nRan `npm test`."
      ),
      true
    );
    // 4-space indented code block is not a valid task-list checkbox.
    assert.equal(
      hasAuthorReviewAttestation(
        "    - [x] I, the PR author, have personally reviewed every line of this PR."
      ),
      false
    );
    assert.equal(hasAuthorReviewAttestation(UNATTESTED_BODY), false);
    assert.equal(hasAuthorReviewAttestation(""), false);
  });

  const ONE_DAY_MS = 24 * 60 * 60 * 1000;

  it("holds human PRs (committers and non-committers) without attestation and reminds at most once per week", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    const requested: string[][] = [];
    const pull = makePull({
      number: 301,
      user: { login: "committer1", type: "User" },
      body: UNATTESTED_BODY,
    });

    const baseDeps = {
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    };

    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: NOW,
    });
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("personally reviewed every line"));
    assert(comments[0].includes("PR template"));
    assert.equal(
      (await stateClient.getPrState(301)).lastMissingAttestationCommentAt,
      NOW
    );

    // Running again 6 days later while still unchecked must not post a duplicate comment.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: NOW + 6 * ONE_DAY_MS,
    });
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 1);

    // Running again 7 days later posts a weekly reminder and updates the timestamp.
    const WEEK_LATER = NOW + 7 * ONE_DAY_MS;
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: WEEK_LATER,
    });
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 2);
    assert.equal(
      (await stateClient.getPrState(301)).lastMissingAttestationCommentAt,
      WEEK_LATER
    );

    // Checking the attestation unblocks assignment and resets the timestamp.
    pull.body = ATTESTED_BODY;
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: WEEK_LATER + 1000,
    });
    assert.equal(requested.length, 1);
    assert.equal(
      (await stateClient.getPrState(301)).lastMissingAttestationCommentAt,
      0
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
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });

    assert.equal(requested.length, 1);
  });

  it("holds human PRs until ready-for-human label is applied and reminds weekly once reviewed-by-gemini is present", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    const requested: string[][] = [];
    const pull = makePull({
      number: 303,
      created_at: new Date(NOW - 30 * 60 * 1000).toISOString(),
      labels: [{ name: "Python" }],
    });

    const baseDeps = {
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    };

    // Gemini review still pending (no reviewed-by-gemini label) -> hold silently without commenting.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: NOW,
    });
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 0);

    // Gemini reviewed with blocking findings (reviewed-by-gemini present, ready-for-human absent) -> comment.
    pull.labels.push({ name: "reviewed-by-gemini" });
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: NOW,
    });
    assert.deepEqual(requested, []);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("ready-for-human"));
    assert.equal(
      (await stateClient.getPrState(303)).lastAutomatedReviewCommentAt,
      NOW
    );

    // Subsequent sweep within 7 days does not duplicate the notice.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: NOW + 6 * ONE_DAY_MS,
    });
    assert.equal(comments.length, 1);

    // Sweep after 7 days posts a weekly reminder.
    const WEEK_LATER = NOW + 7 * ONE_DAY_MS;
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: WEEK_LATER,
    });
    assert.equal(comments.length, 2);
    assert.equal(
      (await stateClient.getPrState(303)).lastAutomatedReviewCommentAt,
      WEEK_LATER
    );

    // Adding ready-for-human unblocks assignment and resets the timestamp.
    pull.labels.push({ name: "ready-for-human" });
    await processPull(pull, fakeReviewerConfig, stateClient, {
      ...baseDeps,
      nowMs: WEEK_LATER + 1000,
    });
    assert.equal(requested.length, 1);
    assert.equal(
      (await stateClient.getPrState(303)).lastAutomatedReviewCommentAt,
      0
    );

    // If reviewed-by-gemini is never applied, hold silently on first Gate 2
    // sweep (even if PR was created > 2h ago as draft), then post /gemini review
    // fallback guidance once 2h elapses since first Gate 2 hold, without
    // suppressing the subsequent blocking-findings notice when reviewed-by-gemini arrives.
    const stalledPull = makePull({
      number: 304,
      created_at: new Date(NOW - 10 * 60 * 60 * 1000).toISOString(),
      labels: [{ name: "Python" }],
    });
    const stalledComments: string[] = [];
    const stalledDeps = {
      ...baseDeps,
      addPrCommentFn: async (_pr: number, body: string) => {
        stalledComments.push(body);
      },
    };
    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW,
    });
    assert.equal(stalledComments.length, 0);
    assert.equal(
      (await stateClient.getPrState(304)).firstAwaitingAutomatedReviewAt,
      NOW
    );

    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW + 2 * 60 * 60 * 1000,
    });
    assert.equal(stalledComments.length, 1);
    assert(stalledComments[0].includes("/gemini review"));

    // Duplicate fallback notice is suppressed within 7 days and re-sent after 7 days.
    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW + 2 * 60 * 60 * 1000 + 6 * ONE_DAY_MS,
    });
    assert.equal(stalledComments.length, 1);

    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW + 2 * 60 * 60 * 1000 + 7 * ONE_DAY_MS,
    });
    assert.equal(stalledComments.length, 2);

    // Falling back behind Gate 1 clears firstAwaitingAutomatedReviewAt and lastAutomatedReviewFallbackCommentAt.
    stalledPull.body = UNATTESTED_BODY;
    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW + 2 * 60 * 60 * 1000 + 7 * ONE_DAY_MS + 1000,
    });
    assert.equal(
      (await stateClient.getPrState(304)).firstAwaitingAutomatedReviewAt,
      0
    );
    assert.equal(
      (await stateClient.getPrState(304)).lastAutomatedReviewFallbackCommentAt,
      0
    );

    // Re-attesting starts a fresh Gate 2 hold timer, and once reviewed-by-gemini arrives with blocking findings, posts blocking-findings notice.
    stalledPull.body = ATTESTED_BODY;
    stalledPull.labels.push({ name: "reviewed-by-gemini" });
    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW + 2 * 60 * 60 * 1000 + 7 * ONE_DAY_MS + 2000,
    });
    assert(
      stalledComments[stalledComments.length - 1].includes(
        "automated review findings remain open"
      )
    );

    // Adding ready-for-human clears Gate 2 hold/fallback timestamps back to 0.
    stalledPull.labels.push({ name: "ready-for-human" });
    await processPull(stalledPull, fakeReviewerConfig, stateClient, {
      ...stalledDeps,
      nowMs: NOW + 2 * 60 * 60 * 1000 + 7 * ONE_DAY_MS + 3000,
    });
    const cleared304 = await stateClient.getPrState(304);
    assert.equal(cleared304.firstAwaitingAutomatedReviewAt, 0);
    assert.equal(cleared304.lastAutomatedReviewFallbackCommentAt, 0);
    assert.equal(cleared304.lastAutomatedReviewCommentAt, 0);
  });

  it("classifies priority tiers and drains queue in priority + FIFO order under rolling cap", async function () {
    const stateClient = new FakeStateClient({});
    const rateLimitedConfig = {
      getReviewersForLabels: () => ({ Python: ["alice"] }),
      getFallbackReviewers: () => ["alice"],
      isTrustedContributor: (u: string) => u === "trusted-dev",
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 2,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };

    const generalOld = makePull({
      number: 401,
      created_at: "2026-12-01T10:00:00Z",
      user: { login: "ext-general", type: "User" },
      labels: [{ name: "Python" }, { name: "ready-for-human" }],
    });
    const featurePr = makePull({
      number: 402,
      created_at: "2026-12-01T11:00:00Z",
      user: { login: "ext-feature", type: "User" },
      labels: [
        { name: "Python" },
        { name: "ready-for-human" },
        { name: "user-impact: feature" },
      ],
    });
    const bugPr = makePull({
      number: 403,
      created_at: "2026-12-02T10:00:00Z",
      user: { login: "ext-bug", type: "User" },
      labels: [
        { name: "Python" },
        { name: "ready-for-human" },
        { name: "user-impact: bug" },
      ],
    });
    const trustedPr = makePull({
      number: 404,
      created_at: "2026-12-03T10:00:00Z",
      user: { login: "trusted-dev", type: "User" },
      labels: [{ name: "Python" }, { name: "ready-for-human" }],
    });

    assert.equal(
      await getPrPriorityTier(trustedPr, rateLimitedConfig, async () => false),
      0
    );
    assert.equal(
      await getPrPriorityTier(bugPr, rateLimitedConfig, async () => false),
      1
    );
    assert.equal(
      await getPrPriorityTier(featurePr, rateLimitedConfig, async () => false),
      3
    );
    assert.equal(
      await getPrPriorityTier(generalOld, rateLimitedConfig, async () => false),
      4
    );

    const assignedOrder: number[] = [];
    const queuedLabels: number[] = [];
    await processOpenPulls(
      [generalOld, featurePr, bugPr, trustedPr],
      rateLimitedConfig,
      stateClient,
      {
        nowMs: NOW,
        isCommitterFn: async () => false,
        getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
        addPrCommentFn: async () => {},
        requestPrReviewersFn: async (prNum: number) => {
          assignedOrder.push(prNum);
        },
        nextActionReviewersFn: async () => {},
        addLabelsFn: async (prNum: number, labels: string[]) => {
          if (labels.includes("pending-review-queue")) {
            queuedLabels.push(prNum);
          }
        },
        removeLabelFn: async () => {},
      }
    );

    // alice has cap 2: Tier 0 (404) and Tier 1 (403) claim the 2 slots;
    // Tier 3 (402) and Tier 4 (401) are placed in pending-review-queue.
    assert.deepEqual(assignedOrder, [404, 403]);
    assert.deepEqual(queuedLabels, [402, 401]);
    assert.equal((await stateClient.getPrState(402)).queuedAt, NOW);
    assert.equal((await stateClient.getPrState(401)).commentedAboutQueue, true);
  });

  it("never bypasses the rolling cap even for Tier 0 committer PRs, and dequeues when capacity opens", async function () {
    const stateClient = new FakeStateClient({});
    const ONE_DAY_MS = 24 * 60 * 60 * 1000;
    stateClient.reviewerAssignments.recordAssignment(
      "alice",
      999,
      NOW - 9 * ONE_DAY_MS
    );
    const rateLimitedConfig = {
      getReviewersForLabels: () => ({ Python: ["alice"] }),
      getFallbackReviewers: () => ["alice"],
      isTrustedContributor: () => false,
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const committerPr = makePull({
      number: 405,
      user: { login: "committer1", type: "User" },
      labels: [{ name: "Python" }, { name: "ready-for-human" }],
    });

    const assigned: number[] = [];
    const addedLabels: string[] = [];
    const removedLabels: string[] = [];
    const commonDeps = {
      isCommitterFn: async (u: string) => u === "committer1",
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (prNum: number) => {
        assigned.push(prNum);
      },
      nextActionReviewersFn: async () => {},
      addLabelsFn: async (_prNum: number, labels: string[]) => {
        addedLabels.push(...labels);
      },
      removeLabelFn: async (_prNum: number, labelName: string) => {
        removedLabels.push(labelName);
      },
    };

    // At NOW, alice is at 1/1 cap -> even Tier 0 committer PR must queue.
    await processOpenPulls([committerPr], rateLimitedConfig, stateClient, {
      ...commonDeps,
      nowMs: NOW,
    });
    assert.deepEqual(assigned, []);
    assert.deepEqual(addedLabels, ["pending-review-queue"]);

    // 2 days later, PR #999 falls out of the 10-day window -> PR #405 dequeues.
    await processOpenPulls([committerPr], rateLimitedConfig, stateClient, {
      ...commonDeps,
      nowMs: NOW + 2 * ONE_DAY_MS,
    });
    assert.deepEqual(assigned, [405]);
    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    assert.equal((await stateClient.getPrState(405)).queuedAt, 0);
  });

  it("preserves FIFO ordering within the same priority tier", function () {
    const ordered = sortPullsByPriority([
      {
        pull: { number: 12, created_at: "2026-12-02T10:00:00Z" },
        tier: 1,
        queuedAt: Date.parse("2026-12-03T10:00:00Z"),
      },
      {
        pull: { number: 11, created_at: "2026-12-02T12:00:00Z" },
        tier: 1,
        queuedAt: Date.parse("2026-12-03T09:00:00Z"),
      },
    ]);
    assert.deepEqual(
      ordered.map((e: any) => e.pull.number),
      [11, 12]
    );
  });

  it("defers committer escalation without recursing when all committers are at cap while non-committers remain under cap", async function () {
    const stateClient = new FakeStateClient({
      406: {
        reviewersAssignedForLabels: { Python: "non-committer-approver" },
        committerAssigned: false,
      },
    });
    stateClient.reviewerAssignments.recordAssignment("committer1", 900, NOW - 1000);
    stateClient.reviewerAssignments.recordAssignment("fallback-committer", 901, NOW - 1000);

    const config = {
      getReviewersForLabel: () => ["non-committer-1", "committer1"],
      getFallbackReviewers: () => ["fallback-committer"],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const pull = makePull({
      number: 406,
      user: { login: "ext-author", type: "User" },
      requested_reviewers: [{ login: "non-committer-approver", type: "User" }],
    });
    const mockClient = {
      rest: {
        pulls: {
          listReviews: async () => ({
            data: [{ state: "APPROVED", user: { login: "non-committer-approver" } }],
          }),
        },
      },
    };
    const requested: string[][] = [];
    const comments: string[] = [];
    const addedLabels: string[] = [];

    await processPull(pull, config, stateClient, {
      nowMs: NOW,
      githubClient: mockClient,
      isCommitterFn: async (u: string) =>
        u === "committer1" || u === "fallback-committer",
      addLabelsFn: async (_pr: number, labels: string[]) => {
        addedLabels.push(...labels);
      },
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });

    assert.deepEqual(requested, []);
    assert.deepEqual(addedLabels, ["pending-review-queue"]);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("All configured committers"));
    const saved = await stateClient.getPrState(406);
    assert.equal(saved.committerAssigned, false);
    assert.equal(saved.needsCommitter, true);
    assert.equal(saved.reviewersAssignedForLabels["Python"], "non-committer-approver");
  });

  it("omits OOO and at-capacity label reviewers from backup selection and falls back to eligible fallback reviewers", async function () {
    const stateClient = new FakeStateClient({});
    const config = {
      getReviewersForLabels: () => ({ Python: ["alice", "ooo-reviewer"] }),
      getFallbackReviewers: () => ["carol"],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 5,
        windowDays: 10,
        reviewerOverrides: { "ooo-reviewer": 0 },
      }),
    };
    const comments: string[] = [];
    const pull = makePull({ number: 407 });

    await processPull(pull, config, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async () => {},
      nextActionReviewersFn: async () => {},
    });

    assert.equal(comments.length, 1);
    assert(comments[0].includes("Backup reviewer: carol"));
    assert(!comments[0].includes("ooo-reviewer"));
  });

  it("skips priority tier committer API lookups for already-assigned PRs in processOpenPulls", async function () {
    const stateClient = new FakeStateClient({
      408: {
        reviewersAssignedForLabels: { Python: "alice" },
        committerAssigned: true,
      },
      409: {
        reviewersAssignedForLabels: { Python: "bob" },
        committerAssigned: false,
      },
    });
    const committerChecks: string[] = [];
    const pr408 = makePull({
      number: 408,
      user: { login: "author-408", type: "User" },
      requested_reviewers: [{ login: "alice", type: "User" }],
    });
    const pr409 = makePull({
      number: 409,
      user: { login: "author-409", type: "User" },
      requested_reviewers: [{ login: "bob", type: "User" }],
    });
    const mockClient = {
      rest: {
        pulls: {
          listReviews: async () => ({ data: [] }),
        },
      },
    };

    await processOpenPulls([pr408, pr409], fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      githubClient: mockClient,
      isCommitterFn: async (u: string) => {
        committerChecks.push(u);
        return false;
      },
    });

    assert.deepEqual(committerChecks, []);
  });

  it("persists cleared gate reminder timestamps before early return and ignores bot-only requested_reviewers", async function () {
    const stateClient = new FakeStateClient({
      305: {
        lastMissingAttestationCommentAt: NOW - 1000,
        lastAutomatedReviewCommentAt: NOW - 1000,
      },
    });
    const requested: string[][] = [];
    const pull = makePull({
      number: 305,
      labels: [{ name: "Python" }],
      requested_reviewers: [{ login: "dependabot[bot]", type: "Bot" }],
    });

    // Gate 1 clears lastMissingAttestationCommentAt and persists even though Gate 2 returns early.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: false, succeeded: false }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });
    assert.equal(
      (await stateClient.getPrState(305)).lastMissingAttestationCommentAt,
      0
    );
    assert.equal(
      (await stateClient.getPrState(305)).lastAutomatedReviewCommentAt,
      NOW - 1000
    );

    // Gate 2 clears lastAutomatedReviewCommentAt and persists even though CI checks are still in_progress.
    pull.labels.push({ name: "ready-for-human" });
    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: false, succeeded: false }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });
    assert.equal(
      (await stateClient.getPrState(305)).lastAutomatedReviewCommentAt,
      0
    );
    assert.deepEqual(requested, []);

    // Once CI succeeds, bot-only requested_reviewers must not block human reviewer assignment.
    await processPull(pull, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      nextActionReviewersFn: async () => {},
    });
    assert.equal(requested.length, 1);
  });

  it("keeps 20-minute LabelPrs grace period when only ready-for-human, reviewed-by-gemini, Next Action, or empty labels are present", function () {
    const recentPull = makePull({
      number: 306,
      created_at: new Date(NOW - 5 * 60000).toISOString(),
      labels: [
        { name: "ready-for-human" },
        { name: "reviewed-by-gemini" },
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

  it("prioritizes previously queued PRs ahead of newly ready unqueued PRs with earlier created_at", function () {
    const ordered = sortPullsByPriority([
      {
        pull: { number: 20, created_at: "2026-12-01T00:00:00Z" },
        tier: 1,
        queuedAt: 0,
      },
      {
        pull: { number: 21, created_at: "2026-12-05T00:00:00Z" },
        tier: 1,
        queuedAt: Date.parse("2026-12-10T10:00:00Z"),
      },
      {
        pull: { number: 22, created_at: "2026-12-06T00:00:00Z" },
        tier: 1,
        queuedAt: Date.parse("2026-12-10T09:00:00Z"),
      },
    ]);
    assert.deepEqual(
      ordered.map((e: any) => e.pull.number),
      [22, 21, 20]
    );
  });

  it("excludes optedOutReviewers during queue drain so opting-out reviewer is not re-assigned", async function () {
    const stateClient = new FakeStateClient({
      410: {
        optedOutReviewers: ["alice"],
        queuedAt: NOW - 1000,
        commentedAboutQueue: true,
      },
    });
    // bob is capped; alice has 0 assignments (after refund) but opted out of PR 410.
    stateClient.reviewerAssignments.recordAssignment("bob", 999, NOW - 1000);

    const config = {
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["alice", "bob"].filter((r) => !exclude.includes(r)),
      }),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const requested: string[][] = [];
    const pull = makePull({
      number: 410,
      labels: [
        { name: "Python" },
        { name: "ready-for-human" },
        { name: "pending-review-queue" },
      ],
    });

    await processPull(pull, config, stateClient, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      addLabelsFn: async () => {},
      removeLabelFn: async () => {},
      nextActionReviewersFn: async () => {},
    });

    assert.deepEqual(requested, []);
  });

  it("strips pending-review-queue and clears queuedAt when a queued PR regresses on Gate 1, Gate 2, or Gate 3", async function () {
    for (const scenario of ["gate1", "gate2", "gate3"]) {
      const stateClient = new FakeStateClient({
        411: { queuedAt: NOW - 5000, commentedAboutQueue: true },
      });
      const removedLabels: string[] = [];
      const pull = makePull({
        number: 411,
        body:
          scenario === "gate1"
            ? "- [ ] I, the PR author, have personally reviewed every line of this PR."
            : "- [x] I, the PR author, have personally reviewed every line of this PR.",
        labels:
          scenario === "gate2"
            ? [{ name: "Python" }, { name: "pending-review-queue" }]
            : [
                { name: "Python" },
                { name: "ready-for-human" },
                { name: "pending-review-queue" },
              ],
      });

      await processPull(pull, fakeReviewerConfig, stateClient, {
        nowMs: NOW,
        getChecksStatusFn: async () =>
          scenario === "gate3"
            ? { completed: false, succeeded: false }
            : { completed: true, succeeded: true },
        addPrCommentFn: async () => {},
        removeLabelFn: async (_pr: number, labelName: string) => {
          removedLabels.push(labelName);
        },
        nextActionReviewersFn: async () => {},
      });

      assert.deepEqual(
        removedLabels,
        ["pending-review-queue"],
        `expected pending-review-queue removed on ${scenario}`
      );
      const saved = await stateClient.getPrState(411);
      assert.equal(saved.queuedAt, 0, `expected queuedAt cleared on ${scenario}`);
      assert.equal(
        saved.commentedAboutQueue,
        false,
        `expected commentedAboutQueue cleared on ${scenario}`
      );
    }
  });

  it("allows recent dependabot[bot] container PRs through processOpenPulls pre-filter for auto-close", async function () {
    const stateClient = new FakeStateClient({});
    const closedPrs: number[] = [];
    const comments: string[] = [];
    const dependabotPr = makePull({
      number: 412,
      user: { login: "dependabot[bot]", type: "Bot" },
      labels: [],
      created_at: new Date(NOW - 2 * 60000).toISOString(),
    });

    await processOpenPulls([dependabotPr], fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      getPrFilesFn: async () => ["sdks/python/container/base_image_requirements.txt"],
      closePrFn: async (prNum: number) => {
        closedPrs.push(prNum);
      },
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
    });

    assert.deepEqual(closedPrs, [412]);
    assert.equal(comments.length, 1);
  });

  it("preserves committer requirement across queued committer opt-out and subsequent processPull queue drain", async function () {
    const stateClient = new FakeStateClient({
      413: {
        reviewersAssignedForLabels: { Python: "committer1" },
        committerAssigned: true,
      },
    });
    stateClient.reviewerAssignments.recordAssignment("committer1", 413, NOW - 1000);
    // committer2 is capped during opt-out; non-committer and prior-approver have free capacity.
    stateClient.reviewerAssignments.recordAssignment("committer2", 999, NOW - 1000);

    const config = {
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["committer1", "prior-approver", "non-committer", "committer2"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["committer1", "prior-approver", "non-committer", "committer2"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      }),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const isCommitterFn = async (u: string) =>
      u === "committer1" || u === "committer2";

    // Step 1: committer1 opts out while committer2 is capped -> queues with needsCommitter=true.
    await processCommand(
      {
        sender: { login: "committer1" },
        issue: {
          number: 413,
          user: { login: "ext-author" },
          labels: [{ name: "Python" }, { name: "ready-for-human" }],
        },
      },
      "committer1",
      "assign to next reviewer",
      stateClient,
      config,
      {
        nowMs: NOW,
        isCommitterFn,
        addPrCommentFn: async () => {},
        removeRequestedReviewersFn: async () => {},
        addLabelsFn: async () => {},
        removeLabelFn: async () => {},
      }
    );
    const queuedState = await stateClient.getPrState(413);
    assert.equal(queuedState.needsCommitter, true);
    assert.equal(queuedState.committerAssigned, false);

    // Step 2: Next sweep while committer2 is still capped must NOT assign non-committer or prior-approver.
    const requested: string[][] = [];
    const pull = makePull({
      number: 413,
      user: { login: "ext-author", type: "User" },
      labels: [
        { name: "Python" },
        { name: "ready-for-human" },
        { name: "pending-review-queue" },
      ],
      requested_reviewers: [],
    });
    const commonDeps = {
      isCommitterFn,
      approvedByFn: async () => ["prior-approver"],
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      addLabelsFn: async () => {},
      removeLabelFn: async () => {},
      nextActionReviewersFn: async () => {},
    };
    await processPull(pull, config, stateClient, { ...commonDeps, nowMs: NOW });
    assert.deepEqual(requested, []);

    // Step 3: Once committer2's cap frees up, processPull drains to committer2 and clears needsCommitter.
    stateClient.reviewerAssignments.removeAssignment("committer2", 999);
    await processPull(pull, config, stateClient, { ...commonDeps, nowMs: NOW });
    assert.deepEqual(requested, [["committer2"]]);
    const drainedState = await stateClient.getPrState(413);
    assert.equal(drainedState.committerAssigned, true);
    assert.equal(drainedState.needsCommitter, false);
    assert.equal(drainedState.queuedAt, 0);
  });

  it("clears stale pending-review-queue labels in processOpenPulls for WIP, awaiting-triage, draft, and already-assigned PRs", async function () {
    const stateClient = new FakeStateClient({
      414: { queuedAt: NOW - 5000, commentedAboutQueue: true },
      415: {
        reviewersAssignedForLabels: { Python: "alice" },
        committerAssigned: true,
        queuedAt: NOW - 5000,
        commentedAboutQueue: true,
      },
    });
    const removed: Array<[number, string]> = [];
    const wipPull = makePull({
      number: 414,
      title: "[WIP] Do not assign",
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
    });
    const assignedPull = makePull({
      number: 415,
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
      requested_reviewers: [{ login: "alice", type: "User" }],
    });

    await processOpenPulls(
      [wipPull, assignedPull],
      fakeReviewerConfig,
      stateClient,
      {
        nowMs: NOW,
        removeLabelFn: async (prNum: number, labelName: string) => {
          removed.push([prNum, labelName]);
        },
      }
    );

    assert.deepEqual(removed, [
      [414, "pending-review-queue"],
      [415, "pending-review-queue"],
    ]);
    assert.equal((await stateClient.getPrState(414)).queuedAt, 0);
    assert.equal((await stateClient.getPrState(415)).queuedAt, 0);
  });

  it("resolves needsCommitter without deadlocking when another non-committer remains in requested_reviewers", async function () {
    const stateClient = new FakeStateClient({
      416: {
        reviewersAssignedForLabels: {},
        committerAssigned: false,
        needsCommitter: true,
        optedOutReviewers: ["committer1"],
        queuedAt: NOW - 2000,
      },
    });
    const config = {
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["committer1", "non-committer-a", "non-committer-b", "committer2"].filter(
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
    const comments: string[] = [];
    const pull = makePull({
      number: 416,
      user: { login: "ext-author", type: "User" },
      requested_reviewers: [{ login: "non-committer-b", type: "User" }],
    });

    await processPull(pull, config, stateClient, {
      nowMs: NOW,
      isCommitterFn: async (u: string) =>
        u === "committer1" || u === "committer2",
      approvedByFn: async () => ["non-committer-a"],
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested.push(reviewers);
      },
      removeLabelFn: async () => {},
      nextActionReviewersFn: async () => {},
    });

    assert.deepEqual(requested, [["committer2"]]);
    assert.equal(comments.length, 1);
    const saved = await stateClient.getPrState(416);
    assert.equal(saved.committerAssigned, true);
    assert.equal(saved.needsCommitter, false);
    assert.equal(saved.queuedAt, 0);
  });

  it("preserves Tier 0 FIFO priority for deferred committer escalation ahead of later-queued Tier 0 PRs", async function () {
    const T1 = NOW;
    const T2 = NOW + 60_000;
    const stateClient = new FakeStateClient({
      417: {
        reviewersAssignedForLabels: { Python: "non-committer-approver" },
        committerAssigned: false,
      },
      418: {
        queuedAt: T2,
        commentedAboutQueue: true,
      },
    });
    // committer1 is at 1/1 cap initially.
    stateClient.reviewerAssignments.recordAssignment("committer1", 900, T1 - 1000);

    const config = {
      getReviewersForLabel: (_label: string, exclude: string[]) =>
        ["committer1"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      getReviewersForLabels: (_labels: any[], exclude: string[]) => ({
        Python: ["committer1"].filter(
          (r) => !exclude.some((e) => e.toLowerCase() === r.toLowerCase())
        ),
      }),
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    const isCommitterFn = async (u: string) =>
      u === "committer1" || u === "committer-author";

    const approvedPr = makePull({
      number: 417,
      user: { login: "ext-author", type: "User" },
      requested_reviewers: [{ login: "non-committer-approver", type: "User" }],
    });
    const laterTier0Pr = makePull({
      number: 418,
      user: { login: "committer-author", type: "User" },
      labels: [
        { name: "Python" },
        { name: "ready-for-human" },
        { name: "pending-review-queue" },
      ],
    });

    // At T1, approvedPr defers committer escalation and applies pending-review-queue + queuedAt = T1, needsCommitter = true.
    const deferredLabels: string[] = [];
    const deferredComments: string[] = [];
    await processPull(approvedPr, config, stateClient, {
      nowMs: T1,
      isCommitterFn,
      approvedByFn: async () => ["non-committer-approver"],
      addLabelsFn: async (_pr: number, labels: string[]) => {
        deferredLabels.push(...labels);
      },
      addPrCommentFn: async (_pr: number, body: string) => {
        deferredComments.push(body);
      },
      requestPrReviewersFn: async () => {},
      nextActionReviewersFn: async () => {},
    });
    const deferred = await stateClient.getPrState(417);
    assert.equal(deferred.queuedAt, T1);
    assert.equal(deferred.needsCommitter, true);
    assert.deepEqual(deferredLabels, ["pending-review-queue"]);
    assert.equal(deferredComments.length, 1);
    assert(deferredComments[0].includes("All configured committers"));

    // Free 1 slot on committer1 -> processOpenPulls must assign PR #417 (queuedAt T1) ahead of PR #418 (queuedAt T2).
    stateClient.reviewerAssignments.removeAssignment("committer1", 900);
    const assignedOrder: number[] = [];
    await processOpenPulls([laterTier0Pr, approvedPr], config, stateClient, {
      nowMs: T2 + 1000,
      isCommitterFn,
      approvedByFn: async (p: any) =>
        p.number === 417 ? ["non-committer-approver"] : [],
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (prNum: number) => {
        assignedOrder.push(prNum);
      },
      addLabelsFn: async () => {},
      removeLabelFn: async () => {},
      nextActionReviewersFn: async () => {},
    });

    assert.deepEqual(assignedOrder, [417]);
    assert.equal((await stateClient.getPrState(417)).committerAssigned, true);
    assert.equal((await stateClient.getPrState(417)).needsCommitter, false);
  });

  it("persists cleared queue metadata on failing checks and preserves committer-queued bypassGatesForQueue PRs", async function () {
    // 1. Queued PR hitting failing checks persists queuedAt = 0 and commentedAboutQueue = false.
    const stateClient1 = new FakeStateClient({
      419: { queuedAt: NOW - 5000, commentedAboutQueue: true },
    });
    const removed1: string[] = [];
    const pull419 = makePull({
      number: 419,
      labels: [
        { name: "Python" },
        { name: "ready-for-human" },
        { name: "pending-review-queue" },
      ],
    });
    await processPull(pull419, fakeReviewerConfig, stateClient1, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: false }),
      removeLabelFn: async (_pr: number, label: string) => {
        removed1.push(label);
      },
      addPrCommentFn: async () => {},
    });
    assert.deepEqual(removed1, ["pending-review-queue"]);
    const saved419 = await stateClient1.getPrState(419);
    assert.equal(saved419.queuedAt, 0);
    assert.equal(saved419.commentedAboutQueue, false);

    // 2. Committer-queued PR (bypassGatesForQueue: true) drains even with failing checks / missing gates.
    const stateClient2 = new FakeStateClient({
      420: {
        queuedAt: NOW - 5000,
        commentedAboutQueue: true,
        bypassGatesForQueue: true,
      },
    });
    const requested420: string[][] = [];
    const pull420 = makePull({
      number: 420,
      body: UNATTESTED_BODY,
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
    });
    await processPull(pull420, fakeReviewerConfig, stateClient2, {
      nowMs: NOW,
      getChecksStatusFn: async () => ({ completed: true, succeeded: false }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr: number, reviewers: string[]) => {
        requested420.push(reviewers);
      },
      removeLabelFn: async () => {},
      nextActionReviewersFn: async () => {},
    });
    assert.equal(requested420.length, 1);
    const saved420 = await stateClient2.getPrState(420);
    assert.equal(saved420.bypassGatesForQueue, false);
    assert.equal(saved420.queuedAt, 0);
  });

  it("keeps needsCommitter PRs on the committer-escalation path even after sole committer opts out", async function () {
    const T1 = NOW - 3600 * 1000;
    const stateClient = new FakeStateClient({
      421: {
        reviewersAssignedForLabels: {},
        committerAssigned: false,
        needsCommitter: true,
        queuedAt: T1,
        commentedAboutQueue: true,
        optedOutReviewers: ["committer1"],
      },
    });
    const removedLabels: string[] = [];
    const requested: string[][] = [];
    const pull421 = makePull({
      number: 421,
      body: UNATTESTED_BODY,
      labels: [{ name: "Python" }, { name: "pending-review-queue" }],
      requested_reviewers: [],
    });

    // All remaining committers at capacity -> must stay queued and NOT strip queue via Gates 1-3.
    stateClient.reviewerAssignments.recordAssignment(
      "committer-capped",
      999,
      NOW - 1000
    );
    const cappedConfig = {
      ...fakeReviewerConfig,
      getOrderedReviewersForLabels: (_labels: any, exclusionList: string[]) => [
        {
          label: "Python",
          reviewers: ["committer1", "committer-capped"].filter(
            (r) => !exclusionList.includes(r)
          ),
        },
      ],
      getFallbackReviewers: () => [],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 1,
        windowDays: 10,
        reviewerOverrides: {},
      }),
    };
    await processPull(pull421, cappedConfig, stateClient, {
      nowMs: NOW,
      isCommitterFn: async (u) => u.startsWith("committer"),
      approvedByFn: async () => ["non-committer-a"],
      getChecksStatusFn: async () => ({ completed: true, succeeded: false }),
      addLabelsFn: async () => {},
      removeLabelFn: async (_pr, label) => {
        removedLabels.push(label);
      },
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr, revs) => {
        requested.push(revs);
      },
    });
    assert.deepEqual(removedLabels, []);
    assert.equal(requested.length, 0);
    const saved421 = await stateClient.getPrState(421);
    assert.equal(saved421.needsCommitter, true);
    assert.equal(saved421.queuedAt, T1);

    // If another committer approves while queued, recognizes approval without assigning a redundant committer.
    await processPull(pull421, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      isCommitterFn: async (u) => u.startsWith("committer"),
      approvedByFn: async () => ["non-committer-a", "committer2"],
      removeLabelFn: async (_pr, label) => {
        removedLabels.push(label);
      },
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr, revs) => {
        requested.push(revs);
      },
    });
    assert.equal(requested.length, 0);
    assert.deepEqual(removedLabels, ["pending-review-queue"]);
    const savedAfterApproval = await stateClient.getPrState(421);
    assert.equal(savedAfterApproval.committerAssigned, true);
    assert.equal(savedAfterApproval.needsCommitter, false);
    assert.equal(savedAfterApproval.queuedAt, 0);
  });

  it("does not escalate when another approver in the approvers list is already a committer", async function () {
    const stateClient = new FakeStateClient({
      422: {
        reviewersAssignedForLabels: { Python: "alice" },
        committerAssigned: false,
      },
    });
    const requested: string[][] = [];
    const pull422 = makePull({
      number: 422,
      labels: [{ name: "Python" }],
      requested_reviewers: [],
    });

    await processPull(pull422, fakeReviewerConfig, stateClient, {
      nowMs: NOW,
      isCommitterFn: async (u) => u === "bob",
      approvedByFn: async () => ["alice", "bob"],
      requestPrReviewersFn: async (_pr, revs) => {
        requested.push(revs);
      },
      addPrCommentFn: async () => {},
    });
    assert.equal(requested.length, 0);
    const saved = await stateClient.getPrState(422);
    assert.equal(saved.committerAssigned, true);
    assert.equal(saved.needsCommitter, false);
  });

  it("tries eligible reviewers on lower-priority matching labels before falling back to fallbackReviewers", async function () {
    const stateClient = new FakeStateClient({});
    const requested: string[][] = [];
    const pull423 = makePull({
      number: 423,
      labels: [{ name: "spanner" }, { name: "Java" }, { name: "ready-for-human" }],
    });
    const multiLabelConfig = {
      ...fakeReviewerConfig,
      getOrderedReviewersForLabels: () => [
        { label: "spanner", reviewers: ["spanner-ooo"] },
        { label: "Java", reviewers: ["java-rev"] },
      ],
      getFallbackReviewers: () => ["go-fallback"],
      getRateLimitConfig: () => ({
        maxReviewsPerWindow: 2,
        windowDays: 10,
        reviewerOverrides: { "spanner-ooo": 0 },
      }),
    };

    await processPull(pull423, multiLabelConfig, stateClient, {
      nowMs: NOW,
      isCommitterFn: async () => false,
      getChecksStatusFn: async () => ({ completed: true, succeeded: true }),
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr, revs) => {
        requested.push(revs);
      },
      nextActionReviewersFn: async () => {},
    });

    assert.deepEqual(requested, [["java-rev"]]);
    const saved = await stateClient.getPrState(423);
    assert.deepEqual(saved.reviewersAssignedForLabels, { Java: "java-rev" });
  });

  it("does not overwrite an active non-approving reviewer key when assigning a committer on a multi-label PR", async function () {
    const stateClient = new FakeStateClient({
      424: {
        reviewersAssignedForLabels: { spanner: "non-committer-a" },
        committerAssigned: false,
        needsCommitter: true,
        queuedAt: NOW - 1000,
      },
    });
    const requested: string[][] = [];
    const pull424 = makePull({
      number: 424,
      labels: [{ name: "spanner" }, { name: "Java" }, { name: "pending-review-queue" }],
      requested_reviewers: [{ login: "non-committer-a", type: "User" }],
    });
    const multiLabelConfig = {
      ...fakeReviewerConfig,
      getOrderedReviewersForLabels: () => [
        { label: "spanner", reviewers: ["committer-spanner"] },
        { label: "Java", reviewers: ["committer-java"] },
      ],
      getFallbackReviewers: () => [],
    };

    await processPull(pull424, multiLabelConfig, stateClient, {
      nowMs: NOW,
      isCommitterFn: async (u) => u.startsWith("committer"),
      approvedByFn: async () => [],
      addPrCommentFn: async () => {},
      requestPrReviewersFn: async (_pr, revs) => {
        requested.push(revs);
      },
      removeLabelFn: async () => {},
      nextActionReviewersFn: async () => {},
    });

    assert.deepEqual(requested, [["committer-spanner"]]);
    const saved = await stateClient.getPrState(424);
    assert.equal(saved.reviewersAssignedForLabels.spanner, "non-committer-a");
    assert.equal(saved.reviewersAssignedForLabels.Java, "committer-spanner");
    assert.equal(saved.getLabelForReviewer("non-committer-a"), "spanner");
    assert.equal(saved.getLabelForReviewer("committer-spanner"), "Java");
  });
});

export {};
