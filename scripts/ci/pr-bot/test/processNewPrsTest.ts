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
});

export {};
