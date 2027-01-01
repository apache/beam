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
  isGeminiReviewOnlyComment,
  hasBlockingAutomatedReview,
  getTriggerTimestampMs,
  setNextActionReviewers,
  processPrComment,
  processPrAction,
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

const fakeReviewerConfig = {
  getReviewersForLabels: () => ({ python: ["alice", "bob"] }),
  getReviewersForLabel: () => ["alice", "bob"],
  getFallbackReviewers: () => ["carol"],
  isTrustedContributor: () => false,
};

describe("processPrUpdate", function () {
  describe("helpers", function () {
    it("isGeminiReviewOnlyComment() matches standalone /gemini review comments only", function () {
      assert.equal(isGeminiReviewOnlyComment("/gemini review"), true);
      assert.equal(isGeminiReviewOnlyComment("  /gemini   review \n"), true);
      assert.equal(isGeminiReviewOnlyComment("/GEMINI REVIEW"), true);
      assert.equal(
        isGeminiReviewOnlyComment("Addressed comments.\n\n/gemini review"),
        false
      );
      assert.equal(isGeminiReviewOnlyComment("Done, PTAL"), false);
      assert.equal(isGeminiReviewOnlyComment(""), false);
      assert.equal(isGeminiReviewOnlyComment(undefined), false);
    });

    it("hasBlockingAutomatedReview() detects reviewed-by-gemini without ready-for-human", function () {
      assert.equal(
        hasBlockingAutomatedReview({
          labels: [{ name: "reviewed-by-gemini" }, { name: "python" }],
        }),
        true
      );
      assert.equal(
        hasBlockingAutomatedReview({
          labels: ["Reviewed-By-Gemini"],
        }),
        true
      );
      assert.equal(
        hasBlockingAutomatedReview({
          labels: [{ name: "reviewed-by-gemini" }, { name: "ready-for-human" }],
        }),
        false
      );
      assert.equal(
        hasBlockingAutomatedReview({
          labels: [{ name: "python" }],
        }),
        false
      );
    });

    it("getTriggerTimestampMs() extracts workflow_run or comment timestamps", function () {
      assert.equal(
        getTriggerTimestampMs({
          workflow_run: { created_at: "2026-12-23T10:21:20Z" },
        }),
        Date.parse("2026-12-23T10:21:20Z")
      );
      assert.equal(
        getTriggerTimestampMs({
          comment: { created_at: "2026-12-23T10:21:37Z" },
        }),
        Date.parse("2026-12-23T10:21:37Z")
      );
      assert.equal(getTriggerTimestampMs({}), null);
      assert.equal(
        getTriggerTimestampMs({ workflow_run: { created_at: "not-a-date" } }),
        null
      );
    });
  });

  describe("setNextActionReviewers()", function () {
    it("skips shifting attention when reviewed-by-gemini is present without ready-for-human", async function () {
      const stateClient = new FakeStateClient({
        41763: {
          reviewersAssignedForLabels: { python: "damccorm" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      let labelEventsCalled = false;
      const pull = {
        number: 41763,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "tvalentyn", type: "User" }],
        labels: [
          { name: "python" },
          { name: "reviewed-by-gemini" },
          { name: "Next Action: Author" },
        ],
      };

      await setNextActionReviewers(
        { workflow_run: { created_at: "2026-12-23T10:21:20Z" } },
        pull,
        stateClient,
        {
          nextActionReviewersFn: async () => {
            setReviewersCalled = true;
          },
          getLatestLabelAppliedAtMsFn: async () => {
            labelEventsCalled = true;
            return null;
          },
        }
      );

      assert.equal(setReviewersCalled, false);
      assert.equal(labelEventsCalled, false);
      assert.equal((await stateClient.getPrState(41763)).nextAction, "Author");
    });

    it("skips stale workflow_run event superseded by a newer Next Action: Author label", async function () {
      const stateClient = new FakeStateClient({
        42159: {
          reviewersAssignedForLabels: { website: "damccorm" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      const pull = {
        number: 42159,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "damccorm", type: "User" }],
        labels: [
          { name: "website" },
          { name: "reviewed-by-gemini" },
          { name: "ready-for-human" },
          { name: "Next Action: Author" },
        ],
      };

      await setNextActionReviewers(
        { workflow_run: { created_at: "2026-12-23T10:21:20Z" } },
        pull,
        stateClient,
        {
          nextActionReviewersFn: async () => {
            setReviewersCalled = true;
          },
          getLatestLabelAppliedAtMsFn: async () =>
            Date.parse("2026-12-23T10:41:44Z"),
        }
      );

      assert.equal(setReviewersCalled, false);
      assert.equal((await stateClient.getPrState(42159)).nextAction, "Author");
    });

    it("shifts attention to reviewers when push is newer than Next Action: Author and PR is ready-for-human", async function () {
      const stateClient = new FakeStateClient({
        42160: {
          reviewersAssignedForLabels: { python: "damccorm" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      const pull = {
        number: 42160,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "damccorm", type: "User" }],
        labels: [
          { name: "python" },
          { name: "reviewed-by-gemini" },
          { name: "ready-for-human" },
          { name: "Next Action: Author" },
        ],
      };

      await setNextActionReviewers(
        { workflow_run: { created_at: "2026-12-23T11:00:00Z" } },
        pull,
        stateClient,
        {
          nextActionReviewersFn: async () => {
            setReviewersCalled = true;
          },
          getLatestLabelAppliedAtMsFn: async () =>
            Date.parse("2026-12-23T10:41:44Z"),
        }
      );

      assert.equal(setReviewersCalled, true);
      assert.equal(
        (await stateClient.getPrState(42160)).nextAction,
        "Reviewers"
      );
    });

    it("shifts attention to reviewers on legacy PRs without reviewed-by-gemini when push is newer", async function () {
      const stateClient = new FakeStateClient({
        41000: {
          reviewersAssignedForLabels: { python: "alice" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      const pull = {
        number: 41000,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [],
        labels: [{ name: "python" }, { name: "Next Action: Author" }],
      };

      await setNextActionReviewers(
        { workflow_run: { created_at: "2026-12-23T11:00:00Z" } },
        pull,
        stateClient,
        {
          nextActionReviewersFn: async () => {
            setReviewersCalled = true;
          },
          getLatestLabelAppliedAtMsFn: async () =>
            Date.parse("2026-12-23T10:00:00Z"),
        }
      );

      assert.equal(setReviewersCalled, true);
      assert.equal(
        (await stateClient.getPrState(41000)).nextAction,
        "Reviewers"
      );
    });
  });

  describe("processPrComment()", function () {
    it("does not shift attention to reviewers on standalone /gemini review comment", async function () {
      const stateClient = new FakeStateClient({
        42339: {
          reviewersAssignedForLabels: { python: "alice" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      const pull = {
        number: 42339,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "alice", type: "User" }],
        labels: [
          { name: "python" },
          { name: "reviewed-by-gemini" },
          { name: "ready-for-human" },
          { name: "Next Action: Author" },
        ],
      };
      const payload = {
        sender: { login: "author1", type: "User" },
        issue: {
          number: 42339,
          user: { login: "author1" },
          labels: pull.labels,
        },
        comment: {
          body: "/gemini review",
          created_at: "2026-12-23T11:00:00Z",
        },
      };

      await processPrComment(payload, pull, stateClient, fakeReviewerConfig, {
        processCommandFn: async () => false,
        nextActionReviewersFn: async () => {
          setReviewersCalled = true;
        },
        getLatestLabelAppliedAtMsFn: async () =>
          Date.parse("2026-12-23T10:00:00Z"),
      });

      assert.equal(setReviewersCalled, false);
      assert.equal((await stateClient.getPrState(42339)).nextAction, "Author");
    });

    it("does not shift attention on author comment while Gemini blocking findings remain open", async function () {
      const stateClient = new FakeStateClient({
        42420: {
          reviewersAssignedForLabels: { java: "alice" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      const pull = {
        number: 42420,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "alice", type: "User" }],
        labels: [
          { name: "java" },
          { name: "reviewed-by-gemini" },
          { name: "Next Action: Author" },
        ],
      };
      const payload = {
        sender: { login: "author1", type: "User" },
        issue: {
          number: 42420,
          user: { login: "author1" },
          labels: pull.labels,
        },
        comment: {
          body: "I will clean this up tomorrow.",
          created_at: "2026-12-23T11:00:00Z",
        },
      };

      await processPrComment(payload, pull, stateClient, fakeReviewerConfig, {
        processCommandFn: async () => false,
        nextActionReviewersFn: async () => {
          setReviewersCalled = true;
        },
      });

      assert.equal(setReviewersCalled, false);
      assert.equal((await stateClient.getPrState(42420)).nextAction, "Author");
    });

    it("shifts attention on substantive author comment when PR has ready-for-human", async function () {
      const stateClient = new FakeStateClient({
        42421: {
          reviewersAssignedForLabels: { java: "alice" },
          nextAction: "Author",
        },
      });
      let setReviewersCalled = false;
      const pull = {
        number: 42421,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "alice", type: "User" }],
        labels: [
          { name: "java" },
          { name: "reviewed-by-gemini" },
          { name: "ready-for-human" },
          { name: "Next Action: Author" },
        ],
      };
      const payload = {
        sender: { login: "author1", type: "User" },
        issue: {
          number: 42421,
          user: { login: "author1" },
          labels: pull.labels,
        },
        comment: {
          body: "Addressed your comments, PTAL!\n\n/gemini review",
          created_at: "2026-12-23T11:00:00Z",
        },
      };

      await processPrComment(payload, pull, stateClient, fakeReviewerConfig, {
        processCommandFn: async () => false,
        nextActionReviewersFn: async () => {
          setReviewersCalled = true;
        },
        getLatestLabelAppliedAtMsFn: async () =>
          Date.parse("2026-12-23T10:00:00Z"),
      });

      assert.equal(setReviewersCalled, true);
      assert.equal(
        (await stateClient.getPrState(42421)).nextAction,
        "Reviewers"
      );
    });
  });

  describe("processPrAction()", function () {
    it("ignores stale converted_to_draft when PR is no longer a draft", async function () {
      const stateClient = new FakeStateClient({
        42500: {
          reviewersAssignedForLabels: { python: "alice" },
          nextAction: "Reviewers",
        },
      });
      let setAuthorCalled = false;
      const pull = {
        number: 42500,
        draft: false,
        user: { login: "author1" },
        labels: [{ name: "python" }, { name: "Next Action: Reviewers" }],
      };

      await processPrAction(
        "converted_to_draft",
        { workflow_run: { created_at: "2026-12-23T10:00:00Z" } },
        pull,
        stateClient,
        fakeReviewerConfig,
        {
          nextActionAuthorFn: async () => {
            setAuthorCalled = true;
          },
        }
      );

      assert.equal(setAuthorCalled, false);
      assert.equal(
        (await stateClient.getPrState(42500)).nextAction,
        "Reviewers"
      );
    });

    it("sets Next Action: Author on converted_to_draft when PR is still a draft", async function () {
      const stateClient = new FakeStateClient({
        42501: {
          reviewersAssignedForLabels: { python: "alice" },
          nextAction: "Reviewers",
        },
      });
      let setAuthorCalled = false;
      const pull = {
        number: 42501,
        draft: true,
        user: { login: "author1" },
        labels: [{ name: "python" }, { name: "Next Action: Reviewers" }],
      };

      await processPrAction(
        "converted_to_draft",
        { workflow_run: { created_at: "2026-12-23T10:00:00Z" } },
        pull,
        stateClient,
        fakeReviewerConfig,
        {
          nextActionAuthorFn: async () => {
            setAuthorCalled = true;
          },
        }
      );

      assert.equal(setAuthorCalled, true);
      assert.equal((await stateClient.getPrState(42501)).nextAction, "Author");
    });

    it("records requested reviewer on review_requested without overriding Next Action: Author while blocked on Gemini", async function () {
      const stateClient = new FakeStateClient({});
      let setReviewersCalled = false;
      const pull = {
        number: 42502,
        draft: false,
        user: { login: "author1" },
        requested_reviewers: [{ login: "alice", type: "User" }],
        labels: [
          { name: "python" },
          { name: "reviewed-by-gemini" },
          { name: "Next Action: Author" },
        ],
      };

      await processPrAction(
        "review_requested",
        {
          requested_reviewer: { login: "alice", type: "User" },
          workflow_run: { created_at: "2026-12-23T10:00:00Z" },
        },
        pull,
        stateClient,
        fakeReviewerConfig,
        {
          nextActionReviewersFn: async () => {
            setReviewersCalled = true;
          },
        }
      );

      assert.equal(setReviewersCalled, false);
      assert.deepEqual(
        (await stateClient.getPrState(42502)).reviewersAssignedForLabels,
        { python: "alice" }
      );
    });
  });
});

export {};
