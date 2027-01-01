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

var assert = require("assert");
const {
  hasLabel,
  getLatestLabelAppliedAtMs,
  isBotLogin,
  isBotUser,
  isCommitterOrTrustedContributor,
  requestPrReviewers,
  getPullNumberFromPayload,
  getPrActionFromPayload,
  getRequestedReviewerFromPayload,
} = require("../shared/githubUtils");

describe("githubUtils", function () {
  describe("hasLabel()", function () {
    it("should return true when label object matches exactly", function () {
      const pull = {
        labels: [{ name: "awaiting triage" }, { name: "go" }],
      };
      assert.equal(hasLabel(pull, "awaiting triage"), true);
    });

    it("should return true when label object matches case-insensitively", function () {
      const pull = {
        labels: [{ name: "Awaiting Triage" }],
      };
      assert.equal(hasLabel(pull, "awaiting triage"), true);
      assert.equal(hasLabel(pull, "AWAITING TRIAGE"), true);
    });

    it("should return true when label is a string", function () {
      const pull = {
        labels: ["reassigned-reviewers", "go"],
      };
      assert.equal(hasLabel(pull, "reassigned-reviewers"), true);
      assert.equal(hasLabel(pull, "REASSIGNED-REVIEWERS"), true);
    });

    it("should return false when label is not present", function () {
      const pull = {
        labels: [{ name: "go" }, { name: "python" }],
      };
      assert.equal(hasLabel(pull, "awaiting triage"), false);
      assert.equal(hasLabel(pull, "reassigned-reviewers"), false);
    });

    it("should return false when pull or labels are empty or missing", function () {
      assert.equal(hasLabel({}, "awaiting triage"), false);
      assert.equal(hasLabel({ labels: [] }, "awaiting triage"), false);
      assert.equal(hasLabel(null, "awaiting triage"), false);
    });
  });

  describe("getLatestLabelAppliedAtMs()", function () {
    it("returns the latest labeled timestamp case-insensitively and ignores unrelated events", async function () {
      const mockClient = {
        rest: { issues: { listEvents: "listEvents" } },
        paginate: async () => [
          {
            event: "labeled",
            label: { name: "Next Action: Author" },
            created_at: "2026-12-21T11:29:24Z",
          },
          {
            event: "unlabeled",
            label: { name: "Next Action: Author" },
            created_at: "2026-12-23T10:27:29Z",
          },
          {
            event: "labeled",
            label: { name: "next action: author" },
            created_at: "2026-12-23T10:41:44Z",
          },
          {
            event: "labeled",
            label: { name: "Next Action: Reviewers" },
            created_at: "2026-12-23T10:56:40Z",
          },
        ],
      };

      const latest = await getLatestLabelAppliedAtMs(
        41763,
        "Next Action: Author",
        mockClient
      );
      assert.equal(latest, Date.parse("2026-12-23T10:41:44Z"));
    });

    it("returns null when the label was never applied", async function () {
      const mockClient = {
        rest: { issues: { listEvents: "listEvents" } },
        paginate: async () => [
          {
            event: "labeled",
            label: { name: "python" },
            created_at: "2026-12-23T10:00:00Z",
          },
        ],
      };

      const latest = await getLatestLabelAppliedAtMs(
        41763,
        "Next Action: Author",
        mockClient
      );
      assert.equal(latest, null);
    });
  });

  describe("requestPrReviewers()", function () {
    it("should request review for each reviewer via the GitHub client", async function () {
      const requested: string[][] = [];
      const mockClient = {
        rest: {
          pulls: {
            requestReviewers: async ({
              reviewers,
            }: {
              reviewers: string[];
            }) => {
              requested.push(reviewers);
            },
          },
        },
      };
      await requestPrReviewers(123, ["reviewer1", "reviewer2"], mockClient);
      assert.deepEqual(requested, [["reviewer1"], ["reviewer2"]]);
    });

    it("should continue best-effort if requesting a reviewer fails", async function () {
      const requested: string[][] = [];
      const mockClient = {
        rest: {
          pulls: {
            requestReviewers: async ({
              reviewers,
            }: {
              reviewers: string[];
            }) => {
              if (reviewers[0] === "nonCollaborator") {
                throw new Error(
                  "Reviews may only be requested from collaborators."
                );
              }
              requested.push(reviewers);
            },
          },
        },
      };
      await requestPrReviewers(
        123,
        ["nonCollaborator", "collaboratorReviewer"],
        mockClient
      );
      assert.deepEqual(requested, [["collaboratorReviewer"]]);
    });
  });

  describe("bot and authorization helpers", function () {
    it("detects bot logins and bot user objects", function () {
      assert.equal(isBotLogin("dependabot[bot]"), true);
      assert.equal(isBotLogin("github-actions[bot]"), true);
      assert.equal(isBotLogin("github-actions"), true);
      assert.equal(isBotLogin("octocat"), false);
      assert.equal(isBotUser({ login: "custom", type: "Bot" }), true);
      assert.equal(isBotUser({ login: "octocat", type: "User" }), false);
    });

    it("authorizes trusted contributors without calling committer API", async function () {
      let committerApiCalled = false;
      const fakeConfig = {
        isTrustedContributor: (u: string) => u.toLowerCase() === "trusteddev",
      };
      const allowed = await isCommitterOrTrustedContributor(
        "TrustedDev",
        fakeConfig,
        async () => {
          committerApiCalled = true;
          return false;
        }
      );
      assert.equal(allowed, true);
      assert.equal(committerApiCalled, false);
    });

    it("falls back to committer check for non-trusted users", async function () {
      const fakeConfig = { isTrustedContributor: () => false };
      assert.equal(
        await isCommitterOrTrustedContributor(
          "committer1",
          fakeConfig,
          async () => true
        ),
        true
      );
      assert.equal(
        await isCommitterOrTrustedContributor(
          "external1",
          fakeConfig,
          async () => false
        ),
        false
      );
      assert.equal(
        await isCommitterOrTrustedContributor(
          "unknown",
          fakeConfig,
          async () => {
            const err: any = new Error("Not Found");
            err.status = 404;
            throw err;
          }
        ),
        false
      );
      await assert.rejects(
        () =>
          isCommitterOrTrustedContributor(
            "committer1",
            fakeConfig,
            async () => {
              const err: any = new Error("Internal Server Error");
              err.status = 500;
              throw err;
            }
          ),
        /Internal Server Error/
      );
    });
  });

  describe("PR signal env-var helpers", function () {
    it("getPullNumberFromPayload() reads payload first, then PR_SIGNAL_PR_NUMBER", function () {
      assert.equal(getPullNumberFromPayload({ issue: { number: 12 } }, {}), 12);
      assert.equal(
        getPullNumberFromPayload({ pull_request: { number: 34 } }, {}),
        34
      );
      assert.equal(
        getPullNumberFromPayload({}, { PR_SIGNAL_PR_NUMBER: "42084" }),
        42084
      );
      assert.equal(
        getPullNumberFromPayload({}, { PR_SIGNAL_PR_NUMBER: "0" }),
        undefined
      );
      assert.equal(
        getPullNumberFromPayload(
          {},
          { PR_SIGNAL_PR_NUMBER: "99999999999999999999" }
        ),
        undefined
      );
      assert.equal(
        getPullNumberFromPayload({}, { PR_SIGNAL_PR_NUMBER: "bad" }),
        undefined
      );
    });

    it("getPrActionFromPayload() prefers PR_SIGNAL_ACTION and ignores workflow_run action", function () {
      assert.equal(
        getPrActionFromPayload(
          { action: "completed", workflow_run: {} },
          { PR_SIGNAL_ACTION: "synchronize" }
        ),
        "synchronize"
      );
      assert.equal(
        getPrActionFromPayload({ action: "completed", workflow_run: {} }, {}),
        undefined
      );
      assert.equal(
        getPrActionFromPayload({ action: "ready_for_review" }, {}),
        "ready_for_review"
      );
    });

    it("getRequestedReviewerFromPayload() reads payload first, then PR_SIGNAL_REQUESTED_REVIEWER_*", function () {
      assert.deepEqual(
        getRequestedReviewerFromPayload(
          { requested_reviewer: { login: "alice", type: "User" } },
          {}
        ),
        { login: "alice", type: "User" }
      );
      assert.deepEqual(
        getRequestedReviewerFromPayload(
          {},
          {
            PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "bob",
            PR_SIGNAL_REQUESTED_REVIEWER_TYPE: "User",
          }
        ),
        { login: "bob", type: "User" }
      );
      assert.deepEqual(
        getRequestedReviewerFromPayload(
          {},
          { PR_SIGNAL_REQUESTED_REVIEWER_LOGIN: "carol" }
        ),
        { login: "carol" }
      );
      assert.equal(getRequestedReviewerFromPayload({}, {}), undefined);
    });
  });
});

export {};
