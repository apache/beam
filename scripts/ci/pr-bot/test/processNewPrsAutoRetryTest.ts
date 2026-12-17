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
const { processPull } = require("../processNewPrs");
const { Pr } = require("../shared/pr");

class FakeStateClient {
  public prStates: { [num: number]: any } = {};

  constructor(initialPrStates: { [num: number]: any } = {}) {
    for (const [num, state] of Object.entries(initialPrStates)) {
      this.prStates[Number(num)] = new Pr(state);
    }
  }

  async getPrState(prNumber: number) {
    return new Pr(this.prStates[prNumber] || {});
  }

  async writePrState(prNumber: number, newState: any) {
    this.prStates[prNumber] = new Pr(newState);
  }
}

const fakeReviewerConfig = {
  getReviewersForLabels: () => ({ Python: ["reviewer1"] }),
  getFallbackReviewers: () => ["fallback1"],
};

function makePull(overrides: any = {}) {
  return {
    number: 304,
    title: "Fix flaky test",
    draft: false,
    state: "open",
    created_at: new Date(Date.now() - 60 * 60 * 1000).toISOString(),
    user: { login: "author1", type: "User" },
    head: { sha: "sha-retry-test" },
    labels: [{ name: "Python" }],
    requested_reviewers: [],
    ...overrides,
  };
}

describe("processNewPrs auto-retry", function () {
  it("auto-retries failed PreCommit runs once before posting failing-checks comment", async function () {
    const stateClient = new FakeStateClient({});
    const comments: string[] = [];
    let retryCalls = 0;
    const pull = makePull({ number: 304 });

    const deps = {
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
      addPrCommentFn: async (_pr: number, body: string) => {
        comments.push(body);
      },
    };

    // First failure -> triggers retry and suppresses failing-checks comment.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(retryCalls, 1);
    assert.deepEqual(comments, []);

    // Second failure -> retry budget exhausted, posts failing-checks notice.
    await processPull(pull, fakeReviewerConfig, stateClient, deps);
    assert.equal(retryCalls, 2);
    assert.equal(comments.length, 1);
    assert(comments[0].includes("Checks are failing"));

    // Active rerun or transient retry error (deferredRetry: true) must NOT post failing-checks notice.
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
});

export {};
