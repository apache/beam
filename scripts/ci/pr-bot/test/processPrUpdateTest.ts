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
  handleReadyForReview,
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

  it("handleReadyForReview defers to prioritized sweep when PRs are waiting in pending-review-queue", async function () {
    const stateClient = new FakeStateClient({});
    let processPullCalled = false;
    const pull = {
      number: 602,
      draft: false,
      labels: [{ name: "Python" }],
      requested_reviewers: [],
    };
    const mockClient = {
      rest: {
        issues: {
          listForRepo: async () => ({ data: [{ number: 599 }] }),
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

  it("handleReadyForReview processes PR immediately when pending-review-queue is empty", async function () {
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
        issues: {
          listForRepo: async () => ({ data: [] }),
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
});

export {};
