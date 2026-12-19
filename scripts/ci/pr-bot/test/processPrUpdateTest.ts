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
const { clearStaleReviewedByGeminiLabel } = require("../processPrUpdate");

describe("clearStaleReviewedByGeminiLabel", function () {
  it("removes stale reviewed-by-gemini on open non-draft PRs without ready-for-human", async function () {
    const removed: [number, string][] = [];
    const pull = {
      number: 501,
      state: "open",
      draft: false,
      labels: [{ name: "Python" }, { name: "reviewed-by-gemini" }],
    };

    const result = await clearStaleReviewedByGeminiLabel(
      pull,
      async (prNum: number, label: string) => {
        removed.push([prNum, label]);
      }
    );

    assert.equal(result, true);
    assert.deepEqual(removed, [[501, "reviewed-by-gemini"]]);
    assert.deepEqual(pull.labels, [{ name: "Python" }]);
  });

  it("preserves reviewed-by-gemini when ready-for-human is already present", async function () {
    const removed: [number, string][] = [];
    const pull = {
      number: 502,
      state: "open",
      draft: false,
      labels: [
        { name: "Python" },
        { name: "reviewed-by-gemini" },
        { name: "ready-for-human" },
      ],
    };

    const result = await clearStaleReviewedByGeminiLabel(
      pull,
      async (prNum: number, label: string) => {
        removed.push([prNum, label]);
      }
    );

    assert.equal(result, false);
    assert.deepEqual(removed, []);
    assert.equal(pull.labels.length, 3);
  });

  it("skips draft or non-open PRs without mutating labels", async function () {
    const removed: [number, string][] = [];
    const draftPull = {
      number: 503,
      state: "open",
      draft: true,
      labels: [{ name: "reviewed-by-gemini" }],
    };
    const closedPull = {
      number: 504,
      state: "closed",
      draft: false,
      labels: [{ name: "reviewed-by-gemini" }],
    };

    assert.equal(
      await clearStaleReviewedByGeminiLabel(
        draftPull,
        async (prNum: number, label: string) => {
          removed.push([prNum, label]);
        }
      ),
      false
    );
    assert.equal(
      await clearStaleReviewedByGeminiLabel(
        closedPull,
        async (prNum: number, label: string) => {
          removed.push([prNum, label]);
        }
      ),
      false
    );
    assert.deepEqual(removed, []);
    assert.equal(draftPull.labels.length, 1);
    assert.equal(closedPull.labels.length, 1);
  });

  it("filters in-memory labels on 404 but preserves them on non-404 errors", async function () {
    const pull404 = {
      number: 505,
      state: "open",
      draft: false,
      labels: [{ name: "Python" }, { name: "reviewed-by-gemini" }],
    };
    const res404 = await clearStaleReviewedByGeminiLabel(pull404, async () => {
      const err: any = new Error("Not Found");
      err.status = 404;
      throw err;
    });
    assert.equal(res404, true);
    assert.deepEqual(pull404.labels, [{ name: "Python" }]);

    const pull500 = {
      number: 506,
      state: "open",
      draft: false,
      labels: [{ name: "Python" }, { name: "reviewed-by-gemini" }],
    };
    const res500 = await clearStaleReviewedByGeminiLabel(pull500, async () => {
      const err: any = new Error("Internal Server Error");
      err.status = 500;
      throw err;
    });
    assert.equal(res500, false);
    assert.deepEqual(pull500.labels, [
      { name: "Python" },
      { name: "reviewed-by-gemini" },
    ]);
  });
});

export {};
