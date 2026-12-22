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
const { ReviewerRateLimiter } = require("../shared/reviewerRateLimiter");

const ONE_DAY_MS = 24 * 60 * 60 * 1000;

describe("ReviewerRateLimiter", function () {
  const NOW = Date.parse("2026-12-15T12:00:00Z");
  const DEFAULT_CFG = {
    maxReviewsPerWindow: 10,
    windowDays: 10,
    reviewerOverrides: {},
  };

  it("counts assignments globally across a rolling 10-day window and expires older entries", function () {
    const limiter = new ReviewerRateLimiter({});
    // 10 recent assignments within trailing 10 days + 2 older ones from 11 days ago.
    for (let i = 1; i <= 10; i++) {
      limiter.recordAssignment("Alice", 100 + i, NOW - i * ONE_DAY_MS + 1000);
    }
    limiter.recordAssignment("alice", 50, NOW - 11 * ONE_DAY_MS);
    limiter.recordAssignment("ALICE", 51, NOW - 15 * ONE_DAY_MS);

    assert.equal(limiter.getRecentCount("alice", 10, NOW), 10);
    assert.equal(limiter.hasCapacity("alice", DEFAULT_CFG, NOW), false);

    // One day later, the oldest in-window entry falls out of the 10-day window.
    assert.equal(limiter.getRecentCount("alice", 10, NOW + ONE_DAY_MS), 9);
    assert.equal(
      limiter.hasCapacity("alice", DEFAULT_CFG, NOW + ONE_DAY_MS),
      true
    );
  });

  it("returns empty string when all candidates are at capacity (never bypasses cap)", function () {
    const limiter = new ReviewerRateLimiter({});
    const cfg = { maxReviewsPerWindow: 2, windowDays: 10, reviewerOverrides: {} };
    limiter.recordAssignment("alice", 1, NOW - ONE_DAY_MS);
    limiter.recordAssignment("alice", 2, NOW - ONE_DAY_MS);
    limiter.recordAssignment("bob", 3, NOW - ONE_DAY_MS);
    limiter.recordAssignment("bob", 4, NOW - ONE_DAY_MS);

    const chosen = limiter.selectReviewerWithCapacity(
      ["alice", "bob"],
      {},
      cfg,
      NOW
    );
    assert.equal(chosen, "");
  });

  it("picks the eligible reviewer with lowest rolling count and breaks ties by least-recently-assigned", function () {
    const limiter = new ReviewerRateLimiter({});
    const cfg = { maxReviewsPerWindow: 5, windowDays: 10, reviewerOverrides: {} };
    limiter.recordAssignment("alice", 1, NOW - 2 * ONE_DAY_MS);
    limiter.recordAssignment("alice", 2, NOW - ONE_DAY_MS);
    limiter.recordAssignment("bob", 3, NOW - ONE_DAY_MS);
    limiter.recordAssignment("carol", 4, NOW - ONE_DAY_MS);

    // bob and carol both have count 1 (< alice's 2); carol was assigned less recently.
    const chosen = limiter.selectReviewerWithCapacity(
      ["alice", "bob", "carol"],
      {
        alice: NOW - 5 * ONE_DAY_MS,
        bob: NOW - 1 * ONE_DAY_MS,
        carol: NOW - 3 * ONE_DAY_MS,
      },
      cfg,
      NOW
    );
    assert.equal(chosen, "carol");

    // Case-insensitive lookup against dateOfLastReviewAssignment keys.
    const chosenMixedCase = limiter.selectReviewerWithCapacity(
      ["Bob", "Carol"],
      {
        bob: NOW - 1 * ONE_DAY_MS,
        CAROL: NOW - 3 * ONE_DAY_MS,
      },
      cfg,
      NOW
    );
    assert.equal(chosenMixedCase, "Carol");
  });

  it("respects per-reviewer overrides including 0 when OOO (case-insensitive)", function () {
    const limiter = new ReviewerRateLimiter({});
    const cfg = {
      maxReviewsPerWindow: 10,
      windowDays: 10,
      reviewerOverrides: {
        Alice: 0,
        bob: 1,
      },
    };

    assert.equal(limiter.hasCapacity("alice", cfg, NOW), false);
    assert.equal(limiter.hasCapacity("bob", cfg, NOW), true);
    limiter.recordAssignment("bob", 200, NOW - 1000);
    assert.equal(limiter.hasCapacity("bob", cfg, NOW), false);
  });

  it("deduplicates repeated records for the same PR and refunds slots on removeAssignment", function () {
    const limiter = new ReviewerRateLimiter({});
    limiter.recordAssignment("alice", 300, NOW - 2 * ONE_DAY_MS);
    limiter.recordAssignment("alice", 300, NOW - ONE_DAY_MS);
    assert.equal(limiter.getRecentCount("alice", 10, NOW), 1);

    assert.equal(limiter.removeAssignment("ALICE", 300), true);
    assert.equal(limiter.getRecentCount("alice", 10, NOW), 0);
    assert.equal(limiter.removeAssignment("alice", 300), false);
  });

  it("prunes assignments older than retention threshold", function () {
    const limiter = new ReviewerRateLimiter({});
    limiter.recordAssignment("alice", 1, NOW - 45 * ONE_DAY_MS);
    limiter.recordAssignment("alice", 2, NOW - 5 * ONE_DAY_MS);
    limiter.recordAssignment("bob", 3, NOW - 40 * ONE_DAY_MS);

    limiter.prune(10, NOW);
    assert.deepEqual(Object.keys(limiter.assignments), ["alice"]);
    assert.equal(limiter.assignments["alice"].length, 1);
    assert.equal(limiter.assignments["alice"][0].prNumber, 2);
  });

  it("selectCommitterWithCapacity picks lowest-count committer, falls back once, and returns empty when all committers are capped", async function () {
    const limiter = new ReviewerRateLimiter({});
    const cfg = {
      maxReviewsPerWindow: 2,
      windowDays: 10,
      reviewerOverrides: {},
    };
    limiter.recordAssignment("committer1", 1, NOW - 1000);
    const isCommitter = async (u: string) =>
      u === "committer1" || u === "committer2" || u === "fallback-committer";

    // Picks committer2 (0 assignments) over committer1 (1 assignment) and skips non-committer.
    const chosen = await limiter.selectCommitterWithCapacity(
      ["non-committer", "committer1", "committer2"],
      ["fallback-committer"],
      {},
      cfg,
      isCommitter,
      NOW
    );
    assert.equal(chosen, "committer2");

    // When primary committers are capped, falls back to fallback-committer.
    limiter.recordAssignment("committer1", 2, NOW - 1000);
    limiter.recordAssignment("committer2", 3, NOW - 1000);
    limiter.recordAssignment("committer2", 4, NOW - 1000);
    const fallbackChosen = await limiter.selectCommitterWithCapacity(
      ["non-committer", "committer1", "committer2"],
      ["fallback-committer"],
      {},
      cfg,
      isCommitter,
      NOW
    );
    assert.equal(fallbackChosen, "fallback-committer");

    // When all committers are capped (even with non-committer still under cap), returns "".
    limiter.recordAssignment("fallback-committer", 5, NOW - 1000);
    limiter.recordAssignment("fallback-committer", 6, NOW - 1000);
    const noneChosen = await limiter.selectCommitterWithCapacity(
      ["non-committer", "committer1", "committer2"],
      ["fallback-committer"],
      {},
      cfg,
      isCommitter,
      NOW
    );
    assert.equal(noneChosen, "");
  });

  it("handles non-finite caps/windows and array reviewerOverrides safely", function () {
    const limiter = new ReviewerRateLimiter({});
    const badCfg: any = {
      maxReviewsPerWindow: Number.NaN,
      windowDays: Number.POSITIVE_INFINITY,
      reviewerOverrides: [0, 1],
    };
    assert.equal(limiter.getCapForReviewer("alice", badCfg), 10);
    assert.equal(limiter.getRecentCount("alice", Number.NaN, NOW), 0);

    const nanOverrideCfg: any = {
      maxReviewsPerWindow: 4,
      windowDays: 10,
      reviewerOverrides: { alice: Number.NaN, bob: Number.POSITIVE_INFINITY },
    };
    assert.equal(limiter.getCapForReviewer("alice", nanOverrideCfg), 4);
    assert.equal(limiter.getCapForReviewer("bob", nanOverrideCfg), 4);
  });
});

export {};
