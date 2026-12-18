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
const { Pr } = require("../shared/pr");
describe("Pr", function () {
  describe("getLabelForReviewer()", function () {
    it("should return the label a reviewer is assigned to", function () {
      let testPr = new Pr({});
      testPr.reviewersAssignedForLabels = {
        Go: "testReviewer1",
        Java: "testReviewer2",
        Python: "testReviewer3",
      };
      assert.equal("Go", testPr.getLabelForReviewer("testReviewer1"));
      assert.equal("Go", testPr.getLabelForReviewer("TESTREVIEWER1"));
      assert.equal("Java", testPr.getLabelForReviewer("testReviewer2"));
      assert.equal("Python", testPr.getLabelForReviewer("testReviewer3"));
    });

    it("should return an empty string when a reviewer is not assigned", function () {
      let testPr = new Pr({});
      testPr.reviewersAssignedForLabels = {
        Go: "testReviewer1",
        Java: "testReviewer2",
        Python: "testReviewer3",
      };
      assert.equal("", testPr.getLabelForReviewer("testReviewer4"));
    });
  });

  describe("reviewersAssignedAt", function () {
    it("should default to 0 when not provided", function () {
      let testPr = new Pr({});
      assert.equal(testPr.reviewersAssignedAt, 0);
    });

    it("should retain reviewersAssignedAt when provided in dictionary", function () {
      let timestamp = 1700000000000;
      let testPr = new Pr({ reviewersAssignedAt: timestamp });
      assert.equal(testPr.reviewersAssignedAt, timestamp);
    });
  });

  describe("gating fields", function () {
    it("should default gating reminder timestamps to 0", function () {
      const testPr = new Pr({});
      assert.equal(testPr.lastMissingAttestationCommentAt, 0);
      assert.equal(testPr.lastAutomatedReviewCommentAt, 0);
      assert.equal(testPr.needsCommitter, false);
      assert.equal(testPr.queuedAt, 0);
      assert.equal(testPr.commentedAboutQueue, false);
      assert.equal(testPr.bypassGatesForQueue, false);
      assert.deepEqual(testPr.optedOutReviewers, []);
      assert.equal(testPr.firstAwaitingAutomatedReviewAt, 0);
      assert.equal(testPr.lastAutomatedReviewFallbackCommentAt, 0);
    });

    it("should deserialize gating/queue fields and copy arrays without aliasing", function () {
      const ts1 = 1700000000000;
      const ts2 = 1700000100000;
      const ts3 = 1700000200000;
      const ts4 = 1700000300000;
      const sourceOptedOut = ["alice"];
      const testPr = new Pr({
        lastMissingAttestationCommentAt: ts1,
        lastAutomatedReviewCommentAt: ts2,
        firstAwaitingAutomatedReviewAt: ts3,
        lastAutomatedReviewFallbackCommentAt: ts4,
        needsCommitter: true,
        queuedAt: 1700000000000,
        commentedAboutQueue: true,
        bypassGatesForQueue: true,
        optedOutReviewers: sourceOptedOut,
      });
      assert.equal(testPr.lastMissingAttestationCommentAt, ts1);
      assert.equal(testPr.lastAutomatedReviewCommentAt, ts2);
      assert.equal(testPr.firstAwaitingAutomatedReviewAt, ts3);
      assert.equal(testPr.lastAutomatedReviewFallbackCommentAt, ts4);
      assert.equal(testPr.needsCommitter, true);
      assert.equal(testPr.queuedAt, 1700000000000);
      assert.equal(testPr.commentedAboutQueue, true);
      assert.equal(testPr.bypassGatesForQueue, true);
      assert.deepEqual(testPr.optedOutReviewers, ["alice"]);
      testPr.optedOutReviewers.push("bob");
      assert.deepEqual(sourceOptedOut, ["alice"]);

      // Non-array / null optedOutReviewers in stored JSON must default safely to [].
      const malformedPr = new Pr({ optedOutReviewers: null });
      assert.deepEqual(malformedPr.optedOutReviewers, []);
      const malformedPr2 = new Pr({ optedOutReviewers: "not-an-array" });
      assert.deepEqual(malformedPr2.optedOutReviewers, []);
    });
  });
});
