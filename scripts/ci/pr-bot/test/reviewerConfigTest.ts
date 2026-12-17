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
var fs = require("fs");
const os = require("os");
const path = require("path");
const { ReviewerConfig } = require("../shared/reviewerConfig");
const configPath = "test-config.yml";
const configContents = `labels:
- name: "Go"
  priority: 2
  reviewers: ["testReviewer1", "testReviewer2"]
  exclusionList: ["testReviewer3"] # These users will never be suggested as reviewers
# I don't know the other areas well enough to assess who the normal committers/contributors who might want to be reviewers are
- name: "Java"
  priority: 3
  reviewers: ["testReviewer3", "testReviewer2"]
  exclusionList: [] # These users will never be suggested as reviewers
- name: "Python"
  priority: 1
  reviewers: ["testReviewer4"]
  exclusionList: [] # These users will never be suggested as reviewers
- name: "Kafka"
  priority: 1
  reviewers: ["testReviewer5"]
  exclusionList: []
fallbackReviewers: ["testReviewer5", "testReviewer1", "testReviewer3"] # List of committers to use when no label matches
trustedContributors: ["TrustedUser1", "trustedUser2"]
rateLimit:
  maxReviewsPerWindow: 10
  windowDays: 10
  reviewerOverrides:
    testReviewer1: 5
`;
describe("ReviewerConfig", function () {
  before(function () {
    if (fs.existsSync(configPath)) {
      fs.rmSync(configPath);
    }
    fs.writeFileSync(configPath, configContents);
  });

  after(function () {
    fs.rmSync(configPath);
  });

  describe("getReviewersForLabels()", function () {
    it("should return reviewers only for the highest-priority matching label", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForLabels = config.getReviewersForLabels(
        [{ name: "Java" }, { name: "Go" }],
        []
      );
      assert.deepEqual(Object.keys(reviewersForLabels), ["Go"]);
      assert(
        reviewersForLabels["Go"].find(
          (reviewer) => reviewer === "testReviewer1"
        ),
        "Return value for Go label should include testReviewer1"
      );
      assert(
        reviewersForLabels["Go"].find(
          (reviewer) => reviewer === "testReviewer2"
        ),
        "Return value for Go label should include testReviewer2"
      );
      assert(
        !reviewersForLabels["Go"].find(
          (reviewer) => reviewer === "testReviewer3"
        ),
        "Return value for Go label should not include testReviewer3"
      );
      assert(
        !reviewersForLabels["Go"].find(
          (reviewer) => reviewer === "testReviewer4"
        ),
        "Return value for Go label should not include testReviewer4"
      );
      assert(
        Object.keys(reviewersForLabels).indexOf("Java") == -1,
        "Lower-priority Java label should not be included when Go matches"
      );
      assert(
        Object.keys(reviewersForLabels).indexOf("Python") == -1,
        "No reviewers should be included for python"
      );
    });

    it("should choose randomly when multiple labels share the highest priority", function () {
      const config = new ReviewerConfig(configPath);
      const origRandom = Math.random;
      try {
        Math.random = () => 0.1;
        const firstChoice = config.getReviewersForLabels(
          [{ name: "Python" }, { name: "Kafka" }, { name: "Java" }],
          []
        );
        assert.deepEqual(Object.keys(firstChoice), ["Python"]);

        Math.random = () => 0.9;
        const secondChoice = config.getReviewersForLabels(
          [{ name: "Python" }, { name: "Kafka" }, { name: "Java" }],
          []
        );
        assert.deepEqual(Object.keys(secondChoice), ["Kafka"]);
      } finally {
        Math.random = origRandom;
      }
    });

    it("should fall back to next highest-priority label if top priority label has all reviewers excluded", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForLabels = config.getReviewersForLabels(
        [{ name: "Python" }, { name: "Java" }],
        ["testReviewer4"]
      );
      assert.deepEqual(Object.keys(reviewersForLabels), ["Java"]);
      assert.deepEqual(reviewersForLabels["Java"], [
        "testReviewer3",
        "testReviewer2",
      ]);
    });

    it("should return no entry if a label is not configured", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForLabels = config.getReviewersForLabels(
        [{ name: "FakeLabel" }],
        []
      );

      assert(
        !("FakeLabel" in reviewersForLabels),
        "FakeLabel should not be included in the returned label map"
      );
    });

    it("should exclude any reviewers who are passed into the exlusionList", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForLabels = config.getReviewersForLabels(
        [{ name: "Go" }, { name: "Java" }],
        ["testReviewer1"]
      );

      assert(
        !reviewersForLabels["Go"].find(
          (reviewer) => reviewer === "testReviewer1"
        ),
        "testReviewer1 should have been excluded from the result set"
      );
    });
  });

  describe("getReviewersForLabel()", function () {
    it("should return all reviewers configured for a label", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForGo = config.getReviewersForLabel("Go", []);

      assert(
        reviewersForGo.find((reviewer) => reviewer === "testReviewer1"),
        "Return value for Go label should include testReviewer1"
      );
      assert(
        reviewersForGo.find((reviewer) => reviewer === "testReviewer2"),
        "Return value for Go label should include testReviewer2"
      );
      assert(
        !reviewersForGo.find((reviewer) => reviewer === "testReviewer3"),
        "Return value for Go label should not include testReviewer3"
      );
      assert(
        !reviewersForGo.find((reviewer) => reviewer === "testReviewer4"),
        "Return value for Go label should not include testReviewer4"
      );
    });

    it("should return an empty list if a label is not configured", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForFakeLabel = config.getReviewersForLabel(
        "FakeLabel",
        []
      );
      assert.equal(0, reviewersForFakeLabel.length);
    });

    it("should exclude any reviewers who are passed into the exlusionList", function () {
      const config = new ReviewerConfig(configPath);
      const reviewersForGo = config.getReviewersForLabel("Go", [
        "testReviewer1",
      ]);

      assert(
        !reviewersForGo.find((reviewer) => reviewer === "testReviewer1"),
        "Return value for Go label should not include testReviewer1"
      );
    });
  });

  describe("getExclusionListForLabel()", function () {
    it("should get the exclusion list configured for a label", function () {
      const config = new ReviewerConfig(configPath);
      const goExclusionList = config.getExclusionListForLabel("Go");

      assert(
        goExclusionList.find((reviewer) => reviewer === "testReviewer3"),
        "Return value for Go label should include testReviewer3"
      );
      assert.equal(1, goExclusionList.length);
    });
  });

  describe("getFallbackReviewers()", function () {
    it("should get the configured falback list", function () {
      const config = new ReviewerConfig(configPath);
      const fallbackReviewers = config.getFallbackReviewers([]);

      assert.equal(3, fallbackReviewers.length);
      assert(
        fallbackReviewers.find((reviewer) => reviewer === "testReviewer5"),
        "Fallback reviewers should include testReviewer5"
      );
      assert(
        fallbackReviewers.find((reviewer) => reviewer === "testReviewer1"),
        "Fallback reviewers should include testReviewer1"
      );
      assert(
        fallbackReviewers.find((reviewer) => reviewer === "testReviewer3"),
        "Fallback reviewers should include testReviewer3"
      );
    });

    it("should not include excluded reviewers", function () {
      const config = new ReviewerConfig(configPath);
      const fallbackReviewers = config.getFallbackReviewers([
        "testReviewer1",
        "testReviewer3",
      ]);

      assert.equal(1, fallbackReviewers.length);
      assert(
        fallbackReviewers.find((reviewer) => reviewer === "testReviewer5"),
        "Fallback reviewers should only include testReviewer5"
      );
    });
  });

  describe("trustedContributors", function () {
    it("should return configured trustedContributors", function () {
      const config = new ReviewerConfig(configPath);
      assert.deepEqual(config.getTrustedContributors(), [
        "TrustedUser1",
        "trustedUser2",
      ]);
    });

    it("should match trusted contributors case-insensitively", function () {
      const config = new ReviewerConfig(configPath);
      assert.equal(config.isTrustedContributor("trusteduser1"), true);
      assert.equal(config.isTrustedContributor("TRUSTEDUSER2"), true);
      assert.equal(config.isTrustedContributor("externalUser"), false);
      assert.equal(config.isTrustedContributor(""), false);
    });

    it("should handle missing or malformed trustedContributors entries safely", function () {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "reviewer-cfg-"));
      try {
        const missingPath = path.join(tmpDir, "missing.yml");
        fs.writeFileSync(missingPath, "labels: []\nfallbackReviewers: []\n");
        const missingCfg = new ReviewerConfig(missingPath);
        assert.deepEqual(missingCfg.getTrustedContributors(), []);
        assert.equal(missingCfg.isTrustedContributor("anyone"), false);

        const malformedPath = path.join(tmpDir, "malformed.yml");
        fs.writeFileSync(
          malformedPath,
          "labels: []\nfallbackReviewers: []\ntrustedContributors:\n  -\n  - 123\n  - ValidUser\n"
        );
        const malformedCfg = new ReviewerConfig(malformedPath);
        assert.deepEqual(malformedCfg.getTrustedContributors(), ["ValidUser"]);
        assert.equal(malformedCfg.isTrustedContributor("validuser"), true);
        assert.equal(malformedCfg.isTrustedContributor("other"), false);
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });

    it("should preserve trustedContributors and its header comment on updateReviewerForLabel()", function () {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "reviewer-cfg-"));
      try {
        const tmpPath = path.join(tmpDir, "REVIEWERS.yml");
        fs.writeFileSync(tmpPath, configContents);
        const config = new ReviewerConfig(tmpPath);
        config.updateReviewerForLabel("Go", ["testReviewer1", "newReviewer"]);

        const written = fs.readFileSync(tmpPath, "utf-8");
        assert(written.includes("trustedContributors lists trusted external contributors"));
        const reloaded = new ReviewerConfig(tmpPath);
        assert.deepEqual(reloaded.getTrustedContributors(), [
          "TrustedUser1",
          "trustedUser2",
        ]);
        assert.deepEqual(reloaded.getReviewersForLabel("Go", []), [
          "testReviewer1",
          "newReviewer",
        ]);
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });

  describe("getRateLimitConfig()", function () {
    it("should return configured rateLimit settings and overrides", function () {
      const config = new ReviewerConfig(configPath);
      assert.deepEqual(config.getRateLimitConfig(), {
        maxReviewsPerWindow: 10,
        windowDays: 10,
        reviewerOverrides: { testReviewer1: 5 },
      });
    });

    it("should ignore non-finite or array rateLimit overrides and fall back to defaults", function () {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "reviewer-rl-"));
      try {
        const badPath = path.join(tmpDir, "bad.yml");
        fs.writeFileSync(
          badPath,
          `labels: []
fallbackReviewers: []
rateLimit:
  maxReviewsPerWindow: .nan
  windowDays: .inf
  reviewerOverrides:
    - 1
    - 2
`
        );
        const badCfg = new ReviewerConfig(badPath);
        assert.deepEqual(badCfg.getRateLimitConfig(), {
          maxReviewsPerWindow: 10,
          windowDays: 10,
          reviewerOverrides: {},
        });

        const mixedOverridesPath = path.join(tmpDir, "mixed.yml");
        fs.writeFileSync(
          mixedOverridesPath,
          `labels: []
fallbackReviewers: []
rateLimit:
  maxReviewsPerWindow: 8
  windowDays: 7
  reviewerOverrides:
    goodUser: 3
    nanUser: .nan
    infUser: .inf
    strUser: "5"
`
        );
        const mixedCfg = new ReviewerConfig(mixedOverridesPath);
        assert.deepEqual(mixedCfg.getRateLimitConfig(), {
          maxReviewsPerWindow: 8,
          windowDays: 7,
          reviewerOverrides: { goodUser: 3 },
        });

        const negativePath = path.join(tmpDir, "negative.yml");
        fs.writeFileSync(
          negativePath,
          `labels: []
fallbackReviewers: []
rateLimit:
  maxReviewsPerWindow: -2
  windowDays: 0
  reviewerOverrides:
    negUser: -5
`
        );
        const negativeCfg = new ReviewerConfig(negativePath);
        assert.deepEqual(negativeCfg.getRateLimitConfig(), {
          maxReviewsPerWindow: 10,
          windowDays: 10,
          reviewerOverrides: { negUser: 0 },
        });
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });
});
