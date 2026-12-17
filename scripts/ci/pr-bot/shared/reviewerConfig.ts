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

const yaml = require("js-yaml");
const fs = require("fs");
import { Label } from "./githubUtils";
const {
  NO_MATCHING_LABEL,
  DEFAULT_MAX_REVIEWS_PER_WINDOW,
  DEFAULT_RATE_LIMIT_WINDOW_DAYS,
} = require("./constants");

export interface RateLimitConfig {
  maxReviewsPerWindow: number;
  windowDays: number;
  reviewerOverrides: { [reviewer: string]: number };
}

export class ReviewerConfig {
  private config: any;
  private configPath: string;
  constructor(pathToConfigFile) {
    this.config = yaml.load(
      fs.readFileSync(pathToConfigFile, { encoding: "utf-8" })
    );
    this.configPath = pathToConfigFile;
  }

  // Returns all possible reviewers for each label configured.
  getReviewersForAllLabels(): { [key: string]: string[] } {
    const labelObjects = this.config.labels;
    let reviewersForLabels = {};
    for (const labelObject of labelObjects) {
      reviewersForLabels[labelObject.name.toLowerCase()] =
        labelObject.reviewers;
    }

    return reviewersForLabels;
  }

  // Given a list of labels and an exclusion list of reviewers not to include (e.g. the author)
  // returns all matching labels ordered by priority ascending (lower priority number = higher
  // priority; ties within the same priority tier are shuffled). Falls back to
  // NO_MATCHING_LABEL with fallbackReviewers only when no configured label has reviewers.
  getOrderedReviewersForLabels(
    labels: Label[],
    exclusionList: string[]
  ): { label: string; reviewers: string[] }[] {
    const byPriority = new Map<
      number,
      { label: string; reviewers: string[] }[]
    >();
    const seenLabels = new Set<string>();

    for (const label of labels || []) {
      const normalized = (label?.name || "").toLowerCase();
      if (!normalized || seenLabels.has(normalized)) {
        continue;
      }
      seenLabels.add(normalized);
      const reviewers = this.getReviewersForLabel(label.name, exclusionList);
      if (reviewers.length > 0) {
        const priority = this.getPriorityForLabel(label.name);
        const bucket = byPriority.get(priority) || [];
        bucket.push({ label: label.name, reviewers });
        byPriority.set(priority, bucket);
      }
    }

    if (byPriority.size === 0) {
      const fallbackReviewers = this.getFallbackReviewers(exclusionList);
      if (fallbackReviewers.length > 0) {
        return [{ label: NO_MATCHING_LABEL, reviewers: fallbackReviewers }];
      }
      return [];
    }

    const sortedPriorities = Array.from(byPriority.keys()).sort(
      (a, b) => a - b
    );
    const ordered: { label: string; reviewers: string[] }[] = [];
    for (const priority of sortedPriorities) {
      const bucket = byPriority.get(priority)!;
      for (let i = 0; i < bucket.length - 1; i++) {
        const j = i + Math.floor(Math.random() * (bucket.length - i));
        const tmp = bucket[i];
        bucket[i] = bucket[j];
        bucket[j] = tmp;
      }
      ordered.push(...bucket);
    }
    return ordered;
  }

  // Given a list of labels and an exclusion list of reviewers not to include (e.g. the author)
  // returns all possible reviewers for the single highest-priority matching label
  // (lower priority number = higher priority; ties broken randomly).
  getReviewersForLabels(
    labels: Label[],
    exclusionList: string[]
  ): { [key: string]: string[] } {
    const ordered = this.getOrderedReviewersForLabels(labels, exclusionList);
    if (ordered.length === 0) {
      return {};
    }
    return { [ordered[0].label]: ordered[0].reviewers };
  }

  getPriorityForLabel(label: string): number {
    const labelObjects = this.config.labels;
    const labelObject = labelObjects.find(
      (labelObject) => labelObject.name.toLowerCase() === label.toLowerCase()
    );
    if (!labelObject || typeof labelObject.priority !== "number") {
      return Number.MAX_SAFE_INTEGER;
    }
    return labelObject.priority;
  }

  // Get possible reviewers excluding the author.
  getReviewersForLabel(label: string, exclusionList: string[]): string[] {
    const labelObjects = this.config.labels;
    const labelObject = labelObjects.find(
      (labelObject) => labelObject.name.toLowerCase() === label.toLowerCase()
    );
    if (!labelObject) {
      return [];
    }

    return this.excludeFromReviewers(labelObject.reviewers, exclusionList);
  }

  updateReviewerForLabel(label: string, reviewers: string[]) {
    const labelIndex = this.config.labels.findIndex(
      (labelObject) => labelObject.name.toLowerCase() === label.toLowerCase()
    );
    this.config.labels[labelIndex].reviewers = reviewers;

    const contents = `# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# If you would like to be excluded from consideration for reviewing a certain label,
# add yourself to that label's exclusionList
# FallbackReviewers is for reviewers who can review any area of the code base that might
# not receive a label. These should generally be more experienced committers.
# Priority determines which label is used to select a reviewer when a PR has multiple labels
# (lower number = higher priority).
# trustedContributors lists trusted external contributors who share committer pr-bot
# privileges (e.g., reviewer override commands). Keep in sync with .asf.yaml
# creation_cap bypass_users where appropriate.
# rateLimit configures the global rolling reviewer cap across all labels (never bypassed).
# Individual reviewers may override their cap (including 0 while OOO) under reviewerOverrides.
${yaml.dump(this.config)}`;

    fs.writeFileSync(this.configPath, contents, { encoding: "utf-8" });
  }

  getExclusionListForLabel(label: string): string[] {
    const labelObjects = this.config.labels;
    const labelObject = labelObjects.find(
      (labelObject) => labelObject.name.toLowerCase() === label.toLowerCase()
    );
    return labelObject?.exclusionList ?? [];
  }

  // Get fallback reviewers excluding the author.
  getFallbackReviewers(exclusionList: string[]): string[] {
    return this.excludeFromReviewers(
      this.config.fallbackReviewers,
      exclusionList
    );
  }

  getTrustedContributors(): string[] {
    return Array.isArray(this.config?.trustedContributors)
      ? this.config.trustedContributors.filter(
          (contributor: unknown): contributor is string =>
            typeof contributor === "string"
        )
      : [];
  }

  isTrustedContributor(username: string): boolean {
    if (!username) {
      return false;
    }
    const lower = username.toLowerCase();
    return this.getTrustedContributors().some(
      (contributor) => contributor.toLowerCase() === lower
    );
  }

  getRateLimitConfig(): RateLimitConfig {
    const raw = this.config.rateLimit || {};
    const maxReviewsPerWindow =
      Number.isFinite(raw.maxReviewsPerWindow) && raw.maxReviewsPerWindow >= 0
        ? raw.maxReviewsPerWindow
        : DEFAULT_MAX_REVIEWS_PER_WINDOW;
    const windowDays =
      Number.isFinite(raw.windowDays) && raw.windowDays > 0
        ? raw.windowDays
        : DEFAULT_RATE_LIMIT_WINDOW_DAYS;
    const reviewerOverrides: { [reviewer: string]: number } = {};
    if (
      raw.reviewerOverrides &&
      typeof raw.reviewerOverrides === "object" &&
      !Array.isArray(raw.reviewerOverrides)
    ) {
      for (const [reviewer, cap] of Object.entries(raw.reviewerOverrides)) {
        if (Number.isFinite(cap)) {
          reviewerOverrides[reviewer] = Math.max(0, cap as number);
        }
      }
    }
    return {
      maxReviewsPerWindow,
      windowDays,
      reviewerOverrides,
    };
  }

  private excludeFromReviewers(
    reviewers: string[],
    exclusionList: string[]
  ): string[] {
    if (!exclusionList || exclusionList.length === 0) {
      return reviewers;
    }

    const excludedLower = new Set(
      exclusionList.filter(Boolean).map((reviewer) => reviewer.toLowerCase())
    );
    return reviewers.filter(
      (reviewer) => !excludedLower.has((reviewer || "").toLowerCase())
    );
  }
}
