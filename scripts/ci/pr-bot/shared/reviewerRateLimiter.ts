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

import { RateLimitConfig } from "./reviewerConfig";

const ONE_DAY_MS = 24 * 60 * 60 * 1000;
const MIN_RETENTION_DAYS = 30;

export interface ReviewerAssignmentEntry {
  prNumber: number;
  assignedAt: number;
}

export class ReviewerRateLimiter {
  public assignments: { [reviewerLower: string]: ReviewerAssignmentEntry[] };
  private dirtyReviewers: Set<string>;
  private pendingRecorded: Map<string, Map<number, number>>;
  private pendingRemoved: Map<string, Set<number>>;
  private pendingPruneCutoffMs: number;

  constructor(propertyDictionary?: {
    assignments?: { [reviewer: string]: ReviewerAssignmentEntry[] };
  }) {
    this.assignments = {};
    this.dirtyReviewers = new Set<string>();
    this.pendingRecorded = new Map<string, Map<number, number>>();
    this.pendingRemoved = new Map<string, Set<number>>();
    this.pendingPruneCutoffMs = 0;
    const raw = propertyDictionary?.assignments;
    if (!raw || typeof raw !== "object") {
      return;
    }
    for (const [reviewer, entries] of Object.entries(raw)) {
      if (!Array.isArray(entries)) {
        continue;
      }
      const key = reviewer.toLowerCase();
      const normalized = entries
        .filter(
          (entry) =>
            entry &&
            typeof entry.prNumber === "number" &&
            typeof entry.assignedAt === "number"
        )
        .map((entry) => ({
          prNumber: entry.prNumber,
          assignedAt: entry.assignedAt,
        }));
      if (normalized.length > 0) {
        this.assignments[key] = (this.assignments[key] || []).concat(
          normalized
        );
      }
    }
  }

  getCapForReviewer(reviewer: string, config: RateLimitConfig): number {
    const lower = (reviewer || "").toLowerCase();
    const overrides =
      config?.reviewerOverrides &&
      typeof config.reviewerOverrides === "object" &&
      !Array.isArray(config.reviewerOverrides)
        ? config.reviewerOverrides
        : {};
    for (const [overrideUser, cap] of Object.entries(overrides)) {
      if (overrideUser.toLowerCase() === lower && Number.isFinite(cap)) {
        return Math.max(0, cap);
      }
    }
    const defaultCap = Number.isFinite(config?.maxReviewsPerWindow)
      ? config.maxReviewsPerWindow
      : 10;
    return Math.max(0, defaultCap);
  }

  // Returns the number of review assignments for this reviewer across ALL labels
  // within the trailing `windowDays` window.
  getRecentCount(
    reviewer: string,
    windowDays: number,
    nowMs: number = Date.now()
  ): number {
    const key = (reviewer || "").toLowerCase();
    const entries = this.assignments[key] || [];
    const safeWindowDays = Number.isFinite(windowDays)
      ? Math.max(0, windowDays)
      : 10;
    const cutoffMs = nowMs - safeWindowDays * ONE_DAY_MS;
    return entries.filter((entry) => entry.assignedAt >= cutoffMs).length;
  }

  hasCapacity(
    reviewer: string,
    config: RateLimitConfig,
    nowMs: number = Date.now()
  ): boolean {
    const cap = this.getCapForReviewer(reviewer, config);
    if (cap <= 0) {
      return false;
    }
    return this.getRecentCount(reviewer, config.windowDays, nowMs) < cap;
  }

  filterEligibleReviewers(
    candidates: string[],
    config: RateLimitConfig,
    nowMs: number = Date.now()
  ): string[] {
    return (candidates || []).filter((reviewer) =>
      this.hasCapacity(reviewer, config, nowMs)
    );
  }

  // Selects the eligible candidate under cap with the lowest rolling assignment
  // count in the trailing window, breaking ties by least-recently-assigned
  // timestamp for the label. Returns "" when no candidate has capacity (never
  // bypasses the rolling cap).
  selectReviewerWithCapacity(
    candidates: string[],
    dateOfLastReviewAssignment: { [key: string]: number } = {},
    config: RateLimitConfig,
    nowMs: number = Date.now()
  ): string {
    const eligible = this.filterEligibleReviewers(candidates, config, nowMs);
    if (eligible.length === 0) {
      return "";
    }

    const lastAssignedByLower = new Map<string, number>();
    for (const [reviewer, ts] of Object.entries(
      dateOfLastReviewAssignment || {}
    )) {
      const key = reviewer.toLowerCase();
      const prev = lastAssignedByLower.get(key) || 0;
      if (typeof ts === "number" && ts > prev) {
        lastAssignedByLower.set(key, ts);
      }
    }

    let bestReviewer = eligible[0];
    let bestCount = this.getRecentCount(bestReviewer, config.windowDays, nowMs);
    let bestLastAssigned =
      lastAssignedByLower.get(bestReviewer.toLowerCase()) || 0;

    for (let i = 1; i < eligible.length; i++) {
      const candidate = eligible[i];
      const count = this.getRecentCount(candidate, config.windowDays, nowMs);
      const lastAssigned =
        lastAssignedByLower.get(candidate.toLowerCase()) || 0;
      if (
        count < bestCount ||
        (count === bestCount && lastAssigned < bestLastAssigned)
      ) {
        bestReviewer = candidate;
        bestCount = count;
        bestLastAssigned = lastAssigned;
      }
    }

    return bestReviewer;
  }

  // Selects an eligible committer under rolling cap with the lowest assignment
  // count (breaking ties by least-recently-assigned), trying primary candidates
  // first and falling back once to fallbackCandidates. Returns "" when no
  // committer has capacity (never recurses or bypasses the rolling cap).
  async selectCommitterWithCapacity(
    candidates: string[],
    fallbackCandidates: string[],
    dateOfLastReviewAssignment: { [key: string]: number } = {},
    config: RateLimitConfig,
    isCommitterFn: (username: string) => Promise<boolean>,
    nowMs: number = Date.now()
  ): Promise<string> {
    const pickFromPool = async (pool: string[]): Promise<string> => {
      const eligible = this.filterEligibleReviewers(pool, config, nowMs);
      const eligibleCommitters: string[] = [];
      for (const candidate of eligible) {
        if (await isCommitterFn(candidate)) {
          eligibleCommitters.push(candidate);
        }
      }
      return this.selectReviewerWithCapacity(
        eligibleCommitters,
        dateOfLastReviewAssignment,
        config,
        nowMs
      );
    };

    const primary = await pickFromPool(candidates);
    if (primary) {
      return primary;
    }
    return await pickFromPool(fallbackCandidates);
  }

  // Records a review assignment for `(reviewer, prNumber)`, deduplicating if
  // the same PR was already recorded for this reviewer.
  recordAssignment(
    reviewer: string,
    prNumber: number,
    nowMs: number = Date.now()
  ): void {
    if (!reviewer) {
      return;
    }
    const key = reviewer.toLowerCase();
    const entries = this.assignments[key] || [];
    const existing = entries.find((entry) => entry.prNumber === prNumber);
    if (existing) {
      existing.assignedAt = nowMs;
    } else {
      entries.push({ prNumber, assignedAt: nowMs });
    }
    this.assignments[key] = entries;
    this.dirtyReviewers.add(key);
    this.pendingRemoved.get(key)?.delete(prNumber);
    let recorded = this.pendingRecorded.get(key);
    if (!recorded) {
      recorded = new Map<number, number>();
      this.pendingRecorded.set(key, recorded);
    }
    recorded.set(prNumber, nowMs);
  }

  // Refunds a reviewer's assignment slot for `prNumber` (e.g., on opt-out via
  // `assign to next reviewer`). Always records a removal tombstone so a
  // concurrent assignment commit fetched during push-retry rebase is still
  // refunded cleanly.
  removeAssignment(reviewer: string, prNumber: number): boolean {
    if (!reviewer) {
      return false;
    }
    const key = reviewer.toLowerCase();
    this.dirtyReviewers.add(key);
    this.pendingRecorded.get(key)?.delete(prNumber);
    let removed = this.pendingRemoved.get(key);
    if (!removed) {
      removed = new Set<number>();
      this.pendingRemoved.set(key, removed);
    }
    removed.add(prNumber);

    const entries = this.assignments[key];
    if (!entries || entries.length === 0) {
      return false;
    }
    const remaining = entries.filter((entry) => entry.prNumber !== prNumber);
    if (remaining.length === entries.length) {
      return false;
    }
    if (remaining.length === 0) {
      delete this.assignments[key];
    } else {
      this.assignments[key] = remaining;
    }
    return true;
  }

  // Drops historical records older than max(windowDays, 30 days) so persisted
  // state stays bounded.
  prune(windowDays: number, nowMs: number = Date.now()): void {
    const safeWindowDays = Number.isFinite(windowDays) ? windowDays : 0;
    const retentionDays = Math.max(safeWindowDays, MIN_RETENTION_DAYS);
    const cutoffMs = nowMs - retentionDays * ONE_DAY_MS;
    if (cutoffMs > this.pendingPruneCutoffMs) {
      this.pendingPruneCutoffMs = cutoffMs;
    }
    for (const key of Object.keys(this.assignments)) {
      const kept = this.assignments[key].filter(
        (entry) => entry.assignedAt >= cutoffMs
      );
      if (kept.length !== this.assignments[key].length) {
        this.dirtyReviewers.add(key);
      }
      if (kept.length === 0) {
        delete this.assignments[key];
      } else {
        this.assignments[key] = kept;
      }
    }
  }

  // Merges this limiter's pending delta operations (additions, refunds, and
  // prune cutoff) on top of fresh entries read from disk for `reviewerKey`.
  mergeReviewerEntries(
    reviewerKey: string,
    diskEntries: ReviewerAssignmentEntry[]
  ): ReviewerAssignmentEntry[] {
    const key = (reviewerKey || "").toLowerCase();
    const removed = this.pendingRemoved.get(key);
    const recorded = this.pendingRecorded.get(key);
    const byPr = new Map<number, number>();

    for (const entry of diskEntries || []) {
      if (
        entry &&
        typeof entry.prNumber === "number" &&
        typeof entry.assignedAt === "number" &&
        (!removed || !removed.has(entry.prNumber))
      ) {
        const prev = byPr.get(entry.prNumber);
        if (prev === undefined || entry.assignedAt > prev) {
          byPr.set(entry.prNumber, entry.assignedAt);
        }
      }
    }

    if (recorded) {
      for (const [prNumber, assignedAt] of recorded.entries()) {
        const prev = byPr.get(prNumber);
        if (prev === undefined || assignedAt > prev) {
          byPr.set(prNumber, assignedAt);
        }
      }
    }

    const merged: ReviewerAssignmentEntry[] = [];
    for (const [prNumber, assignedAt] of byPr.entries()) {
      if (
        this.pendingPruneCutoffMs > 0 &&
        assignedAt < this.pendingPruneCutoffMs
      ) {
        continue;
      }
      merged.push({ prNumber, assignedAt });
    }
    merged.sort((a, b) => a.prNumber - b.prNumber);
    return merged;
  }

  getDirtyReviewers(): string[] {
    return Array.from(this.dirtyReviewers);
  }

  clearDirtyReviewers(): void {
    this.dirtyReviewers.clear();
    this.pendingRecorded.clear();
    this.pendingRemoved.clear();
    this.pendingPruneCutoffMs = 0;
  }

  toJSON() {
    return { assignments: this.assignments };
  }
}
