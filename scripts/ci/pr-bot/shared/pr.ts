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

const github = require("./githubUtils");
const { NO_MATCHING_LABEL } = require("./constants");

export class Pr {
  public commentedAboutFailingChecks: boolean;
  public reviewersAssignedForLabels: { [key: string]: string };
  public nextAction: string;
  public stopReviewerNotifications: boolean;
  public remindAfterTestsPass: string[];
  public committerAssigned: boolean;
  public needsCommitter: boolean;
  public reviewersAssignedAt: number;
  public lastMissingAttestationCommentAt: number;
  public lastAutomatedReviewCommentAt: number;
  public queuedAt: number;
  public commentedAboutQueue: boolean;
  public bypassGatesForQueue: boolean;
  public optedOutReviewers: string[];
  public firstAwaitingAutomatedReviewAt: number;
  public lastAutomatedReviewFallbackCommentAt: number;

  constructor(propertyDictionary) {
    this.commentedAboutFailingChecks = false;
    this.reviewersAssignedForLabels = {}; // map of label to reviewer
    this.nextAction = "Author";
    this.stopReviewerNotifications = false;
    this.remindAfterTestsPass = []; // List of handles
    this.committerAssigned = false;
    this.needsCommitter = false;
    this.reviewersAssignedAt = 0;
    this.lastMissingAttestationCommentAt = 0;
    this.lastAutomatedReviewCommentAt = 0;
    this.queuedAt = 0;
    this.commentedAboutQueue = false;
    this.bypassGatesForQueue = false;
    this.optedOutReviewers = [];
    this.firstAwaitingAutomatedReviewAt = 0;
    this.lastAutomatedReviewFallbackCommentAt = 0;

    if (!propertyDictionary) {
      return;
    }
    if (propertyDictionary) {
      if ("commentedAboutFailingChecks" in propertyDictionary) {
        this.commentedAboutFailingChecks =
          propertyDictionary["commentedAboutFailingChecks"];
      }
      if ("reviewersAssignedForLabels" in propertyDictionary) {
        this.reviewersAssignedForLabels =
          propertyDictionary["reviewersAssignedForLabels"];
      }
      if ("nextAction" in propertyDictionary) {
        this.nextAction = propertyDictionary["nextAction"];
      }
      if ("stopReviewerNotifications" in propertyDictionary) {
        this.stopReviewerNotifications =
          propertyDictionary["stopReviewerNotifications"];
      }
      if ("remindAfterTestsPass" in propertyDictionary) {
        this.remindAfterTestsPass = propertyDictionary["remindAfterTestsPass"];
      }
      if ("committerAssigned" in propertyDictionary) {
        this.committerAssigned = propertyDictionary["committerAssigned"];
      }
      if ("needsCommitter" in propertyDictionary) {
        this.needsCommitter = Boolean(propertyDictionary["needsCommitter"]);
      }
      if ("reviewersAssignedAt" in propertyDictionary) {
        this.reviewersAssignedAt = propertyDictionary["reviewersAssignedAt"];
      }
      if ("lastMissingAttestationCommentAt" in propertyDictionary) {
        this.lastMissingAttestationCommentAt =
          Number(propertyDictionary["lastMissingAttestationCommentAt"]) || 0;
      }
      if ("lastAutomatedReviewCommentAt" in propertyDictionary) {
        this.lastAutomatedReviewCommentAt =
          Number(propertyDictionary["lastAutomatedReviewCommentAt"]) || 0;
      }
      if ("queuedAt" in propertyDictionary) {
        this.queuedAt = propertyDictionary["queuedAt"];
      }
      if ("commentedAboutQueue" in propertyDictionary) {
        this.commentedAboutQueue = propertyDictionary["commentedAboutQueue"];
      }
      if ("bypassGatesForQueue" in propertyDictionary) {
        this.bypassGatesForQueue = Boolean(
          propertyDictionary["bypassGatesForQueue"]
        );
      }
      if (Array.isArray(propertyDictionary["optedOutReviewers"])) {
        this.optedOutReviewers = [...propertyDictionary["optedOutReviewers"]];
      }
      if ("firstAwaitingAutomatedReviewAt" in propertyDictionary) {
        this.firstAwaitingAutomatedReviewAt =
          Number(propertyDictionary["firstAwaitingAutomatedReviewAt"]) || 0;
      }
      if ("lastAutomatedReviewFallbackCommentAt" in propertyDictionary) {
        this.lastAutomatedReviewFallbackCommentAt =
          Number(propertyDictionary["lastAutomatedReviewFallbackCommentAt"]) ||
          0;
      }
    }
  }

  // Returns a label that the reviewer is assigned for (case-insensitive).
  // If none, returns an empty string
  getLabelForReviewer(reviewer: string): string {
    if (!reviewer) {
      return "";
    }
    const target = reviewer.toLowerCase();
    const labels = Object.keys(this.reviewersAssignedForLabels);
    for (let i = 0; i < labels.length; i++) {
      let label = labels[i];
      const assigned = this.reviewersAssignedForLabels[label];
      if (assigned && assigned.toLowerCase() === target) {
        return label;
      }
    }

    return "";
  }

  // Picks a label key under `reviewersAssignedForLabels` for storing a newly
  // assigned committer without clobbering an active, non-approving reviewer.
  // Allows replacing a label whose current reviewer is in `approvers`, else
  // prefers an unoccupied matching label, else falls back to `fallbackLabel`.
  getCommitterStorageLabel(
    preferredLabel: string,
    candidateLabels: string[] = [],
    approvers: string[] = [],
    fallbackLabel: string = NO_MATCHING_LABEL
  ): string {
    const approverSet = new Set(
      (approvers || []).map((a) => (a || "").toLowerCase()).filter(Boolean)
    );
    const isOccupiedByActiveNonApprover = (label: string): boolean => {
      const target = (label || "").toLowerCase();
      for (const [existingLabel, existingReviewer] of Object.entries(
        this.reviewersAssignedForLabels || {}
      )) {
        if (
          existingLabel.toLowerCase() === target &&
          existingReviewer &&
          !approverSet.has(existingReviewer.toLowerCase())
        ) {
          return true;
        }
      }
      return false;
    };

    if (preferredLabel && !isOccupiedByActiveNonApprover(preferredLabel)) {
      return preferredLabel;
    }
    for (const candidate of candidateLabels || []) {
      if (candidate && !isOccupiedByActiveNonApprover(candidate)) {
        return candidate;
      }
    }
    if (fallbackLabel && !isOccupiedByActiveNonApprover(fallbackLabel)) {
      return fallbackLabel;
    }
    return preferredLabel || fallbackLabel;
  }

  // Removes any entries in `reviewersAssignedForLabels` whose reviewer is in
  // `approvers` (case-insensitively), preventing already-approved non-committers
  // from remaining orphaned when committer escalation spills to another label.
  removeApprovedReviewers(approvers: string[] = []): void {
    const approverSet = new Set(
      (approvers || []).map((a) => (a || "").toLowerCase()).filter(Boolean)
    );
    if (approverSet.size === 0) {
      return;
    }
    for (const [label, reviewer] of Object.entries(
      this.reviewersAssignedForLabels || {}
    )) {
      if (reviewer && approverSet.has(reviewer.toLowerCase())) {
        delete this.reviewersAssignedForLabels[label];
      }
    }
  }

  // Returns whether any of the assigned reviewers are committers
  async isAnyAssignedReviewerCommitter(): Promise<boolean> {
    const labels = Object.keys(this.reviewersAssignedForLabels);
    for (let i = 0; i < labels.length; i++) {
      if (
        await github.checkIfCommitter(
          this.reviewersAssignedForLabels[labels[i]]
        )
      ) {
        return true;
      }
    }

    return false;
  }
}
