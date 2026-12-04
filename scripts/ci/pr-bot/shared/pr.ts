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

export class Pr {
  public commentedAboutFailingChecks: boolean;
  public reviewersAssignedForLabels: { [key: string]: string };
  public nextAction: string;
  public stopReviewerNotifications: boolean;
  public remindAfterTestsPass: string[];
  public committerAssigned: boolean;
  public reviewersAssignedAt: number;
  public lastProcessedEventId: number;
  public lastHeadSha: string;
  public lastActionAt: number;
  public commentedAboutDirectReviewerRequest: boolean;
  public commentedAboutMissingAttestation: boolean;
  public commentedAboutAutomatedReview: boolean;
  public autoRetriedRuns: { [key: string]: number };
  public queuedAt: number;
  public commentedAboutQueue: boolean;

  constructor(propertyDictionary) {
    this.commentedAboutFailingChecks = false;
    this.reviewersAssignedForLabels = {}; // map of label to reviewer
    this.nextAction = "Author";
    this.stopReviewerNotifications = false;
    this.remindAfterTestsPass = []; // List of handles
    this.committerAssigned = false;
    this.reviewersAssignedAt = 0;
    this.lastProcessedEventId = 0;
    this.lastHeadSha = "";
    this.lastActionAt = 0;
    this.commentedAboutDirectReviewerRequest = false;
    this.commentedAboutMissingAttestation = false;
    this.commentedAboutAutomatedReview = false;
    this.autoRetriedRuns = {};
    this.queuedAt = 0;
    this.commentedAboutQueue = false;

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
      if ("reviewersAssignedAt" in propertyDictionary) {
        this.reviewersAssignedAt = propertyDictionary["reviewersAssignedAt"];
      }
      if ("lastProcessedEventId" in propertyDictionary) {
        this.lastProcessedEventId = propertyDictionary["lastProcessedEventId"];
      }
      if ("lastHeadSha" in propertyDictionary) {
        this.lastHeadSha = propertyDictionary["lastHeadSha"];
      }
      if ("lastActionAt" in propertyDictionary) {
        this.lastActionAt = propertyDictionary["lastActionAt"];
      }
      if ("commentedAboutDirectReviewerRequest" in propertyDictionary) {
        this.commentedAboutDirectReviewerRequest =
          propertyDictionary["commentedAboutDirectReviewerRequest"];
      }
      if ("commentedAboutMissingAttestation" in propertyDictionary) {
        this.commentedAboutMissingAttestation =
          propertyDictionary["commentedAboutMissingAttestation"];
      }
      if ("commentedAboutAutomatedReview" in propertyDictionary) {
        this.commentedAboutAutomatedReview =
          propertyDictionary["commentedAboutAutomatedReview"];
      }
      if ("autoRetriedRuns" in propertyDictionary) {
        this.autoRetriedRuns = { ...propertyDictionary["autoRetriedRuns"] };
      }
      if ("queuedAt" in propertyDictionary) {
        this.queuedAt = propertyDictionary["queuedAt"];
      }
      if ("commentedAboutQueue" in propertyDictionary) {
        this.commentedAboutQueue = propertyDictionary["commentedAboutQueue"];
      }
    }
  }

  // Returns whether the given username is currently tracked as an assigned reviewer.
  isReviewerAssigned(reviewer: string): boolean {
    if (!reviewer) {
      return false;
    }
    const lower = reviewer.toLowerCase();
    return Object.values(this.reviewersAssignedForLabels).some(
      (assigned) => assigned && assigned.toLowerCase() === lower
    );
  }

  // Returns a label that the reviewer is assigned for.
  // If none, returns an empty string
  getLabelForReviewer(reviewer: string): string {
    const labels = Object.keys(this.reviewersAssignedForLabels);
    for (let i = 0; i < labels.length; i++) {
      let label = labels[i];
      if (this.reviewersAssignedForLabels[label] === reviewer) {
        return label;
      }
    }

    return "";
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
