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

const path = require("path");

export const REPO_OWNER = "apache";
export const REPO = "beam";
export const PATH_TO_CONFIG_FILE = path.join(
  __dirname,
  "../../../../../.github/REVIEWERS.yml"
);
export const PATH_TO_METRICS_CSV = path.resolve(
  path.join(__dirname, "../../metrics.csv")
);
export const BOT_NAME = "github-actions";
export const REVIEWERS_ACTION = "Reviewers";
export const AUTHOR_ACTION = "Author";
export const SLOW_REVIEW_LABEL = "slow-review";
export const NO_MATCHING_LABEL = "no-matching-label";
export const REASSIGNED_REVIEWERS_LABEL = "reassigned-reviewers";
export const AWAITING_TRIAGE_LABEL = "awaiting triage";
export const NEXT_ACTION_REVIEWERS_LABEL = "Next Action: Reviewers";
export const NEXT_ACTION_AUTHOR_LABEL = "Next Action: Author";
export const READY_FOR_HUMAN_LABEL = "ready-for-human";
export const NEEDS_ATTESTATION_LABEL = "needs-author-attestation";
export const PENDING_REVIEW_QUEUE_LABEL = "pending-review-queue";
export const USER_IMPACT_BUG_LABEL = "user-impact: bug";
export const USER_IMPACT_CONFIG_LABEL = "user-impact: config";
export const USER_IMPACT_FEATURE_LABEL = "user-impact: feature";
export const MAX_AUTO_RETRIES_PER_RUN = 1;
export const DEFAULT_MAX_REVIEWS_PER_WINDOW = 10;
export const DEFAULT_RATE_LIMIT_WINDOW_DAYS = 10;
export const REVIEWER_ASSIGNMENTS_FILE = "reviewer-assignments.json";
export const PR_STATE_DIR = "state/pr-state";
