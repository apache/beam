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

const { Octokit } = require("@octokit/rest");
const { BOT_NAME, REPO_OWNER, REPO } = require("./constants");

export interface Label {
  name: string;
}

export function getGitHubClient() {
  let auth = process.env["GITHUB_TOKEN"];
  if (!auth) {
    throw new Error(
      "No github token provided - process.env['GITHUB_TOKEN'] must be set."
    );
  }
  const octokit = new Octokit({ auth });
  octokit.hook.wrap("request", async (request: any, options: any) => {
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        return await request(options);
      } catch (err: any) {
        const status = err && err.status;
        if (
          attempt < 3 &&
          (status === 500 || status === 502 || status === 503 || status === 504)
        ) {
          console.log(
            `Transient GitHub API error (HTTP ${status}), retrying (attempt ${attempt}/3)...`
          );
          await new Promise((resolve) => setTimeout(resolve, attempt * 2000));
          continue;
        }
        throw err;
      }
    }
  });
  return octokit;
}

export async function addPrComment(pullNumber: number, body: string) {
  await getGitHubClient().rest.issues.createComment({
    owner: REPO_OWNER,
    repo: REPO,
    issue_number: pullNumber,
    body,
  });
}

export async function requestPrReviewers(
  pullNumber: number,
  reviewers: string[],
  githubClient?: any
) {
  if (!reviewers || reviewers.length === 0) {
    return;
  }
  const client = githubClient || getGitHubClient();
  for (const reviewer of reviewers) {
    try {
      await client.rest.pulls.requestReviewers({
        owner: REPO_OWNER,
        repo: REPO,
        pull_number: pullNumber,
        reviewers: [reviewer],
      });
    } catch (err) {
      console.log(
        `Unable to request review from ${reviewer} on PR ${pullNumber} (best effort): ${err}`
      );
    }
  }
}

export async function removeRequestedReviewers(
  pullNumber: number,
  reviewers: string[],
  githubClient?: any
) {
  if (!reviewers || reviewers.length === 0) {
    return;
  }
  const client = githubClient || getGitHubClient();
  for (const reviewer of reviewers) {
    try {
      await client.rest.pulls.removeRequestedReviewers({
        owner: REPO_OWNER,
        repo: REPO,
        pull_number: pullNumber,
        reviewers: [reviewer],
      });
    } catch (err) {
      console.log(
        `Unable to remove requested reviewer ${reviewer} on PR ${pullNumber} (best effort): ${err}`
      );
    }
  }
}

export async function nextActionReviewers(
  pullNumber: number,
  existingLabels: Label[]
) {
  let newLabels = removeNextActionLabel(existingLabels);
  newLabels.push("Next Action: Reviewers");
  await getGitHubClient().rest.issues.setLabels({
    owner: REPO_OWNER,
    repo: REPO,
    issue_number: pullNumber,
    labels: newLabels,
  });
}

export async function nextActionAuthor(
  pullNumber: number,
  existingLabels: Label[]
) {
  let newLabels = removeNextActionLabel(existingLabels);
  newLabels.push("Next Action: Author");
  await getGitHubClient().rest.issues.setLabels({
    owner: REPO_OWNER,
    repo: REPO,
    issue_number: pullNumber,
    labels: newLabels,
  });
}

export async function addLabels(
  pullNumber: number,
  labels: string[],
  githubClient?: any
) {
  if (!labels || labels.length === 0) {
    return;
  }
  const client = githubClient || getGitHubClient();
  await client.rest.issues.addLabels({
    owner: REPO_OWNER,
    repo: REPO,
    issue_number: pullNumber,
    labels,
  });
}

export async function removeLabelSafe(
  pullNumber: number,
  labelName: string,
  githubClient?: any
) {
  const client = githubClient || getGitHubClient();
  try {
    await client.rest.issues.removeLabel({
      owner: REPO_OWNER,
      repo: REPO,
      issue_number: pullNumber,
      name: labelName,
    });
  } catch (err: any) {
    if (err?.status === 404) {
      return;
    }
    console.log(
      `Unable to remove label '${labelName}' from PR ${pullNumber} (best effort): ${err}`
    );
  }
}

export async function closePr(pullNumber: number) {
  await getGitHubClient().rest.pulls.update({
    owner: REPO_OWNER,
    repo: REPO,
    pull_number: pullNumber,
    state: "closed",
  });
}

export async function getPrFiles(pullNumber: number): Promise<string[]> {
  const files = await getGitHubClient().paginate(
    getGitHubClient().rest.pulls.listFiles,
    {
      owner: REPO_OWNER,
      repo: REPO,
      pull_number: pullNumber,
    }
  );
  return files.map((file: any) => file.filename);
}

export async function checkIfCommitter(username: string): Promise<boolean> {
  const permissionLevel = (
    await getGitHubClient().rest.repos.getCollaboratorPermissionLevel({
      owner: REPO_OWNER,
      repo: REPO,
      username,
    })
  ).data;

  return (
    permissionLevel.permission === "write" ||
    permissionLevel.permission === "admin"
  );
}

export function isBotLogin(username?: string): boolean {
  if (!username) {
    return false;
  }
  const lower = username.toLowerCase();
  return lower.endsWith("[bot]") || lower === BOT_NAME.toLowerCase();
}

export function isBotUser(user?: any): boolean {
  if (!user) {
    return false;
  }
  return user.type === "Bot" || isBotLogin(user.login);
}

export async function isCommitterOrTrustedContributor(
  username: string,
  reviewerConfig?: any,
  checkIfCommitterFn: (u: string) => Promise<boolean> = checkIfCommitter
): Promise<boolean> {
  if (!username) {
    return false;
  }
  if (
    reviewerConfig &&
    typeof reviewerConfig.isTrustedContributor === "function" &&
    reviewerConfig.isTrustedContributor(username)
  ) {
    return true;
  }
  try {
    return await checkIfCommitterFn(username);
  } catch (err) {
    if ((err as any)?.status === 404) {
      console.log(
        `User ${username} not found when checking committer status, treating as non-committer: ${err}`
      );
      return false;
    }
    throw err;
  }
}

export function getPullAuthorFromPayload(payload: any) {
  return payload.issue?.user?.login || payload.pull_request?.user?.login;
}

export function getPullNumberFromPayload(
  payload: any,
  env: NodeJS.ProcessEnv = process.env
): number | undefined {
  const fromPayload = payload?.issue?.number || payload?.pull_request?.number;
  if (fromPayload) {
    return Number(fromPayload);
  }
  const fromEnv = env["PR_SIGNAL_PR_NUMBER"]?.trim();
  if (fromEnv && /^\d+$/.test(fromEnv)) {
    const parsed = Number(fromEnv);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : undefined;
  }
  return undefined;
}

export function getPrActionFromPayload(
  payload: any,
  env: NodeJS.ProcessEnv = process.env
): string | undefined {
  const fromEnv = env["PR_SIGNAL_ACTION"]?.trim();
  if (fromEnv) {
    return fromEnv;
  }
  // On workflow_run events, payload.action is "completed" rather than a PR action.
  if (payload?.workflow_run) {
    return undefined;
  }
  return payload?.action;
}

export function getRequestedReviewerFromPayload(
  payload: any,
  env: NodeJS.ProcessEnv = process.env
): { login: string; type?: string } | undefined {
  if (payload?.requested_reviewer?.login) {
    return payload.requested_reviewer;
  }
  const login = env["PR_SIGNAL_REQUESTED_REVIEWER_LOGIN"]?.trim();
  if (!login) {
    return undefined;
  }
  const type = env["PR_SIGNAL_REQUESTED_REVIEWER_TYPE"]?.trim();
  return type ? { login, type } : { login };
}

function removeNextActionLabel(existingLabels: Label[]): string[] {
  return existingLabels
    .filter(
      (label) =>
        label.name != "Next Action: Reviewers" &&
        label.name != "Next Action: Author"
    )
    .map((label) => label.name);
}

export function hasLabel(pull: any, labelName: string): boolean {
  return (pull?.labels || []).some(
    (label: any) =>
      (typeof label === "string" ? label : label?.name || "").toLowerCase() ===
      labelName.toLowerCase()
  );
}

// Reduces a chronological list of PR reviews per reviewer (case-insensitively),
// updating each reviewer's latest decisive state on APPROVED, CHANGES_REQUESTED,
// or DISMISSED (ignoring COMMENTED/PENDING), and returns logins whose latest
// decisive state is APPROVED.
export function reduceActiveApprovedReviewers(reviews: any[]): string[] {
  const latestByUser = new Map<string, { login: string; state: string }>();
  for (const review of reviews || []) {
    const login = review?.user?.login;
    const state = (review?.state || "").toUpperCase();
    if (!login) {
      continue;
    }
    if (
      state === "APPROVED" ||
      state === "CHANGES_REQUESTED" ||
      state === "DISMISSED"
    ) {
      latestByUser.set(login.toLowerCase(), { login, state });
    }
  }
  const approved: string[] = [];
  for (const entry of latestByUser.values()) {
    if (entry.state === "APPROVED") {
      approved.push(entry.login);
    }
  }
  return approved;
}

export async function getActiveApprovedReviewers(
  pullNumber: number,
  client?: any
): Promise<string[]> {
  const ghClient = client || getGitHubClient();
  const reviews =
    typeof ghClient.paginate === "function"
      ? await ghClient.paginate(ghClient.rest.pulls.listReviews, {
          owner: REPO_OWNER,
          repo: REPO,
          pull_number: pullNumber,
          per_page: 100,
        })
      : (
          await ghClient.rest.pulls.listReviews({
            owner: REPO_OWNER,
            repo: REPO,
            pull_number: pullNumber,
            per_page: 100,
          })
        ).data || [];
  return reduceActiveApprovedReviewers(reviews);
}
