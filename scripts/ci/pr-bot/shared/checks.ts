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

const { getGitHubClient } = require("./githubUtils");
const { MAX_AUTO_RETRIES_PER_RUN } = require("./constants");

export interface CheckStatus {
  completed: boolean;
  succeeded: boolean;
}

export interface CheckRunSummary {
  id: number;
  name: string;
  status: string;
  conclusion: string | null;
  startedAt: string | null;
  completionTime: string | null;
}

const EXCLUDED_EXACT_CHECK_NAMES = new Set([
  // Job name emitted by .github/workflows/pr_signal.yml (workflow name "PR Signal").
  "signal",
  // Job name emitted by .github/workflows/label_prs.yml (workflow name "LabelPrs").
  "label",
]);

const EXCLUDED_CHECK_SUBSTRINGS = [
  "codecov",
  "process-pr-update",
  "pr-bot",
  "gemini",
  "labelprs",
  "pr signal",
  "pr-signal",
  "postcommit",
  "loadtests",
  "load_tests",
  "load tests",
  "performancetests",
  "performance_tests",
  "performance tests",
  "perftests",
  "stresstests",
  "stress_tests",
  "stress tests",
  "benchmark",
  "beam_java_jmh",
  "java jmh",
  "analyze (",
  "change point analysis",
  "codeql",
];

// Deterministic lint, format, license, and workflow checks should not be
// auto-retried because failures require author code changes.
const DETERMINISTIC_LINT_PATTERNS = [
  /\brat\b/i,
  /\bwhitespace\b/i,
  /\bspotless\b/i,
  /\blint\b/i,
  /\bpythonlint\b/i,
  /\bformat(ter)?\b/i,
  /\bpythonformatter\b/i,
  /\bcheckstyle\b/i,
  /\bgha\b/i,
  /\bmypy\b/i,
  /\bpyrefly\b/i,
  /\bpylint\b/i,
  /\byapf\b/i,
  /\bruff\b/i,
];

function parseTimeMs(iso?: string | null): number {
  if (!iso) {
    return 0;
  }
  const parsed = Date.parse(iso);
  return Number.isNaN(parsed) ? 0 : parsed;
}

// Comparator ordering the newest check run first.
// Positive check-run IDs are compared first (monotonically increasing on
// GitHub) so a stale in_progress run cannot mask a newer completed run;
// active runs are prioritized ahead of completed runs when IDs are absent.
export function compareCheckRunsNewestFirst(
  a: CheckRunSummary,
  b: CheckRunSummary
): number {
  if ((a.id || 0) > 0 && (b.id || 0) > 0 && a.id !== b.id) {
    return b.id - a.id;
  }

  const aCompleted = a.status === "completed";
  const bCompleted = b.status === "completed";
  if (aCompleted !== bCompleted) {
    return aCompleted ? 1 : -1;
  }

  const aStart = parseTimeMs(a.startedAt);
  const bStart = parseTimeMs(b.startedAt);
  if (aStart !== bStart) {
    return bStart - aStart;
  }

  const aComplete = parseTimeMs(a.completionTime);
  const bComplete = parseTimeMs(b.completionTime);
  if (aComplete !== bComplete) {
    return bComplete - aComplete;
  }
  return (b.id || 0) - (a.id || 0);
}

// Returns the status of the most recent check runs for a commit SHA.
// Note: When zero non-excluded check runs exist (for example on external fork
// PRs awaiting workflow approval before Fork CI is implemented), this
// intentionally returns { completed: true, succeeded: true } so PRs are not
// deadlocked waiting for checks that cannot start automatically.
export async function getChecksStatus(
  owner: string,
  repo: string,
  checkSha: string,
  githubClient?: any
): Promise<CheckStatus> {
  let checkStatus: CheckStatus = {
    completed: true,
    succeeded: true,
  };
  const mostRecentChecks = await getMostRecentChecks(
    owner,
    repo,
    checkSha,
    githubClient
  );
  for (let i = 0; i < mostRecentChecks.length; i++) {
    if (mostRecentChecks[i].status != "completed") {
      checkStatus.completed = false;
    }
    if (
      mostRecentChecks[i].conclusion != "success" &&
      mostRecentChecks[i].conclusion != "skipped" &&
      mostRecentChecks[i].conclusion != "neutral"
    ) {
      checkStatus.succeeded = false;
    }
  }

  return checkStatus;
}

export async function getMostRecentChecks(
  owner: string,
  repo: string,
  checkSha: string,
  githubClient?: any
): Promise<CheckRunSummary[]> {
  let mostRecentChecks: CheckRunSummary[] = [];
  const checksByName = await getChecksByName(
    owner,
    repo,
    checkSha,
    githubClient
  );

  const checkNames = Object.keys(checksByName);
  for (let i = 0; i < checkNames.length; i++) {
    let checks = checksByName[checkNames[i]];
    let mostRecent = [...checks].sort(compareCheckRunsNewestFirst)[0];
    mostRecentChecks.push(mostRecent);
  }

  return mostRecentChecks;
}

async function getChecksByName(
  owner: string,
  repo: string,
  checkSha: string,
  githubClient?: any
): Promise<{ [name: string]: CheckRunSummary[] }> {
  const client = githubClient || getGitHubClient();
  const paginated = await client.paginate(client.rest.checks.listForRef, {
    owner: owner,
    repo: repo,
    ref: checkSha,
    per_page: 100,
  });
  const allChecks: any[] = Array.isArray(paginated)
    ? paginated
    : paginated?.check_runs || [];
  let checksByName: { [name: string]: CheckRunSummary[] } = {};
  allChecks.forEach((checkRun: any) => {
    if (!shouldExcludeCheck(checkRun)) {
      let name = checkRun.name;
      let check: CheckRunSummary = {
        id: checkRun.id || 0,
        name: checkRun.name,
        status: checkRun.status,
        conclusion: checkRun.conclusion,
        startedAt: checkRun.started_at || null,
        completionTime: checkRun.completed_at || null,
      };
      if (!checksByName[name]) {
        checksByName[name] = [check];
      } else {
        checksByName[name].push(check);
      }
    }
  });

  return checksByName;
}

// Returns checks we should exclude because they are flaky, meta/bot checks, or
// gated separately (such as Gemini code review via ready-for-human).
export function shouldExcludeCheck(check: { name: string }): boolean {
  const name = (check?.name || "").trim().toLowerCase();
  if (EXCLUDED_EXACT_CHECK_NAMES.has(name)) {
    return true;
  }
  return EXCLUDED_CHECK_SUBSTRINGS.some(
    (excluded) => name.indexOf(excluded) !== -1
  );
}

export function isDeterministicLintWorkflow(workflowName: string): boolean {
  const normalized = (workflowName || "").replace(/_/g, " ");
  return DETERMINISTIC_LINT_PATTERNS.some((pattern) =>
    pattern.test(normalized)
  );
}

export function isAutoRetryableWorkflowRun(run: {
  name?: string;
  status?: string;
  conclusion?: string | null;
}): boolean {
  if (
    run?.status !== "completed" ||
    (run?.conclusion !== "failure" && run?.conclusion !== "timed_out")
  ) {
    return false;
  }
  const name = run?.name || "";
  if (!name.toLowerCase().includes("precommit")) {
    return false;
  }
  if (shouldExcludeCheck({ name })) {
    return false;
  }
  if (isDeterministicLintWorkflow(name)) {
    return false;
  }
  return true;
}

// Triggers at most MAX_AUTO_RETRIES_PER_RUN automatic reruns of failed jobs
// per (headSha, workflowRunId) for non-lint PreCommit workflows to absorb
// transient CI flakes before deferring reviewer assignment.
export async function retryFailedPreCommitRuns(
  owner: string,
  repo: string,
  headSha: string,
  prState: { autoRetriedRuns?: { [key: string]: number } },
  githubClient?: any,
  maxRetriesPerRun: number = MAX_AUTO_RETRIES_PER_RUN
): Promise<{ retriedRunIds: number[]; deferredRetry?: boolean }> {
  const retriedRunIds: number[] = [];
  let deferredRetry = false;
  if (!headSha) {
    return { retriedRunIds };
  }
  const client = githubClient || getGitHubClient();
  if (
    !client?.rest?.actions?.listWorkflowRunsForRepo ||
    !client?.rest?.actions?.reRunWorkflowFailedJobs
  ) {
    return { retriedRunIds };
  }

  // Prune retry tracking entries from older commits on this PR.
  const existing = prState.autoRetriedRuns || {};
  const pruned: { [key: string]: number } = {};
  const shaPrefix = `${headSha}:`;
  for (const [key, count] of Object.entries(existing)) {
    if (key.startsWith(shaPrefix)) {
      pruned[key] = count;
    }
  }
  prState.autoRetriedRuns = pruned;

  let runs: any[] = [];
  try {
    const paginatedRuns = await client.paginate(
      client.rest.actions.listWorkflowRunsForRepo,
      {
        owner,
        repo,
        head_sha: headSha,
        per_page: 100,
      }
    );
    runs = Array.isArray(paginatedRuns)
      ? paginatedRuns
      : paginatedRuns?.workflow_runs || [];
  } catch (err) {
    console.log(
      `Unable to list workflow runs for ${headSha} (best effort): ${err}`
    );
    return { retriedRunIds, deferredRetry: true };
  }

  const newestRunByWorkflow = new Map<string | number, any>();
  for (const run of runs) {
    const workflowKey = run?.workflow_id ?? run?.name;
    if (!workflowKey) {
      continue;
    }
    const existingRun = newestRunByWorkflow.get(workflowKey);
    if (!existingRun || (run.id || 0) > (existingRun.id || 0)) {
      newestRunByWorkflow.set(workflowKey, run);
    }
  }

  // Pre-scan newest runs per workflow: if any non-excluded completed failing
  // workflow on headSha cannot be auto-retried (e.g., deterministic lint/format
  // failure or a workflow whose retry budget is already exhausted), skip
  // retrying other PreCommit runs so we don't waste runner capacity or delay
  // notifyChecksFailed on a commit that already requires author action.
  const retryableRuns: { run: any; retryKey: string; attempts: number }[] = [];
  let hasActiveRun = false;
  for (const run of newestRunByWorkflow.values()) {
    if (!run?.id || shouldExcludeCheck({ name: run?.name || "" })) {
      continue;
    }
    if (
      run.status === "queued" ||
      run.status === "in_progress" ||
      run.status === "requested" ||
      run.status === "pending"
    ) {
      hasActiveRun = true;
      continue;
    }
    if (run.status !== "completed") {
      continue;
    }
    if (
      run.conclusion === "success" ||
      run.conclusion === "skipped" ||
      run.conclusion === "neutral"
    ) {
      continue;
    }
    if (!isAutoRetryableWorkflowRun(run)) {
      return { retriedRunIds };
    }
    const retryKey = `${headSha}:${run.id}`;
    const attempts = prState.autoRetriedRuns[retryKey] || 0;
    if (attempts >= maxRetriesPerRun) {
      return { retriedRunIds };
    }
    retryableRuns.push({ run, retryKey, attempts });
  }
  if (retryableRuns.length === 0 && hasActiveRun) {
    return { retriedRunIds, deferredRetry: true };
  }

  for (const { run, retryKey, attempts } of retryableRuns) {
    try {
      await client.rest.actions.reRunWorkflowFailedJobs({
        owner,
        repo,
        run_id: run.id,
      });
      prState.autoRetriedRuns[retryKey] = attempts + 1;
      retriedRunIds.push(run.id);
    } catch (err: any) {
      const status = err?.status ?? err?.response?.status;
      const headers = err?.response?.headers || {};
      const errMessage = String(
        err?.response?.data?.message || err?.message || ""
      ).toLowerCase();
      const isRateLimit403 =
        status === 403 &&
        (String(headers["x-ratelimit-remaining"]) === "0" ||
          Boolean(headers["retry-after"]) ||
          errMessage.includes("rate limit"));
      console.log(
        `Unable to auto-retry failed workflow run ${run.id} (${run.name}) (best effort): ${err}`
      );
      if (isRateLimit403 || status === 429) {
        deferredRetry = true;
        break;
      }
      const isAlreadyRunning =
        (status === 403 || status === 422) &&
        (errMessage.includes("already running") ||
          errMessage.includes("in progress") ||
          errMessage.includes("already queued"));
      if (isAlreadyRunning) {
        deferredRetry = true;
        continue;
      }
      if (
        (status === 403 && !isRateLimit403) ||
        status === 404 ||
        status === 422
      ) {
        prState.autoRetriedRuns[retryKey] = maxRetriesPerRun;
        deferredRetry = false;
        break;
      }
      deferredRetry = true;
    }
  }

  return deferredRetry ? { retriedRunIds, deferredRetry: true } : { retriedRunIds };
}
