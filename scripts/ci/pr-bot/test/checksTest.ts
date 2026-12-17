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
const {
  getChecksStatus,
  isAutoRetryableWorkflowRun,
  isDeterministicLintWorkflow,
  retryFailedPreCommitRuns,
  shouldExcludeCheck,
} = require("../shared/checks");

describe("checks", function () {
  it("intentionally passes through when zero non-excluded checks exist", async function () {
    const mockClient = {
      rest: { checks: { listForRef: "listForRef" } },
      paginate: async () => [
        {
          id: 1,
          name: "codecov/patch",
          status: "completed",
          conclusion: "failure",
          completed_at: "2026-12-03T10:00:00Z",
        },
      ],
    };

    const status = await getChecksStatus("apache", "beam", "abc", mockClient);
    assert.deepEqual(status, { completed: true, succeeded: true });
  });

  it("paginates checks.listForRef with per_page 100 and inspects runs beyond 30", async function () {
    let seenParams: any = null;
    const runs: any[] = [];
    for (let i = 0; i < 35; i++) {
      runs.push({
        id: i + 1,
        name: `check-${i}`,
        status: "completed",
        conclusion: i === 34 ? "failure" : "success",
        started_at: "2026-12-03T10:00:00Z",
        completed_at: "2026-12-03T10:05:00Z",
      });
    }
    const mockClient = {
      rest: { checks: { listForRef: "listForRef" } },
      paginate: async (_fn: any, params: any) => {
        seenParams = params;
        return runs;
      },
    };

    const status = await getChecksStatus("apache", "beam", "sha1", mockClient);
    assert.equal(seenParams.per_page, 100);
    assert.deepEqual(status, { completed: true, succeeded: false });
  });

  it("picks the newest completed check run so a passing rerun overrides an older failure", async function () {
    const mockClient = {
      rest: { checks: { listForRef: "listForRef" } },
      paginate: async () => [
        {
          id: 10,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "failure",
          started_at: "2026-12-03T10:00:00Z",
          completed_at: "2026-12-03T10:10:00Z",
        },
        {
          id: 11,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "success",
          started_at: "2026-12-03T10:20:00Z",
          completed_at: "2026-12-03T10:30:00Z",
        },
      ],
    };

    const status = await getChecksStatus("apache", "beam", "sha2", mockClient);
    assert.deepEqual(status, { completed: true, succeeded: true });

    // Overlapping runs: older hung run completes later than newer passing rerun; newer id wins.
    const overlapClient = {
      rest: { checks: { listForRef: "listForRef" } },
      paginate: async () => [
        {
          id: 10,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "failure",
          started_at: "2026-12-03T10:00:00Z",
          completed_at: "2026-12-03T11:00:00Z",
        },
        {
          id: 11,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "success",
          started_at: "2026-12-03T10:10:00Z",
          completed_at: "2026-12-03T10:25:00Z",
        },
      ],
    };
    assert.deepEqual(
      await getChecksStatus("apache", "beam", "sha-overlap", overlapClient),
      { completed: true, succeeded: true }
    );
  });

  it("treats an active in_progress rerun with null completed_at as newest", async function () {
    const mockClient = {
      rest: { checks: { listForRef: "listForRef" } },
      paginate: async () => [
        {
          id: 20,
          name: "PreCommit Go",
          status: "completed",
          conclusion: "failure",
          started_at: "2026-12-03T10:00:00Z",
          completed_at: "2026-12-03T10:10:00Z",
        },
        {
          id: 21,
          name: "PreCommit Go",
          status: "in_progress",
          conclusion: null,
          started_at: "2026-12-03T10:15:00Z",
          completed_at: null,
        },
      ],
    };

    const status = await getChecksStatus("apache", "beam", "sha3", mockClient);
    assert.deepEqual(status, { completed: false, succeeded: false });

    // A stale in_progress run with a lower ID must not mask a newer completed passing run.
    const staleInProgressClient = {
      rest: { checks: { listForRef: "listForRef" } },
      paginate: async () => [
        {
          id: 20,
          name: "PreCommit Go",
          status: "in_progress",
          conclusion: null,
          started_at: "2026-12-03T10:00:00Z",
          completed_at: null,
        },
        {
          id: 21,
          name: "PreCommit Go",
          status: "completed",
          conclusion: "success",
          started_at: "2026-12-03T10:05:00Z",
          completed_at: "2026-12-03T10:15:00Z",
        },
      ],
    };
    assert.deepEqual(
      await getChecksStatus("apache", "beam", "sha3b", staleInProgressClient),
      { completed: true, succeeded: true }
    );
  });

  it("excludes meta, gemini, and non-precommit checks while keeping deterministic checks", function () {
    assert.equal(shouldExcludeCheck({ name: "codecov/project" }), true);
    assert.equal(shouldExcludeCheck({ name: "process-pr-update" }), true);
    assert.equal(shouldExcludeCheck({ name: "Gemini Code Review" }), true);
    assert.equal(shouldExcludeCheck({ name: "PostCommit Java" }), true);
    assert.equal(shouldExcludeCheck({ name: "PR Signal" }), true);
    assert.equal(shouldExcludeCheck({ name: "signal" }), true);
    assert.equal(shouldExcludeCheck({ name: "label" }), true);
    assert.equal(
      shouldExcludeCheck({ name: "IO_Iceberg_Performance_Tests" }),
      true
    );
    assert.equal(
      shouldExcludeCheck({ name: "beam_PerfTests_xlang_KafkaIO_Python" }),
      true
    );
    assert.equal(
      shouldExcludeCheck({ name: "beam_CloudML_Benchmarks_Dataflow" }),
      true
    );
    assert.equal(
      shouldExcludeCheck({ name: "beam_Python_CostBenchmark_Dataflow" }),
      true
    );
    assert.equal(shouldExcludeCheck({ name: "beam_Java_JMH" }), true);
    assert.equal(shouldExcludeCheck({ name: "Java JMH" }), true);
    assert.equal(shouldExcludeCheck({ name: "Analyze (java-kotlin)" }), true);
    assert.equal(
      shouldExcludeCheck({ name: "Run Change Point Analysis." }),
      true
    );
    assert.equal(shouldExcludeCheck({ name: "CodeQL" }), true);
    assert.equal(
      shouldExcludeCheck({
        name: "PreCommit Integration and Load Test Framework",
      }),
      false
    );
    assert.equal(shouldExcludeCheck({ name: "PreCommit RAT" }), false);
    assert.equal(shouldExcludeCheck({ name: "PreCommit Python" }), false);
  });

  it("distinguishes deterministic lint workflows from retryable PreCommit suites", function () {
    assert.equal(isDeterministicLintWorkflow("PreCommit RAT"), true);
    assert.equal(isDeterministicLintWorkflow("PreCommit Whitespace"), true);
    assert.equal(isDeterministicLintWorkflow("PreCommit Spotless"), true);
    assert.equal(isDeterministicLintWorkflow("PreCommit Python Lint"), true);
    assert.equal(isDeterministicLintWorkflow("PreCommit Python Pyrefly"), true);
    assert.equal(
      isDeterministicLintWorkflow("PreCommit Python Formatter"),
      true
    );
    assert.equal(isDeterministicLintWorkflow("PreCommit GHA"), true);
    assert.equal(isDeterministicLintWorkflow("beam_PreCommit_PythonLint"), true);
    assert.equal(isDeterministicLintWorkflow("beam_PreCommit_RAT"), true);
    assert.equal(isDeterministicLintWorkflow("beam_PreCommit_Spotless"), true);
    // "Integration" contains "rat" as a substring and must NOT match RAT.
    assert.equal(
      isDeterministicLintWorkflow("PreCommit Python Integration"),
      false
    );
    assert.equal(
      isAutoRetryableWorkflowRun({
        name: "PreCommit Python Integration",
        status: "completed",
        conclusion: "failure",
      }),
      true
    );
    assert.equal(
      isAutoRetryableWorkflowRun({
        name: "PreCommit Java",
        status: "completed",
        conclusion: "timed_out",
      }),
      true
    );
    assert.equal(
      isAutoRetryableWorkflowRun({
        name: "PreCommit Spotless",
        status: "completed",
        conclusion: "failure",
      }),
      false
    );
  });

  it("retries failed non-lint PreCommit runs at most once per (headSha, runId) and prunes old SHAs", async function () {
    const retried: number[] = [];
    const mockClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            retried.push(run_id);
          },
        },
      },
      paginate: async () => [
        {
          id: 501,
          name: "PreCommit Java",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 503,
          name: "PreCommit Go",
          status: "completed",
          conclusion: "success",
        },
      ],
    };

    const prState: { autoRetriedRuns: { [key: string]: number } } = {
      autoRetriedRuns: { "oldsha:999": 1 },
    };

    const first = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "newsha",
      prState,
      mockClient
    );
    assert.deepEqual(first.retriedRunIds, [501]);
    assert.deepEqual(retried, [501]);
    assert.deepEqual(prState.autoRetriedRuns, { "newsha:501": 1 });

    // Second invocation for the same SHA + runId must not retry again.
    const second = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "newsha",
      prState,
      mockClient
    );
    assert.deepEqual(second.retriedRunIds, []);
    assert.deepEqual(retried, [501]);
  });

  it("skips auto-retrying when a deterministic lint failure or retry-exhausted PreCommit failure is also present", async function () {
    const retried: number[] = [];
    const lintPlusFlakeClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            retried.push(run_id);
          },
        },
      },
      paginate: async () => [
        {
          id: 511,
          workflow_id: 1,
          name: "PreCommit Java",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 512,
          workflow_id: 2,
          name: "PreCommit RAT",
          status: "completed",
          conclusion: "failure",
        },
      ],
    };

    const lintResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-lint",
      { autoRetriedRuns: {} },
      lintPlusFlakeClient
    );
    assert.deepEqual(lintResult.retriedRunIds, []);
    assert.deepEqual(retried, []);

    const exhaustedPlusFreshClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            retried.push(run_id);
          },
        },
      },
      paginate: async () => [
        {
          id: 521,
          workflow_id: 1,
          name: "PreCommit Java",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 522,
          workflow_id: 2,
          name: "PreCommit Go",
          status: "completed",
          conclusion: "failure",
        },
      ],
    };

    const exhaustedResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-exhausted",
      { autoRetriedRuns: { "sha-exhausted:521": 1 } },
      exhaustedPlusFreshClient
    );
    assert.deepEqual(exhaustedResult.retriedRunIds, []);
    assert.deepEqual(retried, []);
  });

  it("ignores superseded failed runs for a workflow and handles listWorkflowRunsForRepo errors best-effort", async function () {
    const retried: number[] = [];
    const mockClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            retried.push(run_id);
          },
        },
      },
      paginate: async () => [
        {
          id: 601,
          workflow_id: 42,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 602,
          workflow_id: 42,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "success",
        },
      ],
    };

    const prState = { autoRetriedRuns: {} };
    const result = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-superseded",
      prState,
      mockClient
    );
    assert.deepEqual(result.retriedRunIds, []);
    assert.deepEqual(retried, []);

    const errorClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async () => {},
        },
      },
      paginate: async () => {
        throw new Error("HTTP 403");
      },
    };
    const errorResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-error",
      { autoRetriedRuns: {} },
      errorClient
    );
    assert.deepEqual(errorResult, { retriedRunIds: [], deferredRetry: true });

    // If reRunWorkflowFailedJobs fails with a transient 5xx for one run, continue retrying other failed runs.
    const partialRetried: number[] = [];
    const partialErrorClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            if (run_id === 701) {
              throw Object.assign(new Error("HTTP 502"), { status: 502 });
            }
            partialRetried.push(run_id);
          },
        },
      },
      paginate: async () => [
        {
          id: 701,
          workflow_id: 1,
          name: "PreCommit Java",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 702,
          workflow_id: 2,
          name: "PreCommit Go",
          status: "completed",
          conclusion: "failure",
        },
      ],
    };
    const partialState: { autoRetriedRuns: { [key: string]: number } } = {
      autoRetriedRuns: {},
    };
    const partialResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-partial",
      partialState,
      partialErrorClient
    );
    assert.deepEqual(partialResult.retriedRunIds, [702]);
    assert.equal(partialResult.deferredRetry, true);
    assert.deepEqual(partialRetried, [702]);
    assert.deepEqual(partialState.autoRetriedRuns, { "sha-partial:702": 1 });
  });

  it("retries timed_out PreCommit runs, ignores excluded Java JMH failures, breaks on rate-limit 403/429 with deferredRetry, and exhausts budget on permanent 403/404/422", async function () {
    // Rate-limit 403 (secondary message, x-ratelimit-remaining: 0, retry-after) and 429 break with deferredRetry and preserve budget.
    for (const [label, err] of [
      [
        "secondary-403",
        Object.assign(new Error("You have exceeded a secondary rate limit"), {
          status: 403,
          response: { headers: { "x-ratelimit-remaining": "4999" } },
        }),
      ],
      [
        "header-remaining-403",
        Object.assign(new Error("Forbidden"), {
          status: 403,
          response: { headers: { "x-ratelimit-remaining": "0" } },
        }),
      ],
      [
        "retry-after-403",
        Object.assign(new Error("Forbidden"), {
          status: 403,
          response: { headers: { "retry-after": "60" } },
        }),
      ],
      [
        "http-429",
        Object.assign(new Error("Too Many Requests"), { status: 429 }),
      ],
    ] as const) {
      const attempted: number[] = [];
      const rateLimitClient = {
        rest: {
          actions: {
            listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
            reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
              attempted.push(run_id);
              throw err;
            },
          },
        },
        paginate: async () => [
          {
            id: 811,
            workflow_id: 1,
            name: "PreCommit Java",
            status: "completed",
            conclusion: "failure",
          },
          {
            id: 812,
            workflow_id: 2,
            name: "PreCommit Go",
            status: "completed",
            conclusion: "failure",
          },
        ],
      };
      const rlState: { autoRetriedRuns: { [key: string]: number } } = {
        autoRetriedRuns: {},
      };
      const rlResult = await retryFailedPreCommitRuns(
        "apache",
        "beam",
        `sha-${label}`,
        rlState,
        rateLimitClient
      );
      assert.deepEqual(rlResult, { retriedRunIds: [], deferredRetry: true });
      assert.deepEqual(attempted, [811]);
      assert.deepEqual(rlState.autoRetriedRuns, {});
    }

    // Permanent 403 (non-rate-limit), 404, and 422 exhaust budget and stop retrying remaining runs.
    for (const status of [403, 404, 422]) {
      const retried: number[] = [];
      const permClient = {
        rest: {
          actions: {
            listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
            reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
              if (run_id === 803) {
                throw Object.assign(new Error(`HTTP ${status}`), { status });
              }
              retried.push(run_id);
            },
          },
        },
        paginate: async () => [
          {
            id: 801,
            workflow_id: 1,
            name: "Java JMH",
            status: "completed",
            conclusion: "failure",
          },
          {
            id: 802,
            workflow_id: 2,
            name: "PreCommit Java",
            status: "completed",
            conclusion: "timed_out",
          },
          {
            id: 803,
            workflow_id: 3,
            name: "PreCommit Python",
            status: "completed",
            conclusion: "failure",
          },
          {
            id: 805,
            workflow_id: 5,
            name: "PreCommit SQL",
            status: "completed",
            conclusion: "failure",
          },
        ],
      };

      const prState: { autoRetriedRuns: { [key: string]: number } } = {
        autoRetriedRuns: {},
      };
      const result = await retryFailedPreCommitRuns(
        "apache",
        "beam",
        `sha-perm-${status}`,
        prState,
        permClient
      );
      assert.deepEqual(result, { retriedRunIds: [802] });
      assert.deepEqual(retried, [802]);
      assert.deepEqual(prState.autoRetriedRuns, {
        [`sha-perm-${status}:802`]: 1,
        [`sha-perm-${status}:803`]: 1,
      });
    }

    // Transient 502 on run 1 followed by permanent 422 on run 2 must clear deferredRetry
    // so processPull persists the exhausted budget and calls notifyChecksFailed.
    const mixedClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            if (run_id === 821) {
              throw Object.assign(new Error("HTTP 502"), { status: 502 });
            }
            if (run_id === 822) {
              throw Object.assign(new Error("HTTP 422"), { status: 422 });
            }
          },
        },
      },
      paginate: async () => [
        {
          id: 821,
          workflow_id: 1,
          name: "PreCommit Java",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 822,
          workflow_id: 2,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "failure",
        },
      ],
    };
    const mixedState: { autoRetriedRuns: { [key: string]: number } } = {
      autoRetriedRuns: {},
    };
    const mixedResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-mixed-502-422",
      mixedState,
      mixedClient
    );
    assert.deepEqual(mixedResult, { retriedRunIds: [] });
    assert.deepEqual(mixedState.autoRetriedRuns, { "sha-mixed-502-422:822": 1 });

    // Concurrent already-running 403/422 responses must preserve retry budget and set deferredRetry.
    const alreadyRunningClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async ({ run_id }: { run_id: number }) => {
            if (run_id === 831) {
              throw Object.assign(
                new Error("This workflow is already running"),
                { status: 403 }
              );
            }
            if (run_id === 832) {
              throw Object.assign(new Error("Workflow run is in progress"), {
                status: 422,
              });
            }
          },
        },
      },
      paginate: async () => [
        {
          id: 831,
          workflow_id: 1,
          name: "PreCommit Java",
          status: "completed",
          conclusion: "failure",
        },
        {
          id: 832,
          workflow_id: 2,
          name: "PreCommit Python",
          status: "completed",
          conclusion: "failure",
        },
      ],
    };
    const alreadyRunningState: { autoRetriedRuns: { [key: string]: number } } =
      { autoRetriedRuns: {} };
    const alreadyRunningResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-already-running",
      alreadyRunningState,
      alreadyRunningClient
    );
    assert.deepEqual(alreadyRunningResult, {
      retriedRunIds: [],
      deferredRetry: true,
    });
    assert.deepEqual(alreadyRunningState.autoRetriedRuns, {});

    // Active (queued/in_progress) non-excluded workflow run visible in listWorkflowRunsForRepo
    // must return deferredRetry: true when no unrecoverable completed failure exists.
    const activeRunClient = {
      rest: {
        actions: {
          listWorkflowRunsForRepo: "listWorkflowRunsForRepo",
          reRunWorkflowFailedJobs: async () => {
            throw new Error("should not rerun an already-active workflow");
          },
        },
      },
      paginate: async () => [
        {
          id: 841,
          workflow_id: 1,
          name: "PreCommit Java",
          status: "in_progress",
          conclusion: null,
        },
      ],
    };
    const activeRunResult = await retryFailedPreCommitRuns(
      "apache",
      "beam",
      "sha-active-run",
      { autoRetriedRuns: {} },
      activeRunClient
    );
    assert.deepEqual(activeRunResult, {
      retriedRunIds: [],
      deferredRetry: true,
    });
  });
});

export {};
