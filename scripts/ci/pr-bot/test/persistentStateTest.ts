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
const { execFileSync } = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");
const {
  PersistentState,
  commitStateToRepo,
} = require("../shared/persistentState");

function git(cwd: string, args: string[]): string {
  return execFileSync("git", args, {
    cwd,
    encoding: "utf-8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();
}

function createTempStateRepos() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "pr-bot-state-test-"));
  const bareDir = path.join(root, "origin.git");
  const seedDir = path.join(root, "seed");
  fs.mkdirSync(bareDir);
  fs.mkdirSync(seedDir);

  git(bareDir, ["init", "--bare"]);
  git(seedDir, ["init"]);
  git(seedDir, ["config", "user.name", "test-bot"]);
  git(seedDir, ["config", "user.email", "test-bot@example.com"]);
  git(seedDir, ["checkout", "-b", "pr-bot-state"]);
  fs.mkdirSync(path.join(seedDir, "state", "pr-state"), { recursive: true });
  fs.writeFileSync(
    path.join(seedDir, "state", "pr-state", "pr-0.json"),
    JSON.stringify({ nextAction: "Author" }, null, 2)
  );
  git(seedDir, ["add", "-A"]);
  git(seedDir, ["commit", "-m", "Seed history"]);
  fs.writeFileSync(
    path.join(seedDir, "state", "pr-state", "pr-1.json"),
    JSON.stringify({ nextAction: "Author" }, null, 2)
  );
  git(seedDir, ["add", "-A"]);
  git(seedDir, ["commit", "-m", "Initial state"]);
  git(seedDir, ["remote", "add", "origin", `file://${bareDir}`]);
  git(seedDir, ["push", "origin", "pr-bot-state"]);

  function cloneShallow(name: string): string {
    const dir = path.join(root, name);
    fs.mkdirSync(dir);
    git(dir, ["init"]);
    git(dir, ["config", "user.name", "test-bot"]);
    git(dir, ["config", "user.email", "test-bot@example.com"]);
    git(dir, ["config", "pull.rebase", "false"]);
    git(dir, ["remote", "add", "origin", `file://${bareDir}`]);
    git(dir, ["fetch", "origin", "pr-bot-state", "--depth=1"]);
    git(dir, ["checkout", "pr-bot-state"]);
    assert.equal(fs.existsSync(path.join(dir, ".git", "shallow")), true);
    return dir;
  }

  return {
    root,
    bareDir,
    cloneShallow,
    cleanup: () => fs.rmSync(root, { recursive: true, force: true }),
  };
}

describe("PersistentState", function () {
  this.timeout(10000);

  it("writes PR state JSON and pushes to pr-bot-state immediately", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    try {
      const worker = env.cloneShallow("worker");
      process.chdir(worker);

      const state = new PersistentState();
      await state.writePrState(101, { nextAction: "Reviewers" });

      const verifier = env.cloneShallow("verifier");
      const saved = JSON.parse(
        fs.readFileSync(
          path.join(verifier, "state", "pr-state", "pr-101.json"),
          "utf-8"
        )
      );
      assert.equal(saved.nextAction, "Reviewers");
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("rebases and retries when git push fails due to concurrent disjoint update", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Worker 1 advances origin/pr-bot-state by two commits before worker 2 pushes.
      process.chdir(worker1);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-101.json"),
        JSON.stringify({ nextAction: "Reviewers" }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-102.json"),
        JSON.stringify({ nextAction: "Reviewers" }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);

      // Worker 2 writes disjoint pr-103.json from the stale shallow base and must rebase + retry.
      process.chdir(worker2);
      fs.writeFileSync(
        path.join(worker2, "state", "pr-state", "pr-103.json"),
        JSON.stringify({ nextAction: "Author" }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);

      const verifier = env.cloneShallow("verifier");
      assert.equal(
        fs.existsSync(path.join(verifier, "state", "pr-state", "pr-101.json")),
        true
      );
      assert.equal(
        fs.existsSync(path.join(verifier, "state", "pr-state", "pr-102.json")),
        true
      );
      assert.equal(
        fs.existsSync(path.join(verifier, "state", "pr-state", "pr-103.json")),
        true
      );
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("falls back to merge with -X ours when rebase conflicts on the same file", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Worker 1 advances origin/pr-bot-state by two commits: updating pr-1.json, then adding pr-201.json.
      process.chdir(worker1);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-1.json"),
        JSON.stringify({ nextAction: "Reviewers", committerAssigned: true }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-201.json"),
        JSON.stringify({ nextAction: "Reviewers" }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);

      // Worker 2 makes a conflicting update to pr-1.json; rebase conflicts and merge -X ours wins.
      process.chdir(worker2);
      fs.writeFileSync(
        path.join(worker2, "state", "pr-state", "pr-1.json"),
        JSON.stringify({ nextAction: "Author", stopReviewerNotifications: true }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);

      const verifier = env.cloneShallow("verifier");
      const mergedPr1 = JSON.parse(
        fs.readFileSync(
          path.join(verifier, "state", "pr-state", "pr-1.json"),
          "utf-8"
        )
      );
      assert.equal(mergedPr1.stopReviewerNotifications, true);
      assert.equal(
        fs.existsSync(path.join(verifier, "state", "pr-state", "pr-201.json")),
        true
      );
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("rethrows after exhausting maxPushAttempts", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      process.chdir(worker1);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-301.json"),
        JSON.stringify({ nextAction: "Reviewers" }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);

      process.chdir(worker2);
      fs.writeFileSync(
        path.join(worker2, "state", "pr-state", "pr-302.json"),
        JSON.stringify({ nextAction: "Author" }, null, 2)
      );
      await assert.rejects(() => commitStateToRepo(1));
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("clamps non-positive maxPushAttempts to at least one push attempt", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    try {
      const worker = env.cloneShallow("worker");
      process.chdir(worker);
      fs.writeFileSync(
        path.join(worker, "state", "pr-state", "pr-401.json"),
        JSON.stringify({ nextAction: "Reviewers" }, null, 2)
      );
      assert.equal(await commitStateToRepo(0), true);

      const verifier = env.cloneShallow("verifier");
      assert.equal(
        fs.existsSync(path.join(verifier, "state", "pr-state", "pr-401.json")),
        true
      );
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("persists per-reviewer assignment files so concurrent disjoint reviewer updates rebase without clobbering", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      // Seed alice with one assignment so worker1 can refund it concurrently.
      const seeder = env.cloneShallow("seeder");
      process.chdir(seeder);
      const seedState = new PersistentState();
      const seededAssignments = await seedState.getReviewerAssignmentsState();
      seededAssignments.recordAssignment("alice", 500, NOW - 1000);
      await seedState.writeReviewerAssignmentsState(seededAssignments);

      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Both workers read the initial state before either pushes.
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();

      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();

      // Worker 1 refunds alice's assignment and pushes first (leaving empty entries array).
      process.chdir(worker1);
      assignments1.removeAssignment("alice", 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 assigns bob from the stale snapshot and pushes concurrently;
      // per-reviewer files + delta replay preserve both alice's refund and bob's assignment.
      process.chdir(worker2);
      assignments2.recordAssignment("bob", 501, NOW);
      await state2.writeReviewerAssignmentsState(assignments2);

      const verifier = env.cloneShallow("verifier");
      process.chdir(verifier);
      const verifyState = new PersistentState();
      const finalAssignments = await verifyState.getReviewerAssignmentsState();
      assert.equal(finalAssignments.getRecentCount("alice", 10, NOW), 0);
      assert.equal(finalAssignments.getRecentCount("bob", 10, NOW), 1);
      const aliceJson = JSON.parse(
        fs.readFileSync(
          path.join(verifier, "state", "reviewer-assignments", "alice.json"),
          "utf-8"
        )
      );
      assert.deepEqual(aliceJson, { reviewer: "alice", entries: [] });
      assert.equal(
        fs.existsSync(
          path.join(verifier, "state", "reviewer-assignments", "bob.json")
        ),
        true
      );
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("preserves concurrent refund and new assignment on the same reviewer without modify/delete or clobber", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      const seeder = env.cloneShallow("seeder");
      process.chdir(seeder);
      const seedState = new PersistentState();
      const seededAssignments = await seedState.getReviewerAssignmentsState();
      seededAssignments.recordAssignment("alice", 500, NOW - 1000);
      await seedState.writeReviewerAssignmentsState(seededAssignments);

      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Both workers read the same initial snapshot with alice assigned to PR 500.
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();

      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();

      // Worker 1 refunds PR 500 on alice (emptying alice.json) and pushes first.
      process.chdir(worker1);
      assignments1.removeAssignment("alice", 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 assigns PR 501 to alice concurrently and pushes; delta replay must
      // preserve both Worker 1's refund of PR 500 and Worker 2's assignment of PR 501.
      process.chdir(worker2);
      assignments2.recordAssignment("alice", 501, NOW);
      await state2.writeReviewerAssignmentsState(assignments2);

      const verifier = env.cloneShallow("verifier");
      process.chdir(verifier);
      const verifyState = new PersistentState();
      const finalAssignments = await verifyState.getReviewerAssignmentsState();
      assert.equal(finalAssignments.getRecentCount("alice", 10, NOW), 1);
      assert.deepEqual(finalAssignments.assignments["alice"], [
        { prNumber: 501, assignedAt: NOW },
      ]);
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("merges pending deltas onto disk after an intervening writePrState rebase brings concurrent reviewer updates", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Worker 2 loads empty reviewer assignments before Worker 1 pushes.
      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();

      // Worker 1 assigns alice to PR 601 and pushes.
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();
      assignments1.recordAssignment("alice", 601, NOW - 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 writes PR state first (which rebases Worker 1's alice.json onto disk),
      // then writes its own assignment of alice to PR 602; both 601 and 602 must survive.
      process.chdir(worker2);
      await state2.writePrState(602, { nextAction: "Reviewers" });
      assignments2.recordAssignment("alice", 602, NOW);
      await state2.writeReviewerAssignmentsState(assignments2);

      const verifier = env.cloneShallow("verifier");
      process.chdir(verifier);
      const verifyState = new PersistentState();
      const finalAssignments = await verifyState.getReviewerAssignmentsState();
      assert.equal(finalAssignments.getRecentCount("alice", 10, NOW), 2);
      assert.deepEqual(
        finalAssignments.assignments["alice"].map((e: any) => e.prNumber),
        [601, 602]
      );
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("refunds a concurrent assignment via tombstone even when removeAssignment runs against a stale snapshot", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Worker 2 reads an empty snapshot before Worker 1 pushes alice's assignment for PR 700.
      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();

      // Worker 1 assigns alice to PR 700 and pushes.
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();
      assignments1.recordAssignment("alice", 700, NOW - 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 immediately refunds PR 700 on alice against the stale snapshot
      // BEFORE writing PR state (matching production call order in userCommand.ts);
      // writeReviewerAssignmentsState must fetch/rebase origin/pr-bot-state before
      // treating an empty local diff as a no-op so the tombstone removes PR 700.
      process.chdir(worker2);
      assert.equal(assignments2.removeAssignment("alice", 700), false);
      await state2.writeReviewerAssignmentsState(assignments2);
      await state2.writePrState(700, { nextAction: "" });

      const verifier = env.cloneShallow("verifier");
      process.chdir(verifier);
      const verifyState = new PersistentState();
      const finalAssignments = await verifyState.getReviewerAssignmentsState();
      assert.equal(finalAssignments.getRecentCount("alice", 10, NOW), 0);
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("refunds a concurrent assignment via tombstone when local reviewer file already has other PRs", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      const seeder = env.cloneShallow("seeder");
      process.chdir(seeder);
      const seedState = new PersistentState();
      const seedAssignments = await seedState.getReviewerAssignmentsState();
      seedAssignments.recordAssignment("alice", 600, NOW - 2000);
      await seedState.writeReviewerAssignmentsState(seedAssignments);

      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Worker 2 reads [600] before Worker 1 pushes PR 700.
      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();

      // Worker 1 assigns PR 700 to alice and pushes ([600, 700]).
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();
      assignments1.recordAssignment("alice", 700, NOW - 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 refunds PR 700 against its stale [600] snapshot and writes
      // reviewer assignments first without a prior writePrState.
      process.chdir(worker2);
      assert.equal(assignments2.removeAssignment("alice", 700), false);
      await state2.writeReviewerAssignmentsState(assignments2);

      const verifier = env.cloneShallow("verifier");
      process.chdir(verifier);
      const verifyState = new PersistentState();
      const finalAssignments = await verifyState.getReviewerAssignmentsState();
      assert.equal(finalAssignments.getRecentCount("alice", 10, NOW), 1);
      assert.deepEqual(
        finalAssignments.assignments.alice.map((e: any) => e.prNumber),
        [600]
      );
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("reloads non-dirty reviewers into memory after a push-retry rebase so subsequent sweep checks see remote assignments", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Both workers start with empty snapshots (alice: 0, bob: 0).
      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();

      // Worker 1 assigns bob to PR 801 and pushes.
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();
      assignments1.recordAssignment("bob", 801, NOW - 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 assigns alice to PR 802 and pushes; push rejects and rebases bob.json onto disk.
      process.chdir(worker2);
      assignments2.recordAssignment("alice", 802, NOW - 100);
      await state2.writeReviewerAssignmentsState(assignments2);

      // Non-dirty reviewer bob must now reflect PR 801 in worker 2's in-memory limiter.
      assert.equal(assignments2.getRecentCount("bob", 10, NOW), 1);
      assert.equal(assignments2.getRecentCount("alice", 10, NOW), 1);
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });

  it("refreshes in-memory ReviewerRateLimiter when commitStateToRepo rebases remote reviewer updates", async function () {
    const origCwd = process.cwd();
    const env = createTempStateRepos();
    const NOW = Date.parse("2026-12-15T12:00:00Z");
    try {
      const worker1 = env.cloneShallow("worker1");
      const worker2 = env.cloneShallow("worker2");

      // Worker 2 loads an empty ReviewerRateLimiter snapshot before Worker 1 pushes bob's assignment.
      process.chdir(worker2);
      const state2 = new PersistentState();
      const assignments2 = await state2.getReviewerAssignmentsState();
      assert.equal(assignments2.getRecentCount("bob", 10, NOW), 0);

      // Worker 1 assigns bob to PR 901 and pushes.
      process.chdir(worker1);
      const state1 = new PersistentState();
      const assignments1 = await state1.getReviewerAssignmentsState();
      assignments1.recordAssignment("bob", 901, NOW - 500);
      await state1.writeReviewerAssignmentsState(assignments1);

      // Worker 2 writes a PR state file; commitStateToRepo hits a push rejection and rebases bob.json onto disk.
      process.chdir(worker2);
      await state2.writePrState(902, { nextAction: "Reviewers" });

      // Calling syncReviewerAssignmentsFromDisk before the next PR in the sweep must reload bob's count.
      assert.equal(state2.syncReviewerAssignmentsFromDisk(assignments2), true);
      assert.equal(assignments2.getRecentCount("bob", 10, NOW), 1);
      // Calling again without another rebase is a no-op.
      assert.equal(state2.syncReviewerAssignmentsFromDisk(assignments2), false);
    } finally {
      process.chdir(origCwd);
      env.cleanup();
    }
  });
});

export {};
