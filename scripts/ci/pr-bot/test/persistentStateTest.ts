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

      // Worker 1 pushes pr-101.json first.
      process.chdir(worker1);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-101.json"),
        JSON.stringify({ nextAction: "Reviewers" }, null, 2)
      );
      assert.equal(await commitStateToRepo(3), true);

      // Worker 2 writes disjoint pr-102.json from the stale base and must rebase + retry.
      process.chdir(worker2);
      fs.writeFileSync(
        path.join(worker2, "state", "pr-state", "pr-102.json"),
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

      // Worker 1 updates pr-1.json and adds pr-201.json.
      process.chdir(worker1);
      fs.writeFileSync(
        path.join(worker1, "state", "pr-state", "pr-1.json"),
        JSON.stringify({ nextAction: "Reviewers", committerAssigned: true }, null, 2)
      );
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
});

export {};
