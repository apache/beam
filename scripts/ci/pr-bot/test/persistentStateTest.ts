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
const fs = require("fs");
const os = require("os");
const path = require("path");
const {
  PersistentState,
  commitStateToRepo,
} = require("../shared/persistentState");

describe("PersistentState", function () {
  it("writes PR state JSON and commits/pushes immediately", async function () {
    const origCwd = process.cwd();
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pr-bot-state-test-"));
    try {
      process.chdir(tmpDir);
      const calls: string[] = [];
      const execFn = async (cmd: string, args: string[] = []) => {
        calls.push(`${cmd} ${args.join(" ")}`);
        if (args[0] === "diff") {
          return 1; // staged changes present
        }
        return 0;
      };

      const state = new PersistentState({ execFn, skipBranchSwitch: true });
      await state.writePrState(101, { nextAction: "Reviewers" });

      assert.equal(fs.existsSync("state/pr-state/pr-101.json"), true);
      assert.equal(
        calls.filter((c) => c.startsWith("git push")).length,
        1,
        "Expected writePrState to push immediately"
      );
    } finally {
      process.chdir(origCwd);
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("rebases and retries when git push fails due to concurrent update", async function () {
    const calls: string[] = [];
    let pushAttempts = 0;
    const execFn = async (cmd: string, args: string[] = []) => {
      calls.push(`${cmd} ${args.join(" ")}`);
      if (args[0] === "diff") {
        return 1;
      }
      if (args[0] === "push") {
        pushAttempts += 1;
        if (pushAttempts === 1) {
          throw new Error("non-fast-forward");
        }
      }
      return 0;
    };

    const pushed = await commitStateToRepo(execFn, 3);
    assert.equal(pushed, true);
    assert.equal(pushAttempts, 2);
    assert.ok(
      calls.some((c) => c === "git rebase origin/pr-bot-state"),
      "Expected git rebase origin/pr-bot-state before retry"
    );
  });

  it("falls back to merge with -X ours when rebase conflicts and retries push", async function () {
    const calls: string[] = [];
    let pushAttempts = 0;
    const execFn = async (cmd: string, args: string[] = []) => {
      calls.push(`${cmd} ${args.join(" ")}`);
      if (args[0] === "diff") {
        return 1;
      }
      if (args[0] === "push") {
        pushAttempts += 1;
        if (pushAttempts === 1) {
          throw new Error("non-fast-forward");
        }
      }
      if (args[0] === "rebase" && args[1] === "origin/pr-bot-state") {
        throw new Error("merge conflict");
      }
      return 0;
    };

    const pushed = await commitStateToRepo(execFn, 3);
    assert.equal(pushed, true);
    assert.equal(pushAttempts, 2);
    assert.ok(calls.includes("git rebase --abort"));
    assert.ok(
      calls.includes("git pull --no-rebase -X ours origin pr-bot-state")
    );
  });

  it("rethrows after exhausting maxPushAttempts", async function () {
    let pushAttempts = 0;
    const execFn = async (_cmd: string, args: string[] = []) => {
      if (args[0] === "diff") {
        return 1;
      }
      if (args[0] === "push") {
        pushAttempts += 1;
        throw new Error("non-fast-forward");
      }
      return 0;
    };

    await assert.rejects(
      () => commitStateToRepo(execFn, 2),
      /non-fast-forward/
    );
    assert.equal(pushAttempts, 2);
  });
});

export {};
