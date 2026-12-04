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

const exec = require("@actions/exec");
const fs = require("fs");
const path = require("path");
const { Pr } = require("./pr");
const { ReviewersForLabel } = require("./reviewersForLabel");
const { ReviewerRateLimiter } = require("./reviewerRateLimiter");
const {
  BOT_NAME,
  PR_STATE_DIR,
  REVIEWER_ASSIGNMENTS_FILE,
} = require("./constants");

const MAX_PUSH_ATTEMPTS = 3;

export type ExecFn = (
  commandLine: string,
  args?: string[],
  options?: any
) => Promise<number>;

function getPrFileName(prNumber) {
  return `pr-${prNumber}.json`.toLowerCase();
}

function getReviewersForLabelFileName(label) {
  return `reviewers-for-label-${label}.json`.toLowerCase();
}

export async function commitStateToRepo(
  execFn: ExecFn = exec.exec,
  maxPushAttempts: number = MAX_PUSH_ATTEMPTS
) {
  // Print changes for observability
  await execFn("git", ["status"], { ignoreReturnCode: true });
  await execFn("git", ["add", "-A", "state"]);
  const changes = await execFn(
    "git",
    ["diff", "--quiet", "--cached", "origin/pr-bot-state", "state"],
    { ignoreReturnCode: true }
  );
  if (changes !== 1) {
    console.log(
      "Skipping updating state branch since there are no changes to commit"
    );
    return false;
  }

  await execFn("git", ["commit", "-m", "Updating config from bot"]);

  for (let attempt = 1; attempt <= maxPushAttempts; attempt++) {
    try {
      await execFn("git", ["push", "origin", "pr-bot-state"]);
      return true;
    } catch (pushErr) {
      if (attempt >= maxPushAttempts) {
        throw pushErr;
      }
      console.log(
        `Push to pr-bot-state failed (attempt ${attempt}/${maxPushAttempts}), rebasing and retrying: ${pushErr}`
      );
      await execFn("git", ["fetch", "origin", "pr-bot-state", "--depth=1"]);
      try {
        await execFn("git", ["rebase", "origin/pr-bot-state"]);
      } catch (rebaseErr) {
        console.log(
          `Rebase onto origin/pr-bot-state failed, falling back to merge: ${rebaseErr}`
        );
        await execFn("git", ["rebase", "--abort"], { ignoreReturnCode: true });
        await execFn("git", [
          "pull",
          "--no-rebase",
          "-X",
          "ours",
          "origin",
          "pr-bot-state",
        ]);
      }
    }
  }
  return true;
}

export class PersistentState {
  private switchedBranch = false;
  private batchMode = false;
  private dirty = false;
  private execFn: ExecFn;

  constructor(options?: { execFn?: ExecFn; skipBranchSwitch?: boolean }) {
    this.execFn = options?.execFn || exec.exec;
    if (options?.skipBranchSwitch) {
      this.switchedBranch = true;
    }
  }

  // Enables deferred committing so multiple state writes can be flushed in one commit/push.
  beginBatch() {
    this.batchMode = true;
  }

  // Commits and pushes any pending state writes accumulated in batch mode.
  async flush(): Promise<boolean> {
    if (!this.dirty) {
      return false;
    }
    const pushed = await commitStateToRepo(this.execFn);
    this.dirty = false;
    return pushed;
  }

  // Returns a Pr object representing the current saved state of the pr.
  async getPrState(prNumber: number): Promise<typeof Pr> {
    var fileName = getPrFileName(prNumber);
    return new Pr(await this.getState(fileName, PR_STATE_DIR));
  }

  // Writes a Pr object representing the current saved state of the pr to persistent storage.
  async writePrState(prNumber: number, newState: any) {
    var fileName = getPrFileName(prNumber);
    await this.writeState(fileName, PR_STATE_DIR, new Pr(newState));
  }

  // Returns a ReviewersForLabel object representing the current saved state of which reviewers have reviewed recently.
  async getReviewersForLabelState(
    label: string
  ): Promise<typeof ReviewersForLabel> {
    var fileName = getReviewersForLabelFileName(label);
    return new ReviewersForLabel(label, await this.getState(fileName, "state"));
  }

  // Writes a ReviewersForLabel object representing the current saved state of which reviewers have reviewed recently.
  async writeReviewersForLabelState(label: string, newState: any) {
    var fileName = getReviewersForLabelFileName(label);
    await this.writeState(
      fileName,
      "state",
      new ReviewersForLabel(label, newState)
    );
  }

  // Returns the global rolling reviewer assignment log used for rate limiting.
  async getReviewerAssignmentsState(): Promise<typeof ReviewerRateLimiter> {
    return new ReviewerRateLimiter(
      await this.getState(REVIEWER_ASSIGNMENTS_FILE, "state")
    );
  }

  // Writes the global rolling reviewer assignment log to persistent storage.
  async writeReviewerAssignmentsState(newState: any) {
    await this.writeState(
      REVIEWER_ASSIGNMENTS_FILE,
      "state",
      new ReviewerRateLimiter(newState)
    );
  }

  // Deletes up to maxToDelete state files for PRs that are no longer open, starting from the oldest PRs.
  async deleteStalePrStates(
    openPulls: any[],
    maxToDelete: number = 100
  ): Promise<number> {
    if (openPulls.length === 0) {
      return 0;
    }
    await this.ensureCorrectBranch();
    if (!fs.existsSync(PR_STATE_DIR)) {
      return 0;
    }
    const openPrSet = new Set(openPulls.map((p) => p.number));
    const files = fs.readdirSync(PR_STATE_DIR);
    const stalePrs: { prNumber: number; filePath: string }[] = [];

    for (const file of files) {
      const match = file.match(/^pr-(\d+)\.json$/);
      if (match) {
        const prNumber = parseInt(match[1], 10);
        if (!openPrSet.has(prNumber)) {
          stalePrs.push({
            prNumber,
            filePath: path.join(PR_STATE_DIR, file),
          });
        }
      }
    }

    // Sort by PR number ascending so the oldest PRs are deleted first
    stalePrs.sort((a, b) => a.prNumber - b.prNumber);

    const prsToDelete = stalePrs.slice(0, maxToDelete);
    for (const pr of prsToDelete) {
      fs.unlinkSync(pr.filePath);
    }

    if (prsToDelete.length > 0) {
      console.log(
        `Deleted ${prsToDelete.length} stale PR state files (oldest: PR ${
          prsToDelete[0].prNumber
        }, newest: PR ${prsToDelete[prsToDelete.length - 1].prNumber})`
      );
      this.dirty = true;
      if (!this.batchMode) {
        await this.flush();
      }
    }

    return prsToDelete.length;
  }

  protected async getState(fileName, baseDirectory) {
    await this.ensureCorrectBranch();
    fileName = path.join(baseDirectory, fileName);
    if (!fs.existsSync(fileName)) {
      return null;
    }
    return JSON.parse(fs.readFileSync(fileName, { encoding: "utf-8" }));
  }

  protected async writeState(fileName, baseDirectory, state) {
    await this.ensureCorrectBranch();
    fileName = path.join(baseDirectory, fileName);
    if (!fs.existsSync(baseDirectory)) {
      fs.mkdirSync(baseDirectory, { recursive: true });
    }
    fs.writeFileSync(fileName, JSON.stringify(state, null, 2), {
      encoding: "utf-8",
    });
    this.dirty = true;
    if (!this.batchMode) {
      await this.flush();
    }
  }

  private async ensureCorrectBranch() {
    if (this.switchedBranch) {
      return;
    }
    console.log(
      "Switching to branch pr-bot-state for reading/storing persistent state between runs"
    );
    try {
      await this.execFn("git", ["config", "user.name", BOT_NAME]);
      await this.execFn("git", ["config", "user.email", `${BOT_NAME}@github.com`]);
      await this.execFn("git", ["config", "pull.rebase", "false"]);
      await this.execFn("git", [
        "fetch",
        "origin",
        "pr-bot-state",
        "--depth=1",
      ]);
      await this.execFn("git", ["checkout", "pr-bot-state"]);
    } catch {
      console.log(
        "Couldnt find branch pr-bot-state in origin, trying to create it"
      );
      await this.execFn("git", ["checkout", "-b", "pr-bot-state"]);
      // Ensure that if we've created or just checked out the branch that we can also push to it
      await this.execFn("git", ["push", "origin", "pr-bot-state"]);
    }
    this.switchedBranch = true;
  }
}
