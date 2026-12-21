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
  REVIEWER_ASSIGNMENTS_DIR,
} = require("./constants");

function getReviewerAssignmentsFileName(reviewerLower: string): string {
  return `${reviewerLower.toLowerCase().replace(/[^a-z0-9-]/g, "_")}.json`;
}

const MAX_PUSH_ATTEMPTS = 3;
let remoteSyncVersion = 0;

function getPrFileName(prNumber) {
  return `pr-${prNumber}.json`.toLowerCase();
}

function getReviewersForLabelFileName(label) {
  return `reviewers-for-label-${label}.json`.toLowerCase();
}

export async function commitStateToRepo(
  maxPushAttempts: number = MAX_PUSH_ATTEMPTS
): Promise<boolean> {
  // Print changes for observability
  await exec.exec("git", ["status"], { ignoreReturnCode: true });
  await exec.exec("git", ["add", "-A", "state"]);
  const changes = await exec.exec(
    "git",
    ["diff", "--quiet", "--cached", "--", "state"],
    { ignoreReturnCode: true }
  );
  if (changes !== 1) {
    console.log(
      "Skipping updating state branch since there are no changes to commit"
    );
    return false;
  }

  await exec.exec("git", ["commit", "-m", "Updating config from bot"]);

  const attempts = Math.max(1, maxPushAttempts);
  for (let attempt = 1; attempt <= attempts; attempt++) {
    try {
      await exec.exec("git", ["push", "origin", "pr-bot-state"]);
      return true;
    } catch (pushErr) {
      if (attempt >= attempts) {
        throw pushErr;
      }
      console.log(
        `Push to pr-bot-state failed (attempt ${attempt}/${attempts}), rebasing and retrying: ${pushErr}`
      );
      await exec.exec("git", [
        "fetch",
        "--deepen=50",
        "origin",
        "pr-bot-state",
      ]);
      try {
        await exec.exec("git", ["rebase", "origin/pr-bot-state"]);
      } catch (rebaseErr) {
        console.log(
          `Rebase onto origin/pr-bot-state failed, falling back to merge: ${rebaseErr}`
        );
        await exec.exec("git", ["rebase", "--abort"], {
          ignoreReturnCode: true,
        });
        await exec.exec("git", [
          "pull",
          "--no-rebase",
          "-X",
          "ours",
          "origin",
          "pr-bot-state",
        ]);
      }
      remoteSyncVersion += 1;
    }
  }
  return true;
}

export class PersistentState {
  private switchedBranch = false;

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

  private readAllReviewerAssignmentsFromDisk(): { [reviewer: string]: any[] } {
    const assignments: { [reviewer: string]: any[] } = {};
    if (fs.existsSync(REVIEWER_ASSIGNMENTS_DIR)) {
      for (const file of fs.readdirSync(REVIEWER_ASSIGNMENTS_DIR)) {
        if (!file.endsWith(".json")) {
          continue;
        }
        const raw = JSON.parse(
          fs.readFileSync(path.join(REVIEWER_ASSIGNMENTS_DIR, file), {
            encoding: "utf-8",
          })
        );
        const reviewerKey = (
          raw?.reviewer || file.slice(0, -".json".length)
        ).toLowerCase();
        if (reviewerKey && Array.isArray(raw?.entries) && raw.entries.length > 0) {
          assignments[reviewerKey] = raw.entries;
        }
      }
    }
    return assignments;
  }

  // Returns the global rolling reviewer assignment log used for rate limiting.
  // Stored as one file per reviewer under state/reviewer-assignments/<reviewer>.json
  // so concurrent updates to different reviewers rebase cleanly without conflicts.
  async getReviewerAssignmentsState(): Promise<typeof ReviewerRateLimiter> {
    await this.ensureCorrectBranch();
    const limiter = new ReviewerRateLimiter({
      assignments: this.readAllReviewerAssignmentsFromDisk(),
    });
    limiter._remoteSyncVersion = remoteSyncVersion;
    return limiter;
  }

  // Refreshes an in-memory ReviewerRateLimiter from disk whenever any state
  // write (`commitStateToRepo` or `writeReviewerAssignmentsState`) rebased or
  // merged remote commits since `stateObj` was last synchronized.
  syncReviewerAssignmentsFromDisk(stateObj: any): boolean {
    if (!stateObj || stateObj._remoteSyncVersion === remoteSyncVersion) {
      return false;
    }
    const diskAssignments = this.readAllReviewerAssignmentsFromDisk();
    if (
      typeof stateObj.getDirtyReviewers === "function" &&
      typeof stateObj.mergeReviewerEntries === "function"
    ) {
      for (const reviewerKey of stateObj.getDirtyReviewers()) {
        const key = (reviewerKey || "").toLowerCase();
        if (!key) {
          continue;
        }
        const merged = stateObj.mergeReviewerEntries(
          key,
          diskAssignments[key] || []
        );
        if (merged.length === 0) {
          delete diskAssignments[key];
        } else {
          diskAssignments[key] = merged;
        }
      }
    }
    stateObj.assignments = diskAssignments;
    stateObj._remoteSyncVersion = remoteSyncVersion;
    return true;
  }

  // Persists only modified reviewers' assignment files under
  // state/reviewer-assignments/<reviewer>.json. Each attempt re-reads the
  // latest file on disk and merges pending deltas on top (writing empty arrays
  // instead of deleting files to avoid Git modify/delete conflicts), and on
  // push rejection resets our single commit, fetches/rebases origin/pr-bot-state,
  // and replays deltas so concurrent updates to the same reviewer are preserved.
  async writeReviewerAssignmentsState(
    newState: any,
    maxPushAttempts: number = MAX_PUSH_ATTEMPTS
  ) {
    await this.ensureCorrectBranch();
    const hasDeltaTracking =
      typeof newState?.getDirtyReviewers === "function" &&
      typeof newState?.mergeReviewerEntries === "function";
    const stateObj = hasDeltaTracking
      ? newState
      : new ReviewerRateLimiter(newState);
    const reviewersToWrite: string[] = hasDeltaTracking
      ? stateObj.getDirtyReviewers()
      : Object.keys(stateObj.assignments || {});

    if (reviewersToWrite.length === 0) {
      return;
    }

    const readDiskEntries = (filePath: string): any[] => {
      if (!fs.existsSync(filePath)) {
        return [];
      }
      const raw = JSON.parse(fs.readFileSync(filePath, { encoding: "utf-8" }));
      return Array.isArray(raw?.entries) ? raw.entries : [];
    };

    const syncInMemoryState = (
      mergedByReviewer: Map<string, any[]>,
      rebased: boolean
    ) => {
      if (rebased || stateObj._remoteSyncVersion !== remoteSyncVersion) {
        stateObj.assignments = this.readAllReviewerAssignmentsFromDisk();
      }
      for (const [key, entries] of mergedByReviewer.entries()) {
        if (entries.length === 0) {
          delete stateObj.assignments[key];
        } else {
          stateObj.assignments[key] = entries;
        }
      }
      stateObj._remoteSyncVersion = remoteSyncVersion;
      if (typeof stateObj.clearDirtyReviewers === "function") {
        stateObj.clearDirtyReviewers();
      }
    };

    const attempts = Math.max(1, maxPushAttempts);
    let syncedRemoteBeforeNoOp = false;
    let didRebase = false;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      if (!fs.existsSync(REVIEWER_ASSIGNMENTS_DIR)) {
        fs.mkdirSync(REVIEWER_ASSIGNMENTS_DIR, { recursive: true });
      }

      const mergedByReviewer = new Map<string, any[]>();
      for (const reviewerKey of reviewersToWrite) {
        const normalizedKey = (reviewerKey || "").toLowerCase();
        if (!normalizedKey) {
          continue;
        }
        const filePath = path.join(
          REVIEWER_ASSIGNMENTS_DIR,
          getReviewerAssignmentsFileName(normalizedKey)
        );
        const entries = hasDeltaTracking
          ? stateObj.mergeReviewerEntries(
              normalizedKey,
              readDiskEntries(filePath)
            )
          : stateObj.assignments[normalizedKey] || [];
        mergedByReviewer.set(normalizedKey, entries);
        // Avoid creating brand-new empty files for reviewers who have never
        // had a persisted file (e.g., manual-only reviewers opting out), while
        // keeping existing emptied files as `{ entries: [] }` instead of
        // unlinking to prevent Git modify/delete conflicts.
        if (entries.length === 0 && !fs.existsSync(filePath)) {
          continue;
        }
        fs.writeFileSync(
          filePath,
          JSON.stringify({ reviewer: normalizedKey, entries }, null, 2),
          { encoding: "utf-8" }
        );
      }

      await exec.exec("git", ["add", "-A", REVIEWER_ASSIGNMENTS_DIR]);
      const changes = await exec.exec(
        "git",
        ["diff", "--quiet", "--cached", "--", REVIEWER_ASSIGNMENTS_DIR],
        { ignoreReturnCode: true }
      );
      if (changes !== 1) {
        if (!syncedRemoteBeforeNoOp) {
          syncedRemoteBeforeNoOp = true;
          await exec.exec("git", [
            "fetch",
            "--deepen=50",
            "origin",
            "pr-bot-state",
          ]);
          try {
            await exec.exec("git", ["rebase", "origin/pr-bot-state"]);
          } catch (rebaseErr) {
            await exec.exec("git", ["rebase", "--abort"], {
              ignoreReturnCode: true,
            });
            throw rebaseErr;
          }
          remoteSyncVersion += 1;
          didRebase = true;
          attempt--;
          continue;
        }
        syncInMemoryState(mergedByReviewer, didRebase);
        return;
      }

      await exec.exec("git", [
        "commit",
        "-m",
        "Updating reviewer assignments from bot",
      ]);

      try {
        await exec.exec("git", ["push", "origin", "pr-bot-state"]);
        syncInMemoryState(mergedByReviewer, didRebase);
        return;
      } catch (pushErr) {
        await exec.exec("git", ["reset", "--hard", "HEAD~1"]);
        if (attempt >= attempts) {
          throw pushErr;
        }
        console.log(
          `Push of reviewer assignments to pr-bot-state failed (attempt ${attempt}/${attempts}), resetting and replaying deltas onto origin/pr-bot-state: ${pushErr}`
        );
        syncedRemoteBeforeNoOp = true;
        await exec.exec("git", [
          "fetch",
          "--deepen=50",
          "origin",
          "pr-bot-state",
        ]);
        try {
          await exec.exec("git", ["rebase", "origin/pr-bot-state"]);
        } catch (rebaseErr) {
          await exec.exec("git", ["rebase", "--abort"], {
            ignoreReturnCode: true,
          });
          throw rebaseErr;
        }
        remoteSyncVersion += 1;
        didRebase = true;
      }
    }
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
      await commitStateToRepo();
    }

    return prsToDelete.length;
  }

  private async getState(fileName, baseDirectory) {
    await this.ensureCorrectBranch();
    fileName = path.join(baseDirectory, fileName);
    if (!fs.existsSync(fileName)) {
      return null;
    }
    return JSON.parse(fs.readFileSync(fileName, { encoding: "utf-8" }));
  }

  private async writeState(fileName, baseDirectory, state) {
    await this.ensureCorrectBranch();
    fileName = path.join(baseDirectory, fileName);
    if (!fs.existsSync(baseDirectory)) {
      fs.mkdirSync(baseDirectory, { recursive: true });
    }
    fs.writeFileSync(fileName, JSON.stringify(state, null, 2), {
      encoding: "utf-8",
    });
    await commitStateToRepo();
  }

  private async ensureCorrectBranch() {
    if (this.switchedBranch) {
      return;
    }
    console.log(
      "Switching to branch pr-bot-state for reading/storing persistent state between runs"
    );
    try {
      await exec.exec(`git config user.name ${BOT_NAME}`);
      await exec.exec(`git config user.email ${BOT_NAME}@github.com`);
      await exec.exec("git config pull.rebase false");
      await exec.exec("git fetch origin pr-bot-state --depth=1");
      await exec.exec("git checkout pr-bot-state");
    } catch {
      console.log(
        "Couldnt find branch pr-bot-state in origin, trying to create it"
      );
      await exec.exec("git checkout -b pr-bot-state");
      // Ensure that if we've created or just checked out the branch that we can also push to it
      await exec.exec("git push origin pr-bot-state");
    }
    this.switchedBranch = true;
  }
}
