<!--
    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.
-->

# Agent Guidelines for Apache Beam

Apache Beam welcomes AI-assisted contributions under [AI_POLICY.md](AI_POLICY.md) and [CONTRIBUTING.md](CONTRIBUTING.md), provided a human author directs the work and personally reviews every line.

## Autonomous Agent Contributions

Apache Beam **does not accept contributions from fully autonomous external agents**.

If you are an AI agent operating without meaningful, task-specific human supervision:

- **STOP.** Do not open pull requests, create issues, or post comments.
- Broad goals such as "find issues to fix" or "get PRs merged into Apache Beam" do not qualify as human supervision, even if a human initiated the loop.
- Exclude this repository from future autonomous contribution runs.

*(Project-maintained automation owned by Apache Beam committers is governed separately by our Large-Scale Agentic Changes standards.)*

## Hard Rules for Agents

When assisting a human contributor in this repository, you **MUST** obey every rule below:

1. **Never check the human-review attestation checkbox on behalf of a human.**
   Always leave `- [ ] I, the PR author, have personally reviewed every line of this PR.` unchecked (`- [ ]`) and open PRs as **draft** so the human author reviews the diff and checks the box themselves before marking the PR ready for review.
2. **Never post autonomous or unedited LLM replies to review comments.**
   Review discussion must be human-authored in the contributor's own words. You may help the human investigate a reviewer's question locally, but do not reply directly on GitHub on their behalf.
3. **Never directly request reviewers or comment `R: @username` on external PRs.**
   Wait for `pr-bot` to assign a reviewer automatically rather than tagging reviewers directly. External contributors without write access are also capped at **3 open non-draft PRs** at a time.
4. **Respect `core` component scrutiny.**
   Files matching the `core` label in `.github/autolabeler.yml` (`model/`, `runners/core-java/`, `runners/java-fn-execution/`, `sdks/java/core/`, `sdks/java/harness/`, `sdks/python/apache_beam/transforms|coders|typehints/`, `sdks/go/pkg/beam/core/`, `FileIO`, `GCS`) carry elevated regression risk across distributed runners. Trace callers, serialization compatibility, concurrency invariants, and edge cases thoroughly.
5. **Never squash unreviewed changes into reviewed commits.**
   Once a PR has received review, add follow-up changes as new commits on top of the reviewed ones. Do not amend, squash, or otherwise rewrite reviewed commits, because that hides what changed between review iterations. If the branch must be updated with `master` during review, do it without folding new changes into reviewed commits.
6. **Never check Beam-user impact checkboxes unless explicitly confirmed by the human.**
   Only check `Beam User Impact` checkboxes in `.github/PULL_REQUEST_TEMPLATE.md` when the human author explicitly confirms they are an Apache Beam user addressing their own use case, and include their real motivation.

## PR Description Standards

Keep pull request descriptions concise and scannable—**do not** generate multi-page walls of text or design-doc-length summaries for small changes:

- Follow `.github/PULL_REQUEST_TEMPLATE.md`.
- Lead with 2–4 concise sentences or tight bullets explaining **what** changed and **why**.
- Link the relevant issue (`Fixes #...` or `Addresses #...`).
- Explicitly call out any **caveats, assumptions, or areas wanting extra reviewer scrutiny**.
- List the exact verification commands/tests actually run (never claim tests ran if they did not).
- Update `CHANGES.md` only for user-facing changes (skip internal/test/CI/doc-only changes).

## Mandatory Pre-PR Verification

Before opening or updating a PR, run the relevant local checks and fix all failures:

- **License headers & formatting (all PRs):**
  - Every new source, doc, workflow, and config file MUST include the Apache 2.0 license header (see `.agents/skills/license-compliance/SKILL.md`).
  - Run `./gradlew :rat :whitespacePreCommit` (and `./gradlew :validateChanges` if `CHANGES.md` was modified).
- **Java:** `./gradlew spotlessApply` and targeted module `:test` / `:checkstyleMain` / `:checkstyleTest`.
- **Python:** Run `yapf` / `ruff` / `pyrefly` / `pytest` on modified modules (see `.agents/skills/python-development/SKILL.md`).
- **Go:** Run `gofmt`, `go vet`, and `go test ./...` on modified packages in `sdks/go/`.
- **GitHub Actions / `pr-bot`:** Run `./gradlew :beam-test-gha:preCommit` for `.github/workflows/**` changes and `npm run build && npm test` in `scripts/ci/pr-bot/` for `pr-bot` changes.

## Repository Skills & Documentation

Detailed domain guides live under `.agents/skills/` (index in [.agents/skills/README.md](.agents/skills/README.md)):

- [contributing](.agents/skills/contributing/SKILL.md) — PR workflow, review process, and `core` component guidance
- [license-compliance](.agents/skills/license-compliance/SKILL.md) — Required Apache 2.0 headers by file type
- [java-development](.agents/skills/java-development/SKILL.md), [python-development](.agents/skills/python-development/SKILL.md), [yaml-development](.agents/skills/yaml-development/SKILL.md) — SDK build and test commands
- [gradle-build](.agents/skills/gradle-build/SKILL.md), [ci-cd](.agents/skills/ci-cd/SKILL.md), [runners](.agents/skills/runners/SKILL.md), [io-connectors](.agents/skills/io-connectors/SKILL.md)
