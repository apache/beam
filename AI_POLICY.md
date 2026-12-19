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

# AI-Assisted Contributions Policy

Apache Beam welcomes AI-assisted contributions when a human author takes full responsibility for the quality, correctness, and maintainability of the change. Our enforcement focuses on **output quality and human ownership**, not on detecting whether AI tools were used.

All AI-assisted contributions must comply with the [ASF Generative Tooling Guidance](https://www.apache.org/legal/generative-tooling.html) and Apache Beam's contribution requirements.

## Core Principles

1. **The author is the first reviewer.**
   Before marking a pull request ready for review, you must personally read, test, understand end-to-end, and be able to defend every line you submit (consistent with the [Apache ICLA](https://www.apache.org/licenses/icla.pdf) and clause 5 of the Apache License, Version 2.0). Call out assumptions, caveats, or areas where you want extra scrutiny.
2. **No fully autonomous external bot PRs.**
   Unmonitored, fully autonomous PRs submitted from external accounts are not accepted. Every external PR must have an engaged human author directing the work and participating in review.
   *(Project-maintained automation such as Dependabot, GitHub Actions workflows, and committer-owned maintenance automations following Beam's [Large-Scale Agentic Changes](#large-scale-agentic-changes-lsac) standards are exempt.)*
3. **Replies to review comments must be written by a human.**
   Reviewers want to collaborate with you, not drive your LLM by proxy. Do not respond to review feedback with copy-pasted or unedited LLM output. Using AI to help understand a comment or translate your thoughts into English is fine, provided the reply is in your own words and directly addresses the reviewer's questions.
   Examples of unacceptable unedited AI replies include:
   - Restating the diff instead of answering a design question.
   - Listing local commands that CI already runs without addressing the review feedback.
   - Making statements that contradict the code or conversation context.

   PRs whose review replies lack genuine human engagement will be converted to draft or closed.
4. **Concise, human-edited PR descriptions are permitted.**
   LLM assistance for drafting PR descriptions is allowed for all authors, provided the description stays concise, avoids verbose walls of text or auto-generated design docs, accurately reflects the change, and has been reviewed and edited by the human author.
5. **No mandatory commit-message AI trailers.**
   Commit-message trailers such as `Assisted-by:` or `Generated-by:` are optional (per ASF `legal-discuss@` guidance). Reserve `Co-authored-by:` for human co-authors.

## What Is an "AI Dump"?

An "AI dump" is a PR (or burst of PRs) consisting largely of AI-generated code and descriptions that the author has not thoroughly reviewed, tested, or understood—shifting the entire burden of verification and design comprehension onto reviewers.

Because maintainer review capacity is finite:
- External contributors without write access are capped at **3 concurrent open non-draft PRs** (with an allowlist for trusted repeat contributors).
- All human PRs require checking the human-review attestation checkbox in the PR template.
- Committers are explicitly encouraged to convert unready or unengaged PRs to draft, apply `awaiting triage` for high-blast-radius changes, or close clear AI dumps without hesitation (see the [Committer Guide](contributor-docs/committer-guide.md)).

## Large-Scale Agentic Changes (LSAC)

For broad, multi-PR agent-assisted initiatives (e.g., repository-wide cleanups, performance sweeps, or automated maintenance), follow the [Large-Scale Agentic Changes (LSAC) standards](https://lists.apache.org/thread.html/2jm2m05l93zrxw3nlxv5zw1rqjktkj37): prototype and prune solo first, publish a concise tracking issue or methodology doc, pilot with 3–5 PRs, rate-limit rollout, and verify every PR in draft before requesting human review.

Only committers or trusted contributors are permitted to perform a LSAC (other contributors are automatically capped to 3 concurrently open PRs).
