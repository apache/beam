#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

# Unit tests for release-job-guard.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
GUARD="${SCRIPT_DIR}/release-job-guard.sh"

pass_count=0

if [[ ! -x "${GUARD}" ]]; then
  echo "FAIL: ${GUARD} must be executable." >&2
  exit 1
fi

run_guard() {
  local repo="$1" event="$2" ref="$3" wf_ref="$4"
  env -i \
    PATH="/usr/bin:/bin" \
    GITHUB_REPOSITORY="${repo}" \
    GITHUB_EVENT_NAME="${event}" \
    GITHUB_REF="${ref}" \
    GITHUB_WORKFLOW_REF="${wf_ref}" \
    "${GUARD}" 2>&1
}

expect_allow() {
  local desc="$1"; shift
  local output
  if ! output="$(run_guard "$@")"; then
    echo "FAIL (expected allow): ${desc} — output: ${output}" >&2
    exit 1
  fi
  if [[ "${output}" != *"Release runner policy check passed:"* ]]; then
    echo "FAIL (unexpected allow output): ${desc} — output: ${output}" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
}

expect_deny() {
  local desc="$1" expected_reason="$2"; shift 2
  local output status=0
  output="$(run_guard "$@")" || status=$?
  if [[ "${status}" -eq 0 ]]; then
    echo "FAIL (expected deny): ${desc}" >&2
    exit 1
  fi
  if [[ "${output}" != *"Release runner policy violation:"* || "${output}" != *"${expected_reason}"* ]]; then
    echo "FAIL (expected deny reason '${expected_reason}'): ${desc} — output: ${output}" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
}

expect_deny_env() {
  local desc="$1" expected_reason="$2"; shift 2
  local output status=0
  output="$(env -i PATH="/usr/bin:/bin" "$@" "${GUARD}" 2>&1)" || status=$?
  if [[ "${status}" -eq 0 ]]; then
    echo "FAIL (expected deny): ${desc}" >&2
    exit 1
  fi
  if [[ "${output}" != *"Release runner policy violation:"* || "${output}" != *"${expected_reason}"* ]]; then
    echo "FAIL (expected deny reason '${expected_reason}'): ${desc} — output: ${output}" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
}

ALLOWLISTED_WORKFLOWS=(
  "beam_IODatastoresCredentialsRotation.yml"
  "beam_MetricsCredentialsRotation.yml"
  "beam_Publish_Beam_SDK_Snapshots.yml"
  "beam_Release_NightlySnapshot.yml"
  "beam_Release_Python_NightlySnapshot.yml"
  "build_release_candidate.yml"
  "build_runner_image.yml"
  "build_wheels.yml"
  "deploy_release_candidate_pypi.yaml"
  "finalize_release.yml"
  "republish_released_docker_containers.yml"
)

# Verify release-job-guard.sh allowlist matches ALLOWLISTED_WORKFLOWS (no drift)
mapfile -t GUARD_WORKFLOWS < <(
  grep -oE '"apache/beam/\.github/workflows/[^"@]+@refs/heads/master"' "${GUARD}" \
    | sed -E 's|^"apache/beam/\.github/workflows/([^"@]+)@refs/heads/master"$|\1|' \
    | sort -u
)
mapfile -t EXPECTED_WORKFLOWS < <(printf '%s\n' "${ALLOWLISTED_WORKFLOWS[@]}" | sort -u)

if [[ "${#GUARD_WORKFLOWS[@]}" -eq 0 ]]; then
  echo "FAIL: failed to extract any allowlisted workflows from ${GUARD}" >&2
  exit 1
fi
if [[ "$(printf '%s\n' "${GUARD_WORKFLOWS[@]}")" != "$(printf '%s\n' "${EXPECTED_WORKFLOWS[@]}")" ]]; then
  echo "FAIL: ALLOWLISTED_WORKFLOWS in test does not match workflows in ${GUARD}" >&2
  echo "  guard:    ${GUARD_WORKFLOWS[*]}" >&2
  echo "  expected: ${EXPECTED_WORKFLOWS[*]}" >&2
  exit 1
fi
pass_count=$((pass_count + 1))

# Verify every workflow encoded in release-job-guard.sh exists under .github/workflows/
for wf in "${GUARD_WORKFLOWS[@]}"; do
  if [[ ! -f "${REPO_ROOT}/.github/workflows/${wf}" ]]; then
    echo "FAIL: allowlisted workflow '${wf}' does not exist under .github/workflows/" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
done

# Verify every workflow in .github/workflows/ targeting the `release` pool is accepted by the guard
for wf_path in "${REPO_ROOT}/.github/workflows/"*.yml "${REPO_ROOT}/.github/workflows/"*.yaml; do
  [[ -f "${wf_path}" ]] || continue
  if grep -Eq "^[[:space:]]*-?[[:space:]]*(runs-on|runner):.*([[:space:],'\"]release([]'\",[:space:]]|$))" "${wf_path}"; then
    wf="$(basename "${wf_path}")"
    expect_allow "repo workflow '${wf}' targeting release pool is allowlisted" \
      "apache/beam" "workflow_dispatch" "refs/heads/master" \
      "apache/beam/.github/workflows/${wf}@refs/heads/master"
  fi
done

# Positive cases: all 11 allowlisted workflows x 3 allowed events on refs/heads/master
for wf in "${ALLOWLISTED_WORKFLOWS[@]}"; do
  for ev in workflow_dispatch push schedule; do
    expect_allow "${wf} on ${ev} @ master" \
      "apache/beam" "${ev}" "refs/heads/master" \
      "apache/beam/.github/workflows/${wf}@refs/heads/master"
  done
done

# Negative cases: disallowed events
for ev in pull_request pull_request_target workflow_run issue_comment ""; do
  expect_deny "disallowed event '${ev}'" "event '${ev}' is not allowed" \
    "apache/beam" "${ev}" "refs/heads/master" \
    "apache/beam/.github/workflows/build_wheels.yml@refs/heads/master"
done
expect_deny "pull_request on build_runner_image.yml" "event 'pull_request' is not allowed" \
  "apache/beam" "pull_request" "refs/heads/master" \
  "apache/beam/.github/workflows/build_runner_image.yml@refs/heads/master"

# Negative cases: disallowed refs
for ref in refs/heads/release-2.79 refs/tags/v2.79.0-RC1 refs/pull/12345/merge refs/heads/feature ""; do
  expect_deny "disallowed ref '${ref}'" "ref '${ref}' is not allowed" \
    "apache/beam" "push" "${ref}" \
    "apache/beam/.github/workflows/build_wheels.yml@refs/heads/master"
done

# Negative cases: disallowed repository
for repo in damccorm/beam apache/beam-site ""; do
  expect_deny "disallowed repo '${repo}'" "repository '${repo}' is not allowed" \
    "${repo}" "workflow_dispatch" "refs/heads/master" \
    "apache/beam/.github/workflows/finalize_release.yml@refs/heads/master"
done

# Negative cases: unlisted workflow or non-master workflow ref
for wf_ref in \
  "apache/beam/.github/workflows/beam_PostCommit_Java.yml@refs/heads/master" \
  "apache/beam/.github/workflows/beam_Infrastructure_UsersPermissions.yml@refs/heads/master" \
  "apache/beam/.github/workflows/build_wheels.yml@refs/tags/v2.79.0-RC1" \
  "apache/beam/.github/workflows/finalize_release.yml@refs/heads/feature" \
  "damccorm/beam/.github/workflows/finalize_release.yml@refs/heads/master" \
  ""; do
  expect_deny "disallowed workflow_ref '${wf_ref}'" "workflow ref '${wf_ref}' is not on the release runner allowlist" \
    "apache/beam" "workflow_dispatch" "refs/heads/master" "${wf_ref}"
done

# Negative cases: truly unset environment variables (exercises ${VAR:-} under set -u)
expect_deny_env "unset GITHUB_REPOSITORY" "repository '' is not allowed" \
  GITHUB_EVENT_NAME="workflow_dispatch" \
  GITHUB_REF="refs/heads/master" \
  GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/finalize_release.yml@refs/heads/master"
expect_deny_env "unset GITHUB_EVENT_NAME" "event '' is not allowed" \
  GITHUB_REPOSITORY="apache/beam" \
  GITHUB_REF="refs/heads/master" \
  GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/finalize_release.yml@refs/heads/master"
expect_deny_env "unset GITHUB_REF" "ref '' is not allowed" \
  GITHUB_REPOSITORY="apache/beam" \
  GITHUB_EVENT_NAME="workflow_dispatch" \
  GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/finalize_release.yml@refs/heads/master"
expect_deny_env "unset GITHUB_WORKFLOW_REF" "workflow ref '' is not on the release runner allowlist" \
  GITHUB_REPOSITORY="apache/beam" \
  GITHUB_EVENT_NAME="workflow_dispatch" \
  GITHUB_REF="refs/heads/master"

echo "All ${pass_count} release-job-guard.sh tests passed."
