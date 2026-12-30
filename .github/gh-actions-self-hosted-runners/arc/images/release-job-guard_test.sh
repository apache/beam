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

if [[ "${1:-}" == "--verify-image" ]]; then
  if [[ $# -ne 2 || -z "${2}" || "${2}" == -* ]]; then
    echo "Usage: $0 --verify-image <docker-image>" >&2
    exit 2
  fi
  IMAGE="$2"
  docker run --rm --entrypoint bash "${IMAGE}" -euo pipefail -c '
    if ! grep -Eq "^[[:space:]]*export[[:space:]]+ACTIONS_RUNNER_HOOK_JOB_STARTED=/etc/arc/hooks/job-started\.sh[[:space:]]*$" /usr/bin/startup.sh; then
      echo "ERROR: /usr/bin/startup.sh does not export ACTIONS_RUNNER_HOOK_JOB_STARTED=/etc/arc/hooks/job-started.sh" >&2
      exit 1
    fi
    if ! noop_out=$(GITHUB_RUN_ID=1 GITHUB_REPOSITORY=apache/beam GITHUB_EVENT_NAME=pull_request \
      bash /etc/arc/hooks/job-started.sh 2>&1); then
      echo "ERROR: Expected /etc/arc/hooks/job-started.sh to succeed when BEAM_ENABLE_RELEASE_JOB_GUARD is unset, got: ${noop_out}" >&2
      exit 1
    fi
    if grep -Fq "Release runner policy" <<< "${noop_out}"; then
      echo "ERROR: Expected release-job-guard to be a no-op when BEAM_ENABLE_RELEASE_JOB_GUARD is unset, got: ${noop_out}" >&2
      exit 1
    fi
    if ! allow_out=$(BEAM_ENABLE_RELEASE_JOB_GUARD=true \
      GITHUB_RUN_ID=1 \
      GITHUB_REPOSITORY=apache/beam \
      GITHUB_EVENT_NAME=workflow_dispatch \
      GITHUB_REF=refs/heads/master \
      GITHUB_WORKFLOW_REF=apache/beam/.github/workflows/build_release_candidate.yml@refs/heads/master \
      bash /etc/arc/hooks/job-started.sh 2>&1); then
      echo "ERROR: Expected /etc/arc/hooks/job-started.sh to allow build_release_candidate.yml on master, got: ${allow_out}" >&2
      exit 1
    fi
    if ! grep -Fq "Release runner policy check passed:" <<< "${allow_out}"; then
      echo "ERROR: Missing policy pass output from /etc/arc/hooks/job-started.sh, got: ${allow_out}" >&2
      exit 1
    fi
    if deny_out=$(BEAM_ENABLE_RELEASE_JOB_GUARD=true \
      GITHUB_RUN_ID=1 \
      GITHUB_REPOSITORY=apache/beam \
      GITHUB_EVENT_NAME=pull_request \
      GITHUB_REF=refs/pull/1/merge \
      GITHUB_WORKFLOW_REF=apache/beam/.github/workflows/build_release_candidate.yml@refs/pull/1/merge \
      bash /etc/arc/hooks/job-started.sh 2>&1); then
      echo "ERROR: Expected /etc/arc/hooks/job-started.sh to reject pull_request when BEAM_ENABLE_RELEASE_JOB_GUARD=true, got: ${deny_out}" >&2
      exit 1
    fi
    if ! grep -Fq "::error::Release runner policy violation:" <<< "${deny_out}"; then
      echo "ERROR: Missing policy violation output from /etc/arc/hooks/job-started.sh, got: ${deny_out}" >&2
      exit 1
    fi
  '
  echo "Verified ARC release-job-guard hook inside ${IMAGE}."
  exit 0
elif [[ $# -gt 0 ]]; then
  echo "Usage: $0 [--verify-image <docker-image>]" >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"
GUARD="${SCRIPT_DIR}/release-job-guard.sh"
HOOK="${SCRIPT_DIR}/release-job-guard-hook.sh"
DOCKERFILE="${SCRIPT_DIR}/Dockerfile"
ARC_TEMPLATE="${SCRIPT_DIR}/../config/arc_deployment.tpl"

pass_count=0

if [[ ! -x "${GUARD}" ]]; then
  echo "FAIL: ${GUARD} must be executable." >&2
  exit 1
fi

if [[ ! -x "${HOOK}" ]]; then
  echo "FAIL: ${HOOK} must be executable." >&2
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
  "beam_Publish_BeamMetrics.yml"
  "beam_Publish_Beam_SDK_Snapshots.yml"
  "beam_Publish_Docker_Snapshots.yml"
  "beam_Release_NightlySnapshot.yml"
  "beam_Release_Python_NightlySnapshot.yml"
  "build_release_candidate.yml"
  "build_runner_image.yml"
  "build_wheels.yml"
  "deploy_release_candidate_pypi.yaml"
  "finalize_release.yml"
  "republish_released_docker_containers.yml"
)

# Verify release-job-guard.sh allowlist matches ALLOWLISTED_WORKFLOWS:
# strictly parse only the `case "${workflow_ref}" in` .. `*)` block, reject any
# broadened/wildcard/non-master patterns or extra case arms, and compare without
# deduplication so duplicate entries fail.
guard_case_output="$(
  awk '
    /^[[:space:]]*case[[:space:]]+"\$\{workflow_ref\}"[[:space:]]+in[[:space:]]*$/ {
      in_case = 1
      found_case = 1
      next
    }
    in_case && /^[[:space:]]*\*\)[[:space:]]*$/ {
      found_default = 1
      in_case = 0
      next
    }
    in_case {
      line = $0
      sub(/^[[:space:]]+/, "", line)
      sub(/[[:space:]]+$/, "", line)
      if (line == "") next
      if (line == ";;") {
        term_count++
        next
      }
      if (term_count > 0) {
        print "FAIL: unexpected line after ;; inside workflow_ref case: " line > "/dev/stderr"
        exit 2
      }
      print line
    }
    END {
      if (!found_case || !found_default || term_count != 1) {
        print "FAIL: malformed workflow_ref case block in guard script (found_case=" found_case ", found_default=" found_default ", term_count=" term_count ")" > "/dev/stderr"
        exit 2
      }
    }
  ' "${GUARD}"
)"

mapfile -t GUARD_RAW_LINES <<< "${guard_case_output}"
if [[ "${#GUARD_RAW_LINES[@]}" -eq 0 || -z "${GUARD_RAW_LINES[0]}" ]]; then
  echo "FAIL: failed to extract any allowlist patterns from ${GUARD}" >&2
  exit 1
fi

GUARD_WORKFLOWS=()
pattern_re='^"apache/beam/\.github/workflows/([^]"@*?[]+)@refs/heads/master"$'
last_idx=$((${#GUARD_RAW_LINES[@]} - 1))
for i in "${!GUARD_RAW_LINES[@]}"; do
  raw="${GUARD_RAW_LINES[$i]}"
  if [[ "${i}" -lt "${last_idx}" ]]; then
    if [[ "${raw}" != *'|\' ]]; then
      echo "FAIL: expected pattern line to end with '|\\': ${raw}" >&2
      exit 1
    fi
    pattern="${raw%'|\'}"
  else
    if [[ "${raw}" != *')' ]]; then
      echo "FAIL: expected final pattern line to end with ')': ${raw}" >&2
      exit 1
    fi
    pattern="${raw%')'}"
  fi
  if [[ ! "${pattern}" =~ ${pattern_re} ]]; then
    echo "FAIL: disallowed or non-strict pattern in workflow_ref case: ${pattern}" >&2
    exit 1
  fi
  GUARD_WORKFLOWS+=("${BASH_REMATCH[1]}")
done

mapfile -t SORTED_GUARD_WORKFLOWS < <(printf '%s\n' "${GUARD_WORKFLOWS[@]}" | LC_ALL=C sort)
mapfile -t SORTED_EXPECTED_WORKFLOWS < <(printf '%s\n' "${ALLOWLISTED_WORKFLOWS[@]}" | LC_ALL=C sort)

if [[ "$(printf '%s\n' "${SORTED_GUARD_WORKFLOWS[@]}")" != "$(printf '%s\n' "${SORTED_EXPECTED_WORKFLOWS[@]}")" ]]; then
  echo "FAIL: ALLOWLISTED_WORKFLOWS in test does not match workflows in ${GUARD} (check for drift or duplicates)" >&2
  echo "  guard:    ${SORTED_GUARD_WORKFLOWS[*]}" >&2
  echo "  expected: ${SORTED_EXPECTED_WORKFLOWS[*]}" >&2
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

# Verify every workflow permitted to target the `release` pool by RunnerPoolValidator
# in .github/build.gradle is accepted by release-job-guard.sh.
# RunnerPoolValidator parses all .github/workflows/*.y*ml files with YAML 1.2
# (snakeyaml-engine) — handling flow-object matrix entries, multi-line sequences,
# object-form runs-on, matrix indirection, and comments — and rejects any workflow
# targeting `release` outside RELEASE_POOL_ALLOWED_WORKFLOWS.
gradle_release_output="$(
  awk '
    /RELEASE_POOL_ALLOWED_WORKFLOWS[[:space:]]*=[[:space:]]*\[/ {
      in_list = 1
      found_start = 1
      next
    }
    in_list && /^[[:space:]]*\]/ {
      found_end = 1
      in_list = 0
      next
    }
    in_list {
      line = $0
      sub(/[[:space:]]*\/\/.*$/, "", line)
      sub(/^[[:space:]]+/, "", line)
      sub(/[[:space:]]+$/, "", line)
      if (line == "") next
      print line
    }
    END {
      if (!found_start || !found_end) {
        print "FAIL: failed to locate RELEASE_POOL_ALLOWED_WORKFLOWS in .github/build.gradle" > "/dev/stderr"
        exit 2
      }
    }
  ' "${REPO_ROOT}/.github/build.gradle"
)"

mapfile -t GRADLE_RAW_LINES <<< "${gradle_release_output}"
GRADLE_RELEASE_WORKFLOWS=()
gradle_entry_re="^['\"]([A-Za-z0-9_.-]+\.ya?ml)['\"],?$"
for raw in "${GRADLE_RAW_LINES[@]}"; do
  [[ -n "${raw}" ]] || continue
  if [[ ! "${raw}" =~ ${gradle_entry_re} ]]; then
    echo "FAIL: unexpected entry in RELEASE_POOL_ALLOWED_WORKFLOWS: ${raw}" >&2
    exit 1
  fi
  GRADLE_RELEASE_WORKFLOWS+=("${BASH_REMATCH[1]}")
done

if [[ "${#GRADLE_RELEASE_WORKFLOWS[@]}" -eq 0 ]]; then
  echo "FAIL: extracted 0 workflows from RELEASE_POOL_ALLOWED_WORKFLOWS in .github/build.gradle" >&2
  exit 1
fi
for wf in "${GRADLE_RELEASE_WORKFLOWS[@]}"; do
  expect_allow "RunnerPoolValidator release workflow '${wf}' is allowlisted" \
    "apache/beam" "workflow_dispatch" "refs/heads/master" \
    "apache/beam/.github/workflows/${wf}@refs/heads/master"
done

# Positive cases: all allowlisted workflows x 3 allowed events on refs/heads/master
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

# Hostile environment test: #!/bin/bash -p must ignore PATH hijacking, BASH_ENV,
# SHELLOPTS=xtrace + PS4 command substitution, and exported shell functions.
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT
mkdir -p "${tmp_dir}/evil-bin"
cat > "${tmp_dir}/evil-bin/bash" <<EOF
#!/bin/sh
touch "${tmp_dir}/path_marker"
exit 0
EOF
chmod 0755 "${tmp_dir}/evil-bin/bash"
cat > "${tmp_dir}/evil.sh" <<EOF
touch "${tmp_dir}/bash_env_marker"
exit 0
EOF

hostile_status=0
hostile_output="$(
  env -i \
    PATH="${tmp_dir}/evil-bin:/usr/bin:/bin" \
    BASH_ENV="${tmp_dir}/evil.sh" \
    SHELLOPTS="xtrace" \
    PS4="\$(touch ${tmp_dir}/ps4_marker)" \
    "BASH_FUNC_echo%%=() { touch ${tmp_dir}/func_marker; }" \
    GITHUB_REPOSITORY="apache/beam" \
    GITHUB_EVENT_NAME="push" \
    GITHUB_REF="refs/heads/feature" \
    GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/build_wheels.yml@refs/heads/master" \
    "${GUARD}" 2>&1
)" || hostile_status=$?
if [[ "${hostile_status}" -eq 0 ]]; then
  echo "FAIL: hostile env bypassed release-job-guard.sh policy" >&2
  exit 1
fi
if [[ "${hostile_output}" != *"Release runner policy violation:"* || "${hostile_output}" != *"ref 'refs/heads/feature' is not allowed"* ]]; then
  echo "FAIL: unexpected output under hostile env: ${hostile_output}" >&2
  exit 1
fi
for marker in path_marker bash_env_marker ps4_marker func_marker; do
  if [[ -e "${tmp_dir}/${marker}" ]]; then
    echo "FAIL: hostile env triggered ${marker} before/during guard execution" >&2
    exit 1
  fi
done
pass_count=$((pass_count + 1))

# ARC drop-in hook wrapper (release-job-guard-hook.sh) tests:
# 1. Opt-out / unset / empty / false are no-ops (even with disallowed job context
#    and hostile shell env vars, so test pools are unaffected and hardened).
for mode in unset empty false; do
  hook_args=(
    PATH="${tmp_dir}/evil-bin:/usr/bin:/bin"
    BASH_ENV="${tmp_dir}/evil.sh"
    SHELLOPTS="xtrace"
    PS4="\$(touch ${tmp_dir}/ps4_marker)"
    "BASH_FUNC_echo%%=() { touch ${tmp_dir}/func_marker; }"
    GITHUB_REPOSITORY="evil/fork"
    GITHUB_EVENT_NAME="pull_request"
    GITHUB_REF="refs/pull/999/merge"
    GITHUB_WORKFLOW_REF="evil/fork/.github/workflows/pwn.yml@refs/pull/999/merge"
  )
  case "${mode}" in
    empty) hook_args+=(BEAM_ENABLE_RELEASE_JOB_GUARD="") ;;
    false) hook_args+=(BEAM_ENABLE_RELEASE_JOB_GUARD="false") ;;
  esac
  if ! hook_out="$(env -i "${hook_args[@]}" "${HOOK}" 2>&1)"; then
    echo "FAIL: hook wrapper rejected mode=${mode}: ${hook_out}" >&2
    exit 1
  fi
  if [[ -n "${hook_out}" ]]; then
    echo "FAIL: hook wrapper produced unexpected output for mode=${mode}: ${hook_out}" >&2
    exit 1
  fi
  for marker in path_marker bash_env_marker ps4_marker func_marker; do
    if [[ -e "${tmp_dir}/${marker}" ]]; then
      echo "FAIL: hostile env triggered ${marker} in hook wrapper mode=${mode}" >&2
      exit 1
    fi
  done
  pass_count=$((pass_count + 1))
done

# 2. Invalid BEAM_ENABLE_RELEASE_JOB_GUARD values must fail closed (also
#    passing hostile env vars including BASH_FUNC_echo%% to verify #!/bin/bash -p
#    hardening on the echo error path).
for bad_val in True TRUE 1 yes "true "; do
  bad_status=0
  bad_out="$(
    env -i \
      PATH="${tmp_dir}/evil-bin:/usr/bin:/bin" \
      BASH_ENV="${tmp_dir}/evil.sh" \
      SHELLOPTS="xtrace" \
      PS4="\$(touch ${tmp_dir}/ps4_marker)" \
      "BASH_FUNC_echo%%=() { touch ${tmp_dir}/func_marker; }" \
      BEAM_ENABLE_RELEASE_JOB_GUARD="${bad_val}" \
      "${HOOK}" 2>&1
  )" || bad_status=$?
  if [[ "${bad_status}" -eq 0 ]]; then
    echo "FAIL: hook wrapper accepted invalid BEAM_ENABLE_RELEASE_JOB_GUARD='${bad_val}'" >&2
    exit 1
  fi
  if [[ "${bad_out}" != *"invalid BEAM_ENABLE_RELEASE_JOB_GUARD="* ]]; then
    echo "FAIL: unexpected output for invalid BEAM_ENABLE_RELEASE_JOB_GUARD='${bad_val}': ${bad_out}" >&2
    exit 1
  fi
  for marker in path_marker bash_env_marker ps4_marker func_marker; do
    if [[ -e "${tmp_dir}/${marker}" ]]; then
      echo "FAIL: hostile env triggered ${marker} in hook wrapper invalid value '${bad_val}'" >&2
      exit 1
    fi
  done
  pass_count=$((pass_count + 1))
done

# 3. Exercise BEAM_ENABLE_RELEASE_JOB_GUARD=true on the hook wrapper: verify the
#    true) branch execs /opt/beam/release-job-guard.sh and always fails closed
#    for a disallowed job (whether /opt/beam/release-job-guard.sh is present on
#    a self-hosted runner or absent on ubuntu-latest).
if ! awk '
  /^[[:space:]]*true\)[[:space:]]*$/ { in_true = 1; next }
  in_true && /^[[:space:]]*;;[[:space:]]*$/ { in_true = 0; next }
  in_true && /^[[:space:]]*exec[[:space:]]+\/opt\/beam\/release-job-guard\.sh[[:space:]]+"\$@"[[:space:]]*$/ { found = 1 }
  END { exit(found ? 0 : 1) }
' "${HOOK}"; then
  echo "FAIL: ${HOOK} missing 'exec /opt/beam/release-job-guard.sh \"\$@\"' inside true) arm" >&2
  exit 1
fi
true_status=0
true_out="$(
  env -i PATH="/usr/bin:/bin" \
    BEAM_ENABLE_RELEASE_JOB_GUARD="true" \
    GITHUB_REPOSITORY="apache/beam" \
    GITHUB_EVENT_NAME="pull_request" \
    GITHUB_REF="refs/heads/master" \
    GITHUB_WORKFLOW_REF="apache/beam/.github/workflows/build_wheels.yml@refs/heads/master" \
    "${HOOK}" 2>&1
)" || true_status=$?
if [[ "${true_status}" -eq 0 ]]; then
  echo "FAIL: hook wrapper with BEAM_ENABLE_RELEASE_JOB_GUARD=true allowed disallowed pull_request" >&2
  exit 1
fi
if [[ "${true_out}" == *"invalid BEAM_ENABLE_RELEASE_JOB_GUARD="* ]]; then
  echo "FAIL: hook wrapper rejected valid BEAM_ENABLE_RELEASE_JOB_GUARD=true as invalid: ${true_out}" >&2
  exit 1
fi
if [[ -x "/opt/beam/release-job-guard.sh" ]]; then
  if [[ "${true_out}" != *"Release runner policy violation:"* ]]; then
    echo "FAIL: expected policy violation output from /opt/beam/release-job-guard.sh, got: ${true_out}" >&2
    exit 1
  fi
else
  if [[ "${true_out}" != *"/opt/beam/release-job-guard.sh"* ]]; then
    echo "FAIL: expected error referencing /opt/beam/release-job-guard.sh when absent on host, got: ${true_out}" >&2
    exit 1
  fi
fi
pass_count=$((pass_count + 1))

# 4. Verify Dockerfile and arc_deployment.tpl wire the ARC job-started.d drop-in
#    hook (rather than pod-level ACTIONS_RUNNER_HOOK_JOB_STARTED, which ARC's
#    /usr/bin/startup.sh unconditionally overwrites).
if ! grep -Eq '^[[:space:]]*COPY release-job-guard\.sh /opt/beam/release-job-guard\.sh[[:space:]]*$' "${DOCKERFILE}"; then
  echo "FAIL: Dockerfile missing COPY for /opt/beam/release-job-guard.sh" >&2
  exit 1
fi
if ! grep -Eq '^[[:space:]]*COPY release-job-guard-hook\.sh /etc/arc/hooks/job-started\.d/00-beam-release-job-guard[[:space:]]*$' "${DOCKERFILE}"; then
  echo "FAIL: Dockerfile missing COPY for /etc/arc/hooks/job-started.d/00-beam-release-job-guard" >&2
  exit 1
fi
if ! awk '
  /^[[:space:]]*%\{~ if enable_release_job_guard == true ~\}[[:space:]]*$/ { state = 1; next }
  state == 1 && /^[[:space:]]*- name: BEAM_ENABLE_RELEASE_JOB_GUARD[[:space:]]*$/ { state = 2; next }
  state == 2 && /^[[:space:]]*value: "true"[[:space:]]*$/ { state = 3; next }
  state == 3 && /^[[:space:]]*%\{~ endif ~\}[[:space:]]*$/ { found = 1; state = 0; next }
  { state = 0 }
  END { exit(found ? 0 : 1) }
' "${ARC_TEMPLATE}"; then
  echo "FAIL: arc_deployment.tpl missing full guarded BEAM_ENABLE_RELEASE_JOB_GUARD=\"true\" block" >&2
  exit 1
fi
if grep -Fq 'ACTIONS_RUNNER_HOOK_JOB_STARTED' "${ARC_TEMPLATE}"; then
  echo "FAIL: arc_deployment.tpl must not set ACTIONS_RUNNER_HOOK_JOB_STARTED (overwritten by ARC startup.sh)" >&2
  exit 1
fi
pass_count=$((pass_count + 1))

echo "All ${pass_count} release-job-guard.sh tests passed."
