#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Formats Kubernetes namespace names for a GitHub Actions workflow run attempt.
# Prints TEST_NAMESPACE=<ns> and PREV_NAMESPACES=<space-separated prior attempts>
# to stdout (suitable for appending to $GITHUB_OUTPUT).

set -euo pipefail

K8S_NAMESPACE="${1:-}"
RUN_ATTEMPT="${2:-}"

BASE_NAMESPACE=$(printf '%s' "${K8S_NAMESPACE}" | tr -d '\r\n' | tr '_' '-' | tr '[:upper:]' '[:lower:]')
if [ -z "${BASE_NAMESPACE}" ]; then
  echo "Kubernetes namespace not provided" >&2
  exit 1
fi

format_attempt_namespace() {
  local base="$1"
  local attempt="$2"
  if [ "${attempt}" -le 1 ]; then
    printf '%s' "${base}"
    return
  fi

  local suffix="-${attempt}"
  if [ $(( ${#base} + ${#suffix} )) -le 63 ]; then
    printf '%s%s' "${base}" "${suffix}"
    return
  fi

  # Preserve the beam- prefix (for stale_k8s_workload_cleaner.sh) and trailing
  # run ID while staying within Kubernetes' 63-char DNS label limit.
  local max_base=$((63 - ${#suffix}))
  local prefix=""
  local body="${base}"
  if [[ "${base}" == beam-* ]] && [ "${max_base}" -ge 8 ]; then
    prefix="beam-"
    body="${base#beam-}"
  fi

  local max_body=$((max_base - ${#prefix}))
  local trimmed=""
  if [ "${max_body}" -gt 0 ]; then
    trimmed="${body: -${max_body}}"
    trimmed="${trimmed#"${trimmed%%[!-]*}"}"
  fi

  # stale_k8s_workload_cleaner.sh only cleans namespaces matching ^beam-.+(test|-it).
  # If the original base matched that regex but right-slicing dropped the 'test'/'-it'
  # token (for example, a very long workflow name where 'test' only appears near the
  # start), re-anchor with 'beam-ci-test-' so orphaned rerun namespaces stay cleanable.
  if [[ "${base}" =~ ^beam-.+(test|-it) ]] && \
     [[ ! "${prefix}${trimmed}" =~ ^beam-.+(test|-it) ]] && \
     [ "${max_base}" -ge 16 ]; then
    prefix="beam-ci-test-"
    max_body=$((max_base - ${#prefix}))
    trimmed="${body: -${max_body}}"
    trimmed="${trimmed#"${trimmed%%[!-]*}"}"
  fi

  if [ -z "${trimmed}" ]; then
    printf '%srun%s' "${prefix}" "${suffix}"
  else
    printf '%s%s%s' "${prefix}" "${trimmed}" "${suffix}"
  fi
}

ATTEMPT="${RUN_ATTEMPT:-1}"
if ! [[ "${ATTEMPT}" =~ ^[0-9]+$ ]] || [ "$((10#${ATTEMPT}))" -lt 1 ]; then
  ATTEMPT=1
else
  ATTEMPT=$((10#${ATTEMPT}))
fi

TEST_NAMESPACE=$(format_attempt_namespace "${BASE_NAMESPACE}" "${ATTEMPT}")
PREV_NAMESPACES=""
if [ "${ATTEMPT}" -gt 1 ]; then
  for ((prev = 1; prev < ATTEMPT; prev++)); do
    prev_ns=$(format_attempt_namespace "${BASE_NAMESPACE}" "${prev}")
    PREV_NAMESPACES="${PREV_NAMESPACES:+${PREV_NAMESPACES} }${prev_ns}"
  done
fi

printf 'TEST_NAMESPACE=%s\n' "${TEST_NAMESPACE}"
printf 'PREV_NAMESPACES=%s\n' "${PREV_NAMESPACES}"
