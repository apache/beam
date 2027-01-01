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

# Unit tests for .github/actions/setup-k8s-access/format_namespace.sh.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FORMATTER="${SCRIPT_DIR}/format_namespace.sh"

# Must match the regex used in .test-infra/tools/stale_k8s_workload_cleaner.sh.
CLEANER_RE='^beam-.+(test|-it)'
DNS_LABEL_RE='^[a-z0-9]([a-z0-9-]*[a-z0-9])?$'

pass_count=0

if [[ ! -x "${FORMATTER}" ]]; then
  echo "FAIL: ${FORMATTER} must be executable." >&2
  exit 1
fi

assert_eq() {
  local desc="$1" expected="$2" actual="$3"
  if [[ "${actual}" != "${expected}" ]]; then
    echo "FAIL: ${desc}" >&2
    echo "  expected: '${expected}'" >&2
    echo "  actual:   '${actual}'" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
}

assert_valid_dns_label() {
  local desc="$1" value="$2"
  if [[ "${#value}" -gt 63 ]]; then
    echo "FAIL (${desc}): namespace exceeds 63 chars (${#value}): '${value}'" >&2
    exit 1
  fi
  if [[ ! "${value}" =~ ${DNS_LABEL_RE} ]]; then
    echo "FAIL (${desc}): namespace is not a valid RFC 1123 DNS label: '${value}'" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
}

assert_matches_cleaner() {
  local desc="$1" value="$2"
  if [[ ! "${value}" =~ ${CLEANER_RE} ]]; then
    echo "FAIL (${desc}): namespace does not match stale cleaner regex '${CLEANER_RE}': '${value}'" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
}

run_formatter() {
  local input_ns="$1" attempt="${2:-}"
  local out
  if [[ $# -ge 2 ]]; then
    out="$("${FORMATTER}" "${input_ns}" "${attempt}")"
  else
    out="$("${FORMATTER}" "${input_ns}")"
  fi
  ACTUAL_TEST_NS=""
  ACTUAL_PREV_NS=""
  while IFS='=' read -r k v; do
    case "${k}" in
      TEST_NAMESPACE) ACTUAL_TEST_NS="${v}" ;;
      PREV_NAMESPACES) ACTUAL_PREV_NS="${v}" ;;
      *)
        echo "FAIL: unexpected output line '${k}=${v}'" >&2
        exit 1
        ;;
    esac
  done <<< "${out}"
}

# 1. Empty / whitespace-only (CR/LF) namespace fails non-zero
for bad_ns in "" $'\r\n'; do
  status=0
  "${FORMATTER}" "${bad_ns}" "1" >/dev/null 2>&1 || status=$?
  if [[ "${status}" -eq 0 ]]; then
    echo "FAIL: expected non-zero exit for empty namespace" >&2
    exit 1
  fi
  pass_count=$((pass_count + 1))
done

# 2. Attempt 1 keeps exact normalized base namespace (backward compatible)
run_formatter "beam_PerformanceTests_JDBC-52851007900" "1"
assert_eq "attempt 1 TEST_NAMESPACE" "beam-performancetests-jdbc-52851007900" "${ACTUAL_TEST_NS}"
assert_eq "attempt 1 PREV_NAMESPACES" "" "${ACTUAL_PREV_NS}"
assert_valid_dns_label "attempt 1" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "attempt 1" "${ACTUAL_TEST_NS}"

# 3. Unset, empty, 0, negative, and non-numeric RUN_ATTEMPT fall back to attempt 1
run_formatter "beam_PerformanceTests_JDBC-52851007900"
assert_eq "unset RUN_ATTEMPT" "beam-performancetests-jdbc-52851007900" "${ACTUAL_TEST_NS}"
assert_eq "unset RUN_ATTEMPT prev" "" "${ACTUAL_PREV_NS}"

for invalid_attempt in "" "0" "-2" "abc" "2a"; do
  run_formatter "beam_PerformanceTests_JDBC-52851007900" "${invalid_attempt}"
  assert_eq "invalid attempt '${invalid_attempt}'" "beam-performancetests-jdbc-52851007900" "${ACTUAL_TEST_NS}"
  assert_eq "invalid attempt '${invalid_attempt}' prev" "" "${ACTUAL_PREV_NS}"
done

# 4. Attempt 2 and attempt 3 append suffix and enumerate prior attempts
run_formatter "beam_PerformanceTests_JDBC-52851007900" "2"
assert_eq "attempt 2 TEST_NAMESPACE" "beam-performancetests-jdbc-52851007900-2" "${ACTUAL_TEST_NS}"
assert_eq "attempt 2 PREV_NAMESPACES" "beam-performancetests-jdbc-52851007900" "${ACTUAL_PREV_NS}"
assert_valid_dns_label "attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "attempt 2" "${ACTUAL_TEST_NS}"

run_formatter "beam_PerformanceTests_JDBC-52851007900" "3"
assert_eq "attempt 3 TEST_NAMESPACE" "beam-performancetests-jdbc-52851007900-3" "${ACTUAL_TEST_NS}"
assert_eq "attempt 3 PREV_NAMESPACES" "beam-performancetests-jdbc-52851007900 beam-performancetests-jdbc-52851007900-2" "${ACTUAL_PREV_NS}"
assert_valid_dns_label "attempt 3" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "attempt 3" "${ACTUAL_TEST_NS}"

# 5. Leading-zero numeric attempt (guards against bash octal parsing for 08/09)
run_formatter "beam_PerformanceTests_JDBC-52851007900" "08"
assert_eq "leading-zero attempt 08" "beam-performancetests-jdbc-52851007900-8" "${ACTUAL_TEST_NS}"
assert_valid_dns_label "leading-zero attempt 08" "${ACTUAL_TEST_NS}"

# 6. Longest existing workflow (58 chars) stays intact on attempts 1, 2, and 10
LONG_EXISTING="beam_PerformanceTests_Compressed_TextIOIT_HDFS-12345678901"
run_formatter "${LONG_EXISTING}" "1"
assert_eq "58-char workflow attempt 1" "beam-performancetests-compressed-textioit-hdfs-12345678901" "${ACTUAL_TEST_NS}"
assert_eq "58-char workflow attempt 1 prev" "" "${ACTUAL_PREV_NS}"
assert_valid_dns_label "58-char workflow attempt 1" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "58-char workflow attempt 1" "${ACTUAL_TEST_NS}"

run_formatter "${LONG_EXISTING}" "2"
assert_eq "58-char workflow attempt 2" "beam-performancetests-compressed-textioit-hdfs-12345678901-2" "${ACTUAL_TEST_NS}"
assert_eq "58-char workflow attempt 2 prev" "beam-performancetests-compressed-textioit-hdfs-12345678901" "${ACTUAL_PREV_NS}"
assert_valid_dns_label "58-char workflow attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "58-char workflow attempt 2" "${ACTUAL_TEST_NS}"

run_formatter "${LONG_EXISTING}" "10"
assert_eq "58-char workflow attempt 10" "beam-performancetests-compressed-textioit-hdfs-12345678901-10" "${ACTUAL_TEST_NS}"
assert_valid_dns_label "58-char workflow attempt 10" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "58-char workflow attempt 10" "${ACTUAL_TEST_NS}"

# 7. Exact 61-char base fits with '-2' (63 chars) without truncation
EXACT_61="beam-performancetests-compressed-textioit-hdfs-12345678901234"
assert_eq "fixture EXACT_61 len" "61" "${#EXACT_61}"
run_formatter "${EXACT_61}" "2"
assert_eq "exact 61-char attempt 2" "${EXACT_61}-2" "${ACTUAL_TEST_NS}"
assert_valid_dns_label "exact 61-char attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "exact 61-char attempt 2" "${ACTUAL_TEST_NS}"

# 8. Exact 63-char beam-* base on attempts 2 and 3 preserves 'beam-' prefix, cleaner regex,
#    run ID, and truncated prior-attempt namespaces in PREV_NAMESPACES
EXACT_63="beam-performancetests-compressed-textioit-hdfs-1234567890123456"
assert_eq "fixture EXACT_63 len" "63" "${#EXACT_63}"
run_formatter "${EXACT_63}" "2"
assert_valid_dns_label "exact 63-char attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "exact 63-char attempt 2" "${ACTUAL_TEST_NS}"
assert_eq "exact 63-char preserves prefix+suffix" "beam-rformancetests-compressed-textioit-hdfs-1234567890123456-2" "${ACTUAL_TEST_NS}"
assert_eq "exact 63-char attempt 2 PREV_NAMESPACES" "${EXACT_63}" "${ACTUAL_PREV_NS}"

run_formatter "${EXACT_63}" "3"
assert_valid_dns_label "exact 63-char attempt 3" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "exact 63-char attempt 3" "${ACTUAL_TEST_NS}"
assert_eq "exact 63-char attempt 3 TEST_NAMESPACE" "beam-rformancetests-compressed-textioit-hdfs-1234567890123456-3" "${ACTUAL_TEST_NS}"
assert_eq "exact 63-char attempt 3 PREV_NAMESPACES" "${EXACT_63} beam-rformancetests-compressed-textioit-hdfs-1234567890123456-2" "${ACTUAL_PREV_NS}"

# 9. Very long beam-* base (> 75 chars) where right-slicing drops 'performancetests'
#    re-anchors with 'beam-ci-test-' so stale_k8s_workload_cleaner.sh still matches
VERY_LONG="beam_PerformanceTests_Extremely_Long_Workflow_Suite_Name_XYZ-9876543210123456"
run_formatter "${VERY_LONG}" "2"
assert_valid_dns_label "very long attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "very long attempt 2" "${ACTUAL_TEST_NS}"
if [[ "${ACTUAL_TEST_NS}" != *-9876543210123456-2 ]]; then
  echo "FAIL: very long attempt 2 dropped trailing run ID: '${ACTUAL_TEST_NS}'" >&2
  exit 1
fi
pass_count=$((pass_count + 1))

# 10. Truncation boundary landing on hyphens strips leading hyphens cleanly
HYPHEN_BOUNDARY="beam-performancetests---------------it-test-abcdefghij-klmnopqrst-12345678901234567890"
run_formatter "${HYPHEN_BOUNDARY}" "2"
assert_valid_dns_label "hyphen boundary attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "hyphen boundary attempt 2" "${ACTUAL_TEST_NS}"
assert_eq "hyphen boundary strips leading hyphens" "beam-it-test-abcdefghij-klmnopqrst-12345678901234567890-2" "${ACTUAL_TEST_NS}"

# 10b. Boundary where stripped body starts immediately with 'test-' (does NOT match
#      ^beam-.+(test|-it) after 'beam-' alone) re-anchors with 'beam-ci-test-'
BEAM_TEST_BOUNDARY="beam-performancetests---------------test-abcdefghij-klmnopqrst-12345678901234567890"
run_formatter "${BEAM_TEST_BOUNDARY}" "2"
assert_valid_dns_label "beam-test boundary attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "beam-test boundary attempt 2" "${ACTUAL_TEST_NS}"

# 11. All-hyphen tail after beam-* falls back to valid DNS label matching cleaner regex
ALL_HYPHEN_TAIL="beam-performancetests-------------------------------------------------------------"
run_formatter "${ALL_HYPHEN_TAIL}" "2"
assert_valid_dns_label "all-hyphen tail attempt 2" "${ACTUAL_TEST_NS}"
assert_matches_cleaner "all-hyphen tail attempt 2" "${ACTUAL_TEST_NS}"
assert_eq "all-hyphen tail fallback" "beam-ci-test-run-2" "${ACTUAL_TEST_NS}"

# 12. Non-beam >63-char namespace strips leading hyphens and stays valid DNS label
NON_BEAM_LONG="custom-prefix----------------------------------------------------------12345"
run_formatter "${NON_BEAM_LONG}" "2"
assert_valid_dns_label "non-beam long attempt 2" "${ACTUAL_TEST_NS}"
assert_eq "non-beam long strips leading hyphens" "12345-2" "${ACTUAL_TEST_NS}"

# 13. Non-beam all-hyphen >63-char namespace falls back to 'run-<attempt>'
NON_BEAM_HYPHENS="custom--------------------------------------------------------------------"
run_formatter "${NON_BEAM_HYPHENS}" "2"
assert_valid_dns_label "non-beam all-hyphen attempt 2" "${ACTUAL_TEST_NS}"
assert_eq "non-beam all-hyphen fallback" "run-2" "${ACTUAL_TEST_NS}"

echo "All ${pass_count} setup-k8s-access format_namespace.sh tests passed."
