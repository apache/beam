#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Write to temporary files first so truncation never triggers SIGPIPE under pipefail.
{
  echo "# Recent master commits for touched files/directories"
  while IFS= read -r relpath; do
    [ -z "${relpath}" ] && continue
    if [ -e "repo/${relpath}" ]; then
      target="${relpath}"
    else
      target="$(dirname "${relpath}")"
    fi
    if [ -e "repo/${target}" ]; then
      echo ""
      echo "## ${relpath} (history of ${target})"
      git -C repo -c core.hooksPath=/dev/null log -n 10 --oneline -- "${target}" || true
    fi
  done < pr_context/changed_files.txt
} > pr_context/recent_history.tmp
head -c 40000 pr_context/recent_history.tmp > pr_context/recent_history.txt
rm -f pr_context/recent_history.tmp

{
  echo "# Non-executing formatter / static lint checks on pr_context/head_files/"
  mapfile -t py_files < <(find pr_context/head_files -type f -name '*.py' 2>/dev/null | sort)
  mapfile -t go_files < <(find pr_context/head_files -type f -name '*.go' 2>/dev/null | sort)
  mapfile -t java_files < <(find pr_context/head_files -type f -name '*.java' 2>/dev/null | sort)

  if [ "${#py_files[@]}" -gt 0 ]; then
    if command -v yapf >/dev/null 2>&1; then
      echo ""
      echo "## yapf ($(yapf --version 2>&1 || true))"
      yapf --diff --style repo/sdks/python/setup.cfg "${py_files[@]}" || true
    else
      echo ""
      echo "## yapf: not installed on runner (skipped)"
    fi
    if command -v ruff >/dev/null 2>&1; then
      echo ""
      echo "## ruff ($(ruff --version 2>&1 || true))"
      ruff check --no-fix --config repo/sdks/python/pyproject.toml "${py_files[@]}" || true
    else
      echo ""
      echo "## ruff: not installed on runner (skipped)"
    fi
  fi

  if [ "${#go_files[@]}" -gt 0 ]; then
    if command -v gofmt >/dev/null 2>&1; then
      echo ""
      echo "## gofmt -d"
      gofmt -d "${go_files[@]}" || true
    else
      echo ""
      echo "## gofmt: not installed on runner (skipped)"
    fi
  fi

  if [ "${#java_files[@]}" -gt 0 ]; then
    if command -v google-java-format >/dev/null 2>&1; then
      echo ""
      echo "## google-java-format --dry-run"
      google-java-format --dry-run --set-exit-if-changed "${java_files[@]}" || true
    else
      echo ""
      echo "## google-java-format: not installed on runner (skipped)"
      if [ -s pr_context/java_line_length.txt ]; then
        echo ""
        echo "## Java added lines > 100 columns (spotlessJavaCheck heuristic)"
        cat pr_context/java_line_length.txt
      fi
    fi
  fi
} > pr_context/static_checks.tmp
head -c 40000 pr_context/static_checks.tmp > pr_context/static_checks.txt
rm -f pr_context/static_checks.tmp
grep '^## ' pr_context/static_checks.txt || true
