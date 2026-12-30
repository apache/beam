#!/usr/bin/env bash
#
#    Licensed to the Apache Software Foundation (ASF) under one or more
#    contributor license agreements.  See the NOTICE file distributed with
#    this work for additional information regarding copyright ownership.
#    The ASF licenses this file to You under the Apache License, Version 2.0
#    (the "License"); you may not use this file except in compliance with
#    the License.  You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS,
#    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#    See the License for the specific language governing permissions and
#    limitations under the License.
#
# Use the upstream collector by default, or generate JSON from local wheels.
set -euo pipefail

wheels=''
spec='pip-licenses<6'
for arg in "$@"; do
  case "${arg}" in
    --license-wheels-dir=?*) wheels="${arg#*=}" ;;
    --pip-licenses-spec=?*) spec="${arg#*=}" ;;
    *) echo "Invalid argument: ${arg}" >&2; exit 2 ;;
  esac
done
if [[ -z "${wheels}" ]]; then
  python3 -m pip install "${spec}" pyyaml tenacity
  python3 /tmp/license_scripts/pull_licenses_py.py
  exit 0
fi

if [[ ! -d "${wheels}" ]]; then
  echo "Expected license wheels directory at ${wheels}" >&2
  exit 2
fi

# Exclude only the packages added by license tooling.
list_packages() {
  python3 -m pip list --format=freeze | cut -d= -f1 | sort -u
}
tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT
list_packages > "${tmp}/before"
python3 -m pip install --no-cache-dir --no-index --find-links="${wheels}" "${spec}"
list_packages > "${tmp}/after"
comm -13 "${tmp}/before" "${tmp}/after" > "${tmp}/added"
added=()
while IFS= read -r pkg || [[ -n "${pkg}" ]]; do
  if [[ -n "${pkg}" ]]; then
    added+=("${pkg}")
  fi
done < "${tmp}/added"
ignore=()
if (( ${#added[@]} )); then
  ignore=(--ignore-packages "${added[@]}")
fi
out=/opt/apache/beam/third_party_licenses
mkdir -p "${out}"
pip-licenses --from=mixed --with-license-file --no-license-path \
  ${ignore[@]+"${ignore[@]}"} --format=json --output-file="${out}/python_licenses.json"
