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
# Exercise both invocation styles without downloading or installing packages.
set -euo pipefail
scripts="$(dirname "$0")/scripts"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# Source each installer in a subshell and capture commands instead of modifying
# the host's Python environment or container-specific paths.
run_script() (
  pip() {
    echo "pip $*"
    if [[ "$*" == *--no-index* ]]; then touch "${work}/installed"; fi
  }
  pip-licenses() { echo "pip-licenses $*"; }
  mktemp() { echo "${work}"; }
  python() { echo "python $*"; }
  python3() {
    case "$*" in
      '-m pip list --format=freeze')
        echo 'beam==1'
        if [[ -f "${work}/installed" ]]; then echo 'tool==1'; fi
        ;;
      *sys.version_info*) echo "${version:-3.12}" ;;
      *pathlib.Path*) echo "${work}" ;;
      *) echo "python3 $*" ;;
    esac
  }
  mkdir() { :; }
  rm() { :; }
  local local_script="${scripts}/$1.sh"
  shift
  # shellcheck disable=SC1090
  source "${local_script}" "$@"
)

touch "${work}/beam.tar.gz" "${work}/beam.whl"
for dist in "${work}/beam.tar.gz" "${work}/beam.whl"; do
  result="$(run_script install_beam_sdk "${dist}")"
  [[ "${result}" == "pip install --no-deps -v ${dist}[gcp]"$'\npip check\npip freeze --all' ]]
done
if run_script install_beam_sdk "${work}"/*; then exit 1; fi
result="$(run_script install_python_deps)"
[[ "${result}" == *"nltk.download"* ]]
result="$(run_script install_python_deps --nltk-stopwords-zip=/data/local.zip)"
[[ "${result}" == *"zipfile -e /data/local.zip"* && "${result}" != *"nltk.download"* ]]
result="$(run_script generate_licenses --pip-licenses-spec=pip-licenses==5.5.5)"
[[ "${result}" == *"pip install pip-licenses==5.5.5 pyyaml tenacity"* ]]
[[ "${result}" == *"pull_licenses_py.py"* ]]
result="$(run_script generate_licenses --license-wheels-dir=/wheels --pip-licenses-spec=pip-licenses==5.5.5)"
[[ "${result}" == *"--no-index --find-links=/wheels pip-licenses==5.5.5"* ]]
[[ "${result}" == *"--ignore-packages tool --format=json"* ]]
[[ "${result}" != *"pull_licenses_py.py"* ]]
result="$(run_script upgrade_ensurepip)"
[[ "${result}" == *"upgrade_bundled_pip.py"* ]]
touch "${work}/pip-1-py3-none-any.whl" "${work}/setuptools-1-py3-none-any.whl"
result="$(version=3.11 run_script upgrade_ensurepip --upgrade-ensurepip-spec=upgrade-ensurepip==0.2.1)"
[[ "${result}" == *"pip install upgrade-ensurepip==0.2.1"* ]]
[[ "${result}" == *"python3 -m ensurepip"* ]]
