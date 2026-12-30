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
unset PIP_NO_CACHE_DIR version bundled_dir mock_pip_check_fail mock_add_pkg CLOUDSDK_CORE_DISABLE_PROMPTS
scripts="$(dirname "$0")/scripts"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# Source each installer in a subshell and capture commands instead of modifying
# the host's Python environment or container-specific paths.
run_script() (
  pip-licenses() { echo "pip-licenses $*"; }
  mktemp() { echo "${work}"; }
  python3() {
    case "$*" in
      '-m pip list --format=freeze')
        echo 'beam==1'
        if [[ -f "${work}/installed" ]]; then
          echo 'prettytable==3.19.0'
          echo 'wcwidth==0.9.6'
        fi
        ;;
      '-m pip check')
        echo "python3 $*"
        if [[ "${mock_pip_check_fail:-false}" == "true" ]]; then
          return 1
        fi
        ;;
      '-m pip install --prefer-binary '*)
        echo "python3 $* PIP_NO_CACHE_DIR=${PIP_NO_CACHE_DIR-<unset>}"
        ;;
      '-m pip install '*--no-index*)
        echo "python3 $*"
        if [[ "${mock_add_pkg:-true}" == "true" ]]; then
          touch "${work}/installed"
        fi
        ;;
      *sys.version_info*) echo "${version:-3.12}" ;;
      *pathlib.Path*) echo "${bundled_dir:-${work}}" ;;
      '-m ensurepip') echo "python3 $* PIP_NO_CACHE_DIR=${PIP_NO_CACHE_DIR-<unset>}" ;;
      *) echo "python3 $*" ;;
    esac
  }
  curl() { echo "curl $*"; }
  tar() {
    if [[ "$*" == *"-xf -"* ]]; then
      cat
    fi
    echo "tar $*"
  }
  cd() { echo "cd $*"; }
  /usr/local/gcloud/google-cloud-sdk/install.sh() {
    echo "install.sh CLOUDSDK_CORE_DISABLE_PROMPTS=${CLOUDSDK_CORE_DISABLE_PROMPTS-<unset>}"
  }
  mkdir() { :; }
  rm() {
    # Allow real deletion only inside ${work} (e.g., wheel pruning verification).
    if [[ $# -eq 1 && "$1" == "${work}/"* ]]; then
      command rm "$1"
    fi
  }
  local local_script="${scripts}/$1.sh"
  shift
  # shellcheck disable=SC1090
  source "${local_script}" "$@"
)

# install_beam_sdk.sh
touch "${work}/beam.tar.gz" "${work}/beam.whl"
for dist in "${work}/beam.tar.gz" "${work}/beam.whl"; do
  result="$(run_script install_beam_sdk "${dist}")"
  [[ "${result}" == "python3 -m pip install --no-cache-dir --no-deps -v ${dist}[gcp]"$'\npython3 -m pip check\npython3 -m pip freeze --all' ]]
done
if run_script install_beam_sdk 2>/dev/null; then exit 1; fi
if run_script install_beam_sdk "${work}"/beam.* 2>/dev/null; then exit 1; fi
if run_script install_beam_sdk "${work}/does-not-exist.whl" 2>/dev/null; then exit 1; fi

# Failing pip check must exit 1 and skip pip freeze --all.
set +e
fail_out="$(mock_pip_check_fail=true run_script install_beam_sdk "${work}/beam.whl" 2>&1)"
fail_rc=$?
set -e
[[ "${fail_rc}" -eq 1 ]]
[[ "${fail_out}" == *"Container does not include required Beam dependencies"* ]]
[[ "${fail_out}" != *"pip freeze --all"* ]]

# install_python_deps.sh (default PIP_NO_CACHE_DIR=1 and falsy override unsets it for pip)
result="$(run_script install_python_deps)"
[[ "${result}" == *"python3 -m pip install --prefer-binary --no-deps -r /tmp/base_image_requirements.txt PIP_NO_CACHE_DIR=1"* ]]
[[ "${result}" == *"python3 -c import nltk; nltk.download('stopwords')"* ]]

result="$(PIP_NO_CACHE_DIR=0 run_script install_python_deps)"
[[ "${result}" == *"python3 -m pip install --prefer-binary --no-deps -r /tmp/base_image_requirements.txt PIP_NO_CACHE_DIR=<unset>"* ]]

touch "${work}/stopwords.zip"
result="$(run_script install_python_deps "--nltk-stopwords-zip=${work}/stopwords.zip")"
[[ "${result}" == *"python3 -m pip install --prefer-binary --no-deps -r /tmp/base_image_requirements.txt PIP_NO_CACHE_DIR=1"* ]]
[[ "${result}" == *"zipfile -e ${work}/stopwords.zip"* && "${result}" != *"nltk.download"* ]]
if run_script install_python_deps "--nltk-stopwords-zip=${work}/missing.zip" 2>/dev/null; then exit 1; fi
if run_script install_python_deps --bad-flag=1 2>/dev/null; then exit 1; fi

# install_gcloud_sdk.sh
result="$(run_script install_gcloud_sdk)"
[[ "${result}" == *"cd /usr/local/gcloud"* ]]
[[ "${result}" == *"curl -fsSL -O https://dl.google.com/dl/cloudsdk/release/google-cloud-sdk.tar.gz"* ]]
[[ "${result}" == *"tar -xf google-cloud-sdk.tar.gz"* ]]
[[ "${result}" == *"install.sh CLOUDSDK_CORE_DISABLE_PROMPTS=yes"* ]]

mkdir -p "${work}/gcloud_src/bin" "${work}/gcloud_empty" "${work}/gcloud_dir_not_file/bin/gcloud" "${work}/gcloud_nonexec/bin"
touch "${work}/gcloud_src/bin/gcloud" "${work}/gcloud_nonexec/bin/gcloud"
chmod +x "${work}/gcloud_src/bin/gcloud"
result="$(run_script install_gcloud_sdk "--from-dir=${work}/gcloud_src")"
[[ "${result}" == *"tar -C ${work}/gcloud_src --exclude=./platform/bundledpythonunix --exclude=./.install/.backup --exclude=./deb --exclude=./data/cli -cf - ."* ]]
[[ "${result}" == *"tar -C /usr/local/gcloud/google-cloud-sdk -xf -"* ]]
[[ "${result}" != *"curl"* ]]
if run_script install_gcloud_sdk "--from-dir=${work}/gcloud_empty" 2>/dev/null; then exit 1; fi
if run_script install_gcloud_sdk "--from-dir=${work}/gcloud_dir_not_file" 2>/dev/null; then exit 1; fi
if run_script install_gcloud_sdk "--from-dir=${work}/gcloud_nonexec" 2>/dev/null; then exit 1; fi
if run_script install_gcloud_sdk --bad-flag=1 2>/dev/null; then exit 1; fi

# generate_licenses.sh
result="$(run_script generate_licenses)"
[[ "${result}" == *"python3 -m pip install pip-licenses<6 pyyaml tenacity"* ]]
[[ "${result}" == *"python3 /tmp/license_scripts/pull_licenses_py.py"* ]]
result="$(run_script generate_licenses --pip-licenses-spec=pip-licenses==5.5.5)"
[[ "${result}" == *"python3 -m pip install pip-licenses==5.5.5 pyyaml tenacity"* ]]
[[ "${result}" == *"python3 /tmp/license_scripts/pull_licenses_py.py"* ]]

mkdir -p "${work}/wheels"
rm -f "${work}/installed"
result="$(run_script generate_licenses "--license-wheels-dir=${work}/wheels" --pip-licenses-spec=pip-licenses==5.5.5)"
[[ "${result}" == *"python3 -m pip install --no-cache-dir --no-index --find-links=${work}/wheels pip-licenses==5.5.5"* ]]
[[ "${result}" == *"--ignore-packages apache-beam prettytable wcwidth --format=json"* ]]
[[ "${result}" != *"pull_licenses_py.py"* ]]

# Offline mode when zero new packages are added (verifies empty-array expansion under set -u).
rm -f "${work}/installed"
result="$(mock_add_pkg=false run_script generate_licenses "--license-wheels-dir=${work}/wheels")"
[[ "${result}" == *"pip-licenses --from=mixed --with-license-file --no-license-path --ignore-packages apache-beam --format=json"* ]]
if run_script generate_licenses "--license-wheels-dir=${work}/no_such_dir" 2>/dev/null; then exit 1; fi
if run_script generate_licenses --bad-flag=1 2>/dev/null; then exit 1; fi

# upgrade_ensurepip.sh (default PIP_NO_CACHE_DIR=1 and falsy override unsets it for pip)
result="$(run_script upgrade_ensurepip)"
[[ "${result}" == *"upgrade_bundled_pip.py"* ]]
[[ "${result}" == *"python3 -m ensurepip PIP_NO_CACHE_DIR=1"* ]]
result="$(PIP_NO_CACHE_DIR=0 run_script upgrade_ensurepip)"
[[ "${result}" == *"python3 -m ensurepip PIP_NO_CACHE_DIR=<unset>"* ]]

# Python 3.11 default no-arg invocation and multi-wheel version-sort pruning
# (25.2 vs 25.10 and 9.0.0 vs 75.1.0 distinguish sort -V from lexicographical sort).
mkdir -p "${work}/bundled_default"
touch \
  "${work}/bundled_default/pip-25.2-py3-none-any.whl" \
  "${work}/bundled_default/pip-25.10-py3-none-any.whl" \
  "${work}/bundled_default/setuptools-9.0.0-py3-none-any.whl" \
  "${work}/bundled_default/setuptools-75.1.0-py3-none-any.whl"
result="$(version=3.11 bundled_dir="${work}/bundled_default" run_script upgrade_ensurepip)"
[[ "${result}" == *"python3 -m pip install upgrade-ensurepip"* ]]
[[ "${result}" == *"python3 -m upgrade_ensurepip"* ]]
[[ "${result}" == *"python3 -m pip uninstall -y upgrade-ensurepip"* ]]
[[ "${result}" == *"python3 -m ensurepip PIP_NO_CACHE_DIR=1"* ]]
[[ ! -e "${work}/bundled_default/pip-25.2-py3-none-any.whl" ]]
[[ -f "${work}/bundled_default/pip-25.10-py3-none-any.whl" ]]
[[ ! -e "${work}/bundled_default/setuptools-9.0.0-py3-none-any.whl" ]]
[[ -f "${work}/bundled_default/setuptools-75.1.0-py3-none-any.whl" ]]

# Python 3.11 missing-wheel failure guard.
mkdir -p "${work}/bundled_empty"
if version=3.11 bundled_dir="${work}/bundled_empty" run_script upgrade_ensurepip >/dev/null 2>&1; then exit 1; fi

# Python 3.11 with custom --upgrade-ensurepip-spec.
mkdir -p "${work}/bundled_custom"
touch \
  "${work}/bundled_custom/pip-24.2-py3-none-any.whl" \
  "${work}/bundled_custom/pip-24.10-py3-none-any.whl" \
  "${work}/bundled_custom/setuptools-70.0-py3-none-any.whl"
result="$(version=3.11 bundled_dir="${work}/bundled_custom" run_script upgrade_ensurepip --upgrade-ensurepip-spec=upgrade-ensurepip==0.2.1)"
[[ "${result}" == *"python3 -m pip install upgrade-ensurepip==0.2.1"* ]]
[[ "${result}" == *"python3 -m ensurepip PIP_NO_CACHE_DIR=1"* ]]
[[ ! -e "${work}/bundled_custom/pip-24.2-py3-none-any.whl" ]]
[[ -f "${work}/bundled_custom/pip-24.10-py3-none-any.whl" ]]
[[ -f "${work}/bundled_custom/setuptools-70.0-py3-none-any.whl" ]]
if run_script upgrade_ensurepip --bad-flag=1 2>/dev/null; then exit 1; fi
