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
# Update the bundled wheels used when the worker bootstraps a venv.
set -euo pipefail

if (( $# > 1 )) || [[ $# == 1 && $1 != --upgrade-ensurepip-spec=?* ]]; then
  echo "Usage: $0 [--upgrade-ensurepip-spec=SPEC]" >&2
  exit 2
fi
spec='upgrade-ensurepip'
if (( $# )); then
  spec="${1#*=}"
fi
case "${PIP_NO_CACHE_DIR:-1}" in
  0|[Ff]|[Ff][Aa][Ll][Ss][Ee]|[Nn]|[Nn][Oo]|[Oo][Ff][Ff]) unset PIP_NO_CACHE_DIR ;;
  *) export PIP_NO_CACHE_DIR="${PIP_NO_CACHE_DIR:-1}" ;;
esac
# Python 3.12+ no longer bundles setuptools; upgrade_ensurepip targets 3.11.
version="$(python3 -c 'import sys; print("%d.%d" % sys.version_info[:2])')"
if [[ "${version}" == 3.11 ]]; then
  python3 -m pip install "${spec}"
  python3 -m upgrade_ensurepip
  bundled="$(python3 -c 'import ensurepip, pathlib; print(pathlib.Path(ensurepip.__file__).parent / "_bundled")')"
  for package in setuptools pip; do
    wheels=("${bundled}/${package}-"*-py3-none-any.whl)
    if [[ ! -f "${wheels[0]}" ]]; then
      echo "Expected bundled ${package} wheel in ${bundled}" >&2
      exit 1
    fi
    latest="$(printf '%s\n' "${wheels[@]}" | sort -V | tail -1)"
    for wheel in "${wheels[@]}"; do
      if [[ "${wheel}" != "${latest}" ]]; then
        rm "${wheel}"
      fi
    done
  done
  python3 -m pip uninstall -y upgrade-ensurepip
else
  python3 /tmp/upgrade_bundled_pip.py
fi
python3 -m ensurepip
