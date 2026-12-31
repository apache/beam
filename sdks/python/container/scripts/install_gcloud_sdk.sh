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
# Installs the Google Cloud SDK into the Python SDK container image.
#
# By default, downloads and installs the release tarball from dl.google.com.
# When --from-dir is provided (for example, from a bind-mounted cloud-sdk image
# in an offline or multi-stage Docker build), copies the SDK from that directory
# while excluding bundled Python and installer backups to keep image size small.

set -euo pipefail

if (( $# > 1 )) || [[ $# == 1 && $1 != --from-dir=?* ]]; then
  echo "Usage: $0 [--from-dir=PATH]" >&2
  exit 2
fi
readonly dest=/usr/local/gcloud/google-cloud-sdk
if (( $# )); then
  src="${1#*=}"
  if [[ ! -f "${src}/bin/gcloud" || ! -x "${src}/bin/gcloud" ]]; then
    echo "Expected executable gcloud at ${src}/bin/gcloud" >&2
    exit 2
  fi
  mkdir -p "${dest}"
  tar -C "${src}" \
    --exclude='./platform/bundledpythonunix' \
    --exclude='./.install/.backup' \
    --exclude='./deb' \
    --exclude='./data/cli' \
    -cf - . | tar -C "${dest}" -xf -
else
  mkdir -p /usr/local/gcloud
  cd /usr/local/gcloud
  curl -fsSL -O https://dl.google.com/dl/cloudsdk/release/google-cloud-sdk.tar.gz
  tar -xf google-cloud-sdk.tar.gz
  CLOUDSDK_CORE_DISABLE_PROMPTS="${CLOUDSDK_CORE_DISABLE_PROMPTS:-yes}" "${dest}/install.sh"
  rm -rf "${dest}/.install/.backup"
  rm -f google-cloud-sdk.tar.gz
fi
