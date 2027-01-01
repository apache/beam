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
# Install the pinned dependencies and populate NLTK's stopwords corpus.
set -euo pipefail

if (( $# > 1 )) || [[ $# == 1 && $1 != --nltk-stopwords-zip=?* ]]; then
  echo "Usage: $0 [--nltk-stopwords-zip=PATH]" >&2
  exit 2
fi
if (( $# )) && [[ ! -f "${1#*=}" ]]; then
  echo "Expected NLTK stopwords archive at ${1#*=}" >&2
  exit 2
fi

case "${PIP_NO_CACHE_DIR:-1}" in
  0|[Ff]|[Ff][Aa][Ll][Ss][Ee]|[Nn]|[Nn][Oo]|[Oo][Ff][Ff]) unset PIP_NO_CACHE_DIR ;;
  *) export PIP_NO_CACHE_DIR="${PIP_NO_CACHE_DIR:-1}" ;;
esac

# Require all transitive dependencies and prefer prebuilt wheels.
python3 -m pip install --prefer-binary --no-deps -r /tmp/base_image_requirements.txt
rm -f /tmp/base_image_requirements.txt
if (( $# )); then
  mkdir -p /root/nltk_data/corpora
  python3 -m zipfile -e "${1#*=}" /root/nltk_data/corpora
else
  python3 -c "import nltk; nltk.download('stopwords')"
  rm /root/nltk_data/corpora/stopwords.zip
fi
