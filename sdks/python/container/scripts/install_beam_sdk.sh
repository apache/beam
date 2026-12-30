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
# Accept a single source archive or wheel, including an expanded wheel glob.
set -euo pipefail

if [[ $# != 1 || ! -f $1 ]]; then
  echo "Expected exactly one Beam distribution file" >&2
  exit 2
fi
python3 -m pip install --no-cache-dir --no-deps -v "${1}[gcp]"
if ! python3 -m pip check; then
  echo "Container does not include required Beam dependencies or has conflicting dependencies. If Beam dependencies have changed, you need to regenerate base_image_requirements.txt files. See: https://s.apache.org/beam-python-requirements-generate" >&2
  exit 1
fi
python3 -m pip freeze --all
