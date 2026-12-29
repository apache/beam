#!/bin/bash -p
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

# ARC /etc/arc/hooks/job-started.d/ drop-in hook wrapper for
# /opt/beam/release-job-guard.sh.
#
# ARC's /usr/bin/startup.sh unconditionally exports
# ACTIONS_RUNNER_HOOK_JOB_STARTED=/etc/arc/hooks/job-started.sh, overwriting
# any pod-level ACTIONS_RUNNER_HOOK_JOB_STARTED env var. Installing this wrapper
# at /etc/arc/hooks/job-started.d/00-beam-release-job-guard (ordered before
# update-status) ensures ARC executes /opt/beam/release-job-guard.sh before
# actions/checkout whenever the pod sets BEAM_ENABLE_RELEASE_JOB_GUARD=true,
# while remaining a no-op on test pools where the variable is unset or false.

set -euo pipefail

case "${BEAM_ENABLE_RELEASE_JOB_GUARD:-false}" in
  false|"")
    exit 0
    ;;
  true)
    exec /opt/beam/release-job-guard.sh "$@"
    ;;
  *)
    echo "::error::Release runner policy violation: invalid BEAM_ENABLE_RELEASE_JOB_GUARD='${BEAM_ENABLE_RELEASE_JOB_GUARD}' (expected 'true' or 'false')." >&2
    exit 1
    ;;
esac
