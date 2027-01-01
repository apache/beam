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

# Pre-job hook for the dedicated `release-runner-2404` ARC pool, invoked by
# ARC's `/etc/arc/hooks/job-started.sh` via the drop-in wrapper
# `/etc/arc/hooks/job-started.d/00-beam-release-job-guard` when the pod sets
# `BEAM_ENABLE_RELEASE_JOB_GUARD=true`. Rejects any job before actions/checkout
# unless its workflow definition and trigger ref originate from an allowlisted
# apache/beam release or privileged snapshot/infra workflow on refs/heads/master
# via workflow_dispatch, push, or schedule.
#
# Defense-in-depth notes:
# - This hook pins the workflow definition and trigger ref (GITHUB_REPOSITORY,
#   GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_WORKFLOW_REF) to refs/heads/master.
#   Preventing unreviewed code execution from input-selected checkout refs
#   inside allowlisted workflows (such as RC tags or release branches) relies
#   on branch/tag protection and ref validation inside those workflows.
# - actions/runner invokes `.sh` hooks via JobHookProvider with only runner
#   container env and GitHub context env (not workflow/job `env:`); `#!/bin/bash -p`
#   additionally hardens execution against PATH, BASH_ENV, SHELLOPTS, and
#   exported shell functions.
# - Activation via `/etc/arc/hooks/job-started.d/00-beam-release-job-guard` is
#   opt-in (`enable_release_job_guard = false` by default). Direct execution of
#   this script always enforces the policy unconditionally.

set -euo pipefail

repo="${GITHUB_REPOSITORY:-}"
event="${GITHUB_EVENT_NAME:-}"
ref="${GITHUB_REF:-}"
workflow_ref="${GITHUB_WORKFLOW_REF:-}"

if [[ "${repo}" != "apache/beam" ]]; then
  echo "::error::Release runner policy violation: repository '${repo}' is not allowed (expected 'apache/beam')." >&2
  exit 1
fi

case "${event}" in
  workflow_dispatch|push|schedule)
    ;;
  *)
    echo "::error::Release runner policy violation: event '${event}' is not allowed (expected workflow_dispatch, push, or schedule)." >&2
    exit 1
    ;;
esac

if [[ "${ref}" != "refs/heads/master" ]]; then
  echo "::error::Release runner policy violation: ref '${ref}' is not allowed (expected 'refs/heads/master')." >&2
  exit 1
fi

case "${workflow_ref}" in
  "apache/beam/.github/workflows/beam_IODatastoresCredentialsRotation.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/beam_MetricsCredentialsRotation.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/beam_Publish_BeamMetrics.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/beam_Publish_Beam_SDK_Snapshots.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/beam_Publish_Docker_Snapshots.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/beam_Release_NightlySnapshot.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/beam_Release_Python_NightlySnapshot.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/build_release_candidate.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/build_runner_image.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/build_wheels.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/deploy_release_candidate_pypi.yaml@refs/heads/master"|\
  "apache/beam/.github/workflows/finalize_release.yml@refs/heads/master"|\
  "apache/beam/.github/workflows/republish_released_docker_containers.yml@refs/heads/master")
    ;;
  *)
    echo "::error::Release runner policy violation: workflow ref '${workflow_ref}' is not on the release runner allowlist." >&2
    exit 1
    ;;
esac

echo "Release runner policy check passed: repo=${repo} event=${event} ref=${ref} workflow_ref=${workflow_ref}"
