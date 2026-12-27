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
#    Cancels active Dataflow jobs older than 4 hours.
#
set -euo pipefail

REGIONS=("us-central1" "us-west1")
FAILED_COUNT=0

for REGION in "${REGIONS[@]}"; do
  STALE_JOBS=$(gcloud dataflow jobs list --created-before=-P4H \
    --format='value(JOB_ID)' --status=active --region="${REGION}")

  if [[ -n ${STALE_JOBS} ]]; then
    echo "Cancelling stale jobs in ${REGION}: ${STALE_JOBS}"
    if ! gcloud dataflow jobs cancel --region="${REGION}" ${STALE_JOBS}; then
      FAILED_COUNT=$((FAILED_COUNT + 1))
    fi
  else
    echo "No stale jobs found in ${REGION}."
  fi
done

if [[ ${FAILED_COUNT} -ne 0 ]]; then
  echo "Failed to cancel stale jobs in ${FAILED_COUNT} region(s)."
  exit 1
fi
