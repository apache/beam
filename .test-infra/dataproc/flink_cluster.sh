#!/usr/bin/env bash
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
#    Provide the following environment to run this script:
#
#    GCLOUD_REGION: Google cloud region. Optional. Default: "us-central1" (uses Auto Zone)
#    DATAPROC_VERSION: Dataproc version. Optional. Default: 3.0-debian
#    CLUSTER_NAME: Cluster name
#    GCS_BUCKET: GCS bucket url for Dataproc resources (init actions)
#    HARNESS_IMAGES_TO_PULL: Urls to SDK Harness' images to pull on dataproc workers (optional: 0, 1 or multiple urls for every harness image)
#    JOB_SERVER_IMAGE: Url to job server docker image to pull on dataproc master (optional)
#    ARTIFACTS_DIR: Url to bucket where artifacts will be stored for staging (optional)
#    FLINK_DOWNLOAD_URL: Url to Flink .tar archive to be installed on the cluster
#    HADOOP_DOWNLOAD_URL: Url to a pre-packaged Hadoop jar
#    FLINK_NUM_WORKERS: Number of Flink workers
#    FLINK_TASKMANAGER_SLOTS: Number of slots per Flink task manager
#    DETACHED_MODE: Detached mode: should the SSH tunnel run in detached mode?
#    FLINK_SSH_KEY_FILE: Optional path to an existing SSH private key (with a matching .pub file)
#                        to install on the cluster for the 'yarn' user. When unset, an ephemeral
#                        per-cluster Ed25519 key pair is generated during create and removed on
#                        delete so gcloud does not write project/instance SSH metadata.
#
#    Example usage:
#    CLUSTER_NAME=flink \
#    GCS_BUCKET=gs://<GCS_BUCKET>/flink \
#    HARNESS_IMAGES_TO_PULL='gcr.io/<IMAGE_REPOSITORY>/python:latest gcr.io/<IMAGE_REPOSITORY>/java:latest' \
#    JOB_SERVER_IMAGE=gcr.io/<IMAGE_REPOSITORY>/job-server-flink:latest \
#    ARTIFACTS_DIR=gs://<bucket-for-artifacts> \
#    FLINK_DOWNLOAD_URL=https://archive.apache.org/dist/flink/flink-2.0.1/flink-2.0.1-bin-scala_2.12.tgz \
#    HADOOP_DOWNLOAD_URL=https://repo.maven.apache.org/maven2/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-9.0.jar \
#    FLINK_NUM_WORKERS=2 \
#    FLINK_TASKMANAGER_SLOTS=1 \
#    DETACHED_MODE=false \
#    ./flink_cluster.sh create
#
set -Eeuxo pipefail

# GCloud properties
GCLOUD_REGION="${GCLOUD_REGION:=us-central1}"
DATAPROC_VERSION="${DATAPROC_VERSION:=3.0-debian}"
GCLOUD_ZONE=""

function ensure_zone() {
  if [[ -z "${GCLOUD_ZONE}" ]]; then
    local zone_uri
    zone_uri=$(gcloud dataproc clusters describe "${CLUSTER_NAME}" --region="${GCLOUD_REGION}" --format="value(config.gceClusterConfig.zoneUri)") || return 1
    GCLOUD_ZONE=$(echo "${zone_uri}" | awk -F/ '{print $NF}')
    if [[ -z "${GCLOUD_ZONE}" ]]; then
      echo "Error: Could not determine zone for cluster ${CLUSTER_NAME} in region ${GCLOUD_REGION}." >&2
      return 1
    fi
    echo "Detected zone: ${GCLOUD_ZONE}" >&2
  fi
}

MASTER_NAME="$CLUSTER_NAME-m"
MASTER_IP=""

SSH_KEY_PARENT="${RUNNER_TEMP:-/tmp}"
GENERATED_SSH_KEY_DIR="${SSH_KEY_PARENT}/beam-flink-ssh-${CLUSTER_NAME}"
GENERATED_SSH_KEY_FILE="${GENERATED_SSH_KEY_DIR}/id_ed25519"
SSH_KEY_FILE="${FLINK_SSH_KEY_FILE:-${GENERATED_SSH_KEY_FILE}}"
SSH_COMMON_OPTS=()
TMP_SSH_KEY_DIR=""
TMP_TUNNEL_ERR=""

function _cleanup_tmp_key_dir() {
  if [[ -n "${TMP_SSH_KEY_DIR}" ]]; then
    rm -rf -- "${TMP_SSH_KEY_DIR}" || true
    TMP_SSH_KEY_DIR=""
  fi
}

function _cleanup_temp_paths() {
  _cleanup_tmp_key_dir
  if [[ -n "${TMP_TUNNEL_ERR}" ]]; then
    rm -f -- "${TMP_TUNNEL_ERR}" || true
    TMP_TUNNEL_ERR=""
  fi
}

trap _cleanup_temp_paths EXIT
trap '_cleanup_temp_paths; exit 130' INT
trap '_cleanup_temp_paths; exit 143' TERM

function validate_cluster_name() {
  if [[ ! "${CLUSTER_NAME}" =~ ^[a-zA-Z0-9._-]+$ || "${CLUSTER_NAME}" == "." || "${CLUSTER_NAME}" == ".." ]]; then
    echo "Error: CLUSTER_NAME (${CLUSTER_NAME}) must be a single safe path component." >&2
    return 1
  fi
}

function parse_ssh_pubkey() {
  local pub_file="$1"
  local entry
  entry="$(awk 'NF >= 2 {print $1 " " $2 " yarn"; exit}' < "${pub_file}")"
  if [[ ! "${entry}" =~ ^(ssh-|ecdsa-sha2-|sk-ssh-|sk-ecdsa-sha2-)[A-Za-z0-9@._-]+[[:space:]][A-Za-z0-9+/=]+[[:space:]]yarn$ ]] || ! ssh-keygen -lf - <<< "${entry}" >/dev/null 2>&1; then
    echo "Error: Invalid SSH public key in ${pub_file}." >&2
    return 1
  fi
  echo "${entry}"
}

function _check_private_key_perms() {
  local key_file="$1"
  local py_bin=""
  if command -v python3 >/dev/null 2>&1; then
    py_bin="python3"
  elif command -v python >/dev/null 2>&1; then
    py_bin="python"
  fi
  if [[ -n "${py_bin}" ]]; then
    if ! "${py_bin}" -c 'import os, stat, sys; sys.exit(0 if (stat.S_IMODE(os.stat(sys.argv[1]).st_mode) & 0o077) == 0 else 1)' "${key_file}"; then
      echo "Error: FLINK_SSH_KEY_FILE (${key_file}) permissions are too open; remove group/other access (e.g., chmod 600)." >&2
      return 1
    fi
  fi
}

function validate_create_inputs() {
  validate_cluster_name || return 1
  if [[ "${HARNESS_IMAGES_TO_PULL:=}" == *"|"* || "${JOB_SERVER_IMAGE:=}" == *"|"* ]]; then
    echo "Error: HARNESS_IMAGES_TO_PULL and JOB_SERVER_IMAGE must not contain '|'." >&2
    return 1
  fi
  if [[ -n "${FLINK_SSH_KEY_FILE:-}" ]]; then
    if [[ ! -f "${FLINK_SSH_KEY_FILE}" || ! -r "${FLINK_SSH_KEY_FILE}" || ! -f "${FLINK_SSH_KEY_FILE}.pub" || ! -r "${FLINK_SSH_KEY_FILE}.pub" ]]; then
      echo "Error: FLINK_SSH_KEY_FILE (${FLINK_SSH_KEY_FILE}) and its .pub counterpart must both exist and be readable." >&2
      return 1
    fi
    _check_private_key_perms "${FLINK_SSH_KEY_FILE}" || return 1
    parse_ssh_pubkey "${FLINK_SSH_KEY_FILE}.pub" >/dev/null || return 1
  elif [[ -L "${GENERATED_SSH_KEY_DIR}" || ( -e "${GENERATED_SSH_KEY_DIR}" && ! -d "${GENERATED_SSH_KEY_DIR}" ) ]]; then
    echo "Error: Refusing to use symlink or non-directory SSH key path ${GENERATED_SSH_KEY_DIR}." >&2
    return 1
  elif [[ -d "${GENERATED_SSH_KEY_DIR}" && ! -O "${GENERATED_SSH_KEY_DIR}" ]]; then
    echo "Error: Refusing to replace SSH key directory ${GENERATED_SSH_KEY_DIR} not owned by current user." >&2
    return 1
  fi
}

function ensure_master_ip() {
  ensure_zone || return 1
  if [[ -z "${MASTER_IP}" ]]; then
    MASTER_IP=$(gcloud compute instances describe "${MASTER_NAME}" --zone="${GCLOUD_ZONE}" --format="get(networkInterfaces[0].accessConfigs[0].natIP)") || return 1
    if [[ -z "${MASTER_IP}" ]]; then
      echo "Error: Could not determine external IP for ${MASTER_NAME} in zone ${GCLOUD_ZONE}." >&2
      return 1
    fi
  fi
}

function _check_explicit_ssh_key() {
  if [[ -n "${FLINK_SSH_KEY_FILE:-}" && ( ! -f "${SSH_KEY_FILE}" || ! -r "${SSH_KEY_FILE}" ) ]]; then
    echo "Error: FLINK_SSH_KEY_FILE (${SSH_KEY_FILE}) does not exist or is not readable." >&2
    return 1
  fi
}

function _use_ssh_key_file() {
  if [[ -n "${FLINK_SSH_KEY_FILE:-}" ]]; then
    [[ -f "${SSH_KEY_FILE}" && -r "${SSH_KEY_FILE}" ]]
  else
    validate_cluster_name >/dev/null 2>&1 &&
      [[ ! -L "${GENERATED_SSH_KEY_DIR}" && -d "${GENERATED_SSH_KEY_DIR}" && -O "${GENERATED_SSH_KEY_DIR}" ]] &&
      [[ ! -L "${GENERATED_SSH_KEY_FILE}" && -f "${GENERATED_SSH_KEY_FILE}" && -r "${GENERATED_SSH_KEY_FILE}" && -O "${GENERATED_SSH_KEY_FILE}" ]]
  fi
}

function _init_ssh_common_opts() {
  SSH_COMMON_OPTS=(
    -i "${SSH_KEY_FILE}"
    -o IdentitiesOnly=yes
    -o BatchMode=yes
    -o StrictHostKeyChecking=no
    -o UserKnownHostsFile=/dev/null
    -o ConnectTimeout=15
    -o ServerAliveInterval=30
  )
}

function ssh_master_cmd() {
  local remote_cmd="$1"
  _check_explicit_ssh_key || return 1
  if _use_ssh_key_file; then
    ensure_master_ip || return 1
    _init_ssh_common_opts
    ssh "${SSH_COMMON_OPTS[@]}" -- "yarn@${MASTER_IP}" "${remote_cmd}"
  else
    ensure_zone || return 1
    gcloud compute ssh --zone="${GCLOUD_ZONE}" --quiet "yarn@${MASTER_NAME}" --command="${remote_cmd}"
  fi
}

function ssh_master_tunnel() {
  _check_explicit_ssh_key || return 1
  if _use_ssh_key_file; then
    ensure_master_ip || return 1
    _init_ssh_common_opts
    ssh "${SSH_COMMON_OPTS[@]}" "$@" -- "yarn@${MASTER_IP}"
  else
    ensure_zone || return 1
    gcloud compute ssh --zone="${GCLOUD_ZONE}" --quiet "yarn@${MASTER_NAME}" -- "$@"
  fi
}

function wait_for_ssh() {
  local attempt
  for attempt in $(seq 1 12); do
    if ssh_master_cmd "true"; then
      return 0
    fi
    if [[ "${attempt}" -lt 12 ]]; then
      echo "Waiting for SSH readiness on ${MASTER_NAME} (attempt ${attempt}/12)..." >&2
      sleep 5
    fi
  done
  echo "Error: Timed out waiting for SSH access to ${MASTER_NAME}." >&2
  return 1
}

# GCS properties
INIT_ACTIONS_FOLDER_NAME="init-actions"
BEAM_INIT="$GCS_BUCKET/$CLUSTER_NAME/$INIT_ACTIONS_FOLDER_NAME/beam.sh"

# Flink properties
FLINK_LOCAL_PORT=8081

# By default each taskmanager has one slot - use that value to avoid sharing SDK Harness by multiple tasks.
FLINK_TASKMANAGER_SLOTS="${FLINK_TASKMANAGER_SLOTS:=1}"

# Config for Fn API gRPC buffer stability and memory allocation.
#
# Flink 2 has elevated memory pressure. If the Task Heap is too small,
# Flink's default 40% managed memory allocation can starve the heap.
# During large load tests, this causes the TaskManager to hang and time out:
#   "TimeoutException: The heartbeat of TaskManager with id ... timed out"
#
# These options are tuned for the default CI machine (n1-standard-2) and
# are only applied if a custom machine type is not specified.
FLINK_PROPS="flink:taskmanager.memory.task.off-heap.size=256m"
if [[ -z "${HIGH_MEM_MACHINE:=}" ]]; then
  # Increase process size to 2GB and reduce managed memory to 10%
  # to expand the usable Task Heap to ~750MB.
  FLINK_PROPS+=",flink:taskmanager.memory.process.size=2048m"
  FLINK_PROPS+=",flink:taskmanager.memory.managed.fraction=0.1"
fi
FLINK_PROPS+=",flink:jobmanager.memory.process.size=1600m"
FLINK_PROPS+=",flink:taskmanager.numberOfTaskSlots=${FLINK_TASKMANAGER_SLOTS}"

YARN_APPLICATION_MASTER=""

function upload_init_actions() {
  echo "Uploading initialization action to GCS: $BEAM_INIT"
  gcloud storage cp "$INIT_ACTIONS_FOLDER_NAME/beam.sh" "$BEAM_INIT"
}

function get_leader() {
  ensure_zone
  local i=0
  local application_ids
  local application_masters
  local flink_apps
  flink_apps="$(ssh_master_cmd "yarn application -list" | grep "Apache Flink")"

  echo "Yarn Applications"
  while read line; do
    echo $line
    application_ids[$i]=`echo $line | sed "s/ .*//"`
    application_masters[$i]=`echo $line | sed -E "s#.*(https?://)##" | sed "s/ .*//"`
    i=$((i+1))
  done <<< "${flink_apps}"

  if [ $i != 1 ]; then
    echo "Multiple applications found. Make sure that only 1 application is running on the cluster."
    for app in ${application_ids[*]};
    do
      echo $app
    done

    echo "Execute 'gcloud compute ssh --zone=$GCLOUD_ZONE yarn@$MASTER_NAME --command=\"yarn application -kill <APP_NAME>\"' to kill the yarn application."
    exit 1
  fi

  YARN_APPLICATION_MASTER=${application_masters[0]}
  echo "Using Yarn Application master: $YARN_APPLICATION_MASTER"
}

function start_job_server() {
  ensure_zone
  ssh_master_cmd "sudo --user yarn docker run --detach --publish 8099:8099 --publish 8098:8098 --publish 8097:8097 ${JOB_SERVER_IMAGE} --flink-master=${YARN_APPLICATION_MASTER} --artifacts-dir=${ARTIFACTS_DIR}"
}

function start_tunnel() {
  ensure_zone
  local job_server_config
  job_server_config="$(ssh_master_cmd "curl -s \"http://$YARN_APPLICATION_MASTER/jobmanager/config\"")"
  local key="jobmanager.rpc.port"
  local yarn_application_master_host=`echo $YARN_APPLICATION_MASTER | cut -d ":" -f1`
  local jobmanager_rpc_port=`echo $job_server_config | python -c "import sys, json; print([e['value'] for e in json.load(sys.stdin) if e['key'] == u'$key'][0])"`

  local ssh_args=(
    -o ExitOnForwardFailure=yes
    -L "${FLINK_LOCAL_PORT}:${YARN_APPLICATION_MASTER}"
    -L "${jobmanager_rpc_port}:${yarn_application_master_host}:${jobmanager_rpc_port}"
  )
  if [[ -n "${JOB_SERVER_IMAGE:=}" ]]; then
    ssh_args+=(-L 8099:localhost:8099 -L 8098:localhost:8098 -L 8097:localhost:8097)
  fi
  ssh_args+=(-D 1080)

  if [[ "${DETACHED_MODE:-false}" == "true" ]]; then
    local tunnel_rc=0
    TMP_TUNNEL_ERR="$(mktemp "${SSH_KEY_PARENT}/beam-flink-tunnel.XXXXXX")"
    ssh_master_tunnel -Nf "${ssh_args[@]}" >/dev/null 2>"${TMP_TUNNEL_ERR}" || tunnel_rc=$?
    if [[ "${tunnel_rc}" -ne 0 ]]; then
      cat -- "${TMP_TUNNEL_ERR}" >&2
      rm -f -- "${TMP_TUNNEL_ERR}"
      TMP_TUNNEL_ERR=""
      return "${tunnel_rc}"
    fi
    rm -f -- "${TMP_TUNNEL_ERR}"
    TMP_TUNNEL_ERR=""
  else
    ssh_master_tunnel "${ssh_args[@]}"
  fi
}

function create_cluster() {
  validate_create_inputs
  local pub_key_file
  if [[ -n "${FLINK_SSH_KEY_FILE:-}" ]]; then
    pub_key_file="${FLINK_SSH_KEY_FILE}.pub"
  else
    # Generate into a fresh 0700 temp directory so a failed create (e.g.
    # ALREADY_EXISTS) never overwrites an active cluster's private key.
    TMP_SSH_KEY_DIR="$(mktemp -d "${SSH_KEY_PARENT}/beam-flink-ssh-${CLUSTER_NAME}.tmp.XXXXXX")"
    if ! ssh-keygen -t ed25519 -N "" -C "yarn" -f "${TMP_SSH_KEY_DIR}/id_ed25519" -q || ! chmod 600 "${TMP_SSH_KEY_DIR}/id_ed25519"; then
      _cleanup_tmp_key_dir
      return 1
    fi
    pub_key_file="${TMP_SSH_KEY_DIR}/id_ed25519.pub"
  fi

  local ssh_key_entry
  if ! ssh_key_entry="$(parse_ssh_pubkey "${pub_key_file}")"; then
    _cleanup_tmp_key_dir
    return 1
  fi

  # Use the official flink-start-yarn-session flag so Dataproc's native component starts the session.
  # Use '^|^' as the gcloud metadata entry delimiter instead of ',' to avoid conflicts with commas in values.
  local metadata="^|^flink-start-yarn-session=true"

  [[ -n "${HARNESS_IMAGES_TO_PULL}" ]] && metadata+="|beam-sdk-harness-images-to-pull=${HARNESS_IMAGES_TO_PULL}"
  [[ -n "${JOB_SERVER_IMAGE}" ]] && metadata+="|beam-job-server-image=${JOB_SERVER_IMAGE}"
  metadata+="|ssh-keys=yarn:${ssh_key_entry}"

  local image_version=$DATAPROC_VERSION
  echo "Starting dataproc cluster. Dataproc version: $image_version"

  local worker_machine_type="n1-standard-2" # Default worker type
  local master_machine_type="n1-standard-2" # Default master type

  if [[ -n "${HIGH_MEM_MACHINE:=}" ]]; then
      worker_machine_type="${HIGH_MEM_MACHINE}"
      master_machine_type="${HIGH_MEM_MACHINE}"
  fi

  # Docker init action restarts yarn so we need to start yarn session after this restart happens.
  # This is why flink init action is invoked last.
  # TODO(11/22/2024) remove --worker-machine-type and --master-machine-type once N2 CPUs quota relaxed
  # Dataproc 2.1 uses n2-standard-2 by default but there is N2 CPUs=24 quota limit for this project
  local create_rc=0
  gcloud dataproc clusters create $CLUSTER_NAME --enable-component-gateway --region=$GCLOUD_REGION --num-workers=$FLINK_NUM_WORKERS --public-ip-address \
  --master-machine-type=${master_machine_type} --worker-machine-type=${worker_machine_type} --metadata "${metadata}" \
  --image-version=$image_version --optional-components=FLINK,DOCKER \
  --initialization-actions="${BEAM_INIT}" \
  --properties="${FLINK_PROPS}" --quiet || create_rc=$?

  if [[ "${create_rc}" -ne 0 ]]; then
    _cleanup_tmp_key_dir
    return "${create_rc}"
  fi

  if [[ -n "${TMP_SSH_KEY_DIR}" ]]; then
    if [[ -L "${GENERATED_SSH_KEY_DIR}" || ( -e "${GENERATED_SSH_KEY_DIR}" && ! -d "${GENERATED_SSH_KEY_DIR}" ) ]]; then
      echo "Error: Refusing to overwrite symlink or non-directory SSH key path ${GENERATED_SSH_KEY_DIR}." >&2
      _cleanup_tmp_key_dir
      return 1
    fi
    if [[ -d "${GENERATED_SSH_KEY_DIR}" ]]; then
      if [[ ! -O "${GENERATED_SSH_KEY_DIR}" ]]; then
        echo "Error: Refusing to replace SSH key directory ${GENERATED_SSH_KEY_DIR} not owned by current user." >&2
        _cleanup_tmp_key_dir
        return 1
      fi
      rm -rf -- "${GENERATED_SSH_KEY_DIR}"
    fi
    mv -- "${TMP_SSH_KEY_DIR}" "${GENERATED_SSH_KEY_DIR}"
    TMP_SSH_KEY_DIR=""
  fi
}

# Runs init actions for Docker, Portability framework (Beam) and Flink cluster
# and opens an SSH tunnel to connect with Flink easily and run Beam jobs.
function create() {
  validate_create_inputs
  upload_init_actions
  create_cluster
  wait_for_ssh
  get_leader
  [[ -n "${JOB_SERVER_IMAGE:=}" ]] && start_job_server
  start_tunnel
}

# Connects to an existing Flink cluster and opens an SSH tunnel.
function tunnel() {
  _check_explicit_ssh_key
  if _use_ssh_key_file; then
    ensure_master_ip
  fi
  get_leader
  start_tunnel
}

# Resizes an active Flink cluster.
function resize() {
  if [[ -z "$FLINK_NUM_WORKERS" ]]; then
    echo "Error: FLINK_NUM_WORKERS environment variable is not set."
    exit 1
  fi
  echo "Rescaling Dataproc cluster $CLUSTER_NAME to $FLINK_NUM_WORKERS workers..."
  gcloud dataproc clusters update $CLUSTER_NAME --region=$GCLOUD_REGION --num-workers=$FLINK_NUM_WORKERS --quiet
}

# Recreates a Flink cluster.
function restart() {
  delete
  GCLOUD_ZONE=""
  MASTER_IP=""
  create
}

# Deletes a Flink cluster.
function delete() {
  local rc=0
  gcloud dataproc clusters delete $CLUSTER_NAME --region=$GCLOUD_REGION --quiet || rc=$?
  gcloud storage rm --quiet "$BEAM_INIT" || true
  if validate_cluster_name && [[ ! -L "${GENERATED_SSH_KEY_DIR}" && -d "${GENERATED_SSH_KEY_DIR}" && -O "${GENERATED_SSH_KEY_DIR}" ]]; then
    rm -rf -- "${GENERATED_SSH_KEY_DIR}" || true
  fi
  return "$rc"
}

"$@"
