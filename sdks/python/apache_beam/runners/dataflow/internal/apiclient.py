#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

""" For internal use only. No backwards compatibility guarantees.

Dataflow client utility functions."""

# pytype: skip-file
# To regenerate the client:
# pip install google-apitools[cli]
# gen_client --discovery_url=cloudbuild.v1 --overwrite \
#  --outdir=apache_beam/runners/dataflow/internal/clients/cloudbuild \
#  --root_package=. client

import ast
import codecs
from functools import partial
import getpass
import hashlib
import io
import json
import logging
import os
import random
import string

from packaging import version
import re
import sys
import time
import traceback
import warnings
from copy import copy
from datetime import datetime
from datetime import timezone

import google.auth.credentials
from google.api_core import exceptions
from google.api_core import client_options as client_options_lib
from google.cloud import dataflow
from google.cloud.dataflow_v1beta3.services.jobs_v1_beta3.transports.base import DEFAULT_CLIENT_INFO  # pylint: disable=line-too-long
from google.protobuf import json_format
from google.protobuf.struct_pb2 import Struct
from google.protobuf.struct_pb2 import Value

from apache_beam import version as beam_version
from apache_beam.internal.gcp.auth import get_service_credentials
from apache_beam.io.filesystems import FileSystems
from apache_beam.io.gcp.gcsfilesystem import GCSFileSystem
from apache_beam.io.gcp.gcsio import create_storage_client
from apache_beam.options import value_provider
from apache_beam.options.pipeline_options import DebugOptions
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.options.pipeline_options import WorkerOptions
from apache_beam.portability import common_urns
from apache_beam.portability.api import beam_runner_api_pb2
from apache_beam.runners.dataflow.internal import agents
from apache_beam.runners.dataflow.internal import names
from apache_beam.runners.internal import names as shared_names
from apache_beam.runners.pipeline_utils import validate_pipeline_graph
from apache_beam.runners.portability.stager import Stager
from apache_beam.transforms import DataflowDistributionCounter
from apache_beam.transforms import cy_combiners
from apache_beam.transforms.display import DisplayData
from apache_beam.transforms.environments import is_apache_beam_container
from apache_beam.utils import retry
from apache_beam.utils import proto_utils

# Environment version information. It is passed to the service during a
# a job submission and is used by the service to establish what features
# are expected by the workers.
_LEGACY_ENVIRONMENT_MAJOR_VERSION = '8'
_FNAPI_ENVIRONMENT_MAJOR_VERSION = '8'

_LOGGER = logging.getLogger(__name__)

_PYTHON_VERSIONS_SUPPORTED_BY_DATAFLOW = ['3.11', '3.12', '3.13', '3.14']


class Environment(object):
  """Wrapper for a dataflow Environment protobuf."""
  def __init__(
      self,
      packages,
      options,
      environment_version,
      proto_pipeline_staged_url,
      proto_pipeline=None,
      pipeline_proto_hash=None):
    self.standard_options = options.view_as(StandardOptions)
    self.google_cloud_options = options.view_as(GoogleCloudOptions)
    self.worker_options = options.view_as(WorkerOptions)
    self.debug_options = options.view_as(DebugOptions)
    self.pipeline_url = proto_pipeline_staged_url
    self.proto = dataflow.Environment()
    self.proto.cluster_manager_api_service = GoogleCloudOptions.COMPUTE_API_SERVICE  # pylint: disable=line-too-long
    self.proto.dataset = '{}/cloud_dataflow'.format(
        GoogleCloudOptions.BIGQUERY_API_SERVICE)
    self.proto.temp_storage_prefix = (
        self.google_cloud_options.temp_location.replace(
            'gs:/', GoogleCloudOptions.STORAGE_API_SERVICE))
    if self.worker_options.worker_region:
      self.proto.worker_region = self.worker_options.worker_region
    if self.worker_options.worker_zone:
      self.proto.worker_zone = self.worker_options.worker_zone
    # User agent information.
    user_agent = Struct(
        fields={
            'name': Value(string_value=self._get_python_sdk_name()),
            'version': Value(string_value=beam_version.__version__)
        })
    self.local = 'localhost' in self.google_cloud_options.dataflow_endpoint
    self._proto_pipeline = proto_pipeline

    if self.google_cloud_options.service_account_email:
      self.proto.service_account_email = (
          self.google_cloud_options.service_account_email)
    if self.google_cloud_options.dataflow_kms_key:
      self.proto.service_kms_key_name = self.google_cloud_options.dataflow_kms_key  # pylint: disable=line-too-long

    self.proto.user_agent = user_agent

    # Version information.
    _verify_interpreter_version_is_supported(options)
    if self.standard_options.streaming:
      job_type = 'FNAPI_STREAMING'
    else:
      job_type = 'FNAPI_BATCH'
    version = Struct(
        fields={
            'job_type': Value(string_value=job_type),
            'major': Value(string_value=environment_version)
        })
    self.proto.version = version
    # TODO: Use enumerated type instead of strings for job types.
    if job_type.startswith('FNAPI_'):
      self.debug_options.experiments = self.debug_options.experiments or []

      debug_options_experiments = self.debug_options.experiments
      # Add use_multiple_sdk_containers flag if it's not already present. Do not
      # add the flag if 'no_use_multiple_sdk_containers' is present.
      # TODO: Cleanup use_multiple_sdk_containers once we deprecate Python SDK
      # till version 2.4.
      if ('use_multiple_sdk_containers' not in debug_options_experiments and
          'no_use_multiple_sdk_containers' not in debug_options_experiments):
        debug_options_experiments.append('use_multiple_sdk_containers')
    # FlexRS
    if self.google_cloud_options.flexrs_goal == 'COST_OPTIMIZED':
      self.proto.flex_resource_scheduling_goal = (
          dataflow.FlexResourceSchedulingGoal.FLEXRS_COST_OPTIMIZED)
    elif self.google_cloud_options.flexrs_goal == 'SPEED_OPTIMIZED':
      self.proto.flex_resource_scheduling_goal = (
          dataflow.FlexResourceSchedulingGoal.FLEXRS_SPEED_OPTIMIZED)
    # Experiments
    if self.debug_options.experiments:
      for experiment in self.debug_options.experiments:
        self.proto.experiments.append(experiment)
    # Worker pool(s) information.
    package_descriptors = []
    for package in packages:
      package_descriptors.append(
          dataflow.Package(
              location='%s/%s' % (
                  self.google_cloud_options.staging_location.replace(
                      'gs:/', GoogleCloudOptions.STORAGE_API_SERVICE),
                  package),
              name=package))

    pool = dataflow.WorkerPool(
        kind='local' if self.local else 'harness', packages=package_descriptors)

    pool.autoscaling_settings = dataflow.AutoscalingSettings()
    # Set worker pool options received through command line.
    if self.worker_options.num_workers:
      pool.num_workers = self.worker_options.num_workers
    if self.worker_options.max_num_workers:
      pool.autoscaling_settings.max_num_workers = (
          self.worker_options.max_num_workers)
    if self.worker_options.autoscaling_algorithm:
      values_enum = dataflow.AutoscalingAlgorithm
      pool.autoscaling_settings.algorithm = {
          'NONE': values_enum.AUTOSCALING_ALGORITHM_NONE,
          'THROUGHPUT_BASED': values_enum.AUTOSCALING_ALGORITHM_BASIC,
      }.get(self.worker_options.autoscaling_algorithm)
    if self.worker_options.machine_type:
      pool.machine_type = self.worker_options.machine_type
    if self.worker_options.disk_size_gb:
      pool.disk_size_gb = self.worker_options.disk_size_gb
    if self.worker_options.disk_type:
      pool.disk_type = self.worker_options.disk_type
    if self.worker_options.disk_provisioned_iops is not None:
      pool.disk_provisioned_iops = self.worker_options.disk_provisioned_iops
    if self.worker_options.disk_provisioned_throughput_mibps is not None:
      pool.disk_provisioned_throughput_mibps = (
          self.worker_options.disk_provisioned_throughput_mibps)
    if self.worker_options.zone:
      pool.zone = self.worker_options.zone
    if self.worker_options.network:
      pool.network = self.worker_options.network
    if self.worker_options.subnetwork:
      pool.subnetwork = self.worker_options.subnetwork

    # Setting worker pool sdk_harness_container_images option for supported
    # Dataflow workers.
    environments_to_use = self._get_environments_from_tranforms()

    # Adding container images for other SDKs that may be needed for
    # cross-language pipelines.
    for id, environment in environments_to_use:
      if environment.urn != common_urns.environments.DOCKER.urn:
        raise Exception(
            'Dataflow can only execute pipeline steps in Docker environments.'
            ' Received %r.' % environment)
      environment_payload = proto_utils.parse_Bytes(
          environment.payload, beam_runner_api_pb2.DockerPayload)
      container_image_url = environment_payload.container_image

      container_image = dataflow.SdkHarnessContainerImage()
      container_image.container_image = container_image_url
      container_image.use_single_core_per_container = (
          common_urns.protocols.MULTI_CORE_BUNDLE_PROCESSING.urn
          not in environment.capabilities)
      container_image.environment_id = id
      for capability in environment.capabilities:
        container_image.capabilities.append(capability)
      pool.sdk_harness_container_images.append(container_image)

    if not pool.sdk_harness_container_images:
      pool.worker_harness_container_image = (
          get_container_image_from_options(options))
    elif len(pool.sdk_harness_container_images) == 1:
      # Dataflow expects a value here when there is only one environment.
      pool.worker_harness_container_image = (
          pool.sdk_harness_container_images[0].container_image)

    if self.debug_options.number_of_worker_harness_threads:
      pool.num_threads_per_worker = (
          self.debug_options.number_of_worker_harness_threads)
    if self.worker_options.use_public_ips is not None:
      if self.worker_options.use_public_ips:
        pool.ip_configuration = (
            dataflow.WorkerIPAddressConfiguration.WORKER_IP_PUBLIC)
      else:
        pool.ip_configuration = (
            dataflow.WorkerIPAddressConfiguration.WORKER_IP_PRIVATE)

    if self.standard_options.streaming:
      # Use separate data disk for streaming.
      disk = dataflow.Disk()
      if self.local:
        disk.disk_type = 'local'
      if self.worker_options.disk_type:
        disk.disk_type = self.worker_options.disk_type
      pool.data_disks.append(disk)
    self.proto.worker_pools.append(pool)

    sdk_pipeline_options = options.get_all_options(retain_unknown_options=True)
    if sdk_pipeline_options:
      options_dict = {}
      for k, v in sdk_pipeline_options.items():
        if v is None:
          continue
        if isinstance(v, value_provider.ValueProvider):
          options_dict[k] = v.get() if v.is_accessible() else None
        else:
          options_dict[k] = v
      options_dict["pipelineUrl"] = proto_pipeline_staged_url
      if pipeline_proto_hash:
        options_dict["pipelineProtoHash"] = pipeline_proto_hash
      # Don't pass impersonate_service_account through to the harness.
      # Though impersonation should start a job, the workers should
      # not try to modify their credentials.
      options_dict.pop('impersonate_service_account', None)

      dd = DisplayData.create_from_options(options)
      items = [item.get_dict() for item in dd.items]

      _LOGGER.info('sdk_pipeline_options: %s', options_dict)

      sdk_pipeline_options_struct = Struct()
      sdk_pipeline_options_struct.update({
          'options': options_dict, 'display_data': items
      })
      self.proto.sdk_pipeline_options = sdk_pipeline_options_struct

    if self.google_cloud_options.dataflow_service_options:
      for option in self.google_cloud_options.dataflow_service_options:
        self.proto.service_options.append(option)

    if self.google_cloud_options.enable_hot_key_logging:
      self.proto.debug_options = dataflow.DebugOptions(
          enable_hot_key_logging=True)

  def _get_environments_from_tranforms(self):
    if not self._proto_pipeline:
      return []

    environment_ids = set(
        transform.environment_id
        for transform in self._proto_pipeline.components.transforms.values()
        if transform.environment_id)

    return [(id, self._proto_pipeline.components.environments[id])
            for id in environment_ids]

  def _get_python_sdk_name(self):
    python_version = '%d.%d' % (sys.version_info[0], sys.version_info[1])
    return 'Apache Beam Python %s SDK' % python_version


class Job(object):
  """Wrapper for a dataflow Job protobuf."""
  def __str__(self):
    def encode_shortstrings(input_buffer, errors='strict'):
      """Encoder (from Unicode) that suppresses long base64 strings."""
      original_len = len(input_buffer)
      if original_len > 150:
        if self.base64_str_re.match(input_buffer):
          input_buffer = '<string of %d bytes>' % original_len
          input_buffer = input_buffer.encode('ascii', errors=errors)
        else:
          matched = self.coder_str_re.match(input_buffer)
          if matched:
            input_buffer = '%s<string of %d bytes>' % (
                matched.group(1), matched.end(2) - matched.start(2))
            input_buffer = input_buffer.encode('ascii', errors=errors)
      return input_buffer, original_len

    def decode_shortstrings(input_buffer, errors='strict'):
      """Decoder (to Unicode) that suppresses long base64 strings."""
      shortened, length = encode_shortstrings(input_buffer, errors)
      return str(shortened), length

    def shortstrings_registerer(encoding_name):
      if encoding_name == 'shortstrings':
        return codecs.CodecInfo(
            name='shortstrings',
            encode=encode_shortstrings,
            decode=decode_shortstrings)
      return None

    codecs.register(shortstrings_registerer)

    # Use json "dump string" method to get readable formatting;
    # further modify it to not output too-long strings, aimed at the
    # 10,000+ character hex-encoded "serialized_fn" values.
    return json.dumps(
        json.loads(json_format.MessageToJson(self.proto._pb)),
        indent=2,
        sort_keys=True)

  @staticmethod
  def _build_default_job_name(user_name):
    """Generates a default name for a job.

    user_name is lowercased, and any characters outside of [-a-z0-9]
    are removed. If necessary, the user_name is truncated to shorten
    the job name to 63 characters."""
    user_name = re.sub('[^-a-z0-9]', '', user_name.lower())
    date_component = datetime.now(timezone.utc).strftime('%m%d%H%M%S-%f')
    app_user_name = 'beamapp-{}'.format(user_name)
    # append 8 random alphanumeric characters to avoid collisions.
    random_component = ''.join(
        random.choices(string.ascii_lowercase + string.digits, k=8))
    job_name = '{}-{}-{}'.format(
        app_user_name, date_component, random_component)
    if len(job_name) > 63:
      job_name = '{}-{}-{}'.format(
          app_user_name[:-(len(job_name) - 63)],
          date_component,
          random_component)
    return job_name

  @staticmethod
  def default_job_name(job_name):
    if job_name is None:
      job_name = Job._build_default_job_name(getpass.getuser())
    return job_name

  def __init__(self, options, proto_pipeline):
    self.options = options
    validate_pipeline_graph(proto_pipeline)
    self.proto_pipeline = proto_pipeline
    self.google_cloud_options = options.view_as(GoogleCloudOptions)
    if not self.google_cloud_options.job_name:
      self.google_cloud_options.job_name = self.default_job_name(
          self.google_cloud_options.job_name)

    required_google_cloud_options = ['project', 'job_name', 'temp_location']
    missing = [
        option for option in required_google_cloud_options
        if not getattr(self.google_cloud_options, option)
    ]
    if missing:
      raise ValueError(
          'Missing required configuration parameters: %s' % missing)

    if not self.google_cloud_options.staging_location:
      _LOGGER.info(
          'Defaulting to the temp_location as staging_location: %s',
          self.google_cloud_options.temp_location)
      (
          self.google_cloud_options.staging_location
      ) = self.google_cloud_options.temp_location

    self.root_staging_location = self.google_cloud_options.staging_location

    # Make the staging and temp locations job name and time specific. This is
    # needed to avoid clashes between job submissions using the same staging
    # area or team members using same job names. This method is not entirely
    # foolproof since two job submissions with same name can happen at exactly
    # the same time. However the window is extremely small given that
    # time.time() has at least microseconds granularity. We add the suffix only
    # for GCS staging locations where the potential for such clashes is high.
    if self.google_cloud_options.staging_location.startswith('gs://'):
      path_suffix = '%s.%f' % (self.google_cloud_options.job_name, time.time())
      self.google_cloud_options.staging_location = FileSystems.join(
          self.google_cloud_options.staging_location, path_suffix)
      self.google_cloud_options.temp_location = FileSystems.join(
          self.google_cloud_options.temp_location, path_suffix)

    self.proto = dataflow.Job(name=self.google_cloud_options.job_name)
    if self.options.view_as(StandardOptions).streaming:
      self.proto.type_ = dataflow.JobType.JOB_TYPE_STREAMING
    else:
      self.proto.type_ = dataflow.JobType.JOB_TYPE_BATCH
    if self.google_cloud_options.update:
      self.proto.replace_job_id = self.job_id_for_name(self.proto.name)
      if self.google_cloud_options.transform_name_mapping:
        self.proto.transform_name_mapping = Struct()
        for _, (key, value) in enumerate(
            self.google_cloud_options.transform_name_mapping.items()):
          self.proto.transform_name_mapping.update({key: value})
    if self.google_cloud_options.create_from_snapshot:
      self.proto.created_from_snapshot_id = (
          self.google_cloud_options.create_from_snapshot)
    # Labels.
    if self.google_cloud_options.labels:
      self.proto.labels = Struct()
      labels = self.google_cloud_options.labels
      if isinstance(labels, str):
        labels = [labels]
      elif isinstance(labels, dict):
        labels = [str(labels)]
      for label in labels:
        if '{' in label:
          label = ast.literal_eval(label)
          for key, value in label.items():
            self.proto.labels.update({key: value})
        else:
          parts = label.split('=', 1)
          key = parts[0]
          value = parts[1] if len(parts) > 1 else ''
          self.proto.labels.update({key: value})

    # Client Request ID
    self.proto.client_request_id = '{}-{}'.format(
        datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f'),
        random.randrange(9000) + 1000)

    self.base64_str_re = re.compile(r'^[A-Za-z0-9+/]*=*$')
    self.coder_str_re = re.compile(r'^([A-Za-z]+\$)([A-Za-z0-9+/]*=*)$')

  def job_id_for_name(self, job_name):
    return DataflowApplicationClient(
        self.google_cloud_options).job_id_for_name(job_name)

  def json(self):
    return json_format.MessageToJson(self.proto._pb)

  def __reduce__(self):
    """Reduce hook for pickling the Job class more easily."""
    return (Job, (self.options, ))


_NON_RETRYABLE_FOR_CANCEL_STATES = frozenset({
    dataflow.JobState.JOB_STATE_DONE,
    dataflow.JobState.JOB_STATE_FAILED,
    dataflow.JobState.JOB_STATE_CANCELLED,
    dataflow.JobState.JOB_STATE_CANCELLING,
    dataflow.JobState.JOB_STATE_UPDATED,
    dataflow.JobState.JOB_STATE_DRAINED,
    dataflow.JobState.JOB_STATE_RESOURCE_CLEANING_UP,
})


class DataflowApplicationClient(object):
  _HASH_CHUNK_SIZE = 1024 * 8
  _GCS_CACHE_PREFIX = "artifact_cache"
  """A Dataflow API client used by application code to create and query jobs."""
  def __init__(self, options, root_staging_location=None):
    """Initializes a Dataflow API client object."""
    self.standard_options = options.view_as(StandardOptions)
    self.google_cloud_options = options.view_as(GoogleCloudOptions)
    self._enable_caching = self.google_cloud_options.enable_artifact_caching
    self._enable_bucket_read_metric_counter = \
      self.google_cloud_options.enable_bucket_read_metric_counter
    self._enable_bucket_write_metric_counter =\
      self.google_cloud_options.enable_bucket_write_metric_counter
    self._root_staging_location = (
        root_staging_location or self.google_cloud_options.staging_location)
    self.environment_version = _FNAPI_ENVIRONMENT_MAJOR_VERSION

    if self.google_cloud_options.no_auth:
      credentials = None
    else:
      credentials = get_service_credentials(options)

    gapic_credentials = (
        credentials or google.auth.credentials.AnonymousCredentials())

    client_options = None
    transport = None
    if self.google_cloud_options.dataflow_endpoint:
      endpoint = self.google_cloud_options.dataflow_endpoint.strip()
      if endpoint:
        if 'localhost' in endpoint or 'sandbox' in endpoint:
          transport = 'rest'
        else:
          endpoint = re.sub('^https?://', '', endpoint)
        endpoint = endpoint.rstrip('/')
        client_options = client_options_lib.ClientOptions(api_endpoint=endpoint)

    client_kwargs = {
        'credentials': gapic_credentials,
        'client_options': client_options,
        'transport': transport,
    }
    # Adds "agent-name/<name>" to the client header of every request when an
    # AI coding agent runs this process.
    agent_fragment = agents.user_agent_fragment()
    if agent_fragment:
      # The three clients share the same default client info.
      client_info = copy(DEFAULT_CLIENT_INFO)
      client_info.user_agent = agent_fragment
      client_kwargs['client_info'] = client_info
    self._jobs_client = dataflow.JobsV1Beta3Client(**client_kwargs)
    self._messages_client = dataflow.MessagesV1Beta3Client(**client_kwargs)
    self._metrics_client = dataflow.MetricsV1Beta3Client(**client_kwargs)
    self._storage_client = create_storage_client(
        options, not self.google_cloud_options.no_auth)
    self._sdk_image_overrides = self._get_sdk_image_overrides(options)

  def _get_sdk_image_overrides(self, pipeline_options):
    worker_options = pipeline_options.view_as(WorkerOptions)
    sdk_overrides = worker_options.sdk_harness_container_image_overrides
    return (
        dict(s.split(',', 1) for s in sdk_overrides) if sdk_overrides else {})

  @staticmethod
  def _compute_sha256(file):
    hasher = hashlib.sha256()
    with open(file, 'rb') as f:
      for chunk in iter(partial(f.read,
                                DataflowApplicationClient._HASH_CHUNK_SIZE),
                        b""):
        hasher.update(chunk)
    return hasher.hexdigest()

  def _cached_location(self, sha256):
    sha_prefix = sha256[0:2]
    return FileSystems.join(
        self._root_staging_location,
        DataflowApplicationClient._GCS_CACHE_PREFIX,
        sha_prefix,
        sha256)

  def _gcs_file_copy(self, from_path, to_path, sha256):
    if self._enable_caching and sha256:
      self._cached_gcs_file_copy(from_path, to_path, sha256)
    else:
      self._uncached_gcs_file_copy(from_path, to_path)

  def _cached_gcs_file_copy(self, from_path, to_path, sha256):
    cached_path = self._cached_location(sha256)
    if FileSystems.exists(cached_path):
      _LOGGER.info(
          'Skipping upload of %s because it already exists at %s',
          to_path,
          cached_path)
    else:
      self._uncached_gcs_file_copy(from_path, cached_path)

    FileSystems.copy(
        source_file_names=[cached_path], destination_file_names=[to_path])
    _LOGGER.info('Copied cached artifact from %s to %s', from_path, to_path)

  def _uncached_gcs_file_copy(self, from_path, to_path):
    to_folder, to_name = os.path.split(to_path)
    total_size = os.path.getsize(from_path)
    self.stage_file_with_retry(
        to_folder, to_name, from_path, total_size=total_size)

  def _stage_resources(self, pipeline, options):
    google_cloud_options = options.view_as(GoogleCloudOptions)
    if google_cloud_options.staging_location is None:
      raise RuntimeError('The --staging_location option must be specified.')
    if google_cloud_options.temp_location is None:
      raise RuntimeError('The --temp_location option must be specified.')

    resources = []
    staged_paths = {}
    staged_hashes = {}
    # remote_name -> sha256, to detect different content staged under one name.
    staged_names = {}
    for _, env in sorted(pipeline.components.environments.items(),
                         key=lambda kv: kv[0]):
      for dep in env.dependencies:
        if dep.type_urn != common_urns.artifact_types.FILE.urn:
          raise RuntimeError('unsupported artifact type %s' % dep.type_urn)
        type_payload = beam_runner_api_pb2.ArtifactFilePayload.FromString(
            dep.type_payload)

        if dep.role_urn == common_urns.artifact_roles.STAGING_TO.urn:
          remote_name = (
              beam_runner_api_pb2.ArtifactStagingToRolePayload.FromString(
                  dep.role_payload)).staged_name
        else:
          remote_name = os.path.basename(type_payload.path)
        # compute sha256 even if caching is disabled.
        # This is used to check the payload integrity along with caching.
        if not type_payload.sha256:
          type_payload.sha256 = self._compute_sha256(type_payload.path)

        if type_payload.sha256 and type_payload.sha256 in staged_hashes:
          _LOGGER.info(
              'Found duplicated artifact sha256: %s (%s)',
              type_payload.path,
              type_payload.sha256)
          remote_name = staged_hashes[type_payload.sha256]
        elif type_payload.path and type_payload.path in staged_paths:
          _LOGGER.info(
              'Found duplicated artifact path: %s (%s)',
              type_payload.path,
              type_payload.sha256)
          remote_name = staged_paths[type_payload.path]
        else:
          if staged_names.get(remote_name,
                              type_payload.sha256) != (type_payload.sha256):
            # Different content already staged under this name (e.g. each
            # Python environment stages its own requirements.txt).  Stage this
            # one as <name>-<sha256><ext> instead of overwriting it.  The
            # worker-local name (role_payload.staged_name) is unaffected.
            stem, ext = os.path.splitext(remote_name)
            remote_name = '%s-%s%s' % (stem, type_payload.sha256, ext)
            _LOGGER.info(
                'Artifact %s collides with a staged artifact of the same name '
                'and different content; staging it as %s.',
                type_payload.path,
                remote_name)
          resources.append(
              (type_payload.path, remote_name, type_payload.sha256))
          staged_paths[type_payload.path] = remote_name
          staged_hashes[type_payload.sha256] = remote_name
          staged_names[remote_name] = type_payload.sha256

        if FileSystems.get_scheme(
            google_cloud_options.staging_location) == GCSFileSystem.scheme():
          dep.type_urn = common_urns.artifact_types.URL.urn
          dep.type_payload = beam_runner_api_pb2.ArtifactUrlPayload(
              url=FileSystems.join(
                  google_cloud_options.staging_location, remote_name),
              sha256=type_payload.sha256).SerializeToString()
        else:
          dep.type_payload = beam_runner_api_pb2.ArtifactFilePayload(
              path=FileSystems.join(
                  google_cloud_options.staging_location, remote_name),
              sha256=type_payload.sha256).SerializeToString()

    resource_stager = _LegacyDataflowStager(self)
    staged_resources = resource_stager.stage_job_resources(
        resources, staging_location=google_cloud_options.staging_location)
    return staged_resources

  def stage_file(
      self,
      gcs_or_local_path,
      file_name,
      stream,
      mime_type='application/octet-stream',
      total_size=None):
    """Stages a file at a GCS or local path with stream-supplied contents."""
    from google.cloud.exceptions import Forbidden
    from google.cloud.exceptions import NotFound
    if not gcs_or_local_path.startswith('gs://'):
      local_path = FileSystems.join(gcs_or_local_path, file_name)
      _LOGGER.info('Staging file locally to %s', local_path)
      with open(local_path, 'wb') as f:
        f.write(stream.read())
      return
    gcs_location = FileSystems.join(gcs_or_local_path, file_name)
    bucket_name, blob_name = gcs_location[5:].split('/', 1)
    start_time = time.time()
    _LOGGER.info('Starting GCS upload to %s...', gcs_location)
    try:
      from google.cloud.storage import Blob
      from google.cloud.storage.fileio import BlobWriter
      bucket = self._storage_client.get_bucket(bucket_name)
      blob = bucket.get_blob(blob_name)
      if not blob:
        blob = Blob(blob_name, bucket)
      with BlobWriter(blob) as f:
        f.write(stream.read())
      _LOGGER.info(
          'Completed GCS upload to %s in %s seconds.',
          gcs_location,
          int(time.time() - start_time))
      return
    except Exception as e:
      reportable_errors = [
          Forbidden,
          NotFound,
      ]
      if type(e) in reportable_errors:
        raise IOError((
            'Could not upload to GCS path %s: %s. Please verify '
            'that credentials are valid, that the specified path '
            'exists, and that you have write access to it.') %
                      (gcs_or_local_path, e))
      raise

  @retry.with_exponential_backoff(
      retry_filter=retry.retry_on_server_errors_and_timeout_filter)
  def stage_file_with_retry(
      self,
      gcs_or_local_path,
      file_name,
      stream_or_path,
      mime_type='application/octet-stream',
      total_size=None):

    if isinstance(stream_or_path, str):
      path = stream_or_path
      with open(path, 'rb') as stream:
        self.stage_file(
            gcs_or_local_path, file_name, stream, mime_type, total_size)
    elif isinstance(stream_or_path, io.IOBase):
      stream = stream_or_path
      try:
        self.stage_file(
            gcs_or_local_path, file_name, stream, mime_type, total_size)
      except Exception as exn:
        if stream.seekable():
          # reset cursor for possible retrying
          stream.seek(0)
          raise exn
        else:
          raise retry.PermanentException(
              "Skip retrying because we caught exception:" +
              ''.join(traceback.format_exception_only(exn.__class__, exn)) +
              ', but the stream is not seekable.')
    else:
      raise retry.PermanentException(
          "Skip retrying because type " + str(type(stream_or_path)) +
          "stream_or_path is unsupported.")

  @retry.no_retries  # Using no_retries marks this as an integration point.
  def create_job(self, job: Job):
    """Creates job description. May stage and/or submit for remote execution."""
    self.create_job_description(job)

    # Stage and submit the job when necessary
    dataflow_job_file = job.options.view_as(DebugOptions).dataflow_job_file
    template_location = (
        job.options.view_as(GoogleCloudOptions).template_location)

    if job.options.view_as(DebugOptions).lookup_experiment('upload_graph'):
      self.stage_file_with_retry(
          job.options.view_as(GoogleCloudOptions).staging_location,
          "dataflow_graph.json",
          io.BytesIO(job.json().encode('utf-8')))
      del job.proto.steps[:]
      job.proto.steps_location = FileSystems.join(
          job.options.view_as(GoogleCloudOptions).staging_location,
          "dataflow_graph.json")

    # template file generation should be placed immediately before the
    # conditional API call.
    job_location = template_location or dataflow_job_file
    if job_location:
      gcs_or_local_path = os.path.dirname(job_location)
      file_name = os.path.basename(job_location)
      self.stage_file_with_retry(
          gcs_or_local_path, file_name, io.BytesIO(job.json().encode('utf-8')))

    if not template_location:
      return self.submit_job_description(job)

    _LOGGER.info(
        'A template was just created at location %s', template_location)
    return None

  @staticmethod
  def _update_container_image_for_dataflow(
      beam_container_image_url, pipeline_options=None):
    # By default Dataflow pipelines use containers hosted in Dataflow GCR
    # instead of Docker Hub.
    image_suffix = beam_container_image_url.rsplit('/', 1)[1]

    # trim "RCX" as release candidate tag exists on Docker Hub but not GCR
    check_rc = image_suffix.lower().split('rc')
    if len(check_rc) == 2:
      image_suffix = image_suffix[:-2 - len(check_rc[1])]

    return (
        get_container_base_repository_from_options(pipeline_options) + '/' +
        image_suffix)

  @staticmethod
  def _apply_sdk_environment_overrides(
      proto_pipeline, sdk_overrides, pipeline_options):
    # Updates container image URLs for Dataflow.
    # For a given container image URL
    # * If a matching override has been provided that will be used.
    # * For improved performance, External Apache Beam container images that are
    #   not explicitly overridden will be
    #   updated to use GCR copies instead of directly downloading from the
    #   Docker Hub.

    current_sdk_container_image = get_container_image_from_options(
        pipeline_options)

    for environment in proto_pipeline.components.environments.values():
      docker_payload = proto_utils.parse_Bytes(
          environment.payload, beam_runner_api_pb2.DockerPayload)
      overridden = False
      new_container_image = docker_payload.container_image
      for pattern, override in sdk_overrides.items():
        new_container_image = re.sub(pattern, override, new_container_image)
        if new_container_image != docker_payload.container_image:
          overridden = True

      # Container of the current (Python) SDK is overridden separately, hence
      # not updated here.
      if (is_apache_beam_container(new_container_image) and not overridden and
          new_container_image != current_sdk_container_image):
        new_container_image = (
            DataflowApplicationClient._update_container_image_for_dataflow(
                docker_payload.container_image, pipeline_options))

      if not new_container_image:
        raise ValueError(
            'SDK Docker container image has to be a non-empty string')

      new_payload = copy(docker_payload)
      new_payload.container_image = new_container_image
      environment.payload = new_payload.SerializeToString()

  def create_job_description(self, job: Job):
    """Creates a job described by the workflow proto."""
    self._warn_if_staging_bucket_has_ttl(
        job.google_cloud_options.staging_location)
    DataflowApplicationClient._apply_sdk_environment_overrides(
        job.proto_pipeline, self._sdk_image_overrides, job.options)

    # Stage other resources for the SDK harness
    resources = self._stage_resources(job.proto_pipeline, job.options)

    # Stage proto pipeline.
    serialized_pipeline = job.proto_pipeline.SerializeToString()
    pipeline_proto_hash = hashlib.sha256(serialized_pipeline).hexdigest()

    self.stage_file_with_retry(
        job.google_cloud_options.staging_location,
        shared_names.STAGED_PIPELINE_FILENAME,
        io.BytesIO(serialized_pipeline))

    job.proto.environment = Environment(
        proto_pipeline_staged_url=FileSystems.join(
            job.google_cloud_options.staging_location,
            shared_names.STAGED_PIPELINE_FILENAME),
        packages=resources,
        options=job.options,
        environment_version=self.environment_version,
        proto_pipeline=job.proto_pipeline,
        pipeline_proto_hash=pipeline_proto_hash).proto
    _LOGGER.debug('JOB: %s', job)

  def _warn_if_staging_bucket_has_ttl(self, staging_location):
    """Warns when the staging bucket deletes objects by age."""
    if not staging_location or not staging_location.startswith('gs://'):
      return
    bucket_name, _, staging_prefix = staging_location[len('gs://'):].partition(
        '/')
    try:
      bucket = self._storage_client.get_bucket(bucket_name)
    except Exception as e:  # pylint: disable=broad-except
      _LOGGER.debug(
          'Unable to check lifecycle rules of staging bucket %s: %s',
          bucket_name,
          e)
      return
    if bucket is None:
      return
    for rule in bucket.lifecycle_rules or []:
      condition = rule.get('condition', {})
      if self._delete_rule_matches_staged_objects(rule, staging_prefix):
        _LOGGER.warning(
            'The staging bucket %s deletes objects after %s days. '
            'Long-running and streaming pipelines may fail because staged '
            'files can be deleted while they are still needed.',
            bucket_name,
            condition['age'])
        return

  @staticmethod
  def _delete_rule_matches_staged_objects(rule, staging_prefix):
    """Returns whether a lifecycle rule can delete staged objects."""
    if rule.get('action', {}).get('type') != 'Delete':
      return False
    condition = rule.get('condition', {})
    if condition.get('age') is None:
      return False
    if condition.get('isLive') is False:
      return False
    prefixes = condition.get('matchesPrefix')
    if not prefixes:
      return True
    return any(
        staging_prefix.startswith(prefix) or prefix.startswith(staging_prefix)
        for prefix in prefixes)

  @retry.with_exponential_backoff(num_retries=3, initial_delay_secs=3)
  def get_job_metrics(self, job_id) -> dataflow.JobMetrics:
    request = dataflow.GetJobMetricsRequest()
    request.job_id = job_id
    request.location = self.google_cloud_options.region
    request.project_id = self.google_cloud_options.project
    try:
      response = self._metrics_client.get_job_metrics(request)
    except exceptions.GoogleAPICallError as e:
      _LOGGER.error('HTTP status %d. Unable to query metrics', e.code)
      raise
    return response

  @retry.with_exponential_backoff(num_retries=3)
  def submit_job_description(self, job: Job) -> dataflow.Job:
    """Creates and excutes a job request."""
    request = dataflow.CreateJobRequest()
    request.project_id = self.google_cloud_options.project
    request.location = self.google_cloud_options.region
    request.job = job.proto

    try:
      response = self._jobs_client.create_job(request=request)
    except exceptions.GoogleAPICallError as e:
      _LOGGER.error(
          'HTTP status %d trying to create job'
          ' at dataflow service endpoint %s',
          e.code,
          self._jobs_client.api_endpoint)
      _LOGGER.fatal('details of server error: %s', e)
      raise

    if response.client_request_id and \
        response.client_request_id != job.proto.client_request_id:
      if self.google_cloud_options.update:
        raise DataflowJobAlreadyExistsError(
            "The job named %s with id: %s has already been updated into job "
            "id: %s and cannot be updated again." %
            (response.name, job.proto.replace_job_id, response.id))
      else:
        raise DataflowJobAlreadyExistsError(
            'There is already active job named %s with id: %s. If you want to '
            'submit a second job, try again by setting a different name using '
            '--job_name.' % (response.name, response.id))

    _LOGGER.info('Create job: %s', response)
    # The response is a Job proto with the id for the new job.
    _LOGGER.info('Created job with id: [%s]', response.id)
    _LOGGER.info('Submitted job: %s', response.id)
    _LOGGER.info(
        'To access the Dataflow monitoring console, please navigate to '
        'https://console.cloud.google.com/dataflow/jobs/%s/%s?project=%s',
        self.google_cloud_options.region,
        response.id,
        self.google_cloud_options.project)

    return response

  def modify_job_state(self, job_id, new_state) -> bool:
    """Modify the run state of the job.

    Args:
      job_id: The id of the job.
      new_state: A string representing the new desired state. It could be set to
      either 'JOB_STATE_DONE', 'JOB_STATE_CANCELLED' or 'JOB_STATE_DRAINING'.

    Returns:
      True if the job was modified successfully.
    """
    if new_state == 'JOB_STATE_DONE':
      requested_state = dataflow.JobState.JOB_STATE_DONE
    elif new_state == 'JOB_STATE_CANCELLED':
      requested_state = dataflow.JobState.JOB_STATE_CANCELLED
    elif new_state == 'JOB_STATE_DRAINING':
      requested_state = dataflow.JobState.JOB_STATE_DRAINING
    else:
      # Other states could only be set by the service.
      return False

    request = dataflow.UpdateJobRequest()
    request.job_id = job_id
    request.project_id = self.google_cloud_options.project
    request.location = self.google_cloud_options.region
    request.job = dataflow.Job(requested_state=requested_state)

    def _should_retry(exception):
      if retry.retry_on_server_errors_filter(exception):
        return True
      if (requested_state == dataflow.JobState.JOB_STATE_CANCELLED and
          isinstance(exception, exceptions.FailedPrecondition)):
        try:
          current_state = self.get_job(job_id).current_state
        except Exception as get_job_exn:  # pylint: disable=broad-except
          _LOGGER.warning(
              'Unable to fetch job %s state after FailedPrecondition on '
              'cancel; will not retry: %s',
              job_id,
              get_job_exn)
          return False
        return current_state not in _NON_RETRYABLE_FOR_CANCEL_STATES
      return False

    @retry.with_exponential_backoff(
        num_retries=10,
        initial_delay_secs=5.0,
        max_delay_secs=30.0,
        stop_after_secs=180.0,
        retry_filter=_should_retry)
    def _update_job():
      self._jobs_client.update_job(request=request)

    _update_job()
    return True

  @retry.with_exponential_backoff(
      retry_filter=retry.retry_on_server_errors_and_notfound_filter)
  def get_job(self, job_id) -> dataflow.Job:
    """Gets the job status for a submitted job.

    Args:
      job_id: A string representing the job_id for the workflow as returned
        by the create_job() request.

    Returns:
      A Job proto. See below for interesting fields.

    The Job proto returned from a get_job() request contains some interesting
    fields:
      currentState: An object representing the current state of the job. The
        string representation of the object (str() result) has the following
        possible values: JOB_STATE_UNKNONW, JOB_STATE_STOPPED,
        JOB_STATE_RUNNING, JOB_STATE_DONE, JOB_STATE_FAILED,
        JOB_STATE_CANCELLED.
      createTime: UTC time when the job was created
        (e.g. '2015-03-10T00:01:53.074Z')
      currentStateTime: UTC time for the current state of the job.
    """
    request = dataflow.GetJobRequest()
    request.job_id = job_id
    request.project_id = self.google_cloud_options.project
    request.location = self.google_cloud_options.region
    response = self._jobs_client.get_job(request)
    return response

  @retry.with_exponential_backoff(
      retry_filter=retry.retry_on_server_errors_and_notfound_filter)
  def list_messages(
      self,
      job_id,
      start_time=None,
      end_time=None,
      page_token=None,
      minimum_importance=None):
    """List messages associated with the execution of a job.

    Args:
      job_id: A string representing the job_id for the workflow as returned
        by the create_job() request.
      start_time: If specified, only messages generated after the start time
        will be returned, otherwise all messages since job started will be
        returned. The value is a string representing UTC time
        (e.g., '2015-08-18T21:03:50.644Z')
      end_time: If specified, only messages generated before the end time
        will be returned, otherwise all messages up to current time will be
        returned. The value is a string representing UTC time
        (e.g., '2015-08-18T21:03:50.644Z')
      page_token: A string to be used as next page token if the list call
        returned paginated results.
      minimum_importance: Filter for messages based on importance. The possible
        string values in increasing order of importance are: JOB_MESSAGE_DEBUG,
        JOB_MESSAGE_DETAILED, JOB_MESSAGE_BASIC, JOB_MESSAGE_WARNING,
        JOB_MESSAGE_ERROR. For example, a filter set on warning will allow only
        warnings and errors and exclude all others.

    Returns:
      A tuple consisting of a list of JobMessage instances and a
      next page token string.

    Raises:
      RuntimeError: if an unexpected value for the message_importance argument
        is used.

    The JobMessage objects returned by the call contain the following  fields:
      id: A unique string identifier for the message.
      time: A string representing the UTC time of the message
        (e.g., '2015-08-18T21:03:50.644Z')
      messageImportance: An enumeration value for the message importance. The
        value if converted to string will have the following possible values:
        JOB_MESSAGE_DEBUG, JOB_MESSAGE_DETAILED, JOB_MESSAGE_BASIC,
        JOB_MESSAGE_WARNING, JOB_MESSAGE_ERROR.
     messageText: A message string.
    """
    request = dataflow.ListJobMessagesRequest(
        job_id=job_id,
        location=self.google_cloud_options.region,
        project_id=self.google_cloud_options.project)
    if page_token is not None:
      request.page_token = page_token
    if start_time is not None:
      request.start_time = start_time
    if end_time is not None:
      request.end_time = end_time
    if minimum_importance is not None:
      if minimum_importance == 'JOB_MESSAGE_DEBUG':
        request.minimum_importance = (
            dataflow.JobMessageImportance.JOB_MESSAGE_DEBUG)
      elif minimum_importance == 'JOB_MESSAGE_DETAILED':
        request.minimum_importance = (
            dataflow.JobMessageImportance.JOB_MESSAGE_DETAILED)
      elif minimum_importance == 'JOB_MESSAGE_BASIC':
        request.minimum_importance = (
            dataflow.JobMessageImportance.JOB_MESSAGE_BASIC)
      elif minimum_importance == 'JOB_MESSAGE_WARNING':
        request.minimum_importance = (
            dataflow.JobMessageImportance.JOB_MESSAGE_WARNING)
      elif minimum_importance == 'JOB_MESSAGE_ERROR':
        request.minimum_importance = (
            dataflow.JobMessageImportance.JOB_MESSAGE_ERROR)
      else:
        raise RuntimeError(
            'Unexpected value for minimum_importance argument: %r' %
            minimum_importance)
    response = self._messages_client.list_job_messages(request=request)
    return response.job_messages, response.next_page_token

  def job_id_for_name(self, job_name):
    token = None
    while True:
      request = dataflow.ListJobsRequest(
          project_id=self.google_cloud_options.project,
          location=self.google_cloud_options.region,
          page_token=token)
      response = self._jobs_client.list_jobs(request)
      for job in response:
        if (job.name == job_name and
            job.current_state in [dataflow.JobState.JOB_STATE_RUNNING,
                                  dataflow.JobState.JOB_STATE_DRAINING]):
          return job.id
      token = response.next_page_token
      if token is None:
        raise ValueError("No running job found with name '%s'" % job_name)


class MetricUpdateTranslators(object):
  """Translators between accumulators and dataflow metric updates."""
  @staticmethod
  def translate_boolean(
      accumulator, metric_update_proto: dataflow.MetricUpdate):
    metric_update_proto.scalar = accumulator.value

  @staticmethod
  def translate_scalar_mean_int(
      accumulator, metric_update_proto: dataflow.MetricUpdate):
    if accumulator.count:
      metric_update_proto.kind = 'Mean'
      metric_update_proto.mean_sum = accumulator.sum
      metric_update_proto.mean_count = accumulator.count
    else:
      metric_update_proto.kind = None  # type: ignore

  @staticmethod
  def translate_scalar_mean_float(
      accumulator, metric_update_proto: dataflow.MetricUpdate):
    if accumulator.count:
      metric_update_proto.kind = 'Mean'
      metric_update_proto.mean_sum = accumulator.sum
      metric_update_proto.mean_count = accumulator.count
    else:
      metric_update_proto.kind = None  # type: ignore

  @staticmethod
  def translate_scalar_counter_int(
      accumulator, metric_update_proto: dataflow.MetricUpdate):
    metric_update_proto.scalar = accumulator.value

  @staticmethod
  def translate_scalar_counter_float(
      accumulator, metric_update_proto: dataflow.MetricUpdate):
    metric_update_proto.scalar = accumulator.value


class _LegacyDataflowStager(Stager):
  def __init__(self, dataflow_application_client: DataflowApplicationClient):
    super().__init__()
    self._dataflow_application_client = dataflow_application_client

  def stage_artifact(self, local_path_to_artifact, artifact_name, sha256):
    self._dataflow_application_client._gcs_file_copy(
        local_path_to_artifact, artifact_name, sha256)

  def commit_manifest(self):
    pass

  @staticmethod
  def get_sdk_package_name():
    """For internal use only; no backwards-compatibility guarantees.

          Returns the PyPI package name to be staged to Google Cloud Dataflow.
    """
    return shared_names.BEAM_PACKAGE_NAME


class Histogram(object):
  def __init__(self):
    self.firstBucketOffset = None
    self.bucketCounts = None


class DataflowJobAlreadyExistsError(retry.PermanentException):
  """A non-retryable exception that a job with the given name already exists."""
  # Inherits retry.PermanentException to avoid retry in
  # DataflowApplicationClient.submit_job_description
  pass


# TODO: Used in legacy batch worker. Move under MetricUpdateTranslators
# after Dataflow Portable Runner transition.
def translate_distribution(
    distribution_update, metric_update_proto: dataflow.MetricUpdate):
  """Translate metrics DistributionUpdate to dataflow distribution update.

  Args:
    distribution_update: Instance of DistributionData,
    DistributionInt64Accumulator or DataflowDistributionCounter.
    metric_update_proto: Used for report metrics.
  """
  dist_update_proto = Struct()
  dist_update_proto.update({"min": distribution_update.min})
  dist_update_proto.update({"max": distribution_update.max})
  dist_update_proto.update({"count": distribution_update.count})
  dist_update_proto.update({"sum": distribution_update.sum})
  # DataflowDistributionCounter needs to translate histogram
  if isinstance(distribution_update, DataflowDistributionCounter):
    histogram = Histogram()
    distribution_update.translate_to_histogram(histogram)
    dist_update_proto.update({"firstBucketOffset": histogram.firstBucketOffset})
    dist_update_proto.update({"bucketCounts": histogram.bucketCounts})
  metric_update_proto.distribution = dist_update_proto


# TODO: Used in legacy batch worker. Delete after Dataflow Portable Runner transition.
def translate_value(value, metric_update_proto: dataflow.MetricUpdate):
  metric_update_proto.scalar = value


def _get_container_image_tag():
  base_version = version.parse(beam_version.__version__).base_version
  if base_version != beam_version.__version__:
    warnings.warn(
        "A non-standard version of Beam SDK detected: %s. "
        "Dataflow runner will use container image tag %s. "
        "This use case is not supported." %
        (beam_version.__version__, base_version))
  return base_version


def get_container_base_repository_from_options(pipeline_options):
  """For internal use only; no backwards-compatibility guarantees.

    Args:
      pipeline_options (PipelineOptions): A container for pipeline options.
        May be None, in which case the default repository is returned.

    Returns:
      str: Base repository of the default Dataflow container images, without
        a trailing slash.
  """
  base_repository = None
  if pipeline_options is not None:
    base_repository = pipeline_options.view_as(
        WorkerOptions).dataflow_container_base_repository
  if base_repository:
    base_repository = base_repository.strip().rstrip('/')
  return base_repository or names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY


def get_container_image_from_options(pipeline_options):
  """For internal use only; no backwards-compatibility guarantees.

    Args:
      pipeline_options (PipelineOptions): A container for pipeline options.

    Returns:
      str: Container image for remote execution.
  """
  worker_options = pipeline_options.view_as(WorkerOptions)
  if worker_options.sdk_container_image:
    return worker_options.sdk_container_image

  # Dataflow Legacy and Portable Runner exist in different repositories.
  # Set to legacy format, override if Dataflow Portable Runner
  container_repo = get_container_base_repository_from_options(pipeline_options)
  image_name = '{repository}/beam_python{major}.{minor}_sdk'.format(
      repository=container_repo,
      major=sys.version_info[0],
      minor=sys.version_info[1])

  image_tag = _get_required_container_version()
  return image_name + ':' + image_tag


def _get_required_container_version():
  """For internal use only; no backwards-compatibility guarantees.

    Returns:
      str: The tag of worker container images in GCR that corresponds to
        current version of the SDK.
    """
  if 'dev' in beam_version.__version__:
    return names.BEAM_DEV_SDK_CONTAINER_TAG
  else:
    return _get_container_image_tag()


def get_response_encoding():
  """Encoding to use to decode HTTP response from Google APIs."""
  return 'utf8'


def _verify_interpreter_version_is_supported(pipeline_options):
  if ('%s.%s' % (sys.version_info[0], sys.version_info[1])
      in _PYTHON_VERSIONS_SUPPORTED_BY_DATAFLOW):
    return

  if 'dev' in beam_version.__version__:
    return

  debug_options = pipeline_options.view_as(DebugOptions)
  if (debug_options.experiments and
      'use_unsupported_python_version' in debug_options.experiments):
    return

  raise Exception(
      'Dataflow runner currently supports Python versions %s, got %s.%s.\n'
      'To ignore this requirement and start a job '
      'using an unsupported version of Python interpreter, pass '
      '--experiment use_unsupported_python_version pipeline option.' % (
          _PYTHON_VERSIONS_SUPPORTED_BY_DATAFLOW,
          sys.version_info[0],
          sys.version_info[1]))
