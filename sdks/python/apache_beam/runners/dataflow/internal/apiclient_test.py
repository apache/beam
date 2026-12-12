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

"""Unit tests for the apiclient module."""

# pytype: skip-file

import hashlib
import http.server
import io
import itertools
import json
import logging
import os
import sys
import threading
import time
import unittest

import mock

from apache_beam.io.filesystems import FileSystems
from apache_beam.metrics.cells import DistributionData
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.pipeline import Pipeline
from apache_beam.portability import common_urns
from apache_beam.portability.api import beam_runner_api_pb2
from apache_beam.runners.dataflow.internal import names
from apache_beam.transforms import Create
from apache_beam.transforms import DataflowDistributionCounter
from apache_beam.transforms import DoFn
from apache_beam.transforms import ParDo
from apache_beam.transforms.environments import DockerEnvironment
from apache_beam.utils import retry

# Protect against environments where apitools library is not available.
# pylint: disable=wrong-import-order, wrong-import-position, ungrouped-imports
try:
  import google.auth
  from google.api_core import exceptions as api_core_exceptions
  from google.cloud import dataflow

  from apache_beam.runners.dataflow.internal import apiclient
except ImportError:
  apiclient = None  # type: ignore
  api_core_exceptions = None  # type: ignore
  dataflow = None  # type: ignore
# pylint: enable=wrong-import-order, wrong-import-position

FAKE_PIPELINE_URL = "gs://invalid-bucket/anywhere"
_LOGGER = logging.getLogger(__name__)


@unittest.skipIf(apiclient is None, 'GCP dependencies are not installed')
class UtilTest(unittest.TestCase):
  @classmethod
  def setUpClass(cls):
    super().setUpClass()
    cls.patcher = mock.patch(
        'google.auth.default', return_value=(None, 'test_project'))
    cls.patcher.start()

  @classmethod
  def tearDownClass(cls):
    super().tearDownClass()
    cls.patcher.stop()

  @unittest.skip("Enable once BEAM-1080 is fixed.")
  def test_create_application_client(self):
    pipeline_options = PipelineOptions()
    apiclient.DataflowApplicationClient(pipeline_options)

  def test_pipeline_url(self):
    pipeline_options = PipelineOptions([
        '--subnetwork',
        '/regions/MY/subnetworks/SUBNETWORK',
        '--temp_location',
        'gs://any-location/temp'
    ])
    env = apiclient.Environment(
        [],
        pipeline_options,
        '2.0.0',  # any environment version
        FAKE_PIPELINE_URL)

    recovered_options = None
    for key in env.proto.sdk_pipeline_options.keys():
      if key == 'options':
        recovered_options = env.proto.sdk_pipeline_options[key]
        break
    else:
      self.fail(
          'No pipeline options found in %s' % env.proto.sdk_pipeline_options)

    pipeline_url = None
    for key in recovered_options.keys():
      if key == 'pipelineUrl':
        pipeline_url = recovered_options[key]
        break
    else:
      self.fail('No pipelineUrl found in %s' % recovered_options)

    self.assertEqual(pipeline_url, FAKE_PIPELINE_URL)

  def test_value_provider_options_serialization(self):
    class UserOptions(PipelineOptions):
      @classmethod
      def _add_argparse_args(cls, parser):
        parser.add_value_provider_argument('--at_vp_arg1')
        parser.add_value_provider_argument('--at_vp_arg2')

    pipeline_options = UserOptions([
        '--at_vp_arg2', 'provided', '--temp_location', 'gs://any-location/temp'
    ])
    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL)

    recovered_options = env.proto.sdk_pipeline_options['options']
    self.assertIsNone(recovered_options['at_vp_arg1'])
    self.assertEqual(recovered_options['at_vp_arg2'], 'provided')

  def test_pipeline_proto_hash(self):
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])
    proto_pipeline = beam_runner_api_pb2.Pipeline()
    proto_pipeline.components.transforms['dummy'].unique_name = 'dummy'

    expected_hash = hashlib.sha256(
        proto_pipeline.SerializeToString()).hexdigest()

    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL,
                                proto_pipeline,
                                pipeline_proto_hash=expected_hash)

    recovered_options = None
    for key in env.proto.sdk_pipeline_options.keys():
      if key == 'options':
        recovered_options = env.proto.sdk_pipeline_options[key]
        break
    else:
      self.fail('No pipeline options found')

    pipeline_proto_hash = None
    for key in recovered_options.keys():
      if key == 'pipelineProtoHash':
        pipeline_proto_hash = recovered_options[key]
        break
    else:
      self.fail('No pipelineProtoHash found')

    self.assertEqual(pipeline_proto_hash, expected_hash)

  def test_set_network(self):
    pipeline_options = PipelineOptions([
        '--network',
        'anetworkname',
        '--temp_location',
        'gs://any-location/temp'
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(env.proto.worker_pools[0].network, 'anetworkname')

  def test_set_subnetwork(self):
    pipeline_options = PipelineOptions([
        '--subnetwork',
        '/regions/MY/subnetworks/SUBNETWORK',
        '--temp_location',
        'gs://any-location/temp'
    ])

    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].subnetwork,
        '/regions/MY/subnetworks/SUBNETWORK')

  def test_flexrs_blank(self):
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])

    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.flex_resource_scheduling_goal,
        dataflow.FlexResourceSchedulingGoal.FLEXRS_UNSPECIFIED)

  def test_flexrs_cost(self):
    pipeline_options = PipelineOptions([
        '--flexrs_goal',
        'COST_OPTIMIZED',
        '--temp_location',
        'gs://any-location/temp'
    ])

    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.flex_resource_scheduling_goal,
        (dataflow.FlexResourceSchedulingGoal.FLEXRS_COST_OPTIMIZED))

  def test_flexrs_speed(self):
    pipeline_options = PipelineOptions([
        '--flexrs_goal',
        'SPEED_OPTIMIZED',
        '--temp_location',
        'gs://any-location/temp'
    ])

    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.flex_resource_scheduling_goal,
        (dataflow.FlexResourceSchedulingGoal.FLEXRS_SPEED_OPTIMIZED))

  def _verify_sdk_harness_container_images_get_set(self, pipeline_options):
    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | ParDo(DoFn())  # pylint:disable=expression-not-assigned

    test_environment = DockerEnvironment(container_image='test_default_image')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=test_environment)

    dummy_env = beam_runner_api_pb2.Environment(
        urn=common_urns.environments.DOCKER.urn,
        payload=(
            beam_runner_api_pb2.DockerPayload(
                container_image='dummy_image')).SerializeToString())
    dummy_env.capabilities.append(
        common_urns.protocols.MULTI_CORE_BUNDLE_PROCESSING.urn)
    proto_pipeline.components.environments['dummy_env_id'].CopyFrom(dummy_env)

    dummy_transform = beam_runner_api_pb2.PTransform(
        environment_id='dummy_env_id')
    proto_pipeline.components.transforms['dummy_transform_id'].CopyFrom(
        dummy_transform)

    env = apiclient.Environment(
        [],  # packages
        pipeline_options,
        '2.0.0',  # any environment version
        FAKE_PIPELINE_URL,
        proto_pipeline)
    worker_pool = env.proto.worker_pools[0]

    self.assertEqual(2, len(worker_pool.sdk_harness_container_images))
    # Only one of the environments is missing MULTI_CORE_BUNDLE_PROCESSING.
    self.assertEqual(
        1,
        sum(
            c.use_single_core_per_container
            for c in worker_pool.sdk_harness_container_images))

    env_and_image = [(item.environment_id, item.container_image)
                     for item in worker_pool.sdk_harness_container_images]
    self.assertIn(('dummy_env_id', 'dummy_image'), env_and_image)
    self.assertIn((mock.ANY, 'test_default_image'), env_and_image)

  def test_sdk_harness_container_images_get_set_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_sdk_harness_container_images_get_set(pipeline_options)

  def test_sdk_harness_container_images_get_set_prime(self):
    pipeline_options = PipelineOptions([
        '--dataflow_service_options=enable_prime',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_sdk_harness_container_images_get_set(pipeline_options)

  def _verify_sdk_harness_container_image_overrides(self, pipeline_options):
    test_environment = DockerEnvironment(
        container_image='dummy_container_image')
    proto_pipeline, _ = Pipeline().to_runner_api(
      return_context=True, default_environment=test_environment)

    # Accessing non-public method for testing.
    apiclient.DataflowApplicationClient._apply_sdk_environment_overrides(
        proto_pipeline,
        {
            '.*dummy.*': 'new_dummy_container_image',
            '.*notfound.*': 'new_dummy_container_image_2'
        },
        pipeline_options)

    self.assertIsNotNone(1, len(proto_pipeline.components.environments))
    env = list(proto_pipeline.components.environments.values())[0]

    from apache_beam.utils import proto_utils
    docker_payload = proto_utils.parse_Bytes(
        env.payload, beam_runner_api_pb2.DockerPayload)

    # Container image should be overridden by the given override.
    self.assertEqual(
        docker_payload.container_image, 'new_dummy_container_image')

  def test_sdk_harness_container_image_overrides_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_sdk_harness_container_image_overrides(pipeline_options)

  def test_sdk_harness_container_image_overrides_prime(self):
    pipeline_options = PipelineOptions([
        '--dataflow_service_options=enable_prime',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_sdk_harness_container_image_overrides(pipeline_options)

  def _verify_dataflow_container_image_override(self, pipeline_options):
    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | ParDo(DoFn())  # pylint:disable=expression-not-assigned

    dummy_env = DockerEnvironment(
        container_image='apache/beam_dummy_name:dummy_tag')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=dummy_env)

    # Accessing non-public method for testing.
    apiclient.DataflowApplicationClient._apply_sdk_environment_overrides(
        proto_pipeline, {}, pipeline_options)

    from apache_beam.utils import proto_utils
    found_override = False
    for env in proto_pipeline.components.environments.values():
      docker_payload = proto_utils.parse_Bytes(
          env.payload, beam_runner_api_pb2.DockerPayload)
      if docker_payload.container_image.startswith(
          names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY):
        found_override = True

    self.assertTrue(found_override)

  def test_dataflow_container_image_override_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_dataflow_container_image_override(pipeline_options)

  def test_dataflow_container_image_override_prime(self):
    pipeline_options = PipelineOptions([
        '--dataflow_service_options=enable_prime',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_dataflow_container_image_override(pipeline_options)

  def _verify_dataflow_container_image_override_rc(self, pipeline_options):
    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | ParDo(DoFn())  # pylint:disable=expression-not-assigned

    dummy_env = DockerEnvironment(
        container_image='apache/beam_dummy_name:2.00.0RC10')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=dummy_env)

    # Accessing non-public method for testing.
    apiclient.DataflowApplicationClient._apply_sdk_environment_overrides(
        proto_pipeline, {}, pipeline_options)

    from apache_beam.utils import proto_utils
    found_override = False
    trimed_rc = True
    for env in proto_pipeline.components.environments.values():
      docker_payload = proto_utils.parse_Bytes(
          env.payload, beam_runner_api_pb2.DockerPayload)
      if docker_payload.container_image.startswith(
          names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY):
        found_override = True
        if docker_payload.container_image.split(':')[-1] != '2.00.0':
          trimed_rc = False

    self.assertTrue(found_override)
    self.assertTrue(trimed_rc)

  def test_dataflow_container_image_override_rc(self):
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_dataflow_container_image_override_rc(pipeline_options)

  def _verify_non_apache_container_not_overridden(self, pipeline_options):
    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | ParDo(DoFn())  # pylint:disable=expression-not-assigned

    dummy_env = DockerEnvironment(
        container_image='other_org/dummy_name:dummy_tag')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=dummy_env)

    # Accessing non-public method for testing.
    apiclient.DataflowApplicationClient._apply_sdk_environment_overrides(
        proto_pipeline, {}, pipeline_options)

    self.assertIsNotNone(2, len(proto_pipeline.components.environments))

    from apache_beam.utils import proto_utils
    found_override = False
    for env in proto_pipeline.components.environments.values():
      docker_payload = proto_utils.parse_Bytes(
          env.payload, beam_runner_api_pb2.DockerPayload)
      if docker_payload.container_image.startswith(
          names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY):
        found_override = True

    self.assertFalse(found_override)

  def test_non_apache_container_not_overridden_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_non_apache_container_not_overridden(pipeline_options)

  def test_non_apache_container_not_overridden_prime(self):
    pipeline_options = PipelineOptions([
        '--dataflow_service_options=enable_prime',
        '--temp_location',
        'gs://any-location/temp'
    ])

    self._verify_non_apache_container_not_overridden(pipeline_options)

  def _verify_pipeline_sdk_not_overridden(self, pipeline_options):
    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | ParDo(DoFn())  # pylint:disable=expression-not-assigned

    proto_pipeline, _ = pipeline.to_runner_api(return_context=True)

    dummy_env = DockerEnvironment(
        container_image='dummy_prefix/dummy_name:dummy_tag')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=dummy_env)

    # Accessing non-public method for testing.
    apiclient.DataflowApplicationClient._apply_sdk_environment_overrides(
        proto_pipeline, {}, pipeline_options)

    self.assertIsNotNone(2, len(proto_pipeline.components.environments))

    from apache_beam.utils import proto_utils
    found_override = False
    for env in proto_pipeline.components.environments.values():
      docker_payload = proto_utils.parse_Bytes(
          env.payload, beam_runner_api_pb2.DockerPayload)
      if docker_payload.container_image.startswith(
          names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY):
        found_override = True

    self.assertFalse(found_override)

  def test_pipeline_sdk_not_overridden_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp',
        '--sdk_container_image=dummy_prefix/dummy_name:dummy_tag'
    ])

    self._verify_pipeline_sdk_not_overridden(pipeline_options)

  def test_pipeline_sdk_not_overridden_prime(self):
    pipeline_options = PipelineOptions([
        '--dataflow_service_options=enable_prime',
        '--temp_location',
        'gs://any-location/temp',
        '--sdk_container_image=dummy_prefix/dummy_name:dummy_tag'
    ])

    self._verify_pipeline_sdk_not_overridden(pipeline_options)

  def test_default_container_base_repository(self):
    pipeline_options = PipelineOptions(['--temp_location', 'gs://any/temp'])
    self.assertEqual(
        apiclient.get_container_base_repository_from_options(pipeline_options),
        names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY)
    self.assertEqual(
        apiclient.get_container_base_repository_from_options(None),
        names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY)
    self.assertTrue(
        apiclient.get_container_image_from_options(pipeline_options).startswith(
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY + '/beam_python'))

  def test_custom_container_base_repository(self):
    base = 'docker.example.com/my-prefix/cloud-dataflow/v1beta3'
    for value in [base, base + '/']:
      pipeline_options = PipelineOptions([
          '--temp_location',
          'gs://any/temp',
          '--dataflow_container_base_repository=' + value
      ])
      self.assertEqual(
          apiclient.get_container_base_repository_from_options(
              pipeline_options),
          base)
      self.assertEqual(
          apiclient.get_container_image_from_options(pipeline_options),
          '%s/beam_python%d.%d_sdk:%s' % (
              base,
              sys.version_info[0],
              sys.version_info[1],
              apiclient._get_required_container_version()))

  def test_sdk_container_image_takes_precedence_over_base_repository(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any/temp',
        '--dataflow_container_base_repository=docker.example.com/prefix',
        '--sdk_container_image=dummy_prefix/dummy_name:dummy_tag'
    ])
    self.assertEqual(
        apiclient.get_container_image_from_options(pipeline_options),
        'dummy_prefix/dummy_name:dummy_tag')

  def test_custom_container_base_repository_for_xlang_environments(self):
    base = 'docker.example.com/my-prefix/cloud-dataflow/v1beta3'
    pipeline_options = PipelineOptions([
        '--experiments=use_runner_v2',
        '--temp_location',
        'gs://any-location/temp',
        '--dataflow_container_base_repository=' + base
    ])
    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | ParDo(DoFn())  # pylint:disable=expression-not-assigned

    dummy_env = DockerEnvironment(
        container_image='apache/beam_java11_sdk:2.00.0rc1')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=dummy_env)

    # Accessing non-public method for testing.
    apiclient.DataflowApplicationClient._apply_sdk_environment_overrides(
        proto_pipeline, {}, pipeline_options)

    from apache_beam.utils import proto_utils
    images = [
        proto_utils.parse_Bytes(
            env.payload, beam_runner_api_pb2.DockerPayload).container_image
        for env in proto_pipeline.components.environments.values()
    ]
    self.assertIn(base + '/beam_java11_sdk:2.00.0', images)
    self.assertFalse(
        any(
            image.startswith(names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY)
            for image in images))

  def test_invalid_default_job_name(self):
    # Regexp for job names in dataflow.
    regexp = '^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$'

    job_name = apiclient.Job._build_default_job_name('invalid.-_user_n*/ame')
    self.assertRegex(job_name, regexp)

    job_name = apiclient.Job._build_default_job_name(
        'invalid-extremely-long.username_that_shouldbeshortened_or_is_invalid')
    self.assertRegex(job_name, regexp)

  def test_default_job_name(self):
    job_name = apiclient.Job.default_job_name(None)
    regexp = 'beamapp-.*-[0-9]{10}-[0-9]{6}-[a-z0-9]{8}$'
    self.assertRegex(job_name, regexp)

  def test_translate_distribution_using_accumulator(self):
    metric_update = dataflow.MetricUpdate()
    accumulator = mock.Mock()
    accumulator.min = 1
    accumulator.max = 15
    accumulator.sum = 16
    accumulator.count = 2
    apiclient.translate_distribution(accumulator, metric_update)
    self.assertEqual(metric_update.distribution['min'], accumulator.min)
    self.assertEqual(metric_update.distribution['max'], accumulator.max)
    self.assertEqual(metric_update.distribution['sum'], accumulator.sum)
    self.assertEqual(metric_update.distribution['count'], accumulator.count)

  def test_translate_distribution_using_distribution_data(self):
    metric_update = dataflow.MetricUpdate()
    distribution_update = DistributionData(16, 2, 1, 15)
    apiclient.translate_distribution(distribution_update, metric_update)
    self.assertEqual(metric_update.distribution['min'], distribution_update.min)
    self.assertEqual(metric_update.distribution['max'], distribution_update.max)
    self.assertEqual(metric_update.distribution['sum'], distribution_update.sum)
    self.assertEqual(
        metric_update.distribution['count'], distribution_update.count)

  def test_translate_distribution_using_dataflow_distribution_counter(self):
    counter_update = DataflowDistributionCounter()
    counter_update.add_input(1)
    counter_update.add_input(3)
    metric_proto = dataflow.MetricUpdate()
    apiclient.translate_distribution(counter_update, metric_proto)
    histogram = mock.Mock(firstBucketOffset=None, bucketCounts=None)
    counter_update.translate_to_histogram(histogram)
    self.assertEqual(metric_proto.distribution['min'], counter_update.min)
    self.assertEqual(metric_proto.distribution['max'], counter_update.max)
    self.assertEqual(metric_proto.distribution['sum'], counter_update.sum)
    self.assertEqual(metric_proto.distribution['count'], counter_update.count)
    self.assertEqual(
        metric_proto.distribution['firstBucketOffset'],
        histogram.firstBucketOffset)
    self.assertEqual(
        metric_proto.distribution['bucketCounts'], histogram.bucketCounts)

  def test_translate_means(self):
    metric_update = dataflow.MetricUpdate()
    accumulator = mock.Mock()
    accumulator.sum = 16
    accumulator.count = 2
    apiclient.MetricUpdateTranslators.translate_scalar_mean_int(
        accumulator, metric_update)
    self.assertEqual(metric_update.mean_sum, accumulator.sum)
    self.assertEqual(metric_update.mean_count, accumulator.count)

    accumulator.sum = 16.0
    accumulator.count = 2
    apiclient.MetricUpdateTranslators.translate_scalar_mean_float(
        accumulator, metric_update)
    self.assertEqual(metric_update.mean_sum, accumulator.sum)
    self.assertEqual(metric_update.mean_count, accumulator.count)

  def test_translate_means_using_distribution_accumulator(self):
    # This is the special case for MeanByteCount.
    # Which is reported over the FnAPI as a beam distribution,
    # and to the service as a MetricUpdate IntegerMean.
    metric_update = dataflow.MetricUpdate()
    accumulator = mock.Mock()
    accumulator.min = 7
    accumulator.max = 9
    accumulator.sum = 16
    accumulator.count = 2
    apiclient.MetricUpdateTranslators.translate_scalar_mean_int(
        accumulator, metric_update)
    self.assertEqual(metric_update.mean_sum, accumulator.sum)
    self.assertEqual(metric_update.mean_count, accumulator.count)

    accumulator.sum = 16.0
    accumulator.count = 2
    apiclient.MetricUpdateTranslators.translate_scalar_mean_float(
        accumulator, metric_update)
    self.assertEqual(metric_update.mean_sum, accumulator.sum)
    self.assertEqual(metric_update.mean_count, accumulator.count)

  def test_default_ip_configuration(self):
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])
    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].ip_configuration,
        dataflow.WorkerIPAddressConfiguration.WORKER_IP_UNSPECIFIED)

  def test_public_ip_configuration(self):
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp', '--use_public_ips'])
    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].ip_configuration,
        dataflow.WorkerIPAddressConfiguration.WORKER_IP_PUBLIC)

  def test_private_ip_configuration(self):
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp', '--no_use_public_ips'])
    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].ip_configuration,
        dataflow.WorkerIPAddressConfiguration.WORKER_IP_PRIVATE)

  def test_number_of_worker_harness_threads(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any-location/temp',
        '--number_of_worker_harness_threads',
        '2'
    ])
    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL)
    self.assertEqual(env.proto.worker_pools[0].num_threads_per_worker, 2)

  def test_disk_provisioning_options(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any-location/temp',
        '--disk_provisioned_iops',
        '4000',
        '--disk_provisioned_throughput_mibps',
        '200'
    ])
    env = apiclient.Environment([],
                                pipeline_options,
                                '2.0.0',
                                FAKE_PIPELINE_URL)
    self.assertEqual(env.proto.worker_pools[0].disk_provisioned_iops, 4000)
    self.assertEqual(
        env.proto.worker_pools[0].disk_provisioned_throughput_mibps, 200)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_harness_override_absent_with_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any-location/temp',
        '--streaming',
        '--experiments=use_runner_v2'
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    if env.proto.experiments:
      for experiment in env.proto.experiments:
        self.assertNotIn('runner_harness_container_image=', experiment)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_custom_harness_override_present_with_runner_v2(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any-location/temp',
        '--streaming',
        '--experiments=runner_harness_container_image=fake_image',
        '--experiments=use_runner_v2',
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        1,
        len([
            x for x in env.proto.experiments
            if x.startswith('runner_harness_container_image=')
        ]))
    self.assertIn(
        'runner_harness_container_image=fake_image', env.proto.experiments)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0.dev')
  def test_pinned_worker_harness_image_tag_used_in_dev_sdk(self):
    # streaming, fnapi pipeline.
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp', '--streaming'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image,
        (
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY +
            '/beam_python%d.%d_sdk:%s' % (
                sys.version_info[0],
                sys.version_info[1],
                names.BEAM_DEV_SDK_CONTAINER_TAG)))

    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image,
        (
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY +
            '/beam_python%d.%d_sdk:%s' % (
                sys.version_info[0],
                sys.version_info[1],
                names.BEAM_DEV_SDK_CONTAINER_TAG)))

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_worker_harness_image_tag_matches_released_sdk_version(self):
    # streaming, fnapi pipeline.
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp', '--streaming'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image,
        (
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY +
            '/beam_python%d.%d_sdk:2.2.0' %
            (sys.version_info[0], sys.version_info[1])))

    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image,
        (
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY +
            '/beam_python%d.%d_sdk:2.2.0' %
            (sys.version_info[0], sys.version_info[1])))

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0.rc1')
  def test_worker_harness_image_tag_matches_base_sdk_version_of_an_rc(self):
    # streaming, fnapi pipeline.
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp', '--streaming'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image,
        (
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY +
            '/beam_python%d.%d_sdk:2.2.0' %
            (sys.version_info[0], sys.version_info[1])))

    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image,
        (
            names.DATAFLOW_CONTAINER_IMAGE_REPOSITORY +
            '/beam_python%d.%d_sdk:2.2.0' %
            (sys.version_info[0], sys.version_info[1])))

  def test_worker_harness_override_takes_precedence_over_sdk_defaults(self):
    # streaming, fnapi pipeline.
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any-location/temp',
        '--streaming',
        '--sdk_container_image=some:image'
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image, 'some:image')
    # batch, legacy pipeline.
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://any-location/temp',
        '--sdk_container_image=some:image'
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.worker_pools[0].worker_harness_container_image, 'some:image')

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.Job.'
      'job_id_for_name',
      return_value='test_id')
  def test_transform_name_mapping(self, mock_job):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--update',
        '--transform_name_mapping',
        '{\"from\":\"to\"}'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertIsNotNone(job.proto.transform_name_mapping)

  def test_created_from_snapshot_id(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--create_from_snapshot',
        'test_snapshot_id'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertEqual('test_snapshot_id', job.proto.created_from_snapshot_id)

  def test_labels(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertEqual(job.proto.labels, {})

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--label',
        'key1=value1',
        '--label',
        'key2',
        '--label',
        'key3=value3',
        '--labels',
        'key4=value4',
        '--labels',
        'key5'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertEqual(5, len(job.proto.labels))
    self.assertTrue('key1' in job.proto.labels.keys())
    self.assertEqual('value1', job.proto.labels['key1'])
    self.assertTrue('key2' in job.proto.labels.keys())
    self.assertEqual('', job.proto.labels['key2'])
    self.assertTrue('key3' in job.proto.labels.keys())
    self.assertEqual('value3', job.proto.labels['key3'])
    self.assertTrue('key4' in job.proto.labels.keys())
    self.assertEqual('value4', job.proto.labels['key4'])
    self.assertTrue('key5' in job.proto.labels.keys())
    self.assertEqual('', job.proto.labels['key5'])

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--labels',
        '{ "name": "wrench", "mass": "1_3kg", "count": "3" }'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertEqual(3, len(job.proto.labels))
    self.assertTrue('name' in job.proto.labels.keys())
    self.assertEqual('wrench', job.proto.labels['name'])
    self.assertTrue('mass' in job.proto.labels.keys())
    self.assertEqual('1_3kg', job.proto.labels['mass'])
    self.assertTrue('count' in job.proto.labels.keys())
    self.assertEqual('3', job.proto.labels['count'])

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp'
    ])
    pipeline_options.view_as(GoogleCloudOptions).labels = {
        "name": "wrench", "mass": "1_3kg", "count": "3"
    }
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertEqual(3, len(job.proto.labels))
    self.assertTrue('name' in job.proto.labels.keys())
    self.assertEqual('wrench', job.proto.labels['name'])
    self.assertTrue('mass' in job.proto.labels.keys())
    self.assertEqual('1_3kg', job.proto.labels['mass'])
    self.assertTrue('count' in job.proto.labels.keys())
    self.assertEqual('3', job.proto.labels['count'])

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp'
    ])
    pipeline_options.view_as(
        GoogleCloudOptions
    ).labels = '{ "name": "wrench", "mass": "1_3kg", "count": "3" }'
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertEqual(3, len(job.proto.labels))
    self.assertTrue('name' in job.proto.labels.keys())
    self.assertEqual('wrench', job.proto.labels['name'])
    self.assertTrue('mass' in job.proto.labels.keys())
    self.assertEqual('1_3kg', job.proto.labels['mass'])
    self.assertTrue('count' in job.proto.labels.keys())
    self.assertEqual('3', job.proto.labels['count'])

  def test_experiment_use_multiple_sdk_containers(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--experiments',
        'beam_fn_api'
    ])
    environment = apiclient.Environment([],
                                        pipeline_options,
                                        '1',
                                        FAKE_PIPELINE_URL)
    self.assertIn('use_multiple_sdk_containers', environment.proto.experiments)

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--experiments',
        'beam_fn_api',
        '--experiments',
        'use_multiple_sdk_containers'
    ])
    environment = apiclient.Environment([],
                                        pipeline_options,
                                        '1',
                                        FAKE_PIPELINE_URL)
    self.assertIn('use_multiple_sdk_containers', environment.proto.experiments)

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--experiments',
        'beam_fn_api',
        '--experiments',
        'no_use_multiple_sdk_containers'
    ])
    environment = apiclient.Environment([],
                                        pipeline_options,
                                        '1',
                                        FAKE_PIPELINE_URL)
    self.assertNotIn(
        'use_multiple_sdk_containers', environment.proto.experiments)

  # Note: We mock Python to 3.11 here. Keep this mocked version aligned with a
  # version in _PYTHON_VERSIONS_SUPPORTED_BY_DATAFLOW to prevent test failures
  # on release (non-dev) builds.
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (3, 11))
  def test_get_python_sdk_name(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--experiments',
        'beam_fn_api',
        '--experiments',
        'use_multiple_sdk_containers'
    ])
    environment = apiclient.Environment([],
                                        pipeline_options,
                                        '1',
                                        FAKE_PIPELINE_URL)
    self.assertEqual(
        'Apache Beam Python 3.11 SDK', environment._get_python_sdk_name())

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (2, 7))
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_interpreter_version_check_fails_py27(self):
    pipeline_options = PipelineOptions([])
    self.assertRaises(
        Exception,
        apiclient._verify_interpreter_version_is_supported,
        pipeline_options)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (3, 0, 0))
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0.dev')
  def test_interpreter_version_check_passes_on_dev_sdks(self):
    pipeline_options = PipelineOptions([])
    apiclient._verify_interpreter_version_is_supported(pipeline_options)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (3, 0, 0))
  def test_interpreter_version_check_passes_with_experiment(self):
    pipeline_options = PipelineOptions(
        ["--experiment=use_unsupported_python_version"])
    apiclient._verify_interpreter_version_is_supported(pipeline_options)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (3, 10, 0))
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_interpreter_version_check_fails_py310(self):
    pipeline_options = PipelineOptions([])
    self.assertRaises(
        Exception,
        apiclient._verify_interpreter_version_is_supported,
        pipeline_options)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (3, 11, 4))
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_interpreter_version_check_passes_py311(self):
    pipeline_options = PipelineOptions([])
    apiclient._verify_interpreter_version_is_supported(pipeline_options)

  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.sys.version_info',
      (3, 15, 0))
  @mock.patch(
      'apache_beam.runners.dataflow.internal.apiclient.'
      'beam_version.__version__',
      '2.2.0')
  def test_interpreter_version_check_fails_on_not_yet_supported_version(self):
    pipeline_options = PipelineOptions([])
    self.assertRaises(
        Exception,
        apiclient._verify_interpreter_version_is_supported,
        pipeline_options)

  def test_get_response_encoding(self):
    encoding = apiclient.get_response_encoding()

    assert encoding == 'utf8'

  def test_graph_is_uploaded(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--experiments',
        'beam_fn_api',
        '--experiments',
        'upload_graph'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    pipeline_options.view_as(GoogleCloudOptions).no_auth = True
    client = apiclient.DataflowApplicationClient(pipeline_options)
    with mock.patch.object(client, 'stage_file', side_effect=None):
      with mock.patch.object(client, 'create_job_description',
                             side_effect=None):
        with mock.patch.object(client,
                               'submit_job_description',
                               side_effect=None):
          client.create_job(job)
          client.stage_file.assert_called_once_with(
              mock.ANY,
              "dataflow_graph.json",
              mock.ANY,
              'application/octet-stream',
              None)
          client.create_job_description.assert_called_once()

  def test_create_job_returns_existing_job(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    self.assertTrue(job.proto.client_request_id)  # asserts non-empty string
    pipeline_options.view_as(GoogleCloudOptions).no_auth = True
    client = apiclient.DataflowApplicationClient(pipeline_options)

    response = dataflow.Job()
    # different client_id_request from `job`
    response.client_request_id = "20210821081910123456-1234"
    response.name = 'test_job_name'
    response.id = '2021-08-19_21_18_43-9756917246311111021'

    with mock.patch.object(client._jobs_client,
                           'create_job',
                           side_effect=[response]):
      with mock.patch.object(client, 'create_job_description',
                             side_effect=None):
        with self.assertRaises(
            apiclient.DataflowJobAlreadyExistsError) as context:
          client.create_job(job)

        self.assertEqual(
            str(context.exception),
            'There is already active job named %s with id: %s. If you want to '
            'submit a second job, try again by setting a different name using '
            '--job_name.' % ('test_job_name', response.id))

  def test_update_job_returns_existing_job(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--region',
        'us-central1',
        '--update',
    ])
    replace_job_id = '2021-08-21_00_00_01-6081497447916622336'
    with mock.patch('apache_beam.runners.dataflow.internal.apiclient.Job.'
                    'job_id_for_name',
                    return_value=replace_job_id) as job_id_for_name_mock:
      job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    job_id_for_name_mock.assert_called_once()

    self.assertTrue(job.proto.client_request_id)  # asserts non-empty string

    pipeline_options.view_as(GoogleCloudOptions).no_auth = True
    client = apiclient.DataflowApplicationClient(pipeline_options)

    response = dataflow.Job()
    # different clientRequestId from `job`
    response.client_request_id = "20210821083254123456-1234"
    response.name = 'test_job_name'
    response.id = '2021-08-19_21_29_07-5725551945600207770'

    with mock.patch.object(client, 'create_job_description', side_effect=None):
      with mock.patch.object(client._jobs_client,
                             'create_job',
                             side_effect=[response]):

        with self.assertRaises(
            apiclient.DataflowJobAlreadyExistsError) as context:
          client.create_job(job)

      self.assertEqual(
          str(context.exception),
          'The job named %s with id: %s has already been updated into job '
          'id: %s and cannot be updated again.' %
          ('test_job_name', replace_job_id, response.id))

  def test_template_file_generation_with_upload_graph(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
        '--experiments',
        'upload_graph',
        '--template_location',
        'gs://test-location/template'
    ])
    job = apiclient.Job(pipeline_options, beam_runner_api_pb2.Pipeline())
    job.proto.steps.append(dataflow.Step(name='test_step_name'))

    pipeline_options.view_as(GoogleCloudOptions).no_auth = True
    client = apiclient.DataflowApplicationClient(pipeline_options)
    with mock.patch.object(client, 'stage_file', side_effect=None):
      with mock.patch.object(client, 'create_job_description',
                             side_effect=None):
        with mock.patch.object(client,
                               'submit_job_description',
                               side_effect=None):
          client.create_job(job)

          client.stage_file.assert_has_calls([
              mock.call(
                  mock.ANY,
                  'dataflow_graph.json',
                  mock.ANY,
                  'application/octet-stream',
                  None),
              mock.call(
                  mock.ANY,
                  'template',
                  mock.ANY,
                  'application/octet-stream',
                  None)
          ])
          client.create_job_description.assert_called_once()
          # template is generated, but job should not be submitted to the
          # service.
          client.submit_job_description.assert_not_called()

          template_filename = client.stage_file.call_args_list[-1][0][1]
          self.assertTrue('template' in template_filename)
          template_content = client.stage_file.call_args_list[-1][0][2].read(
          ).decode('utf-8')
          template_obj = json.loads(template_content)
          self.assertFalse(template_obj.get('steps'))
          self.assertTrue(template_obj['stepsLocation'])

  def _client_header_of_a_request(self):
    """Sends one Dataflow request to a local server and returns the header
    that names the client (x-goog-api-client)."""
    received = []

    class Handler(http.server.BaseHTTPRequestHandler):
      def do_GET(self):
        received.append(self.headers.get('x-goog-api-client'))
        body = b'{}'
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

      def log_message(self, *args):
        pass

    server = http.server.HTTPServer(('localhost', 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
      pipeline_options = PipelineOptions([
          '--dataflow_endpoint=http://localhost:%d' % server.server_port,
          '--no_auth',
          '--project=project',
          '--region=region',
          '--temp_location=gs://any-location/temp'
      ])
      apiclient.DataflowApplicationClient(pipeline_options).get_job('job')
    finally:
      server.shutdown()
      server.server_close()
    return received[0]

  @mock.patch.dict(os.environ, {'CLAUDECODE': '1'}, clear=True)
  def test_client_header_names_ai_agent(self):
    self.assertTrue(
        self._client_header_of_a_request().startswith(
            'agent-name/claude_code gl-python/'))

  @mock.patch.dict(os.environ, {}, clear=True)
  def test_client_header_without_ai_agent(self):
    self.assertNotIn('agent-name/', self._client_header_of_a_request())

  @mock.patch.dict(
      os.environ, {'GOOGLE_CLOUD_UNIVERSE_DOMAIN': 'custom-universe.com'})
  def test_dataflow_endpoint_clean(self):
    # An explicit endpoint is cleaned and passed as an api_endpoint override to
    # every Dataflow client, regardless of GOOGLE_CLOUD_UNIVERSE_DOMAIN.
    endpoints_and_expectations = [
        # (input_endpoint, expected_endpoint, expected_transport)
        ('https://dataflow.googleapis.com/', 'dataflow.googleapis.com', None),
        ('https://dataflow.googleapis.com   ', 'dataflow.googleapis.com', None),
        ('dataflow.googleapis.com/', 'dataflow.googleapis.com', None),
        ('https://dataflow.example.com/', 'dataflow.example.com', None),
        ('https://dataflow.example.com   ', 'dataflow.example.com', None),
        ('dataflow.example.com/', 'dataflow.example.com', None),
        ('http://localhost:8080/', 'http://localhost:8080', 'rest'),
        ('localhost:8080/', 'localhost:8080', 'rest'),
    ]

    for input_ep, expected_ep, expected_transport in endpoints_and_expectations:
      pipeline_options = PipelineOptions([
          '--project',
          'test-project',
          '--temp_location',
          'gs://test-location/temp',
          '--dataflow_endpoint',
          input_ep,
          '--no_auth',
      ])
      with mock.patch('apache_beam.runners.dataflow.internal.apiclient.dataflow'
                      '.JobsV1Beta3Client') as mock_jobs, \
          mock.patch('apache_beam.runners.dataflow.internal.apiclient.dataflow'
                     '.MessagesV1Beta3Client') as mock_messages, \
          mock.patch('apache_beam.runners.dataflow.internal.apiclient.dataflow'
                     '.MetricsV1Beta3Client') as mock_metrics:
        apiclient.DataflowApplicationClient(pipeline_options)
        for mock_client in (mock_jobs, mock_messages, mock_metrics):
          mock_client.assert_called_once()
          called_kwargs = mock_client.call_args.kwargs
          client_opts = called_kwargs.get('client_options')
          self.assertIsNotNone(client_opts)
          self.assertEqual(client_opts.api_endpoint, expected_ep)
          self.assertEqual(called_kwargs.get('transport'), expected_transport)

  @mock.patch.dict(
      os.environ,
      {
          # Pin mTLS off so endpoint resolution doesn't depend on the host.
          'GOOGLE_API_USE_CLIENT_CERTIFICATE': 'false',
          'GOOGLE_API_USE_MTLS_ENDPOINT': 'never',
      })
  def test_dataflow_endpoint_unset_uses_client_library_default(self):
    # Without an explicit endpoint, no api_endpoint override is passed, so the
    # client library resolves the endpoint and honors
    # GOOGLE_CLOUD_UNIVERSE_DOMAIN.
    pipeline_options = PipelineOptions([
        '--project',
        'test-project',
        '--temp_location',
        'gs://test-location/temp',
        '--no_auth',
    ])
    self.assertEqual(
        pipeline_options.view_as(GoogleCloudOptions).dataflow_endpoint, '')

    def resolved_endpoints():
      client = apiclient.DataflowApplicationClient(pipeline_options)
      return {
          c.api_endpoint
          for c in (
              client._jobs_client, client._messages_client,
              client._metrics_client)
      }

    os.environ.pop('GOOGLE_CLOUD_UNIVERSE_DOMAIN', None)
    self.assertEqual(resolved_endpoints(), {'dataflow.googleapis.com'})

    os.environ['GOOGLE_CLOUD_UNIVERSE_DOMAIN'] = 'custom-universe.com'
    self.assertEqual(resolved_endpoints(), {'dataflow.custom-universe.com'})

  def test_stage_resources(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://test-location/temp',
        '--staging_location',
        'gs://test-location/staging',
        '--no_auth'
    ])
    pipeline = beam_runner_api_pb2.Pipeline(
        components=beam_runner_api_pb2.Components(
            environments={
                'env1': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/foo1').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/bar1').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/baz').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/renamed1',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed1').SerializeToString())
                    ]),
                'env2': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/foo2').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/bar2').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/baz').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/renamed2',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed2').SerializeToString())
                    ])
            }))
    client = apiclient.DataflowApplicationClient(pipeline_options)
    with mock.patch.object(apiclient.DataflowApplicationClient,
                           '_compute_sha256',
                           side_effect=lambda path: 'hash' + path):
      with mock.patch.object(apiclient._LegacyDataflowStager,
                             'stage_job_resources') as mock_stager:
        client._stage_resources(pipeline, pipeline_options)
    mock_stager.assert_called_once_with(
        [('/tmp/foo1', 'foo1', 'hash/tmp/foo1'),
         ('/tmp/bar1', 'bar1', 'hash/tmp/bar1'),
         ('/tmp/baz', 'baz1', 'hash/tmp/baz'),
         ('/tmp/renamed1', 'renamed1', 'abcdefg'),
         ('/tmp/foo2', 'foo2', 'hash/tmp/foo2'),
         ('/tmp/bar2', 'bar2', 'hash/tmp/bar2')],
        staging_location='gs://test-location/staging')

    pipeline_expected = beam_runner_api_pb2.Pipeline(
        components=beam_runner_api_pb2.Components(
            environments={
                'env1': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/foo1',
                                sha256='hash/tmp/foo1').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/bar1',
                                sha256='hash/tmp/bar1').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/baz1',
                                sha256='hash/tmp/baz').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/renamed1',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed1').SerializeToString())
                    ]),
                'env2': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/foo2',
                                sha256='hash/tmp/foo2').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/bar2',
                                sha256='hash/tmp/bar2').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/baz1',
                                sha256='hash/tmp/baz').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/renamed1',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed2').SerializeToString())
                    ])
            }))
    self.assertEqual(pipeline, pipeline_expected)

  def _client_with_staging_bucket(self, lifecycle_rules):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://test-location/temp',
        '--staging_location',
        'gs://test-location/staging',
        '--no_auth'
    ])
    client = apiclient.DataflowApplicationClient(pipeline_options)
    bucket = mock.Mock()
    bucket.lifecycle_rules = lifecycle_rules
    client._storage_client = mock.Mock()
    client._storage_client.get_bucket.return_value = bucket
    return client

  def test_warns_when_staging_bucket_deletes_objects_by_age(self):
    rule = {'action': {'type': 'Delete'}, 'condition': {'age': 7}}
    client = self._client_with_staging_bucket([rule])

    with self.assertLogs(apiclient._LOGGER, level='WARNING') as logs:
      client._warn_if_staging_bucket_has_ttl('gs://test-location/staging')

    self.assertIn('test-location', logs.output[0])
    self.assertIn('7 days', logs.output[0])

  def test_no_warning_when_staging_bucket_deletes_by_other_conditions(self):
    rule = {'action': {'type': 'Delete'}, 'condition': {'numNewerVersions': 3}}
    client = self._client_with_staging_bucket([rule])

    with mock.patch.object(apiclient._LOGGER, 'warning') as warning:
      client._warn_if_staging_bucket_has_ttl('gs://test-location/staging')

    warning.assert_not_called()

  def test_no_warning_when_rule_only_deletes_noncurrent_versions(self):
    condition = {'age': 7, 'isLive': False}
    rule = {'action': {'type': 'Delete'}, 'condition': condition}
    client = self._client_with_staging_bucket([rule])

    with mock.patch.object(apiclient._LOGGER, 'warning') as warning:
      client._warn_if_staging_bucket_has_ttl('gs://test-location/staging')

    warning.assert_not_called()

  def test_no_warning_when_delete_rule_matches_other_prefixes(self):
    condition = {'age': 7, 'matchesPrefix': ['temp/', 'tmp/']}
    rule = {'action': {'type': 'Delete'}, 'condition': condition}
    client = self._client_with_staging_bucket([rule])

    with mock.patch.object(apiclient._LOGGER, 'warning') as warning:
      client._warn_if_staging_bucket_has_ttl('gs://test-location/staging')

    warning.assert_not_called()

  def test_warns_when_delete_rule_matches_staging_prefix(self):
    condition = {'age': 7, 'matchesPrefix': ['other/', 'staging/']}
    rule = {'action': {'type': 'Delete'}, 'condition': condition}
    client = self._client_with_staging_bucket([rule])

    with self.assertLogs(apiclient._LOGGER, level='WARNING') as logs:
      client._warn_if_staging_bucket_has_ttl(
          'gs://test-location/staging/job.123')

    self.assertIn('7 days', logs.output[0])

  def test_no_warning_when_staging_bucket_has_no_lifecycle_rules(self):
    client = self._client_with_staging_bucket([])

    with mock.patch.object(apiclient._LOGGER, 'warning') as warning:
      client._warn_if_staging_bucket_has_ttl('gs://test-location/staging')

    warning.assert_not_called()

  def test_no_warning_for_local_staging_location(self):
    client = self._client_with_staging_bucket([])

    client._warn_if_staging_bucket_has_ttl('/tmp/staging')

    client._storage_client.get_bucket.assert_not_called()

  def test_staging_bucket_check_does_not_fail_job_submission(self):
    client = self._client_with_staging_bucket([])
    client._storage_client.get_bucket.side_effect = Exception('no access')

    with mock.patch.object(apiclient._LOGGER, 'warning') as warning:
      client._warn_if_staging_bucket_has_ttl('gs://test-location/staging')

    warning.assert_not_called()

  def _stage_resources_for(self, environments):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://test-location/temp',
        '--staging_location',
        'gs://test-location/staging',
        '--no_auth'
    ])

    def artifact(path, staged_name, sha256):
      return beam_runner_api_pb2.ArtifactInformation(
          type_urn=common_urns.artifact_types.FILE.urn,
          type_payload=beam_runner_api_pb2.ArtifactFilePayload(
              path=path, sha256=sha256).SerializeToString(),
          role_urn=common_urns.artifact_roles.STAGING_TO.urn,
          role_payload=beam_runner_api_pb2.ArtifactStagingToRolePayload(
              staged_name=staged_name).SerializeToString())

    pipeline = beam_runner_api_pb2.Pipeline(
        components=beam_runner_api_pb2.Components(
            environments={
                env_id: beam_runner_api_pb2.Environment(
                    dependencies=[artifact(*dep) for dep in deps])
                for env_id, deps in environments.items()
            }))
    client = apiclient.DataflowApplicationClient(pipeline_options)
    with mock.patch.object(apiclient._LegacyDataflowStager,
                           'stage_job_resources') as mock_stager:
      client._stage_resources(pipeline, pipeline_options)
    staged = mock_stager.call_args[0][0]
    deps = {
        env_id: [(
            beam_runner_api_pb2.ArtifactUrlPayload.FromString(
                d.type_payload).url,
            beam_runner_api_pb2.ArtifactUrlPayload.FromString(
                d.type_payload).sha256,
            beam_runner_api_pb2.ArtifactStagingToRolePayload.FromString(
                d.role_payload).staged_name) for d in env.dependencies]
        for env_id, env in pipeline.components.environments.items()
    }
    return staged, deps

  def test_stage_resources_same_name_different_content(self):
    # Two environments each stage their own requirements.txt (e.g. the main
    # pipeline and a Beam YAML pythonPackage provider).  The second must not
    # overwrite the first, and both keep staged_name=requirements.txt so the
    # SDK container still finds the file.
    staged, deps = self._stage_resources_for({
        'env1': [('/tmp/a/requirements.txt', 'requirements.txt', 'aaaa')],
        'env2': [('/tmp/b/requirements.txt', 'requirements.txt', 'bbbb'),
                 ('/tmp/b/pkg.tar.gz', 'pkg.tar.gz', 'cccc')],
    })
    self.assertEqual(
        staged,
        [('/tmp/a/requirements.txt', 'requirements.txt', 'aaaa'),
         ('/tmp/b/requirements.txt', 'requirements-bbbb.txt', 'bbbb'),
         ('/tmp/b/pkg.tar.gz', 'pkg.tar.gz', 'cccc')])
    self.assertEqual(
        deps['env1'],
        [(
            'gs://test-location/staging/requirements.txt',
            'aaaa',
            'requirements.txt')])
    self.assertEqual(
        deps['env2'],
        [(
            'gs://test-location/staging/requirements-bbbb.txt',
            'bbbb',
            'requirements.txt'),
         ('gs://test-location/staging/pkg.tar.gz', 'cccc', 'pkg.tar.gz')])

  def test_stage_resources_same_content_keeps_staged_name(self):
    # Identical bytes are uploaded once, but each environment keeps the
    # worker-local name it asked for: role_payload is never rewritten.
    staged, deps = self._stage_resources_for({
        'env1': [('/tmp/a/requirements.txt', 'requirements.txt', 'same')],
        'env2': [('/tmp/b/requirements.txt', 'requirements.txt', 'same'),
                 ('/tmp/b/other.txt', 'other.txt', 'same')],
        'env3': [('/tmp/c/requirements.txt', 'requirements.txt', 'diff')],
        'env4': [('/tmp/d/requirements.txt', 'requirements.txt', 'diff')],
    })
    self.assertEqual(
        staged,
        [('/tmp/a/requirements.txt', 'requirements.txt', 'same'),
         ('/tmp/c/requirements.txt', 'requirements-diff.txt', 'diff')])
    self.assertEqual(
        deps['env2'],
        [(
            'gs://test-location/staging/requirements.txt',
            'same',
            'requirements.txt'),
         ('gs://test-location/staging/requirements.txt', 'same', 'other.txt')])
    # env4 reuses env3's renamed object but still asks for requirements.txt.
    self.assertEqual(
        deps['env4'],
        [(
            'gs://test-location/staging/requirements-diff.txt',
            'diff',
            'requirements.txt')])

  def test_set_dataflow_service_option(self):
    pipeline_options = PipelineOptions([
        '--dataflow_service_option',
        'whizz=bang',
        '--temp_location',
        'gs://any-location/temp'
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(env.proto.service_options, ['whizz=bang'])

  def test_enable_hot_key_logging(self):
    # Tests that the enable_hot_key_logging is not set by default.
    pipeline_options = PipelineOptions(
        ['--temp_location', 'gs://any-location/temp'])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.debug_options,
        dataflow.DebugOptions(enable_hot_key_logging=False))

    # Now test that it is set when given.
    pipeline_options = PipelineOptions([
        '--enable_hot_key_logging', '--temp_location', 'gs://any-location/temp'
    ])
    env = apiclient.Environment(
        [],  #packages
        pipeline_options,
        '2.0.0',  #any environment version
        FAKE_PIPELINE_URL)
    self.assertEqual(
        env.proto.debug_options,
        dataflow.DebugOptions(enable_hot_key_logging=True))

  def _mock_uncached_copy(self, staging_root, src, sha256, dst_name=None):
    sha_prefix = sha256[0:2]
    gcs_cache_path = FileSystems.join(
        staging_root,
        apiclient.DataflowApplicationClient._GCS_CACHE_PREFIX,
        sha_prefix,
        sha256)

    if not dst_name:
      _, dst_name = os.path.split(src)
    return [
        mock.call.gcs_exists(gcs_cache_path),
        mock.call.gcs_upload(src, gcs_cache_path),
        mock.call.gcs_gcs_copy(
            source_file_names=[gcs_cache_path],
            destination_file_names=[f'gs://test-location/staging/{dst_name}'])
    ]

  def _mock_cached_copy(self, staging_root, src, sha256, dst_name=None):
    uncached = self._mock_uncached_copy(staging_root, src, sha256, dst_name)
    uncached.pop(1)
    return uncached

  def test_stage_artifacts_with_caching(self):
    pipeline_options = PipelineOptions([
        '--temp_location',
        'gs://test-location/temp',
        '--staging_location',
        'gs://test-location/staging',
        '--no_auth',
        '--enable_artifact_caching'
    ])
    pipeline = beam_runner_api_pb2.Pipeline(
        components=beam_runner_api_pb2.Components(
            environments={
                'env1': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/foo1',
                                sha256='abcd').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/bar1',
                                sha256='defg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(path='/tmp/baz', sha256='hijk'
                                                ).SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/renamed1',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed1').SerializeToString())
                    ]),
                'env2': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/foo2',
                                sha256='lmno').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/bar2',
                                sha256='pqrs').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(path='/tmp/baz', sha256='tuv'
                                                ).SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.FILE.urn,
                            type_payload=beam_runner_api_pb2.
                            ArtifactFilePayload(
                                path='/tmp/renamed2',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed2').SerializeToString())
                    ])
            }))
    client = apiclient.DataflowApplicationClient(pipeline_options)
    staging_root = 'gs://test-location/staging'

    # every other artifact already exists
    n = [0]

    def exists_return_value(*args):
      n[0] += 1
      return n[0] % 2 == 0

    with mock.patch.object(FileSystems,
                           'exists',
                           side_effect=exists_return_value) as mock_gcs_exists:
      with mock.patch.object(apiclient.DataflowApplicationClient,
                             '_uncached_gcs_file_copy') as mock_gcs_copy:
        with mock.patch.object(FileSystems, 'copy') as mock_gcs_gcs_copy:

          manager = mock.Mock()
          manager.attach_mock(mock_gcs_exists, 'gcs_exists')
          manager.attach_mock(mock_gcs_copy, 'gcs_upload')
          manager.attach_mock(mock_gcs_gcs_copy, 'gcs_gcs_copy')

          client._stage_resources(pipeline, pipeline_options)
          expected_calls = list(
              itertools.chain.from_iterable([
                  self._mock_uncached_copy(staging_root, '/tmp/foo1', 'abcd'),
                  self._mock_cached_copy(staging_root, '/tmp/bar1', 'defg'),
                  self._mock_uncached_copy(
                      staging_root, '/tmp/baz', 'hijk', 'baz1'),
                  self._mock_cached_copy(
                      staging_root, '/tmp/renamed1', 'abcdefg'),
                  self._mock_uncached_copy(staging_root, '/tmp/foo2', 'lmno'),
                  self._mock_cached_copy(staging_root, '/tmp/bar2', 'pqrs'),
              ]))
          assert manager.mock_calls == expected_calls

    pipeline_expected = beam_runner_api_pb2.Pipeline(
        components=beam_runner_api_pb2.Components(
            environments={
                'env1': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/foo1',
                                sha256='abcd').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/bar1',
                                sha256='defg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/baz1',
                                sha256='hijk').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz1').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/renamed1',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed1').SerializeToString())
                    ]),
                'env2': beam_runner_api_pb2.Environment(
                    dependencies=[
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/foo2',
                                sha256='lmno').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='foo2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/bar2',
                                sha256='pqrs').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='bar2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/baz1',
                                sha256='tuv').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='baz2').SerializeToString()),
                        beam_runner_api_pb2.ArtifactInformation(
                            type_urn=common_urns.artifact_types.URL.urn,
                            type_payload=beam_runner_api_pb2.ArtifactUrlPayload(
                                url='gs://test-location/staging/renamed1',
                                sha256='abcdefg').SerializeToString(),
                            role_urn=common_urns.artifact_roles.STAGING_TO.urn,
                            role_payload=beam_runner_api_pb2.
                            ArtifactStagingToRolePayload(
                                staged_name='renamed2').SerializeToString())
                    ])
            }))
    self.assertEqual(pipeline, pipeline_expected)

  def test_stage_file_with_retry(self):
    def effect(self, *args, **kwargs):
      nonlocal count
      count += 1
      # Fail the first two calls and succeed afterward
      if count <= 2:
        raise Exception("This exception is raised for testing purpose.")

    class Unseekable(io.IOBase):
      def seekable(self):
        return False

    pipeline_options = PipelineOptions([
        '--project',
        'test_project',
        '--job_name',
        'test_job_name',
        '--temp_location',
        'gs://test-location/temp',
    ])
    pipeline_options.view_as(GoogleCloudOptions).no_auth = True
    client = apiclient.DataflowApplicationClient(pipeline_options)

    with mock.patch.object(client, 'stage_file') as mock_stage_file:
      mock_stage_file.side_effect = effect

      with mock.patch.object(time, 'sleep') as mock_sleep:
        with mock.patch("builtins.open",
                        mock.mock_open(read_data="data")) as mock_file_open:
          count = 0
          # calling with a file name
          client.stage_file_with_retry(
              "/to", "new_name", "/from/old_name", total_size=4)
          self.assertEqual(mock_stage_file.call_count, 3)
          self.assertEqual(mock_sleep.call_count, 2)
          self.assertEqual(mock_file_open.call_count, 3)

          count = 0
          mock_stage_file.reset_mock()
          mock_sleep.reset_mock()
          mock_file_open.reset_mock()

          # calling with a seekable stream
          client.stage_file_with_retry(
              "/to", "new_name", io.BytesIO(b'test'), total_size=4)
          self.assertEqual(mock_stage_file.call_count, 3)
          self.assertEqual(mock_sleep.call_count, 2)
          # no open() is called if a stream is provided
          mock_file_open.assert_not_called()

          count = 0
          mock_sleep.reset_mock()
          mock_file_open.reset_mock()
          mock_stage_file.reset_mock()

          # calling with an unseekable stream
          self.assertRaises(
              retry.PermanentException,
              client.stage_file_with_retry,
              "/to",
              "new_name",
              Unseekable(),
              total_size=4)
          # Unseekable streams are staged once. If staging fails, no retries are
          # attempted.
          self.assertEqual(mock_stage_file.call_count, 1)
          mock_sleep.assert_not_called()
          mock_file_open.assert_not_called()

          count = 0
          mock_sleep.reset_mock()
          mock_file_open.reset_mock()
          mock_stage_file.reset_mock()

          # calling with something else
          self.assertRaises(
              retry.PermanentException,
              client.stage_file_with_retry,
              "/to",
              "new_name",
              object(),
              total_size=4)
          # No staging will be called for wrong arg type
          mock_stage_file.assert_not_called()
          mock_sleep.assert_not_called()
          mock_file_open.assert_not_called()

  def test_modify_job_state_retries_failed_precondition_by_job_state(self):
    pipeline_options = PipelineOptions([
        '--project',
        'test-project',
        '--region',
        'us-central1',
        '--temp_location',
        'gs://test-location/temp',
    ])
    pipeline_options.view_as(GoogleCloudOptions).no_auth = True
    client = apiclient.DataflowApplicationClient(pipeline_options)

    # Cancel retries FailedPrecondition while job is still non-terminal,
    # regardless of error wording.
    for retryable_state in (
        dataflow.JobState.JOB_STATE_PENDING,
        dataflow.JobState.JOB_STATE_RUNNING,
        dataflow.JobState.JOB_STATE_UNKNOWN,
    ):
      with mock.patch.object(
          client._jobs_client,
          'update_job',
          side_effect=[
              api_core_exceptions.FailedPrecondition('transient error'),
              mock.MagicMock(),
          ]) as mock_update, mock.patch.object(
              client,
              'get_job',
              return_value=dataflow.Job(current_state=retryable_state)
          ) as mock_get_job, mock.patch.object(time, 'sleep') as mock_sleep:
        self.assertTrue(
            client.modify_job_state('job-123', 'JOB_STATE_CANCELLED'))
        self.assertEqual(mock_update.call_count, 2)
        self.assertEqual(mock_get_job.call_count, 1)
        self.assertEqual(mock_sleep.call_count, 1)

    # Cancel does not retry FailedPrecondition once the job is already
    # terminal, cancelling, or cleaning up resources.
    for non_retryable_state in (
        dataflow.JobState.JOB_STATE_DONE,
        dataflow.JobState.JOB_STATE_FAILED,
        dataflow.JobState.JOB_STATE_CANCELLED,
        dataflow.JobState.JOB_STATE_CANCELLING,
        dataflow.JobState.JOB_STATE_RESOURCE_CLEANING_UP,
    ):
      with mock.patch.object(
          client._jobs_client,
          'update_job',
          side_effect=api_core_exceptions.FailedPrecondition(
              'already terminal')) as mock_update, mock.patch.object(
                  client,
                  'get_job',
                  return_value=dataflow.Job(current_state=non_retryable_state)
              ) as mock_get_job, mock.patch.object(time, 'sleep') as mock_sleep:
        with self.assertRaises(api_core_exceptions.FailedPrecondition):
          client.modify_job_state('job-123', 'JOB_STATE_CANCELLED')
        self.assertEqual(mock_update.call_count, 1)
        self.assertEqual(mock_get_job.call_count, 1)
        mock_sleep.assert_not_called()

    # Non-cancel transitions (e.g. draining a batch job) fail immediately
    # without polling get_job or retrying FailedPrecondition.
    with mock.patch.object(
        client._jobs_client,
        'update_job',
        side_effect=api_core_exceptions.FailedPrecondition(
            'drain not supported')) as mock_update, mock.patch.object(
                client, 'get_job') as mock_get_job, mock.patch.object(
                    time, 'sleep') as mock_sleep:
      with self.assertRaises(api_core_exceptions.FailedPrecondition):
        client.modify_job_state('job-123', 'JOB_STATE_DRAINING')
      self.assertEqual(mock_update.call_count, 1)
      mock_get_job.assert_not_called()
      mock_sleep.assert_not_called()

    # If get_job fails while inspecting state, propagate the original
    # FailedPrecondition without retrying.
    with mock.patch.object(
        client._jobs_client,
        'update_job',
        side_effect=api_core_exceptions.FailedPrecondition(
            'cancel rejected')) as mock_update, mock.patch.object(
                client,
                'get_job',
                side_effect=RuntimeError('get_job failed')
            ) as mock_get_job, mock.patch.object(time, 'sleep') as mock_sleep:
      with self.assertRaises(api_core_exceptions.FailedPrecondition):
        client.modify_job_state('job-123', 'JOB_STATE_CANCELLED')
      self.assertEqual(mock_update.call_count, 1)
      self.assertEqual(mock_get_job.call_count, 1)
      mock_sleep.assert_not_called()


if __name__ == '__main__':
  unittest.main()
