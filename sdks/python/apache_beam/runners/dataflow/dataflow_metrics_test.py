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

"""
Tests corresponding to the DataflowRunner implementation of MetricsResult,
the DataflowMetrics class.
"""

# pytype: skip-file
# pylint: skip-file

import types
import unittest

import mock
from google.protobuf import json_format

from apache_beam import DoFn
from apache_beam import ParDo
from apache_beam.metrics.cells import DistributionData
from apache_beam.metrics.cells import DistributionResult
from apache_beam.metrics.execution import MetricKey
from apache_beam.metrics.execution import MetricResult
from apache_beam.metrics.metricbase import MetricName
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.pipeline import Pipeline
from apache_beam.runners.dataflow import dataflow_metrics
from apache_beam.testing import metric_result_matchers
from apache_beam.testing.metric_result_matchers import MetricResultMatcher
from apache_beam.transforms import Create
from apache_beam.transforms.environments import DockerEnvironment

# Protect against environments where apitools library is not available.
# pylint: disable=wrong-import-order, wrong-import-position
try:
  from google.cloud import dataflow

  from apache_beam.runners.dataflow.internal import apiclient
except ImportError:
  apiclient = None  # type: ignore
  dataflow = None  # type: ignore
# pylint: enable=wrong-import-order, wrong-import-position


class TestDataflowMetrics(unittest.TestCase):

  # TODO(https://github.com/apache/beam/issues/19258): Write a dump tool to
  # generate this fake data, or somehow make this easier to maintain.
  ONLY_COUNTERS_LIST = {
      "metrics": [
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn",
                      "step": "s2",
                      "tentative": "true"
                  },
                  "name": "words",
                  "origin": "user"
              },
              "scalar": 26185,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn", "step": "s2"
                  },
                  "name": "words",
                  "origin": "user"
              },
              "scalar": 26181,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn",
                      "step": "s2",
                      "tentative": "true"
                  },
                  "name": "empty_lines",
                  "origin": "user"
              },
              "scalar": 1080,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn", "step": "s2"
                  },
                  "name": "empty_lines",
                  "origin": "user"
              },
              "scalar": 1080,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
      ]
  }
  STRUCTURED_COUNTER_LIST = {
      "metrics": [
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn",
                      "step": "s2",
                      "tentative": "true"
                  },
                  "name": "word_lengths",
                  "origin": "user"
              },
              "scalar": 109475,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn", "step": "s2"
                  },
                  "name": "word_lengths",
                  "origin": "user"
              },
              "scalar": 109475,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn",
                      "step": "s2",
                      "tentative": "true"
                  },
                  "name": "word_length_dist",
                  "origin": "user"
              },
              "scalar": None,
              "distribution": {
                  "min": 2,
                  "max": 16,
                  "count": 2,
                  "mean": 9,
                  "sum": 18,
              },
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "namespace": "__main__.WordExtractingDoFn", "step": "s2"
                  },
                  "name": "word_length_dist",
                  "origin": "user"
              },
              "scalar": None,
              "distribution": {
                  "min": 2,
                  "max": 16,
                  "count": 2,
                  "mean": 9,
                  "sum": 18,
              },
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
      ]
  }
  SYSTEM_COUNTERS_LIST = {
      "metrics": [
          # ElementCount
          {
              "name": {
                  "context": {
                      "original_name": "ToIsmRecordForMultimap-out0-ElementCount",
                      "output_user_name": "ToIsmRecordForMultimap-out0"
                  },
                  "name": "ElementCount",
                  "origin": "dataflow/v1b3"
              },
              "scalar": 42.0,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "original_name": "ToIsmRecordForMultimap-out0-ElementCount",
                      "output_user_name": "ToIsmRecordForMultimap-out0",
                      "tentative": "true"
                  },
                  "name": "ElementCount",
                  "origin": "dataflow/v1b3"
              },
              "scalar": 42.0,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          # MeanByteCount
          {
              "name": {
                  "context": {
                      "original_name": "Read-out0-MeanByteCount",
                      "output_user_name": "GroupByKey/Read-out0"
                  },
                  "name": "MeanByteCount",
                  "origin": "dataflow/v1b3"
              },
              "scalar": 31.0,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "original_name": "Read-out0-MeanByteCount",
                      "output_user_name": "GroupByKey/Read-out0",
                      "tentative": "true"
                  },
                  "name": "MeanByteCount",
                  "origin": "dataflow/v1b3"
              },
              "scalar": 31.0,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          # ExecutionTime
          {
              "name": {
                  "context": {
                      "step": "write/Write/Write"
                  },
                  "name": "ExecutionTime_ProcessElement",
                  "origin": "dataflow/v1b3"
              },
              "scalar": 1000.0,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
          {
              "name": {
                  "context": {
                      "step": "write/Write/Write", "tentative": "true"
                  },
                  "name": "ExecutionTime_ProcessElement",
                  "origin": "dataflow/v1b3"
              },
              "scalar": 1000.0,
              "updateTime": "2017-03-22T18:47:06.402Z"
          },
      ]
  }

  def setup_mock_client_result(self, counter_list=None):
    mock_client = mock.Mock()
    mock_query_result = dataflow.JobMetrics()
    json_format.ParseDict(counter_list, mock_query_result._pb)
    mock_client.get_job_metrics.return_value = mock_query_result
    mock_job_result = mock.Mock()
    mock_job_result.job_id.return_value = 1
    mock_job_result.is_in_terminal_state.return_value = False
    return mock_client, mock_job_result

  def test_populate_metrics_with_missing_tentative_or_committed(self):
    response = types.SimpleNamespace(
        metrics=[
            types.SimpleNamespace(
                name=types.SimpleNamespace(
                    origin='user',
                    name='tentative_only',
                    context={
                        'namespace': 'my_ns', 'tentative': 'true'
                    },
                ),
                scalar=42,
                distribution=None,
            ),
            types.SimpleNamespace(
                name=types.SimpleNamespace(
                    origin='user',
                    name='committed_only',
                    context={'namespace': 'my_ns'},
                ),
                scalar=7,
                distribution=None,
            ),
        ])
    result = []

    dataflow_metrics.DataflowMetrics()._populate_metrics(
        response, result, user_metrics=True)

    self.assertEqual(
        result,
        [
            MetricResult(
                MetricKey('', MetricName('my_ns', 'tentative_only')),
                attempted=42,
                committed=None),
            MetricResult(
                MetricKey('', MetricName('my_ns', 'committed_only')),
                attempted=None,
                committed=7),
        ])

  def test_metric_type_uses_committed_when_attempted_is_missing(self):
    key = MetricKey('', MetricName('my_ns', 'committed_only'))
    counter = MetricResult(key, attempted=None, committed=7)
    distribution = MetricResult(
        key,
        attempted=None,
        committed=DistributionResult(DistributionData(10, 2, 3, 7)))

    self.assertTrue(dataflow_metrics.DataflowMetrics._is_counter(counter))
    self.assertFalse(dataflow_metrics.DataflowMetrics._is_distribution(counter))
    self.assertTrue(
        dataflow_metrics.DataflowMetrics._is_distribution(distribution))
    self.assertFalse(dataflow_metrics.DataflowMetrics._is_counter(distribution))

  @unittest.skipIf(apiclient is None, 'GCP dependencies are not installed')
  def test_cache_functions(self):
    mock_client, mock_job_result = self.setup_mock_client_result(
        self.STRUCTURED_COUNTER_LIST)
    dm = dataflow_metrics.DataflowMetrics(mock_client, mock_job_result)

    # At first creation, we should always query dataflow.
    self.assertTrue(dm._cached_metrics is None)

    # Right after querying, we still query again.
    dm.query()
    self.assertTrue(dm._cached_metrics is None)

    # The job has ended. The query should not run again after this.
    mock_job_result.is_in_terminal_state.return_value = True
    dm.query()
    self.assertTrue(dm._cached_metrics)

  @unittest.skipIf(apiclient is None, 'GCP dependencies are not installed')
  def test_query_structured_metrics(self):
    mock_client, mock_job_result = self.setup_mock_client_result(
        self.STRUCTURED_COUNTER_LIST)
    dm = dataflow_metrics.DataflowMetrics(mock_client, mock_job_result)
    dm._translate_step_name = types.MethodType(lambda self, x: 'split', dm)
    query_result = dm.query()
    expected_counters = [
        MetricResult(
            MetricKey(
                'split',
                MetricName('__main__.WordExtractingDoFn', 'word_lengths'),
            ),
            109475,
            109475),
    ]
    self.assertEqual(query_result['counters'], expected_counters)

    filtered_result = dm.query(names=['word_lengths'])
    self.assertEqual(filtered_result['counters'], expected_counters)
    self.assertEqual(filtered_result['distributions'], [])
    self.assertEqual(dm.query(names=['not_a_metric'])['counters'], [])

    expected_distributions = [
        MetricResult(
            MetricKey(
                'split',
                MetricName('__main__.WordExtractingDoFn', 'word_length_dist'),
            ),
            DistributionResult(DistributionData(18, 2, 2, 16)),
            DistributionResult(DistributionData(18, 2, 2, 16))),
    ]
    self.assertEqual(query_result['distributions'], expected_distributions)

  @unittest.skipIf(apiclient is None, 'GCP dependencies are not installed')
  def test_translate_portable_job_step_name(self):
    mock_client, mock_job_result = self.setup_mock_client_result(
        self.ONLY_COUNTERS_LIST)

    pipeline_options = PipelineOptions([
        '--experiments=use_portable_job_submission',
        '--temp_location=gs://any-location/temp',
        '--project=dummy_project',
    ])

    pipeline = Pipeline(options=pipeline_options)
    pipeline | Create([1, 2, 3]) | 'MyTestParDo' >> ParDo(DoFn())  # pylint:disable=expression-not-assigned

    test_environment = DockerEnvironment(container_image='test_default_image')
    proto_pipeline, _ = pipeline.to_runner_api(
        return_context=True, default_environment=test_environment)

    job = apiclient.Job(pipeline_options, proto_pipeline)
    dm = dataflow_metrics.DataflowMetrics(mock_client, mock_job_result, job)
    self.assertEqual(
        'MyTestParDo',
        dm._translate_step_name('ref_AppliedPTransform_MyTestParDo_14'))

  @unittest.skipIf(apiclient is None, 'GCP dependencies are not installed')
  def test_query_counters(self):
    mock_client, mock_job_result = self.setup_mock_client_result(
        self.ONLY_COUNTERS_LIST)
    dm = dataflow_metrics.DataflowMetrics(mock_client, mock_job_result)
    dm._translate_step_name = types.MethodType(lambda self, x: 'split', dm)
    query_result = dm.query()
    expected_counters = [
        MetricResult(
            MetricKey(
                'split',
                MetricName('__main__.WordExtractingDoFn', 'empty_lines')),
            1080,
            1080),
        MetricResult(
            MetricKey(
                'split', MetricName('__main__.WordExtractingDoFn', 'words')),
            26181,
            26185),
    ]
    self.assertEqual(
        sorted(query_result['counters'], key=lambda x: x.key.metric.name),
        sorted(expected_counters, key=lambda x: x.key.metric.name))

  @unittest.skipIf(apiclient is None, 'GCP dependencies are not installed')
  def test_system_counters_set_labels_and_step_name(self):
    mock_client, mock_job_result = self.setup_mock_client_result(
        self.SYSTEM_COUNTERS_LIST)
    test_object = dataflow_metrics.DataflowMetrics(mock_client, mock_job_result)
    all_metrics = test_object.all_metrics()

    print(all_metrics)

    matchers = [
        MetricResultMatcher(
            name='ElementCount',
            labels={
                'original_name': 'ToIsmRecordForMultimap-out0-ElementCount',
                'output_user_name': 'ToIsmRecordForMultimap-out0'
            },
            attempted=42.0,
            committed=42.0),
        MetricResultMatcher(
            name='MeanByteCount',
            labels={
                'original_name': 'Read-out0-MeanByteCount',
                'output_user_name': 'GroupByKey/Read-out0'
            },
            attempted=31.0,
            committed=31.0),
        MetricResultMatcher(
            name='ExecutionTime_ProcessElement',
            step='write/Write/Write',
            attempted=1000.0,
            committed=1000.0)
    ]
    errors = metric_result_matchers.verify_all(all_metrics, matchers)
    self.assertFalse(errors, errors)


if __name__ == '__main__':
  unittest.main()
