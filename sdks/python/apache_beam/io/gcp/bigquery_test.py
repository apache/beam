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

"""Unit tests for BigQuery sources and sinks."""
# pytype: skip-file

import datetime
import decimal
import gc
import io
import json
import logging
import os
import pickle
import re
import secrets
import time
import unittest
import uuid

import fastavro
import hamcrest as hc
import mock
import pytest
import pytz
import requests
from parameterized import param
from parameterized import parameterized

import apache_beam as beam
from apache_beam.internal import pickler
from apache_beam.internal.gcp.json_value import to_json_value
from apache_beam.io.filebasedsink_test import _TestCaseWithTempDirCleanUp
from apache_beam.io.filesystems import FileSystems
from apache_beam.io.gcp import bigquery as beam_bq
from apache_beam.io.gcp import bigquery_tools
from apache_beam.io.gcp import gce_metadata_util
from apache_beam.io.gcp.bigquery import MAX_INSERT_RETRIES
from apache_beam.io.gcp.bigquery import ReadFromBigQuery
from apache_beam.io.gcp.bigquery import TableRowJsonCoder
from apache_beam.io.gcp.bigquery import WriteToBigQuery
from apache_beam.io.gcp.bigquery import _StreamToBigQuery
from apache_beam.io.gcp.bigquery_read_internal import _BigQueryReadSplit
from apache_beam.io.gcp.bigquery_read_internal import _JsonToDictCoder
from apache_beam.io.gcp.bigquery_read_internal import _PassThroughThenCleanupTempDatasets
from apache_beam.io.gcp.bigquery_read_internal import bigquery_export_destination_uri
from apache_beam.io.gcp.bigquery_tools import JSON_COMPLIANCE_ERROR
from apache_beam.io.gcp.bigquery_tools import BigQueryWrapper
from apache_beam.io.gcp.bigquery_tools import RetryStrategy
from apache_beam.io.gcp.gcsfilesystem import GCSFileSystem
from apache_beam.io.gcp.internal.clients import bigquery
from apache_beam.io.gcp.pubsub import ReadFromPubSub
from apache_beam.io.gcp.tests import utils
from apache_beam.io.gcp.tests.bigquery_matcher import BigqueryFullResultMatcher
from apache_beam.io.gcp.tests.bigquery_matcher import BigqueryFullResultStreamingMatcher
from apache_beam.io.gcp.tests.bigquery_matcher import BigQueryTableMatcher
from apache_beam.metrics.metric import Lineage
from apache_beam.options import value_provider
from apache_beam.options.pipeline_options import BigQueryOptions
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.options.value_provider import RuntimeValueProvider
from apache_beam.options.value_provider import StaticValueProvider
from apache_beam.runners.dataflow.test_dataflow_runner import TestDataflowRunner
from apache_beam.runners.runner import PipelineState
from apache_beam.testing import test_utils
from apache_beam.testing.pipeline_verifiers import PipelineStateMatcher
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms.display import DisplayData
from apache_beam.transforms.display_test import DisplayDataItemMatcher

# Protect against environments where bigquery library is not available.
# pylint: disable=wrong-import-order, wrong-import-position, ungrouped-imports

try:
  from apitools.base.py.exceptions import HttpError
  from apitools.base.py.exceptions import HttpForbiddenError
  from google.api_core import exceptions
  from google.cloud import bigquery as gcp_bigquery
  from google.cloud import bigquery_storage_v1 as bq_storage

  from apache_beam.io.gcp.internal.clients.bigquery import bigquery_v2_client
except ImportError:
  gcp_bigquery = None
  bq_storage = None
  HttpError = None
  HttpForbiddenError = None
  exceptions = None
# pylint: enable=wrong-import-order, wrong-import-position, ungrouped-imports

_LOGGER = logging.getLogger(__name__)

_ELEMENTS = [
    {
        'name': 'beam', 'language': 'py'
    },
    {
        'name': 'beam', 'language': 'java'
    },
    {
        'name': 'beam', 'language': 'go'
    },
    {
        'name': 'flink', 'language': 'java'
    },
    {
        'name': 'flink', 'language': 'scala'
    },
    {
        'name': 'spark', 'language': 'scala'
    },
    {
        'name': 'spark', 'language': 'py'
    },
    {
        'name': 'spark', 'language': 'scala'
    },
    {
        'name': 'beam', 'foundation': 'apache'
    },
    {
        'name': 'flink', 'foundation': 'apache'
    },
    {
        'name': 'spark', 'foundation': 'apache'
    },
]


def _load_or_default(filename):
  try:
    with open(filename) as f:
      return json.load(f)
  except:  # pylint: disable=bare-except
    return {}


@unittest.skipIf(
    HttpError is None or gcp_bigquery is None,
    'GCP dependencies are not installed')
class TestTableRowJsonCoder(unittest.TestCase):
  def test_row_as_table_row(self):
    schema_definition = [('s', 'STRING'), ('i', 'INTEGER'), ('f', 'FLOAT'),
                         ('b', 'BOOLEAN'), ('n', 'NUMERIC'), ('r', 'RECORD'),
                         ('g', 'GEOGRAPHY')]
    data_definition = [
        'abc',
        123,
        123.456,
        True,
        decimal.Decimal('987654321.987654321'), {
            'a': 'b'
        },
        'LINESTRING(1 2, 3 4, 5 6, 7 8)'
    ]
    str_def = (
        '{"s": "abc", '
        '"i": 123, '
        '"f": 123.456, '
        '"b": true, '
        '"n": "987654321.987654321", '
        '"r": {"a": "b"}, '
        '"g": "LINESTRING(1 2, 3 4, 5 6, 7 8)"}')
    schema = bigquery.TableSchema(
        fields=[
            bigquery.TableFieldSchema(name=k, type=v)
            for k, v in schema_definition
        ])
    coder = TableRowJsonCoder(table_schema=schema)

    def value_or_decimal_to_json(val):
      if isinstance(val, decimal.Decimal):
        return to_json_value(str(val))
      else:
        return to_json_value(val)

    test_row = bigquery.TableRow(
        f=[
            bigquery.TableCell(v=value_or_decimal_to_json(e))
            for e in data_definition
        ])

    self.assertEqual(str_def, coder.encode(test_row))
    self.assertEqual(test_row, coder.decode(coder.encode(test_row)))
    # A coder without schema can still decode.
    self.assertEqual(
        test_row, TableRowJsonCoder().decode(coder.encode(test_row)))

  def test_row_and_no_schema(self):
    coder = TableRowJsonCoder()
    test_row = bigquery.TableRow(
        f=[
            bigquery.TableCell(v=to_json_value(e))
            for e in ['abc', 123, 123.456, True]
        ])
    with self.assertRaisesRegex(AttributeError,
                                r'^The TableRowJsonCoder requires'):
      coder.encode(test_row)

  def json_compliance_exception(self, value):
    with self.assertRaisesRegex(ValueError, re.escape(JSON_COMPLIANCE_ERROR)):
      schema_definition = [('f', 'FLOAT')]
      schema = bigquery.TableSchema(
          fields=[
              bigquery.TableFieldSchema(name=k, type=v)
              for k, v in schema_definition
          ])
      coder = TableRowJsonCoder(table_schema=schema)
      test_row = bigquery.TableRow(
          f=[bigquery.TableCell(v=to_json_value(value))])
      coder.encode(test_row)

  def test_invalid_json_nan(self):
    self.json_compliance_exception(float('nan'))

  def test_invalid_json_inf(self):
    self.json_compliance_exception(float('inf'))

  def test_invalid_json_neg_inf(self):
    self.json_compliance_exception(float('-inf'))


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class TestJsonToDictCoder(unittest.TestCase):
  @staticmethod
  def _make_schema(fields):
    def _fill_schema(fields):
      for field in fields:
        table_field = bigquery.TableFieldSchema()
        table_field.name, table_field.type, table_field.mode, nested_fields, \
          = field
        if nested_fields:
          table_field.fields = list(_fill_schema(nested_fields))
        yield table_field

    schema = bigquery.TableSchema()
    schema.fields = list(_fill_schema(fields))
    return schema

  def test_coder_is_pickable(self):
    try:
      schema = self._make_schema([
          (
              'record',
              'RECORD',
              'NULLABLE', [
                  ('float', 'FLOAT', 'NULLABLE', []),
              ]),
          ('integer', 'INTEGER', 'NULLABLE', []),
      ])
      coder = _JsonToDictCoder(schema)
      pickler.loads(pickler.dumps(coder))
    except pickle.PicklingError:
      self.fail('{} is not pickable'.format(coder.__class__.__name__))

  def test_values_are_converted(self):
    input_row = b'{"float": "10.5", "string": "abc"}'
    expected_row = {'float': 10.5, 'string': 'abc'}
    schema = self._make_schema([('float', 'FLOAT', 'NULLABLE', []),
                                ('string', 'STRING', 'NULLABLE', [])])
    coder = _JsonToDictCoder(schema)

    actual = coder.decode(input_row)
    self.assertEqual(expected_row, actual)

  def test_null_fields_are_preserved(self):
    input_row = b'{"float": "10.5"}'
    expected_row = {'float': 10.5, 'string': None}
    schema = self._make_schema([('float', 'FLOAT', 'NULLABLE', []),
                                ('string', 'STRING', 'NULLABLE', [])])
    coder = _JsonToDictCoder(schema)

    actual = coder.decode(input_row)
    self.assertEqual(expected_row, actual)

  def test_record_field_is_properly_converted(self):
    input_row = b'{"record": {"float": "55.5"}, "integer": 10}'
    expected_row = {'record': {'float': 55.5}, 'integer': 10}
    schema = self._make_schema([
        (
            'record',
            'RECORD',
            'NULLABLE', [
                ('float', 'FLOAT', 'NULLABLE', []),
            ]),
        ('integer', 'INTEGER', 'NULLABLE', []),
    ])
    coder = _JsonToDictCoder(schema)

    actual = coder.decode(input_row)
    self.assertEqual(expected_row, actual)

  def test_record_and_repeatable_field_is_properly_converted(self):
    input_row = b'{"record": [{"float": "55.5"}, {"float": "65.5"}], ' \
                b'"integer": 10}'
    expected_row = {'record': [{'float': 55.5}, {'float': 65.5}], 'integer': 10}
    schema = self._make_schema([
        (
            'record',
            'RECORD',
            'REPEATED', [
                ('float', 'FLOAT', 'NULLABLE', []),
            ]),
        ('integer', 'INTEGER', 'NULLABLE', []),
    ])
    coder = _JsonToDictCoder(schema)

    actual = coder.decode(input_row)
    self.assertEqual(expected_row, actual)

  def test_repeatable_field_is_properly_converted(self):
    input_row = b'{"repeated": ["55.5", "65.5"], "integer": "10"}'
    expected_row = {'repeated': [55.5, 65.5], 'integer': 10}
    schema = self._make_schema([
        ('repeated', 'FLOAT', 'REPEATED', []),
        ('integer', 'INTEGER', 'NULLABLE', []),
    ])
    coder = _JsonToDictCoder(schema)

    actual = coder.decode(input_row)
    self.assertEqual(expected_row, actual)


class _FakeGcsIO:
  """In-memory GcsIO double for exercising GCSFileSystem end-to-end."""
  def __init__(self, initial_blobs=None):
    self.blobs = dict(initial_blobs or {})
    self.events = []

  def write_blob(self, path, data):
    self.blobs[path] = data
    self.events.append(('export', path))

  def exists(self, path):
    return path in self.blobs

  def _status(self, path):
    if path not in self.blobs:
      raise FileNotFoundError(path)
    return {'size': len(self.blobs[path]), 'updated': 0.0}

  def list_files(self, prefix, with_metadata=False):
    for uri, data in sorted(self.blobs.items()):
      if uri.startswith(prefix):
        if with_metadata:
          yield uri, (len(data), 0.0)
        else:
          yield uri, len(data)

  def open(self, path, mode='r', mime_type='application/octet-stream'):
    if path not in self.blobs:
      raise FileNotFoundError(path)
    self.events.append(('open', path))
    return io.BytesIO(self.blobs[path])

  def delete(self, path, recursive=False):
    if recursive:
      for uri in [k for k in list(self.blobs) if k.startswith(path)]:
        del self.blobs[uri]
        self.events.append(('delete', uri))
    elif path in self.blobs:
      del self.blobs[path]
      self.events.append(('delete', path))

  def delete_batch(self, paths):
    results = []
    for path in paths:
      if path in self.blobs:
        del self.blobs[path]
        self.events.append(('delete', path))
      results.append((path, None))
    return results


@unittest.skipIf(
    HttpError is None or HttpForbiddenError is None,
    'GCP dependencies are not installed')
class TestReadFromBigQuery(unittest.TestCase):
  @classmethod
  def setUpClass(cls):
    cls.env_patch = mock.patch.dict(
        os.environ, {'GOOGLE_CLOUD_PROJECT': 'test-project'})
    cls.env_patch.start()

    class UserDefinedOptions(PipelineOptions):
      @classmethod
      def _add_argparse_args(cls, parser):
        parser.add_value_provider_argument('--gcs_location')

    cls.UserDefinedOptions = UserDefinedOptions

  def tearDown(self):
    # Reset runtime options to avoid side-effects caused by other tests.
    RuntimeValueProvider.set_runtime_options(None)

  @classmethod
  def tearDownClass(cls):
    cls.env_patch.stop()
    # Unset the option added in setupClass to avoid interfere with other tests.
    # Force a gc so PipelineOptions.__subclass__() no longer contains it.
    del cls.UserDefinedOptions
    gc.collect()

  def test_get_destination_uri_empty_runtime_vp(self):
    with self.assertRaisesRegex(ValueError,
                                '^ReadFromBigQuery requires a GCS '
                                'location to be provided'):
      # Don't provide any runtime values.
      RuntimeValueProvider.set_runtime_options({})
      options = self.UserDefinedOptions()

      bigquery_export_destination_uri(
          options.gcs_location, None, uuid.uuid4().hex)

  def test_get_destination_uri_none(self):
    with self.assertRaisesRegex(ValueError,
                                '^ReadFromBigQuery requires a GCS '
                                'location to be provided'):
      bigquery_export_destination_uri(None, None, uuid.uuid4().hex)

  def test_get_destination_uri_runtime_vp(self):
    # Provide values at job-execution time.
    RuntimeValueProvider.set_runtime_options({'gcs_location': 'gs://bucket'})
    options = self.UserDefinedOptions()
    unique_id = uuid.uuid4().hex

    uri = bigquery_export_destination_uri(options.gcs_location, None, unique_id)
    self.assertEqual(
        uri, 'gs://bucket/' + unique_id + '/bigquery-table-dump-*.json')

  def test_get_destination_uri_static_vp(self):
    unique_id = uuid.uuid4().hex
    uri = bigquery_export_destination_uri(
        StaticValueProvider(str, 'gs://bucket'), None, unique_id)
    self.assertEqual(
        uri, 'gs://bucket/' + unique_id + '/bigquery-table-dump-*.json')

  def test_get_destination_uri_fallback_temp_location(self):
    # Don't provide any runtime values.
    RuntimeValueProvider.set_runtime_options({})
    options = self.UserDefinedOptions()

    with self.assertLogs('apache_beam.io.gcp.bigquery_read_internal',
                         level='DEBUG') as context:
      bigquery_export_destination_uri(
          options.gcs_location, 'gs://bucket', uuid.uuid4().hex)
    self.assertEqual(
        context.output,
        [
            'DEBUG:apache_beam.io.gcp.bigquery_read_internal:gcs_location is '
            'empty, using temp_location instead'
        ])

  @mock.patch.object(BigQueryWrapper, '_delete_table')
  @mock.patch.object(BigQueryWrapper, '_delete_dataset')
  @mock.patch('apache_beam.io.gcp.internal.clients.bigquery.BigqueryV2')
  def test_temp_dataset_is_configurable(
      self, api, delete_dataset, delete_table):
    temp_dataset = bigquery.DatasetReference(
        projectId='temp-project', datasetId='bq_dataset')
    bq = BigQueryWrapper(client=api, temp_dataset_id=temp_dataset.datasetId)
    gcs_location = 'gs://gcs_location'

    c = beam.io.gcp.bigquery._CustomBigQuerySource(
        query='select * from test_table',
        gcs_location=gcs_location,
        method=beam.io.ReadFromBigQuery.Method.EXPORT,
        validate=True,
        pipeline_options=beam.options.pipeline_options.PipelineOptions(),
        job_name='job_name',
        step_name='step_name',
        project='execution_project',
        **{'temp_dataset': temp_dataset})

    c._setup_temporary_dataset(bq)
    api.datasets.assert_not_called()

    # User provided temporary dataset should not be deleted but the temporary
    # table created by Beam should be deleted.
    bq.clean_up_temporary_dataset(temp_dataset.projectId)
    delete_dataset.assert_not_called()
    delete_table.assert_called_with(
        temp_dataset.projectId, temp_dataset.datasetId, mock.ANY)

  @parameterized.expand([
      param(
          exception_type=exceptions.Forbidden if exceptions else None,
          error_message='accessDenied'),
      param(
          exception_type=exceptions.ServiceUnavailable if exceptions else None,
          error_message='backendError'),
  ])
  def test_create_temp_dataset_exception(self, exception_type, error_message):

    # Uses the FnApiRunner to ensure errors are mocked/passed through correctly
    with mock.patch.object(bigquery_v2_client.BigqueryV2.JobsService,
                           'Insert'),\
      mock.patch.object(BigQueryWrapper,
                        'get_or_create_dataset') as mock_insert, \
      mock.patch('time.sleep'), \
      self.assertRaises(Exception) as exc,\
      beam.Pipeline('FnApiRunner') as p:

      mock_insert.side_effect = exception_type(error_message)

      _ = p | ReadFromBigQuery(
          project='apache-beam-testing',
          query='SELECT * FROM `project.dataset.table`',
          gcs_location='gs://temp_location')

    mock_insert.assert_called()
    self.assertIn(error_message, str(exc.exception))

  @parameterized.expand([
      # read without exception
      param(responses=[], expected_retries=0),
      # first attempt returns a Http 500 blank error and retries
      # second attempt returns a Http 408 blank error and retries,
      # third attempt passes
      param(
          responses=[
              HttpForbiddenError(
                  response={'status': 500}, content="something", url="")
              if HttpForbiddenError else None,
              HttpForbiddenError(
                  response={'status': 408}, content="blank", url="")
              if HttpForbiddenError else None
          ],
          expected_retries=2),
      # first attempts returns a 403 rateLimitExceeded error
      # second attempt returns a 429 blank error
      # third attempt returns a Http 403 rateLimitExceeded error
      # fourth attempt passes
      param(
          responses=[
              exceptions.Forbidden(
                  "some message",
                  errors=({
                      "message": "transient", "reason": "rateLimitExceeded"
                  }, )) if exceptions else None,
              exceptions.ResourceExhausted("some message")
              if exceptions else None,
              HttpForbiddenError(
                  response={'status': 403},
                  content={
                      "error": {
                          "errors": [{
                              "message": "transient",
                              "reason": "rateLimitExceeded"
                          }]
                      }
                  },
                  url="") if HttpForbiddenError else None,
          ],
          expected_retries=3),
  ])
  def test_get_table_transient_exception(self, responses, expected_retries):
    class DummyTable:
      class DummySchema:
        fields = []

      numBytes = 5
      schema = DummySchema()

    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    with mock.patch('time.sleep'), \
            mock.patch.object(bigquery_v2_client.BigqueryV2.TablesService,
                              'Get') as mock_get_table, \
            mock.patch.object(BigQueryWrapper,
                              'wait_for_bq_job'), \
            mock.patch.object(BigQueryWrapper,
                              'perform_extract_job'), \
            mock.patch.object(FileSystems,
                              'match'), \
            mock.patch.object(FileSystems,
                              'delete'), \
            beam.Pipeline('FnApiRunner') as p:
      call_counter = 0

      def store_callback(unused_request):
        nonlocal call_counter
        if call_counter < len(responses):
          exception = responses[call_counter]
          call_counter += 1
          raise exception
        else:
          call_counter += 1
          return DummyTable()

      mock_get_table.side_effect = store_callback
      _ = p | beam.io.ReadFromBigQuery(
          table="project.dataset.table", gcs_location="gs://some_bucket")

    # ReadFromBigQuery export mode calls get_table() twice. Once to get
    # metadata (numBytes), and once to retrieve the table's schema
    # Any additional calls are retries
    self.assertEqual(expected_retries, mock_get_table.call_count - 2)
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SOURCE),
        set(["bigquery:project.dataset.table"]))

  @parameterized.expand([
      # first attempt returns a Http 429 with transient reason and retries
      # second attempt returns a Http 403 with non-transient reason and fails
      param(
          responses=[
              HttpForbiddenError(
                  response={'status': 429},
                  content={
                      "error": {
                          "errors": [{
                              "message": "transient",
                              "reason": "rateLimitExceeded"
                          }]
                      }
                  },
                  url="") if HttpForbiddenError else None,
              HttpForbiddenError(
                  response={'status': 403},
                  content={
                      "error": {
                          "errors": [{
                              "message": "transient", "reason": "accessDenied"
                          }]
                      }
                  },
                  url="") if HttpForbiddenError else None
          ],
          expected_retries=1),
      # first attempt returns a transient 403 error and retries
      # second attempt returns a 403 error with bad contents and fails
      param(
          responses=[
              HttpForbiddenError(
                  response={'status': 403},
                  content={
                      "error": {
                          "errors": [{
                              "message": "transient",
                              "reason": "rateLimitExceeded"
                          }]
                      }
                  },
                  url="") if HttpForbiddenError else None,
              HttpError(
                  response={'status': 403}, content="bad contents", url="")
              if HttpError else None
          ],
          expected_retries=1),
      # first attempt returns a transient 403 error and retries
      # second attempt returns a 429 error and retries
      # third attempt returns a 403 with non-transient reason and fails
      param(
          responses=[
              exceptions.Forbidden(
                  "some error",
                  errors=({
                      "message": "transient", "reason": "rateLimitExceeded"
                  }, )) if exceptions else None,
              exceptions.ResourceExhausted("some transient error")
              if exceptions else None,
              exceptions.Forbidden(
                  "some error",
                  errors=({
                      "message": "transient", "reason": "accessDenied"
                  }, )) if exceptions else None,
          ],
          expected_retries=2),
  ])
  def test_get_table_non_transient_exception(self, responses, expected_retries):
    class DummyTable:
      class DummySchema:
        fields = []

      numBytes = 5
      schema = DummySchema()

    with mock.patch('time.sleep'), \
            mock.patch.object(bigquery_v2_client.BigqueryV2.TablesService,
                              'Get') as mock_get_table, \
            mock.patch.object(BigQueryWrapper,
                              'wait_for_bq_job'), \
            mock.patch.object(BigQueryWrapper,
                              'perform_extract_job'), \
            mock.patch.object(FileSystems,
                              'match'), \
            mock.patch.object(FileSystems,
                              'delete'), \
            self.assertRaises(Exception), \
            beam.Pipeline() as p:
      call_counter = 0

      def store_callback(unused_request):
        nonlocal call_counter
        if call_counter < len(responses):
          exception = responses[call_counter]
          call_counter += 1
          raise exception
        else:
          call_counter += 1
          return DummyTable()

      mock_get_table.side_effect = store_callback
      _ = p | beam.io.ReadFromBigQuery(
          table="project.dataset.table", gcs_location="gs://some_bucket")

    # ReadFromBigQuery export mode calls get_table() twice. Once to get
    # metadata (numBytes), and once to retrieve the table's schema
    # However, the second call is never reached because this test will always
    # fail before it does so
    # After the first call, any additional calls are retries
    self.assertEqual(expected_retries, mock_get_table.call_count - 1)

  @parameterized.expand([
      param(
          exception_type=exceptions.BadRequest if exceptions else None,
          error_message='invalidQuery'),
      param(
          exception_type=exceptions.NotFound if exceptions else None,
          error_message='notFound'),
      param(
          exception_type=exceptions.Forbidden if exceptions else None,
          error_message='responseTooLarge')
  ])
  def test_query_job_exception(self, exception_type, error_message):

    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # mocking which prism doesn't seem to fully handle correctly (mocks get
    # mixed between test runs). Pinning to FnApiRunner for now.
    with mock.patch.object(beam.io.gcp.bigquery._CustomBigQuerySource,
                           'estimate_size') as mock_estimate,\
      mock.patch.object(BigQueryWrapper,
                        'get_query_location') as mock_query_location,\
      mock.patch.object(bigquery_v2_client.BigqueryV2.JobsService,
                        'Insert') as mock_query_job,\
      mock.patch.object(bigquery_v2_client.BigqueryV2.DatasetsService, 'Get'), \
      mock.patch('time.sleep'), \
      self.assertRaises(Exception) as exc, \
      beam.Pipeline('FnApiRunner') as p:

      mock_estimate.return_value = None
      mock_query_location.return_value = None
      mock_query_job.side_effect = exception_type(error_message)

      _ = p | ReadFromBigQuery(
          query='SELECT * FROM `project.dataset.table`',
          gcs_location='gs://temp_location')

    mock_query_job.assert_called()
    self.assertIn(error_message, exc.exception.args[0])

  @parameterized.expand([
      param(
          exception_type=exceptions.BadRequest if exceptions else None,
          error_message='invalid'),
      param(
          exception_type=exceptions.Forbidden if exceptions else None,
          error_message='accessDenied')
  ])
  def test_read_export_exception(self, exception_type, error_message):

    with mock.patch.object(beam.io.gcp.bigquery._CustomBigQuerySource,
                           'estimate_size') as mock_estimate,\
      mock.patch.object(bigquery_v2_client.BigqueryV2.TablesService, 'Get'),\
      mock.patch.object(bigquery_v2_client.BigqueryV2.JobsService,
                        'Insert') as mock_query_job, \
      mock.patch('time.sleep'), \
      self.assertRaises(Exception) as exc,\
      beam.Pipeline() as p:

      mock_estimate.return_value = None
      mock_query_job.side_effect = exception_type(error_message)

      _ = p | ReadFromBigQuery(
          project='apache-beam-testing',
          method=ReadFromBigQuery.Method.EXPORT,
          table='project:dataset.table',
          gcs_location="gs://temp_location")

    mock_query_job.assert_called()
    self.assertIn(error_message, str(exc.exception))

  def test_read_direct_lineage(self):
    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    with mock.patch.object(bigquery_tools.BigQueryWrapper,
                        '_bigquery_client'),\
         mock.patch.object(bq_storage.BigQueryReadClient,
                        'create_read_session'),\
        beam.Pipeline('FnApiRunner') as p:

      _ = p | ReadFromBigQuery(
          method=ReadFromBigQuery.Method.DIRECT_READ,
          table='project:dataset.table')
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SOURCE),
        set(["bigquery:project.dataset.table"]))

  @parameterized.expand([
      # Tables without storage statistics (e.g. Lakehouse runtime catalog
      # tables) let the Storage Read API pick the stream count.
      param(num_bytes=None, expected_max_stream_count=0),
      param(
          num_bytes=5,
          expected_max_stream_count=beam_bq._CustomBigQueryStorageSource.
          MIN_SPLIT_COUNT),
  ])
  def test_direct_read_split_stream_count(
      self, num_bytes, expected_max_stream_count):
    class DummyTable:
      numBytes = num_bytes

    with mock.patch.object(BigQueryWrapper, '_bigquery_client'), \
        mock.patch.object(BigQueryWrapper, 'get_table',
                          return_value=DummyTable()), \
        mock.patch.object(bq_storage.BigQueryReadClient,
                          'create_read_session') as mock_create_session:
      mock_create_session.return_value = mock.Mock(streams=[])
      source = beam_bq._CustomBigQueryStorageSource(
          method=ReadFromBigQuery.Method.DIRECT_READ,
          table='project.catalog.namespace.table',
          pipeline_options=PipelineOptions(['--project=project']))
      self.assertEqual(source.estimate_size(), num_bytes)
      self.assertEqual(list(source.split(desired_bundle_size=1 << 20)), [])

    _, kwargs = mock_create_session.call_args
    self.assertEqual(kwargs['max_stream_count'], expected_max_stream_count)
    self.assertEqual(
        kwargs['read_session'].table,
        'projects/project/datasets/catalog.namespace/tables/table')

  @parameterized.expand([
      param(argv=['--project=billing'], expected_parent='projects/billing'),
      param(argv=[], expected_parent='projects/data'),
  ])
  def test_direct_read_bills_the_pipeline_project(self, argv, expected_parent):
    class DummyTable:
      numBytes = 5

    with mock.patch.object(BigQueryWrapper, '_bigquery_client'), \
        mock.patch.object(BigQueryWrapper, 'get_table',
                          return_value=DummyTable()), \
        mock.patch.object(bq_storage.BigQueryReadClient,
                          'create_read_session') as mock_create_session:
      mock_create_session.return_value = mock.Mock(streams=[])
      source = beam_bq._CustomBigQueryStorageSource(
          method=ReadFromBigQuery.Method.DIRECT_READ,
          table='data:dataset.table',
          pipeline_options=PipelineOptions(argv))
      self.assertEqual(list(source.split(desired_bundle_size=1 << 20)), [])

    _, kwargs = mock_create_session.call_args
    self.assertEqual(kwargs['parent'], expected_parent)
    self.assertEqual(
        kwargs['read_session'].table,
        'projects/data/datasets/dataset/tables/table')

  @parameterized.expand([
      # A table without storage statistics has an unknown size, not a size
      # of zero.
      param(num_bytes=None, expected_size=None),
      param(num_bytes=5, expected_size=5),
  ])
  def test_export_estimate_size(self, num_bytes, expected_size):
    class DummyTable:
      numBytes = num_bytes

    with mock.patch.object(BigQueryWrapper, '_bigquery_client'), \
        mock.patch.object(BigQueryWrapper, 'get_table',
                          return_value=DummyTable()):
      source = beam_bq._CustomBigQuerySource(
          method=ReadFromBigQuery.Method.EXPORT,
          table='project.catalog.namespace.table',
          pipeline_options=PipelineOptions(['--project=project']))
      self.assertEqual(source.estimate_size(), expected_size)

  def test_read_all_lineage(self):
    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    with mock.patch.object(_BigQueryReadSplit, '_export_files') as export, \
                            beam.Pipeline('FnApiRunner') as p:

      export.return_value = (None, [])

      _ = (
          p
          | beam.Create([
              beam.io.ReadFromBigQueryRequest(table='project1:dataset1.table1'),
              beam.io.ReadFromBigQueryRequest(table='project2:dataset2.table2')
          ])
          | beam.io.ReadAllFromBigQuery(gcs_location='gs://bucket/tmp'))
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SOURCE),
        set([
            'bigquery:project1.dataset1.table1',
            'bigquery:project2.dataset2.table2'
        ]))

  def test_query_with_beam_row_requires_schema(self):
    with self.assertRaisesRegex(ValueError, 'query_output_schema'):
      ReadFromBigQuery(
          query='SELECT id, name FROM dataset.table', output_type='BEAM_ROW')

  def test_query_with_beam_row_and_schema_accepted(self):
    schema = {
        'fields': [
            {
                'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'
            },
            {
                'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'
            },
        ]
    }
    transform = ReadFromBigQuery(
        query='SELECT id, name FROM dataset.table',
        output_type='BEAM_ROW',
        query_output_schema=schema)
    self.assertEqual(transform.query_output_schema, schema)

  def test_expand_output_type_uses_query_schema(self):
    schema = {
        'fields': [
            {
                'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'
            },
            {
                'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'
            },
        ]
    }
    transform = ReadFromBigQuery(
        query='SELECT id, name FROM dataset.table',
        output_type='BEAM_ROW',
        query_output_schema=schema)

    with mock.patch.object(bigquery_tools.BigQueryWrapper,
                           'get_table') as mock_get_table, \
         mock.patch('apache_beam.io.gcp.bigquery.bigquery_schema_tools'
                    '.convert_to_usertype') as mock_convert:
      mock_convert.return_value = beam.Map(lambda x: x)
      fake_pcoll = mock.MagicMock()
      transform._expand_output_type(fake_pcoll)

    mock_get_table.assert_not_called()
    mock_convert.assert_called_once_with(schema, None)

  @staticmethod
  def _make_export_table():
    return bigquery.Table(
        numBytes=10,
        schema=bigquery.TableSchema(
            fields=[
                bigquery.TableFieldSchema(
                    name='id', type='INTEGER', mode='NULLABLE'),
                bigquery.TableFieldSchema(
                    name='name', type='STRING', mode='NULLABLE'),
            ]))

  @staticmethod
  def _encode_export_shard(rows, destination_format):
    if destination_format == bigquery_tools.FileFormat.JSON:
      return ''.join(json.dumps(row) + '\n' for row in rows).encode('utf-8')
    assert destination_format == bigquery_tools.FileFormat.AVRO
    avro_schema = fastavro.parse_schema({
        'type': 'record',
        'name': 'Root',
        'fields': [
            {
                'name': 'id', 'type': ['null', 'long']
            },
            {
                'name': 'name', 'type': ['null', 'string']
            },
        ],
    })
    buf = io.BytesIO()
    fastavro.writer(buf, avro_schema, rows)
    return buf.getvalue()

  def _assert_export_read_delete_lifecycle(
      self, fake_gcs, exported_uris, unrelated_blob):
    # All exported shards must be removed while unrelated sibling objects stay.
    self.assertTrue(exported_uris)
    self.assertEqual(set(fake_gcs.blobs.keys()), {unrelated_blob})

    # Verify export -> read -> delete ordering for every exported shard.
    for uri in exported_uris:
      export_indices = [
          i for i, event in enumerate(fake_gcs.events)
          if event == ('export', uri)
      ]
      open_indices = [
          i for i, event in enumerate(fake_gcs.events)
          if event == ('open', uri)
      ]
      delete_indices = [
          i for i, event in enumerate(fake_gcs.events)
          if event == ('delete', uri)
      ]
      self.assertEqual(len(export_indices), 1)
      self.assertTrue(open_indices)
      self.assertEqual(len(delete_indices), 1)
      self.assertLess(export_indices[0], min(open_indices))
      self.assertLess(max(open_indices), delete_indices[0])

  @parameterized.expand([
      param(
          'avro_gcs_location',
          use_json_exports=False,
          gcs_location='gs://test-bucket/exports',
          temp_location=None,
          expected_base='gs://test-bucket/exports',
          shards=[[{
              'id': 1, 'name': 'alice'
          }, {
              'id': 2, 'name': 'bob'
          }], [{
              'id': 3, 'name': 'charlie'
          }]]),
      param(
          'json_gcs_location_trailing_slash',
          use_json_exports=True,
          gcs_location='gs://test-bucket/exports/',
          temp_location=None,
          expected_base='gs://test-bucket/exports',
          shards=[[{
              'id': 1, 'name': 'alice'
          }], [{
              'id': 2, 'name': 'bob'
          }]]),
      param(
          'temp_location_fallback',
          use_json_exports=False,
          gcs_location=None,
          temp_location='gs://test-bucket/temp',
          expected_base='gs://test-bucket/temp',
          shards=[[{
              'id': 1, 'name': 'alice'
          }]]),
      param(
          'static_value_provider_gcs_location',
          use_json_exports=False,
          gcs_location=StaticValueProvider(str, 'gs://test-bucket/vp'),
          temp_location=None,
          expected_base='gs://test-bucket/vp',
          shards=[[{
              'id': 1, 'name': 'alice'
          }]]),
      param(
          'empty_table_export',
          use_json_exports=False,
          gcs_location='gs://test-bucket/exports',
          temp_location=None,
          expected_base='gs://test-bucket/exports',
          shards=[[]]),
  ])
  def test_read_export_reads_and_deletes_gcs_files(
      self,
      unused_name,
      use_json_exports,
      gcs_location,
      temp_location,
      expected_base,
      shards):
    # Regression test for https://github.com/apache/beam/issues/26358 (PR 26270
    # generated mismatched unique_ids between _export_files and
    # file_path_to_remove, silently leaving exported GCS files undeleted).
    unrelated_blob = expected_base + '/unrelated-keep.json'
    fake_gcs = _FakeGcsIO({unrelated_blob: b'keep'})
    exported_uris = []
    expected_rows = [row for shard in shards for row in shard]

    def fake_extract(
        destination,
        unused_job_id,
        unused_table_ref,
        destination_format,
        **unused_kwargs):
      self.assertEqual(len(destination), 1)
      pattern = destination[0]
      self.assertTrue(pattern.startswith(expected_base + '/'))
      self.assertNotIn('//', pattern[len('gs://'):])
      self.assertIn('*', pattern)
      for idx, shard_rows in enumerate(shards):
        uri = pattern.replace('*', '%012d' % idx)
        fake_gcs.write_blob(
            uri, self._encode_export_shard(shard_rows, destination_format))
        exported_uris.append(uri)
      return mock.Mock()

    options_args = ['--temp_location=' + temp_location] if temp_location else []
    options = PipelineOptions(options_args)

    with mock.patch.object(BigQueryWrapper, '_bigquery_client'), \
        mock.patch.object(BigQueryWrapper, 'get_table',
                          return_value=self._make_export_table()), \
        mock.patch.object(BigQueryWrapper, 'perform_extract_job',
                          side_effect=fake_extract), \
        mock.patch.object(BigQueryWrapper, 'wait_for_bq_job'), \
        mock.patch.object(gce_metadata_util, 'fetch_dataflow_job_id',
                          return_value=''), \
        mock.patch.object(GCSFileSystem, '_gcsIO', return_value=fake_gcs), \
        beam.Pipeline('FnApiRunner', options=options) as p:
      rows = p | ReadFromBigQuery(
          table='project:dataset.table',
          method=ReadFromBigQuery.Method.EXPORT,
          gcs_location=gcs_location,
          use_json_exports=use_json_exports)
      assert_that(rows, equal_to(expected_rows))

    self.assertEqual(len(exported_uris), len(shards))
    self._assert_export_read_delete_lifecycle(
        fake_gcs, exported_uris, unrelated_blob)

  def test_read_export_query_reads_and_deletes_gcs_files(self):
    # Regression test for https://github.com/apache/beam/issues/26358 covering
    # query-based ReadFromBigQuery EXPORT mode (temp table export + GCS cleanup
    # + temp dataset cleanup).
    unrelated_blob = 'gs://test-bucket/exports/unrelated-keep.json'
    fake_gcs = _FakeGcsIO({unrelated_blob: b'keep'})
    exported_uris = []
    expected_rows = [{'id': 1, 'name': 'alice'}, {'id': 2, 'name': 'bob'}]

    def fake_extract(
        destination,
        unused_job_id,
        unused_table_ref,
        destination_format,
        **unused_kwargs):
      uri = destination[0].replace('*', '000000000000')
      fake_gcs.write_blob(
          uri, self._encode_export_shard(expected_rows, destination_format))
      exported_uris.append(uri)
      return mock.Mock()

    fake_query_job = mock.Mock()
    fake_query_job.statistics.totalBytesProcessed = 10
    temp_table_ref = bigquery.TableReference(
        projectId='test-project',
        datasetId='beam_temp_dataset_123',
        tableId='beam_temp_table_456')

    with mock.patch.object(BigQueryWrapper, '_bigquery_client'), \
        mock.patch.object(BigQueryWrapper, 'get_query_location',
                          return_value='US'), \
        mock.patch.object(BigQueryWrapper, 'create_temporary_dataset'), \
        mock.patch.object(BigQueryWrapper, '_start_query_job',
                          return_value=fake_query_job), \
        mock.patch.object(BigQueryWrapper, '_get_temp_table',
                          return_value=temp_table_ref), \
        mock.patch.object(BigQueryWrapper, 'get_table',
                          return_value=self._make_export_table()), \
        mock.patch.object(BigQueryWrapper, 'perform_extract_job',
                          side_effect=fake_extract), \
        mock.patch.object(BigQueryWrapper, 'wait_for_bq_job'), \
        mock.patch.object(BigQueryWrapper, 'clean_up_temporary_dataset') as \
            mock_cleanup_dataset, \
        mock.patch.object(gce_metadata_util, 'fetch_dataflow_job_id',
                          return_value=''), \
        mock.patch.object(GCSFileSystem, '_gcsIO', return_value=fake_gcs), \
        beam.Pipeline('FnApiRunner') as p:
      rows = p | ReadFromBigQuery(
          project='test-project',
          query='SELECT id, name FROM `test-project.dataset.table`',
          use_standard_sql=True,
          method=ReadFromBigQuery.Method.EXPORT,
          gcs_location='gs://test-bucket/exports')
      assert_that(rows, equal_to(expected_rows))

    self.assertEqual(len(exported_uris), 1)
    self._assert_export_read_delete_lifecycle(
        fake_gcs, exported_uris, unrelated_blob)
    mock_cleanup_dataset.assert_called_once_with('test-project')

  def test_read_export_multiple_reads_delete_own_gcs_files(self):
    # Regression test for https://github.com/apache/beam/issues/26358 verifying
    # that multiple ReadFromBigQuery EXPORT transforms sharing a gcs_location
    # use distinct export subdirectories and each cleans up its own files.
    unrelated_blob = 'gs://test-bucket/exports/unrelated-keep.json'
    fake_gcs = _FakeGcsIO({unrelated_blob: b'keep'})
    rows_by_table = {
        'table_a': [{
            'id': 1, 'name': 'alice'
        }],
        'table_b': [{
            'id': 2, 'name': 'bob'
        }],
    }
    exported_uris = []

    def fake_extract(
        destination,
        unused_job_id,
        table_ref,
        destination_format,
        **unused_kwargs):
      uri = destination[0].replace('*', '000000000000')
      fake_gcs.write_blob(
          uri,
          self._encode_export_shard(
              rows_by_table[table_ref.tableId], destination_format))
      exported_uris.append(uri)
      return mock.Mock()

    with mock.patch.object(BigQueryWrapper, '_bigquery_client'), \
        mock.patch.object(BigQueryWrapper, 'get_table',
                          return_value=self._make_export_table()), \
        mock.patch.object(BigQueryWrapper, 'perform_extract_job',
                          side_effect=fake_extract), \
        mock.patch.object(BigQueryWrapper, 'wait_for_bq_job'), \
        mock.patch.object(gce_metadata_util, 'fetch_dataflow_job_id',
                          return_value=''), \
        mock.patch.object(GCSFileSystem, '_gcsIO', return_value=fake_gcs), \
        beam.Pipeline('FnApiRunner') as p:
      rows_a = p | 'ReadA' >> ReadFromBigQuery(
          table='project:dataset.table_a',
          method=ReadFromBigQuery.Method.EXPORT,
          gcs_location='gs://test-bucket/exports')
      rows_b = p | 'ReadB' >> ReadFromBigQuery(
          table='project:dataset.table_b',
          method=ReadFromBigQuery.Method.EXPORT,
          gcs_location='gs://test-bucket/exports')
      assert_that(rows_a, equal_to(rows_by_table['table_a']), label='AssertA')
      assert_that(rows_b, equal_to(rows_by_table['table_b']), label='AssertB')

    exported_dirs = {uri.rsplit('/', 1)[0] for uri in exported_uris}
    self.assertEqual(len(exported_dirs), 2)
    self._assert_export_read_delete_lifecycle(
        fake_gcs, exported_uris, unrelated_blob)


@unittest.skipIf(
    HttpError is None or gcp_bigquery is None,
    'GCP dependencies are not installed')
class TestReadFromBigQueryQuotaProject(unittest.TestCase):
  """Tests for quota_project_id in ReadFromBigQuery sources."""
  def test_quota_project_id_from_pipeline_options(self):
    """Test that quota_project_id is read from BigQueryOptions."""
    options = PipelineOptions(
        ['--bigquery_quota_project_id=my-billing-project'])
    bq_options = options.view_as(BigQueryOptions)
    self.assertEqual(bq_options.bigquery_quota_project_id, 'my-billing-project')

  def test_quota_project_id_none_by_default_in_options(self):
    """Test that quota_project_id is None by default in options."""
    options = PipelineOptions([])
    bq_options = options.view_as(BigQueryOptions)
    self.assertIsNone(bq_options.bigquery_quota_project_id)

  def test_export_source_explicit_quota_project(self):
    """Test that explicit quota_project_id is stored in
    _CustomBigQuerySource."""
    source = beam_bq._CustomBigQuerySource(
        method=ReadFromBigQuery.Method.EXPORT,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    self.assertEqual(source.quota_project_id, 'my-billing-project')
    self.assertEqual(source._get_quota_project_id(), 'my-billing-project')

  def test_export_source_gets_quota_from_options(self):
    """Test that _CustomBigQuerySource falls back to options for
    quota_project_id."""
    options = PipelineOptions(
        ['--bigquery_quota_project_id=my-billing-project'])
    source = beam_bq._CustomBigQuerySource(
        method=ReadFromBigQuery.Method.EXPORT,
        table='project:dataset.table',
        pipeline_options=options)
    self.assertEqual(source._get_quota_project_id(), 'my-billing-project')

  def test_export_source_explicit_overrides_options(self):
    """Test that explicit quota_project_id overrides options."""
    options = PipelineOptions(['--bigquery_quota_project_id=options-project'])
    source = beam_bq._CustomBigQuerySource(
        method=ReadFromBigQuery.Method.EXPORT,
        table='project:dataset.table',
        pipeline_options=options,
        quota_project_id='explicit-project')
    self.assertEqual(source._get_quota_project_id(), 'explicit-project')

  def test_storage_source_explicit_quota_project(self):
    """Test that explicit quota_project_id is stored in
    _CustomBigQueryStorageSource."""
    source = beam_bq._CustomBigQueryStorageSource(
        method=ReadFromBigQuery.Method.DIRECT_READ,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    self.assertEqual(source.quota_project_id, 'my-billing-project')
    self.assertEqual(source._get_quota_project_id(), 'my-billing-project')

  def test_storage_source_gets_quota_from_options(self):
    """Test that _CustomBigQueryStorageSource falls back to options."""
    options = PipelineOptions(
        ['--bigquery_quota_project_id=my-billing-project'])
    source = beam_bq._CustomBigQueryStorageSource(
        method=ReadFromBigQuery.Method.DIRECT_READ,
        table='project:dataset.table',
        pipeline_options=options)
    self.assertEqual(source._get_quota_project_id(), 'my-billing-project')

  @mock.patch.object(bigquery_tools.BigQueryWrapper, '_bigquery_client')
  def test_export_source_split_passes_quota_to_client(self, mock_bq_client):
    """split() must pass the transform-level quota_project_id to the BigQuery
    client, not only the --bigquery_quota_project_id pipeline option."""
    mock_bq_client.side_effect = RuntimeError('stop')
    source = beam_bq._CustomBigQuerySource(
        method=ReadFromBigQuery.Method.EXPORT,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    with self.assertRaises(RuntimeError):
      list(source.split(desired_bundle_size=0))
    mock_bq_client.assert_called_once()
    self.assertIsInstance(mock_bq_client.call_args.args[0], PipelineOptions)
    self.assertEqual(
        mock_bq_client.call_args.kwargs['quota_project_id'],
        'my-billing-project')

  @mock.patch.object(bigquery_tools.BigQueryWrapper, '_bigquery_client')
  def test_storage_source_split_passes_quota_to_client(self, mock_bq_client):
    """split() must pass the transform-level quota_project_id to the BigQuery
    client, not only the --bigquery_quota_project_id pipeline option."""
    mock_bq_client.side_effect = RuntimeError('stop')
    source = beam_bq._CustomBigQueryStorageSource(
        method=ReadFromBigQuery.Method.DIRECT_READ,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    with self.assertRaises(RuntimeError):
      list(source.split(desired_bundle_size=0))
    mock_bq_client.assert_called_once()
    self.assertIsInstance(mock_bq_client.call_args.args[0], PipelineOptions)
    self.assertEqual(
        mock_bq_client.call_args.kwargs['quota_project_id'],
        'my-billing-project')

  @mock.patch.object(bigquery_tools, 'create_bq_storage_client')
  @mock.patch.object(bigquery_tools.BigQueryWrapper, 'get_table')
  @mock.patch.object(bigquery_tools.BigQueryWrapper, '_bigquery_client')
  def test_storage_source_split_passes_quota_to_storage_client(
      self, unused_mock_bq_client, mock_get_table, mock_create_storage_client):
    """split() must create the Storage Read client with the quota project
    and pass it on to each stream source."""
    mock_get_table.return_value = mock.Mock(numBytes=5)
    stream = mock.Mock()
    stream.name = 'projects/p/locations/l/sessions/s/streams/stream1'
    mock_create_storage_client.return_value.create_read_session.return_value = (
        mock.Mock(streams=[stream]))
    source = beam_bq._CustomBigQueryStorageSource(
        method=ReadFromBigQuery.Method.DIRECT_READ,
        table='project:dataset.table',
        quota_project_id='my-billing-project')

    bundles = list(source.split(desired_bundle_size=1 << 20))

    mock_create_storage_client.assert_called_once_with('my-billing-project')
    self.assertEqual(len(bundles), 1)
    self.assertEqual(bundles[0].source.quota_project_id, 'my-billing-project')

  @mock.patch.object(bigquery_tools.BigQueryWrapper, '_bigquery_client')
  def test_export_source_estimate_size_passes_quota_to_client(
      self, mock_bq_client):
    """estimate_size() must attribute quota too, not just split()."""
    mock_bq_client.side_effect = RuntimeError('stop')
    source = beam_bq._CustomBigQuerySource(
        method=ReadFromBigQuery.Method.EXPORT,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    with self.assertRaises(RuntimeError):
      source.estimate_size()
    self.assertEqual(
        mock_bq_client.call_args.kwargs['quota_project_id'],
        'my-billing-project')

  @mock.patch.object(bigquery_tools.BigQueryWrapper, '_bigquery_client')
  def test_storage_source_estimate_size_passes_quota_to_client(
      self, mock_bq_client):
    """estimate_size() must attribute quota too, not just split()."""
    mock_bq_client.side_effect = RuntimeError('stop')
    source = beam_bq._CustomBigQueryStorageSource(
        method=ReadFromBigQuery.Method.DIRECT_READ,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    with self.assertRaises(RuntimeError):
      source.estimate_size()
    self.assertEqual(
        mock_bq_client.call_args.kwargs['quota_project_id'],
        'my-billing-project')

  @mock.patch(
      'apache_beam.io.gcp.bigquery.bigquery_schema_tools'
      '.convert_to_usertype')
  @mock.patch.object(bigquery_tools, 'BigQueryWrapper')
  def test_output_type_schema_fetch_passes_quota_to_client(
      self, mock_wrapper, mock_convert):
    """The BEAM_ROW schema lookup is a BigQuery API call of this transform, so
    it must be attributed to the quota project as well."""
    mock_convert.return_value = beam.Map(lambda x: x)
    transform = ReadFromBigQuery(
        table='project:dataset.table',
        output_type='BEAM_ROW',
        quota_project_id='my-billing-project')
    transform._expand_output_type(mock.MagicMock())

    self.assertEqual(
        mock_wrapper.call_args.kwargs['quota_project_id'], 'my-billing-project')

  @mock.patch.object(bigquery_tools, 'BigQueryWrapper')
  def test_direct_read_cleanup_passes_quota_to_client(self, mock_wrapper):
    """The DIRECT_READ temp-dataset cleanup is a BigQuery API call of this
    transform, so it must be attributed to the quota project as well."""
    pipeline_details = {
        'project_id': 'project', 'bigquery_dataset_labels': {
            'k': 'v'
        }
    }
    with TestPipeline() as p:
      side_input = beam.pvalue.AsList(
          p | 'Details' >> beam.Create([pipeline_details]))
      _ = (
          p | beam.Create([1])
          | _PassThroughThenCleanupTempDatasets(
              side_input, quota_project_id='my-billing-project'))

    self.assertEqual(
        mock_wrapper.call_args.kwargs['quota_project_id'], 'my-billing-project')
    self.assertIsNotNone(mock_wrapper.call_args.kwargs['pipeline_options'])

  @mock.patch('apache_beam.io.gcp.bigquery._PassThroughThenCleanupTempDatasets')
  def test_direct_read_wires_quota_project_into_cleanup(self, mock_cleanup):
    mock_cleanup.return_value = beam.Map(lambda x: x)
    transform = ReadFromBigQuery(
        table='project:dataset.table',
        method=ReadFromBigQuery.Method.DIRECT_READ,
        quota_project_id='my-billing-project')
    p = TestPipeline()
    transform._expand_direct_read(beam.pvalue.PBegin(p))

    self.assertEqual(
        mock_cleanup.call_args.kwargs['quota_project_id'], 'my-billing-project')

  def test_quota_project_id_in_export_source_display_data(self):
    """Test that quota_project_id appears in display data for export source."""
    source = beam_bq._CustomBigQuerySource(
        method=ReadFromBigQuery.Method.EXPORT,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    items = {i.key: i.value for i in DisplayData.create_from(source).items}
    self.assertEqual(items['quota_project_id'], 'my-billing-project')

  def test_quota_project_id_in_direct_read_source_display_data(self):
    """Test that quota_project_id appears in display data for DIRECT_READ."""
    source = beam_bq._CustomBigQueryStorageSource(
        method=ReadFromBigQuery.Method.DIRECT_READ,
        table='project:dataset.table',
        quota_project_id='my-billing-project')
    items = {i.key: i.value for i in DisplayData.create_from(source).items}
    self.assertEqual(items['quota_project_id'], 'my-billing-project')

  def test_quota_project_id_absent_from_display_data_when_not_set(self):
    """Test that quota_project_id is dropped from display data when not set."""
    options = PipelineOptions([])
    sources = [
        beam_bq._CustomBigQuerySource(
            method=ReadFromBigQuery.Method.EXPORT,
            table='project:dataset.table',
            pipeline_options=options),
        beam_bq._CustomBigQueryStorageSource(
            method=ReadFromBigQuery.Method.DIRECT_READ,
            table='project:dataset.table',
            pipeline_options=options)
    ]
    for source in sources:
      keys = {i.key for i in DisplayData.create_from(source).items}
      self.assertNotIn('quota_project_id', keys)

  def test_stream_source_stores_quota_project_id(self):
    """Test that quota_project_id is stored in
    _CustomBigQueryStorageStreamSource."""
    stream_source = beam_bq._CustomBigQueryStorageStreamSource(
        read_stream_name='projects/p/locations/l/sessions/s/streams/stream1',
        use_native_datetime=True,
        timeout=30.0,
        quota_project_id='my-billing-project')
    self.assertEqual(stream_source.quota_project_id, 'my-billing-project')

  def test_stream_source_quota_project_id_none_by_default(self):
    """Test that quota_project_id is None by default in stream source."""
    stream_source = beam_bq._CustomBigQueryStorageStreamSource(
        read_stream_name='projects/p/locations/l/sessions/s/streams/stream1')
    self.assertIsNone(stream_source.quota_project_id)

  def test_stream_source_split_preserves_quota_project_id(self):
    """Test that split() preserves quota_project_id."""
    stream_source = beam_bq._CustomBigQueryStorageStreamSource(
        read_stream_name='projects/p/locations/l/sessions/s/streams/stream1',
        use_native_datetime=True,
        timeout=30.0,
        quota_project_id='my-billing-project')
    bundle = stream_source.split(desired_bundle_size=0)
    self.assertEqual(bundle.source.quota_project_id, 'my-billing-project')
    self.assertEqual(bundle.source.timeout, 30.0)
    self.assertEqual(bundle.source.use_native_datetime, True)

  @mock.patch('apache_beam.io.gcp.bigquery_tools.create_bq_storage_client')
  def test_stream_source_read_arrow_uses_quota_project(
      self, mock_create_client):
    """Test that read_arrow() uses create_bq_storage_client
    with quota_project_id."""
    mock_client = mock.MagicMock()
    mock_create_client.return_value = mock_client
    # Mock read_rows to return empty iterator
    mock_client.read_rows.return_value.rows.return_value = iter([])

    stream_source = beam_bq._CustomBigQueryStorageStreamSource(
        read_stream_name='projects/p/locations/l/sessions/s/streams/stream1',
        use_native_datetime=True,
        quota_project_id='my-billing-project')
    # Consume the iterator
    list(stream_source.read_arrow())

    mock_create_client.assert_called_once_with('my-billing-project')

  @mock.patch('apache_beam.io.gcp.bigquery_tools.create_bq_storage_client')
  def test_stream_source_read_avro_uses_quota_project(self, mock_create_client):
    """Test that read_avro() uses create_bq_storage_client
    with quota_project_id."""
    mock_client = mock.MagicMock()
    mock_create_client.return_value = mock_client
    # Mock read_rows to return empty iterator
    mock_client.read_rows.return_value = iter([])

    stream_source = beam_bq._CustomBigQueryStorageStreamSource(
        read_stream_name='projects/p/locations/l/sessions/s/streams/stream1',
        use_native_datetime=False,
        quota_project_id='my-billing-project')
    # Consume the iterator
    list(stream_source.read_avro())

    mock_create_client.assert_called_once_with('my-billing-project')


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class TestWriteToBigQueryQuotaProject(unittest.TestCase):
  """Tests for quota_project_id in the BigQuery streaming insert path."""
  @mock.patch.object(bigquery_tools, 'BigQueryWrapper')
  def test_write_fn_start_bundle_passes_quota_project(self, mock_wrapper):
    fn = beam_bq.BigQueryWriteFn(
        batch_size=1, quota_project_id='my-billing-project')
    fn.start_bundle()
    self.assertEqual(
        mock_wrapper.call_args.kwargs['quota_project_id'], 'my-billing-project')

  def test_stream_to_bigquery_resolves_quota_project_from_options(self):
    options = PipelineOptions(
        ['--bigquery_quota_project_id=my-billing-project'])
    p = TestPipeline(options=options)
    with mock.patch.object(
        beam_bq.BigQueryWriteFn,
        '__init__',
        autospec=True,
        side_effect=beam_bq.BigQueryWriteFn.__init__) as mock_write_fn:
      _ = (
          p
          | beam.Create([])
          | WriteToBigQuery(
              'project:dataset.table',
              schema='a:STRING',
              method=WriteToBigQuery.Method.STREAMING_INSERTS))
    self.assertEqual(
        mock_write_fn.call_args.kwargs['quota_project_id'],
        'my-billing-project')


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class TestBigQuerySink(unittest.TestCase):
  def test_table_spec_display_data(self):
    sink = beam.io.BigQuerySink('dataset.table')
    dd = DisplayData.create_from(sink)
    expected_items = [
        DisplayDataItemMatcher('table', 'dataset.table'),
        DisplayDataItemMatcher('validation', False)
    ]
    hc.assert_that(dd.items, hc.contains_inanyorder(*expected_items))

  def test_parse_schema_descriptor(self):
    sink = beam.io.BigQuerySink('dataset.table', schema='s:STRING, n:INTEGER')
    self.assertEqual(sink.table_reference.datasetId, 'dataset')
    self.assertEqual(sink.table_reference.tableId, 'table')
    result_schema = {
        field['name']: field['type']
        for field in sink.schema['fields']
    }
    self.assertEqual({'n': 'INTEGER', 's': 'STRING'}, result_schema)

  def test_project_table_display_data(self):
    sinkq = beam.io.BigQuerySink('project:dataset.table')
    dd = DisplayData.create_from(sinkq)
    expected_items = [
        DisplayDataItemMatcher('table', 'project:dataset.table'),
        DisplayDataItemMatcher('validation', False)
    ]
    hc.assert_that(dd.items, hc.contains_inanyorder(*expected_items))


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class TestWriteToBigQuery(unittest.TestCase):
  def _cleanup_files(self):
    if os.path.exists('insert_calls1'):
      os.remove('insert_calls1')

    if os.path.exists('insert_calls2'):
      os.remove('insert_calls2')

  def setUp(self):
    self.env_patch = mock.patch.dict(
        os.environ, {'GOOGLE_CLOUD_PROJECT': 'test-project'})
    self.env_patch.start()
    self._cleanup_files()

  def tearDown(self):
    self._cleanup_files()
    self.env_patch.stop()

  def test_noop_schema_parsing(self):
    expected_table_schema = None
    table_schema = beam.io.gcp.bigquery.BigQueryWriteFn.get_table_schema(
        schema=None)
    self.assertEqual(expected_table_schema, table_schema)

  def test_dict_schema_parsing(self):
    schema = {
        'fields': [{
            'name': 's', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'n', 'type': 'INTEGER', 'mode': 'NULLABLE'
        },
                   {
                       'name': 'r',
                       'type': 'RECORD',
                       'mode': 'NULLABLE',
                       'fields': [{
                           'name': 'x', 'type': 'INTEGER', 'mode': 'NULLABLE'
                       }]
                   }]
    }
    table_schema = beam.io.gcp.bigquery.BigQueryWriteFn.get_table_schema(schema)
    string_field = bigquery.TableFieldSchema(
        name='s', type='STRING', mode='NULLABLE')
    nested_field = bigquery.TableFieldSchema(
        name='x', type='INTEGER', mode='NULLABLE')
    number_field = bigquery.TableFieldSchema(
        name='n', type='INTEGER', mode='NULLABLE')
    record_field = bigquery.TableFieldSchema(
        name='r', type='RECORD', mode='NULLABLE', fields=[nested_field])
    expected_table_schema = bigquery.TableSchema(
        fields=[string_field, number_field, record_field])
    self.assertEqual(expected_table_schema, table_schema)

  def test_string_schema_parsing(self):
    schema = 's:STRING, n:INTEGER'
    expected_dict_schema = {
        'fields': [{
            'name': 's', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'n', 'type': 'INTEGER', 'mode': 'NULLABLE'
        }]
    }
    dict_schema = (
        beam.io.gcp.bigquery.WriteToBigQuery.get_dict_table_schema(schema))
    self.assertEqual(expected_dict_schema, dict_schema)

  def test_table_schema_parsing(self):
    string_field = bigquery.TableFieldSchema(
        name='s', type='STRING', mode='NULLABLE')
    nested_field = bigquery.TableFieldSchema(
        name='x', type='INTEGER', mode='NULLABLE')
    number_field = bigquery.TableFieldSchema(
        name='n', type='INTEGER', mode='NULLABLE')
    record_field = bigquery.TableFieldSchema(
        name='r', type='RECORD', mode='NULLABLE', fields=[nested_field])
    schema = bigquery.TableSchema(
        fields=[string_field, number_field, record_field])
    expected_dict_schema = {
        'fields': [{
            'name': 's', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'n', 'type': 'INTEGER', 'mode': 'NULLABLE'
        },
                   {
                       'name': 'r',
                       'type': 'RECORD',
                       'mode': 'NULLABLE',
                       'fields': [{
                           'name': 'x', 'type': 'INTEGER', 'mode': 'NULLABLE'
                       }]
                   }]
    }
    dict_schema = (
        beam.io.gcp.bigquery.WriteToBigQuery.get_dict_table_schema(schema))
    self.assertEqual(expected_dict_schema, dict_schema)

  def test_table_schema_parsing_end_to_end(self):
    string_field = bigquery.TableFieldSchema(
        name='s', type='STRING', mode='NULLABLE')
    nested_field = bigquery.TableFieldSchema(
        name='x', type='INTEGER', mode='NULLABLE')
    number_field = bigquery.TableFieldSchema(
        name='n', type='INTEGER', mode='NULLABLE')
    record_field = bigquery.TableFieldSchema(
        name='r', type='RECORD', mode='NULLABLE', fields=[nested_field])
    schema = bigquery.TableSchema(
        fields=[string_field, number_field, record_field])
    table_schema = beam.io.gcp.bigquery.BigQueryWriteFn.get_table_schema(
        beam.io.gcp.bigquery.WriteToBigQuery.get_dict_table_schema(schema))
    self.assertEqual(table_schema, schema)

  def test_none_schema_parsing(self):
    schema = None
    expected_dict_schema = None
    dict_schema = (
        beam.io.gcp.bigquery.WriteToBigQuery.get_dict_table_schema(schema))
    self.assertEqual(expected_dict_schema, dict_schema)

  def test_noop_dict_schema_parsing(self):
    schema = {
        'fields': [{
            'name': 's', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'n', 'type': 'INTEGER', 'mode': 'NULLABLE'
        }]
    }
    expected_dict_schema = schema
    dict_schema = (
        beam.io.gcp.bigquery.WriteToBigQuery.get_dict_table_schema(schema))
    self.assertEqual(expected_dict_schema, dict_schema)

  def test_schema_autodetect_not_allowed_with_avro_file_loads(self):
    with TestPipeline() as p:
      pc = p | beam.Impulse()

      with self.assertRaisesRegex(ValueError, '^A schema must be provided'):
        _ = (
            pc
            | 'No Schema' >> beam.io.gcp.bigquery.WriteToBigQuery(
                "dataset.table",
                schema=None,
                temp_file_format=bigquery_tools.FileFormat.AVRO))

      with self.assertRaisesRegex(ValueError,
                                  '^Schema auto-detection is not supported'):
        _ = (
            pc
            | 'Schema Autodetected' >> beam.io.gcp.bigquery.WriteToBigQuery(
                "dataset.table",
                schema=beam.io.gcp.bigquery.SCHEMA_AUTODETECT,
                temp_file_format=bigquery_tools.FileFormat.AVRO))

  def test_to_from_runner_api(self):
    """Tests that serialization of WriteToBigQuery is correct.

    This is not intended to be a change-detector test. As such, this only tests
    the more complicated serialization logic of parameters: ValueProviders,
    callables, and side inputs.
    """
    FULL_OUTPUT_TABLE = 'test_project:output_table'

    p = TestPipeline()

    # Used for testing side input parameters.
    table_record_pcv = beam.pvalue.AsDict(
        p | "MakeTable" >> beam.Create([('table', FULL_OUTPUT_TABLE)]))

    # Used for testing value provider parameters.
    schema = value_provider.StaticValueProvider(str, '"a:str"')

    labels = {'environment': 'test'}
    original = WriteToBigQuery(
        table=lambda _, side_input: side_input['table'],
        table_side_inputs=(table_record_pcv, ),
        schema=schema,
        bigquery_job_labels=labels,
        schema_update_options=[
            beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
        ])
    labels['environment'] = 'changed'

    # pylint: disable=expression-not-assigned
    p | beam.Create([]) | 'MyWriteToBigQuery' >> original

    # Run the pipeline through to generate a pipeline proto from an empty
    # context. This ensures that the serialization code ran.
    pipeline_proto, context = TestPipeline.from_runner_api(
        p.to_runner_api(), p.runner, p.get_pipeline_options()).to_runner_api(
            return_context=True)

    # Find the transform from the context.
    write_to_bq_id = [
        k for k, v in pipeline_proto.components.transforms.items()
        if v.unique_name == 'MyWriteToBigQuery'
    ][0]
    deserialized_node = context.transforms.get_by_id(write_to_bq_id)
    deserialized = deserialized_node.transform
    self.assertIsInstance(deserialized, WriteToBigQuery)

    # Test that the serialization of a value provider is correct.
    self.assertEqual(original.schema, deserialized.schema)

    # Test that the serialization of a callable is correct.
    self.assertEqual(
        deserialized._table(None, {'table': FULL_OUTPUT_TABLE}),
        FULL_OUTPUT_TABLE)

    # Test that the serialization of a side input is correct.
    self.assertEqual(
        len(original.table_side_inputs), len(deserialized.table_side_inputs))
    original_side_input_data = original.table_side_inputs[0]._side_input_data()
    deserialized_side_input_data = deserialized.table_side_inputs[
        0]._side_input_data()
    self.assertEqual(
        original_side_input_data.access_pattern,
        deserialized_side_input_data.access_pattern)
    self.assertEqual(
        original_side_input_data.window_mapping_fn,
        deserialized_side_input_data.window_mapping_fn)
    self.assertEqual(
        original_side_input_data.view_fn, deserialized_side_input_data.view_fn)
    self.assertEqual(
        original.schema_update_options, deserialized.schema_update_options)
    self.assertEqual({'environment': 'test'}, deserialized.bigquery_job_labels)

  def test_invalid_bigquery_job_labels(self):
    for labels in ('env=test', [], [('env', 'test')], {1: 'test'}, {'env': 1}):
      with self.subTest(labels=labels):
        with self.assertRaisesRegex(ValueError, 'bigquery_job_labels'):
          WriteToBigQuery(table='dataset.table', bigquery_job_labels=labels)

  @parameterized.expand([
      (WriteToBigQuery.Method.STREAMING_INSERTS, False),
      (WriteToBigQuery.Method.STORAGE_WRITE_API, False),
      (WriteToBigQuery.Method.DEFAULT, True),
  ])
  def test_bigquery_job_labels_require_file_loads(self, method, streaming):
    p = TestPipeline(options=StandardOptions(streaming=streaming))
    with self.assertRaisesRegex(ValueError, 'FILE_LOADS'):
      _ = p | beam.Create([]) | WriteToBigQuery(
          table='project:dataset.table',
          method=method,
          bigquery_job_labels={'environment': 'test'})

  def test_empty_bigquery_job_labels_allow_streaming_inserts(self):
    p = TestPipeline()
    result = p | beam.Create([]) | WriteToBigQuery(
        table='project:dataset.table',
        method=WriteToBigQuery.Method.STREAMING_INSERTS,
        bigquery_job_labels={})
    self.assertIsInstance(result.failed_rows, beam.pvalue.PCollection)

  def test_schema_update_options_added_to_file_load_parameters(self):
    additional_bq_parameters = {'timePartitioning': {'type': 'DAY'}}
    schema_update_options = [
        beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
    ]
    transform = WriteToBigQuery(
        table='dataset.table',
        method=WriteToBigQuery.Method.FILE_LOADS,
        additional_bq_parameters=additional_bq_parameters,
        schema_update_options=schema_update_options)

    self.assertEqual(['ALLOW_FIELD_ADDITION'], transform.schema_update_options)
    self.assertIs(type(transform.schema_update_options[0]), str)
    self.assertEqual({
        'timePartitioning': {
            'type': 'DAY'
        },
        'schemaUpdateOptions': ['ALLOW_FIELD_ADDITION'],
    },
                     transform._additional_bq_parameters_for_file_loads())
    self.assertNotIn('schemaUpdateOptions', additional_bq_parameters)

  def test_schema_update_options_keeps_additional_bq_parameters_path(self):
    additional_bq_parameters = {
        'schemaUpdateOptions': [
            beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
        ]
    }
    transform = WriteToBigQuery(
        table='dataset.table',
        method=WriteToBigQuery.Method.FILE_LOADS,
        additional_bq_parameters=additional_bq_parameters)

    self.assertEqual(
        additional_bq_parameters,
        transform._additional_bq_parameters_for_file_loads())

  def test_schema_update_options_rejects_duplicate_configuration(self):
    transform = WriteToBigQuery(
        table='dataset.table',
        method=WriteToBigQuery.Method.FILE_LOADS,
        additional_bq_parameters={
            'schemaUpdateOptions': [
                beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_RELAXATION
            ]
        },
        schema_update_options=[
            beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
        ])

    with self.assertRaisesRegex(ValueError, 'schemaUpdateOptions'):
      transform._additional_bq_parameters_for_file_loads()

  def test_schema_update_options_rejects_non_list(self):
    schema_update_option = (
        beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION)
    with self.assertRaisesRegex(ValueError, 'must be a list'):
      WriteToBigQuery(
          table='dataset.table',
          method=WriteToBigQuery.Method.FILE_LOADS,
          schema_update_options=schema_update_option)

  def test_schema_update_options_rejects_invalid_value(self):
    with self.assertRaisesRegex(ValueError, 'Invalid schema update option'):
      WriteToBigQuery(
          table='dataset.table',
          method=WriteToBigQuery.Method.FILE_LOADS,
          schema_update_options=['INVALID_SCHEMA_UPDATE_OPTION'])

  def test_schema_update_options_accepts_valid_string(self):
    transform = WriteToBigQuery(
        table='dataset.table',
        method=WriteToBigQuery.Method.FILE_LOADS,
        schema_update_options=['ALLOW_FIELD_RELAXATION'])

    self.assertEqual(['ALLOW_FIELD_RELAXATION'],
                     transform.schema_update_options)

  def test_schema_update_options_with_callable_additional_bq_parameters(self):
    schema_update_options = [
        beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
    ]

    def additional_bq_parameters(destination):
      self.assertEqual('project:dataset.table', destination)
      return {'clustering': {'fields': ['columnA']}}

    transform = WriteToBigQuery(
        table='dataset.table',
        method=WriteToBigQuery.Method.FILE_LOADS,
        additional_bq_parameters=additional_bq_parameters,
        schema_update_options=schema_update_options)

    additional_parameters = transform._additional_bq_parameters_for_file_loads()
    self.assertEqual({
        'clustering': {
            'fields': ['columnA']
        },
        'schemaUpdateOptions': schema_update_options,
    },
                     additional_parameters('project:dataset.table'))

  def test_schema_update_options_with_value_provider_parameters(self):
    schema_update_options = [
        beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
    ]
    transform = WriteToBigQuery(
        table='dataset.table',
        method=WriteToBigQuery.Method.FILE_LOADS,
        additional_bq_parameters=StaticValueProvider(
            dict, {'timePartitioning': {
                'type': 'DAY'
            }}),
        schema_update_options=schema_update_options)

    additional_parameters = transform._additional_bq_parameters_for_file_loads()
    self.assertEqual({
        'timePartitioning': {
            'type': 'DAY'
        },
        'schemaUpdateOptions': schema_update_options,
    },
                     additional_parameters('project:dataset.table'))

  def test_schema_update_options_only_supported_for_file_loads(self):
    p = TestPipeline()
    pcoll = p | beam.Create([{'columnA': 'value'}])

    with self.assertRaisesRegex(ValueError, 'FILE_LOADS'):
      _ = pcoll | WriteToBigQuery(
          table='dataset.table',
          schema='columnA:STRING',
          method=WriteToBigQuery.Method.STREAMING_INSERTS,
          schema_update_options=[
              beam_bq.BigQuerySchemaUpdateOption.ALLOW_FIELD_ADDITION
          ])

  def test_streaming_triggering_frequency_without_auto_sharding(self):
    def noop(table, **kwargs):
      return []

    client = mock.Mock()
    client.insert_rows_json = mock.Mock(side_effect=noop)
    opt = StandardOptions()
    opt.streaming = True
    with self.assertRaises(ValueError,
                           msg="triggering_frequency with STREAMING_INSERTS" +
                           "can only be used with with_auto_sharding=True"):
      with beam.Pipeline(runner='BundleBasedDirectRunner', options=opt) as p:
        _ = (
            p
            | beam.Create([{
                'columnA': 'value1'
            }])
            | WriteToBigQuery(
                table='project:dataset.table',
                schema={
                    'fields': [{
                        'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                    }]
                },
                create_disposition='CREATE_NEVER',
                triggering_frequency=1,
                with_auto_sharding=False,
                test_client=client))

  def test_streaming_triggering_frequency_with_auto_sharding(self):
    def noop(table, **kwargs):
      return []

    client = mock.Mock()
    client.insert_rows_json = mock.Mock(side_effect=noop)
    opt = StandardOptions()
    opt.streaming = True
    with beam.Pipeline(runner='BundleBasedDirectRunner', options=opt) as p:
      _ = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              triggering_frequency=1,
              with_auto_sharding=True,
              test_client=client))

  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_streaming_inserts_flush_on_byte_size_limit(self, mock_insert):
    mock_insert.return_value = []
    table = 'project:dataset.table'
    rows = [
        {
            'columnA': 'value1'
        },
        {
            'columnA': 'value2'
        },
        # this very large row exceeds max size, so should be sent to DLQ
        {
            'columnA': "large_string" * 100
        }
    ]
    with beam.Pipeline() as p:
      failed_rows = (
          p
          | beam.Create(rows)
          | WriteToBigQuery(
              table=table,
              method='STREAMING_INSERTS',
              create_disposition='CREATE_NEVER',
              schema='columnA:STRING',
              max_insert_payload_size=500))

      expected_failed_rows = [(table, rows[2])]
      assert_that(failed_rows.failed_rows, equal_to(expected_failed_rows))
    self.assertEqual(2, mock_insert.call_count)

  def test_max_retries_exceeds_limit(self):
    table = 'project:dataset.table'
    rows = [{'columnA': 'value1'}, {'columnA': 'value2'}]
    with beam.Pipeline() as p:
      data = p | beam.Create(rows)

      with self.assertRaises(ValueError) as context:
        _ = data | 'WriteToBQ' >> WriteToBigQuery(
            table=table,
            schema='columnA:STRING',
            method='STREAMING_INSERTS',
            max_retries=MAX_INSERT_RETRIES + 1  # Exceeds the limit of 10000
        )

        self.assertIn(
            'max_retries cannot be more than 10000', str(context.exception))

  @parameterized.expand([
      param(
          exception_type=exceptions.Forbidden if exceptions else None,
          error_message='accessDenied'),
      param(
          exception_type=exceptions.ServiceUnavailable if exceptions else None,
          error_message='backendError')
  ])
  @unittest.skip('Not compatible with new GCS client. See GH issue #26334.')
  def test_load_job_exception(self, exception_type, error_message):

    with mock.patch.object(bigquery_v2_client.BigqueryV2.JobsService,
                     'Insert') as mock_load_job,\
      mock.patch('apache_beam.io.gcp.internal.clients'
                 '.storage.storage_v1_client.StorageV1.ObjectsService'),\
      mock.patch('time.sleep'),\
      self.assertRaises(Exception) as exc,\
      beam.Pipeline() as p:

      mock_load_job.side_effect = exception_type(error_message)

      _ = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              custom_gcs_temp_location="gs://temp_location",
              method='FILE_LOADS'))

    mock_load_job.assert_called()
    self.assertIn(error_message, exc.exception.args[0])

  @parameterized.expand([
      param(
          exception_type=exceptions.ServiceUnavailable if exceptions else None,
          error_message='backendError'),
      param(
          exception_type=exceptions.InternalServerError if exceptions else None,
          error_message='internalError'),
  ])
  @unittest.skip('Not compatible with new GCS client. See GH issue #26334.')
  def test_copy_load_job_exception(self, exception_type, error_message):

    from apache_beam.io.gcp import bigquery_file_loads

    old_max_file_size = bigquery_file_loads._DEFAULT_MAX_FILE_SIZE
    old_max_partition_size = bigquery_file_loads._MAXIMUM_LOAD_SIZE
    old_max_files_per_partition = bigquery_file_loads._MAXIMUM_SOURCE_URIS
    bigquery_file_loads._DEFAULT_MAX_FILE_SIZE = 15
    bigquery_file_loads._MAXIMUM_LOAD_SIZE = 30
    bigquery_file_loads._MAXIMUM_SOURCE_URIS = 1

    with mock.patch.object(bigquery_v2_client.BigqueryV2.JobsService,
                        'Insert') as mock_insert_copy_job, \
      mock.patch.object(BigQueryWrapper,
                        'perform_load_job') as mock_load_job, \
      mock.patch.object(BigQueryWrapper,
                        'wait_for_bq_job'), \
      mock.patch('apache_beam.io.gcp.internal.clients'
        '.storage.storage_v1_client.StorageV1.ObjectsService'),\
      mock.patch('time.sleep'), \
      self.assertRaises(Exception) as exc, \
      beam.Pipeline() as p:

      mock_insert_copy_job.side_effect = exception_type(error_message)

      dummy_job_reference = beam.io.gcp.internal.clients.bigquery.JobReference()
      dummy_job_reference.jobId = 'job_id'
      dummy_job_reference.location = 'US'
      dummy_job_reference.projectId = 'apache-beam-testing'

      mock_load_job.return_value = dummy_job_reference

      _ = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }, {
              'columnA': 'value2'
          }, {
              'columnA': 'value3'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              custom_gcs_temp_location="gs://temp_location",
              method='FILE_LOADS'))

    bigquery_file_loads._DEFAULT_MAX_FILE_SIZE = old_max_file_size
    bigquery_file_loads._MAXIMUM_LOAD_SIZE = old_max_partition_size
    bigquery_file_loads._MAXIMUM_SOURCE_URIS = old_max_files_per_partition

    self.assertEqual(4, mock_insert_copy_job.call_count)
    self.assertIn(error_message, exc.exception.args[0])


@unittest.skipIf(
    HttpError is None or exceptions is None,
    'GCP dependencies are not installed')
class BigQueryStreamingInsertsErrorHandling(unittest.TestCase):
  def setUp(self):
    self.env_patch = mock.patch.dict(
        os.environ, {'GOOGLE_CLOUD_PROJECT': 'test-project'})
    self.env_patch.start()

  def tearDown(self):
    self.env_patch.stop()

  # Running tests with a variety of exceptions from  https://googleapis.dev
  #     /python/google-api-core/latest/_modules/google/api_core/exceptions.html.
  # Choosing some exceptions that produce reasons included in
  # bigquery_tools._NON_TRANSIENT_ERRORS and some that are not
  @parameterized.expand([
      # reason not in _NON_TRANSIENT_ERRORS for row 1 on first attempt
      # transient error retried and succeeds on second attempt, 0 rows sent to
      # failed rows
      param(
          insert_response=[
              exceptions.TooManyRequests if exceptions else None, None
          ],
          error_reason='Too Many Requests',  # not in _NON_TRANSIENT_ERRORS
          failed_rows=[]),
      # reason not in _NON_TRANSIENT_ERRORS for row 1 on both attempts, sent to
      # failed rows after hitting max_retries
      param(
          insert_response=[
              exceptions.InternalServerError if exceptions else None,
              exceptions.InternalServerError if exceptions else None
          ],
          error_reason='Internal Server Error',  # not in _NON_TRANSIENT_ERRORS
          failed_rows=['value1', 'value3', 'value5']),
      # reason in _NON_TRANSIENT_ERRORS for row 1 on both attempts, sent to
      # failed_rows after hitting max_retries
      param(
          insert_response=[
              exceptions.Forbidden if exceptions else None,
              exceptions.Forbidden if exceptions else None
          ],
          error_reason='Forbidden',  # in _NON_TRANSIENT_ERRORS
          failed_rows=['value1', 'value3', 'value5']),
  ])
  def test_insert_rows_json_exception_retry_always(
      self, insert_response, error_reason, failed_rows):
    # In this test, a pipeline will always retry all caught exception types
    # since RetryStrategy is not set and defaults to RETRY_ALWAYS
    with mock.patch('time.sleep'):
      call_counter = 0
      mock_response = mock.Mock()
      mock_response.reason = error_reason

      def store_callback(table, **kwargs):
        nonlocal call_counter
        # raise exception if insert_response element is an exception
        if insert_response[call_counter]:
          exception_type = insert_response[call_counter]
          call_counter += 1
          raise exception_type('some exception', response=mock_response)
        # return empty list if not insert_response element, indicating
        # successful call to insert_rows_json
        else:
          call_counter += 1
          return []

      client = mock.Mock()
      client.insert_rows_json.side_effect = store_callback

      # Using the bundle based direct runner to avoid pickling problems
      # with mocks.
      with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
        bq_write_out = (
            p
            | beam.Create([{
                'columnA': 'value1', 'columnB': 'value2'
            }, {
                'columnA': 'value3', 'columnB': 'value4'
            }, {
                'columnA': 'value5', 'columnB': 'value6'
            }])
            # Using _StreamToBigQuery in order to be able to pass max_retries
            # in order to limit run time of test with RETRY_ALWAYS
            | _StreamToBigQuery(
                table_reference='project:dataset.table',
                table_side_inputs=[],
                schema_side_inputs=[],
                schema='anyschema',
                batch_size=None,
                triggering_frequency=None,
                create_disposition='CREATE_NEVER',
                write_disposition=None,
                kms_key=None,
                retry_strategy=RetryStrategy.RETRY_ALWAYS,
                additional_bq_parameters=[],
                ignore_insert_ids=False,
                ignore_unknown_columns=False,
                with_auto_sharding=False,
                test_client=client,
                max_retries=len(insert_response) - 1,
                num_streaming_keys=500))

        failed_values = (
            bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS]
            | beam.Map(lambda x: x[1]['columnA']))

        assert_that(failed_values, equal_to(failed_rows))

  # Running tests with a variety of exceptions from  https://googleapis.dev
  #     /python/google-api-core/latest/_modules/google/api_core/exceptions.html.
  # Choosing some exceptions that produce reasons that are included in
  # bigquery_tools._NON_TRANSIENT_ERRORS and some that are not
  @parameterized.expand([
      param(
          # not in _NON_TRANSIENT_ERRORS
          exception_type=exceptions.BadGateway if exceptions else None,
          error_reason='Bad Gateway'),
      param(
          # in _NON_TRANSIENT_ERRORS
          exception_type=exceptions.Unauthorized if exceptions else None,
          error_reason='Unauthorized'),
  ])
  @mock.patch('time.sleep')
  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_insert_rows_json_exception_retry_never(
      self, mock_send, unused_mock_sleep, exception_type, error_reason):
    # In this test, a pipeline will never retry caught exception types
    # since RetryStrategy is set to RETRY_NEVER
    mock_response = mock.Mock()
    mock_response.reason = error_reason
    mock_send.side_effect = [
        exception_type('some exception', response=mock_response)
    ]

    with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
      bq_write_out = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }, {
              'columnA': 'value2'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              method='STREAMING_INSERTS',
              insert_retry_strategy=RetryStrategy.RETRY_NEVER))
      failed_values = (
          bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS_WITH_ERRORS]
          | beam.Map(lambda x: x[1]['columnA']))

      assert_that(failed_values, equal_to(['value1', 'value2']))

    self.assertEqual(1, mock_send.call_count)

  # Running tests with a variety of exceptions from  https://googleapis.dev
  #     /python/google-api-core/latest/_modules/google/api_core/exceptions.html.
  # Choosing some exceptions that produce reasons that are included in
  # bigquery_tools._NON_TRANSIENT_ERRORS and some that are not
  @parameterized.expand([
      param(
          exception_type=exceptions.DeadlineExceeded if exceptions else None,
          error_reason='Deadline Exceeded',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.Conflict if exceptions else None,
          error_reason='Conflict',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.TooManyRequests if exceptions else None,
          error_reason='Too Many Requests',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.InternalServerError if exceptions else None,
          error_reason='Internal Server Error',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.BadGateway if exceptions else None,
          error_reason='Bad Gateway',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.ServiceUnavailable if exceptions else None,
          error_reason='Service Unavailable',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.GatewayTimeout if exceptions else None,
          error_reason='Gateway Timeout',  # not in _NON_TRANSIENT_ERRORS
          failed_values=[],
          expected_call_count=2),
      param(
          exception_type=exceptions.BadRequest if exceptions else None,
          error_reason='Bad Request',  # in _NON_TRANSIENT_ERRORS
          failed_values=['value1', 'value2'],
          expected_call_count=1),
      param(
          exception_type=exceptions.Unauthorized if exceptions else None,
          error_reason='Unauthorized',  # in _NON_TRANSIENT_ERRORS
          failed_values=['value1', 'value2'],
          expected_call_count=1),
      param(
          exception_type=exceptions.Forbidden if exceptions else None,
          error_reason='Forbidden',  # in _NON_TRANSIENT_ERRORS
          failed_values=['value1', 'value2'],
          expected_call_count=1),
      param(
          exception_type=exceptions.NotFound if exceptions else None,
          error_reason='Not Found',  # in _NON_TRANSIENT_ERRORS
          failed_values=['value1', 'value2'],
          expected_call_count=1),
      param(
          exception_type=exceptions.MethodNotImplemented
          if exceptions else None,
          error_reason='Not Implemented',  # in _NON_TRANSIENT_ERRORS
          failed_values=['value1', 'value2'],
          expected_call_count=1),
  ])
  @mock.patch('time.sleep')
  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_insert_rows_json_exception_retry_on_transient_error(
      self,
      mock_send,
      unused_mock_sleep,
      exception_type,
      error_reason,
      failed_values,
      expected_call_count):
    # In this test, a pipeline will only retry caught exception types
    # with reasons that are not in _NON_TRANSIENT_ERRORS since RetryStrategy is
    # set to RETRY_ON_TRANSIENT_ERROR
    mock_response = mock.Mock()
    mock_response.reason = error_reason
    mock_send.side_effect = [
        exception_type('some exception', response=mock_response),
        # Return no exception and no errors on 2nd call, if there is a 2nd call
        []
    ]

    with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
      bq_write_out = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }, {
              'columnA': 'value2'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              method='STREAMING_INSERTS',
              insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR))
      failed_values_out = (
          bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS]
          | beam.Map(lambda x: x[1]['columnA']))

      assert_that(failed_values_out, equal_to(failed_values))
    self.assertEqual(expected_call_count, mock_send.call_count)

  # Running tests with persistent exceptions with exception types not
  # caught in BigQueryWrapper._insert_all_rows but retriable by
  # retry.with_exponential_backoff
  @parameterized.expand([
      param(
          exception_type=requests.exceptions.ConnectionError,
          error_message='some connection error'),
      param(
          exception_type=requests.exceptions.Timeout,
          error_message='some timeout error'),
  ])
  @mock.patch('time.sleep')
  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_insert_rows_json_persistent_retriable_exception(
      self, mock_send, unused_mock_sleep, exception_type, error_message):
    # In this test, each insert_rows_json call will result in an exception
    # and be retried with retry.with_exponential_backoff until MAX_RETRIES is
    # reached
    mock_send.side_effect = exception_type(error_message)

    # Expecting 1 initial call plus maximum number of retries
    expected_call_count = 1 + bigquery_tools.MAX_RETRIES

    # This relies on runner-specific mocking behavior which can be
    # inconsistent on Prism.
    with self.assertRaises(Exception) as exc:
      with beam.Pipeline('FnApiRunner') as p:
        _ = (
            p
            | beam.Create([{
                'columnA': 'value1'
            }, {
                'columnA': 'value2'
            }])
            | WriteToBigQuery(
                table='project:dataset.table',
                schema={
                    'fields': [{
                        'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                    }]
                },
                create_disposition='CREATE_NEVER',
                method='STREAMING_INSERTS'))

    self.assertEqual(expected_call_count, mock_send.call_count)
    self.assertIn(error_message, exc.exception.args[0])

  # Running tests with intermittent exceptions with exception types not
  # caught in BigQueryWrapper._insert_all_rows but retriable by
  # retry.with_exponential_backoff
  @parameterized.expand([
      param(
          exception_type=requests.exceptions.ConnectionError,
          error_message='some connection error'),
      param(
          exception_type=requests.exceptions.Timeout,
          error_message='some timeout error'),
  ])
  @mock.patch('time.sleep')
  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_insert_rows_json_intermittent_retriable_exception(
      self, mock_send, unused_mock_sleep, exception_type, error_message):
    # In this test, the first 2 insert_rows_json calls will result in an
    # exception and be retried with retry.with_exponential_backoff. The last
    # call will not raise an exception and will succeed.
    mock_send.side_effect = [
        exception_type(error_message), exception_type(error_message), []
    ]

    # This relies on DirectRunner-specific mocking behavior which can be
    # inconsistent on Prism
    with beam.Pipeline('FnApiRunner') as p:
      _ = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }, {
              'columnA': 'value2'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              method='STREAMING_INSERTS'))

    self.assertEqual(3, mock_send.call_count)

  # Running tests with a variety of error reasons from
  # https://cloud.google.com/bigquery/docs/error-messages
  # This covers the scenario when
  # the google.cloud.bigquery.Client.insert_rows_json call returns an error list
  # rather than raising an exception.
  # Choosing some error reasons that are included in
  # bigquery_tools._NON_TRANSIENT_ERRORS and some that are not
  @parameterized.expand([
      # reason in _NON_TRANSIENT_ERRORS for row 1, sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }],
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }],
          ],
          failed_rows=['value1']),
      # reason in _NON_TRANSIENT_ERRORS for row 1
      # reason not in _NON_TRANSIENT_ERRORS for row 2 on 1st run
      # row 1 sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }, {
                  'index': 1, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }],
          ],
          failed_rows=['value1']),
      # reason not in _NON_TRANSIENT_ERRORS for row 1 on first attempt
      # transient error succeeds on second attempt, 0 rows sent to failed rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
              [],
          ],
          failed_rows=[]),
  ])
  def test_insert_rows_json_errors_retry_always(
      self, insert_response, failed_rows, unused_sleep_mock=None):
    # In this test, a pipeline will always retry all errors
    # since RetryStrategy is not set and defaults to RETRY_ALWAYS
    with mock.patch('time.sleep'):
      call_counter = 0

      def store_callback(table, **kwargs):
        nonlocal call_counter
        response = insert_response[call_counter]
        call_counter += 1
        return response

      client = mock.Mock()
      client.insert_rows_json = mock.Mock(side_effect=store_callback)

      # Using the bundle based direct runner to avoid pickling problems
      # with mocks.
      with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
        bq_write_out = (
            p
            | beam.Create([{
                'columnA': 'value1', 'columnB': 'value2'
            }, {
                'columnA': 'value3', 'columnB': 'value4'
            }, {
                'columnA': 'value5', 'columnB': 'value6'
            }])
            # Using _StreamToBigQuery in order to be able to pass max_retries
            # in order to limit run time of test with RETRY_ALWAYS
            | _StreamToBigQuery(
                table_reference='project:dataset.table',
                table_side_inputs=[],
                schema_side_inputs=[],
                schema='anyschema',
                batch_size=None,
                triggering_frequency=None,
                create_disposition='CREATE_NEVER',
                write_disposition=None,
                kms_key=None,
                retry_strategy=RetryStrategy.RETRY_ALWAYS,
                additional_bq_parameters=[],
                ignore_insert_ids=False,
                ignore_unknown_columns=False,
                with_auto_sharding=False,
                test_client=client,
                max_retries=len(insert_response) - 1,
                num_streaming_keys=500))

        failed_values = (
            bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS]
            | beam.Map(lambda x: x[1]['columnA']))

        assert_that(failed_values, equal_to(failed_rows))

  # Running tests with a variety of error reasons from
  # https://cloud.google.com/bigquery/docs/error-messages
  # This covers the scenario when
  # the google.cloud.bigquery.Client.insert_rows_json call returns an error list
  # rather than raising an exception.
  # Choosing some error reasons that are included in
  # bigquery_tools._NON_TRANSIENT_ERRORS and some that are not
  @parameterized.expand([
      # reason in _NON_TRANSIENT_ERRORS for row 1, sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalidQuery'
                  }]
              }],
          ],
          streaming=False),
      # reason not in _NON_TRANSIENT_ERRORS for row 1, sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
          ],
          streaming=False),
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }],
          ],
          streaming=True),
      # reason not in _NON_TRANSIENT_ERRORS for row 1, sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
          ],
          streaming=True),
  ])
  @mock.patch('time.sleep')
  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_insert_rows_json_errors_retry_never(
      self, mock_send, unused_mock_sleep, insert_response, streaming):
    # In this test, a pipeline will never retry errors since RetryStrategy is
    # set to RETRY_NEVER
    mock_send.side_effect = insert_response
    opt = StandardOptions()
    opt.streaming = streaming
    with beam.Pipeline(runner='BundleBasedDirectRunner', options=opt) as p:
      bq_write_out = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }, {
              'columnA': 'value2'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              method='STREAMING_INSERTS',
              insert_retry_strategy=RetryStrategy.RETRY_NEVER))
      failed_values = (
          bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS_WITH_ERRORS]
          | beam.Map(lambda x: x[1]['columnA']))

      assert_that(failed_values, equal_to(['value1']))

    self.assertEqual(1, mock_send.call_count)

  # Running tests with a variety of error reasons from
  # https://cloud.google.com/bigquery/docs/error-messages
  # This covers the scenario when
  # the google.cloud.bigquery.Client.insert_rows_json call returns an error list
  # rather than raising an exception.
  # Choosing some error reasons that are included in
  # bigquery_tools._NON_TRANSIENT_ERRORS and some that are not
  @parameterized.expand([
      # reason in _NON_TRANSIENT_ERRORS for row 1, sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }],
          ],
          failed_rows=['value1'],
          streaming=False),
      # reason not in _NON_TRANSIENT_ERRORS for row 1 on 1st attempt
      # transient error succeeds on 2nd attempt, 0 rows sent to failed rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
              [],
          ],
          failed_rows=[],
          streaming=False),
      # reason in _NON_TRANSIENT_ERRORS for row 1
      # reason not in _NON_TRANSIENT_ERRORS for row 2 on 1st and 2nd attempt
      # all rows with errors are retried when any row has a retriable error
      # row 1 sent to failed_rows after final attempt
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }, {
                  'index': 1, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
              [
                  {
                      'index': 0, 'errors': [{
                          'reason': 'invalid'
                      }]
                  },
              ],
          ],
          failed_rows=['value1'],
          streaming=False),
      # reason in _NON_TRANSIENT_ERRORS for row 1, sent to failed_rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }],
          ],
          failed_rows=['value1'],
          streaming=True),
      # reason not in _NON_TRANSIENT_ERRORS for row 1 on 1st attempt
      # transient error succeeds on 2nd attempt, 0 rows sent to failed rows
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
              [],
          ],
          failed_rows=[],
          streaming=True),
      # reason in _NON_TRANSIENT_ERRORS for row 1
      # reason not in _NON_TRANSIENT_ERRORS for row 2 on 1st and 2nd attempt
      # all rows with errors are retried when any row has a retriable error
      # row 1 sent to failed_rows after final attempt
      param(
          insert_response=[
              [{
                  'index': 0, 'errors': [{
                      'reason': 'invalid'
                  }]
              }, {
                  'index': 1, 'errors': [{
                      'reason': 'internalError'
                  }]
              }],
              [
                  {
                      'index': 0, 'errors': [{
                          'reason': 'invalid'
                      }]
                  },
              ],
          ],
          failed_rows=['value1'],
          streaming=True),
  ])
  @mock.patch('time.sleep')
  @mock.patch('google.cloud.bigquery.Client.insert_rows_json')
  def test_insert_rows_json_errors_retry_on_transient_error(
      self,
      mock_send,
      unused_mock_sleep,
      insert_response,
      failed_rows,
      streaming=False):
    # In this test, a pipeline will only retry errors with reasons that are not
    # in _NON_TRANSIENT_ERRORS since RetryStrategy is set to
    # RETRY_ON_TRANSIENT_ERROR
    call_counter = 0

    def store_callback(table, **kwargs):
      nonlocal call_counter
      response = insert_response[call_counter]
      call_counter += 1
      return response

    mock_send.side_effect = store_callback

    opt = StandardOptions()
    opt.streaming = streaming

    # Using the bundle based direct runner to avoid pickling problems
    # with mocks.
    with beam.Pipeline(runner='BundleBasedDirectRunner', options=opt) as p:
      bq_write_out = (
          p
          | beam.Create([{
              'columnA': 'value1'
          }, {
              'columnA': 'value2'
          }, {
              'columnA': 'value3'
          }])
          | WriteToBigQuery(
              table='project:dataset.table',
              schema={
                  'fields': [{
                      'name': 'columnA', 'type': 'STRING', 'mode': 'NULLABLE'
                  }]
              },
              create_disposition='CREATE_NEVER',
              method='STREAMING_INSERTS',
              insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR))

      failed_values = (
          bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS]
          | beam.Map(lambda x: x[1]['columnA']))

      assert_that(failed_values, equal_to(failed_rows))


def test_with_batched_input_exceeds_size_limit(self):
  from apache_beam.transforms import window
  from apache_beam.utils.windowed_value import WindowedValue

  client = mock.Mock()
  client.tables.Get.return_value = bigquery.Table(
      tableReference=bigquery.TableReference(
          projectId='project-id', datasetId='dataset_id', tableId='table_id'))
  client.insert_rows_json.return_value = []
  fn = beam.io.gcp.bigquery.BigQueryWriteFn(
      batch_size=10,
      create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
      write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
      kms_key=None,
      with_batched_input=True,
      max_insert_payload_size=500,  # Small size to trigger the check
      test_client=client)

  fn.start_bundle()

  # Create rows where the third one exceeds the size limit
  rows = [
      ({
          'month': 1
      }, 'insertid1'),
      ({
          'month': 2
      }, 'insertid2'),
      ({
          'columnA': 'large_string' * 100
      }, 'insertid3')  # This exceeds 500 bytes
  ]

  # Create a windowed value for testing
  test_window = window.GlobalWindow()
  test_timestamp = window.MIN_TIMESTAMP
  windowed_value = WindowedValue(None, test_timestamp, [test_window])

  # Process the batched input
  result = fn.process(('project-id:dataset_id.table_id', rows), windowed_value)

  # Convert generator to list to check results
  failed_rows = list(result)

  # Should have 2 failed outputs (FAILED_ROWS_WITH_ERRORS and FAILED_ROWS)
  self.assertEqual(len(failed_rows), 2)

  # Check that the large row was sent to DLQ
  failed_with_errors = [
      r for r in failed_rows if r.tag == fn.FAILED_ROWS_WITH_ERRORS
  ]
  failed_without_errors = [r for r in failed_rows if r.tag == fn.FAILED_ROWS]

  self.assertEqual(len(failed_with_errors), 1)
  self.assertEqual(len(failed_without_errors), 1)

  # Verify the error message
  destination, row, error = failed_with_errors[0].value.value
  self.assertEqual(destination, 'project-id:dataset_id.table_id')
  self.assertEqual(row, {'columnA': 'large_string' * 100})
  self.assertIn('exceeds the maximum insert payload size', error)

  # Verify that only the valid rows were sent to BigQuery
  self.assertTrue(client.insert_rows_json.called)
  # Check that the rows were inserted (might be in multiple batches)
  total_rows = []
  for call in client.insert_rows_json.call_args_list:
    total_rows.extend(call[1]['json_rows'])

  self.assertEqual(len(total_rows), 2)
  self.assertEqual(total_rows[0], {'month': 1})
  self.assertEqual(total_rows[1], {'month': 2})


def test_with_batched_input_splits_large_batch(self):
  from apache_beam.transforms import window
  from apache_beam.utils.windowed_value import WindowedValue

  client = mock.Mock()
  client.tables.Get.return_value = bigquery.Table(
      tableReference=bigquery.TableReference(
          projectId='project-id', datasetId='dataset_id', tableId='table_id'))
  client.insert_rows_json.return_value = []
  create_disposition = beam.io.BigQueryDisposition.CREATE_IF_NEEDED
  write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

  fn = beam.io.gcp.bigquery.BigQueryWriteFn(
      batch_size=10,
      create_disposition=create_disposition,
      write_disposition=write_disposition,
      kms_key=None,
      with_batched_input=True,
      max_insert_payload_size=800,  # Small size to force batch splitting
      test_client=client)

  fn.start_bundle()

  # Create rows that together exceed the batch size limit.
  # Each row with 'data' * 10 is about 200 bytes
  # So 2 rows should fit, 3rd should cause flush.
  rows = [
      ({
          'data': 'x' * 10
      }, 'insertid1'),
      ({
          'data': 'y' * 10
      }, 'insertid2'),
      ({
          'data': 'z' * 10
      }, 'insertid3'),  # This should go in second batch
  ]

  # Create a windowed value for testing
  test_window = window.GlobalWindow()
  test_timestamp = window.MIN_TIMESTAMP
  windowed_value = WindowedValue(None, test_timestamp, [test_window])

  # Process the batched input
  result = fn.process(('project-id:dataset_id.table_id', rows), windowed_value)

  # Convert generator to list (should be empty as no failures)
  failed_rows = list(result)
  self.assertEqual(len(failed_rows), 0)

  # With 800 byte limit and ~341 byte rows
  # we should be able to fit 2 rows per batch.
  # So we expect 2 calls: [row1, row2] and [row3]
  self.assertEqual(client.insert_rows_json.call_count, 2)

  # Check first batch (2 rows)
  first_call = client.insert_rows_json.call_args_list[0][1]
  self.assertEqual(len(first_call['json_rows']), 2)
  self.assertEqual(first_call['json_rows'][0], {'data': 'x' * 10})
  self.assertEqual(first_call['json_rows'][1], {'data': 'y' * 10})

  # Check second batch (1 row)
  second_call = client.insert_rows_json.call_args_list[1][1]
  self.assertEqual(len(second_call['json_rows']), 1)
  self.assertEqual(second_call['json_rows'][0], {'data': 'z' * 10})


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class BigQueryStreamingInsertTransformTests(unittest.TestCase):
  def _retry_test_writer(self, responses, **kwargs):
    client = mock.Mock()
    client.insert_rows_json.side_effect = responses
    fn = beam_bq.BigQueryWriteFn(
        batch_size=1,
        create_disposition=beam_bq.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam_bq.BigQueryDisposition.WRITE_APPEND,
        with_batched_input=True,
        test_client=client,
        **kwargs)
    fn.start_bundle()
    return fn, client

  def _process_retry_batch(
      self, fn, month, destination='project-id:dataset_id.table_id'):
    return fn.process(
        (destination, [({
            'month': month
        }, 'insertid%d' % month)]),
        window_value=beam.transforms.window.GlobalWindows.windowed_value(None))

  @parameterized.expand([
      ('same_destination', 'project-id:dataset_id.table_id'),
      ('different_destination', 'project-id:dataset_id.other_table'),
  ])
  @mock.patch('apache_beam.io.gcp.bigquery.time.sleep')
  def test_successful_batches_do_not_consume_retries(
      self, unused_name, destination, sleep):
    errors = [{'index': 0, 'errors': [{'reason': 'backendError'}]}]
    fn, client = self._retry_test_writer([[], errors, []], max_retries=1)

    self.assertEqual([], self._process_retry_batch(fn, 1))
    self.assertEqual([], self._process_retry_batch(fn, 2, destination))

    self.assertEqual([[{
        'month': 1
    }], [{
        'month': 2
    }], [{
        'month': 2
    }]],
                     [
                         call.kwargs['json_rows']
                         for call in client.insert_rows_json.call_args_list
                     ])
    self.assertEqual([['insertid1'], ['insertid2'], ['insertid2']],
                     [
                         call.kwargs['row_ids']
                         for call in client.insert_rows_json.call_args_list
                     ])
    sleep.assert_called_once()

  @mock.patch('apache_beam.io.gcp.bigquery.time.sleep')
  def test_exhausted_batch_does_not_consume_next_batch_retries(self, sleep):
    errors = [{'index': 0, 'errors': [{'reason': 'backendError'}]}]
    fn, client = self._retry_test_writer(
        [errors, errors, errors, []], max_retries=1)

    failed = self._process_retry_batch(fn, 1)
    self.assertEqual([('project-id:dataset_id.table_id', {
        'month': 1
    })],
                     [
                         output.value.value for output in failed
                         if output.tag == beam_bq.BigQueryWriteFn.FAILED_ROWS
                     ])
    self.assertEqual([], self._process_retry_batch(fn, 2))
    self.assertEqual(4, client.insert_rows_json.call_count)
    self.assertEqual(2, sleep.call_count)

  @mock.patch('apache_beam.io.gcp.bigquery.time.sleep')
  def test_successful_batches_do_not_increase_retry_backoff(self, sleep):
    errors = [{'index': 0, 'errors': [{'reason': 'backendError'}]}]
    fn, client = self._retry_test_writer([[]] * 20 + [errors, errors, []])

    for month in range(21):
      self.assertEqual([], self._process_retry_batch(fn, month))

    self.assertEqual(23, client.insert_rows_json.call_count)
    self.assertEqual(2, sleep.call_count)
    first_delay = sleep.call_args_list[0].args[0]
    second_delay = sleep.call_args_list[1].args[0]
    self.assertGreaterEqual(first_delay, 0.1)
    self.assertLessEqual(first_delay, 0.2)
    self.assertGreaterEqual(second_delay, 0.2)
    self.assertLessEqual(second_delay, 0.4)

  @mock.patch('apache_beam.io.gcp.bigquery.time.sleep')
  def test_zero_retries_attempts_each_batch_once(self, sleep):
    errors = [{'index': 0, 'errors': [{'reason': 'backendError'}]}]
    fn, client = self._retry_test_writer([errors, []], max_retries=0)

    failed = self._process_retry_batch(fn, 1)
    self.assertEqual([('project-id:dataset_id.table_id', {
        'month': 1
    })],
                     [
                         output.value.value for output in failed
                         if output.tag == beam_bq.BigQueryWriteFn.FAILED_ROWS
                     ])
    self.assertEqual([], self._process_retry_batch(fn, 2))
    self.assertEqual(2, client.insert_rows_json.call_count)
    sleep.assert_not_called()

  def test_dofn_client_process_performs_batching(self):
    client = mock.Mock()
    client.tables.Get.return_value = bigquery.Table(
        tableReference=bigquery.TableReference(
            projectId='project-id', datasetId='dataset_id', tableId='table_id'))
    client.insert_rows_json.return_value = []
    create_disposition = beam.io.BigQueryDisposition.CREATE_NEVER
    write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

    fn = beam.io.gcp.bigquery.BigQueryWriteFn(
        batch_size=2,
        create_disposition=create_disposition,
        write_disposition=write_disposition,
        kms_key=None,
        test_client=client)

    fn.process(('project-id:dataset_id.table_id', {'month': 1}))

    # InsertRows not called as batch size is not hit yet
    self.assertFalse(client.insert_rows_json.called)

  def test_dofn_client_process_flush_called(self):
    client = mock.Mock()
    client.tables.Get.return_value = bigquery.Table(
        tableReference=bigquery.TableReference(
            projectId='project-id', datasetId='dataset_id', tableId='table_id'))
    client.insert_rows_json.return_value = []
    create_disposition = beam.io.BigQueryDisposition.CREATE_NEVER
    write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

    fn = beam.io.gcp.bigquery.BigQueryWriteFn(
        batch_size=2,
        create_disposition=create_disposition,
        write_disposition=write_disposition,
        kms_key=None,
        test_client=client)

    fn.start_bundle()
    fn.process(('project-id:dataset_id.table_id', ({'month': 1}, 'insertid1')))
    fn.process(('project-id:dataset_id.table_id', ({'month': 2}, 'insertid2')))
    fn.finish_bundle()
    # InsertRows called as batch size is hit
    self.assertTrue(client.insert_rows_json.called)

  def test_dofn_client_finish_bundle_flush_called(self):
    client = mock.Mock()
    client.tables.Get.return_value = bigquery.Table(
        tableReference=bigquery.TableReference(
            projectId='project-id', datasetId='dataset_id', tableId='table_id'))
    client.insert_rows_json.return_value = []
    create_disposition = beam.io.BigQueryDisposition.CREATE_IF_NEEDED
    write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

    fn = beam.io.gcp.bigquery.BigQueryWriteFn(
        batch_size=2,
        create_disposition=create_disposition,
        write_disposition=write_disposition,
        kms_key=None,
        test_client=client)

    fn.start_bundle()

    # Destination is a tuple of (destination, schema) to ensure the table is
    # created.
    fn.process(('project-id:dataset_id.table_id', ({'month': 1}, 'insertid3')))

    self.assertTrue(client.tables.Get.called)
    # InsertRows not called as batch size is not hit
    self.assertFalse(client.insert_rows_json.called)

    fn.finish_bundle()
    # InsertRows called in finish bundle
    self.assertTrue(client.insert_rows_json.called)

  def test_dofn_client_no_records(self):
    client = mock.Mock()
    client.tables.Get.return_value = bigquery.Table(
        tableReference=bigquery.TableReference(
            projectId='project-id', datasetId='dataset_id', tableId='table_id'))
    client.tabledata.InsertAll.return_value = \
      bigquery.TableDataInsertAllResponse(insertErrors=[])
    create_disposition = beam.io.BigQueryDisposition.CREATE_NEVER
    write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

    fn = beam.io.gcp.bigquery.BigQueryWriteFn(
        batch_size=2,
        create_disposition=create_disposition,
        write_disposition=write_disposition,
        kms_key=None,
        test_client=client)

    fn.start_bundle()
    # InsertRows not called as batch size is not hit
    self.assertFalse(client.tabledata.InsertAll.called)

    fn.finish_bundle()
    # InsertRows not called in finish bundle as no records
    self.assertFalse(client.tabledata.InsertAll.called)

  def test_with_batched_input(self):
    client = mock.Mock()
    client.tables.Get.return_value = bigquery.Table(
        tableReference=bigquery.TableReference(
            projectId='project-id', datasetId='dataset_id', tableId='table_id'))
    client.insert_rows_json.return_value = []
    create_disposition = beam.io.BigQueryDisposition.CREATE_IF_NEEDED
    write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

    fn = beam.io.gcp.bigquery.BigQueryWriteFn(
        batch_size=10,
        create_disposition=create_disposition,
        write_disposition=write_disposition,
        kms_key=None,
        with_batched_input=True,
        test_client=client)

    fn.start_bundle()

    # Destination is a tuple of (destination, schema) to ensure the table is
    # created.
    fn.process((
        'project-id:dataset_id.table_id',
        [({
            'month': 1
        }, 'insertid3'), ({
            'month': 2
        }, 'insertid2'), ({
            'month': 3
        }, 'insertid1')]))

    # InsertRows called since the input is already batched.
    self.assertTrue(client.insert_rows_json.called)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class PipelineBasedStreamingInsertTest(_TestCaseWithTempDirCleanUp):
  @mock.patch('time.sleep')
  def test_failure_has_same_insert_ids(self, unused_mock_sleep):
    tempdir = '%s%s' % (self._new_tempdir(), os.sep)
    file_name_1 = os.path.join(tempdir, 'file1')
    file_name_2 = os.path.join(tempdir, 'file2')

    def store_callback(table, **kwargs):
      insert_ids = [r for r in kwargs['row_ids']]
      colA_values = [r['columnA'] for r in kwargs['json_rows']]
      json_output = {'insertIds': insert_ids, 'colA_values': colA_values}
      # The first time we try to insert, we save those insertions in
      # file insert_calls1.
      if not os.path.exists(file_name_1):
        with open(file_name_1, 'w') as f:
          json.dump(json_output, f)
        raise RuntimeError()
      else:
        with open(file_name_2, 'w') as f:
          json.dump(json_output, f)

      return []

    client = mock.Mock()
    client.insert_rows_json = mock.Mock(side_effect=store_callback)

    # Using the bundle based direct runner to avoid pickling problems
    # with mocks.
    with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
      _ = (
          p
          | beam.Create([{
              'columnA': 'value1', 'columnB': 'value2'
          }, {
              'columnA': 'value3', 'columnB': 'value4'
          }, {
              'columnA': 'value5', 'columnB': 'value6'
          }])
          | _StreamToBigQuery(
              table_reference='project:dataset.table',
              table_side_inputs=[],
              schema_side_inputs=[],
              schema='anyschema',
              batch_size=None,
              triggering_frequency=None,
              create_disposition='CREATE_NEVER',
              write_disposition=None,
              kms_key=None,
              retry_strategy=None,
              additional_bq_parameters=[],
              ignore_insert_ids=False,
              ignore_unknown_columns=False,
              with_auto_sharding=False,
              test_client=client,
              num_streaming_keys=500))

    with open(file_name_1) as f1, open(file_name_2) as f2:
      self.assertEqual(json.load(f1), json.load(f2))

  @parameterized.expand([
      param(retry_strategy=RetryStrategy.RETRY_ALWAYS),
      param(retry_strategy=RetryStrategy.RETRY_NEVER),
      param(retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR),
  ])
  def test_failure_in_some_rows_does_not_duplicate(self, retry_strategy=None):
    with mock.patch('time.sleep'):
      # In this test we simulate a failure to write out two out of three rows.
      # Rows 'value1' and 'value5' fail to be written on the first attempt, and
      # then succeed on the next attempt (if there is one).
      tempdir = '%s%s' % (self._new_tempdir(), os.sep)
      file_name_1 = os.path.join(tempdir, 'file1_partial')
      file_name_2 = os.path.join(tempdir, 'file2_partial')

      # Errors to return on the first attempt, keyed by 'columnA' of the failed
      # rows. Failed rows are identified by their value rather than by their
      # position in the batch, since _StreamToBigQuery assigns random shard
      # keys and reshuffles the rows, so the order in which they reach the
      # client is not guaranteed to match the input order.
      first_attempt_errors = {
          'value1': [{
              'reason': 'i dont like this row'
          }, {
              'reason': 'its bad'
          }],
          'value5': [{
              'reason': 'i het this row'
          }, {
              'reason': 'its no gud'
          }],
      }

      def store_callback(table, **kwargs):
        insert_ids = [r for r in kwargs['row_ids']]
        colA_values = [r['columnA'] for r in kwargs['json_rows']]

        # The first time this function is called, all rows are included
        # so we need to filter out 'failed' rows.
        passed_indices = [
            i for i, value in enumerate(colA_values)
            if value not in first_attempt_errors
        ]
        json_output_1 = {
            'insertIds': [insert_ids[i] for i in passed_indices],
            'colA_values': [colA_values[i] for i in passed_indices]
        }
        # The second time this function is called, only the rows that failed
        # the first time are included, so we don't need to filter any of them.
        # We just write them all out.
        json_output_2 = {'insertIds': insert_ids, 'colA_values': colA_values}

        # The first time we try to insert, we save those insertions in
        # file insert_calls1.
        if not os.path.exists(file_name_1):
          with open(file_name_1, 'w') as f:
            json.dump(json_output_1, f)
          return [{
              'index': i, 'errors': first_attempt_errors[value]
          } for i, value in enumerate(colA_values)
                  if value in first_attempt_errors]
        else:
          with open(file_name_2, 'w') as f:
            json.dump(json_output_2, f)
            return []

      client = mock.Mock()
      client.insert_rows_json = mock.Mock(side_effect=store_callback)

      # The expected rows to be inserted according to the insert strategy
      if retry_strategy == RetryStrategy.RETRY_NEVER:
        result = ['value3']
      else:  # RETRY_ALWAYS and RETRY_ON_TRANSIENT_ERRORS should insert all rows
        result = ['value1', 'value3', 'value5']

      # Using the bundle based direct runner to avoid pickling problems
      # with mocks.
      with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
        bq_write_out = (
            p
            | beam.Create([{
                'columnA': 'value1', 'columnB': 'value2'
            }, {
                'columnA': 'value3', 'columnB': 'value4'
            }, {
                'columnA': 'value5', 'columnB': 'value6'
            }])
            | _StreamToBigQuery(
                table_reference='project:dataset.table',
                table_side_inputs=[],
                schema_side_inputs=[],
                schema='anyschema',
                batch_size=None,
                triggering_frequency=None,
                create_disposition='CREATE_NEVER',
                write_disposition=None,
                kms_key=None,
                retry_strategy=retry_strategy,
                additional_bq_parameters=[],
                ignore_insert_ids=False,
                ignore_unknown_columns=False,
                with_auto_sharding=False,
                test_client=client,
                num_streaming_keys=500))

        failed_values = (
            bq_write_out[beam_bq.BigQueryWriteFn.FAILED_ROWS_WITH_ERRORS]
            | beam.Map(lambda x: x[1]['columnA']))

        assert_that(
            failed_values,
            equal_to(list({'value1', 'value3', 'value5'}.difference(result))))

      data1 = _load_or_default(file_name_1)
      data2 = _load_or_default(file_name_2)

      self.assertListEqual(
          sorted(data1.get('colA_values', []) + data2.get('colA_values', [])),
          result)
      self.assertEqual(len(data1['colA_values']), 1)

  @parameterized.expand([
      param(with_auto_sharding=False),
      param(with_auto_sharding=True),
  ])
  def test_batch_size_with_auto_sharding(self, with_auto_sharding):
    tempdir = '%s%s' % (self._new_tempdir(), os.sep)
    file_name_1 = os.path.join(tempdir, 'file1')
    file_name_2 = os.path.join(tempdir, 'file2')

    def store_callback(table, **kwargs):
      insert_ids = [r for r in kwargs['row_ids']]
      colA_values = [r['columnA'] for r in kwargs['json_rows']]
      json_output = {'insertIds': insert_ids, 'colA_values': colA_values}
      # Expect two batches of rows will be inserted. Store them separately.
      if not os.path.exists(file_name_1):
        with open(file_name_1, 'w') as f:
          json.dump(json_output, f)
      else:
        with open(file_name_2, 'w') as f:
          json.dump(json_output, f)

      return []

    client = mock.Mock()
    client.insert_rows_json = mock.Mock(side_effect=store_callback)

    # Using the bundle based direct runner to avoid pickling problems
    # with mocks.
    with beam.Pipeline(runner='BundleBasedDirectRunner') as p:
      _ = (
          p
          | beam.Create([{
              'columnA': 'value1', 'columnB': 'value2'
          }, {
              'columnA': 'value3', 'columnB': 'value4'
          }, {
              'columnA': 'value5', 'columnB': 'value6'
          }])
          | _StreamToBigQuery(
              table_reference='project:dataset.table',
              table_side_inputs=[],
              schema_side_inputs=[],
              schema='anyschema',
              # Set a batch size such that the input elements will be inserted
              # in 2 batches.
              batch_size=2,
              triggering_frequency=None,
              create_disposition='CREATE_NEVER',
              write_disposition=None,
              kms_key=None,
              retry_strategy=None,
              additional_bq_parameters=[],
              ignore_insert_ids=False,
              ignore_unknown_columns=False,
              with_auto_sharding=with_auto_sharding,
              test_client=client,
              num_streaming_keys=500))

    with open(file_name_1) as f1, open(file_name_2) as f2:
      out1 = json.load(f1)['colA_values']
      out2 = json.load(f2)['colA_values']
      out_all = out1 + out2
      out_all.sort()
      self.assertEqual(out_all, ['value1', 'value3', 'value5'])
      self.assertEqual(len(out1), 2)
      self.assertEqual(len(out2), 1)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class BigQueryStreamingInsertTransformIntegrationTests(unittest.TestCase):
  BIG_QUERY_DATASET_ID = 'python_bq_streaming_inserts_'

  def setUp(self):
    self.test_pipeline = TestPipeline(is_integration_test=True)
    self.runner_name = type(self.test_pipeline.runner).__name__
    self.project = self.test_pipeline.get_option('project')

    self.dataset_id = '%s%d%s' % (
        self.BIG_QUERY_DATASET_ID, int(time.time()), secrets.token_hex(3))
    self.bigquery_client = bigquery_tools.BigQueryWrapper()
    self.bigquery_client.get_or_create_dataset(self.project, self.dataset_id)
    self.output_table = "%s.output_table" % (self.dataset_id)
    _LOGGER.info(
        "Created dataset %s in project %s", self.dataset_id, self.project)

  @pytest.mark.it_postcommit
  def test_value_provider_transform(self):
    output_table_1 = '%s%s' % (self.output_table, 1)
    output_table_2 = '%s%s' % (self.output_table, 2)
    schema = {
        'fields': [{
            'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'language', 'type': 'STRING', 'mode': 'NULLABLE'
        }]
    }

    additional_bq_parameters = {
        'timePartitioning': {
            'type': 'DAY'
        },
        'clustering': {
            'fields': ['language']
        }
    }

    table_ref = bigquery_tools.parse_table_reference(output_table_1)
    table_ref2 = bigquery_tools.parse_table_reference(output_table_2)

    pipeline_verifiers = [
        BigQueryTableMatcher(
            project=self.project,
            dataset=table_ref.datasetId,
            table=table_ref.tableId,
            expected_properties=additional_bq_parameters),
        BigQueryTableMatcher(
            project=self.project,
            dataset=table_ref2.datasetId,
            table=table_ref2.tableId,
            expected_properties=additional_bq_parameters),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, language FROM %s" % output_table_1,
            data=[(d['name'], d['language']) for d in _ELEMENTS
                  if 'language' in d]),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, language FROM %s" % output_table_2,
            data=[(d['name'], d['language']) for d in _ELEMENTS
                  if 'language' in d])
    ]

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=hc.all_of(*pipeline_verifiers))

    with beam.Pipeline(argv=args) as p:
      input = p | beam.Create([row for row in _ELEMENTS if 'language' in row])

      _ = (
          input
          | "WriteWithMultipleDests" >> beam.io.gcp.bigquery.WriteToBigQuery(
              table=value_provider.StaticValueProvider(
                  str, '%s:%s' % (self.project, output_table_1)),
              schema=value_provider.StaticValueProvider(dict, schema),
              additional_bq_parameters=additional_bq_parameters,
              method='STREAMING_INSERTS'))
      _ = (
          input
          | "WriteWithMultipleDests2" >> beam.io.gcp.bigquery.WriteToBigQuery(
              table=value_provider.StaticValueProvider(
                  str, '%s:%s' % (self.project, output_table_2)),
              schema=beam.io.gcp.bigquery.SCHEMA_AUTODETECT,
              additional_bq_parameters=lambda _: additional_bq_parameters,
              method='FILE_LOADS'))

  @pytest.mark.it_postcommit
  def test_multiple_destinations_transform(self):
    streaming = self.test_pipeline.options.view_as(StandardOptions).streaming
    if streaming and isinstance(self.test_pipeline.runner, TestDataflowRunner):
      self.skipTest("TestStream is not supported on TestDataflowRunner")

    output_table_1 = '%s%s' % (self.output_table, 1)
    output_table_2 = '%s%s' % (self.output_table, 2)

    full_output_table_1 = '%s:%s' % (self.project, output_table_1)
    full_output_table_2 = '%s:%s' % (self.project, output_table_2)

    schema1 = {
        'fields': [{
            'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'language', 'type': 'STRING', 'mode': 'NULLABLE'
        }]
    }
    schema2 = {
        'fields': [{
            'name': 'name', 'type': 'STRING', 'mode': 'NULLABLE'
        }, {
            'name': 'foundation', 'type': 'STRING', 'mode': 'NULLABLE'
        }]
    }

    bad_record = {'language': 1, 'manguage': 2}

    if streaming:
      pipeline_verifiers = [
          PipelineStateMatcher(PipelineState.RUNNING),
          BigqueryFullResultStreamingMatcher(
              project=self.project,
              query="SELECT name, language FROM %s" % output_table_1,
              data=[(d['name'], d['language']) for d in _ELEMENTS
                    if 'language' in d]),
          BigqueryFullResultStreamingMatcher(
              project=self.project,
              query="SELECT name, foundation FROM %s" % output_table_2,
              data=[(d['name'], d['foundation']) for d in _ELEMENTS
                    if 'foundation' in d])
      ]
    else:
      pipeline_verifiers = [
          BigqueryFullResultMatcher(
              project=self.project,
              query="SELECT name, language FROM %s" % output_table_1,
              data=[(d['name'], d['language']) for d in _ELEMENTS
                    if 'language' in d]),
          BigqueryFullResultMatcher(
              project=self.project,
              query="SELECT name, foundation FROM %s" % output_table_2,
              data=[(d['name'], d['foundation']) for d in _ELEMENTS
                    if 'foundation' in d])
      ]

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=hc.all_of(*pipeline_verifiers))

    with beam.Pipeline(argv=args) as p:
      if streaming:
        _SIZE = len(_ELEMENTS)
        test_stream = (
            TestStream().advance_watermark_to(0).add_elements(
                _ELEMENTS[:_SIZE // 2]).advance_watermark_to(100).add_elements(
                    _ELEMENTS[_SIZE // 2:]).advance_watermark_to_infinity())
        input = p | test_stream
      else:
        input = p | beam.Create(_ELEMENTS)

      schema_table_pcv = beam.pvalue.AsDict(
          p | "MakeSchemas" >> beam.Create([(full_output_table_1, schema1),
                                            (full_output_table_2, schema2)]))

      table_record_pcv = beam.pvalue.AsDict(
          p | "MakeTables" >> beam.Create([('table1', full_output_table_1),
                                           ('table2', full_output_table_2)]))

      input2 = p | "Broken record" >> beam.Create([bad_record])

      input = (input, input2) | beam.Flatten()

      r = (
          input
          | "WriteWithMultipleDests" >> beam.io.gcp.bigquery.WriteToBigQuery(
              table=lambda x, tables:
              (tables['table1'] if 'language' in x else tables['table2']),
              table_side_inputs=(table_record_pcv, ),
              schema=lambda dest, table_map: table_map.get(dest, None),
              schema_side_inputs=(schema_table_pcv, ),
              insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
              method='STREAMING_INSERTS'))

      assert_that(
          r[beam.io.gcp.bigquery.BigQueryWriteFn.FAILED_ROWS_WITH_ERRORS]
          | beam.Map(lambda elm: (elm[0], elm[1])),
          equal_to([(full_output_table_1, bad_record)]))

      assert_that(
          r[beam.io.gcp.bigquery.BigQueryWriteFn.FAILED_ROWS],
          equal_to([(full_output_table_1, bad_record)]),
          label='FailedRowsMatch')

  def tearDown(self):
    request = bigquery.BigqueryDatasetsDeleteRequest(
        projectId=self.project, datasetId=self.dataset_id, deleteContents=True)
    try:
      _LOGGER.info(
          "Deleting dataset %s in project %s", self.dataset_id, self.project)
      self.bigquery_client.client.datasets.Delete(request)
    except HttpError:
      _LOGGER.debug(
          'Failed to clean up dataset %s in project %s',
          self.dataset_id,
          self.project)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class PubSubBigQueryIT(unittest.TestCase):

  INPUT_TOPIC = 'psit_topic_output'
  INPUT_SUB = 'psit_subscription_input'

  BIG_QUERY_DATASET_ID = 'python_pubsub_bq_'
  SCHEMA = {
      'fields': [{
          'name': 'number', 'type': 'INTEGER', 'mode': 'NULLABLE'
      }]
  }

  _SIZE = 4

  WAIT_UNTIL_FINISH_DURATION = 15 * 60 * 1000

  def setUp(self):
    # Set up PubSub
    self.test_pipeline = TestPipeline(is_integration_test=True)
    self.runner_name = type(self.test_pipeline.runner).__name__
    self.project = self.test_pipeline.get_option('project')
    self.uuid = str(uuid.uuid4())
    from google.cloud import pubsub
    self.pub_client = pubsub.PublisherClient()
    self.input_topic = self.pub_client.create_topic(
        name=self.pub_client.topic_path(
            self.project, self.INPUT_TOPIC + self.uuid))
    self.sub_client = pubsub.SubscriberClient()
    self.input_sub = self.sub_client.create_subscription(
        name=self.sub_client.subscription_path(
            self.project, self.INPUT_SUB + self.uuid),
        topic=self.input_topic.name)

    # Set up BQ
    self.dataset_ref = utils.create_bq_dataset(
        self.project, self.BIG_QUERY_DATASET_ID)
    self.output_table = "%s.output_table" % (self.dataset_ref.dataset_id)

  def tearDown(self):
    # Tear down PubSub
    test_utils.cleanup_topics(self.pub_client, [self.input_topic])
    test_utils.cleanup_subscriptions(self.sub_client, [self.input_sub])
    # Tear down BigQuery
    utils.delete_bq_dataset(self.project, self.dataset_ref)

  def _run_pubsub_bq_pipeline(self, method, triggering_frequency=None):
    l = [i for i in range(self._SIZE)]

    matchers = [
        PipelineStateMatcher(PipelineState.RUNNING),
        BigqueryFullResultStreamingMatcher(
            project=self.project,
            query="SELECT number FROM %s" % self.output_table,
            data=[(i, ) for i in l])
    ]

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=hc.all_of(*matchers),
        wait_until_finish_duration=self.WAIT_UNTIL_FINISH_DURATION,
        streaming=True,
        allow_unsafe_triggers=True)

    def add_schema_info(element):
      yield {'number': element}

    messages = [str(i).encode('utf-8') for i in l]
    for message in messages:
      self.pub_client.publish(self.input_topic.name, message)

    with beam.Pipeline(argv=args) as p:
      mesages = (
          p
          | ReadFromPubSub(subscription=self.input_sub.name)
          | beam.ParDo(add_schema_info))
      _ = mesages | WriteToBigQuery(
          self.output_table,
          schema=self.SCHEMA,
          method=method,
          triggering_frequency=triggering_frequency)

  @pytest.mark.it_postcommit
  def test_streaming_inserts(self):
    self._run_pubsub_bq_pipeline(WriteToBigQuery.Method.STREAMING_INSERTS)

  @pytest.mark.it_postcommit
  def test_file_loads(self):
    self._run_pubsub_bq_pipeline(
        WriteToBigQuery.Method.FILE_LOADS, triggering_frequency=20)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class BigQueryFileLoadsIntegrationTests(unittest.TestCase):
  def setUp(self):
    self.test_pipeline = TestPipeline(is_integration_test=True)
    self.runner_name = type(self.test_pipeline.runner).__name__
    self.project = self.test_pipeline.get_option('project')

    self.dataset_id = '%s%d%s' % (
        bigquery_tools._TEMP_DATASET_PREFIX,
        int(time.time()),
        secrets.token_hex(3))
    self.bigquery_client = bigquery_tools.BigQueryWrapper()
    self.bigquery_client.get_or_create_dataset(self.project, self.dataset_id)
    self.output_table = '%s.output_table' % (self.dataset_id)
    self.table_ref = bigquery_tools.parse_table_reference(self.output_table)
    _LOGGER.info(
        'Created dataset %s in project %s', self.dataset_id, self.project)

  @pytest.mark.it_postcommit
  def test_avro_file_load(self):
    # Construct elements such that they can be written via Avro but not via
    # JSON. See BEAM-8841.
    from apache_beam.io.gcp import bigquery_file_loads
    old_max_files = bigquery_file_loads._MAXIMUM_SOURCE_URIS
    old_max_file_size = bigquery_file_loads._DEFAULT_MAX_FILE_SIZE
    bigquery_file_loads._MAXIMUM_SOURCE_URIS = 1
    bigquery_file_loads._DEFAULT_MAX_FILE_SIZE = 100
    elements = [
        {
            'name': 'Negative infinity',
            'value': -float('inf'),
            'timestamp': datetime.datetime(1970, 1, 1, tzinfo=pytz.utc),
        },
        {
            'name': 'Not a number',
            'value': float('nan'),
            'timestamp': datetime.datetime(2930, 12, 9, tzinfo=pytz.utc),
        },
    ]

    schema = beam.io.gcp.bigquery.WriteToBigQuery.get_dict_table_schema(
        bigquery.TableSchema(
            fields=[
                bigquery.TableFieldSchema(
                    name='name', type='STRING', mode='REQUIRED'),
                bigquery.TableFieldSchema(
                    name='value', type='FLOAT', mode='REQUIRED'),
                bigquery.TableFieldSchema(
                    name='timestamp', type='TIMESTAMP', mode='REQUIRED'),
            ]))

    pipeline_verifiers = [
        # Some gymnastics here to avoid comparing NaN since NaN is not equal to
        # anything, including itself.
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, value, timestamp FROM {} WHERE value<0".format(
                self.output_table),
            data=[(d['name'], d['value'], d['timestamp'])
                  for d in elements[:1]],
        ),
        BigqueryFullResultMatcher(
            project=self.project,
            query="SELECT name, timestamp FROM {}".format(self.output_table),
            data=[(d['name'], d['timestamp']) for d in elements],
        ),
    ]

    args = self.test_pipeline.get_full_options_as_args(
        on_success_matcher=hc.all_of(*pipeline_verifiers),
    )

    with beam.Pipeline(argv=args) as p:
      input = p | 'CreateInput' >> beam.Create(elements)
      schema_pc = p | 'CreateSchema' >> beam.Create([schema])

      _ = (
          input
          | 'WriteToBigQuery' >> beam.io.gcp.bigquery.WriteToBigQuery(
              table='%s:%s' % (self.project, self.output_table),
              schema=lambda _, schema: schema,
              schema_side_inputs=(beam.pvalue.AsSingleton(schema_pc), ),
              method='FILE_LOADS',
              temp_file_format=bigquery_tools.FileFormat.AVRO,
          ))
    bigquery_file_loads._MAXIMUM_SOURCE_URIS = old_max_files
    bigquery_file_loads._DEFAULT_MAX_FILE_SIZE = old_max_file_size

  def tearDown(self):
    request = bigquery.BigqueryDatasetsDeleteRequest(
        projectId=self.project, datasetId=self.dataset_id, deleteContents=True)
    try:
      _LOGGER.info(
          "Deleting dataset %s in project %s", self.dataset_id, self.project)
      self.bigquery_client.client.datasets.Delete(request)
    except HttpError:
      _LOGGER.debug(
          'Failed to clean up dataset %s in project %s',
          self.dataset_id,
          self.project)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
