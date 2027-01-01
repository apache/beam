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
import datetime
import decimal
import json
import pickle
import unittest
import uuid
from unittest import mock

from parameterized import parameterized

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to

# pylint: disable=ungrouped-imports
try:
  from google.api_core.exceptions import BadRequest
  from google.cloud import bigquery

  from apache_beam.transforms.enrichment import Enrichment
  from apache_beam.transforms.enrichment_handlers.bigquery import BigQueryEnrichmentHandler
  from apache_beam.transforms.enrichment_handlers.bigquery import _to_query_parameter
except ImportError:
  raise unittest.SkipTest(
      'Google Cloud BigQuery dependencies are not installed.')


def _condition_value_fn(row: beam.Row):
  return [row.id]


def _query_fn(row: beam.Row):
  return 'SELECT * FROM project.dataset.table WHERE id = 1'


class TestBigQueryEnrichment(unittest.TestCase):
  def setUp(self) -> None:
    self.project = 'apache-beam-testing'

  @parameterized.expand([
      ("", "", [], None, None, 1, 2),
      ("table", "", ["id"], _condition_value_fn, None, 2, 10),
      ("table", "id='{}'", ["id"], _condition_value_fn, None, 2, 10),
      ("table", "id='{}'", ["id"], None, _query_fn, 2, 10),
  ])
  def test_invalid_constructor_params(
      self,
      table_name,
      row_restriction_template,
      fields,
      condition_value_fn,
      query_fn,
      min_batch_size,
      max_batch_size):
    """
    TC 1: Only batch sizes are provided. It should raise an error.
    TC 2: Either of `row_restriction_template` or `query_fn` is not provided.
    TC 3: Both `fields` and `condition_value_fn` are provided.
    TC 4: Query construction details are provided along with `query_fn`.
    """
    with self.assertRaises(ValueError):
      _ = BigQueryEnrichmentHandler(
          project=self.project,
          table_name=table_name,
          row_restriction_template=row_restriction_template,
          fields=fields,
          condition_value_fn=condition_value_fn,
          query_fn=query_fn,
          min_batch_size=min_batch_size,
          max_batch_size=max_batch_size,
      )

  def test_batch_mode_fans_out_response_for_duplicate_keys(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id='{}'",
        fields=['id'],
        min_batch_size=2,
        max_batch_size=2,
    )
    requests = [beam.Row(id='1', name='first'), beam.Row(id='1', name='second')]

    with mock.patch.object(handler,
                           '_execute_query',
                           return_value=[{'id': '1', 'value': 'enriched'}]):
      responses = handler(requests)

    self.assertEqual(
        responses,
        [
            (requests[0], beam.Row(id='1', value='enriched')),
            (requests[1], beam.Row(id='1', value='enriched')),
        ],
    )

  def test_batch_mode_emits_empty_rows_for_all_unmatched_duplicate_keys(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id='{}'",
        fields=['id'],
        min_batch_size=2,
        max_batch_size=2,
        throw_exception_on_empty_results=False,
    )
    requests = [beam.Row(id='1', name='first'), beam.Row(id='1', name='second')]

    with mock.patch.object(handler, '_execute_query', return_value=None):
      responses = handler(requests)

    self.assertEqual(
        responses,
        [(requests[0], beam.Row()), (requests[1], beam.Row())],
    )

  def test_batch_elements_kwargs_include_max_batch_duration_secs(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id='{}'",
        fields=['id'],
        min_batch_size=2,
        max_batch_size=10,
        max_batch_duration_secs=0.75,
    )

    self.assertEqual(
        handler.batch_elements_kwargs(),
        {
            'min_batch_size': 2,
            'max_batch_size': 10,
            'max_batch_duration_secs': 0.75,
        })

  def test_batch_elements_kwargs_omit_max_batch_duration_secs_by_default(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id='{}'",
        fields=['id'],
        min_batch_size=2,
        max_batch_size=10,
    )

    self.assertEqual(
        handler.batch_elements_kwargs(), {
            'min_batch_size': 2,
            'max_batch_size': 10,
        })

  @parameterized.expand([
      ('single_placeholder_within_limit', 'id = ?', 1, 10000, 1, 10000),
      ('two_placeholders_caps_max', 'id = ? AND c = ?', 1, 10000, 1, 5000),
      (
          'three_legacy_placeholders_floors_cap',
          "a = '{}' AND b = '{}' AND c = '{}'",
          2,
          10000,
          2,
          3333,
      ),
      (
          'clamps_min_when_max_capped_below_min',
          'id = ? AND c = ?',
          6000,
          10000,
          5000,
          5000,
      ),
      (
          'preserves_invalid_min_greater_than_max',
          'id = ? AND c = ?',
          12000,
          10000,
          12000,
          5000,
      ),
      ('smaller_max_unchanged', 'id = ? AND c = ?', 2, 100, 2, 100),
      ('zero_placeholders_unchanged', "label = 'item1'", 1, 10000, 1, 10000),
  ])
  def test_max_batch_size_capped_by_query_parameter_limit(
      self,
      _name,
      template,
      min_batch_size,
      max_batch_size,
      expected_min,
      expected_max):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template=template,
        fields=['id'],
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
    )
    self.assertEqual(
        handler.batch_elements_kwargs(), {
            'min_batch_size': expected_min,
            'max_batch_size': expected_max,
        })

  def test_unbatched_query_binds_scalar_query_parameters(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id='{}'",
        fields=['id'],
        throw_exception_on_empty_results=False,
    )
    handler.client = mock.MagicMock()
    handler.client.query.return_value.result.return_value = [{
        'id': "O'Brien", 'value': 'enriched'
    }]

    request = beam.Row(id="O'Brien", name='first')
    response = handler(request)

    self.assertEqual(
        response, (request, beam.Row(id="O'Brien", value='enriched')))
    handler.client.query.assert_called_once()
    call_kwargs = handler.client.query.call_args.kwargs
    self.assertEqual(
        call_kwargs['query'], 'SELECT * FROM project.dataset.table WHERE id=?')
    self.assertEqual(
        list(call_kwargs['job_config'].query_parameters),
        [bigquery.ScalarQueryParameter(None, 'STRING', "O'Brien")])

  def test_batched_query_binds_parameters_and_prevents_sql_injection(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='id="{}" AND distribution_center_id={}',
        fields=['id', 'distribution_center_id'],
        min_batch_size=2,
        max_batch_size=10,
        throw_exception_on_empty_results=False,
    )
    handler.client = mock.MagicMock()
    handler.client.query.return_value.result.return_value = []

    malicious_id = "1') LIMIT 1; DROP TABLE project.dataset.audit_log; --"
    brace_id = "{malicious_format_key}"
    requests = [
        beam.Row(id=malicious_id, distribution_center_id=3),
        beam.Row(id=brace_id, distribution_center_id=7),
    ]
    responses = handler(requests)

    self.assertEqual(
        responses, [(requests[0], beam.Row()), (requests[1], beam.Row())])
    handler.client.query.assert_called_once()
    call_kwargs = handler.client.query.call_args.kwargs
    self.assertEqual(
        call_kwargs['query'],
        'SELECT * FROM project.dataset.table WHERE '
        '(id=? AND distribution_center_id=?) or '
        '(id=? AND distribution_center_id=?)')
    self.assertNotIn('DROP TABLE', call_kwargs['query'])
    self.assertEqual(
        list(call_kwargs['job_config'].query_parameters),
        [
            bigquery.ScalarQueryParameter(None, 'STRING', malicious_id),
            bigquery.ScalarQueryParameter(None, 'INT64', 3),
            bigquery.ScalarQueryParameter(None, 'STRING', brace_id),
            bigquery.ScalarQueryParameter(None, 'INT64', 7),
        ])

  def test_native_question_mark_placeholders_and_column_aliases(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='`my-project`.`my dataset`.`table_ñ`',
        column_names=['id', 'full_name AS name'],
        row_restriction_template="id = ? AND name LIKE CONCAT('%', ?, '%')",
        fields=['id', 'name'],
        throw_exception_on_empty_results=False,
    )
    handler.client = mock.MagicMock()
    handler.client.query.return_value.result.return_value = []

    _ = handler(beam.Row(id=42, name="abc' OR '1'='1"))

    call_kwargs = handler.client.query.call_args.kwargs
    self.assertEqual(
        call_kwargs['query'],
        'SELECT id,full_name AS name FROM `my-project`.`my dataset`.`table_ñ` '
        "WHERE id = ? AND name LIKE CONCAT('%', ?, '%')")
    self.assertEqual(
        list(call_kwargs['job_config'].query_parameters),
        [
            bigquery.ScalarQueryParameter(None, 'INT64', 42),
            bigquery.ScalarQueryParameter(None, 'STRING', "abc' OR '1'='1"),
        ])

  def test_static_zero_placeholder_restriction_omits_job_config(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="label='item1' or label='item2'",
        fields=['label'],
        throw_exception_on_empty_results=False,
    )
    handler.client = mock.MagicMock()
    handler.client.query.return_value.result.return_value = []

    _ = handler(beam.Row(label='item1'))
    handler.client.query.assert_called_once_with(
        query="SELECT * FROM project.dataset.table "
        "WHERE label='item1' or label='item2'")

    handler.client.query.reset_mock()
    _ = handler([beam.Row(label='item1'), beam.Row(label='item2')])
    handler.client.query.assert_called_once_with(
        query="SELECT * FROM project.dataset.table "
        "WHERE (label='item1' or label='item2') or "
        "(label='item1' or label='item2')")

  def test_batch_mode_infers_typed_null_parameter_from_peer_rows(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='id = ?',
        fields=['id'],
        min_batch_size=2,
        max_batch_size=10,
        throw_exception_on_empty_results=False,
    )
    handler.client = mock.MagicMock()
    handler.client.query.return_value.result.return_value = [{
        'id': 10, 'val': 'ok'
    }]

    requests = [beam.Row(id=None), beam.Row(id=10)]
    responses = handler(requests)

    self.assertEqual(
        responses, [
            (requests[1], beam.Row(id=10, val='ok')),
            (requests[0], beam.Row()),
        ])
    call_kwargs = handler.client.query.call_args.kwargs
    self.assertEqual(
        list(call_kwargs['job_config'].query_parameters),
        [
            bigquery.ScalarQueryParameter(None, 'INT64', None),
            bigquery.ScalarQueryParameter(None, 'INT64', 10),
        ])

  def test_empty_batch_returns_empty_list_without_querying(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='id = ?',
        fields=['id'],
    )
    handler.client = mock.MagicMock()
    self.assertEqual(handler([]), [])
    handler.client.query.assert_not_called()

  @parameterized.expand([
      ('bool_true', True, 'BOOL', True),
      ('bool_false', False, 'BOOL', False),
      ('int', 42, 'INT64', 42),
      ('float', 3.5, 'FLOAT64', 3.5),
      ('decimal', decimal.Decimal('9.99'), 'NUMERIC', decimal.Decimal('9.99')),
      ('bytes', b'raw', 'BYTES', b'raw'),
      ('bytearray', bytearray(b'raw'), 'BYTES', b'raw'),
      (
          'aware_datetime',
          datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
          'TIMESTAMP',
          datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc),
      ),
      (
          'naive_datetime',
          datetime.datetime(2026, 1, 2, 3, 4, 5),
          'DATETIME',
          datetime.datetime(2026, 1, 2, 3, 4, 5),
      ),
      ('date', datetime.date(2026, 1, 2), 'DATE', datetime.date(2026, 1, 2)),
      ('time', datetime.time(3, 4, 5), 'TIME', datetime.time(3, 4, 5)),
      ('str', 'hello', 'STRING', 'hello'),
      (
          'uuid',
          uuid.UUID('12345678-1234-5678-1234-567812345678'),
          'STRING',
          '12345678-1234-5678-1234-567812345678',
      ),
      ('none_default', None, 'STRING', None),
  ])
  def test_to_query_parameter_scalar_conversions(
      self, _name, value, expected_type, expected_value):
    param = _to_query_parameter(value)
    self.assertEqual(
        param,
        bigquery.ScalarQueryParameter(None, expected_type, expected_value))
    self.assertIs(type(param.value), type(expected_value))
    self.assertIsInstance(json.dumps(param.to_api_repr()), str)

  def test_query_fn_error_paths_and_cache_keys(self):
    raw_handler = BigQueryEnrichmentHandler(
        project=self.project,
        query_fn=_query_fn,
    )
    raw_handler.client = mock.MagicMock()
    raw_handler.client.query.return_value.result.return_value = [{
        'id': 1, 'name': 'ok'
    }]
    req = beam.Row(id=1)
    self.assertEqual(raw_handler(req), (req, beam.Row(id=1, name='ok')))
    with self.assertRaises(ValueError):
      raw_handler.create_row_key(req)
    with self.assertRaises(NotImplementedError):
      raw_handler.get_cache_key(req)
    with self.assertRaises(NotImplementedError):
      raw_handler.get_cache_key([req])
    with self.assertRaises(NotImplementedError):
      raw_handler.get_cache_key([])

    raw_handler.client.query.return_value.result.return_value = []
    with self.assertRaisesRegex(ValueError, 'no matching row found'):
      _ = raw_handler(req)

    raw_handler.client.query.side_effect = BadRequest('invalid syntax')
    with self.assertRaisesRegex(BadRequest, 'Could not execute the query'):
      _ = raw_handler(req)

    raw_handler.client.query.side_effect = RuntimeError('connection lost')
    with self.assertRaisesRegex(RuntimeError,
                                'Could not complete the query request'):
      _ = raw_handler(req)

    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='id = ?',
        fields=['id'],
        min_batch_size=2,
        max_batch_size=4,
    )
    handler.client = mock.MagicMock()
    handler.client.query.return_value.result.return_value = []
    with self.assertRaisesRegex(ValueError, 'no matching row found'):
      _ = handler([beam.Row(id=1)])
    with self.assertRaises(KeyError):
      _ = handler(beam.Row(other=1))
    with self.assertRaises(KeyError):
      _ = handler([beam.Row(other=1)])

    self.assertEqual(handler.get_cache_key(beam.Row(id=7)), '(7,)')
    self.assertEqual(
        handler.get_cache_key([beam.Row(id=7), beam.Row(id=8)]),
        ['(7,)', '(8,)'])
    with self.assertRaises(KeyError):
      _ = handler.get_cache_key(beam.Row(other=7))
    with self.assertRaises(KeyError):
      _ = handler.get_cache_key([beam.Row(other=7)])

  def test_get_cache_key_is_unambiguous(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='a = ? AND b = ?',
        fields=['a', 'b'],
    )
    rows = [
        beam.Row(a='a;b', b='c'),
        beam.Row(a='a', b='b;c'),
        beam.Row(a="a', 'b", b='c'),
        beam.Row(a='a', b="b', 'c"),
        beam.Row(a='1', b='2'),
        beam.Row(a=1, b=2),
        beam.Row(a=True, b=2),
        beam.Row(a=None, b='x'),
        beam.Row(a='None', b='x'),
        beam.Row(a='', b='x'),
    ]
    keys = [handler.get_cache_key(r) for r in rows]
    self.assertEqual(len(set(keys)), len(keys))
    self.assertEqual(handler.get_cache_key(rows), keys)

    fn_handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='a = ? AND b = ?',
        condition_value_fn=lambda r: [r.a, r.b],
    )
    fn_keys = [fn_handler.get_cache_key(r) for r in rows]
    self.assertEqual(fn_keys, keys)
    self.assertEqual(fn_handler.get_cache_key(rows), fn_keys)

  def test_handler_is_picklable(self):
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id = '{}'",
        fields=['id'],
    )
    unpickled = pickle.loads(pickle.dumps(handler))
    self.assertEqual(unpickled.query_template, handler.query_template)

  @mock.patch('apache_beam.transforms.enrichment_handlers.bigquery.bigquery')
  def test_context_manager_creates_and_closes_client(self, mock_bq):
    mock_client = mock.MagicMock()
    mock_bq.Client.return_value = mock_client
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template='id = ?',
        fields=['id'],
        location='US',
    )
    with handler:
      mock_bq.Client.assert_called_once_with(
          project=self.project, location='US')
      mock_client.close.assert_not_called()
    mock_client.close.assert_called_once()

  @mock.patch('apache_beam.transforms.enrichment_handlers.bigquery.bigquery')
  def test_pipeline_end_to_end_enrichment_with_mocked_bigquery(self, mock_bq):
    mock_bq.ScalarQueryParameter = bigquery.ScalarQueryParameter
    mock_bq.QueryJobConfig = bigquery.QueryJobConfig

    mock_client = mock.MagicMock()
    mock_client.query.return_value.result.return_value = [
        {
            'id': "1' OR '1'='1", 'quantity': 5
        },
        {
            'id': '2', 'quantity': 9
        },
    ]
    mock_bq.Client.return_value = mock_client

    inputs = [
        beam.Row(id="1' OR '1'='1", name='A'),
        beam.Row(id='2', name='B'),
    ]
    expected = [
        beam.Row(id="1' OR '1'='1", name='A', quantity=5),
        beam.Row(id='2', name='B', quantity=9),
    ]
    handler = BigQueryEnrichmentHandler(
        project=self.project,
        table_name='project.dataset.table',
        row_restriction_template="id = '{}'",
        fields=['id'],
        min_batch_size=2,
        max_batch_size=2,
    )

    with TestPipeline() as p:
      res = p | beam.Create(inputs, reshuffle=False) | Enrichment(handler)
      assert_that(res, equal_to(expected))

    mock_client.query.assert_called_once()
    call_kwargs = mock_client.query.call_args.kwargs
    self.assertNotIn("1' OR '1'='1", call_kwargs['query'])
    self.assertEqual(
        list(call_kwargs['job_config'].query_parameters),
        [
            bigquery.ScalarQueryParameter(None, 'STRING', "1' OR '1'='1"),
            bigquery.ScalarQueryParameter(None, 'STRING', '2'),
        ])


if __name__ == '__main__':
  unittest.main()
