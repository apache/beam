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

"""Unit tests for BigQuery change history streaming source (no GCP required).

Tests:
  - build_changes_query format
  - compute_ranges chunking
  - ReadBigQueryChangeHistory validation
"""

import contextlib
import datetime
import unittest
from unittest import mock

import apache_beam as beam
from apache_beam import typehints
from apache_beam.io.gcp import bigquery_change_history as bqch
from apache_beam.io.gcp import bigquery_tools
from apache_beam.io.gcp.bigquery_change_history import ReadBigQueryChangeHistory
from apache_beam.io.gcp.bigquery_change_history import build_changes_query
from apache_beam.io.gcp.bigquery_change_history import compute_ranges
from apache_beam.io.gcp.internal.clients import bigquery
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.utils.timestamp import Duration
from apache_beam.utils.timestamp import Timestamp

# Protect against environments where apitools is not available.
try:
  from apitools.base.py.exceptions import HttpError
except ImportError:
  HttpError = None  # type: ignore

_DAY = Duration(seconds=86400)


def _ts(*args, **kwargs) -> Timestamp:
  """Create a UTC datetime and return a Beam Timestamp."""
  # pyrefly: ignore[bad-keyword-argument]
  dt = datetime.datetime(*args, tzinfo=datetime.timezone.utc, **kwargs)
  return Timestamp(dt.timestamp())


class BuildChangesQueryTest(unittest.TestCase):
  """Tests for build_changes_query()."""
  def test_appends_query_format(self):
    start = _ts(2025, 1, 1, 0, 0, 0)
    end = _ts(2025, 1, 1, 1, 0, 0)
    sql = build_changes_query(
        'myproject.mydataset.mytable', start, end, 'APPENDS')
    self.assertIn('APPENDS', sql)
    self.assertIn('TABLE `myproject.mydataset.mytable`', sql)
    self.assertIn('2025-01-01T00:00:00', sql)
    self.assertIn('2025-01-01T01:00:00', sql)

  def test_changes_query_format(self):
    start = _ts(2025, 6, 15, 12, 0, 0)
    end = _ts(2025, 6, 15, 18, 0, 0)
    sql = build_changes_query('proj.ds.tbl', start, end, 'CHANGES')
    self.assertIn('CHANGES', sql)
    self.assertIn('TABLE `proj.ds.tbl`', sql)

  def test_changes_hides_is_for_update(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query('proj.ds.tbl', start, end, 'CHANGES')
    self.assertIn(
        'EXCEPT(_CHANGE_TYPE, _CHANGE_TIMESTAMP, _CHANGE_IS_FOR_UPDATE)', sql)

  def test_appends_has_no_is_for_update(self):
    """APPENDS() has no _CHANGE_IS_FOR_UPDATE; EXCEPT on it would fail."""
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query('proj.ds.tbl', start, end, 'APPENDS')
    self.assertIn('EXCEPT(_CHANGE_TYPE, _CHANGE_TIMESTAMP)', sql)
    self.assertNotIn('_CHANGE_IS_FOR_UPDATE', sql)

  def test_columns_select(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'proj.ds.tbl', start, end, 'APPENDS', columns=['col_a', 'col_b'])
    self.assertIn('SELECT `col_a`, `col_b`, _CHANGE_TYPE AS', sql)
    self.assertNotIn('EXCEPT', sql)

  def test_columns_empty_selects_only_pseudo_columns(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query('proj.ds.tbl', start, end, 'APPENDS', columns=[])
    self.assertIn('SELECT _CHANGE_TYPE AS', sql)

  def test_pseudo_column_names_quoted(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'proj.ds.tbl',
        start,
        end,
        'APPENDS',
        change_type_column='op type',
        change_timestamp_column='from')
    self.assertIn('_CHANGE_TYPE AS `op type`', sql)
    self.assertIn('_CHANGE_TIMESTAMP AS `from`', sql)

  def test_column_with_backtick_rejected(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    with self.assertRaises(ValueError):
      build_changes_query(
          'proj.ds.tbl', start, end, 'APPENDS', columns=['a` FROM x --'])

  def test_table_with_backtick_rejected(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    with self.assertRaises(ValueError):
      build_changes_query('proj.ds.tbl` x', start, end, 'APPENDS')

  def test_columns_none_selects_all(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'proj.ds.tbl', start, end, 'APPENDS', columns=None)
    self.assertIn('SELECT * EXCEPT', sql)

  def test_row_filter(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'proj.ds.tbl', start, end, 'APPENDS', row_filter='status = "active"')
    self.assertIn('WHERE status = "active"', sql)

  def test_no_row_filter(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'proj.ds.tbl', start, end, 'APPENDS', row_filter=None)
    self.assertNotIn('WHERE', sql)

  def test_columns_and_row_filter(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'proj.ds.tbl',
        start,
        end,
        'CHANGES',
        columns=['id', 'name'],
        row_filter='id > 100')
    self.assertIn('SELECT `id`, `name`, _CHANGE_TYPE AS', sql)
    self.assertNotIn('EXCEPT', sql)
    self.assertIn('WHERE id > 100', sql)

  def test_colon_normalized_to_dot(self):
    start = _ts(2025, 1, 1)
    end = _ts(2025, 1, 2)
    sql = build_changes_query(
        'myproject:mydataset.mytable', start, end, 'APPENDS')
    self.assertIn('TABLE `myproject.mydataset.mytable`', sql)
    # Verify colon in table ref is normalized (timestamps contain colons)
    table_part = sql.split('TABLE')[1].split(',')[0]
    self.assertNotIn(':', table_part)

  def test_microsecond_precision(self):
    """Verify sub-second precision is preserved in ISO output."""
    # 2025-01-01T00:00:00.123456Z
    start = Timestamp(micros=_ts(2025, 1, 1).micros + 123456)
    end = start + Duration(seconds=1)
    sql = build_changes_query('proj.ds.tbl', start, end, 'APPENDS')
    self.assertIn('2025-01-01T00:00:00.123456Z', sql)


class ComputeRangesTest(unittest.TestCase):
  """Tests for compute_ranges()."""
  def test_appends_single_range(self):
    """APPENDS has no chunking — returns single range even for multi-day."""
    start = Timestamp(0)
    end = Timestamp(0) + _DAY * Duration(seconds=5)
    ranges = compute_ranges(start, end, 'APPENDS')
    self.assertEqual(len(ranges), 1)
    self.assertEqual(ranges[0], (start, end))

  def test_changes_single_day(self):
    """CHANGES within 1 day: single range."""
    start = Timestamp(0)
    end = Timestamp(0) + _DAY
    ranges = compute_ranges(start, end, 'CHANGES')
    self.assertEqual(len(ranges), 1)
    self.assertEqual(ranges[0], (start, end))

  def test_changes_multi_day(self):
    """CHANGES spanning 3 days: should chunk into 3 ranges."""
    start = Timestamp(0)
    end = Timestamp(0) + _DAY * Duration(seconds=3)
    ranges = compute_ranges(start, end, 'CHANGES')
    self.assertEqual(len(ranges), 3)
    # Verify no gaps
    for i in range(len(ranges) - 1):
      self.assertEqual(ranges[i][1], ranges[i + 1][0])
    self.assertEqual(ranges[0][0], start)
    self.assertEqual(ranges[-1][1], end)

  def test_changes_partial_day(self):
    """CHANGES spanning 1.5 days: should chunk into 2 ranges."""
    start = Timestamp(0)
    one_day = Timestamp(0) + _DAY
    end = Timestamp(micros=_DAY.micros + _DAY.micros // 2)
    ranges = compute_ranges(start, end, 'CHANGES')
    self.assertEqual(len(ranges), 2)
    self.assertEqual(ranges[0], (start, one_day))
    self.assertEqual(ranges[1], (one_day, end))

  def test_zero_range(self):
    """end <= start: empty list."""
    t100 = Timestamp(micros=100)
    t50 = Timestamp(micros=50)
    self.assertEqual(compute_ranges(t100, t100, 'CHANGES'), [])
    self.assertEqual(compute_ranges(t100, t50, 'CHANGES'), [])
    self.assertEqual(compute_ranges(t100, t100, 'APPENDS'), [])

  def test_exact_day_boundary(self):
    """Exactly 2 days: should produce 2 chunks."""
    start = Timestamp(0)
    end = Timestamp(0) + _DAY * Duration(seconds=2)
    ranges = compute_ranges(start, end, 'CHANGES')
    self.assertEqual(len(ranges), 2)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class ValidationTest(unittest.TestCase):
  """Tests for ReadBigQueryChangeHistory validation."""
  def test_invalid_change_function(self):
    with self.assertRaises(ValueError):
      ReadBigQueryChangeHistory(table='p:d.t', change_function='INVALID')

  def test_invalid_poll_interval(self):
    with self.assertRaises(ValueError):
      ReadBigQueryChangeHistory(table='p:d.t', poll_interval_sec=0)
    with self.assertRaises(ValueError):
      ReadBigQueryChangeHistory(table='p:d.t', poll_interval_sec=-1)

  def test_default_buffer(self):
    t = ReadBigQueryChangeHistory(table='p:d.t', change_function='CHANGES')
    self.assertEqual(t._buffer_sec, 10)
    t = ReadBigQueryChangeHistory(table='p:d.t', change_function='APPENDS')
    self.assertEqual(t._buffer_sec, 10)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class QuotaProjectTest(unittest.TestCase):
  """Tests that the quota project reaches every BigQuery client."""
  _QUOTA = 'my-billing-project'

  def _assert_wrapper_quota(self, fn):
    with mock.patch.object(bigquery_tools, 'BigQueryWrapper') as mock_wrapper:
      fn.setup()
    self.assertEqual(
        mock_wrapper.call_args.kwargs['quota_project_id'], self._QUOTA)

  def test_poll_fn_setup_passes_quota_project(self):
    fn = bqch._PollChangeHistoryFn(
        table='proj:dataset.table',
        project='p',
        change_function='APPENDS',
        buffer=Duration(seconds=10),
        start_time=Timestamp(0),
        stop_time=Timestamp(100),
        poll_interval=Duration(seconds=60),
        quota_project_id=self._QUOTA)
    self._assert_wrapper_quota(fn)

  def test_execute_query_fn_setup_passes_quota_project(self):
    fn = bqch._ExecuteQueryFn(
        table='proj:dataset.table',
        project='p',
        change_function='APPENDS',
        temp_dataset='tmp',
        location='US',
        quota_project_id=self._QUOTA)
    self._assert_wrapper_quota(fn)

  def test_cleanup_fn_setup_passes_quota_project(self):
    self._assert_wrapper_quota(bqch._CleanupTempTablesFn(self._QUOTA))

  def test_read_sdf_creates_storage_client_with_quota_project(self):
    fn = bqch._ReadStorageStreamsSDF(quota_project_id=self._QUOTA)
    with mock.patch.object(bigquery_tools,
                           'create_bq_storage_client') as mock_create:
      fn.setup()
    mock_create.assert_called_once_with(self._QUOTA)

  def test_expand_resolves_quota_project_from_options(self):
    options = PipelineOptions([
        '--bigquery_quota_project_id=' + self._QUOTA,
        '--no_pipeline_type_check'
    ])
    classes = [
        '_PollChangeHistoryFn',
        '_ExecuteQueryFn',
        '_ReadStorageStreamsSDF',
        '_CleanupTempTablesFn'
    ]
    p = TestPipeline(options=options)
    with contextlib.ExitStack() as stack:
      mocks = [
          stack.enter_context(
              mock.patch.object(
                  getattr(bqch, name),
                  '__init__',
                  autospec=True,
                  side_effect=getattr(bqch, name).__init__)) for name in classes
      ]
      _ = p | ReadBigQueryChangeHistory(
          table='p:d.t', project='p', start_time=0, temp_dataset='tmp')
    for name, m in zip(classes, mocks):
      self.assertEqual(
          m.call_args.kwargs['quota_project_id'], self._QUOTA, name)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class KmsKeyTest(unittest.TestCase):
  """Tests that kms_key reaches the temp dataset and query destination."""
  _KMS_KEY = 'projects/p/locations/us/keyRings/r/cryptoKeys/k'

  def _run_execute_query_fn(self, **kwargs):
    """Runs setup() and process() and returns (dataset kwargs, query)."""
    fn = bqch._ExecuteQueryFn(
        table='proj:dataset.table',
        project='p',
        change_function='APPENDS',
        temp_dataset='tmp',
        location='US',
        **kwargs)
    with mock.patch.object(bigquery_tools, 'BigQueryWrapper') as mock_wrapper:
      fn.setup()
      list(fn.process(bqch._QueryRange(Timestamp(0), Timestamp(60))))
    wrapper = mock_wrapper.return_value
    request = wrapper._start_job.call_args.args[0]
    return (
        wrapper.get_or_create_dataset.call_args.kwargs,
        request.job.configuration.query)

  def test_kms_key_encrypts_temp_dataset_and_query_destination(self):
    dataset_kwargs, query = self._run_execute_query_fn(kms_key=self._KMS_KEY)
    self.assertEqual(dataset_kwargs['kms_key'], self._KMS_KEY)
    self.assertEqual(
        query.destinationEncryptionConfiguration.kmsKeyName, self._KMS_KEY)

  def test_no_kms_key_leaves_encryption_unset(self):
    """Regression guard: without kms_key, default encryption is kept."""
    dataset_kwargs, query = self._run_execute_query_fn()
    self.assertIsNone(dataset_kwargs.get('kms_key'))
    self.assertIsNone(query.destinationEncryptionConfiguration)

  def test_expand_passes_kms_key_to_query_fn(self):
    p = TestPipeline(options=PipelineOptions(['--no_pipeline_type_check']))
    init = bqch._ExecuteQueryFn.__init__
    with mock.patch.object(bqch._ExecuteQueryFn,
                           '__init__',
                           autospec=True,
                           side_effect=init) as mock_init:
      _ = p | ReadBigQueryChangeHistory(
          table='p:d.t',
          project='p',
          start_time=0,
          temp_dataset='tmp',
          kms_key=self._KMS_KEY)
    self.assertEqual(mock_init.call_args.kwargs['kms_key'], self._KMS_KEY)

  _SOURCE_KEY = 'projects/p/locations/us/keyRings/r/cryptoKeys/source'

  def _run_transform_query_fn(self, source_key, **kwargs):
    """Runs the transform's query DoFn against a source table with source_key.

    Returns (temp dataset key, query destination key, mocked wrapper).
    """
    p = TestPipeline(options=PipelineOptions(['--no_pipeline_type_check']))
    init = bqch._ExecuteQueryFn.__init__
    with mock.patch.object(bqch._ExecuteQueryFn,
                           '__init__',
                           autospec=True,
                           side_effect=init) as mock_init:
      _ = p | ReadBigQueryChangeHistory(
          table='proj:dataset.table', project='p', start_time=0, **kwargs)
    fn = mock_init.call_args.args[0]
    source = bigquery.Table(location='US')
    if source_key:
      source.encryptionConfiguration = bigquery.EncryptionConfiguration(
          kmsKeyName=source_key)
    with mock.patch.object(bigquery_tools, 'BigQueryWrapper') as mock_wrapper:
      wrapper = mock_wrapper.return_value
      wrapper.get_table.return_value = source
      wrapper.get_table_location.return_value = source.location
      fn.setup()
      list(fn.process(bqch._QueryRange(Timestamp(0), Timestamp(60))))
    query = wrapper._start_job.call_args.args[0].job.configuration.query
    destination = query.destinationEncryptionConfiguration
    return (
        wrapper.get_or_create_dataset.call_args.kwargs.get('kms_key'),
        destination.kmsKeyName if destination else None,
        wrapper)

  def test_auto_temp_dataset_inherits_source_kms_key(self):
    dataset_key, query_key, wrapper = self._run_transform_query_fn(
        self._SOURCE_KEY)
    self.assertEqual(dataset_key, self._SOURCE_KEY)
    self.assertEqual(query_key, self._SOURCE_KEY)
    # One source table lookup serves both location and key.
    wrapper.get_table.assert_called_once()

  def test_source_kms_key_not_inherited(self):
    """Regression guard: explicit key, user temp_dataset, non-CMEK source."""
    cases = [
        (
            'explicit_key_wins',
            self._SOURCE_KEY, {
                'kms_key': self._KMS_KEY, 'location': 'US'
            },
            self._KMS_KEY),
        ('user_temp_dataset', self._SOURCE_KEY, {
            'temp_dataset': 'tmp'
        }, None),
        ('non_cmek_source', None, {}, None),
    ]
    for name, source_key, kwargs, expected in cases:
      with self.subTest(name):
        dataset_key, query_key, wrapper = self._run_transform_query_fn(
            source_key, **kwargs)
        self.assertEqual(dataset_key, expected)
        self.assertEqual(query_key, expected)
        if name == 'explicit_key_wins':
          # Location and key are both known, so no source table lookup.
          wrapper.get_table.assert_not_called()


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class CleanupSignalTest(unittest.TestCase):
  """Tests cleanup signals from the Read SDF and their deduplication."""
  _TABLE_KEY = 'proj:dataset.table'

  def test_read_emits_one_signal_per_stream(self):
    for emit_raw_batches in (False, True):
      with self.subTest(emit_raw_batches=emit_raw_batches):
        fn = bqch._ReadStorageStreamsSDF(emit_raw_batches=emit_raw_batches)
        fn._storage_client = mock.Mock()
        fn._read_stream = mock.Mock(
            side_effect=lambda _: iter([{
                'change_timestamp': Timestamp(1)
            }]))
        fn._read_stream_raw = mock.Mock(
            side_effect=lambda _: iter([(b'schema', b'batch')]))
        element = bqch._QueryResult(
            temp_table_ref=bigquery.TableReference(
                projectId='proj', datasetId='dataset', tableId='table'),
            range_start=Timestamp(0),
            range_end=Timestamp(10))
        # This split owns streams 1 and 2 out of 4.
        tracker = bqch._StreamRestrictionTracker(
            bqch._StreamRestriction(('s0', 's1', 's2', 's3'), 1, 3))
        estimator = mock.Mock()
        estimator.current_watermark.return_value = Timestamp(0)

        outputs = list(fn.process(element, tracker, estimator))

        signals = [
            o.value for o in outputs if isinstance(o, beam.pvalue.TaggedOutput)
        ]
        self.assertEqual(
            signals, [(self._TABLE_KEY, (1, 4)), (self._TABLE_KEY, (2, 4))])

  def test_cleanup_deletes_once_after_all_distinct_streams(self):
    cases = [
        # Repeated signals for one stream must not count as other streams.
        ('duplicate_index', [(1, 3)] * 3, 0),
        # A late duplicate after deletion must not delete the table again.
        ('all_indices_then_late_duplicate', [(0, 2), (1, 2), (0, 2)], 1),
    ]
    for name, signals, expected_deletes in cases:
      with self.subTest(name):
        with mock.patch.object(bigquery_tools,
                               'BigQueryWrapper') as mock_wrapper:
          with TestPipeline() as p:
            _ = (
                p
                | beam.Create([(self._TABLE_KEY, s) for s in signals])
                | beam.ParDo(bqch._CleanupTempTablesFn()))
        self.assertEqual(
            mock_wrapper.return_value._delete_table.call_count,
            expected_deletes)


@unittest.skipIf(HttpError is None, 'GCP dependencies are not installed')
class PipelineConstructionTest(unittest.TestCase):
  """Applies the transform with pipeline type checking on (the default)."""
  def _apply(self, reshuffle_decompress):
    p = beam.Pipeline()
    return p | ReadBigQueryChangeHistory(
        table='p:d.t',
        project='p',
        temp_dataset='tmp',
        location='US',
        start_time=1700000000,
        stop_time=1700000060,
        reshuffle_decompress=reshuffle_decompress)

  def test_reshuffle_decompress_output_type(self):
    rows = self._apply(reshuffle_decompress=True)
    self.assertEqual(rows.element_type, typehints.Dict[str, typehints.Any])

  def test_inline_decompress_output_type(self):
    rows = self._apply(reshuffle_decompress=False)
    self.assertEqual(rows.element_type, typehints.Dict[str, typehints.Any])


if __name__ == '__main__':
  unittest.main()
