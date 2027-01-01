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

"""Unit tests for Bigtable service."""

import contextlib
import importlib.metadata
import logging
import string
import unittest
import uuid
# pytype: skip-file
from datetime import datetime
from datetime import timezone
from random import choice

from mock import MagicMock
from mock import patch
from packaging.version import Version

import apache_beam as beam
from apache_beam.internal.metrics.metric import ServiceCallMetric
from apache_beam.io.gcp import bigtableio
from apache_beam.io.gcp import resource_identifiers
from apache_beam.metrics import monitoring_infos
from apache_beam.metrics.execution import MetricsEnvironment
from apache_beam.metrics.metric import Lineage
from apache_beam.testing.test_pipeline import TestPipeline

_LOGGER = logging.getLogger(__name__)

# Protect against environments where bigtable library is not available.
try:
  from google.auth.credentials import AnonymousCredentials
  from google.cloud import bigtable
  from google.cloud.bigtable import client
  from google.cloud.bigtable.batcher import MutationsBatchError
  from google.cloud.bigtable.batcher import MutationsBatcher
  from google.cloud.bigtable.instance import Instance
  from google.cloud.bigtable.row import Cell
  from google.cloud.bigtable.row import DirectRow
  from google.cloud.bigtable.row import PartialRowData
  from google.cloud.bigtable.row_filters import CellsColumnLimitFilter
  from google.cloud.bigtable.row_filters import FamilyNameRegexFilter
  from google.cloud.bigtable.row_filters import RowFilterChain
  from google.cloud.bigtable.row_filters import TimestampRange
  from google.cloud.bigtable.table import Table
  from google.cloud.bigtable_v2.types import MutateRowsResponse
  from google.rpc.code_pb2 import ALREADY_EXISTS
  from google.rpc.code_pb2 import OK
  from google.rpc.status_pb2 import Status
except ImportError as e:
  client = None


def _installed_bigtable_version():
  try:
    return Version(importlib.metadata.version('google-cloud-bigtable'))
  except importlib.metadata.PackageNotFoundError:
    return Version(bigtable.__version__)


@unittest.skipIf(client is None, 'Bigtable dependencies are not installed')
class TestBeamRowToPartialRowData(unittest.TestCase):
  # Beam Row schema:
  # - key: bytes
  # - column_families: dict[str, dict[str, list[beam.Row(cell_schema)]]]
  # cell_schema:
  # - value: bytes
  # - timestamp_micros: int

  def test_beam_row_to_bigtable_row(self):
    # create test beam row
    families = {
        'family_1': {
            'col_1': [
                beam.Row(value=b'a-1', timestamp_micros=100_000_000),
                beam.Row(value=b'b-1', timestamp_micros=200_000_000),
                beam.Row(value=b'c-1', timestamp_micros=300_000_000)
            ],
            'col_2': [
                beam.Row(value=b'a-2', timestamp_micros=400_000_000),
                beam.Row(value=b'b-2', timestamp_micros=500_000_000),
                beam.Row(value=b'c-2', timestamp_micros=600_000_000)
            ],
        },
        'family_2': {
            'column_qualifier': [
                beam.Row(value=b'val-1', timestamp_micros=700_000_000),
                beam.Row(value=b'val-2', timestamp_micros=800_000_000),
                beam.Row(value=b'val-3', timestamp_micros=900_000_000)
            ]
        }
    }
    beam_row = beam.Row(key=b'key', column_families=families)

    # get equivalent bigtable row
    doFn = bigtableio.ReadFromBigtable._BeamRowToPartialRowData()
    bigtable_row: PartialRowData = next(doFn.process(beam_row))

    # using bigtable utils (PartialRowData methods), check that beam row data
    # landed in the right cells
    self.assertEqual(beam_row.key, bigtable_row.row_key)
    self.assertEqual([
        Cell(c.value, c.timestamp_micros)
        for c in beam_row.column_families['family_1']['col_1']
    ],
                     bigtable_row.find_cells('family_1', b'col_1'))
    self.assertEqual([
        Cell(c.value, c.timestamp_micros)
        for c in beam_row.column_families['family_1']['col_2']
    ],
                     bigtable_row.find_cells('family_1', b'col_2'))
    self.assertEqual([
        Cell(c.value, c.timestamp_micros)
        for c in beam_row.column_families['family_2']['column_qualifier']
    ],
                     bigtable_row.find_cells('family_2', b'column_qualifier'))


class TestReadFromBigtableRowFilterConversion(unittest.TestCase):
  @unittest.skipIf(client is None, 'Bigtable dependencies are not installed')
  def test_row_filter_object_converted_to_text_proto(self):
    row_filter = RowFilterChain([
        FamilyNameRegexFilter('cf1'),
        CellsColumnLimitFilter(2),
    ])
    filter_text = bigtableio.ReadFromBigtable._convert_row_filter(row_filter)
    self.assertIsInstance(filter_text, str)
    self.assertIn('family_name_regex_filter: "cf1"', filter_text)
    self.assertIn('cells_per_column_limit_filter: 2', filter_text)

  def test_row_filter_string_and_none_passthrough(self):
    self.assertEqual(
        bigtableio.ReadFromBigtable._convert_row_filter(
            'cells_per_column_limit_filter: 1'),
        'cells_per_column_limit_filter: 1')
    self.assertIsNone(bigtableio.ReadFromBigtable._convert_row_filter(None))


@unittest.skipIf(client is None, 'Bigtable dependencies are not installed')
class TestBigtableDirectRowToBeamRow(unittest.TestCase):
  doFn = bigtableio.WriteToBigTable._DirectRowMutationsToBeamRow()

  @staticmethod
  def _get_mutation_pbs(direct_row):
    # In google-cloud-bigtable >= 2.44.0, _get_mutations() returns Python
    # dataclass objects instead of protobuf messages; convert each item via
    # _to_pb() when needed.
    mutations = (
        direct_row._get_mutation_pbs() if hasattr(
            direct_row, '_get_mutation_pbs') else direct_row._get_mutations())
    return [
        m._to_pb()
        if not hasattr(m, '__contains__') and hasattr(m, '_to_pb') else (
            m.to_pb()
            if not hasattr(m, '__contains__') and hasattr(m, 'to_pb') else m)
        for m in mutations
    ]

  def test_set_cell(self):
    # create some set cell mutations
    direct_row: DirectRow = DirectRow('key-1')
    direct_row.set_cell(
        'col_fam',
        b'col',
        b'a',
        datetime.fromtimestamp(100_000).replace(tzinfo=timezone.utc))
    direct_row.set_cell(
        'col_fam',
        b'other-col',
        b'b',
        datetime.fromtimestamp(200_000).replace(tzinfo=timezone.utc))
    direct_row.set_cell(
        'other_col_fam',
        b'col',
        b'c',
        datetime.fromtimestamp(300_000).replace(tzinfo=timezone.utc))

    # get equivalent beam row
    beam_row = next(self.doFn.process(direct_row))

    # sort both lists of mutations for convenience
    beam_row_mutations = sorted(beam_row.mutations, key=lambda m: m['value'])
    bt_row_mutations = sorted(
        self._get_mutation_pbs(direct_row), key=lambda m: m.set_cell.value)
    self.assertEqual(beam_row.key, direct_row.row_key)
    self.assertEqual(len(beam_row_mutations), len(bt_row_mutations))

    # check that the values in each beam mutation is equal to the original
    # Bigtable direct row mutations
    for i in range(len(beam_row_mutations)):
      beam_mutation = beam_row_mutations[i]
      bt_mutation = bt_row_mutations[i].set_cell

      self.assertEqual(beam_mutation['type'], b'SetCell')
      self.assertEqual(
          beam_mutation['family_name'].decode(), bt_mutation.family_name)
      self.assertEqual(
          beam_mutation['column_qualifier'], bt_mutation.column_qualifier)
      self.assertEqual(beam_mutation['value'], bt_mutation.value)
      self.assertEqual(
          int.from_bytes(beam_mutation['timestamp_micros'], 'big'),
          bt_mutation.timestamp_micros)

  def test_delete_cells(self):
    # create some delete cell mutations. one with a timestamp range
    direct_row: DirectRow = DirectRow('key-1')
    direct_row.delete_cell('col_fam', b'col-1')
    direct_row.delete_cell(
        'other_col_fam',
        b'col-2',
        time_range=TimestampRange(
            start=datetime.fromtimestamp(10_000_000, tz=timezone.utc)))
    direct_row.delete_cells(
        'another_col_fam', [b'col-3', b'col-4', b'col-5'],
        time_range=TimestampRange(
            start=datetime.fromtimestamp(50_000_000, tz=timezone.utc),
            end=datetime.fromtimestamp(100_000_000, tz=timezone.utc)))

    # get equivalent beam row
    beam_row = next(self.doFn.process(direct_row))

    # sort both lists of mutations for convenience
    beam_row_mutations = sorted(
        beam_row.mutations, key=lambda m: m['column_qualifier'])
    bt_row_mutations = sorted(
        self._get_mutation_pbs(direct_row),
        key=lambda m: m.delete_from_column.column_qualifier)
    self.assertEqual(beam_row.key, direct_row.row_key)
    self.assertEqual(len(beam_row_mutations), len(bt_row_mutations))

    # check that the values in each beam mutation is equal to the original
    # Bigtable direct row mutations
    for i in range(len(beam_row_mutations)):
      beam_mutation = beam_row_mutations[i]
      bt_mutation = bt_row_mutations[i].delete_from_column
      print(bt_mutation)

      self.assertEqual(beam_mutation['type'], b'DeleteFromColumn')
      self.assertEqual(
          beam_mutation['family_name'].decode(), bt_mutation.family_name)
      self.assertEqual(
          beam_mutation['column_qualifier'], bt_mutation.column_qualifier)

      # check we set a timestamp range only when appropriate
      if bt_mutation.time_range.start_timestamp_micros:
        self.assertEqual(
            int.from_bytes(beam_mutation['start_timestamp_micros'], 'big'),
            bt_mutation.time_range.start_timestamp_micros)
      else:
        self.assertTrue('start_timestamp_micros' not in beam_mutation)

      if bt_mutation.time_range.end_timestamp_micros:
        self.assertEqual(
            int.from_bytes(beam_mutation['end_timestamp_micros'], 'big'),
            bt_mutation.time_range.end_timestamp_micros)
      else:
        self.assertTrue('end_timestamp_micros' not in beam_mutation)

  def test_delete_column_family(self):
    # create mutation to delete column family
    direct_row: DirectRow = DirectRow('key-1')
    direct_row.delete_cells('col_fam-1', direct_row.ALL_COLUMNS)
    direct_row.delete_cells('col_fam-2', direct_row.ALL_COLUMNS)

    # get equivalent beam row
    beam_row = next(self.doFn.process(direct_row))

    # sort both lists of mutations for convenience
    beam_row_mutations = sorted(
        beam_row.mutations, key=lambda m: m['family_name'])
    bt_row_mutations = sorted(
        self._get_mutation_pbs(direct_row),
        key=lambda m: m.delete_from_family.family_name)
    self.assertEqual(beam_row.key, direct_row.row_key)
    self.assertEqual(len(beam_row_mutations), len(bt_row_mutations))

    # check that the values in each beam mutation is equal to the original
    # Bigtable direct row mutations
    for i in range(len(beam_row_mutations)):
      beam_mutation = beam_row_mutations[i]
      bt_mutation = bt_row_mutations[i].delete_from_family

      self.assertEqual(beam_mutation['type'], b'DeleteFromFamily')
      self.assertEqual(
          beam_mutation['family_name'].decode(), bt_mutation.family_name)

  def test_delete_row(self):
    # create mutation to delete the Bigtable row
    direct_row: DirectRow = DirectRow('key-1')
    direct_row.delete()

    # get equivalent beam row
    beam_row = next(self.doFn.process(direct_row))
    self.assertEqual(beam_row.key, direct_row.row_key)

    beam_mutation = beam_row.mutations[0]
    self.assertEqual(beam_mutation['type'], b'DeleteFromRow')


@unittest.skipIf(client is None, 'Bigtable dependencies are not installed')
class TestWriteBigTable(unittest.TestCase):
  TABLE_PREFIX = "python-test"
  _PROJECT_ID = TABLE_PREFIX + "-" + str(uuid.uuid4())[:8]
  _INSTANCE_ID = TABLE_PREFIX + "-" + str(uuid.uuid4())[:8]
  _TABLE_ID = TABLE_PREFIX + "-" + str(uuid.uuid4())[:8]

  def setUp(self):
    mock_client = MagicMock()
    instance = Instance(self._INSTANCE_ID, mock_client)
    self.table = Table(self._TABLE_ID, instance)

  @contextlib.contextmanager
  def _start_bundle_with_mocked_mutate_rows(
      self, write_fn, return_value=None, side_effect=None):
    """Attach a table, patch mutate_rows, and start/clean up the bundle.

    In google-cloud-bigtable < 2.48.0, MutationsBatcher calls
    Table.mutate_rows(), which returns a list of rpc.Status protos.
    In >= 2.48.0, MutationsBatcher delegates to the data-client batcher
    (table._table_impl.mutations_batcher()), which calls the underlying GAPIC
    mutate_rows streaming RPC instead. Backing table with a MagicMock client
    (as in setUp) would make _table_impl.mutations_batcher() a no-op MagicMock,
    so on >= 2.48.0 we construct a real Client with AnonymousCredentials (no
    GCP ADC required) and patch only the GAPIC mutate_rows stream.
    """
    if return_value is None and side_effect is None:
      raise ValueError(
          'At least one of return_value or side_effect must be provided.')
    if _installed_bigtable_version() >= Version('2.48.0'):
      bt_client = client.Client(
          project=self._PROJECT_ID, credentials=AnonymousCredentials())
      self.addCleanup(bt_client.close)
      table = bt_client.instance(self._INSTANCE_ID).table(self._TABLE_ID)
      # Client.close() does not close the underlying BigtableDataClient.
      self.addCleanup(table._table_impl.client.close)
      write_fn.table = table
      patch_target = bt_client.table_data_client
      if side_effect is None:
        # Convert the list of per-row rpc.Status objects into the streaming
        # MutateRowsResponse format expected by the GAPIC mutate_rows RPC.
        response = MutateRowsResponse(
            entries=[
                MutateRowsResponse.Entry(index=i, status=status)
                for i, status in enumerate(return_value)
            ])

        def side_effect(*args, **kwargs):
          return iter([response])
    else:
      write_fn.table = self.table
      patch_target = Table

    with patch.object(patch_target,
                      'mutate_rows',
                      return_value=return_value,
                      side_effect=side_effect) as mock_mutate:
      write_fn.start_bundle()
      try:
        yield mock_mutate
      finally:
        if write_fn.batcher is not None:
          try:
            write_fn.batcher.close()
          except Exception:  # pylint: disable=broad-except
            pass
          write_fn.batcher = None

  @patch.object(bigtableio, 'MutationsBatcher', autospec=True)
  @patch.object(bigtableio, 'Client', autospec=True)
  def test_write(self, _client_factory, _batcher_factory):
    direct_rows = [self.generate_row(i) for i in range(5)]
    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    runner = 'FnApiRunner'
    with TestPipeline(runner) as p:
      _ = p | beam.Create(direct_rows) | bigtableio.WriteToBigTable(
          self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID)
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SINK),
        set([
            f"bigtable:{self._PROJECT_ID}.{self._INSTANCE_ID}.{self._TABLE_ID}"
        ]))

  @patch.object(bigtableio, 'MutationsBatcher', autospec=True)
  @patch.object(bigtableio, 'Client', autospec=True)
  def test_closes_client_after_last_bundle(
      self, client_factory, batcher_factory):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID, 1000, 5242880)
    for _ in range(2):
      write_fn.start_bundle()
      write_fn.finish_bundle()

    client_factory.assert_called_once()
    client_factory.return_value.close.assert_not_called()
    self.assertEqual(batcher_factory.return_value.close.call_count, 2)
    write_fn.teardown()
    write_fn.teardown()
    client_factory.return_value.close.assert_called_once_with()
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn._client)

  @patch.object(bigtableio, 'MutationsBatcher', autospec=True)
  @patch.object(bigtableio, 'Client', autospec=True)
  def test_teardown_releases_references_when_close_fails(
      self, client_factory, batcher_factory):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID, 1000, 5242880)
    write_fn.start_bundle()
    close_error = RuntimeError('close failed')
    client_factory.return_value.close.side_effect = close_error
    with self.assertLogs(bigtableio.__name__, level='WARNING') as logs:
      write_fn.teardown()
    self.assertIn('Failed to close Bigtable client', logs.output[0])
    self.assertIs(logs.records[0].exc_info[1], close_error)

    self.assertIsNone(write_fn._client)
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn.batcher)
    write_fn.teardown()
    client_factory.return_value.close.assert_called_once_with()
    batcher_factory.return_value.close.assert_not_called()

  @patch.object(bigtableio, 'Client', autospec=True)
  def test_teardown_after_partial_start(self, client_factory):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID, 1000, 5242880)
    client = client_factory.return_value
    client.instance.side_effect = RuntimeError('instance unavailable')

    for _ in range(2):
      with self.assertRaisesRegex(RuntimeError, 'instance unavailable'):
        write_fn.start_bundle()
    write_fn.teardown()

    client_factory.assert_called_once()
    client.close.assert_called_once_with()

  def test_write_metrics(self):
    MetricsEnvironment.process_wide_container().reset()
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    number_of_rows = 2
    error = Status()
    error.message = 'Entity already exists.'
    error.code = ALREADY_EXISTS
    success = Status()
    success.message = 'Success'
    success.code = OK
    rows_response = [error, success] * number_of_rows
    with self._start_bundle_with_mocked_mutate_rows(write_fn,
                                                    return_value=rows_response):
      direct_rows = [self.generate_row(i) for i in range(number_of_rows * 2)]
      for direct_row in direct_rows:
        write_fn.process(direct_row)
      try:
        write_fn.finish_bundle()
      except:  # pylint: disable=bare-except
        # Currently we fail the bundle when there are any failures.
        # TODO(https://github.com/apache/beam/issues/21396): remove after
        # bigtableio can selectively retry.
        pass
      self.verify_write_call_metric(
          self._PROJECT_ID,
          self._INSTANCE_ID,
          self._TABLE_ID,
          ServiceCallMetric.bigtable_error_code_to_grpc_status_string(
              ALREADY_EXISTS),
          2)
      self.verify_write_call_metric(
          self._PROJECT_ID,
          self._INSTANCE_ID,
          self._TABLE_ID,
          ServiceCallMetric.bigtable_error_code_to_grpc_status_string(OK),
          2)

  def test_write_batch_error_surfaces_from_async_flush(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1,
        max_row_bytes=5242880)
    direct_rows = [self.generate_row(i) for i in range(5)]
    with self._start_bundle_with_mocked_mutate_rows(
        write_fn, side_effect=RuntimeError('batch RPC failed')) as mock_mutate:
      for direct_row in direct_rows:
        write_fn.process(direct_row)
      with self.assertRaises((MutationsBatchError, RuntimeError)) as cm:
        write_fn.finish_bundle()
      self.assertGreater(
          mock_mutate.call_count, 0, 'async batch was never flushed')
      causes = getattr(cm.exception, 'exc', [cm.exception])
      self.assertTrue(any('batch RPC failed' in str(e) for e in causes))

  def test_write_batch_error_surfaces_from_buffered_rows(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    with self._start_bundle_with_mocked_mutate_rows(
        write_fn, side_effect=RuntimeError('batch RPC failed')) as mock_mutate:
      write_fn.process(self.generate_row(0))
      with self.assertRaises((MutationsBatchError, RuntimeError)) as cm:
        write_fn.finish_bundle()
      self.assertGreater(
          mock_mutate.call_count, 0, 'buffered row was never flushed')
      causes = getattr(cm.exception, 'exc', [cm.exception])
      self.assertTrue(any('batch RPC failed' in str(e) for e in causes))

  def test_write_close_error_is_surfaced(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.start_bundle()

    with patch.object(MutationsBatcher,
                      'close',
                      side_effect=Exception('error on close')) as mock_close:
      write_fn.process(self.generate_row(0))
      with self.assertRaises(Exception):
        write_fn.finish_bundle()
      mock_close.assert_called_once()

  def generate_row(self, index=0):
    rand = choice(string.ascii_letters + string.digits)
    value = ''.join(rand for i in range(100))
    column_family_id = 'cf1'
    key = "beam_key%s" % ('{0:07}'.format(index))
    direct_row = DirectRow(row_key=key)
    for column_id in range(10):
      direct_row.set_cell(
          column_family_id, ('field%s' % column_id).encode('utf-8'),
          value,
          datetime.now())
    return direct_row

  def verify_write_call_metric(
      self, project_id, instance_id, table_id, status, count):
    """Check if a metric was recorded for the Datastore IO write API call."""
    process_wide_monitoring_infos = list(
        MetricsEnvironment.process_wide_container().
        to_runner_api_monitoring_infos(None).values())
    resource = resource_identifiers.BigtableTable(
        project_id, instance_id, table_id)
    labels = {
        monitoring_infos.SERVICE_LABEL: 'BigTable',
        monitoring_infos.METHOD_LABEL: 'google.bigtable.v2.MutateRows',
        monitoring_infos.RESOURCE_LABEL: resource,
        monitoring_infos.BIGTABLE_PROJECT_ID_LABEL: project_id,
        monitoring_infos.INSTANCE_ID_LABEL: instance_id,
        monitoring_infos.TABLE_ID_LABEL: table_id,
        monitoring_infos.STATUS_LABEL: status
    }
    expected_mi = monitoring_infos.int64_counter(
        monitoring_infos.API_REQUEST_COUNT_URN, count, labels=labels)
    expected_mi.ClearField("start_time")

    found = False
    for actual_mi in process_wide_monitoring_infos:
      actual_mi.ClearField("start_time")
      if expected_mi == actual_mi:
        found = True
        break
    self.assertTrue(
        found, "Did not find write call metric with status: %s" % status)

  @patch.object(bigtableio, 'Client', autospec=True)
  def test_custom_flush_config(self, _client_factory):
    direct_rows = [self.generate_row(0)]
    with patch.object(
        MutationsBatcher, '__init__', return_value=None) as mock_init, \
      patch.object(MutationsBatcher, 'mutate'), \
      patch.object(MutationsBatcher, 'close'), TestPipeline() as p:
      _ = p | beam.Create(direct_rows) | bigtableio.WriteToBigTable(
          self._PROJECT_ID,
          self._INSTANCE_ID,
          self._TABLE_ID,
          flush_count=1001,
          max_row_bytes=5000001)

    mock_init.assert_called_once()
    call_args = mock_init.call_args.kwargs
    assert call_args['flush_count'] == 1001
    assert call_args['max_row_bytes'] == 5000001


if __name__ == '__main__':
  unittest.main()
