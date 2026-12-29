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

import atexit
import contextlib
import importlib.metadata
import logging
import os
import pickle
import string
import threading
import time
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
from apache_beam import version as beam_version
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


def _real_inner_data_batcher(batcher):
  """Return the 2.48+ delegated data-client batcher, or None."""
  inner = getattr(batcher, '_batcher', None)
  if inner is None:
    return None
  if not isinstance(getattr(inner, '_staged_entries', None), list):
    return None
  return inner


class _ClosedFlag(object):
  def __init__(self):
    self.was_set = False

  def set(self):
    self.was_set = True


class _RaisingLock(object):
  def __enter__(self):
    raise RuntimeError('lock failed')

  def __exit__(self, exc_type, exc, tb):
    return False


class _DiscardRaisesInner(object):
  """Fake inner batcher whose staged-entry assignment raises."""
  def __init__(self, on_exit, flush_job, flush_executor, rpc_executor):
    self._closed = _ClosedFlag()
    self._flush_timer = MagicMock(name='flush_timer')
    self._stage_lock = _RaisingLock()
    self._on_exit = on_exit
    self._flush_jobs = [flush_job]
    self._sync_flush_executor = flush_executor
    self._sync_rpc_executor = rpc_executor
    self._rows = ['pending']

  @property
  def _staged_entries(self):
    return self._rows

  @_staged_entries.setter
  def _staged_entries(self, value):
    raise RuntimeError('cannot discard')


class _FlushJobsChangingSize(object):
  """Iterable that raises once like a set mutated during ``list()``."""
  def __init__(self, jobs):
    self._jobs = list(jobs)
    self.list_attempts = 0

  def __bool__(self):
    return True

  def __iter__(self):
    self.list_attempts += 1
    if self.list_attempts == 1:
      raise RuntimeError('Set changed size during iteration')
    return iter(self._jobs)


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
    bigtableio._clear_client_cache()
    mock_client = MagicMock()
    instance = Instance(self._INSTANCE_ID, mock_client)
    self.table = Table(self._TABLE_ID, instance)

  def tearDown(self):
    bigtableio._clear_client_cache()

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
        # Mirror _BigTableWriteFn.finish_bundle(): close() already unregisters
        # atexit and, on >=2.48, the inner data-client batcher. If close()
        # does not complete, unregister the outer hook and abort the inner
        # batcher so addCleanup(table._table_impl.client.close) does not leave
        # its _on_exit hook, flush timer, or executor threads running.
        if write_fn.batcher is not None:
          batcher = write_fn.batcher
          closed = False
          try:
            batcher.close()
            closed = True
          except Exception:  # pylint: disable=broad-except
            pass
          if not closed:
            try:
              atexit.unregister(batcher.close)
            except Exception:  # pylint: disable=broad-except
              pass
            bigtableio._abort_delegated_data_batcher(batcher)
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
  def test_teardown_keeps_shared_client_open_after_last_bundle(
      self, client_factory, batcher_factory):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID, 1000, 5242880)
    for _ in range(2):
      write_fn.start_bundle()
      write_fn.finish_bundle()
    self.assertIsNone(write_fn.batcher)

    client_factory.assert_called_once()
    self.assertEqual(batcher_factory.return_value.close.call_count, 2)
    # The shared client is reused by other writers in the process, so
    # teardown must not close it.
    write_fn.teardown()
    write_fn.teardown()
    client_factory.return_value.close.assert_not_called()
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn.batcher)
    self.assertIsNone(write_fn.service_call_metric)

    # A later writer for the same project reuses the cached client.
    other_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID, 1000, 5242880)
    other_fn.start_bundle()
    other_fn.finish_bundle()
    other_fn.teardown()
    client_factory.assert_called_once()
    client_factory.return_value.close.assert_not_called()

  @patch.object(bigtableio, 'MutationsBatcher', autospec=True)
  @patch.object(bigtableio, 'Client', autospec=True)
  def test_teardown_does_not_close_batcher_when_bundle_is_aborted(
      self, client_factory, batcher_factory):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID, 1000, 5242880)
    write_fn.start_bundle()
    write_fn.teardown()
    batcher_factory.return_value.close.assert_not_called()
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn.batcher)
    self.assertIsNone(write_fn.service_call_metric)
    write_fn.teardown()
    batcher_factory.return_value.close.assert_not_called()
    client_factory.return_value.close.assert_not_called()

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

    # The client created before the failure stays cached for reuse and is
    # not closed by teardown.
    client_factory.assert_called_once()
    client.close.assert_not_called()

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
    registered_close = write_fn.batcher.close
    self.addCleanup(atexit.unregister, registered_close)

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

  def test_reuses_client_per_project_across_instances_and_bundles(self):
    mock_client_a = MagicMock(name='client_a')
    mock_client_b = MagicMock(name='client_b')
    mock_client_a.instance.return_value.table.return_value = MagicMock()
    mock_client_b.instance.return_value.table.return_value = MagicMock()

    def client_factory(**kwargs):
      project = kwargs['project']
      if project == 'proj-a':
        return mock_client_a
      if project == 'proj-b':
        return mock_client_b
      raise AssertionError('unexpected project %s' % project)

    with patch.object(bigtableio, 'Client',
                      side_effect=client_factory) as mock_ctor:
      with patch.object(MutationsBatcher, '__init__', return_value=None), \
           patch.object(MutationsBatcher, 'mutate'), \
           patch.object(MutationsBatcher, 'close'):
        fn1 = bigtableio._BigTableWriteFn(
            'proj-a',
            'inst-1',
            'table-1',
            flush_count=1000,
            max_row_bytes=5242880)
        fn2 = bigtableio._BigTableWriteFn(
            'proj-a',
            'inst-1',
            'table-2',
            flush_count=1000,
            max_row_bytes=5242880)
        fn3 = bigtableio._BigTableWriteFn(
            'proj-b',
            'inst-2',
            'table-3',
            flush_count=1000,
            max_row_bytes=5242880)

        fn1.start_bundle()
        fn1.finish_bundle()
        fn1.start_bundle()
        fn1.finish_bundle()
        fn1.teardown()

        fn2.start_bundle()
        fn2.finish_bundle()
        fn2.teardown()

        fn3.start_bundle()
        fn3.finish_bundle()
        fn3.teardown()

    self.assertEqual(mock_ctor.call_count, 2)
    constructed_projects = [
        call.kwargs['project'] for call in mock_ctor.call_args_list
    ]
    self.assertEqual(constructed_projects, ['proj-a', 'proj-b'])
    expected_user_agent = (
        "apache-beam/%s (GPN:Beam)" % beam_version.__version__)
    for call in mock_ctor.call_args_list:
      self.assertEqual(
          call.kwargs['client_info'].user_agent, expected_user_agent)
    mock_client_a.close.assert_not_called()
    mock_client_b.close.assert_not_called()

  def test_teardown_clears_references_without_closing_batcher(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.start_bundle()
    self.assertIsNotNone(write_fn.batcher)
    self.assertIsNotNone(write_fn.table)
    batcher = write_fn.batcher
    registered_close = batcher.close
    self.addCleanup(atexit.unregister, registered_close)
    with patch.object(batcher, 'close') as mock_close:
      write_fn.teardown()
      mock_close.assert_not_called()
    self.assertIsNone(write_fn.batcher)
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn.service_call_metric)

  def test_teardown_does_not_retry_failed_finish_bundle_close(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.start_bundle()
    registered_close = write_fn.batcher.close
    self.addCleanup(atexit.unregister, registered_close)
    with patch.object(MutationsBatcher,
                      'close',
                      side_effect=Exception('error on close')) as mock_close:
      with self.assertRaises(Exception):
        write_fn.finish_bundle()
      mock_close.assert_called_once()
      write_fn.teardown()
      mock_close.assert_called_once()
    self.assertIsNone(write_fn.batcher)
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn.service_call_metric)

  def test_teardown_does_not_flush_uncommitted_rows_from_aborted_bundle(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    ok = Status()
    ok.code = OK
    with self._start_bundle_with_mocked_mutate_rows(
        write_fn, return_value=[ok]) as mock_mutate:
      self.assertIsInstance(write_fn.batcher, MutationsBatcher)
      batcher = write_fn.batcher
      registered_close = batcher.close
      inner = _real_inner_data_batcher(batcher)
      inner_on_exit = getattr(inner, '_on_exit', None) if inner else None
      self.addCleanup(atexit.unregister, registered_close)
      if inner_on_exit is not None:
        self.addCleanup(atexit.unregister, inner_on_exit)
      # Spy the 2.44-2.47 flush path (close() -> flush()) and the 2.48+
      # path (close() -> _close_batcher()) without replacing batcher.close,
      # so atexit.unregister(batcher.close) still matches the registered hook.
      flush_calls = []
      real_flush = batcher.flush

      def wrapped_flush(*args, **kwargs):
        flush_calls.append('flush')
        return real_flush(*args, **kwargs)

      batcher.flush = wrapped_flush
      real_close_batcher = getattr(batcher, '_close_batcher', None)
      if real_close_batcher is not None:

        def wrapped_close_batcher(*args, **kwargs):
          flush_calls.append('_close_batcher')
          return real_close_batcher(*args, **kwargs)

        batcher._close_batcher = wrapped_close_batcher
      with patch.object(atexit, 'unregister',
                        wraps=atexit.unregister) as mock_unreg:
        write_fn.process(self.generate_row(0))
        write_fn.teardown()
        mock_mutate.assert_not_called()
        self.assertEqual(flush_calls, [])
        mock_unreg.assert_any_call(registered_close)
        if inner is not None:
          mock_unreg.assert_any_call(inner_on_exit)
          self.assertTrue(inner._closed.is_set())
          self.assertEqual(inner._staged_entries, [])
          if hasattr(inner, '_staged_count'):
            self.assertEqual(inner._staged_count, 0)
          if hasattr(inner, '_staged_bytes'):
            self.assertEqual(inner._staged_bytes, 0)
    self.assertIsNone(write_fn.batcher)
    self.assertIsNone(write_fn.table)
    self.assertIsNone(write_fn.service_call_metric)

  def test_teardown_abort_does_not_poison_shared_client_for_next_bundle(self):
    # Drive both bundles through _get_shared_client (table is None). Do not
    # reuse _start_bundle_with_mocked_mutate_rows, which binds a Table and
    # skips the cache. With table cleared, start_bundle() reuses the cached
    # Client and builds only a new Table.
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    self.assertIsNone(write_fn.table)
    bigtableio._clear_client_cache()
    self.addCleanup(bigtableio._clear_client_cache)

    created = []
    close_calls = []
    seen = set()

    def wrap_close(obj, name, label):
      if obj is None:
        return
      key = (id(obj), name)
      if key in seen:
        return
      real = getattr(obj, name, None)
      if not callable(real):
        return
      seen.add(key)

      def wrapped(*args, **kwargs):
        close_calls.append(label)
        return real(*args, **kwargs)

      setattr(obj, name, wrapped)

    def client_factory(*args, **kwargs):
      project = kwargs.get('project', args[0] if args else None)
      bt_client = client.Client(
          project=project,
          credentials=AnonymousCredentials(),
          client_info=kwargs.get('client_info'))
      created.append(bt_client)
      real_client_close = bt_client.close
      wrap_close(bt_client, 'close', 'Client.close')
      self.addCleanup(real_client_close)
      tdc = getattr(bt_client, 'table_data_client', None)
      if tdc is not None:
        tdc_close = getattr(tdc, 'close', None)
        if callable(tdc_close):
          wrap_close(tdc, 'close', 'table_data_client.close')
          self.addCleanup(tdc_close)
        transport = getattr(tdc, 'transport', None)
        if transport is not None:
          transport_close = getattr(transport, 'close', None)
          if callable(transport_close):
            wrap_close(transport, 'close', 'transport.close')
            self.addCleanup(transport_close)
      return bt_client

    ge_248 = _installed_bigtable_version() >= Version('2.48.0')
    ok = Status()
    ok.code = OK

    def mutate_rows_impl(*args, **kwargs):
      if close_calls:
        raise RuntimeError('mutate_rows on closed client')
      if ge_248:
        response = MutateRowsResponse(
            entries=[MutateRowsResponse.Entry(index=0, status=ok)])
        return iter([response])
      return [ok]

    with patch.object(bigtableio, 'Client',
                      side_effect=client_factory) as mock_ctor:
      write_fn.table = None
      write_fn.start_bundle()
      bt_client = created[0]
      first_table = write_fn.table
      first_batcher = write_fn.batcher
      inner = _real_inner_data_batcher(first_batcher)
      self.addCleanup(atexit.unregister, first_batcher.close)
      if inner is not None:
        self.addCleanup(atexit.unregister, inner._on_exit)
      impl = getattr(first_table, '_table_impl', None)
      data_client = getattr(impl, 'client', None) if impl is not None else None
      if data_client is not None:
        wrap_close(
            getattr(data_client, 'transport', None), 'close', 'transport.close')
        self.addCleanup(data_client.close)
      if ge_248:
        mutate_patch = patch.object(
            bt_client.table_data_client,
            'mutate_rows',
            side_effect=mutate_rows_impl)
      else:
        mutate_patch = patch.object(
            Table, 'mutate_rows', side_effect=mutate_rows_impl)
      with mutate_patch as mock_mutate:
        write_fn.process(self.generate_row(0))
        write_fn.teardown()
        mock_mutate.assert_not_called()
        if inner is not None:
          self.assertTrue(inner._closed.is_set())
          self.assertEqual(inner._staged_entries, [])
          if hasattr(inner, '_staged_count'):
            self.assertEqual(inner._staged_count, 0)
          if hasattr(inner, '_staged_bytes'):
            self.assertEqual(inner._staged_bytes, 0)
        write_fn.table = None
        write_fn.start_bundle()
        self.assertIsNot(write_fn.batcher, first_batcher)
        self.assertIsNot(write_fn.table, first_table)
        self.assertIs(write_fn.table._instance._client, bt_client)
        self.assertEqual(mock_ctor.call_count, 1)
        second_batcher = write_fn.batcher
        self.addCleanup(atexit.unregister, second_batcher.close)
        second_inner = _real_inner_data_batcher(second_batcher)
        if second_inner is not None:
          self.addCleanup(atexit.unregister, second_inner._on_exit)
        write_fn.process(self.generate_row(1))
        write_fn.finish_bundle()
        self.assertEqual(mock_mutate.call_count, 1)
        self.assertEqual(close_calls, [])
    self.assertIsNone(write_fn.batcher)

  def test_finish_bundle_unregisters_atexit_when_close_raises(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    ok = Status()
    ok.code = OK
    ge_248 = _installed_bigtable_version() >= Version('2.48.0')
    with patch.object(atexit, 'register', wraps=atexit.register) as mock_reg:
      with patch.object(atexit, 'unregister',
                        wraps=atexit.unregister) as mock_unreg:
        with self._start_bundle_with_mocked_mutate_rows(
            write_fn, return_value=[ok]) as mock_mutate:
          batcher = write_fn.batcher
          # Bound method atexit registered. Fail close via flush/_close_batcher
          # without replacing this hook, so unregister still matches it.
          registered_close = batcher.close
          inner = _real_inner_data_batcher(batcher)
          inner_on_exit = getattr(inner, '_on_exit', None) if inner else None
          self.addCleanup(atexit.unregister, registered_close)
          if inner_on_exit is not None:
            self.addCleanup(atexit.unregister, inner_on_exit)
          write_fn.process(self.generate_row(0))
          # Fail the version-specific flush inside close() without replacing
          # batcher.close, so unregister still targets the registered hook.
          if getattr(batcher, '_close_batcher', None) is not None:

            def fail_close_batcher(*args, **kwargs):
              raise RuntimeError('close failed')

            batcher._close_batcher = fail_close_batcher
          else:

            def fail_flush(*args, **kwargs):
              raise RuntimeError('close failed')

            batcher.flush = fail_flush
          if ge_248:
            with self.assertRaisesRegex(RuntimeError, r'^close failed$'):
              write_fn.finish_bundle()
          else:
            with self.assertRaises(MutationsBatchError) as cm:
              write_fn.finish_bundle()
            causes = cm.exception.exc
            if not isinstance(causes, (list, tuple)):
              causes = [causes]
            self.assertTrue(
                any(
                    isinstance(e, RuntimeError) and str(e) == 'close failed'
                    for e in causes),
                causes)
          mock_unreg.assert_any_call(registered_close)
          reg_count = sum(
              1 for call in mock_reg.call_args_list
              if call.args and call.args[0] == registered_close)
          unreg_count = sum(
              1 for call in mock_unreg.call_args_list
              if call.args and call.args[0] == registered_close)
          self.assertGreaterEqual(unreg_count, max(reg_count, 1))
          mock_mutate.assert_not_called()
          if inner is not None:
            mock_unreg.assert_any_call(inner_on_exit)
            self.assertTrue(inner._closed.is_set())
            self.assertEqual(inner._staged_entries, [])
            if hasattr(inner, '_staged_count'):
              self.assertEqual(inner._staged_count, 0)
            if hasattr(inner, '_staged_bytes'):
              self.assertEqual(inner._staged_bytes, 0)
    self.assertIsNone(write_fn.batcher)

  def test_abort_delegated_data_batcher_noop_for_non_list_staged_entries(self):
    outer = MagicMock(name='outer')
    outer._batcher = MagicMock(name='inner')
    with patch.object(atexit, 'unregister') as mock_unreg:
      bigtableio._abort_delegated_data_batcher(outer)
    mock_unreg.assert_not_called()
    outer._batcher._flush_timer.cancel.assert_not_called()

  def test_abort_delegated_data_batcher_lock_path_discards_and_shuts_down(self):
    def on_exit():
      return None

    flush_job = MagicMock(name='flush_job')
    flush_executor = MagicMock(name='flush_executor')
    rpc_executor = MagicMock(name='rpc_executor')
    inner = MagicMock(name='inner')
    inner._staged_entries = ['pending']
    inner._staged_count = 3
    inner._staged_bytes = 12
    inner._closed = _ClosedFlag()
    inner._flush_timer = MagicMock(name='flush_timer')
    inner._stage_lock = threading.Lock()
    inner._on_exit = on_exit
    inner._flush_jobs = [flush_job]
    inner._sync_flush_executor = flush_executor
    inner._sync_rpc_executor = rpc_executor
    outer = MagicMock(name='outer')
    outer._batcher = inner
    with patch.object(atexit, 'unregister',
                      wraps=atexit.unregister) as mock_unreg:
      bigtableio._abort_delegated_data_batcher(outer)
    self.assertTrue(inner._closed.was_set)
    inner._flush_timer.cancel.assert_called_once_with()
    self.assertEqual(inner._staged_entries, [])
    self.assertEqual(inner._staged_count, 0)
    self.assertEqual(inner._staged_bytes, 0)
    mock_unreg.assert_any_call(on_exit)
    flush_job.cancel.assert_called_once_with()
    flush_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)
    rpc_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)

  def test_abort_delegated_data_batcher_lock_failure_still_discards(self):
    def on_exit():
      return None

    flush_job = MagicMock(name='flush_job')
    flush_executor = MagicMock(name='flush_executor')
    rpc_executor = MagicMock(name='rpc_executor')
    inner = MagicMock(name='inner')
    inner._staged_entries = ['pending']
    inner._staged_count = 1
    inner._staged_bytes = 4
    inner._closed = _ClosedFlag()
    inner._flush_timer = MagicMock(name='flush_timer')
    inner._stage_lock = _RaisingLock()
    inner._on_exit = on_exit
    inner._flush_jobs = [flush_job]
    inner._sync_flush_executor = flush_executor
    inner._sync_rpc_executor = rpc_executor
    outer = MagicMock(name='outer')
    outer._batcher = inner
    with patch.object(atexit, 'unregister',
                      wraps=atexit.unregister) as mock_unreg:
      bigtableio._abort_delegated_data_batcher(outer)
    self.assertEqual(inner._staged_entries, [])
    self.assertEqual(inner._staged_count, 0)
    self.assertEqual(inner._staged_bytes, 0)
    mock_unreg.assert_any_call(on_exit)
    flush_job.cancel.assert_called_once_with()
    flush_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)
    rpc_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)

  def test_abort_delegated_data_batcher_discard_failure_still_unregisters(self):
    def on_exit():
      return None

    flush_job = MagicMock(name='flush_job')
    flush_executor = MagicMock(name='flush_executor')
    rpc_executor = MagicMock(name='rpc_executor')
    inner = _DiscardRaisesInner(
        on_exit, flush_job, flush_executor, rpc_executor)
    outer = MagicMock(name='outer')
    outer._batcher = inner
    with patch.object(atexit, 'unregister',
                      wraps=atexit.unregister) as mock_unreg:
      bigtableio._abort_delegated_data_batcher(outer)
    mock_unreg.assert_any_call(on_exit)
    flush_job.cancel.assert_called_once_with()
    flush_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)
    rpc_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)
    self.assertTrue(inner._closed.was_set)

  def test_abort_delegated_data_batcher_shutdown_typeerror_falls_back(self):
    shutdown_calls = []

    def shutdown(*args, **kwargs):
      shutdown_calls.append(dict(kwargs))
      if kwargs.get('cancel_futures'):
        raise TypeError('unexpected keyword argument cancel_futures')

    def on_exit():
      return None

    inner = MagicMock(name='inner')
    inner._staged_entries = []
    inner._closed = _ClosedFlag()
    inner._flush_timer = MagicMock(name='flush_timer')
    inner._stage_lock = None
    inner._on_exit = on_exit
    inner._flush_jobs = []
    inner._sync_flush_executor.shutdown.side_effect = shutdown
    inner._sync_rpc_executor.shutdown.side_effect = shutdown
    outer = MagicMock(name='outer')
    outer._batcher = inner
    bigtableio._abort_delegated_data_batcher(outer)
    self.assertEqual(
        shutdown_calls,
        [{
            'wait': False, 'cancel_futures': True
        }, {
            'wait': False
        }, {
            'wait': False, 'cancel_futures': True
        }, {
            'wait': False
        }])

  def test_abort_delegated_data_batcher_unregister_error_still_shuts_down(self):
    def on_exit():
      return None

    flush_job = MagicMock(name='flush_job')
    flush_executor = MagicMock(name='flush_executor')
    rpc_executor = MagicMock(name='rpc_executor')
    inner = MagicMock(name='inner')
    inner._staged_entries = []
    inner._closed = _ClosedFlag()
    inner._flush_timer = MagicMock(name='flush_timer')
    inner._stage_lock = None
    inner._on_exit = on_exit
    inner._flush_jobs = [flush_job]
    inner._sync_flush_executor = flush_executor
    inner._sync_rpc_executor = rpc_executor
    outer = MagicMock(name='outer')
    outer._batcher = inner
    with patch.object(atexit,
                      'unregister',
                      side_effect=RuntimeError('eq failed')):
      bigtableio._abort_delegated_data_batcher(outer)
    flush_job.cancel.assert_called_once_with()
    flush_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)
    rpc_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)

  def test_finish_bundle_propagates_close_error_if_unregister_raises(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    batcher = MagicMock(name='batcher')
    batcher.close.side_effect = RuntimeError('close failed')
    write_fn.batcher = batcher
    with patch.object(atexit,
                      'unregister',
                      side_effect=RuntimeError('unreg failed')):
      with patch.object(bigtableio,
                        '_abort_delegated_data_batcher') as mock_abort:
        with self.assertRaisesRegex(RuntimeError, 'close failed'):
          write_fn.finish_bundle()
        mock_abort.assert_called_once_with(batcher)
    self.assertIsNone(write_fn.batcher)

  def test_teardown_aborts_if_unregister_raises(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    batcher = MagicMock(name='batcher')
    write_fn.batcher = batcher
    write_fn.table = MagicMock(name='table')
    with patch.object(atexit,
                      'unregister',
                      side_effect=RuntimeError('unreg failed')):
      with patch.object(bigtableio,
                        '_abort_delegated_data_batcher') as mock_abort:
        write_fn.teardown()
        mock_abort.assert_called_once_with(batcher)
    self.assertIsNone(write_fn.batcher)

  def test_abort_delegated_data_batcher_retries_flush_jobs_snapshot(self):
    def on_exit():
      return None

    flush_job = MagicMock(name='flush_job')
    flush_executor = MagicMock(name='flush_executor')
    rpc_executor = MagicMock(name='rpc_executor')
    inner = MagicMock(name='inner')
    inner._staged_entries = []
    inner._closed = _ClosedFlag()
    inner._flush_timer = MagicMock(name='flush_timer')
    inner._stage_lock = None
    inner._on_exit = on_exit
    jobs = _FlushJobsChangingSize([flush_job])
    inner._flush_jobs = jobs
    inner._sync_flush_executor = flush_executor
    inner._sync_rpc_executor = rpc_executor
    outer = MagicMock(name='outer')
    outer._batcher = inner
    bigtableio._abort_delegated_data_batcher(outer)
    self.assertGreaterEqual(jobs.list_attempts, 2)
    flush_job.cancel.assert_called_once_with()
    flush_executor.shutdown.assert_called_once_with(
        wait=False, cancel_futures=True)

  def test_finish_bundle_skips_abort_when_close_succeeds(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    batcher = MagicMock(name='batcher')
    write_fn.batcher = batcher
    with patch.object(bigtableio,
                      '_abort_delegated_data_batcher') as mock_abort:
      with patch.object(atexit, 'unregister') as mock_unreg:
        write_fn.finish_bundle()
    batcher.close.assert_called_once_with()
    mock_abort.assert_not_called()
    mock_unreg.assert_not_called()
    self.assertIsNone(write_fn.batcher)

  def test_finish_bundle_aborts_when_close_raises(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    batcher = MagicMock(name='batcher')
    batcher.close.side_effect = RuntimeError('close failed')
    write_fn.batcher = batcher
    with patch.object(bigtableio,
                      '_abort_delegated_data_batcher') as mock_abort:
      with patch.object(atexit, 'unregister') as mock_unreg:
        with self.assertRaises(RuntimeError):
          write_fn.finish_bundle()
    mock_unreg.assert_called_once_with(batcher.close)
    mock_abort.assert_called_once_with(batcher)
    self.assertIsNone(write_fn.batcher)

  def test_start_bundle_helper_aborts_when_close_raises(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    ok = Status()
    ok.code = OK
    with patch.object(
        bigtableio,
        '_abort_delegated_data_batcher',
        wraps=bigtableio._abort_delegated_data_batcher) as mock_abort:
      with patch.object(atexit, 'unregister',
                        wraps=atexit.unregister) as mock_unreg:
        with self._start_bundle_with_mocked_mutate_rows(write_fn,
                                                        return_value=[ok]):
          batcher = write_fn.batcher
          registered_close = batcher.close
          inner = _real_inner_data_batcher(batcher)
          self.addCleanup(atexit.unregister, registered_close)
          if inner is not None:
            self.addCleanup(atexit.unregister, inner._on_exit)
          write_fn.process(self.generate_row(0))

          def fail_close(*args, **kwargs):
            raise RuntimeError('close failed')

          batcher.close = fail_close
        mock_unreg.assert_any_call(fail_close)
        mock_abort.assert_called_once_with(batcher)
        if inner is not None:
          self.assertTrue(inner._closed.is_set())
          self.assertEqual(inner._staged_entries, [])
    self.assertIsNone(write_fn.batcher)

  def test_start_bundle_helper_skips_abort_when_close_succeeds(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    ok = Status()
    ok.code = OK
    with patch.object(bigtableio,
                      '_abort_delegated_data_batcher') as mock_abort:
      with self._start_bundle_with_mocked_mutate_rows(write_fn,
                                                      return_value=[ok]):
        write_fn.process(self.generate_row(0))
      mock_abort.assert_not_called()
    self.assertIsNone(write_fn.batcher)

  def test_finish_bundle_successful_close_unregisters_without_abort(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    ok = Status()
    ok.code = OK
    with self._start_bundle_with_mocked_mutate_rows(write_fn,
                                                    return_value=[ok]):
      batcher = write_fn.batcher
      registered_close = batcher.close
      inner = _real_inner_data_batcher(batcher)
      inner_on_exit = getattr(inner, '_on_exit', None) if inner else None
      self.addCleanup(atexit.unregister, registered_close)
      if inner_on_exit is not None:
        self.addCleanup(atexit.unregister, inner_on_exit)
      write_fn.process(self.generate_row(0))
      with patch.object(bigtableio,
                        '_abort_delegated_data_batcher') as mock_abort:
        with patch.object(atexit, 'unregister',
                          wraps=atexit.unregister) as mock_unreg:
          write_fn.finish_bundle()
      mock_abort.assert_not_called()
      mock_unreg.assert_any_call(registered_close)
      if inner_on_exit is not None:
        mock_unreg.assert_any_call(inner_on_exit)
        self.assertTrue(inner._closed.is_set())
    self.assertIsNone(write_fn.batcher)

  def test_teardown_unregisters_atexit_before_aborting_inner_batcher(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    batcher = MagicMock(name='batcher')
    write_fn.batcher = batcher
    write_fn.table = MagicMock(name='table')
    order = []
    with patch.object(atexit,
                      'unregister',
                      side_effect=lambda fn: order.append('unregister')):
      with patch.object(bigtableio,
                        '_abort_delegated_data_batcher',
                        side_effect=lambda b: order.append('abort')):
        write_fn.teardown()
    self.assertEqual(order, ['unregister', 'abort'])

  def test_client_cache_key_treats_empty_emulator_host_as_unset(self):
    with patch.dict(os.environ, {}, clear=False):
      os.environ.pop('BIGTABLE_EMULATOR_HOST', None)
      unset_key = bigtableio._client_cache_key('proj-empty')
      os.environ['BIGTABLE_EMULATOR_HOST'] = ''
      empty_key = bigtableio._client_cache_key('proj-empty')
    self.assertEqual(unset_key, empty_key)
    self.assertEqual(empty_key, ('proj-empty', None))

    mock_client = MagicMock(name='shared')
    with patch.object(bigtableio, 'Client',
                      return_value=mock_client) as mock_ctor, \
         patch.dict(os.environ, {}, clear=False):
      os.environ.pop('BIGTABLE_EMULATOR_HOST', None)
      first = bigtableio._get_shared_client('proj-empty')
      os.environ['BIGTABLE_EMULATOR_HOST'] = ''
      second = bigtableio._get_shared_client('proj-empty')
    self.assertIs(first, second)
    self.assertEqual(mock_ctor.call_count, 1)

  def test_write_mutate_metrics_skips_when_service_call_metric_is_none(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.start_bundle()
    batcher = write_fn.batcher
    self.addCleanup(atexit.unregister, batcher.close)
    write_fn.teardown()
    self.assertIsNone(write_fn.service_call_metric)
    status = Status()
    status.code = OK
    write_fn.write_mutate_metrics([status])

  def test_pickle_roundtrip_resets_runtime_state(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.batcher = MagicMock()
    write_fn.service_call_metric = MagicMock()
    restored = pickle.loads(pickle.dumps(write_fn))
    self.assertEqual(restored.beam_options, write_fn.beam_options)
    self.assertIsNone(restored.table)
    self.assertIsNone(restored.batcher)
    self.assertIsNone(restored.service_call_metric)
    self.assertEqual(restored.__class__.__name__, '_BigTableWriteFn')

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

  def test_get_shared_client_is_thread_safe(self):
    n_threads = 8
    start = threading.Barrier(n_threads)
    construction_started = threading.Event()
    release_construction = threading.Event()
    expected_client = MagicMock(name='shared_client')
    results = [None] * n_threads
    errors = []

    def client_factory(**kwargs):
      construction_started.set()
      # Hold construction so concurrent callers overlap if the cache lock
      # is missing.
      release_construction.wait(timeout=5.0)
      return expected_client

    def worker(i):
      try:
        start.wait(timeout=5.0)
        results[i] = bigtableio._get_shared_client('proj-concurrent')
      except Exception as exc:  # pylint: disable=broad-except
        errors.append(exc)

    with patch.object(bigtableio, 'Client',
                      side_effect=client_factory) as mock_ctor:
      threads = [
          threading.Thread(target=worker, args=(i, )) for i in range(n_threads)
      ]
      for t in threads:
        t.start()
      try:
        self.assertTrue(construction_started.wait(timeout=5.0))
        # Give the remaining threads time to contend on the cache lock.
        time.sleep(0.05)
      finally:
        release_construction.set()
        for t in threads:
          t.join(timeout=5.0)

    self.assertEqual(errors, [])
    self.assertTrue(all(not t.is_alive() for t in threads))
    self.assertEqual(mock_ctor.call_count, 1)
    self.assertTrue(all(client is expected_client for client in results))

  def test_get_shared_client_warms_table_data_client_under_lock(self):
    observations = []

    class FakeClient:
      def __init__(self, **kwargs):
        pass

      @property
      def table_data_client(self):
        observations.append({
            'lock_held': bigtableio._CLIENT_CACHE_LOCK.locked(),
            'published': self in bigtableio._CLIENT_CACHE.values(),
        })
        return object()

    mock_client = FakeClient()

    with patch.object(bigtableio, 'Client', return_value=mock_client):
      client = bigtableio._get_shared_client('proj-warm')
      # A cache hit reuses the already warmed client without warming again.
      self.assertIs(bigtableio._get_shared_client('proj-warm'), client)

    self.assertIs(client, mock_client)
    # The data client is created exactly once, while the cache lock is held
    # and before the client is published to the cache.
    self.assertEqual(observations, [{'lock_held': True, 'published': False}])

  def test_get_shared_client_does_not_cache_failed_initialization(self):
    attempts = []
    mock_client = MagicMock(name='client')

    def client_factory(**kwargs):
      attempts.append(1)
      if len(attempts) == 1:
        raise RuntimeError('transient init failure')
      return mock_client

    with patch.object(bigtableio, 'Client', side_effect=client_factory):
      with self.assertRaises(RuntimeError):
        bigtableio._get_shared_client('proj-fail')
      self.assertEqual(bigtableio._CLIENT_CACHE, {})
      client = bigtableio._get_shared_client('proj-fail')

    self.assertIs(client, mock_client)
    self.assertEqual(len(attempts), 2)

  def test_get_shared_client_closes_client_when_warming_fails(self):
    attempts = []
    failed_client = MagicMock(name='failed_client')
    type(failed_client).table_data_client = property(
        lambda self: (_ for _ in ()).throw(RuntimeError('warming failed')))
    # Closing the abandoned client is best-effort: a close failure must not
    # mask the initialization error.
    failed_client.close.side_effect = RuntimeError('close failed')
    mock_client = MagicMock(name='client')

    def client_factory(**kwargs):
      attempts.append(1)
      return failed_client if len(attempts) == 1 else mock_client

    with patch.object(bigtableio, 'Client', side_effect=client_factory):
      with self.assertLogs(bigtableio.__name__, level='WARNING') as logs:
        with self.assertRaisesRegex(RuntimeError, 'warming failed'):
          bigtableio._get_shared_client('proj-warm-fail')
      self.assertIn(
          'Failed to close Bigtable client after initialization error.',
          logs.output[0])
      failed_client.close.assert_called_once_with()
      self.assertEqual(bigtableio._CLIENT_CACHE, {})
      client = bigtableio._get_shared_client('proj-warm-fail')

    self.assertIs(client, mock_client)
    self.assertEqual(len(attempts), 2)

  def test_get_shared_client_keys_cache_by_emulator_host(self):
    clients = {
        '127.0.0.1:10001': MagicMock(name='emulator_10001'),
        '127.0.0.1:10002': MagicMock(name='emulator_10002'),
        None: MagicMock(name='production'),
    }

    def client_factory(**kwargs):
      return clients[os.environ.get('BIGTABLE_EMULATOR_HOST')]

    with patch.object(bigtableio, 'Client',
                      side_effect=client_factory) as mock_ctor, \
         patch.dict(os.environ, {}, clear=False):
      os.environ['BIGTABLE_EMULATOR_HOST'] = '127.0.0.1:10001'
      first = bigtableio._get_shared_client('test-project')
      self.assertIs(bigtableio._get_shared_client('test-project'), first)

      # A different emulator endpoint must not reuse the client bound to
      # the previous one.
      os.environ['BIGTABLE_EMULATOR_HOST'] = '127.0.0.1:10002'
      second = bigtableio._get_shared_client('test-project')
      self.assertIsNot(second, first)
      self.assertIs(second, clients['127.0.0.1:10002'])

      # Unsetting the emulator must not reuse an emulator client.
      del os.environ['BIGTABLE_EMULATOR_HOST']
      production = bigtableio._get_shared_client('test-project')
      self.assertIs(production, clients[None])
      self.assertIsNot(production, first)
      self.assertIsNot(production, second)

      # Switching back reuses the client created for that endpoint.
      os.environ['BIGTABLE_EMULATOR_HOST'] = '127.0.0.1:10001'
      self.assertIs(bigtableio._get_shared_client('test-project'), first)

    self.assertEqual(mock_ctor.call_count, 3)
    self.assertIs(first, clients['127.0.0.1:10001'])

  def test_get_shared_client_cache_hit_does_not_wait_for_lock(self):
    cached = MagicMock(name='cached_client')
    with patch.object(bigtableio, 'Client', return_value=cached):
      self.assertIs(bigtableio._get_shared_client('proj-hit'), cached)

    lookup_done = threading.Event()
    result = []

    def lookup():
      result.append(bigtableio._get_shared_client('proj-hit'))
      lookup_done.set()

    # Simulate another thread holding the lock while constructing a Client
    # for a different key.
    bigtableio._CLIENT_CACHE_LOCK.acquire()
    try:
      t = threading.Thread(target=lookup)
      t.start()
      finished_without_lock = lookup_done.wait(timeout=5.0)
    finally:
      bigtableio._CLIENT_CACHE_LOCK.release()
    t.join(timeout=5.0)

    self.assertTrue(finished_without_lock)
    self.assertFalse(t.is_alive())
    self.assertEqual(len(result), 1)
    self.assertIs(result[0], cached)


if __name__ == '__main__':
  unittest.main()
