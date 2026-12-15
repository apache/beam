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
  from google.cloud.bigtable import client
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
  from google.rpc.code_pb2 import ALREADY_EXISTS
  from google.rpc.code_pb2 import OK
  from google.rpc.status_pb2 import Status
except ImportError as e:
  client = None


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


class TestReadFromBigtable(unittest.TestCase):
  def _fake_config(self):
    config = MagicMock()
    config.identifier = bigtableio.ReadFromBigtable.URN
    return config

  def _expand_and_capture_kwargs(self, transform):
    captured = {}

    def fake_external_transform(
        identifier, expansion_service, rearrange_based_on_discovery, **kwargs):
      captured['identifier'] = identifier
      captured['expansion_service'] = expansion_service
      captured['rearrange_based_on_discovery'] = rearrange_based_on_discovery
      captured['kwargs'] = kwargs
      return beam.Create([])

    with patch.object(bigtableio,
                      'SchemaAwareExternalTransform',
                      side_effect=fake_external_transform):
      p = beam.Pipeline()
      _ = p | transform
    return captured

  def test_defaults_omit_optional_kwargs(self):
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config',
                      return_value=self._fake_config()):
      transform = bigtableio.ReadFromBigtable(
          'my-project', 'my-instance', 'my-table', 'localhost:12345')

    captured = self._expand_and_capture_kwargs(transform)
    self.assertEqual(captured['identifier'], bigtableio.ReadFromBigtable.URN)
    self.assertEqual(captured['expansion_service'], 'localhost:12345')
    self.assertTrue(captured['rearrange_based_on_discovery'])
    self.assertEqual(
        captured['kwargs'],
        {
            'table_id': 'my-table',
            'instance_id': 'my-instance',
            'project_id': 'my-project',
            'flatten': False,
        })

  def test_all_options_forwarded(self):
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config',
                      return_value=self._fake_config()):
      transform = bigtableio.ReadFromBigtable(
          project_id='my-project',
          instance_id='my-instance',
          table_id='my-table',
          expansion_service='localhost:12345',
          row_filter='cells_per_column_limit_filter: 1',
          app_profile_id='my-app-profile',
          key_ranges=(
              {
                  'start_key': 'a', 'end_key': 'm'
              },
              {
                  'start_key': 'n'
              },
              {
                  'start_key': None, 'end_key': '0'
              },
          ),
          max_buffer_element_count=100)

    captured = self._expand_and_capture_kwargs(transform)
    self.assertEqual(
        captured['kwargs'],
        {
            'table_id': 'my-table',
            'instance_id': 'my-instance',
            'project_id': 'my-project',
            'flatten': False,
            'row_filter': 'cells_per_column_limit_filter: 1',
            'app_profile_id': 'my-app-profile',
            'key_ranges': [
                {
                    'start_key': 'a', 'end_key': 'm'
                },
                {
                    'start_key': 'n'
                },
                {
                    'start_key': None, 'end_key': '0'
                },
            ],
            'max_buffer_element_count': 100,
        })

  @unittest.skipIf(client is None, 'Bigtable dependencies are not installed')
  def test_row_filter_object_converted_to_text_proto(self):
    row_filter = RowFilterChain([
        FamilyNameRegexFilter('cf1'),
        CellsColumnLimitFilter(2),
    ])
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config',
                      return_value=self._fake_config()):
      transform = bigtableio.ReadFromBigtable(
          project_id='my-project',
          instance_id='my-instance',
          table_id='my-table',
          expansion_service='localhost:12345',
          row_filter=row_filter)

    captured = self._expand_and_capture_kwargs(transform)
    filter_text = captured['kwargs']['row_filter']
    self.assertIsInstance(filter_text, str)
    self.assertIn('family_name_regex_filter: "cf1"', filter_text)
    self.assertIn('cells_per_column_limit_filter: 2', filter_text)

  def test_invalid_row_filter_rejected_before_discovery(self):
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config') as mock_discover:
      for bad_value in ['', '   ']:
        with self.assertRaises(ValueError):
          bigtableio.ReadFromBigtable(
              'p', 'i', 't', expansion_service='addr', row_filter=bad_value)
      for bad_type in [123, ['filter'], {'cells_per_column_limit_filter': 1}]:
        with self.assertRaises(TypeError):
          bigtableio.ReadFromBigtable(
              'p', 'i', 't', expansion_service='addr', row_filter=bad_type)
      mock_discover.assert_not_called()

  def test_invalid_app_profile_id_rejected_before_discovery(self):
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config') as mock_discover:
      for bad_value in ['', '   ']:
        with self.assertRaises(ValueError):
          bigtableio.ReadFromBigtable(
              'p', 'i', 't', expansion_service='addr', app_profile_id=bad_value)
      with self.assertRaises(TypeError):
        bigtableio.ReadFromBigtable(
            'p', 'i', 't', expansion_service='addr', app_profile_id=123)
      mock_discover.assert_not_called()

  def test_invalid_key_ranges_rejected_before_discovery(self):
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config') as mock_discover:
      for bad_value in [
          [],
          [{'start': 'a'}],
          [{'start_key': 'a', 'extra': 1}],
          [{'start_key': 'z', 'end_key': 'a'}],
          [{'start_key': 'a', 'end_key': 'a'}],
          [{'start_key': 'a', 'end_key': 'd'}, {'start_key': 'c',
                                                'end_key': 'f'}],
          [{'start_key': 'c', 'end_key': 'f'}, {'start_key': 'a',
                                                'end_key': 'd'}],
          [{'start_key': 'a'}, {'start_key': 'b', 'end_key': 'c'}],
          [{'start_key': 'a', 'end_key': 'b'}, {'start_key': 'a',
                                                'end_key': 'b'}],
      ]:
        with self.assertRaises(ValueError):
          bigtableio.ReadFromBigtable(
              'p', 'i', 't', expansion_service='addr', key_ranges=bad_value)
      for bad_type in ['abc',
                       b'abc',
                       bytearray(b'abc'),
                       bytearray(b''),
                       123, [None], ['a'], [{'start_key': 123}],
                       [{'end_key': b'z'}]]:
        with self.assertRaises(TypeError):
          bigtableio.ReadFromBigtable(
              'p', 'i', 't', expansion_service='addr', key_ranges=bad_type)
      mock_discover.assert_not_called()

  def test_invalid_max_buffer_element_count_rejected_before_discovery(self):
    with patch.object(bigtableio.SchemaAwareExternalTransform,
                      'discover_config') as mock_discover:
      for bad_value in [0, -1, -100, 2**31]:
        with self.assertRaises(ValueError):
          bigtableio.ReadFromBigtable(
              'p',
              'i',
              't',
              expansion_service='addr',
              max_buffer_element_count=bad_value)
      for bad_type in [True, False, '10', 1.5]:
        with self.assertRaises(TypeError):
          bigtableio.ReadFromBigtable(
              'p',
              'i',
              't',
              expansion_service='addr',
              max_buffer_element_count=bad_type)
      mock_discover.assert_not_called()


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
    client = MagicMock()
    instance = Instance(self._INSTANCE_ID, client)
    self.table = Table(self._TABLE_ID, instance)

  def test_write(self):
    direct_rows = [self.generate_row(i) for i in range(5)]
    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # lineage metrics which Prism doesn't seem to handle correctly. Defaulting
    # to FnApiRunner instead.
    runner = 'FnApiRunner'
    with patch.object(MutationsBatcher, 'mutate'), \
      patch.object(MutationsBatcher, 'close'), TestPipeline(runner) as p:
      _ = p | beam.Create(direct_rows) | bigtableio.WriteToBigTable(
          self._PROJECT_ID, self._INSTANCE_ID, self._TABLE_ID)
    self.assertSetEqual(
        Lineage.query(p.result.metrics(), Lineage.SINK),
        set([
            f"bigtable:{self._PROJECT_ID}.{self._INSTANCE_ID}.{self._TABLE_ID}"
        ]))

  def test_write_metrics(self):
    MetricsEnvironment.process_wide_container().reset()
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.start_bundle()
    number_of_rows = 2
    error = Status()
    error.message = 'Entity already exists.'
    error.code = ALREADY_EXISTS
    success = Status()
    success.message = 'Success'
    success.code = OK
    rows_response = [error, success] * number_of_rows
    with patch.object(Table, 'mutate_rows', return_value=rows_response):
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
    write_fn.table = self.table
    write_fn.start_bundle()

    direct_rows = [self.generate_row(i) for i in range(5)]
    with patch.object(Table,
                      'mutate_rows',
                      side_effect=Exception('batch RPC failed')):
      for direct_row in direct_rows:
        write_fn.process(direct_row)
      with self.assertRaises(Exception):
        write_fn.finish_bundle()

  def test_write_batch_error_surfaces_from_buffered_rows(self):
    write_fn = bigtableio._BigTableWriteFn(
        self._PROJECT_ID,
        self._INSTANCE_ID,
        self._TABLE_ID,
        flush_count=1000,
        max_row_bytes=5242880)
    write_fn.table = self.table
    write_fn.start_bundle()

    mock_mutate = MagicMock(side_effect=Exception('batch RPC failed'))
    with patch.object(Table, 'mutate_rows', mock_mutate):
      write_fn.process(self.generate_row(0))
      with self.assertRaises(Exception):
        write_fn.finish_bundle()
      self.assertGreater(
          mock_mutate.call_count, 0, 'buffered row was never flushed')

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

  def test_custom_flush_config(self):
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
