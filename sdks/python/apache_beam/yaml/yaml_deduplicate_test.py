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

import dataclasses
import logging
import unittest
from collections.abc import Mapping
from typing import Any
from typing import NamedTuple
from unittest import mock

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.portability.api import schema_pb2
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import window
from apache_beam.typehints import schemas
from apache_beam.typehints.row_type import RowTypeConstraint
from apache_beam.typehints.schemas import ParameterizedTimestamp
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.typehints.schemas import named_tuple_from_schema
from apache_beam.typehints.schemas import schema_field
from apache_beam.utils.timestamp import Timestamp
from apache_beam.yaml import json_utils
from apache_beam.yaml import yaml_provider
from apache_beam.yaml.yaml_provider import YamlProviders
from apache_beam.yaml.yaml_provider import _rows_to_dicts
from apache_beam.yaml.yaml_transform import YamlTransform

try:
  import jsonschema
except ImportError:
  jsonschema = None

DATA = [
    beam.Row(tenant='a', event_id=1, value=10),
    beam.Row(tenant='a', event_id=1, value=10),
    beam.Row(tenant='a', event_id=2, value=20),
    beam.Row(tenant='b', event_id=1, value=30),
    beam.Row(tenant='b', event_id=1, value=30),
]

DATA_TYPE = RowTypeConstraint.from_fields([('tenant', str), ('event_id', int),
                                           ('value', int)])

MapKeyRow = NamedTuple('MapKeyRow', [('key', Mapping[str, int])])
AnyKeyRow = NamedTuple('AnyKeyRow', [('key', Any)])
FixedTupleKeyRow = NamedTuple('FixedTupleKeyRow', [('key', tuple[int, Any])])
VarTupleKeyRow = NamedTuple('VarTupleKeyRow', [('key', tuple[Any, ...])])


@dataclasses.dataclass
class DataclassRow:
  a: int


@dataclasses.dataclass(frozen=True)
class FrozenDataclassRow:
  a: int


def _options():
  return beam.options.pipeline_options.PipelineOptions(
      pickle_library='cloudpickle')


class YamlDeduplicateTest(unittest.TestCase):
  def test_single_key(self):
    with beam.Pipeline(options=_options()) as p:
      elements = p | beam.Create(DATA)
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: event_id
            duration: 10m
          ''')
      assert_that(result | beam.Map(lambda x: x.event_id), equal_to([1, 2]))

  def test_multiple_keys(self):
    with beam.Pipeline(options=_options()) as p:
      elements = p | beam.Create(DATA)
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: [tenant, event_id]
            duration: 10m
          ''')
      assert_that(
          result | beam.Map(lambda x: beam.Row(**x._asdict())),
          equal_to([
              beam.Row(tenant='a', event_id=1, value=10),
              beam.Row(tenant='a', event_id=2, value=20),
              beam.Row(tenant='b', event_id=1, value=30),
          ]))

  def test_repeated_keys(self):
    with beam.Pipeline(options=_options()) as p:
      elements = p | beam.Create(DATA)
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: [tenant, event_id, tenant]
            duration: 10m
          ''')
      assert_that(
          result | beam.Map(lambda x: (x.tenant, x.event_id)),
          equal_to([('a', 1), ('a', 2), ('b', 1)]))

  def test_event_time(self):
    with beam.Pipeline(options=_options()) as p:
      elements = p | beam.Create(DATA)
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: [tenant, event_id]
            duration: 30s
            time_domain: event_time
          ''')
      assert_that(
          result | beam.Map(lambda x: beam.Row(**x._asdict())),
          equal_to([
              beam.Row(tenant='a', event_id=1, value=10),
              beam.Row(tenant='a', event_id=2, value=20),
              beam.Row(tenant='b', event_id=1, value=30),
          ]))

  def test_nullable_key(self):
    with beam.Pipeline(options=_options()) as p:
      elements = p | beam.Create([
          beam.Row(tenant='a', event_id=1),
          beam.Row(tenant=None, event_id=1),
          beam.Row(tenant=None, event_id=1),
      ])
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: [tenant, event_id]
            duration: 10m
          ''')
      assert_that(
          result | beam.Map(lambda x: beam.Row(**x._asdict())),
          equal_to([
              beam.Row(tenant='a', event_id=1),
              beam.Row(tenant=None, event_id=1),
          ]))

  def test_preserves_schema_and_timestamps(self):
    with beam.Pipeline(options=_options()) as p:
      elements = (
          p
          | beam.Create(list(zip(DATA, [0, 0, 2, 3, 3])))
          | beam.MapTuple(window.TimestampedValue).with_output_types(DATA_TYPE))
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: [tenant, event_id]
            duration: 10m
            time_domain: event_time
          ''')
      self.assertEqual(
          named_fields_from_element_type(result.element_type),
          named_fields_from_element_type(elements.element_type))
      assert_that(
          result | beam.Map(
              lambda x, ts=beam.DoFn.TimestampParam:
              (x.tenant, x.event_id, ts)),
          equal_to([('a', 1, 0), ('a', 2, 2), ('b', 1, 3)]))

  def test_different_windows(self):
    with beam.Pipeline(options=_options()) as p:
      elements = (
          p
          | beam.Create(list(zip(DATA, [0, 5, 20, 30, 45])))
          | beam.MapTuple(window.TimestampedValue).with_output_types(DATA_TYPE)
          | beam.WindowInto(window.FixedWindows(15)))
      result = elements | YamlTransform(
          '''
          type: Deduplicate
          config:
            keys: [tenant, event_id]
            duration: 10m
            time_domain: event_time
          ''')
      # The second b/1 record is in a different window from the first.
      assert_that(
          result | beam.Map(lambda x: (x.tenant, x.event_id)),
          equal_to([('a', 1), ('a', 2), ('b', 1), ('b', 1)]))

  def _kept_timestamps_after_watermark_advances(self, pipeline, time_domain):
    return (
        pipeline
        | TestStream(
            coder=coders.StrUtf8Coder()).advance_watermark_to(0).add_elements([
                window.TimestampedValue('a', 0)
            ]).advance_watermark_to(1800).add_elements([
                window.TimestampedValue('a', 1800)
            ]).advance_watermark_to(7200).add_elements([
                window.TimestampedValue('a', 7200)
            ]).advance_watermark_to_infinity()
        | beam.Map(lambda x: beam.Row(key=x)).with_output_types(
            RowTypeConstraint.from_fields([('key', str)]))
        | YamlTransform(
            f'''
            type: Deduplicate
            config:
              keys: key
              duration: 1h
              time_domain: {time_domain}
            ''')
        | beam.Map(lambda x, ts=beam.DoFn.TimestampParam: ts))

  def test_event_time_expires_with_watermark(self):
    with beam.Pipeline(options=_options()) as p:
      assert_that(
          self._kept_timestamps_after_watermark_advances(p, 'event_time'),
          equal_to([0, 7200]))

  def test_processing_time_ignores_watermark(self):
    with beam.Pipeline(options=_options()) as p:
      assert_that(
          self._kept_timestamps_after_watermark_advances(p, 'processing_time'),
          equal_to([0]))

  def _assert_kept(self, elements, element_type, key, expected):
    with beam.Pipeline(options=_options()) as p:
      result = (
          p
          | beam.Create(elements).with_output_types(element_type)
          | YamlTransform(
              f'''
              type: Deduplicate
              config:
                keys: {key}
                duration: 10m
              '''))
      assert_that(result, equal_to(expected))

  def _named_tuple_for(self, field):
    schema = schema_pb2.Schema(
        id=f'yaml_deduplicate_test_{self._testMethodName}', fields=[field])
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, schema.id, None)
    return named_tuple_from_schema(schema)

  def test_nanosecond_timestamp_key(self):
    row_type = self._named_tuple_for(
        schema_field('key', ParameterizedTimestamp(9)))
    first, second = (row_type(Timestamp(1, n, precision=9)) for n in (1, 2))
    self._assert_kept([first, first, second], row_type, 'key', [first, second])

  def test_key_named_self(self):
    row_type = self._named_tuple_for(schema_field('self', str))
    first, second = row_type('a'), row_type('b')
    self._assert_kept([first, first, second], row_type, 'self', [first, second])

  def test_map_key(self):
    rows = [MapKeyRow(k) for k in (dict(a=1, b=2), dict(b=2, a=1), dict(a=1))]
    self._assert_kept(rows, MapKeyRow, 'key', rows[1:])

  def test_untyped_key(self):
    rows = [AnyKeyRow(k) for k in ('a', 'a', dict(a=1, b=2), dict(b=2, a=1))]
    self._assert_kept(rows, AnyKeyRow, 'key', rows[1:3])

  def test_list_and_tuple_in_untyped_key(self):
    rows = [AnyKeyRow(k) for k in ([1, 2], (1, 2), (1, 2))]
    self._assert_kept(rows, AnyKeyRow, 'key', rows[:2])

  def test_row_and_mapping_in_untyped_key(self):
    rows = [AnyKeyRow(k) for k in (beam.Row(a=1), {'a': 1})]
    self._assert_kept(rows, AnyKeyRow, 'key', rows[:1])

  def test_key_type_is_registered_once(self):
    with mock.patch.object(yaml_provider,
                           '_KeyByEncodedFields',
                           wraps=yaml_provider._KeyByEncodedFields) as key_by:
      _ = (
          beam.Pipeline(options=_options())
          | beam.Create([AnyKeyRow('a')]).with_output_types(AnyKeyRow)
          | YamlProviders.Deduplicate(keys='key', duration='10m'))
    key_schema, = key_by.call_args.args
    self.assertIs(
        named_tuple_from_schema(key_schema),
        named_tuple_from_schema(key_schema))

  def test_unusual_rows_in_untyped_key(self):
    dataclass_keys = [beam.Row(a=1), DataclassRow(1), FrozenDataclassRow(1)]
    asdict_keys = [beam.Row(_asdict=1), beam.Row(_asdict=1)]
    for keys, expected in ((dataclass_keys, {'a': 1}),
                           (asdict_keys, {'_asdict': 1})):
      with self.subTest(expected=expected):
        rows = [AnyKeyRow(k) for k in keys]
        with beam.Pipeline(options=_options()) as p:
          result = (
              p
              | beam.Create(rows).with_output_types(AnyKeyRow)
              | YamlTransform(
                  '''
                  type: Deduplicate
                  config:
                    keys: key
                    duration: 10m
                  '''))
          assert_that(
              result | beam.Map(lambda x: _rows_to_dicts(x.key)),
              equal_to([expected]))

  def test_rows_in_tuple_key(self):
    for row_type in (FixedTupleKeyRow, VarTupleKeyRow):
      with self.subTest(row_type=row_type):
        rows = [row_type((1, beam.Row(a=a))) for a in (1, 1, 2)]
        self._assert_kept(rows, row_type, 'key', rows[1:])

  def test_rows_in_untyped_key(self):
    # The first input has rows of a known type, which the others don't.
    with beam.Pipeline(options=_options()) as p:
      result = p | YamlTransform(
          '''
          type: composite
          transforms:
            - type: Create
              name: Rows
              config:
                elements:
                  - key: {a: 1}
                  - key: {a: 1}
            - type: Create
              name: Mixed
              config:
                elements:
                  - key: {a: 1}
                  - key: {a: 1, b: null}
                  - key: 2
            - type: Create
              name: Nested
              config:
                elements:
                  - key: [{a: 1}, 2]
                  - key: [{a: 1}, 2]
            - type: Flatten
              input: [Rows, Mixed, Nested]
            - type: Deduplicate
              input: Flatten
              config:
                keys: key
                duration: 10m
          output: Deduplicate
          ''')
      assert_that(
          result | beam.Map(lambda x: _rows_to_dicts(x.key)),
          equal_to([{
              'a': 1
          }, {
              'a': 1, 'b': None
          }, 2, [{
              'a': 1
          }, 2]]))

  def test_rows_in_partly_untyped_key(self):
    # These keys have a known type that is untyped further down.
    for key, other in (([{'a': 1}, 2], [{'a': 1}, 3]),
                       ({'x': {'a': 1}}, {'x': 2})):
      with self.subTest(key=key):
        with beam.Pipeline(options=_options()) as p:
          result = p | YamlTransform(
              f'''
              type: chain
              transforms:
                - type: Create
                  config:
                    elements:
                      - key: {key}
                      - key: {key}
                      - key: {other}
                - type: Deduplicate
                  config:
                    keys: key
                    duration: 10m
              ''')
          assert_that(
              result | beam.Map(lambda x: _rows_to_dicts(x.key)),
              equal_to([key, other]))

  def test_counters(self):
    p = beam.Pipeline(options=_options())
    _ = p | beam.Create(DATA) | YamlTransform(
        '''
        type: Deduplicate
        config:
          keys: [tenant, event_id]
          duration: 10m
        ''')
    result = p.run()
    result.wait_until_finish()

    def counter(name):
      counters = result.metrics().query(
          MetricsFilter().with_name(name))['counters']
      return sum(c.result for c in counters)

    self.assertEqual(counter('deduplicate_kept'), 3)
    self.assertEqual(counter('deduplicate_dropped'), 2)

  def test_unknown_key(self):
    with self.assertRaisesRegex(ValueError, 'Unknown key fields'):
      with beam.Pipeline(options=_options()) as p:
        elements = p | beam.Create(DATA)
        _ = elements | YamlTransform(
            '''
            type: Deduplicate
            config:
              keys: [tenant, missing]
              duration: 10m
            ''')

  def test_unknown_time_domain(self):
    with self.assertRaisesRegex(ValueError, 'Unknown time_domain'):
      with beam.Pipeline(options=_options()) as p:
        elements = p | beam.Create(DATA)
        _ = elements | YamlTransform(
            '''
            type: Deduplicate
            config:
              keys: [tenant]
              duration: 10m
              time_domain: wall_clock
            ''')

  def test_non_schema_input(self):
    with self.assertRaisesRegex(ValueError, 'Could not determine schema'):
      with beam.Pipeline(options=_options()) as p:
        _ = p | beam.Create([1, 2]) | YamlTransform(
            '''
            type: Deduplicate
            config:
              keys: [tenant]
              duration: 10m
            ''')

  def test_invalid_keys(self):
    for keys in (None, 1, [], {'tenant': 1}, [['tenant']], ['tenant', 1]):
      with self.subTest(keys=keys):
        with self.assertRaisesRegex(ValueError, 'Deduplicate .*key'):
          YamlProviders.Deduplicate(keys=keys, duration='10m')

  def test_invalid_duration(self):
    for duration in ('10x',
                     's',
                     '1.2.3s',
                     'abc10s',
                     '10\n20s',
                     0,
                     '-5s',
                     '1e18s',
                     '1e305s',
                     '1e309s',
                     float('nan'),
                     '1e-7s',
                     '0.0004ms'):
      with self.subTest(duration=duration):
        with self.assertRaisesRegex(ValueError, 'Deduplicate duration'):
          YamlProviders.Deduplicate(keys='tenant', duration=duration)

  def test_numeric_duration(self):
    for duration in (60, 60.0, '60', '1m'):
      with self.subTest(duration=duration):
        self.assertEqual(
            YamlProviders.Deduplicate(keys='tenant',
                                      duration=duration)._durations,
            {'processing_time_duration': 60})

  def test_null_time_domain(self):
    self.assertEqual(
        YamlProviders.Deduplicate(
            keys='tenant', duration='1m', time_domain=None)._durations,
        {'processing_time_duration': 60})

  @unittest.skipIf(jsonschema is None, "Yaml dependencies not installed")
  def test_config_schema(self):
    schema = json_utils.beam_schema_to_json_schema(
        YamlProviders.create_builtin_provider().config_schema('Deduplicate'))
    for config in ({'keys': 'event_id',
                    'duration': '10m'}, {'keys': ['tenant', 'event_id'],
                                         'duration': 60},
                   {'keys': 'event_id',
                    'duration': 1.5,
                    'time_domain': 'event_time'}):
      with self.subTest(config=config):
        jsonschema.validate(config, schema)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
