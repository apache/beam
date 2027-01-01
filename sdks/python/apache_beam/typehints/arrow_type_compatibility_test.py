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

"""Tests for arrow_type_compatibility."""

import datetime
import decimal
import logging
import unittest
from typing import Any
from typing import Optional

import pyarrow as pa
import pytest
from parameterized import parameterized
from parameterized import parameterized_class

from apache_beam.portability.api import schema_pb2
from apache_beam.typehints import row_type
from apache_beam.typehints import typehints
from apache_beam.typehints.arrow_type_compatibility import arrow_schema_from_beam_schema
from apache_beam.typehints.arrow_type_compatibility import beam_schema_from_arrow_schema
from apache_beam.typehints.arrow_type_compatibility import normalize_arrow_table
from apache_beam.typehints.batch import BatchConverter
from apache_beam.typehints.batch_test import temp_seed
from apache_beam.typehints.schemas import MicrosInstant
from apache_beam.typehints.schemas import MillisInstant
from apache_beam.typehints.schemas import ParameterizedTimestamp
from apache_beam.typehints.schemas import typing_from_runner_api
from apache_beam.typehints.schemas_test import get_test_beam_schemas_protos
from apache_beam.utils.timestamp import DateTime
from apache_beam.utils.timestamp import Timestamp

_DAY_ROW = row_type.RowTypeConstraint.from_fields([
    ('n', int),
    ('day', Optional[datetime.date]),
])


@pytest.mark.uses_pyarrow
class ArrowTypeCompatibilityTest(unittest.TestCase):
  @parameterized.expand([(beam_schema, )
                         for beam_schema in get_test_beam_schemas_protos()])
  def test_beam_schema_survives_roundtrip(self, beam_schema):
    roundtripped = beam_schema_from_arrow_schema(
        arrow_schema_from_beam_schema(beam_schema))

    self.assertEqual(beam_schema, roundtripped)

  def test_timestamp_and_date_types(self):
    arrow_schema = pa.schema([
        ('utc', pa.timestamp('us', tz='UTC')),
        ('ny_ns', pa.timestamp('ns', tz='America/New_York')),
        ('naive_s', pa.timestamp('s')),
        ('day32', pa.date32()),
        ('day64', pa.date64()),
    ])
    element_type = typing_from_runner_api(
        schema_pb2.FieldType(
            row_type=schema_pb2.RowType(
                schema=beam_schema_from_arrow_schema(arrow_schema))))
    self.assertEqual([t for _, t in element_type._fields],
                     [
                         Optional[Timestamp],
                         Optional[Timestamp],
                         Optional[DateTime],
                         Optional[datetime.date],
                         Optional[datetime.date],
                     ])
    self.assertEqual(
        arrow_schema_from_beam_schema(
            beam_schema_from_arrow_schema(arrow_schema)).types,
        [
            pa.timestamp('us', tz='UTC'),
            pa.timestamp('us', tz='UTC'),
            pa.timestamp('us'),
            pa.date32(),
            pa.date32(),
        ])

  @parameterized.expand([
      (pa.list_(pa.timestamp('us', tz='UTC')), ),
      (pa.map_(pa.string(), pa.timestamp('ms')), ),
      (pa.struct([('t', pa.timestamp('ns'))]), ),
      (pa.list_(pa.struct([('t', pa.timestamp('us'))])), ),
  ])
  def test_nested_timestamp_raises(self, arrow_type):
    with self.assertRaisesRegex(NotImplementedError, 'only top-level'):
      beam_schema_from_arrow_schema(pa.schema([('x', arrow_type)]))

  def test_nested_timestamp_in_beam_schema_raises(self):
    with self.assertRaisesRegex(NotImplementedError, 'only top-level'):
      BatchConverter.from_typehints(
          element_type=row_type.RowTypeConstraint.from_fields([
              ('ts', list[Timestamp])
          ]),
          batch_type=pa.Table)

  def test_normalize_arrow_table(self):
    table = pa.table({
        'ny_ns': pa.array([1_000, None],
                          pa.timestamp('ns', tz='America/New_York')),
        'naive_s': pa.array([1, None], pa.timestamp('s')),
        'n': pa.array([1, 2], pa.int64()),
    })
    normalized = normalize_arrow_table(table)
    self.assertEqual(
        normalized.schema.types, [
            pa.timestamp('us', tz='UTC'),
            pa.timestamp('us'),
            pa.int64(),
        ])
    self.assertEqual(normalized.to_pydict(), table.to_pydict())

  def test_normalize_arrow_table_rejects_sub_microsecond_values(self):
    table = pa.table({'t': pa.array([1_001], pa.timestamp('ns'))})
    with self.assertRaises(pa.ArrowInvalid):
      normalize_arrow_table(table)

  @parameterized.expand([
      (MicrosInstant, ),
      (MillisInstant, ),
      (ParameterizedTimestamp, ),
  ])
  def test_timestamp_logical_types(self, logical_type):
    beam_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='ts',
                type=schema_pb2.FieldType(
                    logical_type=schema_pb2.LogicalType(
                        urn=logical_type.urn())))
        ])
    self.assertEqual(
        arrow_schema_from_beam_schema(beam_schema).types,
        [pa.timestamp('us', tz='UTC')])

  def test_unsupported_logical_type_raises(self):
    with self.assertRaisesRegex(NotImplementedError, 'logical_type:decimal'):
      BatchConverter.from_typehints(
          element_type=decimal.Decimal, batch_type=pa.Array)

  @parameterized.expand([
      (Timestamp, lambda nanos: Timestamp(0, subseconds=nanos, precision=9)),
      (DateTime, lambda nanos: DateTime(0, nanos, precision=9)),
  ])
  def test_produce_batch_nanosecond_precision(self, element_type, from_nanos):
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)
    batch = converter.produce_batch([from_nanos(123_456_000)])
    self.assertEqual(batch.cast(pa.int64()).to_pylist(), [123_456])
    with self.assertRaises(ValueError):
      converter.produce_batch([from_nanos(123_456_001)])

  @parameterized.expand([
      (Timestamp, DateTime(0, 0)),
      (Timestamp, datetime.datetime(2024, 1, 2, tzinfo=datetime.timezone.utc)),
      (DateTime, Timestamp(0)),
      (DateTime, datetime.datetime(2024, 1, 2)),
      (datetime.date, datetime.datetime(2024, 1, 2, 3)),
      (datetime.date, 0),
      (list[datetime.date], [None, datetime.datetime(2024, 1, 2, 3)]),
      (dict[str, datetime.date], {
          'k': datetime.datetime(2024, 1, 2, 3)
      }),
      (dict[datetime.date, str], {
          datetime.datetime(2024, 1, 2, 3): 'v'
      }),
      (_DAY_ROW, _DAY_ROW.user_type(n=1, day=datetime.datetime(2024, 1, 2, 3))),
      (_DAY_ROW, {
          'n': 1, 'day': datetime.datetime(2024, 1, 2, 3)
      }),
      (list[_DAY_ROW], [{
          'n': 1, 'day': 0
      }]),
  ])
  def test_produce_batch_rejects_other_time_types(self, element_type, value):
    array_converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)
    with self.assertRaisesRegex(TypeError, 'Expected a '):
      array_converter.produce_batch([value])
    row_type_ = row_type.RowTypeConstraint.from_fields([('t', element_type)])
    table_converter = BatchConverter.from_typehints(
        element_type=row_type_, batch_type=pa.Table)
    with self.assertRaisesRegex(TypeError, 'Expected a '):
      table_converter.produce_batch([row_type_.user_type(t=value)])

  @parameterized.expand([
      (list[Optional[datetime.date]], [None, datetime.date(2024, 1, 2)]),
      (_DAY_ROW, {
          'n': 1, 'day': datetime.date(2024, 1, 2)
      }),
      (_DAY_ROW, {
          'n': 1, 'day': None
      }),
  ])
  def test_nested_dates(self, element_type, value):
    converter = BatchConverter.from_typehints(
        element_type=Optional[element_type], batch_type=pa.Array)
    batch = converter.produce_batch([value, None])
    self.assertEqual(list(converter.explode_batch(batch)), [value, None])

  def test_map_of_dates(self):
    converter = BatchConverter.from_typehints(
        element_type=dict[str, Optional[datetime.date]], batch_type=pa.Array)
    day = datetime.date(2024, 1, 2)
    batch = converter.produce_batch([{'k': day, 'none': None}])
    self.assertEqual(batch.items.to_pylist(), [day, None])

  @parameterized.expand([
      (int, range(9000), pa.int64()),
      (
          Timestamp, [None] + [Timestamp(micros=i) for i in range(8999)],
          pa.timestamp('us', tz='UTC')),
      (
          DateTime, [None] + [DateTime(0, i) for i in range(8999)],
          pa.timestamp('us')),
  ])
  def test_explode_batch_in_chunks(self, element_type, values, arrow_type):
    values = list(values)
    array_converter = BatchConverter.from_typehints(
        element_type=Optional[element_type], batch_type=pa.Array)
    array = array_converter.produce_batch(values)
    self.assertEqual(array.type, arrow_type)
    self.assertEqual(list(array_converter.explode_batch(array)), values)
    table_converter = BatchConverter.from_typehints(
        element_type=row_type.RowTypeConstraint.from_fields([
            ('a', Optional[element_type])
        ]),
        batch_type=pa.Table)
    table = pa.concat_tables(
        [pa.table({'a': array[:5000]}), pa.table({'a': array[5000:]})])
    self.assertEqual([row.a for row in table_converter.explode_batch(table)],
                     values)


@parameterized_class([
    {
        'batch_typehint': pa.Table,
        'element_typehint': row_type.RowTypeConstraint.from_fields([
            ('foo', Optional[int]),
            ('bar', Optional[float]),
            ('baz', Optional[str]),
        ]),
        'batch': pa.Table.from_pydict({
            'foo': pa.array(range(100), type=pa.int64()),
            'bar': pa.array([i / 100 for i in range(100)], type=pa.float64()),
            'baz': pa.array([str(i) for i in range(100)], type=pa.string()),
        }),
    },
    {
        'batch_typehint': pa.Table,
        'element_typehint': row_type.RowTypeConstraint.from_fields([
            ('foo', Optional[int]),
            (
                'nested',
                Optional[row_type.RowTypeConstraint.from_fields([
                    ("bar", Optional[float]),  # noqa: F821
                    ("baz", Optional[str]),  # noqa: F821
                ])]),
        ]),
        'batch': pa.Table.from_pydict({
            'foo': pa.array(range(100), type=pa.int64()),
            'nested': pa.array([
                None if i % 11 else {
                    'bar': i / 100, 'baz': str(i)
                } for i in range(100)
            ]),
        }),
    },
    {
        'batch_typehint': pa.Table,
        'element_typehint': row_type.RowTypeConstraint.from_fields([
            ('ts', Optional[Timestamp]),
            ('day', Optional[datetime.date]),
        ]),
        'batch': pa.Table.from_pydict({
            'ts': pa.array([
                None if i % 9 == 0 else (i - 50) * 1_000_001
                for i in range(100)
            ],
                           type=pa.timestamp('us', tz='UTC')),
            'day': pa.array([
                None if i % 7 == 0 else datetime.date(1970, 1, 1) +
                datetime.timedelta(days=i - 50) for i in range(100)
            ],
                            type=pa.date32()),
        }),
    },
    {
        'batch_typehint': pa.Table,
        'element_typehint': row_type.RowTypeConstraint.from_fields([
            ('dt', Optional[DateTime]),
        ]),
        'batch': pa.Table.from_pydict({
            'dt': pa.array([
                None if i % 9 == 0 else (i - 50) * 1_000_001
                for i in range(100)
            ],
                           type=pa.timestamp('us')),
        }),
    },
    {
        'batch_typehint': pa.Array,
        'element_typehint': int,
        'batch': pa.array(range(100), type=pa.int64()),
    },
    {
        'batch_typehint': pa.Array,
        'element_typehint': Optional[Timestamp],
        'batch': pa.array(
            [None if i % 9 == 0 else (i - 50) * 1_000_001 for i in range(100)],
            type=pa.timestamp('us', tz='UTC')),
    },
    {
        'batch_typehint': pa.Array,
        'element_typehint': Optional[DateTime],
        'batch': pa.array(
            [None if i % 9 == 0 else (i - 50) * 1_000_001 for i in range(100)],
            type=pa.timestamp('us')),
    },
    {
        'batch_typehint': pa.Array,
        'element_typehint': Optional[datetime.date],
        'batch': pa.array([
            None if i % 7 == 0 else datetime.date(1970, 1, 1) +
            datetime.timedelta(days=i - 50) for i in range(100)
        ],
                          type=pa.date32()),
    },
    {
        'batch_typehint': pa.Array,
        'element_typehint': row_type.RowTypeConstraint.from_fields([
            ("bar", Optional[float]),  # noqa: F821
            ("baz", Optional[str]),  # noqa: F821
        ]),
        'batch': pa.array([{
            'bar': i / 100, 'baz': str(i)
        } if i % 7 else None for i in range(100)]),
    }
])
@pytest.mark.uses_pyarrow
class ArrowBatchConverterTest(unittest.TestCase):
  def create_batch_converter(self):
    return BatchConverter.from_typehints(
        element_type=self.element_typehint, batch_type=self.batch_typehint)

  def setUp(self):
    self.converter = self.create_batch_converter()
    self.normalized_batch_typehint = typehints.normalize(self.batch_typehint)
    self.normalized_element_typehint = typehints.normalize(
        self.element_typehint)

  def equality_check(self, left, right):
    if isinstance(left, pa.Array):
      self.assertTrue(left.equals(right))
    else:
      self.assertEqual(left, right)

  def test_typehint_validates(self):
    typehints.validate_composite_type_param(self.batch_typehint, '')
    typehints.validate_composite_type_param(self.element_typehint, '')

  def test_type_check(self):
    typehints.check_constraint(self.normalized_batch_typehint, self.batch)

  def test_type_check_element(self):
    for element in self.converter.explode_batch(self.batch):
      typehints.check_constraint(self.normalized_element_typehint, element)

  def test_explode_rebatch(self):
    exploded = list(self.converter.explode_batch(self.batch))
    rebatched = self.converter.produce_batch(exploded)

    typehints.check_constraint(self.normalized_batch_typehint, rebatched)
    self.equality_check(self.batch, rebatched)

  def test_estimate_byte_size_implemented(self):
    # Just verify that we can call byte size
    self.assertGreater(self.converter.estimate_byte_size(self.batch), 0)

  @parameterized.expand([
      (2, ),
      (3, ),
      (10, ),
  ])
  def test_estimate_byte_size_partitions(self, N):
    elements = list(self.converter.explode_batch(self.batch))

    # Split elements into N contiguous partitions, create a batch out of each
    batches = [
        self.converter.produce_batch(
            elements[len(elements) * i // N:len(elements) * (i + 1) // N])
        for i in range(N)
    ]

    # Some estimate_byte_size implementations use random samples,
    # set a seed temporarily to make this test deterministic
    with temp_seed(12345):
      partitioned_size_estimate = sum(
          self.converter.estimate_byte_size(batch) for batch in batches)
      size_estimate = self.converter.estimate_byte_size(self.batch)

    # Assert that size estimate for partitions is within 10% of size estimate
    # for the whole partition.
    self.assertLessEqual(
        abs(partitioned_size_estimate / size_estimate - 1), 0.1)

  @parameterized.expand([
      (2, ),
      (3, ),
      (10, ),
  ])
  def test_combine_batches(self, N):
    elements = list(self.converter.explode_batch(self.batch))

    # Split elements into N contiguous partitions, create a batch out of each
    batches = [
        self.converter.produce_batch(
            elements[len(elements) * i // N:len(elements) * (i + 1) // N])
        for i in range(N)
    ]

    # Combine the batches, output should be equivalent to the original batch
    combined = self.converter.combine_batches(batches)

    self.equality_check(self.batch, combined)

  def test_equals(self):
    self.assertTrue(self.converter == self.create_batch_converter())
    self.assertTrue(self.create_batch_converter() == self.converter)

  def test_hash(self):
    self.assertEqual(hash(self.create_batch_converter()), hash(self.converter))


class ArrowBatchConverterErrorsTest(unittest.TestCase):
  @parameterized.expand([
      (
          pa.RecordBatch,
          row_type.RowTypeConstraint.from_fields([
              ("bar", Optional[float]),  # noqa: F821
              ("baz", Optional[str]),  # noqa: F821
          ]),
          r'batch type must be pa\.Table or pa\.Array',
      ),
      (
          pa.Table,
          Any,
          r'Element type .* must be compatible with Beam Schemas',
      ),
  ])
  def test_construction_errors(
      self, batch_typehint, element_typehint, error_regex):
    with self.assertRaisesRegex(TypeError, error_regex):
      BatchConverter.from_typehints(
          element_type=element_typehint, batch_type=batch_typehint)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
