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

import dataclasses
import logging
import pickle
import unittest
from collections.abc import Generator
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Sequence
from typing import Any
from typing import NamedTuple
from typing import Optional
from unittest import mock

import pyarrow as pa
import pytest
from parameterized import parameterized
from parameterized import parameterized_class

from apache_beam.coders import typecoders
from apache_beam.internal import pickler
from apache_beam.typehints import row_type
from apache_beam.typehints import schemas
from apache_beam.typehints import typehints
from apache_beam.typehints.arrow_type_compatibility import arrow_schema_from_beam_schema
from apache_beam.typehints.arrow_type_compatibility import beam_schema_from_arrow_schema
from apache_beam.typehints.batch import BatchConverter
from apache_beam.typehints.batch_test import temp_seed
from apache_beam.typehints.schemas_test import get_test_beam_schemas_protos


@pytest.mark.uses_pyarrow
class ArrowTypeCompatibilityTest(unittest.TestCase):
  @parameterized.expand([(beam_schema, )
                         for beam_schema in get_test_beam_schemas_protos()])
  def test_beam_schema_survives_roundtrip(self, beam_schema):
    roundtripped = beam_schema_from_arrow_schema(
        arrow_schema_from_beam_schema(beam_schema))

    self.assertEqual(beam_schema, roundtripped)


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
            ('foo', Optional[int]),
            (
                'nested_list',
                Optional[Sequence[Optional[
                    row_type.RowTypeConstraint.from_fields([
                        ("bar", Optional[float]),  # noqa: F821
                        ("baz", Optional[str]),  # noqa: F821
                    ])]]]),
        ]),
        'batch': pa.Table.from_pydict({
            'foo': pa.array(range(100), type=pa.int64()),
            'nested_list': pa.array([[{
                'bar': i / 100, 'baz': str(i)
            }, None] if i % 13 else None for i in range(100)]),
        }),
    },
    {
        'batch_typehint': pa.Array,
        'element_typehint': int,
        'batch': pa.array(range(100), type=pa.int64()),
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

  def test_get_length(self):
    self.assertEqual(self.converter.get_length(self.batch), len(self.batch))
    self.assertEqual(self.converter.get_length(self.batch.slice(0, 0)), 0)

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


class Address(NamedTuple):
  city: Optional[str]
  zip: Optional[int]


@dataclasses.dataclass
class DataclassAddress:
  city: Optional[str]
  zip: Optional[int]


class DataclassPerson(NamedTuple):
  address: Optional[DataclassAddress]
  history: Optional[Sequence[Optional[DataclassAddress]]]


class Person(NamedTuple):
  address: Optional[Address]
  history: Optional[Sequence[Optional[Address]]]


@pytest.mark.uses_pyarrow
class ArrowBatchConverterNestedRowsTest(unittest.TestCase):
  BATCH = pa.Table.from_pydict({
      'address': [{
          'city': 'SF', 'zip': 1
      }, None],
      'history': [[{
          'city': 'NY', 'zip': 2
      }, None], None],
  })

  def test_explode_batch_builds_nested_rows(self):
    address_type = row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('zip', Optional[int]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=row_type.RowTypeConstraint.from_fields([
            ('address', Optional[address_type]),
            ('history', Optional[Sequence[Optional[address_type]]]),
        ]),
        batch_type=pa.Table)

    first, second = converter.explode_batch(self.BATCH)

    address = address_type.user_type
    self.assertIsInstance(first.address, address)
    self.assertEqual(first.address, address(city='SF', zip=1))
    self.assertEqual(first.history, [address(city='NY', zip=2), None])
    self.assertIsNone(second.address)
    self.assertIsNone(second.history)

  def test_explode_batch_builds_nested_user_types(self):
    converter = BatchConverter.from_typehints(
        element_type=Person, batch_type=pa.Table)

    first, second = converter.explode_batch(self.BATCH)

    self.assertEqual(
        first,
        Person(
            address=Address(city='SF', zip=1),
            history=[Address(city='NY', zip=2), None]))
    self.assertIsInstance(first.address, Address)
    self.assertEqual(second, Person(address=None, history=None))

  def test_explode_array_batch_builds_rows(self):
    converter = BatchConverter.from_typehints(
        element_type=Address, batch_type=pa.Array)

    exploded = list(
        converter.explode_batch(self.BATCH.column('address').combine_chunks()))

    self.assertEqual(exploded, [Address(city='SF', zip=1), None])
    self.assertIsInstance(exploded[0], Address)

  @parameterized.expand([
      (
          'optional',
          Optional[Address],
          'address', [Address(city='SF', zip=1), None]),
      (
          'sequence',
          Optional[Sequence[Optional[Address]]],
          'history', [[Address(city='NY', zip=2), None], None]),
  ])
  def test_explode_array_batch_builds_nested_rows(
      self, _, element_type, column, expected):
    # from_typehints normalizes these hints to Beam type constraints.
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)

    exploded = list(
        converter.explode_batch(self.BATCH.column(column).combine_chunks()))

    self.assertEqual(exploded, expected)

  def test_rebatch_dataclasses_inside_a_table(self):
    converter = BatchConverter.from_typehints(
        element_type=DataclassPerson, batch_type=pa.Table)
    rows = list(converter.explode_batch(self.BATCH))
    self.assertIsInstance(rows[0].address, DataclassAddress)
    self.assertIsInstance(rows[0].history[0], DataclassAddress)
    self.assertEqual(
        converter.produce_batch(rows).to_pylist(), self.BATCH.to_pylist())

  @parameterized.expand([
      ('direct', DataclassAddress, 'address'),
      ('nested', DataclassPerson, None),
      (
          'optional_list',
          Optional[Sequence[Optional[DataclassAddress]]],
          'history'),
  ])
  def test_rebatch_dataclasses_in_an_array(self, _, element_type, column):
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)
    batch = (
        self.BATCH.column(column).combine_chunks() if column else pa.array(
            self.BATCH.to_pylist()))
    rows = list(converter.explode_batch(batch))
    self.assertEqual(
        converter.produce_batch(rows).to_pylist(), batch.to_pylist())

  def test_produce_array_accepts_tuple_and_dict_inputs(self):
    converter = BatchConverter.from_typehints(
        element_type=DataclassAddress, batch_type=pa.Array)
    batch = converter.produce_batch([('SF', 1), {'city': 'NY'}, None])
    self.assertEqual(
        batch.to_pylist(), [
            {
                'city': 'SF', 'zip': 1
            },
            {
                'city': 'NY', 'zip': None
            },
            None,
        ])

  def test_rebatch_dataclasses_without_registered_types(self):
    converter = BatchConverter.from_typehints(
        element_type=DataclassPerson, batch_type=pa.Table)
    rows = list(converter.explode_batch(self.BATCH))
    for serializer in (pickle, pickler):
      payload = serializer.dumps(converter)
      with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
        restored = serializer.loads(payload)
        self.assertEqual(
            restored.produce_batch(rows).to_pylist(), self.BATCH.to_pylist())

  def test_pickle_table_converter(self):
    converter = BatchConverter.from_typehints(
        element_type=Person, batch_type=pa.Table)
    for serializer in (pickle, pickler):
      restored = serializer.loads(serializer.dumps(converter))
      person, _ = restored.explode_batch(self.BATCH)
      self.assertIsInstance(person, restored.element_type.user_type)
      self.assertEqual(person.address.city, 'SF')
      self.assertEqual(person.history[0].zip, 2)

  @parameterized.expand([
      ('row', Address, 'address'),
      ('dataclass', DataclassAddress, 'address'),
      ('optional', Optional[Address], 'address'),
      ('sequence', Sequence[Optional[Address]], 'history'),
  ])
  def test_pickle_array_converter(self, _, element_type, column):
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)
    batch = self.BATCH.column(column).combine_chunks()
    for serializer in (pickle, pickler):
      restored = serializer.loads(serializer.dumps(converter))
      rows = list(restored.explode_batch(batch))
      self.assertEqual(rows, list(converter.explode_batch(batch)))
      self.assertEqual(
          restored.produce_batch(rows).to_pylist(), batch.to_pylist())

  def test_pickle_generated_dataclass_array(self):
    # NamedTuple cannot represent a field that starts with an underscore.
    row = schemas.named_tuple_from_schema(
        schemas.named_fields_to_schema([('_id', int)]))
    for element_type, values in [(row, [row(7)]), (list[row], [[row(7)]])]:
      converter = BatchConverter.from_typehints(
          element_type=element_type, batch_type=pa.Array)
      batch = converter.produce_batch(values)
      for serializer in (pickler, pickle):
        payload = serializer.dumps(converter)
        with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
          restored = serializer.loads(payload)
          rows = list(restored.explode_batch(batch))
          typehints.check_constraint(restored.element_type, rows[0])
          first = rows[0] if element_type is row else rows[0][0]
          self.assertEqual(first._id, 7)
          self.assertEqual(restored.produce_batch(rows), batch)

  def test_pickle_array_with_generated_child(self):
    Child = schemas.named_tuple_from_schema(
        schemas.named_fields_to_schema([('_id', int)]))

    class Envelope(NamedTuple):
      items: list[Child]

    converter = BatchConverter.from_typehints(
        element_type=Envelope, batch_type=pa.Array)
    batch = converter.produce_batch([Envelope([Child(7)])])
    payload = pickler.dumps(converter)
    # A new worker has neither the driver's schema nor its coder registration.
    with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True), \
        mock.patch.object(typecoders, 'registry', typecoders.CoderRegistry()):
      restored = pickler.loads(payload)
      rows = list(restored.explode_batch(batch))
      self.assertIsInstance(rows[0], restored.element_type)
      self.assertEqual(rows[0].items[0]._id, 7)
      self.assertEqual(restored.produce_batch(rows), batch)

  def test_pickle_wrapped_row_constraint(self):
    row = row_type.RowTypeConstraint.from_fields([('city', str), ('zip', int)])
    for hint, values in [
        (Optional[row], [row('LA', 7), None]),
        (Sequence[Optional[row]], [[row('LA', 7), None]]),
    ]:
      converter = BatchConverter.from_typehints(
          element_type=hint, batch_type=pa.Array)
      batch = converter.produce_batch(values)
      for serializer in (pickle, pickler):
        payload = serializer.dumps(converter)
        with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
          restored = serializer.loads(payload)
          self.assertEqual(restored, converter)
          self.assertEqual(hash(restored), hash(converter))
          for value in restored.explode_batch(batch):
            typehints.check_constraint(restored.element_type, value)

  @parameterized.expand([('table', pa.Table), ('array', pa.Array)])
  def test_pickle_row_with_iterator(self, _, batch_type):
    class Event(NamedTuple):
      tags: Iterator[str]

    # Use the generated class so the array converter restores the row
    # from its schema instead of pickling the original constraint.
    hint = Event if batch_type is pa.Table else schemas.named_tuple_from_schema(
        schemas.named_fields_to_schema([('tags', Iterator[str])]))
    converter = BatchConverter.from_typehints(
        element_type=hint, batch_type=batch_type)
    for serializer in (pickle, pickler):
      payload = serializer.dumps(converter)
      with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
        restored = serializer.loads(payload)
        self.assertEqual(
            restored.element_type.get_type_for('tags'), Sequence[str])
        batch = restored.produce_batch([Event(iter(['a', 'b']))])
        self.assertEqual(batch.to_pylist(), [{'tags': ['a', 'b']}])

  @parameterized.expand([
      ('scalar', str, 'a'),
      ('row', DataclassAddress, Address('NY', 2)),
  ])
  def test_sequence_rejects_mapping(self, _, item_type, key):
    class Event(NamedTuple):
      items: Sequence[item_type]

    converter = BatchConverter.from_typehints(
        element_type=Event, batch_type=pa.Table)
    payload = pickle.dumps(converter)
    with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
      restored = pickle.loads(payload)
      with self.assertRaises((pa.ArrowInvalid, pa.ArrowTypeError)):
        restored.produce_batch([Event({key: 1})])

  def test_map_with_dataclass_values(self):
    converter = BatchConverter.from_typehints(
        element_type=dict[str, Optional[DataclassAddress]], batch_type=pa.Array)
    address = DataclassAddress('NY', 2)
    pairs = [('home', address), ('home', None)]
    batch = converter.produce_batch([{'home': address}, pairs, {}, None])
    values = list(converter.explode_batch(batch))
    home = ('home', {'city': 'NY', 'zip': 2})
    self.assertEqual(values, [[home], [home, ('home', None)], [], None])
    self.assertEqual(converter.produce_batch(values), batch)

  def test_map_with_dataclass_keys(self):
    converter = BatchConverter.from_typehints(
        element_type=dict[DataclassAddress, str], batch_type=pa.Array)
    batch = converter.produce_batch([[(DataclassAddress('NY', 2), 'home')]])
    self.assertEqual(
        list(converter.explode_batch(batch)),
        [[({'city': 'NY', 'zip': 2}, 'home')]])

  def test_map_with_iterator_values_on_worker(self):
    class Event(NamedTuple):
      tags: dict[str, Iterator[str]]

    converter = BatchConverter.from_typehints(
        element_type=Event, batch_type=pa.Table)
    payload = pickle.dumps(converter)
    with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
      restored = pickle.loads(payload)
      batch = restored.produce_batch([Event({'x': iter(['a', 'b'])})])
      self.assertEqual(batch.to_pylist(), [{'tags': [('x', ['a', 'b'])]}])

  def test_pickle_row_constraint_with_generated_child(self):
    Child = schemas.named_tuple_from_schema(
        schemas.named_fields_to_schema([('_id', int)]))

    class Envelope(NamedTuple):
      items: list[Child]

    converter = BatchConverter.from_typehints(
        element_type=row_type.RowTypeConstraint.from_user_type(Envelope),
        batch_type=pa.Array)
    batch = converter.produce_batch([Envelope([Child(7)])])
    payload = pickle.dumps(converter)
    with mock.patch.dict(schemas.SCHEMA_REGISTRY.by_id, clear=True):
      restored = pickle.loads(payload)
      row, = restored.explode_batch(batch)
      self.assertEqual(row.items[0]._id, 7)
      self.assertEqual(restored.produce_batch([row]), batch)

  def test_pickle_generated_array_row_type(self):
    address = row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('zip', Optional[int]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=address, batch_type=pa.Array)
    batch = self.BATCH.column('address').combine_chunks()
    for serializer in (pickler, pickle):
      restored = serializer.loads(serializer.dumps(converter))
      first, second = restored.explode_batch(batch)
      self.assertIsInstance(first, restored.element_type.user_type)
      self.assertEqual(first.city, 'SF')
      self.assertIsNone(second)

  @parameterized.expand([
      ('iterator', Iterator[DataclassAddress], DataclassAddress),
      ('generator', Generator[Address, None, None], Address),
      ('iterable', Iterable[Address], Address),
  ])
  def test_iterator_of_rows(self, _, element_type, row_class):
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)
    row = row_class(city='NY', zip=2)
    batch = converter.produce_batch([(value for value in [row]), None])
    self.assertEqual(list(converter.explode_batch(batch)), [[row], None])

  @parameterized.expand([('set', set[Address]), ('frozen', frozenset[Address])])
  def test_rows_in_array_backed_collections(self, _, element_type):
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Array)
    batch = self.BATCH.column('history').combine_chunks()
    first, second = converter.explode_batch(batch)
    self.assertIsInstance(first[0], Address)
    self.assertEqual(first, [Address(city='NY', zip=2), None])
    self.assertIsNone(second)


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
