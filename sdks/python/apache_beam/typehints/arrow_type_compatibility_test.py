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
from typing import Any
from typing import NamedTuple
from typing import Optional

import numpy as np
import pyarrow as pa
import pytest
from parameterized import parameterized
from parameterized import parameterized_class

from apache_beam import Row
from apache_beam.typehints import row_type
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


@pytest.mark.uses_pyarrow
class ArrowBatchConverterNestedRowWriteTest(unittest.TestCase):
  def _address_type(self):
    return row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('zip', Optional[str]),
    ])

  def _map_to_pylist(self, column):
    # Beam map entry fields are named '', which breaks MapScalar.as_py().
    plain_map = pa.map_(column.type.key_type, column.type.item_type)
    return column.cast(plain_map).to_pylist()

  def test_produce_batch_with_nested_rows(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[address_type]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=Row(city='NYC', zip='10001')),
        Row(id=2, address=None),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(batch.column('id').to_pylist(), [1, 2])
    self.assertEqual(
        batch.column('address').to_pylist(),
        [{
            'city': 'NYC', 'zip': '10001'
        }, None])

  def test_produce_batch_with_rows_in_lists(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[list[Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(
            id=1,
            addresses=[
                Row(city='NYC', zip='10001'), None, Row(city='SF', zip='94105')
            ]),
        Row(id=2, addresses=None),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('addresses').to_pylist(),
        [[{
            'city': 'NYC', 'zip': '10001'
        }, None, {
            'city': 'SF', 'zip': '94105'
        }],
         None])

  def test_produce_batch_with_rows_in_maps(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(
            id=1,
            addresses={
                'home': Row(city='NYC', zip='10001'),
                'work': None,
            }),
        Row(id=2, addresses=None),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        self._map_to_pylist(batch.column('addresses')),
        [[('home', {
            'city': 'NYC', 'zip': '10001'
        }), ('work', None)], None])

  def test_produce_batch_with_rows_in_map_pairs(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(
            id=1,
            addresses=[
                ('home', Row(city='NYC', zip='10001')),
                ('work', None),
            ]),
        Row(id=2, addresses=None),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        self._map_to_pylist(batch.column('addresses')),
        [[('home', {
            'city': 'NYC', 'zip': '10001'
        }), ('work', None)], None])

  def test_produce_batch_with_deeply_nested_rows(self):
    geo_type = row_type.RowTypeConstraint.from_fields([
        ('lat', Optional[float]),
        ('lng', Optional[float]),
    ])
    address_type = row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('geo', Optional[geo_type]),
    ])
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[address_type]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=Row(city='NYC', geo=Row(lat=40.7, lng=-74.0))),
        Row(id=2, address=Row(city='SF', geo=None)),
        Row(id=3, address=None),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(),
        [{
            'city': 'NYC', 'geo': {
                'lat': 40.7, 'lng': -74.0
            }
        }, {
            'city': 'SF', 'geo': None
        },
         None])

  def test_produce_batch_with_dataclass_namedtuple_and_dict_rows(self):
    class Address(NamedTuple):
      city: Optional[str]
      zip: Optional[str]

    @dataclasses.dataclass
    class AddressDataclass:
      city: Optional[str]
      zip: Optional[str]

    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=Address(city='NYC', zip='10001')),
        Row(id=2, address=AddressDataclass(city='SF', zip='94105')),
        Row(id=3, address={
            'city': 'LA', 'zip': '90001'
        }),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(),
        [{
            'city': 'NYC', 'zip': '10001'
        }, {
            'city': 'SF', 'zip': '94105'
        }, {
            'city': 'LA', 'zip': '90001'
        }])

  def test_array_batch_converter_with_nested_rows(self):
    converter = BatchConverter.from_typehints(
        element_type=self._address_type(), batch_type=pa.Array)
    elements = [
        Row(city='NYC', zip='10001'),
        None,
        {
            'city': 'SF', 'zip': '94105'
        },
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.to_pylist(),
        [{
            'city': 'NYC', 'zip': '10001'
        }, None, {
            'city': 'SF', 'zip': '94105'
        }])

  def test_converters_survive_pickle(self):
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    cases = [
        (
            pa.Table,
            element_type, [Row(id=1, address=Row(city='NYC', zip='10001'))]),
        (pa.Array, self._address_type(), [Row(city='NYC', zip='10001'), None]),
    ]
    for batch_type, elem_type, elements in cases:
      converter = BatchConverter.from_typehints(
          element_type=elem_type, batch_type=batch_type)
      restored = pickle.loads(pickle.dumps(converter))
      self.assertEqual(
          restored.produce_batch(elements), converter.produce_batch(elements))

  def test_produce_batch_with_map_duplicate_keys(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(
            id=1,
            addresses=[
                ('home', Row(city='NYC', zip='10001')),
                ('home', Row(city='SF', zip='94105')),
            ]),
        Row(id=2, addresses=None),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        self._map_to_pylist(batch.column('addresses')),
        [[('home', {
            'city': 'NYC', 'zip': '10001'
        }), ('home', {
            'city': 'SF', 'zip': '94105'
        })],
         None])

  def test_produce_batch_with_struct_map_keys(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('visits', Optional[dict[address_type, Optional[int]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(
            id=1,
            visits=[
                (Row(city='NYC', zip='10001'), 3),
                (Row(city='SF', zip='94105'), None),
            ]),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        self._map_to_pylist(batch.column('visits')),
        [[({
            'city': 'NYC', 'zip': '10001'
        }, 3), ({
            'city': 'SF', 'zip': '94105'
        }, None)]])

  def test_produce_batch_with_list_map_keys(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('visits', Optional[dict[list[str], Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, visits=[(['NYC', '10001'], Row(city='NYC', zip='10001'))]),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        self._map_to_pylist(batch.column('visits')),
        [[(['NYC', '10001'], {
            'city': 'NYC', 'zip': '10001'
        })]])

  def test_produce_batch_with_dataclass_as_dict_field(self):
    @dataclasses.dataclass
    class AddressWithAsDictField:
      city: Optional[str]
      zip: Optional[str]
      as_dict: bool = True

    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=AddressWithAsDictField(city='NYC', zip='10001')),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(), [{
            'city': 'NYC', 'zip': '10001'
        }])

  def test_produce_batch_with_dataclass_as_dict_method(self):
    @dataclasses.dataclass
    class AddressWithAsDictMethod:
      city: Optional[str]
      zip: Optional[str]

      def as_dict(self):
        return {'city': 'WRONG', 'zip': 'WRONG'}

    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=AddressWithAsDictMethod(city='NYC', zip='10001')),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(), [{
            'city': 'NYC', 'zip': '10001'
        }])

  def test_produce_batch_with_shadowed_asdict_attribute(self):
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=Row(city='NYC', zip='10001', _asdict=123)),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(), [{
            'city': 'NYC', 'zip': '10001'
        }])

  def test_produce_batch_missing_nested_field_raises(self):
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, address=Row(city='NYC'))]

    with self.assertRaisesRegex(AttributeError, "has no attribute 'zip'"):
      converter.produce_batch(elements)

  def test_produce_batch_with_namedtuple_class_value_raises(self):
    class Address(NamedTuple):
      city: Optional[str]
      zip: Optional[str]

    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, address=Address)]

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch(elements)

  def test_produce_batch_with_dataclass_class_value_raises(self):
    @dataclasses.dataclass
    class AddressDataclass:
      city: Optional[str] = 'NYC'
      zip: Optional[str] = '10001'

    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, address=AddressDataclass)]

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch(elements)

  def test_produce_batch_with_plain_tuple_nested_rows(self):
    geo_type = row_type.RowTypeConstraint.from_fields([
        ('lat', Optional[float]),
        ('lng', Optional[float]),
    ])
    address_type = row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('geo', Optional[geo_type]),
    ])
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[address_type]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address=('NYC', Row(lat=40.7, lng=-74.0))),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(), [{
            'city': 'NYC', 'geo': {
                'lat': 40.7, 'lng': -74.0
            }
        }])

  def test_produce_batch_with_wrong_length_tuple_raises(self):
    geo_type = row_type.RowTypeConstraint.from_fields([
        ('lat', Optional[float]),
        ('lng', Optional[float]),
    ])
    address_type = row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('geo', Optional[geo_type]),
    ])
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[address_type]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    invalid_addresses = [
        ('NYC', ),
        ('NYC', Row(lat=40.7, lng=-74.0), 'extra'),
    ]

    for address in invalid_addresses:
      with self.subTest(address=address):
        with self.assertRaises(pa.ArrowInvalid):
          converter.produce_batch([Row(id=1, address=address)])

  def test_produce_batch_with_dict_struct_nested_rows(self):
    geo_type = row_type.RowTypeConstraint.from_fields([
        ('lat', Optional[float]),
        ('lng', Optional[float]),
    ])
    address_type = row_type.RowTypeConstraint.from_fields([
        ('city', Optional[str]),
        ('geo', Optional[geo_type]),
    ])
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[address_type]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, address={
            'city': 'NYC', 'geo': Row(lat=40.7, lng=-74.0)
        }),
        Row(id=2, address={'city': 'SF'}),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('address').to_pylist(),
        [{
            'city': 'NYC', 'geo': {
                'lat': 40.7, 'lng': -74.0
            }
        }, {
            'city': 'SF', 'geo': None
        }])

  def test_produce_batch_with_custom_as_dict_object_raises(self):
    class AddressWithAsDict:
      def __init__(self):
        self.city = 'NYC'
        self.zip = '10001'

      def as_dict(self):
        return {'city': self.city, 'zip': self.zip}

    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('address', Optional[self._address_type()]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, address=AddressWithAsDict())]

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch(elements)

  def test_produce_batch_with_map_class_value_raises(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, addresses=dict)]

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch(elements)

  def test_produce_batch_with_row_items_attribute_raises(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, addresses=Row(items=123))]

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch(elements)

  def test_produce_batch_with_non_iterable_list_value_raises(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[list[Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [Row(id=1, addresses=123)]

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch(elements)

  def test_produce_batch_with_invalid_list_values_raise(self):
    class Address(NamedTuple):
      city: str
      zip: str

    @dataclasses.dataclass
    class AddressDataclass:
      city: str
      zip: str

    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[list[Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    invalid_values = [
        '',
        b'',
        bytearray(b''),
        memoryview(b''),
        {},
        Row(),
        Row(city='NYC', zip='10001'),
        Address(city='NYC', zip='10001'),
        AddressDataclass(city='NYC', zip='10001'),
        {
            Address(city='NYC', zip='10001'): 'home'
        },
        frozenset(),
        frozenset({Address(city='NYC', zip='10001')}),
    ]
    for value in invalid_values:
      with self.subTest(value=value):
        with self.assertRaises(pa.ArrowTypeError):
          converter.produce_batch([Row(id=1, addresses=value)])

  def test_produce_batch_with_non_1d_numpy_array_list_values_raise(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[list[Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    invalid_values = [
        np.array(1),
        np.array(Row(city='NYC', zip='10001'), dtype=object),
        np.array([[1, 2]]),
    ]
    for value in invalid_values:
      with self.subTest(value=value):
        with self.assertRaises(pa.ArrowInvalid):
          converter.produce_batch([Row(id=1, addresses=value)])

  def test_produce_batch_with_set_and_1d_numpy_array_in_list(self):
    class Address(NamedTuple):
      city: str
      zip: str

    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[list[Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    elements = [
        Row(id=1, addresses={Address(city='NYC', zip='10001')}),
        Row(id=2, addresses=set()),
        Row(
            id=3,
            addresses=np.array([Row(city='SF', zip='94105')], dtype=object)),
    ]

    batch = converter.produce_batch(elements)

    self.assertEqual(
        batch.column('addresses').to_pylist(),
        [
            [{
                'city': 'NYC', 'zip': '10001'
            }],
            [],
            [{
                'city': 'SF', 'zip': '94105'
            }],
        ])

  def test_produce_batch_with_malformed_map_pairs_raise(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)

    class PairRow(NamedTuple):
      key: str
      value: str

    class EmptyRow(NamedTuple):
      pass

    class TuplePairRow(NamedTuple):
      first: tuple
      second: tuple

    malformed_values = [
        [('home', )],
        [('home', Row(city='NYC', zip='10001'), 'extra')],
        [None],
        [123],
        ['ab'],
        '',
        b'',
        bytearray(b''),
        memoryview(b''),
        'home',
        b'home',
        PairRow('home', '101'),
        EmptyRow(),
        TuplePairRow(('home', 1), ('work', 2)),
        [PairRow('home', '101')],
    ]
    for value in malformed_values:
      with self.subTest(value=value):
        with self.assertRaises(pa.ArrowTypeError):
          converter.produce_batch([Row(id=1, addresses=value)])

  def test_produce_batch_with_non_mapping_items_object_raises(self):
    class WithItems:
      def items(self):
        return [('home', Row(city='NYC', zip='10001'))]

    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[dict[str, Optional[address_type]]]),
    ])
    converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)

    with self.assertRaises(pa.ArrowTypeError):
      converter.produce_batch([Row(id=1, addresses=WithItems())])

  def test_produce_batch_with_empty_and_generator_inputs(self):
    address_type = self._address_type()
    element_type = row_type.RowTypeConstraint.from_fields([
        ('id', Optional[int]),
        ('addresses', Optional[list[Optional[address_type]]]),
    ])
    table_converter = BatchConverter.from_typehints(
        element_type=element_type, batch_type=pa.Table)
    self.assertEqual([], table_converter.produce_batch([]).to_pylist())
    self.assertEqual([{
        'id': 1, 'addresses': []
    }],
                     table_converter.produce_batch(
                         iter([Row(id=1, addresses=[])])).to_pylist())

    array_converter = BatchConverter.from_typehints(
        element_type=address_type, batch_type=pa.Array)
    self.assertEqual([], array_converter.produce_batch([]).to_pylist())
    self.assertEqual([{
        'city': 'NYC', 'zip': '10001'
    }],
                     array_converter.produce_batch(
                         iter([Row(city='NYC', zip='10001')])).to_pylist())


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
