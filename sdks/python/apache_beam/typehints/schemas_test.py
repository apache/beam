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

"""Tests for schemas."""

# pytype: skip-file

# ruff: noqa: UP006
import dataclasses
import datetime
import itertools
import os
import pickle
import sys
import unittest
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Any
from typing import NamedTuple
from typing import Optional
from typing import Union

import numpy as np
import pytest
from google.protobuf import descriptor_pb2
from google.protobuf import message as proto_message
from hypothesis import given
from hypothesis import settings
from parameterized import parameterized
from parameterized import parameterized_class

from apache_beam.coders import proto2_coder_test_messages_pb2 as test_message
from apache_beam.internal.cloudpickle import cloudpickle
from apache_beam.portability import common_urns
from apache_beam.portability.api import beam_runner_api_pb2
from apache_beam.portability.api import schema_pb2
from apache_beam.typehints import row_type
from apache_beam.typehints import schemas
from apache_beam.typehints import typehints
from apache_beam.typehints.native_type_compatibility import match_is_named_tuple
from apache_beam.typehints.schemas import SchemaTypeRegistry
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.typehints.schemas import named_tuple_from_schema
from apache_beam.typehints.schemas import named_tuple_to_schema
from apache_beam.typehints.schemas import typing_from_runner_api
from apache_beam.typehints.schemas import typing_to_runner_api
from apache_beam.typehints.testing.strategies import named_fields
from apache_beam.utils.timestamp import DateTime
from apache_beam.utils.timestamp import Timestamp

# Simplify to collections.abc implementation once Python 3.11 is deprecated.
try:
  from collections.abc import Buffer
except ImportError:
  from typing_extensions import Buffer

all_nonoptional_primitives = [
    np.int8,
    np.int16,
    np.int32,
    np.int64,
    np.float32,
    np.float64,
    bool,
    bytes,
    str,
]

all_optional_primitives = [Optional[typ] for typ in all_nonoptional_primitives]

all_primitives = all_nonoptional_primitives + all_optional_primitives

basic_array_types = [Sequence[typ] for typ in all_primitives]

basic_map_types = [
    Mapping[key_type, value_type] for key_type, value_type in itertools.product(
        all_primitives, all_primitives)
]

basic_tuple_types = [
    tuple[str, np.int64],
    tuple[np.int64, ...],
]


class AllPrimitives(NamedTuple):
  field_int8: np.int8
  field_int16: np.int16
  field_int32: np.int32
  field_int64: np.int64
  field_float32: np.float32
  field_float64: np.float64
  field_bool: bool
  field_bytes: bytes
  field_str: str
  field_optional_int8: Optional[np.int8]
  field_optional_int16: Optional[np.int16]
  field_optional_int32: Optional[np.int32]
  field_optional_int64: Optional[np.int64]
  field_optional_float32: Optional[np.float32]
  field_optional_float64: Optional[np.float64]
  field_optional_bool: Optional[bool]
  field_optional_bytes: Optional[bytes]
  field_optional_str: Optional[str]


class ComplexSchema(NamedTuple):
  id: np.int64
  name: str
  optional_map: Optional[Mapping[str, Optional[np.float64]]]
  optional_array: Optional[Sequence[np.float32]]
  array_optional: Sequence[Optional[bool]]
  timestamp: Timestamp
  date: datetime.date
  fixed_tuple: tuple[str, np.int64]
  var_tuple: tuple[np.int64, ...]


def _bool_flag_option(name: str) -> schema_pb2.Option:
  return schema_pb2.Option(
      name=name,
      type=schema_pb2.FieldType(atomic_type=schema_pb2.BOOLEAN),
      value=schema_pb2.FieldValue(
          atomic_value=schema_pb2.AtomicTypeValue(boolean=True)))


def get_test_beam_fieldtype_protos():
  all_nonoptional_primitives = [
      schema_pb2.FieldType(atomic_type=typ)
      for typ in schema_pb2.AtomicType.values()
      if typ is not schema_pb2.UNSPECIFIED
  ]

  all_optional_primitives = [
      schema_pb2.FieldType(nullable=True, atomic_type=typ)
      for typ in schema_pb2.AtomicType.values()
      if typ is not schema_pb2.UNSPECIFIED
  ]

  all_primitives = all_nonoptional_primitives + all_optional_primitives

  basic_array_types = [
      schema_pb2.FieldType(array_type=schema_pb2.ArrayType(element_type=typ))
      for typ in all_primitives
  ]

  basic_map_types = [
      schema_pb2.FieldType(
          map_type=schema_pb2.MapType(key_type=key_type, value_type=value_type))
      for key_type, value_type in itertools.product(
          all_primitives, all_primitives)
  ]

  selected_schemas = [
      schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=schema_pb2.Schema(
                  id='32497414-85e8-46b7-9c90-9a9cc62fe390',
                  fields=[
                      schema_pb2.Field(name='field%d' % i, type=typ)
                      for i, typ in enumerate(all_primitives)
                  ]))),
      schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=schema_pb2.Schema(
                  id='dead1637-3204-4bcb-acf8-99675f338600',
                  fields=[
                      schema_pb2.Field(
                          name='id',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.INT64)),
                      schema_pb2.Field(
                          name='name',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.STRING)),
                      schema_pb2.Field(
                          name='optional_map',
                          type=schema_pb2.FieldType(
                              nullable=True,
                              map_type=schema_pb2.MapType(
                                  key_type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.STRING),
                                  value_type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.DOUBLE)))),
                      schema_pb2.Field(
                          name='optional_array',
                          type=schema_pb2.FieldType(
                              nullable=True,
                              array_type=schema_pb2.ArrayType(
                                  element_type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.FLOAT)))),
                      schema_pb2.Field(
                          name='array_optional',
                          type=schema_pb2.FieldType(
                              array_type=schema_pb2.ArrayType(
                                  element_type=schema_pb2.FieldType(
                                      nullable=True,
                                      atomic_type=schema_pb2.BYTES)))),
                  ]))),
      schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=schema_pb2.Schema(
                  id='a-schema-with-options',
                  fields=[
                      schema_pb2.Field(name='field%d' % i, type=typ)
                      for i, typ in enumerate(all_primitives)
                  ],
                  options=[
                      _bool_flag_option('a_flag'),
                      schema_pb2.Option(
                          name='a_byte',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.BYTE),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  byte=127))),
                      schema_pb2.Option(
                          name='a_int16',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.INT16),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  int16=255))),
                      schema_pb2.Option(
                          name='a_int32',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.INT32),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  int32=255))),
                      schema_pb2.Option(
                          name='a_int64',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.INT64),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  int64=255))),
                      schema_pb2.Option(
                          name='a_float',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.FLOAT),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  float=3.14))),
                      schema_pb2.Option(
                          name='a_double',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.DOUBLE),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  double=2.718))),
                      schema_pb2.Option(
                          name='a_str',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.STRING),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  string='str'))),
                      schema_pb2.Option(
                          name='a_bool',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.BOOLEAN),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  boolean=True))),
                      schema_pb2.Option(
                          name='a_bytes',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.BYTES),
                          value=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  bytes=b'bytes!'))),
                      schema_pb2.Option(
                          name='a_string_array',
                          type=schema_pb2.FieldType(
                              array_type=schema_pb2.ArrayType(
                                  element_type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.STRING))),
                          value=schema_pb2.FieldValue(
                              array_value=schema_pb2.ArrayTypeValue(
                                  element=[
                                      schema_pb2.FieldValue(
                                          atomic_value=schema_pb2.
                                          AtomicTypeValue(string='a')),
                                      schema_pb2.FieldValue(
                                          atomic_value=schema_pb2.
                                          AtomicTypeValue(string='b')),
                                  ]))),
                  ]))),
      schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=schema_pb2.Schema(
                  id='a-schema-with-field-options',
                  fields=[
                      schema_pb2.Field(
                          name='field%d' % i,
                          type=typ,
                          options=[
                              _bool_flag_option('a_flag'),
                              schema_pb2.Option(
                                  name='a_str',
                                  type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.STRING),
                                  value=schema_pb2.FieldValue(
                                      atomic_value=schema_pb2.AtomicTypeValue(
                                          string='str'))),
                          ]) for i, typ in enumerate(all_primitives)
                  ] + [
                      schema_pb2.Field(
                          name='nested',
                          type=schema_pb2.FieldType(
                              row_type=schema_pb2.RowType(
                                  schema=schema_pb2.Schema(
                                      fields=[
                                          schema_pb2.Field(
                                              name='nested_field',
                                              type=schema_pb2.FieldType(
                                                  atomic_type=schema_pb2.INT64,
                                              ),
                                              options=[
                                                  _bool_flag_option(
                                                      'a_nested_field_flag'),
                                              ]),
                                      ],
                                      options=[
                                          _bool_flag_option(
                                              'a_nested_schema_flag'),
                                          schema_pb2.Option(
                                              name='a_str',
                                              type=schema_pb2.FieldType(
                                                  atomic_type=schema_pb2.STRING
                                              ),
                                              value=schema_pb2.FieldValue(
                                                  atomic_value=schema_pb2.
                                                  AtomicTypeValue(
                                                      string='str'))),
                                      ],
                                  ))),
                      ),
                  ]))),
      schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=schema_pb2.Schema(
                  id='a-schema-with-optional-nested-struct',
                  fields=[
                      schema_pb2.Field(
                          name='id',
                          type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.INT64)),
                      schema_pb2.Field(
                          name='nested_row',
                          type=schema_pb2.FieldType(
                              nullable=True,
                              row_type=schema_pb2.RowType(
                                  schema=schema_pb2.Schema(
                                      id='the-nested-schema',
                                      fields=[
                                          schema_pb2.Field(
                                              name='name',
                                              type=schema_pb2.FieldType(
                                                  atomic_type=schema_pb2.STRING)
                                          ),
                                          schema_pb2.Field(
                                              name='optional_map',
                                              type=schema_pb2.FieldType(
                                                  nullable=True,
                                                  map_type=schema_pb2.MapType(
                                                      key_type=schema_pb2.
                                                      FieldType(
                                                          atomic_type=schema_pb2
                                                          .STRING),
                                                      value_type=schema_pb2.
                                                      FieldType(
                                                          atomic_type=schema_pb2
                                                          .DOUBLE)))),
                                      ]))))
                  ]))),
  ]

  return all_primitives + \
      basic_array_types + \
      basic_map_types + \
      selected_schemas


def get_test_beam_schemas_protos():
  return [
      fieldtype.row_type.schema
      for fieldtype in get_test_beam_fieldtype_protos()
      if fieldtype.WhichOneof('type_info') == 'row_type'
  ]


class SchemaTest(unittest.TestCase):
  """ Tests for Runner API Schema proto to/from typing conversions

  There are two main tests: test_typing_survives_proto_roundtrip, and
  test_proto_survives_typing_roundtrip. These are both necessary because Schemas
  are cached by ID, so performing just one of them wouldn't necessarily exercise
  all code paths.
  """
  @parameterized.expand([(user_type,) for user_type in
      all_primitives + \
      basic_array_types + \
      basic_map_types + \
      basic_tuple_types]
                        )
  def test_typing_survives_proto_roundtrip(self, user_type):
    self.assertEqual(
        user_type,
        typing_from_runner_api(
            typing_to_runner_api(
                user_type, schema_registry=SchemaTypeRegistry()),
            schema_registry=SchemaTypeRegistry()))

  @parameterized.expand([(AllPrimitives, ), (ComplexSchema, )])
  def test_namedtuple_roundtrip(self, user_type):
    roundtripped = typing_from_runner_api(
        typing_to_runner_api(user_type, schema_registry=SchemaTypeRegistry()),
        schema_registry=SchemaTypeRegistry())

    self.assertIsInstance(roundtripped, row_type.RowTypeConstraint)
    self.assert_namedtuple_equivalent(roundtripped.user_type, user_type)

  def test_dataclass_roundtrip(self):
    @dataclasses.dataclass
    class SimpleDataclass:
      id: np.int64
      name: str

    roundtripped = typing_from_runner_api(
        typing_to_runner_api(
            SimpleDataclass, schema_registry=SchemaTypeRegistry()),
        schema_registry=SchemaTypeRegistry())

    self.assertIsInstance(roundtripped, row_type.RowTypeConstraint)
    # The roundtripped user_type is generated as a NamedTuple, so we can't test
    # equivalence directly with the dataclass.
    # Instead, let's verify annotations.
    self.assertEqual(
        roundtripped.user_type.__annotations__, SimpleDataclass.__annotations__)

  def test_row_type_constraint_to_schema(self):
    result_type = typing_to_runner_api(
        row_type.RowTypeConstraint.from_fields([
            ('foo', np.int8),
            ('bar', float),
            ('baz', bytes),
        ]))

    self.assertIsInstance(result_type, schema_pb2.FieldType)
    self.assertEqual(result_type.WhichOneof("type_info"), "row_type")

    schema = result_type.row_type.schema

    self.assertIsNotNone(schema.id)
    expected = [
        schema_pb2.Field(
            name='foo', type=schema_pb2.FieldType(atomic_type=schema_pb2.BYTE)),
        schema_pb2.Field(
            name='bar',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.DOUBLE)),
        schema_pb2.Field(
            name='baz',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.BYTES)),
    ]
    self.assertEqual(list(schema.fields), expected)

  def test_row_type_constraint_to_schema_with_options(self):
    row_type_with_options = row_type.RowTypeConstraint.from_fields(
        [
            ('foo', np.int8),
            ('bar', float),
            ('baz', bytes),
        ],
        schema_options=[
            ('some_metadata', 'foo'),
            ('some_other_metadata', 'baz'),
            ('some_metadata', 'bar'),
            ('an_integer_option', np.int32(123456)),
        ])
    result_type = typing_to_runner_api(row_type_with_options)

    self.assertIsInstance(result_type, schema_pb2.FieldType)
    self.assertEqual(result_type.WhichOneof("type_info"), "row_type")

    schema = result_type.row_type.schema

    expected = [
        schema_pb2.Option(
            name='some_metadata',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            value=schema_pb2.FieldValue(
                atomic_value=schema_pb2.AtomicTypeValue(string='foo'))),
        schema_pb2.Option(
            name='some_other_metadata',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            value=schema_pb2.FieldValue(
                atomic_value=schema_pb2.AtomicTypeValue(string='baz'))),
        schema_pb2.Option(
            name='some_metadata',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            value=schema_pb2.FieldValue(
                atomic_value=schema_pb2.AtomicTypeValue(string='bar'))),
        schema_pb2.Option(
            name='an_integer_option',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32),
            value=schema_pb2.FieldValue(
                atomic_value=schema_pb2.AtomicTypeValue(int32=123456))),
    ]
    self.assertEqual(list(schema.options), expected)

  def test_row_type_constraint_to_schema_with_field_options(self):
    result_type = typing_to_runner_api(
        row_type.RowTypeConstraint.from_fields([
            ('foo', np.int8),
            ('bar', float),
            ('baz', bytes),
        ],
                                               field_options={
                                                   'foo': [
                                                       ('some_metadata', 123),
                                                       ('some_flag', True)
                                                   ]
                                               }))

    self.assertIsInstance(result_type, schema_pb2.FieldType)
    self.assertEqual(result_type.WhichOneof("type_info"), "row_type")

    field = result_type.row_type.schema.fields[0]

    expected = [
        schema_pb2.Option(
            name='some_metadata',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
            value=schema_pb2.FieldValue(
                atomic_value=schema_pb2.AtomicTypeValue(int64=123)),
        ),
        schema_pb2.Option(
            name='some_flag',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.BOOLEAN),
            value=schema_pb2.FieldValue(
                atomic_value=schema_pb2.AtomicTypeValue(boolean=True)),
        )
    ]
    self.assertEqual(list(field.options), expected)

  def test_option_none_value_rejected(self):
    with self.assertRaisesRegex(
        ValueError,
        r"Schema option 'some_flag' cannot have value None.*pass a boolean "
        r"value instead \(e\.g\. \('some_flag', True\)\)"):
      schemas.option_to_runner_api(('some_flag', None))

    with self.assertRaisesRegex(
        ValueError,
        r"Schema option 'schema_flag' cannot have value None.*'schema_flag', "
        r"True"):
      row_type.RowTypeConstraint.from_fields([('foo', np.int8)],
                                             schema_options=[
                                                 ('schema_flag', None)
                                             ])

    with self.assertRaisesRegex(
        ValueError,
        r"Schema option 'field_flag' cannot have value None.*'field_flag', "
        r"True"):
      row_type.RowTypeConstraint.from_fields(
          [('foo', np.int8)], field_options={'foo': [('field_flag', None)]})

  def test_legacy_typeless_option_from_runner_api_normalized_to_true(self):
    self.assertEqual(
        schemas.option_from_runner_api(schema_pb2.Option(name='legacy_flag')),
        ('legacy_flag', True))

    nested_schema = schema_pb2.Schema(
        id='a-legacy-nested-typeless-flag-schema',
        fields=[
            schema_pb2.Field(
                name='inner',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
                options=[schema_pb2.Option(name='legacy_nested_field_flag')],
            ),
        ],
        options=[schema_pb2.Option(name='legacy_nested_schema_flag')],
    )
    legacy_schema = schema_pb2.Schema(
        id='a-legacy-typeless-flag-schema',
        fields=[
            schema_pb2.Field(
                name='foo',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
                options=[schema_pb2.Option(name='legacy_field_flag')],
            ),
            schema_pb2.Field(
                name='items',
                type=schema_pb2.FieldType(
                    array_type=schema_pb2.ArrayType(
                        element_type=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=nested_schema)))),
            ),
        ],
        options=[schema_pb2.Option(name='legacy_schema_flag')],
    )
    legacy_schema_proto = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(schema=legacy_schema))

    # Shared-registry roundtrip when named_tuple_from_schema runs first.
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, legacy_schema.id, None)
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, nested_schema.id, None)
    shared_registry = SchemaTypeRegistry()
    schemas.named_tuple_from_schema(
        legacy_schema, schema_registry=shared_registry)
    # Caller proto must not be mutated in place.
    self.assertFalse(legacy_schema.options[0].HasField('type'))
    self.assertFalse(legacy_schema.fields[0].options[0].HasField('type'))
    self.assertFalse(
        legacy_schema.fields[1].type.array_type.element_type.row_type.schema.
        options[0].HasField('type'))

    rtc = typing_from_runner_api(
        legacy_schema_proto, schema_registry=shared_registry)
    self.assertEqual(rtc.schema_options, [('legacy_schema_flag', True)])
    self.assertEqual(rtc.field_options('foo'), [('legacy_field_flag', True)])

    reencoded = typing_to_runner_api(rtc, schema_registry=shared_registry)
    self.assertEqual(
        list(reencoded.row_type.schema.options),
        [_bool_flag_option('legacy_schema_flag')])
    self.assertEqual(
        list(reencoded.row_type.schema.fields[0].options),
        [_bool_flag_option('legacy_field_flag')])
    reencoded_nested = (
        reencoded.row_type.schema.fields[1].type.array_type.element_type.
        row_type.schema)
    self.assertEqual(
        list(reencoded_nested.options),
        [_bool_flag_option('legacy_nested_schema_flag')])
    self.assertEqual(
        list(reencoded_nested.fields[0].options),
        [_bool_flag_option('legacy_nested_field_flag')])

    # Cold typing_from_runner_api roundtrip (user_type is None branch).
    cold_nested_id = 'a-legacy-cold-nested-typeless-flag-schema'
    cold_schema_id = 'a-legacy-cold-typeless-flag-schema'
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, cold_schema_id, None)
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, cold_nested_id, None)
    cold_schema = schema_pb2.Schema()
    cold_schema.CopyFrom(legacy_schema)
    cold_schema.id = cold_schema_id
    cold_schema.fields[1].type.array_type.element_type.row_type.schema.id = (
        cold_nested_id)
    cold_registry = SchemaTypeRegistry()
    cold_rtc = typing_from_runner_api(
        schema_pb2.FieldType(row_type=schema_pb2.RowType(schema=cold_schema)),
        schema_registry=cold_registry)
    self.assertEqual(cold_rtc.schema_options, [('legacy_schema_flag', True)])
    self.assertEqual(
        cold_rtc.field_options('foo'), [('legacy_field_flag', True)])
    cold_reencoded = typing_to_runner_api(
        cold_rtc, schema_registry=cold_registry)
    self.assertEqual(
        list(cold_reencoded.row_type.schema.options),
        [_bool_flag_option('legacy_schema_flag')])
    self.assertEqual(
        list(cold_reencoded.row_type.schema.fields[0].options),
        [_bool_flag_option('legacy_field_flag')])
    cold_reencoded_nested = (
        cold_reencoded.row_type.schema.fields[1].type.array_type.element_type.
        row_type.schema)
    self.assertEqual(
        list(cold_reencoded_nested.options),
        [_bool_flag_option('legacy_nested_schema_flag')])
    self.assertEqual(
        list(cold_reencoded_nested.fields[0].options),
        [_bool_flag_option('legacy_nested_field_flag')])

    # RowCoder(legacy_schema) normalizes self.schema, wire proto, and equality.
    from apache_beam.coders import row_coder
    coder_schema_id = 'a-legacy-row-coder-typeless-flag-schema'
    coder_nested_id = 'a-legacy-row-coder-nested-typeless-flag-schema'
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, coder_schema_id, None)
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, coder_nested_id, None)
    coder_legacy_schema = schema_pb2.Schema()
    coder_legacy_schema.CopyFrom(legacy_schema)
    coder_legacy_schema.id = coder_schema_id
    coder_legacy_schema.fields[
        1].type.array_type.element_type.row_type.schema.id = (
            coder_nested_id)
    coder = row_coder.RowCoder(coder_legacy_schema)
    self.assertFalse(coder_legacy_schema.options[0].HasField('type'))
    self.assertFalse(
        coder_legacy_schema.fields[1].type.array_type.element_type.row_type.
        schema.options[0].HasField('type'))
    _, wire_schema, _ = coder.to_runner_api_parameter(None)
    reencoded_coder_schema = schemas.schema_from_element_type(
        coder.to_type_hint())
    for normalized in (coder.schema, wire_schema, reencoded_coder_schema):
      self.assertEqual(
          list(normalized.options), [_bool_flag_option('legacy_schema_flag')])
      self.assertEqual(
          list(normalized.fields[0].options),
          [_bool_flag_option('legacy_field_flag')])
      nested_norm = (
          normalized.fields[1].type.array_type.element_type.row_type.schema)
      self.assertEqual(
          list(nested_norm.options),
          [_bool_flag_option('legacy_nested_schema_flag')])
      self.assertEqual(
          list(nested_norm.fields[0].options),
          [_bool_flag_option('legacy_nested_field_flag')])
    roundtrip_coder = row_coder.RowCoder.from_type_hint(
        coder.to_type_hint(), None)
    self.assertEqual(coder, roundtrip_coder)
    self.assertEqual(hash(coder), hash(roundtrip_coder))

    # Recursive normalization across map_type, iterable_type, logical_type
    # (representation + argument_type), and nested option.type.
    map_val_schema = schema_pb2.Schema(
        id='a-legacy-map-val-schema',
        fields=[
            schema_pb2.Field(
                name='v',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
                options=[schema_pb2.Option(name='legacy_map_val_flag')],
            ),
        ],
    )
    iter_elem_schema = schema_pb2.Schema(
        id='a-legacy-iter-elem-schema',
        fields=[
            schema_pb2.Field(
                name='e',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
                options=[schema_pb2.Option(name='legacy_iter_elem_flag')],
            ),
        ],
    )
    logical_repr_schema = schema_pb2.Schema(
        id='a-legacy-logical-repr-schema',
        fields=[
            schema_pb2.Field(
                name='f0',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
                options=[schema_pb2.Option(name='legacy_logical_flag')],
            ),
        ],
    )
    logical_arg_schema = schema_pb2.Schema(
        id='a-legacy-logical-arg-schema',
        fields=[
            schema_pb2.Field(
                name='a0',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
                options=[schema_pb2.Option(name='legacy_logical_arg_flag')],
            ),
        ],
    )
    opt_type_schema = schema_pb2.Schema(
        id='a-legacy-opt-type-schema',
        fields=[
            schema_pb2.Field(
                name='o0',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
                options=[schema_pb2.Option(name='legacy_opt_type_flag')],
            ),
        ],
    )
    nested_container_schema = schema_pb2.Schema(
        id='a-legacy-nested-container-schema',
        options=[
            schema_pb2.Option(
                name='structured_opt',
                type=schema_pb2.FieldType(
                    row_type=schema_pb2.RowType(schema=opt_type_schema)),
            ),
        ],
        fields=[
            schema_pb2.Field(
                name='m',
                type=schema_pb2.FieldType(
                    map_type=schema_pb2.MapType(
                        key_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING),
                        value_type=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=map_val_schema)))),
            ),
            schema_pb2.Field(
                name='it',
                type=schema_pb2.FieldType(
                    iterable_type=schema_pb2.IterableType(
                        element_type=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=iter_elem_schema)))),
            ),
            schema_pb2.Field(
                name='lt',
                type=schema_pb2.FieldType(
                    logical_type=schema_pb2.LogicalType(
                        urn=schemas.FIXED_TUPLE_URN,
                        representation=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=logical_repr_schema)),
                        argument_type=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=logical_arg_schema)))),
            ),
        ],
    )
    # typing_to_runner_api on raw schema_pb2.Schema and _beam_schema_proto
    # normalizes without mutating caller protos.
    to_runner_api_containers = typing_to_runner_api(nested_container_schema)
    self.assertFalse(
        nested_container_schema.options[0].type.row_type.schema.fields[0].
        options[0].HasField('type'))
    self.assertFalse(
        nested_container_schema.fields[1].type.iterable_type.element_type.
        row_type.schema.fields[0].options[0].HasField('type'))

    class _ProtoHolder:
      _beam_schema_proto = type('_Ref', (), {'obj': nested_container_schema})()

    holder_containers = typing_to_runner_api(_ProtoHolder)
    for normalized_containers in (
        to_runner_api_containers.row_type.schema,
        holder_containers.row_type.schema,
    ):
      self.assertEqual(
          list(
              normalized_containers.options[0].type.row_type.schema.fields[0].
              options), [_bool_flag_option('legacy_opt_type_flag')])
      self.assertEqual(
          list(
              normalized_containers.fields[0].type.map_type.value_type.row_type.
              schema.fields[0].options),
          [_bool_flag_option('legacy_map_val_flag')])
      self.assertEqual(
          list(
              normalized_containers.fields[1].type.iterable_type.element_type.
              row_type.schema.fields[0].options),
          [_bool_flag_option('legacy_iter_elem_flag')])
      self.assertEqual(
          list(
              normalized_containers.fields[2].type.logical_type.representation.
              row_type.schema.fields[0].options),
          [_bool_flag_option('legacy_logical_flag')])
      self.assertEqual(
          list(
              normalized_containers.fields[2].type.logical_type.argument_type.
              row_type.schema.fields[0].options),
          [_bool_flag_option('legacy_logical_arg_flag')])

    # Malformed option with populated value (atomic or empty container) and
    # missing type must raise across all decode/encode entry points.
    malformed_opt = schema_pb2.Option(
        name='timeout',
        value=schema_pb2.FieldValue(
            atomic_value=schema_pb2.AtomicTypeValue(int64=30)))
    malformed_empty_row_opt = schema_pb2.Option(
        name='empty_row_opt',
        value=schema_pb2.FieldValue(row_value=schema_pb2.Row()))
    with self.assertRaisesRegex(
        ValueError, r"Malformed schema option 'timeout'.*without a FieldType"):
      schemas.option_from_runner_api(malformed_opt)
    with self.assertRaisesRegex(
        ValueError,
        r"Malformed schema option 'empty_row_opt'.*without a FieldType"):
      schemas.option_from_runner_api(malformed_empty_row_opt)

    malformed_schema = schema_pb2.Schema(
        id='a-malformed-typeless-option-schema',
        fields=[
            schema_pb2.Field(
                name='foo',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
            ),
        ],
        options=[malformed_opt],
    )
    with self.assertRaisesRegex(
        ValueError, r"Malformed schema option 'timeout'.*without a FieldType"):
      schemas.named_tuple_from_schema(
          malformed_schema, schema_registry=SchemaTypeRegistry())
    with self.assertRaisesRegex(
        ValueError, r"Malformed schema option 'timeout'.*without a FieldType"):
      row_coder.RowCoder(malformed_schema)

    # typing_from_runner_api rejects malformed nested options even on an
    # already-registered row_type or inside a logical_type representation.
    malformed_nested_row_schema = schema_pb2.Schema(
        id=legacy_schema.id,
        fields=[
            schema_pb2.Field(
                name='nested',
                type=schema_pb2.FieldType(
                    row_type=schema_pb2.RowType(schema=malformed_schema)),
            ),
        ],
    )
    with self.assertRaisesRegex(
        ValueError, r"Malformed schema option 'timeout'.*without a FieldType"):
      typing_from_runner_api(
          schema_pb2.FieldType(
              row_type=schema_pb2.RowType(schema=malformed_nested_row_schema)),
          schema_registry=shared_registry)

    malformed_logical_ft = schema_pb2.FieldType(
        logical_type=schema_pb2.LogicalType(
            urn=schemas.FIXED_TUPLE_URN,
            representation=schema_pb2.FieldType(
                row_type=schema_pb2.RowType(schema=malformed_schema))))
    with self.assertRaisesRegex(
        ValueError, r"Malformed schema option 'timeout'.*without a FieldType"):
      typing_from_runner_api(
          malformed_logical_ft, schema_registry=shared_registry)

    # Malformed option with an explicitly set empty FieldType() must raise.
    empty_type_opt = schema_pb2.Option(
        name='empty_type_opt', type=schema_pb2.FieldType())
    empty_type_schema = schema_pb2.Schema(
        id='a-malformed-empty-fieldtype-option-schema',
        fields=[
            schema_pb2.Field(
                name='foo',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
            ),
        ],
        options=[empty_type_opt],
    )
    with self.assertRaisesRegex(
        ValueError,
        r"Malformed schema option 'empty_type_opt'.*empty FieldType"):
      schemas.option_from_runner_api(empty_type_opt)
    with self.assertRaisesRegex(
        ValueError,
        r"Malformed schema option 'empty_type_opt'.*empty FieldType"):
      schemas.named_tuple_from_schema(
          empty_type_schema, schema_registry=SchemaTypeRegistry())
    with self.assertRaisesRegex(
        ValueError,
        r"Malformed schema option 'empty_type_opt'.*empty FieldType"):
      row_coder.RowCoder(empty_type_schema)
    with self.assertRaisesRegex(
        ValueError,
        r"Malformed schema option 'empty_type_opt'.*empty FieldType"):
      typing_to_runner_api(empty_type_schema)
    self.assertFalse(malformed_schema.options[0].HasField('type'))
    self.assertEqual(malformed_schema.options[0].value.atomic_value.int64, 30)

  def test_row_type_constraint_to_schema_with_field_descriptions(self):
    row_type_with_options = row_type.RowTypeConstraint.from_fields(
        [
            ('foo', np.int8),
            ('bar', float),
            ('baz', bytes),
        ],
        field_descriptions={
            'foo': 'foo description',
            'bar': 'bar description',
            'baz': 'baz description',
        })
    result_type = typing_to_runner_api(row_type_with_options)

    self.assertIsInstance(result_type, schema_pb2.FieldType)
    self.assertEqual(result_type.WhichOneof("type_info"), "row_type")

    fields = result_type.row_type.schema.fields

    expected = [
        schema_pb2.Field(
            name='foo',
            description='foo description',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.BYTE),
        ),
        schema_pb2.Field(
            name='bar',
            description='bar description',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.DOUBLE),
        ),
        schema_pb2.Field(
            name='baz',
            description='baz description',
            type=schema_pb2.FieldType(atomic_type=schema_pb2.BYTES),
        ),
    ]
    self.assertEqual(list(fields), expected)

  def assert_namedtuple_equivalent(self, actual, expected):
    # Two types are only considered equal if they are literally the same
    # object (i.e. `actual == expected` is the same as `actual is expected` in
    # this case).
    # That's a much stricter check than we need, and it's necessarily not true
    # if types are pickled/unpickled. Here we just verify the features of the
    # types that actually matter to us.

    self.assertTrue(match_is_named_tuple(expected))
    self.assertTrue(match_is_named_tuple(actual))

    # TODO(https://github.com/apache/beam/issues/22082): This will break for
    # nested complex types.
    self.assertEqual(actual.__annotations__, expected.__annotations__)

    # TODO(https://github.com/apache/beam/issues/22082): Serialize user_type and
    # re-hydrate with sdk_options to make these checks pass.
    #self.assertEqual(dir(actual), dir(expected))
    #
    #for attr in dir(expected):
    #  self.assertEqual(getattr(actual, attr), getattr(expected, attr))

  @parameterized.expand([
      (fieldtype_proto, )
      for fieldtype_proto in get_test_beam_fieldtype_protos()
  ])
  def test_proto_survives_typing_roundtrip(self, fieldtype_proto):
    self.assertEqual(
        fieldtype_proto,
        typing_to_runner_api(
            typing_from_runner_api(
                fieldtype_proto, schema_registry=SchemaTypeRegistry()),
            schema_registry=SchemaTypeRegistry()))

  def test_any_maps_to_any(self):
    # python_any for typing.Any logical type's representation is delibrately set
    # absent to prevent the usage crossing language boundary, as its encoded
    # form isn't predictable from foreign SDK.
    self.assertEqual(
        typing_to_runner_api(Any),
        schemas._python_any_schema_pb2(has_repr=False))

  def test_unknown_primitive_maps_to_any(self):
    self.assertEqual(
        typing_to_runner_api(np.uint32),
        schemas._python_any_schema_pb2(has_repr=True))

  def test_unknown_user_type_maps_to_any(self):
    class MyUnknownType:
      pass

    self.assertEqual(
        typing_to_runner_api(MyUnknownType),
        schemas._python_any_schema_pb2(has_repr=True))

  def test_unknown_atomic_raise_valueerror(self):
    self.assertRaises(
        ValueError, lambda: typing_from_runner_api(
            schema_pb2.FieldType(atomic_type=schema_pb2.UNSPECIFIED)))

  def test_unknown_atomic_value_encoding_error_message(self):
    with self.assertRaises(ValueError) as cm:
      schemas.SchemaTranslation().atomic_value_to_runner_api(
          schema_pb2.UNSPECIFIED, 'abc')
    self.assertEqual(
        str(cm.exception),
        f"Unrecognized atomic_type ({schema_pb2.UNSPECIFIED}) "
        "when encoding value 'abc'")

  def test_int_maps_to_int64(self):
    self.assertEqual(
        schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
        typing_to_runner_api(int))

  def test_float_maps_to_float64(self):
    self.assertEqual(
        schema_pb2.FieldType(atomic_type=schema_pb2.DOUBLE),
        typing_to_runner_api(float))

  def test_python_callable_maps_to_logical_type(self):
    from apache_beam.utils.python_callable import PythonCallableWithSource
    self.assertEqual(
        schema_pb2.FieldType(
            logical_type=schema_pb2.LogicalType(
                urn=common_urns.python_callable.urn,
                representation=typing_to_runner_api(str))),
        typing_to_runner_api(PythonCallableWithSource))
    self.assertEqual(
        typing_from_runner_api(
            schema_pb2.FieldType(
                logical_type=schema_pb2.LogicalType(
                    urn=common_urns.python_callable.urn,
                    representation=typing_to_runner_api(str))),
            schema_registry=SchemaTypeRegistry()),
        PythonCallableWithSource)

  def test_geo_types_map_to_logical_types(self):
    field_type = typing_to_runner_api(schemas.Geometry())
    self.assertEqual(
        field_type,
        schema_pb2.FieldType(
            logical_type=schema_pb2.LogicalType(
                urn=common_urns.geometry.urn,
                representation=typing_to_runner_api(bytes),
                argument_type=typing_to_runner_api(str),
                argument=schema_pb2.FieldValue(
                    atomic_value=schema_pb2.AtomicTypeValue(
                        string='OGC:CRS84')))))
    self.assertEqual(
        schemas.LogicalType.from_runner_api(field_type.logical_type),
        schemas.Geometry())

    # a geography's argument is a row, here as Java sends it
    string = schema_pb2.FieldType(atomic_type=schema_pb2.STRING)
    java_geography = schema_pb2.LogicalType(
        urn=common_urns.geography.urn,
        representation=typing_to_runner_api(bytes),
        argument_type=schema_pb2.FieldType(
            row_type=schema_pb2.RowType(
                schema=schema_pb2.Schema(
                    fields=[
                        schema_pb2.Field(name='crs', type=string),
                        schema_pb2.Field(name='algorithm', type=string),
                    ]))),
        argument=schema_pb2.FieldValue(
            row_value=schema_pb2.Row(
                values=[
                    schema_pb2.FieldValue(
                        atomic_value=schema_pb2.AtomicTypeValue(string=value))
                    for value in ('EPSG:4269', 'karney')
                ])))
    for geography in [
        schemas.LogicalType.from_runner_api(java_geography),
        schemas.Geography('EPSG:4269', 'KARNEY'),
    ]:
      round_trip = schemas.LogicalType.from_runner_api(
          typing_to_runner_api(geography).logical_type)
      self.assertEqual(round_trip, schemas.Geography('EPSG:4269', 'karney'))
    self.assertEqual(schemas.Geography().argument(), ('OGC:CRS84', 'spherical'))
    self.assertEqual(
        len({schemas.Geography(), schemas.Geography('OGC:CRS84', 'SPHERICAL')}),
        1)
    self.assertNotEqual(
        schemas.Geography(), schemas.Geography('OGC:CRS84', 'karney'))
    self.assertNotEqual(schemas.Geometry(), schemas.Geometry('EPSG:4326'))
    self.assertEqual(repr(schemas.Geometry()), "Geometry('OGC:CRS84')")
    self.assertEqual(
        repr(schemas.Geography()), "Geography('OGC:CRS84', 'spherical')")
    self.assertRaises(ValueError, schemas.Geometry, '')
    self.assertRaises(ValueError, schemas.Geography, '')
    self.assertRaises(ValueError, schemas.Geography, algorithm=None)
    self.assertRaises(ValueError, schemas.Geography, algorithm='planar')

  def test_trivial_example(self):
    MyCuteClass = NamedTuple(
        'MyCuteClass',
        [
            ('name', str),
            ('age', Optional[int]),
            ('interests', list[str]),
            ('height', float),
            ('blob', Buffer),
        ])

    expected = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(
            schema=schema_pb2.Schema(
                fields=[
                    schema_pb2.Field(
                        name='name',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING),
                    ),
                    schema_pb2.Field(
                        name='age',
                        type=schema_pb2.FieldType(
                            nullable=True, atomic_type=schema_pb2.INT64)),
                    schema_pb2.Field(
                        name='interests',
                        type=schema_pb2.FieldType(
                            array_type=schema_pb2.ArrayType(
                                element_type=schema_pb2.FieldType(
                                    atomic_type=schema_pb2.STRING)))),
                    schema_pb2.Field(
                        name='height',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.DOUBLE)),
                    schema_pb2.Field(
                        name='blob',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.BYTES)),
                ])))

    # Only test that the fields are equal. If we attempt to test the entire type
    # or the entire schema, the generated id will break equality.
    self.assertEqual(
        expected.row_type.schema.fields,
        typing_to_runner_api(MyCuteClass).row_type.schema.fields)

  def test_trivial_example_dataclass(self):
    @dataclasses.dataclass
    class MyCuteDataclass:
      name: str
      age: Optional[int]
      interests: list[str]
      height: float
      blob: Buffer

    expected = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(
            schema=schema_pb2.Schema(
                fields=[
                    schema_pb2.Field(
                        name='name',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING),
                    ),
                    schema_pb2.Field(
                        name='age',
                        type=schema_pb2.FieldType(
                            nullable=True, atomic_type=schema_pb2.INT64)),
                    schema_pb2.Field(
                        name='interests',
                        type=schema_pb2.FieldType(
                            array_type=schema_pb2.ArrayType(
                                element_type=schema_pb2.FieldType(
                                    atomic_type=schema_pb2.STRING)))),
                    schema_pb2.Field(
                        name='height',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.DOUBLE)),
                    schema_pb2.Field(
                        name='blob',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.BYTES)),
                ])))

    self.assertEqual(
        expected.row_type.schema.fields,
        typing_to_runner_api(MyCuteDataclass).row_type.schema.fields)

  def test_user_type_annotated_with_id_after_conversion(self):
    MyCuteClass = NamedTuple('MyCuteClass', [
        ('name', str),
    ])
    self.assertFalse(hasattr(MyCuteClass, '_beam_schema_id'))

    schema = named_tuple_to_schema(MyCuteClass)
    self.assertTrue(hasattr(MyCuteClass, '_beam_schema_id'))
    self.assertEqual(MyCuteClass._beam_schema_id, schema.id)

  def test_schema_with_bad_field_raises_helpful_error(self):
    schema_proto = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name="type_with_no_typeinfo", type=schema_pb2.FieldType())
        ],
        id="helpful-error-uuid",
    )

    # Should raise an exception referencing the problem field
    self.assertRaisesRegex(
        ValueError,
        "type_with_no_typeinfo",
        lambda: named_tuple_from_schema(
            schema_proto,
            # bypass schema cache
            schema_registry=SchemaTypeRegistry()))

  def test_row_type_is_callable(self):
    simple_row_type = row_type.RowTypeConstraint.from_fields([('foo', np.int64),
                                                              ('bar', str)])
    instance = simple_row_type(np.int64(35), 'baz')
    self.assertIsInstance(instance, simple_row_type.user_type)
    self.assertEqual(instance, (np.int64(35), 'baz'))

  def test_union(self):
    with_int = row_type.RowTypeConstraint.from_fields([('common', str),
                                                       ('unique', int)])
    with_any = row_type.RowTypeConstraint.from_fields([('common', str),
                                                       ('unique', Any)])
    union_type = typehints.Union[with_int, with_any]
    self.assertEqual(
        named_fields_from_element_type(union_type), [('common', str),
                                                     ('unique', Any)])


class ParameterizedTimestampTest(unittest.TestCase):
  def test_urn(self):
    self.assertEqual(
        schemas.ParameterizedTimestamp.urn(), 'beam:logical_type:timestamp:v1')

  def test_timestamp_typehint_still_maps_to_micros_instant(self):
    # Existing pipelines rely on plain Timestamp fields being encoded as
    # micros_instant; registering ParameterizedTimestamp must not change
    # the default.
    field_type = typing_to_runner_api(Timestamp)
    self.assertEqual(
        field_type.logical_type.urn, common_urns.micros_instant.urn)

  def test_from_runner_api_reconstructs_precision(self):
    logical_type_proto = schema_pb2.LogicalType(
        urn=common_urns.timestamp.urn,
        representation=typing_to_runner_api(
            schemas.ParameterizedTimestampRepresentation),
        argument_type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32),
        argument=schema_pb2.FieldValue(
            atomic_value=schema_pb2.AtomicTypeValue(int32=9)))
    logical_type = schemas.LogicalType.from_runner_api(logical_type_proto)
    self.assertIsInstance(logical_type, schemas.ParameterizedTimestamp)
    self.assertEqual(logical_type.argument(), 9)
    value = logical_type.to_language_type(
        schemas.ParameterizedTimestampRepresentation(
            seconds=np.int64(1234), subseconds=np.int32(123456789)))
    self.assertEqual(
        value, Timestamp(seconds=1234, subseconds=123456789, precision=9))
    self.assertEqual(value.precision(), 9)

  def test_representation_type_matches_java(self):
    # The Java SDK uses an INT16 subseconds field for precision < 5 and
    # INT32 otherwise; the wire formats differ, so we must match.
    for precision in range(0, 5):
      self.assertEqual(
          schemas.ParameterizedTimestamp(precision).representation_type(),
          schemas.ParameterizedTimestampShortRepresentation)
    for precision in range(5, 10):
      self.assertEqual(
          schemas.ParameterizedTimestamp(precision).representation_type(),
          schemas.ParameterizedTimestampRepresentation)

  def test_precision_validation(self):
    with self.assertRaises(ValueError):
      schemas.ParameterizedTimestamp(10)
    with self.assertRaises(ValueError):
      schemas.ParameterizedTimestamp(-1)

  def test_value_round_trip(self):
    for precision, subseconds in [(3, 500), (6, 500000), (9, 123456789)]:
      logical_type = schemas.ParameterizedTimestamp(precision)
      value = Timestamp(
          seconds=1234, subseconds=subseconds, precision=precision)
      representation = logical_type.to_representation_type(value)
      self.assertEqual(representation.seconds, 1234)
      self.assertEqual(representation.subseconds, subseconds)
      self.assertEqual(logical_type.to_language_type(representation), value)

  def test_negative_timestamps_use_floored_seconds(self):
    # -1.5s is represented as {seconds: -2, subseconds: 500000} at
    # microsecond precision, matching the Java SDK and java.time.Instant.
    logical_type = schemas.ParameterizedTimestamp(6)
    representation = logical_type.to_representation_type(Timestamp(-1.5))
    self.assertEqual(representation.seconds, -2)
    self.assertEqual(representation.subseconds, 500000)
    self.assertEqual(
        logical_type.to_language_type(representation), Timestamp(-1.5))

  def test_to_language_type_rejects_out_of_range_subseconds(self):
    # Java's toInputType rejects these as likely data corruption.
    logical_type = schemas.ParameterizedTimestamp(3)
    with self.assertRaises(ValueError):
      logical_type.to_language_type(
          schemas.ParameterizedTimestampShortRepresentation(
              np.int64(10), np.int16(5000)))
    with self.assertRaises(ValueError):
      logical_type.to_language_type(
          schemas.ParameterizedTimestampShortRepresentation(
              np.int64(10), np.int16(-1)))

  def test_to_representation_type_guards_against_precision_loss(self):
    # Mirrors the Java SDK's toBaseType check: a value that cannot be
    # represented exactly at the logical type's precision is an error.
    logical_type = schemas.ParameterizedTimestamp(6)
    nanos_value = Timestamp(seconds=1, subseconds=123456789, precision=9)
    with self.assertRaises(ValueError):
      logical_type.to_representation_type(nanos_value)
    # Lower-precision values are converted losslessly.
    millis_value = Timestamp(seconds=1, subseconds=500, precision=3)
    representation = logical_type.to_representation_type(millis_value)
    self.assertEqual(representation.subseconds, 500000)

  def test_from_runner_api_rejects_missing_argument(self):
    # A proto without the precision argument must be rejected; guessing a
    # default precision would silently misscale subseconds.
    proto = schema_pb2.LogicalType(
        urn=common_urns.timestamp.urn,
        representation=typing_to_runner_api(
            schemas.ParameterizedTimestampShortRepresentation))
    with self.assertRaises(ValueError):
      schemas.LogicalType.from_runner_api(proto)


class DateTimeLogicalTypeTest(unittest.TestCase):
  def test_typehints(self):
    logical_type = typing_to_runner_api(DateTime).logical_type
    self.assertEqual(logical_type.urn, 'beam:logical_type:datetime:v1')
    # No precision, the same type as Java's SqlTypes.DATETIME.
    self.assertEqual(logical_type.argument_type.atomic_type, schema_pb2.STRING)
    self.assertTrue(logical_type.HasField('argument'))
    self.assertEqual(logical_type.argument.atomic_value.string, '')
    self.assertEqual(
        [(f.name, f.type.atomic_type)
         for f in logical_type.representation.row_type.schema.fields],
        [('Date', schema_pb2.INT64), ('Time', schema_pb2.INT64)])
    # datetime.datetime fields keep their pickled encoding.
    self.assertEqual(
        typing_to_runner_api(datetime.datetime).logical_type.urn,
        schemas.PYTHON_ANY_URN)

  def test_from_runner_api_argument_shapes(self):
    def from_proto(argument_type=None, argument=None):
      proto = schema_pb2.LogicalType(
          urn='beam:logical_type:datetime:v1',
          representation=typing_to_runner_api(schemas.DateTimeRepresentation))
      if argument_type is not None:
        proto.argument_type.CopyFrom(
            schema_pb2.FieldType(atomic_type=argument_type))
        proto.argument.CopyFrom(schema_pb2.FieldValue(atomic_value=argument))
      return schemas.LogicalType.from_runner_api(proto)

    # A STRING "" argument, or none, means no precision, which keeps every
    # digit. A value without digits finer than a microsecond reads as micros.
    for unused in [
        from_proto(),
        from_proto(schema_pb2.STRING, schema_pb2.AtomicTypeValue(string='')),
    ]:
      self.assertEqual(unused.argument(), '')
      self.assertEqual(unused.argument_type(), str)
      for time, expected in [
          (51_254_123_456_000, DateTime(18487, 51_254_123_456, 6)),
          (51_254_123_456_789, DateTime(18487, 51_254_123_456_789, 9)),
      ]:
        value = unused.to_language_type(
            schemas.DateTimeRepresentation(np.int64(18487), np.int64(time)))
        self.assertEqual(value, expected)
        self.assertEqual(value.precision(), expected.precision())
        self.assertEqual(unused.to_representation_type(value), (18487, time))
    nanos = from_proto(schema_pb2.INT32, schema_pb2.AtomicTypeValue(int32=9))
    self.assertIsInstance(nanos, schemas.DateTimeLogicalType)
    self.assertEqual(nanos.argument(), 9)
    self.assertEqual(
        nanos.to_language_type(
            schemas.DateTimeRepresentation(np.int64(0), np.int64(1))),
        DateTime(0, 1, 9))
    with self.assertRaises(ValueError):
      from_proto(schema_pb2.INT32, schema_pb2.AtomicTypeValue(int32=10))
    with self.assertRaises(ValueError):
      from_proto(schema_pb2.STRING, schema_pb2.AtomicTypeValue(string='6'))

  def test_explicit_precision(self):
    for precision, time_of_day, time in [
        (3, 51_254_123, 51_254_123_000_000),
        (6, 51_254_123_456, 51_254_123_456_000),
        (9, 51_254_123_456_789, 51_254_123_456_789),
    ]:
      logical_type = schemas.DateTimeLogicalType(precision)
      value = DateTime(18487, time_of_day, precision)
      self.assertEqual(
          logical_type.to_representation_type(value), (18487, time))
      back = logical_type.to_language_type(
          schemas.DateTimeRepresentation(np.int64(18487), np.int64(time)))
      self.assertEqual(back, value)
      self.assertEqual(back.precision(), precision)

    micros = schemas.DateTimeLogicalType(6)
    self.assertEqual(
        micros.to_representation_type(DateTime(18487, 51_254_123, 3)),
        (18487, 51_254_123_000_000))
    with self.assertRaises(ValueError):
      micros.to_representation_type(DateTime(18487, 51_254_123_456_789, 9))
    # Java never sends a time outside the day, or digits finer than the
    # precision.
    for logical_type in [schemas.DateTimeLogicalType(), micros]:
      for time in [-1, 86_400 * 10**9]:
        with self.assertRaises(ValueError):
          logical_type.to_language_type(
              schemas.DateTimeRepresentation(np.int64(0), np.int64(time)))
    with self.assertRaises(ValueError):
      schemas.DateTimeLogicalType(3).to_language_type(
          schemas.DateTimeRepresentation(np.int64(0), np.int64(1)))

  def test_rejects_non_datetime_values(self):
    with self.assertRaisesRegex(TypeError, 'from_datetime'):
      schemas.DateTimeLogicalType().to_representation_type(
          datetime.datetime(2020, 8, 13))


class HypothesisTest(unittest.TestCase):
  # There is considerable variablility in runtime for this test, disable
  # deadline.
  @settings(deadline=None)
  @given(named_fields())
  def test_named_fields_roundtrip(self, named_fields):
    typehint = row_type.RowTypeConstraint.from_fields(named_fields)
    roundtripped = typing_from_runner_api(
        typing_to_runner_api(typehint, schema_registry=SchemaTypeRegistry()),
        schema_registry=SchemaTypeRegistry())

    self.assertEqual(typehint, roundtripped)


@parameterized_class([
    {
        'pickler': pickle,
    },
    {
        'pickler': 'dill',
    },
    {
        'pickler': cloudpickle,
    },
])
@pytest.mark.uses_dill
class PickleTest(unittest.TestCase):
  def setUp(self):
    # pylint: disable=access-member-before-definition
    if self.pickler == 'dill':
      self.pickler = pytest.importorskip("dill")

  def test_generated_class_pickle_instance(self):
    schema = schema_pb2.Schema(
        id="some-uuid",
        fields=[
            schema_pb2.Field(
                name='name',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            )
        ])
    user_type = named_tuple_from_schema(schema)
    instance = user_type(name="test")

    self.assertEqual(instance, self.pickler.loads(self.pickler.dumps(instance)))

  def test_generated_class_pickle(self):
    if self.pickler in [pickle, pytest.importorskip("dill")]:
      self.skipTest('https://github.com/apache/beam/issues/22714')

    schema = schema_pb2.Schema(
        id="some-uuid",
        fields=[
            schema_pb2.Field(
                name='name',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            )
        ])
    user_type = named_tuple_from_schema(schema)

    self.assertEqual(
        user_type, self.pickler.loads(self.pickler.dumps(user_type)))

  def test_generated_class_row_type_pickle(self):
    row_proto = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(
            schema=schema_pb2.Schema(
                id="some-other-uuid",
                fields=[
                    schema_pb2.Field(
                        name='name',
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING),
                    )
                ])))
    row_type_constraint = typing_from_runner_api(
        row_proto, schema_registry=SchemaTypeRegistry())

    self.assertIsInstance(row_type_constraint, row_type.RowTypeConstraint)

    self.assertEqual(
        row_type_constraint,
        self.pickler.loads(self.pickler.dumps(row_type_constraint)))


class _NestedProtoContainer(NamedTuple):
  msg: test_message.MessageA
  nested_msg: descriptor_pb2.DescriptorProto.ExtensionRange


class _ProtoRow(NamedTuple):
  label: str
  msg: test_message.MessageA
  opt_msg: Optional[test_message.MessageA]
  msg_list: list[test_message.MessageA]
  msg_map: dict[str, test_message.MessageA]
  msg_tuple: tuple[int, test_message.MessageA]
  nested: _NestedProtoContainer


@dataclasses.dataclass
class _ProtoDataclass:
  label: str
  msg: test_message.MessageA


class _AbstractProto(proto_message.Message):
  pass


class _FakeDescriptorProto(proto_message.Message):
  DESCRIPTOR = object()


class _TrapNonProto:
  @property
  def boom(self):
    raise AssertionError('Should not traverse non-proto attribute')


_TRAP_NON_PROTO = _TrapNonProto()
_MessageAAlias = test_message.MessageA


class _CustomMessageALogicalType(schemas.NoArgumentLogicalType[Any, bytes]):
  @classmethod
  def urn(cls):
    return 'test:logical_type:custom_message_a:v1'

  @classmethod
  def language_type(cls):
    return test_message.MessageA

  @classmethod
  def representation_type(cls):
    return bytes

  def to_representation_type(self, value):
    return value.SerializeToString()

  def to_language_type(self, value):
    msg = test_message.MessageA()
    msg.ParseFromString(value)
    return msg


class ProtoLogicalTypeTest(unittest.TestCase):
  def test_top_level_proto_roundtrip(self):
    field_type = typing_to_runner_api(test_message.MessageA)
    self.assertEqual(field_type.logical_type.urn, schemas.PROTO_URN)
    self.assertEqual(
        field_type.logical_type.representation.atomic_type, schema_pb2.BYTES)
    self.assertEqual(
        field_type.logical_type.argument_type.atomic_type, schema_pb2.STRING)
    self.assertEqual(
        field_type.logical_type.argument.atomic_value.string,
        'apache_beam.coders.proto2_coder_test_messages_pb2:MessageA')
    self.assertIs(typing_from_runner_api(field_type), test_message.MessageA)

  def test_nested_proto_roundtrip(self):
    nested_cls = descriptor_pb2.DescriptorProto.ExtensionRange
    field_type = typing_to_runner_api(nested_cls)
    self.assertEqual(field_type.logical_type.urn, schemas.PROTO_URN)
    self.assertEqual(
        field_type.logical_type.argument.atomic_value.string,
        f'{nested_cls.__module__}:DescriptorProto.ExtensionRange')
    self.assertIs(typing_from_runner_api(field_type), nested_cls)

  def test_proto_logical_type_basics(self):
    self.assertIsNone(schemas.ProtoLogicalType.language_type())
    self.assertNotIn(
        None, schemas.LogicalType._known_logical_types.by_language_type)
    with self.assertRaises(ValueError):
      schemas.LogicalType.from_typing(None)

    lt = schemas.LogicalType.from_typing(test_message.MessageA)
    self.assertEqual(lt.urn(), schemas.PROTO_URN)
    self.assertIs(lt.representation_type(), bytes)
    self.assertIs(lt.argument_type(), str)
    self.assertIs(lt.language_type(), test_message.MessageA)
    self.assertEqual(
        lt.argument(),
        'apache_beam.coders.proto2_coder_test_messages_pb2:MessageA')
    msg = test_message.MessageA(field1='hello')
    encoded = lt.to_representation_type(msg)
    self.assertIsInstance(encoded, bytes)
    self.assertEqual(lt.to_language_type(encoded), msg)

  def test_proto_logical_type_map_determinism(self):
    map_lt = schemas.LogicalType.from_typing(test_message.MessageWithMap)
    m1 = test_message.MessageWithMap()
    m1.field1['b'].field1 = '2'
    m1.field1['a'].field1 = '1'
    m2 = test_message.MessageWithMap()
    m2.field1['a'].field1 = '1'
    m2.field1['b'].field1 = '2'
    self.assertEqual(
        map_lt.to_representation_type(m1), map_lt.to_representation_type(m2))
    self.assertEqual(
        map_lt.to_language_type(map_lt.to_representation_type(m1)), m1)

  def test_proto_logical_type_pickle_and_equality(self):
    nested_lt = schemas.LogicalType.from_typing(
        descriptor_pb2.DescriptorProto.ExtensionRange)
    self.assertEqual(pickle.loads(pickle.dumps(nested_lt)), nested_lt)
    self.assertEqual(cloudpickle.loads(cloudpickle.dumps(nested_lt)), nested_lt)

    lt = schemas.LogicalType.from_typing(test_message.MessageA)
    same = schemas.ProtoLogicalType(
        'apache_beam.coders.proto2_coder_test_messages_pb2:MessageA')
    aliased = schemas.LogicalType.from_typing(_MessageAAlias)
    aliased_path = schemas.ProtoLogicalType(f'{__name__}:_MessageAAlias')
    other = schemas.LogicalType.from_typing(test_message.MessageB)
    self.assertEqual(lt, same)
    self.assertEqual(hash(lt), hash(same))
    self.assertEqual(lt, aliased)
    self.assertEqual(hash(lt), hash(aliased))
    self.assertEqual(lt, aliased_path)
    self.assertEqual(hash(lt), hash(aliased_path))
    self.assertNotEqual(lt, other)

  def test_proto_in_containers_and_registered_types(self):
    dc_schema = schemas.schema_from_element_type(_ProtoDataclass)
    self.assertEqual(
        dc_schema.fields[1].type.logical_type.urn, schemas.PROTO_URN)

    schema = schemas.schema_from_element_type(_ProtoRow)
    by_name = {f.name: f.type for f in schema.fields}
    self.assertEqual(by_name['msg'].logical_type.urn, schemas.PROTO_URN)
    self.assertTrue(by_name['opt_msg'].nullable)
    self.assertEqual(by_name['opt_msg'].logical_type.urn, schemas.PROTO_URN)
    self.assertEqual(
        by_name['msg_list'].array_type.element_type.logical_type.urn,
        schemas.PROTO_URN)
    self.assertEqual(
        by_name['msg_map'].map_type.value_type.logical_type.urn,
        schemas.PROTO_URN)
    tuple_schema = (
        by_name['msg_tuple'].logical_type.representation.row_type.schema)
    self.assertEqual(
        tuple_schema.fields[1].type.logical_type.urn, schemas.PROTO_URN)
    self.assertIn(
        schemas._SCHEMA_OPTION_STATIC_ENCODING,
        [opt.name for opt in tuple_schema.options])
    nested_fields = {
        f.name: f.type
        for f in by_name['nested'].row_type.schema.fields
    }
    self.assertEqual(nested_fields['msg'].logical_type.urn, schemas.PROTO_URN)
    self.assertEqual(
        nested_fields['nested_msg'].logical_type.urn, schemas.PROTO_URN)

  def test_named_tuple_from_schema_nested_proto_roundtrip(self):
    inner_schema = schema_pb2.Schema(
        id='proto-nested-rt-inner',
        fields=[
            schema_pb2.Field(
                name='msg', type=typing_to_runner_api(test_message.MessageA)),
        ])
    outer_schema = schema_pb2.Schema(
        id='proto-nested-rt-outer',
        fields=[
            schema_pb2.Field(
                name='nested',
                type=schema_pb2.FieldType(
                    row_type=schema_pb2.RowType(schema=inner_schema))),
        ])
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, inner_schema.id, None)
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, outer_schema.id, None)

    row_cls = named_tuple_from_schema(outer_schema)
    nested_cls = row_cls.__annotations__['nested']
    self.assertIs(nested_cls.__annotations__['msg'], test_message.MessageA)
    rt_ft = typing_to_runner_api(row_cls)
    rt_nested = rt_ft.row_type.schema.fields[0].type.row_type.schema
    self.assertEqual(
        rt_nested.fields[0].type.logical_type.urn, schemas.PROTO_URN)

  def test_proto_fallback_to_python_any(self):
    class LocalProto(proto_message.Message):
      DESCRIPTOR = test_message.MessageA.DESCRIPTOR

    class _ShadowProto(proto_message.Message):
      __module__ = test_message.MessageA.__module__
      DESCRIPTOR = test_message.MessageA.DESCRIPTOR

    class MainProto(proto_message.Message):
      __module__ = '__main__'
      DESCRIPTOR = test_message.MessageA.DESCRIPTOR

    main_mod = sys.modules['__main__']
    had_attr = hasattr(main_mod, 'MainProto')
    prev_attr = getattr(main_mod, 'MainProto', None)
    setattr(main_mod, 'MainProto', MainProto)
    if had_attr:
      self.addCleanup(setattr, main_mod, 'MainProto', prev_attr)
    else:
      self.addCleanup(delattr, main_mod, 'MainProto')

    fallback_types = [
        proto_message.Message,
        test_message.MessageWithMap.Field1Entry,
        beam_runner_api_pb2.ExecutableStagePayload.SideInputId,
        _AbstractProto,
        _FakeDescriptorProto,
        LocalProto,
        _ShadowProto,
        MainProto,
    ]
    for typ in fallback_types:
      with self.subTest(typ=typ):
        field_type = typing_to_runner_api(typ)
        self.assertEqual(field_type.logical_type.urn, schemas.PYTHON_ANY_URN)

  def test_optional_union_with_proto_falls_back_to_python_any(self):
    class _RowWithOptMsgA(NamedTuple):
      msg: Optional[test_message.MessageA]

    class _RowWithOptMsgB(NamedTuple):
      msg: Optional[test_message.MessageB]

    opt_a = typing_to_runner_api(Optional[test_message.MessageA])
    self.assertTrue(opt_a.nullable)
    self.assertEqual(opt_a.logical_type.urn, schemas.PROTO_URN)

    for typ in (
        Optional[Union[test_message.MessageA, test_message.MessageB]],
        Optional[Union[test_message.MessageA, str]],
    ):
      with self.subTest(typ=typ):
        ft = typing_to_runner_api(typ)
        self.assertTrue(ft.nullable)
        self.assertEqual(ft.logical_type.urn, schemas.PYTHON_ANY_URN)

    union_row = schemas.union_schema_type([_RowWithOptMsgA, _RowWithOptMsgB])
    union_ft = typing_to_runner_api(union_row).row_type.schema.fields[0].type
    self.assertTrue(union_ft.nullable)
    self.assertEqual(union_ft.logical_type.urn, schemas.PYTHON_ANY_URN)

  def test_custom_logical_type_takes_precedence(self):
    saved_registry = schemas.LogicalType._known_logical_types.copy()
    self.addCleanup(
        setattr, schemas.LogicalType, '_known_logical_types', saved_registry)
    schemas.LogicalType.register_logical_type(_CustomMessageALogicalType)
    ft = typing_to_runner_api(test_message.MessageA)
    self.assertEqual(ft.logical_type.urn, _CustomMessageALogicalType.urn())

  def test_schema_from_element_type_row_type_constraint(self):
    anon_rtc = row_type.RowTypeConstraint([('msg', test_message.MessageA)],
                                          user_type=None)
    anon_schema = schemas.schema_from_element_type(anon_rtc)
    self.assertEqual(
        anon_schema.fields[0].type.logical_type.urn, schemas.PROTO_URN)

    schema_id = 'test-rtc-preserves-schema-id'
    self.addCleanup(schemas.SCHEMA_REGISTRY.by_id.pop, schema_id, None)
    rtc = row_type.RowTypeConstraint.from_fields(
        [('msg', test_message.MessageA)], schema_id=schema_id)
    schema = schemas.schema_from_element_type(rtc)
    self.assertEqual(schema.id, schema_id)
    self.assertEqual(schema.fields[0].type.logical_type.urn, schemas.PROTO_URN)

  def test_security_hardening(self):
    def _string_lt(arg):
      return schema_pb2.LogicalType(
          urn=schemas.PROTO_URN,
          argument_type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
          argument=schema_pb2.FieldValue(
              atomic_value=schema_pb2.AtomicTypeValue(string=arg)))

    class MainProto(proto_message.Message):
      __module__ = '__main__'
      DESCRIPTOR = test_message.MessageA.DESCRIPTOR

    main_mod = sys.modules['__main__']
    had_attr = hasattr(main_mod, 'MainProto')
    prev_attr = getattr(main_mod, 'MainProto', None)
    setattr(main_mod, 'MainProto', MainProto)
    if had_attr:
      self.addCleanup(setattr, main_mod, 'MainProto', prev_attr)
    else:
      self.addCleanup(delattr, main_mod, 'MainProto')

    secret_val = 'super-secret-env-token'
    os.environ['BEAM_TEST_PROTO_SECRET'] = secret_val
    self.addCleanup(os.environ.pop, 'BEAM_TEST_PROTO_SECRET', None)
    with self.assertRaises(ValueError) as env_ctx:
      schemas.LogicalType.from_runner_api(_string_lt('os:environ'))
    self.assertNotIn(secret_val, str(env_ctx.exception))

    # Missing argument and non-STRING argument types (including row_type)
    with self.assertRaises(ValueError):
      schemas.LogicalType.from_runner_api(
          schema_pb2.LogicalType(urn=schemas.PROTO_URN))
    with self.assertRaisesRegex(ValueError, 'atomic_type=INT64'):
      schemas.LogicalType.from_runner_api(
          schema_pb2.LogicalType(
              urn=schemas.PROTO_URN,
              argument_type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64),
              argument=schema_pb2.FieldValue(
                  atomic_value=schema_pb2.AtomicTypeValue(int64=42))))
    with self.assertRaises(ValueError):
      schemas.LogicalType.from_runner_api(
          schema_pb2.LogicalType(
              urn=schemas.PROTO_URN,
              argument_type=schema_pb2.FieldType(
                  row_type=schema_pb2.RowType(
                      schema=schema_pb2.Schema(
                          fields=[
                              schema_pb2.Field(
                                  name='x',
                                  type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.STRING))
                          ])))))

    map_entry_cls = test_message.MessageWithMap.Field1Entry
    invalid_paths = [
        '',
        'no_colon',
        ':MessageA',
        'mod:',
        'a.b:.C',
        '.rel:Bar',
        'a:b:c',
        '__main__:MainProto',
        'os:__dict__',
        'os.__dict__:environ',
        'apache_beam.coders.proto2_coder_test_messages_pb2:MessageA.__class__',
        'apache_beam.coders.proto2_coder_test_messages_pb2:\u039cessageA',
        'no_such_module_xyz:Foo',
        'apache_beam.typehints.schemas:SchemaTranslation',
        'google.protobuf.message:Message',
        f'{map_entry_cls.__module__}:MessageWithMap.Field1Entry',
        f'{__name__}:_AbstractProto',
        f'{__name__}:_FakeDescriptorProto',
        f'{__name__}:_TRAP_NON_PROTO.boom',
    ]
    for bad_arg in invalid_paths:
      with self.subTest(bad_arg=bad_arg):
        with self.assertRaises(ValueError):
          schemas.LogicalType.from_runner_api(_string_lt(bad_arg))

    lt_a = schemas.LogicalType.from_typing(test_message.MessageA)
    with self.assertRaises(TypeError):
      lt_a.to_representation_type(test_message.MessageB(field1=True))

    lt_b = schemas.LogicalType.from_typing(test_message.MessageB)
    sensitive_text = 'sensitive-pii-payload'
    with self.assertRaises(TypeError) as type_ctx:
      lt_b.to_representation_type(test_message.MessageA(field1=sensitive_text))
    self.assertNotIn(sensitive_text, str(type_ctx.exception))


if __name__ == '__main__':
  unittest.main()
