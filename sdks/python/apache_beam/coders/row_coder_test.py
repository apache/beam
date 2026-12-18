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
# pytype: skip-file

import dataclasses
import logging
import typing
import unittest
from itertools import chain

import numpy as np
from google.protobuf import descriptor_pb2
from numpy.testing import assert_array_equal
from parameterized import parameterized

import apache_beam as beam
from apache_beam.coders import BytesCoder
from apache_beam.coders import FastPrimitivesCoder
from apache_beam.coders import IterableCoder
from apache_beam.coders import NullableCoder
from apache_beam.coders import RowCoder
from apache_beam.coders import StrUtf8Coder
from apache_beam.coders import coder_impl
from apache_beam.coders import proto2_coder_test_messages_pb2 as test_message
from apache_beam.coders.coders import DeterministicMapCoder
from apache_beam.coders.row_coder import LogicalTypeCoder
from apache_beam.coders.typecoders import registry as coders_registry
from apache_beam.internal import pickler
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options_context import scoped_pipeline_options
from apache_beam.portability.api import schema_pb2
from apache_beam.runners import pipeline_context
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.typehints import row_type
from apache_beam.typehints.schemas import _SCHEMA_OPTION_STATIC_ENCODING
from apache_beam.typehints.schemas import PROTO_URN
from apache_beam.typehints.schemas import PYTHON_ANY_URN
from apache_beam.typehints.schemas import SCHEMA_REGISTRY
from apache_beam.typehints.schemas import LogicalType
from apache_beam.typehints.schemas import _static_encoding_option_pb2
from apache_beam.typehints.schemas import named_tuple_from_schema
from apache_beam.typehints.schemas import schema_from_element_type
from apache_beam.typehints.schemas import typing_to_runner_api
from apache_beam.utils.timestamp import DateTime
from apache_beam.utils.timestamp import Timestamp

Person = typing.NamedTuple(
    "Person",
    [
        ("name", str),
        ("age", np.int32),
        ("address", typing.Optional[str]),
        ("aliases", list[str]),
        ("knows_javascript", bool),
        ("payload", typing.Optional[bytes]),
        ("custom_metadata", typing.Mapping[str, int]),
        ("favorite_time", Timestamp),
    ])

NullablePerson = typing.NamedTuple(
    "NullablePerson",
    [("name", typing.Optional[str]), ("age", np.int32),
     ("address", typing.Optional[str]), ("aliases", list[str]),
     ("knows_javascript", bool), ("payload", typing.Optional[bytes]),
     ("custom_metadata", typing.Mapping[str, int]),
     ("favorite_time", typing.Optional[Timestamp]),
     ("one_more_field", typing.Optional[str])])


@coders_registry.register_row
class People(typing.NamedTuple):
  primary: Person
  partner: typing.Optional[Person]


class NestedProtoRow(typing.NamedTuple):
  msg: test_message.MessageA


@coders_registry.register_row
class ProtoRow(typing.NamedTuple):
  label: str
  msg: test_message.MessageA
  opt_msg: typing.Optional[test_message.MessageA]
  nested_proto: descriptor_pb2.DescriptorProto.ExtensionRange
  map_proto: test_message.MessageWithMap
  msg_list: list[test_message.MessageA]
  opt_msg_list: list[typing.Optional[test_message.MessageA]]
  nested_row: NestedProtoRow


@coders_registry.register_row
class ProtoMapRow(typing.NamedTuple):
  msg_map: dict[str, test_message.MessageA]


@coders_registry.register_row
class ProtoTupleRow(typing.NamedTuple):
  pair: tuple[int, test_message.MessageA]


@coders_registry.register_row
@dataclasses.dataclass(frozen=True)
class ProtoDataclass:
  label: str
  msg: test_message.MessageA


class TupleListProtoRow(typing.NamedTuple):
  pair: tuple[int, list[test_message.MessageA]]


class TupleNestedProtoRow(typing.NamedTuple):
  pair: tuple[int, NestedProtoRow]


class VarTupleProtoRow(typing.NamedTuple):
  items: tuple[test_message.MessageA, ...]


coders_registry.register_row(Person)


class RowCoderTest(unittest.TestCase):
  JON_SNOW = Person(
      name="Jon Snow",
      age=np.int32(23),
      address=None,
      aliases=["crow", "wildling"],
      knows_javascript=False,
      payload=None,
      custom_metadata={},
      favorite_time=Timestamp.from_rfc3339('2016-03-18T23:22:59.123456Z'),
  )
  PEOPLE = [
      JON_SNOW,
      Person(
          "Daenerys Targaryen",
          np.int32(25),
          "Westeros",
          ["Mother of Dragons"],
          False,
          None,
          {"dragons": 3},
          Timestamp.from_rfc3339('1970-04-26T17:46:40Z'),
      ),
      Person(
          "Michael Bluth",
          np.int32(30),
          None, [],
          True,
          b"I've made a huge mistake", {},
          Timestamp.from_rfc3339('2020-08-12T15:51:00.032Z'))
  ]

  def test_row_accepts_trailing_zeros_truncated(self):
    expected_coder = RowCoder(
        typing_to_runner_api(NullablePerson).row_type.schema)
    person = NullablePerson(
        None,
        np.int32(25),
        "Westeros", ["Mother of Dragons"],
        False,
        None, {"dragons": 3},
        None,
        "NotNull")
    out = expected_coder.encode(person)
    # 9 fields, 1 null byte, field 0, 5, 7 are null
    new_payload = bytes([9, 1, 1 | 1 << 5 | 1 << 7]) + out[4:]
    new_value = expected_coder.decode(new_payload)
    self.assertEqual(person, new_value)

  def test_create_row_coder_from_named_tuple(self):
    expected_coder = RowCoder(typing_to_runner_api(Person).row_type.schema)
    real_coder = coders_registry.get_coder(Person)

    for test_case in self.PEOPLE:
      self.assertEqual(
          expected_coder.encode(test_case), real_coder.encode(test_case))

      self.assertEqual(
          test_case, real_coder.decode(real_coder.encode(test_case)))

  def test_create_row_coder_from_nested_named_tuple(self):
    expected_coder = RowCoder(typing_to_runner_api(People).row_type.schema)
    real_coder = coders_registry.get_coder(People)

    for primary in self.PEOPLE:
      for other in self.PEOPLE + [None]:
        test_case = People(primary=primary, partner=other)
        self.assertEqual(
            expected_coder.encode(test_case), real_coder.encode(test_case))

        self.assertEqual(
            test_case, real_coder.decode(real_coder.encode(test_case)))

  def test_create_row_coder_from_schema(self):
    schema = schema_pb2.Schema(
        id="person",
        fields=[
            schema_pb2.Field(
                name="name",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(
                name="age",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32)),
            schema_pb2.Field(
                name="address",
                type=schema_pb2.FieldType(
                    atomic_type=schema_pb2.STRING, nullable=True)),
            schema_pb2.Field(
                name="aliases",
                type=schema_pb2.FieldType(
                    array_type=schema_pb2.ArrayType(
                        element_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING)))),
            schema_pb2.Field(
                name="knows_javascript",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.BOOLEAN)),
            schema_pb2.Field(
                name="payload",
                type=schema_pb2.FieldType(
                    atomic_type=schema_pb2.BYTES, nullable=True)),
            schema_pb2.Field(
                name="custom_metadata",
                type=schema_pb2.FieldType(
                    map_type=schema_pb2.MapType(
                        key_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING),
                        value_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.INT64),
                    ))),
            schema_pb2.Field(
                name="favorite_time",
                type=schema_pb2.FieldType(
                    logical_type=schema_pb2.LogicalType(
                        urn="beam:logical_type:micros_instant:v1",
                        representation=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=schema_pb2.Schema(
                                    id="micros_instant",
                                    fields=[
                                        schema_pb2.Field(
                                            name="seconds",
                                            type=schema_pb2.FieldType(
                                                atomic_type=schema_pb2.INT64)),
                                        schema_pb2.Field(
                                            name="micros",
                                            type=schema_pb2.FieldType(
                                                atomic_type=schema_pb2.INT64)),
                                    ])))))),
        ])
    coder = RowCoder(schema)

    for test_case in self.PEOPLE:
      self.assertEqual(test_case, coder.decode(coder.encode(test_case)))

  def test_create_row_coder_from_schema_with_parameterized_timestamp(self):
    # Simulates schemas produced by the Java SDK's parameterized Timestamp
    # logical type. Subseconds field uses INT16 for
    # precision < 5 and INT32 otherwise.
    for precision, subseconds_type in [(3, schema_pb2.INT16),
                                       (4, schema_pb2.INT16),
                                       (5, schema_pb2.INT32),
                                       (6, schema_pb2.INT32),
                                       (9, schema_pb2.INT32)]:
      schema = schema_pb2.Schema(
          id="timestamp_precision_%d" % precision,
          fields=[
              schema_pb2.Field(
                  name="event_time",
                  type=schema_pb2.FieldType(
                      logical_type=schema_pb2.LogicalType(
                          urn="beam:logical_type:timestamp:v1",
                          representation=schema_pb2.FieldType(
                              row_type=schema_pb2.RowType(
                                  schema=schema_pb2.Schema(
                                      id="timestamp_repr_%d" % precision,
                                      fields=[
                                          schema_pb2.Field(
                                              name="seconds",
                                              type=schema_pb2.FieldType(
                                                  atomic_type=schema_pb2.INT64)
                                          ),
                                          schema_pb2.Field(
                                              name="subseconds",
                                              type=schema_pb2.FieldType(
                                                  atomic_type=subseconds_type)),
                                      ]))),
                          argument_type=schema_pb2.FieldType(
                              atomic_type=schema_pb2.INT32),
                          argument=schema_pb2.FieldValue(
                              atomic_value=schema_pb2.AtomicTypeValue(
                                  int32=precision))))),
          ])
      coder = RowCoder(schema)
      row = named_tuple_from_schema(schema)

      subseconds = 10**precision - 1
      for value in [
          Timestamp(seconds=1500000000,
                    subseconds=subseconds,
                    precision=precision),
          Timestamp(seconds=-2, subseconds=subseconds, precision=precision),
          Timestamp(seconds=1500000000, precision=precision),
      ]:
        test_case = row(event_time=value)
        decoded = coder.decode(coder.encode(test_case))
        self.assertEqual(test_case, decoded)
        self.assertEqual(decoded.event_time.precision(), precision)

  def test_java_datetime_bytes(self):
    # Bytes from the Java SDK's RowCoder for a SqlTypes.DATETIME field, read
    # with the schema that older SDKs send, minus the Java-serialized payload.
    # Its STRING "" argument means no precision, so digits finer than a
    # microsecond are kept.
    schema = schema_pb2.Schema(
        id="java_datetime",
        fields=[
            schema_pb2.Field(
                name="f_datetime",
                type=schema_pb2.FieldType(
                    logical_type=schema_pb2.LogicalType(
                        urn="beam:logical_type:datetime:v1",
                        representation=schema_pb2.FieldType(
                            row_type=schema_pb2.RowType(
                                schema=schema_pb2.Schema(
                                    id="java_datetime_repr",
                                    fields=[
                                        schema_pb2.Field(
                                            name="Date",
                                            type=schema_pb2.FieldType(
                                                atomic_type=schema_pb2.INT64)),
                                        schema_pb2.Field(
                                            name="Time",
                                            type=schema_pb2.FieldType(
                                                atomic_type=schema_pb2.INT64)),
                                    ]))),
                        argument_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING),
                        argument=schema_pb2.FieldValue(
                            atomic_value=schema_pb2.AtomicTypeValue(
                                string=''))))),
        ])
    coder = RowCoder(schema)
    for encoded, expected in [
        # 2020-08-13T14:14:14.123456
        (b'\x01\x00\x02\x00\xb7\x90\x01\x80\xcc\xc9\xbe\xd8\xd3\x0b',
         DateTime(18487, 51254123456, 6)),
        # 2020-08-13T14:14:14.123456789
        (b'\x01\x00\x02\x00\xb7\x90\x01\x95\xd2\xc9\xbe\xd8\xd3\x0b',
         DateTime(18487, 51254123456789, 9)),
        # 1969-12-31T23:59:59.999999
        (
            b'\x01\x00\x02\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01'
            b'\x98\xf8\xbb\x8a\xc9\xd2\x13',
            DateTime(-1, 86399999999, 6)),
        # 0001-01-01T00:00
        (b'\x01\x00\x02\x00\xc6\x8d\xd4\xff\xff\xff\xff\xff\xff\x01\x00',
         DateTime(-719162, 0, 6)),
        # +10000-01-01T00:00, past what datetime.datetime can hold
        (b'\x01\x00\x02\x00\xa1\x81\xb3\x01\x00', DateTime(2932897, 0, 6)),
    ]:
      decoded = coder.decode(encoded)
      self.assertEqual(decoded.f_datetime, expected)
      self.assertEqual(decoded.f_datetime.precision(), expected.precision())
      self.assertEqual(coder.encode(decoded), encoded)

  def test_row_coder_negative_varint(self):
    schema = schema_pb2.Schema(
        id="negative",
        fields=[
            schema_pb2.Field(
                name="i64",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64)),
            schema_pb2.Field(
                name="i32",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32))
        ])
    coder = RowCoder(schema)
    Negative = typing.NamedTuple(
        "Negative", [
            ("i64", np.int64),
            ("i32", np.int32),
        ])
    test_cases = [
        Negative(-1, -1023), Negative(-1023, -1), Negative(-2**63, -2**31)
    ]
    for test_case in test_cases:
      self.assertEqual(test_case, coder.decode(coder.encode(test_case)))

  def test_row_coder_underscore_field_name(self):
    # NamedTuple rejects a leading underscore, as in the CDC metadata column
    # _change_type.
    schema = schema_pb2.Schema(
        id="underscore_field_name",
        fields=[
            schema_pb2.Field(
                name="id",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT64)),
            schema_pb2.Field(
                name="_change_type",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
        ])
    coder = RowCoder(schema)
    row = named_tuple_from_schema(schema)(1, "INSERT")
    self.assertEqual(row, coder.decode(coder.encode(row)))
    self.assertEqual(row, pickler.loads(pickler.dumps(row)))
    self.assertEqual({"id": 1, "_change_type": "INSERT"}, row._asdict())

  @unittest.skip(
      "https://github.com/apache/beam/issues/19696 - Overflow behavior in "
      "VarIntCoder is currently inconsistent")
  def test_overflows(self):
    IntTester = typing.NamedTuple(
        'IntTester',
        [
            # TODO(https://github.com/apache/beam/issues/19815): Test int8 and
            # int16 here as well when those types are supported
            # ('i8', typing.Optional[np.int8]),
            # ('i16', typing.Optional[np.int16]),
            ('i32', typing.Optional[np.int32]),
            ('i64', typing.Optional[np.int64]),
        ])

    c = RowCoder.from_type_hint(IntTester, None)

    no_overflow = chain(
        (IntTester(i32=i, i64=None) for i in (-2**31, 2**31 - 1)),
        (IntTester(i32=None, i64=i) for i in (-2**63, 2**63 - 1)),
    )

    # Encode max/min ints to make sure they don't throw any error
    for case in no_overflow:
      c.encode(case)

    overflow = chain(
        (IntTester(i32=i, i64=None) for i in (-2**31 - 1, 2**31)),
        (IntTester(i32=None, i64=i) for i in (-2**63 - 1, 2**63)),
    )

    # Encode max+1/min-1 ints to make sure they DO throw an error
    # pylint: disable=cell-var-from-loop
    for case in overflow:
      self.assertRaises(OverflowError, lambda: c.encode(case))

  def test_none_in_non_nullable_field_throws(self):
    Test = typing.NamedTuple('Test', [('foo', str)])

    c = RowCoder.from_type_hint(Test, None)
    self.assertRaises(ValueError, lambda: c.encode(Test(foo=None)))

  def test_schema_remove_column(self):
    fields = [("field1", str), ("field2", str)]
    # new schema is missing one field that was in the old schema
    Old = typing.NamedTuple('Old', fields)
    New = typing.NamedTuple('New', fields[:-1])

    old_coder = RowCoder.from_type_hint(Old, None)
    new_coder = RowCoder.from_type_hint(New, None)

    self.assertEqual(
        New("foo"), new_coder.decode(old_coder.encode(Old("foo", "bar"))))

  def test_schema_add_column(self):
    fields = [("field1", str), ("field2", typing.Optional[str])]
    # new schema has one (optional) field that didn't exist in the old schema
    Old = typing.NamedTuple('Old', fields[:-1])
    New = typing.NamedTuple('New', fields)

    old_coder = RowCoder.from_type_hint(Old, None)
    new_coder = RowCoder.from_type_hint(New, None)

    self.assertEqual(
        New("bar", None), new_coder.decode(old_coder.encode(Old("bar"))))

  def test_schema_add_column_with_null_value(self):
    fields = [("field1", typing.Optional[str]), ("field2", str),
              ("field3", typing.Optional[str])]
    # new schema has one (optional) field that didn't exist in the old schema
    Old = typing.NamedTuple('Old', fields[:-1])
    New = typing.NamedTuple('New', fields)

    old_coder = RowCoder.from_type_hint(Old, None)
    new_coder = RowCoder.from_type_hint(New, None)

    self.assertEqual(
        New(None, "baz", None),
        new_coder.decode(old_coder.encode(Old(None, "baz"))))

  def test_row_coder_picklable(self):
    # occasionally coders can get pickled, RowCoder should be able to handle it
    coder = coders_registry.get_coder(Person)
    roundtripped = pickler.loads(pickler.dumps(coder))

    self.assertEqual(roundtripped, coder)

  def test_row_coder_in_pipeine(self):
    with TestPipeline() as p:
      res = (
          p
          | beam.Create(self.PEOPLE)
          | beam.Filter(lambda person: person.name == "Jon Snow"))
      assert_that(res, equal_to([self.JON_SNOW]))

  def test_row_coder_nested_struct(self):
    Pair = typing.NamedTuple('Pair', [('left', Person), ('right', Person)])

    value = Pair(self.PEOPLE[0], self.PEOPLE[1])
    coder = RowCoder(typing_to_runner_api(Pair).row_type.schema)

    self.assertEqual(value, coder.decode(coder.encode(value)))

  def test_encoding_position_reorder_fields(self):
    schema1 = schema_pb2.Schema(
        id="reorder_test_schema1",
        fields=[
            schema_pb2.Field(
                name="f_int32",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32),
            ),
            schema_pb2.Field(
                name="f_str",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            ),
        ])
    schema2 = schema_pb2.Schema(
        id="reorder_test_schema2",
        encoding_positions_set=True,
        fields=[
            schema_pb2.Field(
                name="f_str",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
                encoding_position=1,
            ),
            schema_pb2.Field(
                name="f_int32",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32),
                encoding_position=0,
            ),
        ])

    RowSchema1 = named_tuple_from_schema(schema1)
    RowSchema2 = named_tuple_from_schema(schema2)
    roundtripped = RowCoder(schema2).decode(
        RowCoder(schema1).encode(RowSchema1(42, "Hello World!")))

    self.assertEqual(RowSchema2(f_int32=42, f_str="Hello World!"), roundtripped)

  def test_encoding_position_add_fields_and_reorder(self):
    old_schema = schema_pb2.Schema(
        id="add_test_old",
        fields=[
            schema_pb2.Field(
                name="f_int32",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32),
            ),
            schema_pb2.Field(
                name="f_str",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
            ),
        ])
    new_schema = schema_pb2.Schema(
        encoding_positions_set=True,
        id="add_test_new",
        fields=[
            schema_pb2.Field(
                name="f_new_str",
                type=schema_pb2.FieldType(
                    atomic_type=schema_pb2.STRING, nullable=True),
                encoding_position=2,
            ),
            schema_pb2.Field(
                name="f_int32",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32),
                encoding_position=0,
            ),
            schema_pb2.Field(
                name="f_str",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING),
                encoding_position=1,
            ),
        ])

    Old = named_tuple_from_schema(old_schema)
    New = named_tuple_from_schema(new_schema)
    roundtripped = RowCoder(new_schema).decode(
        RowCoder(old_schema).encode(Old(42, "Hello World!")))

    self.assertEqual(
        New(f_new_str=None, f_int32=42, f_str="Hello World!"), roundtripped)

  def test_row_coder_fail_early_bad_schema(self):
    schema_proto = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name="type_with_no_typeinfo", type=schema_pb2.FieldType())
        ],
        id='bad-schema')

    # Should raise an exception referencing the problem field
    self.assertRaisesRegex(
        ValueError, "type_with_no_typeinfo", lambda: RowCoder(schema_proto))

  def test_batch_encode_decode(self):
    coder = RowCoder(typing_to_runner_api(Person).row_type.schema).get_impl()
    seq_out = coder_impl.create_OutputStream()
    for person in self.PEOPLE:
      coder.encode_to_stream(person, seq_out, False)

    batch_out = coder_impl.create_OutputStream()
    columnar = {
        field: np.array([getattr(person, field) for person in self.PEOPLE],
                        ndmin=1,
                        dtype=object)
        for field in Person._fields
    }
    coder.encode_batch_to_stream(columnar, batch_out)
    if seq_out.get() != batch_out.get():
      a, b = seq_out.get(), batch_out.get()
      N = 25
      for k in range(0, max(len(a), len(b)), N):
        print(k, a[k:k + N] == b[k:k + N])
        print(a[k:k + N])
        print(b[k:k + N])
    self.assertEqual(seq_out.get(), batch_out.get())

    for size in [len(self.PEOPLE) - 1, len(self.PEOPLE), len(self.PEOPLE) + 1]:
      dest = {
          field: np.ndarray((size, ), dtype=a.dtype)
          for field, a in columnar.items()
      }
      n = min(size, len(self.PEOPLE))
      self.assertEqual(
          n,
          coder.decode_batch_from_stream(
              dest, coder_impl.create_InputStream(seq_out.get())))
      for field, a in columnar.items():
        assert_array_equal(a[:n], dest[field][:n])

  def test_row_coder_with_tuples(self):
    class TupleRecord(typing.NamedTuple):
      key: str
      fixed_tuple: tuple[str, int]
      var_tuple: tuple[int, ...]
      homo_tuple: tuple[str, str]

    coder = RowCoder(typing_to_runner_api(TupleRecord).row_type.schema)
    record = TupleRecord("k1", ("hello", 42), (1, 2, 3), ("a", "b"))
    encoded = coder.encode(record)
    decoded = coder.decode(encoded)

    self.assertEqual(record, decoded)
    self.assertIsInstance(decoded.fixed_tuple, tuple)
    self.assertIsInstance(decoded.var_tuple, tuple)
    self.assertIsInstance(decoded.homo_tuple, tuple)
    # Verify hashability as dict keys
    d = {decoded.homo_tuple: "val1", decoded.fixed_tuple: "val2"}
    self.assertEqual(d[("a", "b")], "val1")
    self.assertEqual(d[("hello", 42)], "val2")
    # Verify length mismatch raises ValueError instead of silent truncation
    with self.assertRaises(ValueError):
      coder.encode(
          TupleRecord("k1", ("hello", 42, "extra"), (1, 2, 3), ("a", "b")))
    with self.assertRaises(ValueError):
      coder.encode(TupleRecord("k1", ("hello", ), (1, 2, 3), ("a", "b")))

  def test_static_encoding(self):
    schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name="f_int32",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.INT32)),
            schema_pb2.Field(
                name="f_string",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
        ],
        options=[_static_encoding_option_pb2()])
    RowType = named_tuple_from_schema(schema)
    row = RowType(f_int32=42, f_string="hello world!")
    coder = RowCoder(schema)
    encoded = coder.encode(row)
    # VarInt(42) = 1 byte, String("hello world!") = 1 byte len + 12 chars = 13 bytes.
    # Total = 14 bytes (0 envelope overhead, matching TupleCoder)
    self.assertEqual(14, len(encoded))
    self.assertEqual(row, coder.decode(encoded))

  def _assert_proto_component(self, component, proto_cls):
    self.assertIsInstance(component, LogicalTypeCoder)
    self.assertEqual(component.logical_type, LogicalType.from_typing(proto_cls))
    self.assertEqual(component.representation_coder, BytesCoder())

  def test_row_coder_proto_components_and_roundtrip(self):
    schema = schema_from_element_type(ProtoRow)
    coder = RowCoder(schema)
    by_name = dict(zip((f.name for f in schema.fields), coder.components))

    self._assert_proto_component(by_name["msg"], test_message.MessageA)
    self._assert_proto_component(by_name["opt_msg"], test_message.MessageA)
    self._assert_proto_component(
        by_name["nested_proto"], descriptor_pb2.DescriptorProto.ExtensionRange)
    self._assert_proto_component(
        by_name["map_proto"], test_message.MessageWithMap)
    self.assertIsInstance(by_name["msg_list"], IterableCoder)
    self._assert_proto_component(
        by_name["msg_list"].value_coder(), test_message.MessageA)
    self.assertIsInstance(by_name["opt_msg_list"], IterableCoder)
    self.assertIsInstance(by_name["opt_msg_list"].value_coder(), NullableCoder)
    self._assert_proto_component(
        by_name["opt_msg_list"].value_coder()._value_coder,
        test_message.MessageA)
    self._assert_proto_component(
        by_name["nested_row"].components[0], test_message.MessageA)
    self.assertTrue(coder.is_deterministic())
    self.assertIs(coder.as_deterministic_coder("test_step"), coder)

    msg = test_message.MessageA(
        field1="hello", field2=[test_message.MessageB(field1=True)])
    msg2 = test_message.MessageA(field1="world")
    empty_msg = test_message.MessageA()
    self.assertEqual(empty_msg.SerializeToString(), b"")
    nested_proto = descriptor_pb2.DescriptorProto.ExtensionRange(
        start=100, end=200)
    map_proto = test_message.MessageWithMap()
    map_proto.field1["a"].CopyFrom(msg)
    map_proto.field1["b"].CopyFrom(msg2)

    for opt_msg in [msg, empty_msg, None]:
      row = ProtoRow(
          label="test",
          msg=msg,
          opt_msg=opt_msg,
          nested_proto=nested_proto,
          map_proto=map_proto,
          msg_list=[msg],
          opt_msg_list=[msg, empty_msg, None],
          nested_row=NestedProtoRow(msg=msg))
      decoded = coder.decode(coder.encode(row))
      self.assertEqual(row, decoded)
      if opt_msg is not None:
        self.assertIsNotNone(decoded.opt_msg)
      else:
        self.assertIsNone(decoded.opt_msg)
      self.assertIsNotNone(decoded.opt_msg_list[1])
      self.assertIsNone(decoded.opt_msg_list[2])

    dc_row = ProtoDataclass(label="dc", msg=msg)
    dc_coder = coders_registry.get_coder(ProtoDataclass)
    self._assert_proto_component(dc_coder.components[1], test_message.MessageA)
    self.assertTrue(dc_coder.is_deterministic())
    self.assertEqual(dc_row, dc_coder.decode(dc_coder.encode(dc_row)))

    map_row = ProtoMapRow(msg_map={"a": msg})
    map_coder = RowCoder(schema_from_element_type(ProtoMapRow))
    det_map_coder = map_coder.as_deterministic_coder("test_step")
    self.assertTrue(det_map_coder.is_deterministic())
    self.assertIsInstance(det_map_coder.components[0], DeterministicMapCoder)
    self.assertEqual(det_map_coder.components[0]._key_coder, StrUtf8Coder())
    self._assert_proto_component(
        det_map_coder.components[0]._value_coder, test_message.MessageA)
    self.assertEqual(map_row, map_coder.decode(map_coder.encode(map_row)))
    self.assertEqual(
        map_row, det_map_coder.decode(det_map_coder.encode(map_row)))
    self.assertEqual(
        det_map_coder.encode(ProtoMapRow(msg_map={
            "a": msg, "b": msg2
        })),
        det_map_coder.encode(ProtoMapRow(msg_map={
            "b": msg2, "a": msg
        })))

  def test_row_coder_proto_pickle_and_runner_api_roundtrip(self):
    coder = RowCoder(schema_from_element_type(ProtoRow))

    unpickled = pickler.loads(pickler.dumps(coder))
    self.assertEqual(coder, unpickled)
    self.assertTrue(unpickled.is_deterministic())

    ctx = pipeline_context.PipelineContext()
    _, payload, components = coder.to_runner_api_parameter(ctx)
    rt_coder = RowCoder.from_runner_api_parameter(payload, components, ctx)
    self.assertEqual(coder, rt_coder)
    self.assertTrue(rt_coder.is_deterministic())

  def test_row_coder_proto_groupbykey(self):
    msg = test_message.MessageA(
        field1="hello", field2=[test_message.MessageB(field1=True)])
    msg2 = test_message.MessageA(field1="world")
    nested_proto = descriptor_pb2.DescriptorProto.ExtensionRange(
        start=100, end=200)
    map_proto_ab = test_message.MessageWithMap()
    map_proto_ab.field1["a"].CopyFrom(msg)
    map_proto_ab.field1["b"].CopyFrom(msg2)
    map_proto_ba = test_message.MessageWithMap()
    map_proto_ba.field1["b"].CopyFrom(msg2)
    map_proto_ba.field1["a"].CopyFrom(msg)

    key_ab = ProtoRow(
        label="gbk",
        msg=msg,
        opt_msg=None,
        nested_proto=nested_proto,
        map_proto=map_proto_ab,
        msg_list=[msg],
        opt_msg_list=[msg, None],
        nested_row=NestedProtoRow(msg=msg))
    key_ba = ProtoRow(
        label="gbk",
        msg=msg,
        opt_msg=None,
        nested_proto=nested_proto,
        map_proto=map_proto_ba,
        msg_list=[msg],
        opt_msg_list=[msg, None],
        nested_row=NestedProtoRow(msg=msg))
    with TestPipeline() as p:
      proto_res = (
          p
          | "CreateProto" >> beam.Create([(key_ab, 1),
                                          (key_ba, 2)]).with_output_types(
                                              tuple[ProtoRow, int])
          | "GBKProto" >> beam.GroupByKey()
          | "SortProto" >> beam.Map(lambda kv: (kv[0], sorted(kv[1]))))
      assert_that(proto_res, equal_to([(key_ab, [1, 2])]), label="AssertProto")

  def test_none_in_non_optional_proto_field_throws(self):
    class RequiredProtoRow(typing.NamedTuple):
      msg: test_message.MessageA

    with scoped_pipeline_options(
        PipelineOptions(update_compatibility_version="2.79.0")):
      compat_coder = RowCoder.from_type_hint(RequiredProtoRow, None)
      self.assertEqual(
          RequiredProtoRow(msg=None),
          compat_coder.decode(compat_coder.encode(RequiredProtoRow(msg=None))))

    default_coder = RowCoder.from_type_hint(RequiredProtoRow, None)
    with self.assertRaises(ValueError):
      default_coder.encode(RequiredProtoRow(msg=None))

  def test_row_coder_optional_union_with_proto(self):
    class OptionalUnionProtoRow(typing.NamedTuple):
      proto_union: typing.Optional[typing.Union[test_message.MessageA,
                                                test_message.MessageB]]
      mixed_union: typing.Optional[typing.Union[test_message.MessageA, str]]

    schema = schema_from_element_type(OptionalUnionProtoRow)
    for field in schema.fields:
      self.assertEqual(field.type.logical_type.urn, PYTHON_ANY_URN)

    coder = RowCoder.from_type_hint(OptionalUnionProtoRow, None)
    for row in [
        OptionalUnionProtoRow(proto_union=test_message.MessageA(),
                              mixed_union=test_message.MessageA()),
        OptionalUnionProtoRow(proto_union=test_message.MessageB(field1=True),
                              mixed_union="hello"),
        OptionalUnionProtoRow(proto_union=None, mixed_union=None),
    ]:
      self.assertEqual(row, coder.decode(coder.encode(row)))

  def test_row_coder_proto_compat_prior_to_2_80(self):
    def _explicit_any_ft():
      return schema_pb2.FieldType(
          nullable=True,
          logical_type=schema_pb2.LogicalType(
              urn=PYTHON_ANY_URN,
              representation=schema_pb2.FieldType(
                  nullable=False,
                  row_type=schema_pb2.RowType(
                      schema=schema_pb2.Schema(
                          fields=[
                              schema_pb2.Field(
                                  name="_pythonsdk_any_type_byte",
                                  type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.BYTE,
                                      nullable=False)),
                              schema_pb2.Field(
                                  name="payload",
                                  type=schema_pb2.FieldType(
                                      atomic_type=schema_pb2.BYTES,
                                      nullable=False)),
                          ],
                          options=[_static_encoding_option_pb2()])))))

    msg = test_message.MessageA(field1="world")
    nested_proto = descriptor_pb2.DescriptorProto.ExtensionRange(
        start=100, end=200)
    map_proto = test_message.MessageWithMap()
    map_proto.field1["k"].CopyFrom(msg)
    row = ProtoRow(
        label="compat",
        msg=msg,
        opt_msg=None,
        nested_proto=nested_proto,
        map_proto=map_proto,
        msg_list=[msg],
        opt_msg_list=[msg, None],
        nested_row=NestedProtoRow(msg=msg))

    explicit_nested = schema_pb2.Schema(
        id="explicit-279-nested-row",
        fields=[schema_pb2.Field(name="msg", type=_explicit_any_ft())])
    explicit_2_79_schema = schema_pb2.Schema(
        id="explicit-279-proto-row",
        fields=[
            schema_pb2.Field(
                name="label",
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(name="msg", type=_explicit_any_ft()),
            schema_pb2.Field(name="opt_msg", type=_explicit_any_ft()),
            schema_pb2.Field(name="nested_proto", type=_explicit_any_ft()),
            schema_pb2.Field(name="map_proto", type=_explicit_any_ft()),
            schema_pb2.Field(
                name="msg_list",
                type=schema_pb2.FieldType(
                    array_type=schema_pb2.ArrayType(
                        element_type=_explicit_any_ft()))),
            schema_pb2.Field(
                name="opt_msg_list",
                type=schema_pb2.FieldType(
                    array_type=schema_pb2.ArrayType(
                        element_type=_explicit_any_ft()))),
            schema_pb2.Field(
                name="nested_row",
                type=schema_pb2.FieldType(
                    row_type=schema_pb2.RowType(schema=explicit_nested))),
        ])
    self.addCleanup(SCHEMA_REGISTRY.by_id.pop, explicit_nested.id, None)
    self.addCleanup(SCHEMA_REGISTRY.by_id.pop, explicit_2_79_schema.id, None)
    explicit_bytes = RowCoder(explicit_2_79_schema).encode(row)

    rtc = row_type.RowTypeConstraint.from_fields([
        ("msg", test_message.MessageA)
    ])
    self.addCleanup(SCHEMA_REGISTRY.by_id.pop, rtc.schema_id, None)
    rtc_unpickled = pickler.loads(pickler.dumps(rtc))
    rtc_explicit = row_type.RowTypeConstraint.from_fields(
        [("msg", test_message.MessageA)], schema_id="explicit-compat-proto-row")
    self.addCleanup(
        SCHEMA_REGISTRY.by_id.pop, "explicit-compat-proto-row", None)
    rtc_user = row_type.RowTypeConstraint.from_user_type(ProtoRow)

    iter_schema = schema_pb2.Schema(
        id="iter-proto-compat-schema",
        fields=[
            schema_pb2.Field(
                name="items",
                type=schema_pb2.FieldType(
                    iterable_type=schema_pb2.IterableType(
                        element_type=typing_to_runner_api(
                            test_message.MessageA)))),
        ])
    self.addCleanup(SCHEMA_REGISTRY.by_id.pop, iter_schema.id, None)
    iter_row_cls = named_tuple_from_schema(iter_schema)

    with scoped_pipeline_options(
        PipelineOptions(update_compatibility_version="2.79.0")):
      coder = coders_registry.get_coder(ProtoRow)
      by_name = dict(
          zip((f.name for f in coder.schema.fields), coder.components))
      self.assertEqual(
          coder.schema.fields[1].type.logical_type.urn, PYTHON_ANY_URN)
      self.assertIsInstance(by_name["msg"], FastPrimitivesCoder)
      self.assertIsInstance(by_name["map_proto"], FastPrimitivesCoder)
      self.assertEqual(
          by_name["msg_list"],
          IterableCoder(NullableCoder(FastPrimitivesCoder())))
      self.assertEqual(coder.decode(explicit_bytes), row)
      self.assertEqual(coder.encode(row), explicit_bytes)

      dc_row = ProtoDataclass(label="dc", msg=msg)
      dc_coder = coders_registry.get_coder(ProtoDataclass)
      self.assertEqual(
          dc_coder.schema.fields[1].type.logical_type.urn, PYTHON_ANY_URN)
      self.assertEqual(dc_coder.decode(dc_coder.encode(dc_row)), dc_row)

      map_row = ProtoMapRow(msg_map={"a": msg, "b": None})
      map_coder = coders_registry.get_coder(ProtoMapRow)
      self.assertEqual(
          map_coder.schema.fields[0].type.map_type.value_type.logical_type.urn,
          PYTHON_ANY_URN)
      self.assertEqual(map_coder.decode(map_coder.encode(map_row)), map_row)

      tuple_coder = coders_registry.get_coder(ProtoTupleRow)
      tuple_schema = (
          tuple_coder.schema.fields[0].type.logical_type.representation.
          row_type.schema)
      self.assertEqual(
          tuple_schema.fields[1].type.logical_type.urn, PYTHON_ANY_URN)
      self.assertNotIn(
          _SCHEMA_OPTION_STATIC_ENCODING,
          [opt.name for opt in tuple_schema.options])
      for pair in [(7, msg), (7, None)]:
        tuple_row = ProtoTupleRow(pair=pair)
        self.assertEqual(
            tuple_coder.decode(tuple_coder.encode(tuple_row)), tuple_row)

      for tuple_cls, sample, get_inner_urn in [
          (TupleListProtoRow,
           TupleListProtoRow(pair=(7, [msg, None])),
           lambda s: s.fields[1].type.array_type.element_type.logical_type.urn),
          (TupleNestedProtoRow,
           TupleNestedProtoRow(pair=(7, NestedProtoRow(msg=msg))),
           lambda s: s.fields[1].type.row_type.schema.fields[0].type.
           logical_type.urn),
      ]:
        t_coder = RowCoder.from_type_hint(tuple_cls, None)
        t_schema = (
            t_coder.schema.fields[0].type.logical_type.representation.row_type.
            schema)
        self.assertIn(
            _SCHEMA_OPTION_STATIC_ENCODING,
            [opt.name for opt in t_schema.options])
        self.assertEqual(get_inner_urn(t_schema), PYTHON_ANY_URN)
        self.assertEqual(t_coder.decode(t_coder.encode(sample)), sample)

      var_tuple_coder = RowCoder.from_type_hint(VarTupleProtoRow, None)
      self.assertEqual(
          var_tuple_coder.schema.fields[0].type.logical_type.representation.
          array_type.element_type.logical_type.urn,
          PYTHON_ANY_URN)
      for items in [(msg, msg), (None, )]:
        var_row = VarTupleProtoRow(items=items)
        self.assertEqual(
            var_tuple_coder.decode(var_tuple_coder.encode(var_row)), var_row)

      iter_coder = RowCoder.from_type_hint(iter_row_cls, None)
      self.assertEqual(
          iter_coder.schema.fields[0].type.iterable_type.element_type.
          logical_type.urn,
          PYTHON_ANY_URN)
      iter_row = iter_row_cls(items=[msg, None])
      self.assertEqual(iter_coder.decode(iter_coder.encode(iter_row)), iter_row)

      rtc_user_coder = coders_registry.get_coder(rtc_user)
      self.assertEqual(rtc_user_coder.schema.id, rtc_user.schema_id)
      self.assertEqual(
          rtc_user_coder.schema.fields[1].type.logical_type.urn, PYTHON_ANY_URN)
      decoded_user = rtc_user_coder.decode(rtc_user_coder.encode(row))
      self.assertIs(type(decoded_user), ProtoRow)
      self.assertTrue(rtc_user.type_check(decoded_user))
      self.assertEqual(decoded_user, row)

      for constraint in (rtc, rtc_unpickled, rtc_explicit):
        rtc_coder = coders_registry.get_coder(constraint)
        self.assertEqual(rtc_coder.schema.id, constraint.schema_id)
        self.assertEqual(
            rtc_coder.schema.fields[0].type.logical_type.urn, PYTHON_ANY_URN)
        decoded = rtc_coder.decode(rtc_coder.encode(constraint(msg)))
        self.assertIs(type(decoded), constraint.user_type)
        self.assertTrue(constraint.type_check(decoded))
        self.assertEqual(decoded.msg, msg)

      with TestPipeline(options=PipelineOptions(
          update_compatibility_version="2.79.0")) as p:
        by_val = (
            p
            | "CreateVal" >> beam.Create([("k", row)]).with_output_types(
                tuple[str, ProtoRow])
            | "GBKVal" >> beam.GroupByKey()
            | "CollectVal" >> beam.Map(lambda kv: (kv[0], list(kv[1]))))
        assert_that(by_val, equal_to([("k", [row])]), label="AssertVal")

        by_key = (
            p
            | "CreateKey" >> beam.Create([(row, "v")]).with_output_types(
                tuple[ProtoRow, str])
            | "GBKKey" >> beam.GroupByKey()
            | "CollectKey" >> beam.Map(lambda kv: (kv[0], list(kv[1]))))
        assert_that(by_key, equal_to([(row, ["v"])]), label="AssertKey")

      # Canonical schemas remain PROTO_URN even inside the 2.79.0 scope.
      for typ in (ProtoRow, NestedProtoRow, rtc, rtc_explicit):
        canonical_schema = schema_from_element_type(typ)
        proto_field = (
            canonical_schema.fields[1]
            if typ is ProtoRow else canonical_schema.fields[0])
        self.assertEqual(proto_field.type.logical_type.urn, PROTO_URN)
      canonical_tuple_schema = (
          schema_from_element_type(ProtoTupleRow).fields[0].type.logical_type.
          representation.row_type.schema)
      self.assertEqual(
          canonical_tuple_schema.fields[1].type.logical_type.urn, PROTO_URN)
      self.assertIn(
          _SCHEMA_OPTION_STATIC_ENCODING,
          [opt.name for opt in canonical_tuple_schema.options])

    # Non-optional tuple proto raises ValueError in 2.80.0+.
    with scoped_pipeline_options(
        PipelineOptions(update_compatibility_version="2.80.0")):
      with self.assertRaises(ValueError):
        coders_registry.get_coder(ProtoTupleRow).encode(
            ProtoTupleRow(pair=(7, None)))

  def test_row_coder_proto_compat_does_not_poison_schema_cache(self):
    for field_name in ("msg", "unregistered_proto_field"):
      fields = [(field_name, test_message.MessageA)]
      anon_rtc = row_type.RowTypeConstraint(fields, user_type=None)
      with scoped_pipeline_options(
          PipelineOptions(update_compatibility_version="2.79.0")):
        compat_coder = coders_registry.get_coder(anon_rtc)
        self.addCleanup(SCHEMA_REGISTRY.by_id.pop, compat_coder.schema.id, None)
        self.assertEqual(
            compat_coder.schema.fields[0].type.logical_type.urn, PYTHON_ANY_URN)

      for compat_version in (None, "2.80.0"):
        with scoped_pipeline_options(
            PipelineOptions(update_compatibility_version=compat_version)):
          canonical_rtc = row_type.RowTypeConstraint.from_fields(fields)
          self.addCleanup(
              SCHEMA_REGISTRY.by_id.pop, canonical_rtc.schema_id, None)
          self.assertNotEqual(compat_coder.schema.id, canonical_rtc.schema_id)
          self.assertEqual(
              schema_from_element_type(
                  canonical_rtc).fields[0].type.logical_type.urn,
              PROTO_URN)
          self.assertEqual(
              coders_registry.get_coder(
                  canonical_rtc).schema.fields[0].type.logical_type.urn,
              PROTO_URN)

  @parameterized.expand([
      ("2.80.0", ),
      (None, ),
  ])
  def test_row_coder_proto_compat_2_80_and_default(self, compat_version):
    msg = test_message.MessageA(field1="world")
    map_row = ProtoMapRow(msg_map={"x": msg})
    tuple_row = ProtoTupleRow(pair=(7, msg))
    dc_row = ProtoDataclass(label="dc", msg=msg)

    with scoped_pipeline_options(
        PipelineOptions(update_compatibility_version=compat_version)):
      row_coder = coders_registry.get_coder(ProtoRow)
      self.assertEqual(
          row_coder.schema.fields[1].type.logical_type.urn, PROTO_URN)
      self._assert_proto_component(
          row_coder.components[1], test_message.MessageA)

      map_coder = coders_registry.get_coder(ProtoMapRow)
      self.assertEqual(
          map_coder.schema.fields[0].type.map_type.value_type.logical_type.urn,
          PROTO_URN)
      self.assertEqual(map_coder.decode(map_coder.encode(map_row)), map_row)

      tuple_coder = coders_registry.get_coder(ProtoTupleRow)
      tuple_schema = (
          tuple_coder.schema.fields[0].type.logical_type.representation.
          row_type.schema)
      self.assertEqual(tuple_schema.fields[1].type.logical_type.urn, PROTO_URN)
      self.assertIn(
          _SCHEMA_OPTION_STATIC_ENCODING,
          [opt.name for opt in tuple_schema.options])
      self.assertEqual(
          tuple_coder.decode(tuple_coder.encode(tuple_row)), tuple_row)

      dc_coder = coders_registry.get_coder(ProtoDataclass)
      self.assertEqual(
          dc_coder.schema.fields[1].type.logical_type.urn, PROTO_URN)
      self.assertEqual(dc_coder.decode(dc_coder.encode(dc_row)), dc_row)


if __name__ == "__main__":
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
