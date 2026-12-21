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

""" Support for mapping python types to proto Schemas and back again.

Imposes a mapping between common Python types and Beam portable schemas
(https://s.apache.org/beam-schemas)::

  Python                Schema
  np.int8       <-----> BYTE
  np.int16      <-----> INT16
  np.int32      <-----> INT32
  np.int64      <-----> INT64
  int           ------> INT64
  np.float32    <-----> FLOAT
  np.float64    <-----> DOUBLE
  float         ------> DOUBLE
  bool          <-----> BOOLEAN
  str           <-----> STRING
  bytes         <-----> BYTES
  Buffer        ------> BYTES
  Timestamp     <-----> LogicalType(urn="beam:logical_type:micros_instant:v1")
  DateTime      <-----> LogicalType(urn="beam:logical_type:datetime:v1")
  datetime.date <-----> LogicalType(urn="beam:logical_type:date:v1")
  datetime.time <-----> LogicalType(urn="beam:logical_type:time:v1")
  Decimal       <-----> LogicalType(urn="beam:logical_type:fixed_decimal:v1")
  tuple[T, ...] <-----> LogicalType(urn="beam:logical_type:var_tuple:v1")
  tuple[T1, T2] <-----> LogicalType(urn="beam:logical_type:fixed_tuple:v1")
  protobuf.Message subclass (concrete, importable)
                <-----> LogicalType(urn="beam:logical_type:pythonsdk_proto:v1")
  Mapping       <-----> MapType
  Sequence      <-----> ArrayType
  NamedTuple    <-----> RowType
  beam.Row      ------> RowType

One direction mapping of Python types from Beam portable schemas::

  bytes
    <------ LogicalType(urn="beam:logical_type:fixed_bytes:v1")
    <------ LogicalType(urn="beam:logical_type:var_bytes:v1")
    <------ LogicalType(urn="beam:logical_type:geometry:v1")
    <------ LogicalType(urn="beam:logical_type:geography:v1")
  str
    <------ LogicalType(urn="beam:logical_type:fixed_char:v1")
    <------ LogicalType(urn="beam:logical_type:var_char:v1")
  Timestamp
    <------ LogicalType(urn="beam:logical_type:millis_instant:v1")

Note that some of these mappings are provided as conveniences,
but they are lossy and will not survive a roundtrip from python to Beam schemas
and back. For example, the Python type :code:`int` will map to :code:`INT64` in
Beam schemas but converting that back to a Python type will yield
:code:`np.int64`.

:code:`nullable=True` on a Beam :code:`FieldType` is represented in Python by
wrapping the type in :code:`Optional`.

This module is intended for internal use only. Nothing defined here provides
any backwards-compatibility guarantee.
"""

# pytype: skip-file

# ruff: noqa: UP006
import dataclasses
import datetime
import decimal
import importlib
import logging
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Any
from typing import Generic
from typing import NamedTuple
from typing import Optional
from typing import TypeVar
from typing import Union

import numpy as np
from google.protobuf import descriptor as proto_descriptor
from google.protobuf import text_format

from apache_beam.portability import common_urns
from apache_beam.portability.api import schema_pb2
from apache_beam.typehints import row_type
from apache_beam.typehints import typehints
from apache_beam.typehints.native_type_compatibility import _get_args
from apache_beam.typehints.native_type_compatibility import _match_is_exactly_mapping
from apache_beam.typehints.native_type_compatibility import _match_is_optional
from apache_beam.typehints.native_type_compatibility import _safe_issubclass
from apache_beam.typehints.native_type_compatibility import convert_to_python_type
from apache_beam.typehints.native_type_compatibility import extract_optional_type
from apache_beam.typehints.native_type_compatibility import match_dataclass_for_row
from apache_beam.typehints.native_type_compatibility import match_is_named_tuple
from apache_beam.typehints.schema_registry import SCHEMA_REGISTRY
from apache_beam.typehints.schema_registry import SchemaTypeRegistry
from apache_beam.utils import proto_utils
from apache_beam.utils.python_callable import PythonCallableWithSource
from apache_beam.utils.timestamp import DateTime
from apache_beam.utils.timestamp import Timestamp

# Simplify to collections.abc implementation once Python 3.11 is deprecated.
try:
  from collections.abc import Buffer
except ImportError:
  from typing_extensions import Buffer

PYTHON_ANY_URN = "beam:logical:pythonsdk_any:v1"
_PYTHON_ANY_FIELD_TYPE_BYTE = "_pythonsdk_any_type_byte"
_PYTHON_ANY_FIELD_PAYLOAD = "payload"
_SCHEMA_OPTION_STATIC_ENCODING = "beam:option:row:static_encoding"
FIXED_TUPLE_URN = "beam:logical_type:fixed_tuple:v1"
VAR_TUPLE_URN = "beam:logical_type:var_tuple:v1"
PROTO_URN = "beam:logical_type:pythonsdk_proto:v1"

# Bi-directional mappings
_PRIMITIVES = (
    (np.int8, schema_pb2.BYTE),
    (np.int16, schema_pb2.INT16),
    (np.int32, schema_pb2.INT32),
    (np.int64, schema_pb2.INT64),
    (np.float32, schema_pb2.FLOAT),
    (np.float64, schema_pb2.DOUBLE),
    (str, schema_pb2.STRING),
    (bool, schema_pb2.BOOLEAN),
    (bytes, schema_pb2.BYTES),
)

PRIMITIVE_TO_ATOMIC_TYPE = dict((typ, atomic) for typ, atomic in _PRIMITIVES)
ATOMIC_TYPE_TO_PRIMITIVE = dict((atomic, typ) for typ, atomic in _PRIMITIVES)

# One-way mappings
PRIMITIVE_TO_ATOMIC_TYPE.update({
    Buffer: schema_pb2.BYTES,
    # Allow users to specify a native int, and use INT64 as the cross-language
    # representation. Technically ints have unlimited precision, but RowCoder
    # should throw an error if it sees one with a bit width > 64 when encoding.
    int: schema_pb2.INT64,
    float: schema_pb2.DOUBLE,
})

_LOGGER = logging.getLogger(__name__)

# Serialized schema_pb2.Schema w/o id to id.
_SCHEMA_ID_CACHE = {}


def named_fields_to_schema(
    names_and_types: Union[dict[str, type], Sequence[tuple[str, type]]],
    schema_id: Optional[str] = None,
    schema_options: Optional[Sequence[tuple[str, Any]]] = None,
    field_options: Optional[dict[str, Sequence[tuple[str, Any]]]] = None,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY,
    field_descriptions: Optional[dict[str, str]] = None,
):
  schema_options = schema_options or []
  field_options = field_options or {}
  field_descriptions = field_descriptions or {}

  if isinstance(names_and_types, dict):
    names_and_types = names_and_types.items()

  _, cached_schema = schema_registry.by_id.get(schema_id, (None, None))
  if cached_schema:
    type_by_name_from_schema = {
        field.name: field.type
        for field in cached_schema.fields
    }
  else:
    type_by_name_from_schema = {}

  schema = schema_pb2.Schema(
      fields=[
          schema_pb2.Field(
              name=name,
              type=type_by_name_from_schema.get(
                  name, typing_to_runner_api(type)),
              options=[
                  option_to_runner_api(option_tuple)
                  for option_tuple in field_options.get(name, [])
              ],
              description=field_descriptions.get(name, None))
          for (name, type) in names_and_types
      ],
      options=[
          option_to_runner_api(option_tuple) for option_tuple in schema_options
      ])

  if schema_id is None:
    key = schema.SerializeToString()
    if key not in _SCHEMA_ID_CACHE:
      _SCHEMA_ID_CACHE[key] = schema_registry.generate_new_id()
    schema_id = _SCHEMA_ID_CACHE[key]

  schema.id = schema_id
  return schema


def named_fields_from_schema(
    schema):  # (schema_pb2.Schema) -> list[typing.tuple[str, type]]
  return [(field.name, typing_from_runner_api(field.type))
          for field in schema.fields]


def typing_to_runner_api(
    type_: type,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY
) -> schema_pb2.FieldType:
  return SchemaTranslation(
      schema_registry=schema_registry).typing_to_runner_api(type_)


def typing_from_runner_api(
    fieldtype_proto: schema_pb2.FieldType,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY) -> type:
  return SchemaTranslation(
      schema_registry=schema_registry).typing_from_runner_api(fieldtype_proto)


def value_to_runner_api(
    type_proto: schema_pb2.FieldType,
    value,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY
) -> schema_pb2.FieldValue:
  return SchemaTranslation(schema_registry=schema_registry).value_to_runner_api(
      type_proto, value)


def value_from_runner_api(
    type_proto: schema_pb2.FieldType,
    value_proto: schema_pb2.FieldValue,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY
) -> schema_pb2.FieldValue:
  return SchemaTranslation(
      schema_registry=schema_registry).value_from_runner_api(
          type_proto, value_proto)


def option_to_runner_api(
    option: tuple[str, Any],
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY) -> schema_pb2.Option:
  return SchemaTranslation(
      schema_registry=schema_registry).option_to_runner_api(option)


def option_from_runner_api(
    option_proto: schema_pb2.Option,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY) -> tuple[str, Any]:
  return SchemaTranslation(
      schema_registry=schema_registry).option_from_runner_api(option_proto)


def schema_field(
    name: str,
    field_type: Union[schema_pb2.FieldType, type],
    description: Optional[str] = None) -> schema_pb2.Field:
  return schema_pb2.Field(
      name=name,
      type=field_type if isinstance(field_type, schema_pb2.FieldType) else
      typing_to_runner_api(field_type),
      description=description)


def _static_encoding_option_pb2() -> schema_pb2.Option:
  return schema_pb2.Option(
      name=_SCHEMA_OPTION_STATIC_ENCODING,
      type=schema_pb2.FieldType(atomic_type=schema_pb2.BOOLEAN),
      value=schema_pb2.FieldValue(
          atomic_value=schema_pb2.AtomicTypeValue(boolean=True)))


def _python_any_schema_pb2(has_repr):
  # A portable schema matches FastPrimitivesCoder encoded values
  if has_repr:
    representation = schema_pb2.FieldType(
        nullable=False,
        row_type=schema_pb2.RowType(
            schema=schema_pb2.Schema(
                fields=[
                    schema_pb2.Field(
                        name=_PYTHON_ANY_FIELD_TYPE_BYTE,
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.BYTE, nullable=False)),
                    schema_pb2.Field(
                        name=_PYTHON_ANY_FIELD_PAYLOAD,
                        type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.BYTES, nullable=False))
                ],
                options=[_static_encoding_option_pb2()]))) if has_repr else None
  else:
    representation = None

  return schema_pb2.FieldType(
      logical_type=schema_pb2.LogicalType(
          urn=PYTHON_ANY_URN, representation=representation),
      nullable=True)


def _downgrade_proto_field_type(
    field_type: schema_pb2.FieldType) -> schema_pb2.FieldType:
  """Returns field_type with PROTO_URN downgraded to PYTHON_ANY_URN."""
  type_info = field_type.WhichOneof("type_info")
  if type_info == "array_type":
    orig = field_type.array_type.element_type
    new = _downgrade_proto_field_type(orig)
    return field_type if new is orig else schema_pb2.FieldType(
        nullable=field_type.nullable,
        array_type=schema_pb2.ArrayType(element_type=new))
  elif type_info == "iterable_type":
    orig = field_type.iterable_type.element_type
    new = _downgrade_proto_field_type(orig)
    return field_type if new is orig else schema_pb2.FieldType(
        nullable=field_type.nullable,
        iterable_type=schema_pb2.IterableType(element_type=new))
  elif type_info == "map_type":
    orig_k = field_type.map_type.key_type
    orig_v = field_type.map_type.value_type
    new_k = _downgrade_proto_field_type(orig_k)
    new_v = _downgrade_proto_field_type(orig_v)
    if new_k is orig_k and new_v is orig_v:
      return field_type
    return schema_pb2.FieldType(
        nullable=field_type.nullable,
        map_type=schema_pb2.MapType(key_type=new_k, value_type=new_v))
  elif type_info == "row_type":
    orig = field_type.row_type.schema
    new = _downgrade_proto_schema(orig)
    return field_type if new is orig else schema_pb2.FieldType(
        nullable=field_type.nullable, row_type=schema_pb2.RowType(schema=new))
  elif type_info == "logical_type":
    if field_type.logical_type.urn == PROTO_URN:
      return _python_any_schema_pb2(has_repr=True)
    if field_type.logical_type.HasField("representation"):
      orig = field_type.logical_type.representation
      new = _downgrade_proto_field_type(orig)
      if new is not orig:
        copied = schema_pb2.FieldType()
        copied.CopyFrom(field_type)
        copied.logical_type.representation.CopyFrom(new)
        return copied
  return field_type


def _downgrade_proto_schema(schema: schema_pb2.Schema) -> schema_pb2.Schema:
  """Returns schema with PROTO_URN downgraded to PYTHON_ANY_URN."""
  orig_types = [field.type for field in schema.fields]
  new_types = [_downgrade_proto_field_type(ft) for ft in orig_types]
  if all(new is orig for new, orig in zip(new_types, orig_types)):
    return schema
  copied = schema_pb2.Schema()
  copied.CopyFrom(schema)
  for field, new_type in zip(copied.fields, new_types):
    field.type.CopyFrom(new_type)
  if any(not orig.nullable and new.nullable
         for orig, new in zip(orig_types, new_types)):
    copied.ClearField("options")
    copied.options.extend(
        opt for opt in schema.options
        if opt.name != _SCHEMA_OPTION_STATIC_ENCODING)
  # Re-key unregistered schemas from the downgraded bytes so RowCoder's
  # named_tuple_from_schema cannot register a downgraded schema under a
  # canonical _SCHEMA_ID_CACHE UUID.
  if copied.id and copied.id not in SCHEMA_REGISTRY.by_id:
    copied.id = ""
    key = copied.SerializeToString()
    if key not in _SCHEMA_ID_CACHE:
      _SCHEMA_ID_CACHE[key] = SCHEMA_REGISTRY.generate_new_id()
    copied.id = _SCHEMA_ID_CACHE[key]
  return copied


def _field_type_has_typeless_option(field_type: schema_pb2.FieldType) -> bool:
  type_info = field_type.WhichOneof("type_info")
  if type_info == "row_type":
    return _schema_has_typeless_option(field_type.row_type.schema)
  elif type_info == "array_type":
    return _field_type_has_typeless_option(field_type.array_type.element_type)
  elif type_info == "iterable_type":
    return _field_type_has_typeless_option(
        field_type.iterable_type.element_type)
  elif type_info == "map_type":
    return (
        _field_type_has_typeless_option(field_type.map_type.key_type) or
        _field_type_has_typeless_option(field_type.map_type.value_type))
  elif type_info == "logical_type":
    lt = field_type.logical_type
    return ((
        lt.HasField("representation") and
        _field_type_has_typeless_option(lt.representation)) or (
            lt.HasField("argument_type") and
            _field_type_has_typeless_option(lt.argument_type)))
  return False


def _options_have_typeless_option(options) -> bool:
  for opt in options:
    if not opt.HasField("type") or opt.type.WhichOneof("type_info") is None:
      return True
    if _field_type_has_typeless_option(opt.type):
      return True
  return False


def _schema_has_typeless_option(schema: schema_pb2.Schema) -> bool:
  if _options_have_typeless_option(schema.options):
    return True
  for field in schema.fields:
    if _options_have_typeless_option(field.options):
      return True
    if _field_type_has_typeless_option(field.type):
      return True
  return False


def _validate_typeless_option(opt: schema_pb2.Option) -> None:
  if opt.HasField("value") and opt.value.WhichOneof("field_value") is not None:
    raise ValueError(
        f"Malformed schema option {opt.name!r}: option has a value without a "
        "FieldType.")


def _normalize_legacy_options_in_place(options) -> None:
  for opt in options:
    if not opt.HasField("type"):
      _validate_typeless_option(opt)
      opt.type.atomic_type = schema_pb2.BOOLEAN
      opt.value.atomic_value.boolean = True
    elif opt.type.WhichOneof("type_info") is None:
      raise ValueError(
          f"Malformed schema option {opt.name!r}: option has an empty "
          "FieldType without type_info.")
    else:
      _normalize_legacy_field_type_in_place(opt.type)


def _normalize_legacy_field_type_in_place(
    field_type: schema_pb2.FieldType) -> None:
  type_info = field_type.WhichOneof("type_info")
  if type_info == "row_type":
    _normalize_legacy_schema_in_place(field_type.row_type.schema)
  elif type_info == "array_type":
    _normalize_legacy_field_type_in_place(field_type.array_type.element_type)
  elif type_info == "iterable_type":
    _normalize_legacy_field_type_in_place(field_type.iterable_type.element_type)
  elif type_info == "map_type":
    _normalize_legacy_field_type_in_place(field_type.map_type.key_type)
    _normalize_legacy_field_type_in_place(field_type.map_type.value_type)
  elif type_info == "logical_type":
    lt = field_type.logical_type
    if lt.HasField("representation"):
      _normalize_legacy_field_type_in_place(lt.representation)
    if lt.HasField("argument_type"):
      _normalize_legacy_field_type_in_place(lt.argument_type)


def _normalize_legacy_schema_in_place(schema: schema_pb2.Schema) -> None:
  _normalize_legacy_options_in_place(schema.options)
  for field in schema.fields:
    _normalize_legacy_options_in_place(field.options)
    _normalize_legacy_field_type_in_place(field.type)


def _normalize_legacy_schema_options(
    schema: schema_pb2.Schema) -> schema_pb2.Schema:
  """Returns schema with legacy typeless Option protos normalized to True."""
  if not _schema_has_typeless_option(schema):
    return schema
  copied = schema_pb2.Schema()
  copied.CopyFrom(schema)
  _normalize_legacy_schema_in_place(copied)
  return copied


def _normalize_legacy_field_type_options(
    field_type: schema_pb2.FieldType) -> schema_pb2.FieldType:
  """Returns field_type with legacy typeless Option protos normalized to True."""
  if not _field_type_has_typeless_option(field_type):
    return field_type
  copied = schema_pb2.FieldType()
  copied.CopyFrom(field_type)
  _normalize_legacy_field_type_in_place(copied)
  return copied


class SchemaTranslation(object):
  def __init__(self, schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY):
    self.schema_registry = schema_registry

  def typing_to_runner_api(self, type_: type) -> schema_pb2.FieldType:
    try:
      if type_ in PRIMITIVE_TO_ATOMIC_TYPE:
        return schema_pb2.FieldType(atomic_type=PRIMITIVE_TO_ATOMIC_TYPE[type_])
    except TypeError:
      pass

    if isinstance(type_, schema_pb2.Schema):
      return schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=_normalize_legacy_schema_options(type_)))

    if hasattr(type_, '_beam_schema_proto') and type_._beam_schema_proto.obj:
      return schema_pb2.FieldType(
          row_type=schema_pb2.RowType(
              schema=_normalize_legacy_schema_options(
                  type_._beam_schema_proto.obj)))

    if isinstance(type_, row_type.RowTypeConstraint):
      if type_.schema_id is None:
        schema_id = SCHEMA_REGISTRY.generate_new_id()
        type_.set_schema_id(schema_id)
        schema = None
      else:
        schema_id = type_.schema_id
        schema = self.schema_registry.get_schema_by_id(schema_id)

      if schema is None:
        # Either user_type was not annotated with a schema id, or there was
        # no schema in the registry with the id. The latter should only happen
        # in tests.
        # Either way, we need to generate a new schema proto.
        schema = schema_pb2.Schema(
            fields=[
                schema_pb2.Field(
                    name=field_name,
                    type=self.typing_to_runner_api(field_type),
                    options=[
                        self.option_to_runner_api(option_tuple)
                        for option_tuple in type_.field_options(field_name)
                    ],
                    description=type_._field_descriptions.get(field_name, None),
                ) for (field_name, field_type) in type_._fields
            ],
            id=schema_id,
            options=[
                self.option_to_runner_api(option_tuple)
                for option_tuple in type_.schema_options
            ],
        )
        self.schema_registry.add(type_.user_type, schema)
      return schema_pb2.FieldType(row_type=schema_pb2.RowType(schema=schema))
    else:
      # See if this is coercible to a RowTypeConstraint (e.g. a NamedTuple or
      # dataclass)
      row_type_constraint = row_type.RowTypeConstraint.from_user_type(type_)
      if row_type_constraint is not None:
        return self.typing_to_runner_api(row_type_constraint)

    if isinstance(type_, typehints.TypeConstraint):
      type_ = convert_to_python_type(type_)

    # All concrete types (other than NamedTuple sub-classes) should map to
    # a supported primitive type.
    if type_ in PRIMITIVE_TO_ATOMIC_TYPE:
      return schema_pb2.FieldType(atomic_type=PRIMITIVE_TO_ATOMIC_TYPE[type_])

    elif _match_is_exactly_mapping(type_):
      key_type, value_type = map(self.typing_to_runner_api, _get_args(type_))
      return schema_pb2.FieldType(
          map_type=schema_pb2.MapType(key_type=key_type, value_type=value_type))

    elif _match_is_optional(type_):
      # It's possible that a user passes us Optional[Optional[T]], but in python
      # typing this is indistinguishable from Optional[T] - both resolve to
      # Union[T, None] - so there's no need to check for that case here.
      result = self.typing_to_runner_api(extract_optional_type(type_))
      result.nullable = True
      return result

    elif type_ == range:
      return schema_pb2.FieldType(
          array_type=schema_pb2.ArrayType(
              element_type=schema_pb2.FieldType(
                  atomic_type=PRIMITIVE_TO_ATOMIC_TYPE[int])))

    elif _safe_issubclass(type_, tuple) and not match_is_named_tuple(type_):
      arg_types = _get_args(type_)
      if len(arg_types) == 2 and arg_types[1] is Ellipsis:  # Tuple[typ, ...]
        return self.typing_to_runner_api(VarTupleLogicalType(arg_types[0]))
      elif len(arg_types) > 0:  # Tuple[typ1, typ2, ...]
        return self.typing_to_runner_api(FixedTupleLogicalType(arg_types))
      else:  # tuple of unknown type, just fallback to Any
        return _python_any_schema_pb2(has_repr=True)

    elif _safe_issubclass(
        type_, Sequence) and not _safe_issubclass(type_, (str, tuple)):
      arg_types = _get_args(type_)
      if len(arg_types) > 0:
        element_type = self.typing_to_runner_api(arg_types[0])
        return schema_pb2.FieldType(
            array_type=schema_pb2.ArrayType(element_type=element_type))

    elif _safe_issubclass(type_, Mapping):
      key_type, value_type = map(self.typing_to_runner_api, _get_args(type_))
      return schema_pb2.FieldType(
          map_type=schema_pb2.MapType(key_type=key_type, value_type=value_type))

    elif _safe_issubclass(
        type_, Iterable) and not _safe_issubclass(type_, (str, tuple)):
      arg_types = _get_args(type_)
      if len(arg_types) > 0:
        element_type = self.typing_to_runner_api(arg_types[0])
        return schema_pb2.FieldType(
            array_type=schema_pb2.ArrayType(element_type=element_type))

    elif type_ == Any:
      return _python_any_schema_pb2(has_repr=False)

    try:
      if isinstance(type_, LogicalType):
        logical_type = type_
      elif LogicalType.is_known_logical_type(type_):
        logical_type = type_
      else:
        logical_type = LogicalType.from_typing(type_)
    except ValueError:
      # Unknown type, use pythonsdk_any with a representation compatible with
      # FastPrimitiveCoder encoded UNKNOWN type
      return _python_any_schema_pb2(has_repr=True)
    else:
      argument_type = None
      argument = None
      if logical_type.argument_type() is not None:
        argument_type = self.typing_to_runner_api(logical_type.argument_type())
        try:
          argument = self.value_to_runner_api(
              argument_type, logical_type.argument())
        except ValueError:
          # TODO(https://github.com/apache/beam/issues/23373): Complete support
          # for logical types that require arguments beyond atomic type.
          # For now, skip arguments.
          argument = None
      return schema_pb2.FieldType(
          logical_type=schema_pb2.LogicalType(
              urn=logical_type.urn(),
              representation=self.typing_to_runner_api(
                  logical_type.representation_type()),
              argument_type=argument_type,
              argument=argument))

  def atomic_value_from_runner_api(
      self,
      atomic_type: schema_pb2.AtomicType,
      atomic_value: schema_pb2.AtomicTypeValue):
    if atomic_type == schema_pb2.BYTE:
      value = np.int8(atomic_value.byte)
    elif atomic_type == schema_pb2.INT16:
      value = np.int16(atomic_value.int16)
    elif atomic_type == schema_pb2.INT32:
      value = np.int32(atomic_value.int32)
    elif atomic_type == schema_pb2.INT64:
      value = np.int64(atomic_value.int64)
    elif atomic_type == schema_pb2.FLOAT:
      value = np.float32(atomic_value.float)
    elif atomic_type == schema_pb2.DOUBLE:
      value = np.float64(atomic_value.double)
    elif atomic_type == schema_pb2.STRING:
      value = atomic_value.string
    elif atomic_type == schema_pb2.BOOLEAN:
      value = atomic_value.boolean
    elif atomic_type == schema_pb2.BYTES:
      value = atomic_value.bytes
    else:
      raise ValueError(
          f"Unrecognized atomic_type ({atomic_type}) "
          f"when decoding value {atomic_value!r}")

    return value

  def atomic_value_to_runner_api(
      self, atomic_type: schema_pb2.AtomicType,
      value) -> schema_pb2.AtomicTypeValue:
    if atomic_type == schema_pb2.BYTE:
      atomic_value = schema_pb2.AtomicTypeValue(byte=value)
    elif atomic_type == schema_pb2.INT16:
      atomic_value = schema_pb2.AtomicTypeValue(int16=value)
    elif atomic_type == schema_pb2.INT32:
      atomic_value = schema_pb2.AtomicTypeValue(int32=value)
    elif atomic_type == schema_pb2.INT64:
      atomic_value = schema_pb2.AtomicTypeValue(int64=value)
    elif atomic_type == schema_pb2.FLOAT:
      atomic_value = schema_pb2.AtomicTypeValue(float=value)
    elif atomic_type == schema_pb2.DOUBLE:
      atomic_value = schema_pb2.AtomicTypeValue(double=value)
    elif atomic_type == schema_pb2.STRING:
      atomic_value = schema_pb2.AtomicTypeValue(string=value)
    elif atomic_type == schema_pb2.BOOLEAN:
      atomic_value = schema_pb2.AtomicTypeValue(boolean=value)
    elif atomic_type == schema_pb2.BYTES:
      atomic_value = schema_pb2.AtomicTypeValue(bytes=value)
    else:
      raise ValueError(
          f"Unrecognized atomic_type ({atomic_type}) "
          f"when encoding value {value!r}")

    return atomic_value

  def value_from_runner_api(
      self,
      type_proto: schema_pb2.FieldType,
      value_proto: schema_pb2.FieldValue):
    type_info = type_proto.WhichOneof("type_info")
    if type_info == "atomic_type":
      return self.atomic_value_from_runner_api(
          type_proto.atomic_type, value_proto.atomic_value)
    elif type_info == "array_type":
      element_type = type_proto.array_type.element_type
      return [
          self.value_from_runner_api(element_type, element)
          for element in value_proto.array_value.element
      ]
    else:
      raise ValueError(
          "Encountered option with unsupported type. Only atomic_type and "
          f"array_type options are supported: {type_proto}")

  def value_to_runner_api(self, typing_proto: schema_pb2.FieldType, value):
    type_info = typing_proto.WhichOneof("type_info")
    if type_info == "atomic_type":
      return schema_pb2.FieldValue(
          atomic_value=self.atomic_value_to_runner_api(
              typing_proto.atomic_type, value))
    elif type_info == "array_type":
      element_type = typing_proto.array_type.element_type
      return schema_pb2.FieldValue(
          array_value=schema_pb2.ArrayTypeValue(
              element=[
                  self.value_to_runner_api(element_type, element)
                  for element in value
              ]))
    elif type_info == "row_type":
      fields = typing_proto.row_type.schema.fields
      return schema_pb2.FieldValue(
          row_value=schema_pb2.Row(
              values=[
                  self.value_to_runner_api(field.type, field_value)
                  for field, field_value in zip(fields, value)
              ]))
    else:
      raise ValueError(
          "Only atomic_type, array_type and row_type values are currently "
          f"supported in Python. Got {value!r}, which maps to fieldtype "
          f"{typing_proto!r}.")

  def option_from_runner_api(
      self, option_proto: schema_pb2.Option) -> tuple[str, Any]:
    if not option_proto.HasField('type'):
      _validate_typeless_option(option_proto)
      # Older Python SDKs emitted flag options without type/value. Normalize
      # them to boolean True per schema.proto so decoded schemas stay valid
      # when re-encoded.
      return option_proto.name, True

    if option_proto.type.WhichOneof("type_info") is None:
      raise ValueError(
          f"Malformed schema option {option_proto.name!r}: option has an empty "
          "FieldType without type_info.")

    value = self.value_from_runner_api(option_proto.type, option_proto.value)
    return option_proto.name, value

  def option_to_runner_api(self, option: tuple[str, Any]) -> schema_pb2.Option:
    name, value = option

    if value is None:
      raise ValueError(
          f"Schema option {name!r} cannot have value None because "
          "schema.proto requires a FieldType for every Option. For flag "
          "options that do not require additional configuration, pass a "
          f"boolean value instead (e.g. ({name!r}, True)).")

    from apache_beam.typehints import trivial_inference

    type_proto = self.typing_to_runner_api(
        trivial_inference.instance_to_type(value))
    value_proto = self.value_to_runner_api(type_proto, value)
    return schema_pb2.Option(name=name, type=type_proto, value=value_proto)

  def typing_from_runner_api(
      self, fieldtype_proto: schema_pb2.FieldType) -> type:
    if fieldtype_proto.nullable:
      # In order to determine the inner type, create a copy of fieldtype_proto
      # with nullable=False and pass back to typing_from_runner_api
      base_type = schema_pb2.FieldType()
      base_type.CopyFrom(fieldtype_proto)
      base_type.nullable = False
      base = self.typing_from_runner_api(base_type)
      if base == Any:
        return base
      else:
        return Optional[base]

    type_info = fieldtype_proto.WhichOneof("type_info")
    if type_info == "atomic_type":
      try:
        return ATOMIC_TYPE_TO_PRIMITIVE[fieldtype_proto.atomic_type]
      except KeyError:
        raise ValueError(
            "Unsupported atomic type: {0}".format(fieldtype_proto.atomic_type))
    elif type_info == "array_type":
      return Sequence[self.typing_from_runner_api(
          fieldtype_proto.array_type.element_type)]
    elif type_info == "map_type":
      return Mapping[
          self.typing_from_runner_api(fieldtype_proto.map_type.key_type),
          self.typing_from_runner_api(fieldtype_proto.map_type.value_type)]
    elif type_info == "row_type":
      schema = _normalize_legacy_schema_options(fieldtype_proto.row_type.schema)
      schema_options = [
          self.option_from_runner_api(option_proto)
          for option_proto in schema.options
      ]
      field_options = {
          field.name: [
              self.option_from_runner_api(option_proto)
              for option_proto in field.options
          ]
          for field in schema.fields if field.options
      }
      # First look for user type in the registry
      user_type = self.schema_registry.get_typing_by_id(schema.id)

      if user_type is None:
        # If not in SDK options (the coder likely came from another SDK),
        # generate a NamedTuple type to use.

        fields = named_fields_from_schema(schema)
        descriptions = {
            field.name: field.description
            for field in schema.fields
        }
        result = row_type.RowTypeConstraint.from_fields(
            fields=fields,
            schema_id=schema.id,
            schema_options=schema_options,
            field_options=field_options,
            schema_registry=self.schema_registry,
            field_descriptions=descriptions or None)
        return result
      else:
        return row_type.RowTypeConstraint.from_user_type(
            user_type,
            schema_options=schema_options,
            field_options=field_options)

    elif type_info == "logical_type":
      logical_type = _normalize_legacy_field_type_options(
          fieldtype_proto).logical_type
      if logical_type.urn == PYTHON_ANY_URN:
        return Any
      else:
        return LogicalType.from_runner_api(logical_type).language_type()

    elif type_info == "iterable_type":
      return Sequence[self.typing_from_runner_api(
          fieldtype_proto.iterable_type.element_type)]

    else:
      raise ValueError(f"Unrecognized type_info: {type_info!r}")

  def named_tuple_from_schema(self, schema: schema_pb2.Schema) -> type:
    from apache_beam import coders

    schema = _normalize_legacy_schema_options(schema)
    type_name = 'BeamSchema_{}'.format(schema.id.replace('-', '_'))

    subfields = []
    descriptions = {}
    for field in schema.fields:
      try:
        field_py_type = self.typing_from_runner_api(field.type)
        if isinstance(field_py_type, row_type.RowTypeConstraint):
          field_py_type = field_py_type.user_type
      except ValueError as e:
        raise ValueError(
            "Failed to decode schema due to an issue with Field proto:\n\n"
            f"{text_format.MessageToString(field)}") from e

      descriptions[field.name] = field.description
      subfields.append((field.name, field_py_type))

    if schema.id in self.schema_registry.by_id:
      user_type = self.schema_registry.by_id[schema.id][0]
    else:
      if any(name.startswith('_') for name, _ in subfields):
        # NamedTuple rejects field names with a leading underscore, like the
        # CDC metadata column _change_type.
        user_type = dataclasses.make_dataclass(
            type_name,
            subfields,
            namespace={'_asdict': _dataclass_asdict},
            frozen=True)
      else:
        user_type = NamedTuple(type_name, subfields)

      # Define a reduce function, otherwise these types can't be pickled
      # (See BEAM-9574)
      setattr(
          user_type,
          '__reduce__',
          _named_tuple_reduce_method(schema.SerializeToString()))
      setattr(user_type, "_field_descriptions", descriptions)
      setattr(user_type, row_type._BEAM_SCHEMA_ID, schema.id)

      self.schema_registry.add(user_type, schema)
      coders.registry.register_coder(user_type, coders.RowCoder)

    return user_type


def _dataclass_asdict(self):
  # Matches NamedTuple._asdict, so code written for NamedTuple rows still works.
  return {f.name: getattr(self, f.name) for f in dataclasses.fields(self)}


def _named_tuple_reduce_method(serialized_schema):
  def __reduce__(self):
    if dataclasses.is_dataclass(self):
      values = tuple(getattr(self, f.name) for f in dataclasses.fields(self))
    else:
      values = tuple(self)
    return _hydrate_namedtuple_instance, (serialized_schema, values)

  return __reduce__


def _hydrate_namedtuple_instance(encoded_schema, values):
  return named_tuple_from_schema(
      proto_utils.parse_Bytes(encoded_schema, schema_pb2.Schema))(*values)


def named_tuple_from_schema(
    schema, schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY) -> type:
  return SchemaTranslation(
      schema_registry=schema_registry).named_tuple_from_schema(schema)


def named_tuple_to_schema(
    named_tuple,
    schema_registry: SchemaTypeRegistry = SCHEMA_REGISTRY) -> schema_pb2.Schema:
  return typing_to_runner_api(named_tuple, schema_registry).row_type.schema


def schema_from_element_type(element_type: type) -> schema_pb2.Schema:
  """Get a schema for the given PCollection element_type.

  Returns schema as a list of (name, python_type) tuples"""
  if isinstance(element_type, row_type.RowTypeConstraint):
    if element_type.user_type is not None:
      return typing_to_runner_api(element_type).row_type.schema
    return named_fields_to_schema(element_type._fields)
  elif match_is_named_tuple(element_type) or match_dataclass_for_row(
      element_type):
    # schema id does not inherit from base classes
    if row_type._BEAM_SCHEMA_ID in element_type.__dict__:
      # if the named tuple's schema is in registry, we just use it instead of
      # regenerating one.
      schema_id = getattr(element_type, row_type._BEAM_SCHEMA_ID)
      schema = SCHEMA_REGISTRY.get_schema_by_id(schema_id)
      if schema is not None:
        return schema
    return named_tuple_to_schema(element_type)
  else:
    raise TypeError(
        f"Could not determine schema for type hint {element_type!r}. Did you "
        "mean to create a schema-aware PCollection? See "
        "https://s.apache.org/beam-python-schemas")


def named_fields_from_element_type(
    element_type: type) -> list[tuple[str, type]]:
  return named_fields_from_schema(schema_from_element_type(element_type))


def union_schema_type(element_types):
  """Returns a schema whose fields are the union of each corresponding field.

  element_types must be a set of schema-aware types whose fields have the
  same naming and ordering.
  """
  named_fields_and_types = []
  for t in element_types:
    n = named_fields_from_element_type(t)
    if named_fields_and_types and len(named_fields_and_types[-1]) != len(n):
      raise TypeError("element types has different number of fields")
    named_fields_and_types.append(n)

  union_fields_and_types = []
  for field in zip(*named_fields_and_types):
    names, types = zip(*field)
    name_set = set(names)
    if len(name_set) != 1:
      raise TypeError(
          f"Could not determine schema for type hints {element_types!r}: "
          f"Inconsistent names: {name_set}")
    union_fields_and_types.append(
        (next(iter(name_set)), typehints.Union[types]))
  return named_tuple_from_schema(named_fields_to_schema(union_fields_and_types))


class _Ephemeral:
  """Helper class for wrapping unpicklable objects."""
  def __init__(self, obj):
    self.obj = obj

  def __reduce__(self):
    return _Ephemeral, (None, )


# Registry of typings for a schema by UUID
class LogicalTypeRegistry(object):
  def __init__(self):
    self.by_urn = {}
    self.by_logical_type = {}
    self.by_language_type = {}
    self._custom_urns = set()

  def _add_internal(self, urn, logical_type):
    self.by_urn[urn] = logical_type
    self.by_logical_type[logical_type] = urn
    if (lang_type := logical_type.language_type()) is not None:
      self.by_language_type[lang_type] = logical_type

  def add(self, urn, logical_type):
    self._add_internal(urn, logical_type)
    self._custom_urns.add(urn)

  def get_logical_type_by_urn(self, urn):
    return self.by_urn.get(urn, None)

  def get_urn_by_logical_type(self, logical_type):
    return self.by_logical_type.get(logical_type, None)

  def get_logical_type_by_language_type(self, representation_type):
    return self.by_language_type.get(representation_type, None)

  def copy(self):
    copy = LogicalTypeRegistry()
    copy.by_urn.update(self.by_urn)
    copy.by_logical_type.update(self.by_logical_type)
    copy.by_language_type.update(self.by_language_type)
    copy._custom_urns.update(self._custom_urns)
    return copy

  def copy_custom(self):
    copy = LogicalTypeRegistry()
    for urn in self._custom_urns:
      copy.add(urn, self.by_urn[urn])
    return copy

  def load(self, another):
    self.by_urn.update(another.by_urn)
    self.by_logical_type.update(another.by_logical_type)
    self.by_language_type.update(another.by_language_type)
    self._custom_urns.update(another._custom_urns)


LanguageT = TypeVar('LanguageT')
RepresentationT = TypeVar('RepresentationT')
ArgT = TypeVar('ArgT')


class LogicalType(Generic[LanguageT, RepresentationT, ArgT]):
  _known_logical_types = LogicalTypeRegistry()

  @classmethod
  def urn(cls):
    # type: () -> str

    """Return the URN used to identify this logical type"""
    raise NotImplementedError()

  @classmethod
  def language_type(cls):
    # type: () -> type

    """Return the language type this LogicalType encodes.

    The returned type should match LanguageT"""
    raise NotImplementedError()

  @classmethod
  def representation_type(cls):
    # type: () -> type

    """Return the type of the representation this LogicalType uses to encode the
    language type.

    The returned type should match RepresentationT"""
    raise NotImplementedError()

  @classmethod
  def argument_type(cls):
    # type: () -> type

    """Return the type of the argument used for variations of this LogicalType.

    The returned type should match ArgT"""
    raise NotImplementedError(cls)

  def argument(self):
    # type: () -> ArgT

    """Return the argument for this instance of the LogicalType."""
    raise NotImplementedError()

  def to_representation_type(self, value):
    # type: (LanguageT) -> RepresentationT

    """Convert an instance of LanguageT to RepresentationT."""
    raise NotImplementedError()

  def to_language_type(self, value):
    # type: (RepresentationT) -> LanguageT

    """Convert an instance of RepresentationT to LanguageT."""
    raise NotImplementedError()

  @classmethod
  def _register_internal(cls, logical_type_cls):
    """
    Register an implementation of LogicalType.

    The types registered using this decorator are not pickled on pipeline
    submission, as it relies module import to be registered on worker
    initialization. Should be used within schemas module and static context.
    """
    cls._known_logical_types._add_internal(
        logical_type_cls.urn(), logical_type_cls)
    return logical_type_cls

  @classmethod
  def register_logical_type(cls, logical_type_cls):
    """Register an implementation of LogicalType."""
    cls._known_logical_types.add(logical_type_cls.urn(), logical_type_cls)
    return logical_type_cls

  @classmethod
  def from_typing(cls, typ):
    # type: (type) -> LogicalType

    """Construct an instance of a registered LogicalType implementation given a
    typing.

    Raises ValueError if no registered LogicalType implementation can encode the
    given typing."""

    logical_type = cls._known_logical_types.get_logical_type_by_language_type(
        typ)
    # Checked after by_language_type so explicit per-class LogicalType
    # registrations for specific protobuf messages take precedence over the
    # generic ProtoLogicalType fallback.
    if logical_type is None and _is_concrete_proto_type(typ):
      logical_type = ProtoLogicalType
    if logical_type is None:
      raise ValueError("No logical type registered for typing '%s'" % typ)

    return logical_type._from_typing(typ)

  @classmethod
  def _from_typing(cls, typ):
    # type: (type) -> LogicalType

    """Construct an instance of this LogicalType implementation given a typing.
    """
    raise NotImplementedError()

  @classmethod
  def _from_runner_api(cls, logical_type_proto):
    # type: (schema_pb2.LogicalType) -> LogicalType

    """Construct an instance of this LogicalType implementation given a proto.
    """
    if not logical_type_proto.HasField(
        "argument_type") or not logical_type_proto.HasField("argument"):
      # logical type_proto without argument
      return cls()
    else:
      argument_type = logical_type_proto.argument_type
      args, kwargs = [], {}
      try:
        if argument_type.WhichOneof("type_info") == "row_type":
          # Each field of a row argument is a keyword argument
          kwargs = {
              field.name: value_from_runner_api(field.type, value)
              for field, value in zip(
                  argument_type.row_type.schema.fields,
                  logical_type_proto.argument.row_value.values)
          }
        else:
          args = [
              value_from_runner_api(argument_type, logical_type_proto.argument)
          ]
      except ValueError:
        # TODO(https://github.com/apache/beam/issues/23373): Complete support
        # for logical types that require arguments beyond atomic type.
        # For now, skip arguments.
        _LOGGER.warning(
            'Logical type %s with argument is currently unsupported. '
            'Argument values are omitted',
            logical_type_proto.urn)
        return cls()
      return cls(*args, **kwargs)

  @classmethod
  def from_runner_api(cls, logical_type_proto):
    # type: (schema_pb2.LogicalType) -> LogicalType

    """Construct an instance of a registered LogicalType implementation given a
    proto LogicalType.

    Raises ValueError if no LogicalType registered for the given URN.
    """
    logical_type = cls._known_logical_types.get_logical_type_by_urn(
        logical_type_proto.urn)
    if logical_type is None:
      raise ValueError(
          "No logical type registered for URN '%s'" % logical_type_proto.urn)
    return logical_type._from_runner_api(logical_type_proto)

  @classmethod
  def is_known_logical_type(cls, logical_type):
    return cls._known_logical_types.get_urn_by_logical_type(
        logical_type) is not None


class NoArgumentLogicalType(LogicalType[LanguageT, RepresentationT, None]):
  @classmethod
  def argument_type(cls):
    # type: () -> type
    return None

  def argument(self):
    # type: () -> ArgT
    return None

  @classmethod
  def _from_typing(cls, typ):
    # type: (type) -> LogicalType

    # Since there's no argument, there can be no additional information encoded
    # in the typing. Just construct an instance.
    return cls()


class PassThroughLogicalType(LogicalType[LanguageT, LanguageT, ArgT]):
  """A base class for LogicalTypes that use the same type as the underlying
  representation type.
  """
  def to_language_type(self, value):
    return value

  @classmethod
  def representation_type(cls):
    # type: () -> type
    return cls.language_type()

  def to_representation_type(self, value):
    return value

  @classmethod
  def _from_typing(cls, typ):
    # type: (type) -> LogicalType
    # TODO(https://github.com/apache/beam/issues/23373): enable argument
    return cls()


MicrosInstantRepresentation = NamedTuple(
    'MicrosInstantRepresentation', [('seconds', np.int64),
                                    ('micros', np.int64)])

ParameterizedTimestampRepresentation = NamedTuple(
    'ParameterizedTimestampRepresentation', [('seconds', np.int64),
                                             ('subseconds', np.int32)])

# The subseconds field is INT16 for precision < 5
_TIMESTAMP_SHORT_PRECISION_LIMIT = 5
ParameterizedTimestampShortRepresentation = NamedTuple(
    'ParameterizedTimestampShortRepresentation', [('seconds', np.int64),
                                                  ('subseconds', np.int16)])


@LogicalType._register_internal
class ParameterizedTimestamp(LogicalType[Timestamp,
                                         ParameterizedTimestampRepresentation,
                                         np.int32]):
  """Timestamp logical type parameterized by subsecond precision.

  The argument is the precision: the number of decimal digits used to
  represent the fraction of a second, e.g. 3 for milliseconds, 6 for
  microseconds, 9 for nanoseconds.

  Values are represented as a row of ``seconds`` (INT64, floored seconds
  since the epoch) and ``subseconds`` (units of 10**-precision seconds,
  always in ``[0, 10**precision)``.
  ``subseconds`` is an INT16 field for precision < 5 and an INT32
  field otherwise.

  Note: Timestamp originating from Python to xlang still defaults to
  MicrosInstant for backwards compatibility. To override the mapping of
  Timestamp to this logical type, re-register using
  :func:`~LogicalType.register_logical_type(ParameterizedTimestamp)`.
  """
  def __init__(self, precision: Optional[int] = None) -> None:
    if precision is None:
      # A timestamp:v1 proto without its precision argument is malformed;
      # decoding at a guessed precision would silently misscale subseconds.
      raise ValueError(
          'beam:logical_type:timestamp:v1 requires a precision argument.')
    # The argument arrives as np.int32 when decoded from a schema proto.
    precision = int(precision)
    if not 0 <= precision <= Timestamp.NANOS_PRECISION:
      raise ValueError(
          'Timestamp precision must be between 0 and %d (inclusive), '
          'but was %d.' % (Timestamp.NANOS_PRECISION, precision))
    self._precision = precision

  @classmethod
  def urn(cls):
    return common_urns.timestamp.urn

  def representation_type(self) -> type:  # type: ignore[override]
    # Unlike other logical types, the representation depends on the
    # argument, so this is an instance method rather than a classmethod.
    if self._precision < _TIMESTAMP_SHORT_PRECISION_LIMIT:
      return ParameterizedTimestampShortRepresentation
    return ParameterizedTimestampRepresentation

  @classmethod
  def language_type(cls):
    return Timestamp

  def to_representation_type(self, value: Timestamp):
    # Verify that the value can be represented exactly at this type's precision
    if value.precision() != self._precision:
      value = value.to_precision(self._precision)
    return self.representation_type()(value.seconds(), value.subseconds())

  def to_language_type(self, value) -> Timestamp:
    subseconds = int(value.subseconds)
    # Match Java's toInputType: out-of-range subseconds indicate data
    # corruption or a precision mismatch.
    if not 0 <= subseconds < 10**self._precision:
      raise ValueError(
          'Invalid subseconds %d for Timestamp with precision %d.' %
          (subseconds, self._precision))
    return Timestamp(
        seconds=int(value.seconds),
        subseconds=subseconds,
        precision=self._precision)

  @classmethod
  def argument_type(cls):
    return np.int32

  def argument(self):
    return self._precision

  @classmethod
  def _from_typing(cls, typ):
    # A bare Timestamp typehint has no precision; default to micros.
    return cls(Timestamp.MICROS_PRECISION)


@LogicalType._register_internal
class MillisInstant(NoArgumentLogicalType[Timestamp, np.int64]):
  """Millisecond-precision instant logical type handles values consistent with
  that encoded by ``InstantCoder`` in the Java SDK.

  This class handles :class:`apache_beam.utils.timestamp.Timestamp` language
  type as :class:`MicrosInstant`, but it only provides millisecond precision,
  because it is aimed to handle data encoded by Java sdk's InstantCoder which
  has same precision level.

  Timestamp is handled by `MicrosInstant` by default. In some scenario, such as
  read from cross-language transform with rows containing InstantCoder encoded
  timestamps, one may need to override the mapping of Timetamp to MillisInstant.
  To do this, re-register this class with
  :func:`~LogicalType.register_logical_type`.
  """
  @classmethod
  def representation_type(cls):
    # type: () -> type
    return np.int64

  @classmethod
  def urn(cls):
    return common_urns.millis_instant.urn

  @classmethod
  def language_type(cls):
    return Timestamp

  def to_language_type(self, value):
    # type: (np.int64) -> Timestamp

    # value shifted as in apache_beams.coders.coder_impl.TimestampCoderImpl
    if value < 0:
      millis = int(value) + (1 << 63)
    else:
      millis = int(value) - (1 << 63)

    return Timestamp(micros=millis * 1000)


# Make sure MicrosInstant is registered after MillisInstant and
# ParameterizedTimestamp so that it overwrites the mapping of Timestamp
# language type representation choice: plain Timestamp typehints keep their
# historical micros_instant encoding and do not lose microsecond precision
# inside the python sdk.
@LogicalType._register_internal
class MicrosInstant(NoArgumentLogicalType[Timestamp,
                                          MicrosInstantRepresentation]):
  """Microsecond-precision instant logical type that handles ``Timestamp``."""
  @classmethod
  def urn(cls):
    return common_urns.micros_instant.urn

  @classmethod
  def representation_type(cls):
    # type: () -> type
    return MicrosInstantRepresentation

  @classmethod
  def language_type(cls):
    return Timestamp

  def to_representation_type(self, value):
    # type: (Timestamp) -> MicrosInstantRepresentation
    return MicrosInstantRepresentation(
        value.micros // 1000000, value.micros % 1000000)

  def to_language_type(self, value):
    # type: (MicrosInstantRepresentation) -> Timestamp
    return Timestamp(seconds=int(value.seconds), micros=int(value.micros))


@LogicalType._register_internal
class Date(NoArgumentLogicalType[datetime.date, np.int64]):
  """Date logical type that handles ``datetime.date``, days since epoch."""
  EPOCH = datetime.date(1970, 1, 1)

  @classmethod
  def urn(cls):
    return common_urns.date.urn

  @classmethod
  def representation_type(cls):
    # type: () -> type
    return np.int64

  @classmethod
  def language_type(cls):
    return datetime.date

  def to_representation_type(self, value):
    # type: (datetime.date) -> np.int64
    return (value - self.EPOCH).days

  def to_language_type(self, value):
    # type: (np.int64) -> datetime.date
    return self.EPOCH + datetime.timedelta(days=value)


DateTimeRepresentation = NamedTuple(
    'DateTimeRepresentation', [('Date', np.int64), ('Time', np.int64)])

_NANOS_PER_DAY = 86400 * 10**9


@LogicalType._register_internal
class DateTimeLogicalType(LogicalType[DateTime,
                                      DateTimeRepresentation,
                                      np.int32]):
  """Logical type for ``DateTime``, a date and wall-clock time with no zone.

  ``Date`` counts days since 1970-01-01. ``Time`` counts nanoseconds since
  midnight, whatever the precision.

  The argument is an optional precision from 0 to 9. With one, a value with
  finer digits is refused. Without one, like Java's ``SqlTypes.DATETIME``, every
  digit is kept, and a value reads as nanos only if it has digits finer than a
  microsecond.
  """
  def __init__(
      self, precision: Optional[Union[int, np.integer, str]] = None) -> None:
    self._precision: Optional[int] = None
    # A STRING "" argument, or none, means no precision.
    if precision is None or precision == '':
      return
    # The argument arrives as np.int32 when decoded from a schema proto.
    if not isinstance(precision, (int, np.integer)):
      raise ValueError(
          'DateTime precision must be an integer, but was %r.' % (precision, ))
    precision = int(precision)
    if not 0 <= precision <= DateTime.NANOS_PRECISION:
      raise ValueError(
          'DateTime precision must be between 0 and %d (inclusive), '
          'but was %d.' % (DateTime.NANOS_PRECISION, precision))
    self._precision = precision

  @classmethod
  def urn(cls):
    return common_urns.datetime.urn

  @classmethod
  def language_type(cls):
    return DateTime

  @classmethod
  def representation_type(cls):
    return DateTimeRepresentation

  # An instance method, because the argument's type depends on whether there is
  # a precision. Without one, it stays the unused STRING that Java always sent.
  def argument_type(self):
    return str if self._precision is None else np.int32

  def argument(self):
    return '' if self._precision is None else self._precision

  @classmethod
  def _from_typing(cls, typ):
    return cls()

  def to_representation_type(self, value: DateTime) -> DateTimeRepresentation:
    if not isinstance(value, DateTime):
      raise TypeError(
          'Expected a DateTime, but got %r. Use DateTime.from_datetime to '
          'convert a datetime.datetime.' % (value, ))
    if self._precision is not None:
      value = value.to_precision(self._precision)
    return DateTimeRepresentation(
        value.epoch_day(),
        value.to_precision(DateTime.NANOS_PRECISION).time_of_day())

  def to_language_type(self, value) -> DateTime:
    nanos = int(value.Time)
    if not 0 <= nanos < _NANOS_PER_DAY:
      raise ValueError(
          'Invalid Time %d for DateTime: it must count nanoseconds within a '
          'day.' % nanos)
    precision = self._precision
    if precision is None:
      # Micros hold the value unless it has finer digits.
      precision = DateTime.MICROS_PRECISION
      if nanos % 1000:
        precision = DateTime.NANOS_PRECISION
    scale = 10**(DateTime.NANOS_PRECISION - precision)
    if nanos % scale:
      raise ValueError(
          'Invalid Time %d for DateTime with precision %d.' %
          (nanos, precision))
    return DateTime(int(value.Date), nanos // scale, precision)


@LogicalType._register_internal
class PythonCallable(NoArgumentLogicalType[PythonCallableWithSource, str]):
  """A logical type for PythonCallableSource objects."""
  @classmethod
  def urn(cls):
    return common_urns.python_callable.urn

  @classmethod
  def representation_type(cls):
    # type: () -> type
    return str

  @classmethod
  def language_type(cls):
    return PythonCallableWithSource

  def to_representation_type(self, value):
    # type: (PythonCallableWithSource) -> str
    return value.get_source()

  def to_language_type(self, value):
    # type: (str) -> PythonCallableWithSource
    return PythonCallableWithSource(value)


FixedPrecisionDecimalArgumentRepresentation = NamedTuple(
    'FixedPrecisionDecimalArgumentRepresentation', [('precision', np.int32),
                                                    ('scale', np.int32)])


class DecimalLogicalType(NoArgumentLogicalType[decimal.Decimal, bytes]):
  """A logical type for decimal objects handling values consistent with that
  encoded by ``BigDecimalCoder`` in the Java SDK.
  """
  @classmethod
  def urn(cls):
    return common_urns.decimal.urn

  @classmethod
  def representation_type(cls):
    # type: () -> type
    return bytes

  @classmethod
  def language_type(cls):
    return decimal.Decimal

  def to_representation_type(self, value):
    # type: (decimal.Decimal) -> bytes
    return str(value).encode()

  def to_language_type(self, value):
    # type: (bytes) -> decimal.Decimal
    return decimal.Decimal(value.decode())


@LogicalType._register_internal
class FixedPrecisionDecimalLogicalType(
    LogicalType[decimal.Decimal,
                DecimalLogicalType,
                FixedPrecisionDecimalArgumentRepresentation]):
  """A wrapper of DecimalLogicalType that contains the precision value.
  """
  def __init__(self, precision=-1, scale=0):
    self.precision = precision
    self.scale = scale

  @classmethod
  def urn(cls):
    # TODO(https://github.com/apache/beam/issues/23373) promote this URN to
    # schema.proto once logical types with argument are fully supported and the
    # implementation of this logical type can thus be considered standardized.
    return "beam:logical_type:fixed_decimal:v1"

  @classmethod
  def representation_type(cls):
    # type: () -> type
    return DecimalLogicalType

  @classmethod
  def language_type(cls):
    return decimal.Decimal

  # from language type (decimal.Decimal) to representation type
  # (the type corresponding to the coder used in DecimalLogicalType)
  def to_representation_type(self, value: decimal.Decimal) -> decimal.Decimal:
    return value

  # from representation type (the type corresponding to the coder used in
  # DecimalLogicalType) to language type
  def to_language_type(self, value: decimal.Decimal) -> decimal.Decimal:
    return value

  @classmethod
  def argument_type(cls):
    return FixedPrecisionDecimalArgumentRepresentation

  def argument(self):
    return FixedPrecisionDecimalArgumentRepresentation(
        precision=self.precision, scale=self.scale)

  @classmethod
  def _from_typing(cls, typ):
    return cls()


# TODO(yathu,BEAM-10722): Investigate and resolve conflicts in logical type
# registration when more than one logical types sharing the same language type
LogicalType._register_internal(DecimalLogicalType)


@LogicalType._register_internal
class FixedBytes(PassThroughLogicalType[bytes, np.int32]):
  """A logical type for fixed-length bytes."""
  @classmethod
  def urn(cls):
    return common_urns.fixed_bytes.urn

  def __init__(self, length: np.int32):
    self.length = length

  @classmethod
  def language_type(cls) -> type:
    return bytes

  def to_language_type(self, value: bytes):
    length = len(value)
    if length > self.length:
      raise ValueError(
          "value length {} > allowed length {}".format(length, self.length))
    elif length < self.length:
      # padding at the end
      value = value + b'\0' * (self.length - length)

    return value

  @classmethod
  def argument_type(cls):
    return np.int32

  def argument(self):
    return self.length


@LogicalType._register_internal
class VariableBytes(PassThroughLogicalType[bytes, np.int32]):
  """A logical type for variable-length bytes with specified maximum length."""
  @classmethod
  def urn(cls):
    return common_urns.var_bytes.urn

  def __init__(self, max_length: np.int32 = np.iinfo(np.int32).max):
    self.max_length = max_length

  @classmethod
  def language_type(cls) -> type:
    return bytes

  def to_language_type(self, value: bytes):
    length = len(value)
    if length > self.max_length:
      raise ValueError(
          "value length {} > allowed length {}".format(length, self.max_length))

    return value

  @classmethod
  def argument_type(cls):
    return np.int32

  def argument(self):
    return self.max_length


@LogicalType._register_internal
class FixedString(PassThroughLogicalType[str, np.int32]):
  """A logical type for fixed-length string."""
  @classmethod
  def urn(cls):
    return common_urns.fixed_char.urn

  def __init__(self, length: np.int32):
    self.length = length

  @classmethod
  def language_type(cls) -> type:
    return str

  def to_language_type(self, value: str):
    length = len(value)
    if length > self.length:
      raise ValueError(
          "value length {} > allowed length {}".format(length, self.length))
    elif length < self.length:
      # padding at the end
      value = value + ' ' * (self.length - length)

    return value

  @classmethod
  def argument_type(cls):
    return np.int32

  def argument(self):
    return self.length


@LogicalType._register_internal
class VariableString(PassThroughLogicalType[str, np.int32]):
  """A logical type for variable-length string with specified maximum length."""
  @classmethod
  def urn(cls):
    return common_urns.var_char.urn

  def __init__(self, max_length: np.int32 = np.iinfo(np.int32).max):
    self.max_length = max_length

  @classmethod
  def language_type(cls) -> type:
    return str

  def to_language_type(self, value: str):
    length = len(value)
    if length > self.max_length:
      raise ValueError(
          "value length {} > allowed length {}".format(length, self.max_length))

    return value

  @classmethod
  def argument_type(cls):
    return np.int32

  def argument(self):
    return self.max_length


@LogicalType._register_internal
class Geometry(PassThroughLogicalType[bytes, str]):
  """A geometry, like a point or a polygon, as ISO well-known binary (WKB).

  The argument is the coordinate reference system (CRS). Edges are straight
  lines in the CRS's coordinates.
  """
  def __init__(self, crs: str = 'OGC:CRS84'):
    if not crs:
      raise ValueError("A geometry's CRS can't be None or empty.")
    self.crs = crs

  def __eq__(self, other):
    return type(self) is type(other) and self.crs == other.crs

  def __hash__(self):
    return hash((type(self), self.crs))

  def __repr__(self):
    return f'Geometry({self.crs!r})'

  @classmethod
  def urn(cls):
    return common_urns.geometry.urn

  @classmethod
  def language_type(cls) -> type:
    return bytes

  @classmethod
  def argument_type(cls):
    return str

  def argument(self):
    return self.crs


GeographyArgumentRepresentation = NamedTuple(
    'GeographyArgumentRepresentation', [('crs', str), ('algorithm', str)])


@LogicalType._register_internal
class Geography(PassThroughLogicalType[bytes, GeographyArgumentRepresentation]):
  """A geography, like a point or a polygon on the Earth, as ISO WKB.

  The arguments are the coordinate reference system (CRS) and the edge
  algorithm. The algorithm says how to draw the edge between two points:
  'spherical' (the default), 'vincenty', 'thomas', 'andoyer' or 'karney'.
  These are the edge interpolation algorithms from the Parquet spec, which
  Iceberg also uses:
  https://github.com/apache/parquet-format/blob/master/Geospatial.md#edge-interpolation-algorithm
  """
  _ALGORITHMS = ('spherical', 'vincenty', 'thomas', 'andoyer', 'karney')

  def __init__(self, crs: str = 'OGC:CRS84', algorithm: str = 'spherical'):
    if not crs:
      raise ValueError("A geography's CRS can't be None or empty.")
    if algorithm is None or algorithm.lower() not in self._ALGORITHMS:
      raise ValueError(
          f'Unknown edge algorithm {algorithm!r}, expected one of '
          f'{self._ALGORITHMS}')
    self.crs = crs
    self.algorithm = algorithm.lower()

  def __eq__(self, other):
    return type(self) is type(other) and self.argument() == other.argument()

  def __hash__(self):
    return hash((type(self), self.argument()))

  def __repr__(self):
    return f'Geography({self.crs!r}, {self.algorithm!r})'

  @classmethod
  def urn(cls):
    return common_urns.geography.urn

  @classmethod
  def language_type(cls) -> type:
    return bytes

  @classmethod
  def argument_type(cls):
    return GeographyArgumentRepresentation

  def argument(self):
    return GeographyArgumentRepresentation(self.crs, self.algorithm)


# TODO: A temporary fix for missing jdbc logical types.
# See the discussion in https://github.com/apache/beam/issues/35738 for
# more detail.
class JdbcDateType(LogicalType[datetime.date, MillisInstant, str]):
  """
  For internal use only; no backwards-compatibility guarantees.

  Support of Legacy JdbcIO DATE logical type. Deemed to change when Java JDBCIO
  has been migrated to Beam portable logical types.
  """
  def __init__(self, argument=""):
    pass

  @classmethod
  def representation_type(cls) -> type:
    return MillisInstant

  @classmethod
  def urn(cls):
    return "beam:logical_type:javasdk_date:v1"

  @classmethod
  def language_type(cls):
    return datetime.date

  def to_representation_type(self, value: datetime.date) -> Timestamp:
    return Timestamp.from_utc_datetime(
        datetime.datetime.combine(
            value, datetime.datetime.min.time(), tzinfo=datetime.timezone.utc))

  def to_language_type(self, value: Timestamp) -> datetime.date:
    return value.to_utc_datetime().date()

  @classmethod
  def argument_type(cls):
    return str

  def argument(self):
    return ""

  @classmethod
  def _from_typing(cls, typ):
    return cls()


@LogicalType._register_internal
class JdbcTimeType(LogicalType[datetime.time, MillisInstant, str]):
  """
  For internal use only; no backwards-compatibility guarantees.

  Support of Legacy JdbcIO TIME logical type. . Deemed to change when Java
  JDBCIO has been migrated to Beam portable logical types.
  """
  def __init__(self, argument=""):
    pass

  @classmethod
  def representation_type(cls) -> type:
    return MillisInstant

  @classmethod
  def urn(cls):
    return "beam:logical_type:javasdk_time:v1"

  @classmethod
  def language_type(cls):
    return datetime.time

  def to_representation_type(self, value: datetime.time) -> Timestamp:
    return Timestamp.from_utc_datetime(
        datetime.datetime.combine(
            datetime.datetime(1970, 1, 1), value, tzinfo=datetime.timezone.utc))

  def to_language_type(self, value: Timestamp) -> datetime.time:
    return value.to_utc_datetime().time()

  @classmethod
  def argument_type(cls):
    return str

  def argument(self):
    return ""

  @classmethod
  def _from_typing(cls, typ):
    return cls()


_TUPLE_NAMEDTUPLE_CACHE: dict[int, type] = {}


def _get_tuple_namedtuple(n: int) -> type:
  cls = _TUPLE_NAMEDTUPLE_CACHE.get(n)
  if cls is None:
    cls = NamedTuple(f"_FixedTuple{n}", [(f"f{i}", object) for i in range(n)])
    _TUPLE_NAMEDTUPLE_CACHE[n] = cls
  return cls


@LogicalType._register_internal
class FixedTupleLogicalType(NoArgumentLogicalType[tuple, Any]):
  """Logical type representing fixed-length Python tuples backed by a Row."""
  def __init__(self, tuple_types: Sequence[type] = ()):
    self._tuple_types = tuple(tuple_types)
    self._namedtuple_cls = _get_tuple_namedtuple(len(self._tuple_types))

  @classmethod
  def urn(cls):
    return FIXED_TUPLE_URN

  def language_type(self=None):
    if self is None or not self._tuple_types:
      return tuple
    return tuple[self._tuple_types]

  def representation_type(self):
    if not self._tuple_types:
      from apache_beam.pvalue import Row
      return Row
    fields = [(f"f{i}", t) for i, t in enumerate(self._tuple_types)]
    options = []
    st = SchemaTranslation(schema_registry=SCHEMA_REGISTRY)
    if not any(st.typing_to_runner_api(t).nullable for t in self._tuple_types):
      options.append((_SCHEMA_OPTION_STATIC_ENCODING, True))
    return row_type.RowTypeConstraint.from_fields(
        fields, schema_options=options)

  def to_representation_type(self, value):
    if len(value) != len(self._tuple_types):
      raise ValueError(
          f"Tuple length mismatch: expected {len(self._tuple_types)}, "
          f"got {len(value)}")
    return self._namedtuple_cls(*value)

  def to_language_type(self, value):
    return tuple(value)

  @classmethod
  def _from_runner_api(cls, logical_type_proto):
    if logical_type_proto.HasField("representation"):
      row_schema = logical_type_proto.representation.row_type.schema
      return cls([typing_from_runner_api(f.type) for f in row_schema.fields])
    return cls()


@LogicalType._register_internal
class VarTupleLogicalType(NoArgumentLogicalType[tuple, Sequence]):
  """Logical type representing variable-length Python tuples backed by an Array."""
  def __init__(self, elem_type: type = object):
    self._elem_type = elem_type

  @classmethod
  def urn(cls):
    return VAR_TUPLE_URN

  def language_type(self=None):
    if self is None or self._elem_type is object:
      return tuple
    return tuple[self._elem_type, ...]

  def representation_type(self):
    return Sequence[self._elem_type]

  def to_representation_type(self, value):
    return value

  def to_language_type(self, value):
    return tuple(value)

  @classmethod
  def _from_runner_api(cls, logical_type_proto):
    if logical_type_proto.HasField("representation"):
      elem_type = logical_type_proto.representation.array_type.element_type
      return cls(typing_from_runner_api(elem_type))
    return cls()


def _format_type_name(obj: Any) -> str:
  if isinstance(obj, type):
    return f"{obj.__module__}.{obj.__qualname__}"
  return type(obj).__qualname__


def _is_dunder(part: str) -> bool:
  return part.startswith("__") and part.endswith("__")


def _is_concrete_proto_type(obj: Any) -> bool:
  """Returns whether obj is a non-map-entry protobuf message class."""
  if not (isinstance(obj, type) and issubclass(obj, proto_utils.message_types)):
    return False
  descriptor = getattr(obj, "DESCRIPTOR", None)
  return (
      isinstance(descriptor, proto_descriptor.Descriptor) and
      not descriptor.GetOptions().map_entry)


def _resolve_proto_path(path: Any) -> type[Any]:
  """Resolves '<module>:<dotted_qualname>' to a concrete proto class."""
  if not isinstance(path, str):
    raise ValueError(
        f"Invalid proto path of type {_format_type_name(path)}: "
        "expected '<module>:<qualname>'.")
  if ":" not in path:
    raise ValueError(
        f"Invalid proto path {path!r}: expected '<module>:<qualname>'.")
  module_name, qualname = path.split(":", 1)
  module_parts = module_name.split(".")
  qualname_parts = qualname.split(".")
  if (module_parts[0] == "__main__" or
      not all(p.isidentifier() and not _is_dunder(p) for p in module_parts) or
      not all(p.isascii() and p.isidentifier() and not _is_dunder(p)
              for p in qualname_parts)):
    raise ValueError(
        f"Invalid proto path {path!r}: expected valid module and qualname.")
  try:
    obj: Any = importlib.import_module(module_name)
    for attr in qualname_parts:
      obj = getattr(obj, attr)
      if not _is_concrete_proto_type(obj):
        raise ValueError(
            f"Resolved object for {path!r} is not a concrete protobuf message "
            f"class: {_format_type_name(obj)}")
  except (ImportError, AttributeError) as e:
    raise ValueError(f"Could not resolve proto class {path!r}: {e}") from e
  return obj


@LogicalType._register_internal  # pylint: disable=protected-access
class ProtoLogicalType(LogicalType[Any, bytes, str]):
  """Logical type representing a concrete protobuf message class."""
  def __init__(self, proto_path: str):
    self._proto_cls = _resolve_proto_path(proto_path)
    self._proto_path = proto_path

  @classmethod
  def _from_typing(cls, typ: Any) -> "ProtoLogicalType":
    if not _is_concrete_proto_type(typ):
      raise ValueError(
          "Expected a concrete protobuf message class, "
          f"got {_format_type_name(typ)}.")
    module_name = getattr(typ, "__module__", None)
    if not module_name or module_name == "__main__":
      raise ValueError(
          f"Protobuf message class {_format_type_name(typ)} is not in an "
          f"importable module ({module_name!r}).")
    # Walk DESCRIPTOR.containing_type because C-extension/upb nested protobuf
    # classes omit enclosing class names from __qualname__.
    parts = []
    desc = typ.DESCRIPTOR
    while desc is not None:
      parts.append(desc.name)
      desc = desc.containing_type
    path = f"{module_name}:{'.'.join(reversed(parts))}"
    logical_type = cls(path)
    if logical_type._proto_cls is not typ:
      raise ValueError(
          f"Resolved {path!r} to "
          f"{_format_type_name(logical_type._proto_cls)}, "
          f"not {_format_type_name(typ)}.")
    return logical_type

  @classmethod
  def urn(cls) -> str:
    return PROTO_URN

  @classmethod
  def representation_type(cls) -> type[Any]:
    return bytes

  @classmethod
  def argument_type(cls) -> type[Any]:
    return str

  def language_type(self=None) -> Optional[type[Any]]:
    if self is None:
      return None
    return self._proto_cls

  def argument(self) -> str:
    return self._proto_path

  def to_representation_type(self, value: Any) -> bytes:
    if not isinstance(value, self._proto_cls):
      raise TypeError(
          f"Expected instance of {_format_type_name(self._proto_cls)}, "
          f"got {_format_type_name(value)}.")
    return value.SerializePartialToString(deterministic=True)

  def to_language_type(self, value: bytes) -> Any:
    msg = self._proto_cls()
    msg.ParseFromString(value)
    return msg

  @classmethod
  def _from_runner_api(cls, logical_type_proto):
    arg_type = logical_type_proto.argument_type.WhichOneof("type_info")
    if (arg_type != "atomic_type" or
        logical_type_proto.argument_type.atomic_type != schema_pb2.STRING):
      if arg_type == "atomic_type":
        atomic_val = logical_type_proto.argument_type.atomic_type
        try:
          detail = f"atomic_type={schema_pb2.AtomicType.Name(atomic_val)}"
        except ValueError:
          detail = f"atomic_type={atomic_val}"
      else:
        detail = f"argument_type={arg_type!r}"
      raise ValueError(f"{PROTO_URN} requires a STRING argument, got {detail}.")
    return cls(logical_type_proto.argument.atomic_value.string)

  def __eq__(self, other: Any) -> bool:
    return (type(self) is type(other) and self._proto_cls is other._proto_cls)

  def __hash__(self) -> int:
    return hash((type(self), self._proto_cls))

  def __reduce__(self):
    return (type(self), (self._proto_path, ))
