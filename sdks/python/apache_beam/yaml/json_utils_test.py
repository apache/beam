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

import collections
import dataclasses
import datetime
import decimal
import json
import unittest
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Any
from typing import NamedTuple
from typing import Optional

import apache_beam as beam
from apache_beam.portability.api import schema_pb2
from apache_beam.typehints import schemas
from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import MIN_TIMESTAMP
from apache_beam.utils.timestamp import DateTime
from apache_beam.utils.timestamp import Timestamp
from apache_beam.yaml import json_utils

try:
  import jsonschema
except ImportError:
  jsonschema = None


class Nested(NamedTuple):
  time: Optional[Timestamp]


@dataclasses.dataclass
class Visit:
  day: datetime.date
  note: Optional[str] = None


class Event(NamedTuple):
  id: int
  time: Optional[Timestamp] = None
  local_time: Optional[DateTime] = None
  day: Optional[datetime.date] = None
  clock: Optional[datetime.time] = None
  price: Optional[decimal.Decimal] = None
  history: Optional[Sequence[Optional[Timestamp]]] = None
  by_name: Optional[Mapping[str, datetime.date]] = None
  nested: Optional[Nested] = None
  days: Optional[tuple[datetime.date, ...]] = None
  pair: Optional[tuple[int, datetime.date]] = None
  visits: Optional[tuple[Visit, ...]] = None
  anything: Any = None


class JsonUtilsTest(unittest.TestCase):
  def test_json_to_row_with_missing_optional_field(self):
    beam_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(
                name='event_subtype',
                type=schema_pb2.FieldType(
                    atomic_type=schema_pb2.STRING, nullable=True)),
        ])
    beam_type = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(schema=beam_schema))
    converter = json_utils.json_to_row(beam_type)
    json_data = {'id': '123'}
    beam_row = converter(json_data)
    self.assertEqual(beam_row, beam.Row(id='123', event_subtype=None))

  def test_json_to_row_with_missing_optional_object(self):
    nested_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='nested_id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
        ])
    beam_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(
                name='nested',
                type=schema_pb2.FieldType(
                    row_type=schema_pb2.RowType(schema=nested_schema),
                    nullable=True)),
        ])
    beam_type = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(schema=beam_schema))
    converter = json_utils.json_to_row(beam_type)
    json_data = {'id': '123'}
    beam_row = converter(json_data)
    self.assertEqual(beam_row, beam.Row(id='123', nested=None))

  def test_json_to_row_with_missing_optional_array(self):
    beam_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(
                name='items',
                type=schema_pb2.FieldType(
                    array_type=schema_pb2.ArrayType(
                        element_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING)),
                    nullable=True)),
        ])
    beam_type = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(schema=beam_schema))
    converter = json_utils.json_to_row(beam_type)
    json_data = {'id': '123'}
    beam_row = converter(json_data)
    self.assertEqual(beam_row, beam.Row(id='123', items=None))

  def test_json_to_row_with_all_fields(self):
    nested_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='nested_id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
        ])
    beam_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(
                name='event_subtype',
                type=schema_pb2.FieldType(
                    atomic_type=schema_pb2.STRING, nullable=True)),
            schema_pb2.Field(
                name='nested',
                type=schema_pb2.FieldType(
                    row_type=schema_pb2.RowType(schema=nested_schema),
                    nullable=True)),
            schema_pb2.Field(
                name='items',
                type=schema_pb2.FieldType(
                    array_type=schema_pb2.ArrayType(
                        element_type=schema_pb2.FieldType(
                            atomic_type=schema_pb2.STRING)),
                    nullable=True)),
        ])
    beam_type = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(schema=beam_schema))
    converter = json_utils.json_to_row(beam_type)
    json_data = {
        'id': '123',
        'event_subtype': 'subtype_val',
        'nested': {
            'nested_id': 'nested_123'
        },
        'items': ['a', 'b', 'c']
    }
    beam_row = converter(json_data)
    expected_row = beam.Row(
        id='123',
        event_subtype='subtype_val',
        nested=beam.Row(nested_id='nested_123'),
        items=['a', 'b', 'c'])
    self.assertEqual(beam_row, expected_row)

  def test_json_to_row_with_missing_required_field(self):
    beam_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='id',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
            schema_pb2.Field(
                name='required_field',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING)),
        ])
    beam_type = schema_pb2.FieldType(
        row_type=schema_pb2.RowType(schema=beam_schema))
    converter = json_utils.json_to_row(beam_type)
    json_data = {'id': '123'}
    with self.assertRaises(KeyError):
      converter(json_data)

  def test_validate_compatible(self):
    from apache_beam.yaml.json_utils import _validate_compatible

    # Compatible cases
    _validate_compatible({'type': 'string'}, {'type': 'string'})
    _validate_compatible(
        {
            'type': 'object', 'properties': {
                'f': {
                    'type': 'string'
                }
            }
        }, {
            'type': 'object', 'properties': {
                'f': {
                    'type': 'string'
                }
            }
        })

    # Incompatible types
    with self.assertRaisesRegex(ValueError, 'Incompatible types'):
      _validate_compatible({'type': 'string'}, {'type': 'integer'})

    # Missing property
    with self.assertRaisesRegex(ValueError, 'Missing or unknown property'):
      _validate_compatible({
          'type': 'object', 'properties': {}
      },
                           {
                               'type': 'object',
                               'properties': {
                                   'f': {
                                       'type': 'string'
                                   }
                               },
                               'required': ['f']
                           })

    # Incompatible property type
    with self.assertRaisesRegex(ValueError, 'Incompatible schema for \'f\''):
      _validate_compatible(
          {
              'type': 'object', 'properties': {
                  'f': {
                      'type': 'integer'
                  }
              }
          }, {
              'type': 'object', 'properties': {
                  'f': {
                      'type': 'string'
                  }
              }
          })

  def test_validate_compatible_map(self):
    from apache_beam.yaml.json_utils import _validate_compatible

    # Compatible maps
    _validate_compatible(
        {
            'type': 'object', 'additionalProperties': {
                'type': 'string'
            }
        }, {
            'type': 'object', 'additionalProperties': {
                'type': 'string'
            }
        })

    # Incompatible map values
    with self.assertRaisesRegex(ValueError, 'Incompatible types'):
      _validate_compatible(
          {
              'type': 'object', 'additionalProperties': {
                  'type': 'string'
              }
          }, {
              'type': 'object', 'additionalProperties': {
                  'type': 'integer'
              }
          })

    # Map vs Object
    with self.assertRaisesRegex(ValueError,
                                'Incompatible types: map vs object'):
      _validate_compatible(
          {
              'type': 'object', 'additionalProperties': {
                  'type': 'string'
              }
          }, {
              'type': 'object', 'properties': {}, 'additionalProperties': False
          })

  def test_validate_compatible_extra_properties(self):
    from apache_beam.yaml.json_utils import _validate_compatible

    # Extra properties in weak_schema should be allowed if strong_schema
    # doesn't explicitly forbid them (default additionalProperties=True).
    _validate_compatible({
        'type': 'object', 'properties': {
            'extra': {
                'type': 'string'
            }
        }
    }, {
        'type': 'object', 'properties': {}
    })

    # But if strong_schema says additionalProperties: False, it should raise.
    with self.assertRaisesRegex(ValueError, 'Prohibited property'):
      _validate_compatible(
          {
              'type': 'object', 'properties': {
                  'extra': {
                      'type': 'string'
                  }
              }
          }, {
              'type': 'object', 'properties': {}, 'additionalProperties': False
          })

  def test_json_type_to_beam_type_nullable(self):
    self.assertEqual(
        json_utils.json_type_to_beam_type({'type': ['string', 'null']}),
        schema_pb2.FieldType(atomic_type=schema_pb2.STRING, nullable=True))
    self.assertEqual(
        json_utils.json_type_to_beam_type({
            'type': 'integer', 'nullable': True
        }),
        schema_pb2.FieldType(atomic_type=schema_pb2.INT64, nullable=True))
    nullable_obj = json_utils.json_type_to_beam_type({
        'type': ['object', 'null'],
        'properties': {
            'a': {
                'type': 'string'
            }
        },
        'required': ['a'],
    })
    self.assertTrue(nullable_obj.nullable)
    self.assertFalse(nullable_obj.row_type.schema.fields[0].type.nullable)
    with self.assertRaisesRegex(ValueError, 'Unable to convert'):
      json_utils.json_type_to_beam_type({'type': ['string', 'integer']})

  def _event_to_json(self, event):
    formatter = json_utils.json_formater(
        schemas.schema_from_element_type(Event))
    return json.loads(formatter(event))

  def test_json_formater_logical_types(self):
    time = Timestamp.from_rfc3339('2024-01-02T03:04:05.678Z')
    day = datetime.date(2024, 1, 2)
    event = Event(
        id=1,
        time=time,
        local_time=DateTime.from_datetime(
            datetime.datetime(2024, 1, 2, 3, 4, 5)),
        day=day,
        price=decimal.Decimal('1.25'),
        clock=datetime.time(3, 4, 5),
        history=[time, None],
        by_name={'a': day},
        nested=Nested(time=time),
        days=(day, ),
        pair=(1, day),
        anything={
            'row': beam.Row(day=day, missing=None), 'times': [time]
        })
    self.assertEqual(
        self._event_to_json(event),
        {
            'id': 1,
            'time': '2024-01-02T03:04:05.678000Z',
            'local_time': '2024-01-02T03:04:05',
            'day': '2024-01-02',
            'price': 1.25,
            'clock': '03:04:05',
            'history': ['2024-01-02T03:04:05.678000Z', None],
            'by_name': {
                'a': '2024-01-02'
            },
            'nested': {
                'time': '2024-01-02T03:04:05.678000Z'
            },
            'days': ['2024-01-02'],
            'pair': [1, '2024-01-02'],
            'anything': {
                'row': {
                    'day': '2024-01-02'
                },
                'times': ['2024-01-02T03:04:05.678000Z'],
            },
        })

  def test_json_formater_timestamps_outside_datetime_range(self):
    # ExtractWindowingInfo emits these for the global window.
    self.assertEqual(
        self._event_to_json(
            Event(id=1, time=MIN_TIMESTAMP, history=[MAX_TIMESTAMP])),
        {
            'id': 1,
            'time': '-290308-12-21T19:59:05.225000Z',
            'history': ['294247-01-10T04:00:54.775000Z'],
        })
    # The fraction can be finer than microseconds, or zero.
    self.assertEqual(
        self._event_to_json(
            Event(
                id=1,
                time=MIN_TIMESTAMP.to_precision(9),
                history=[
                    MAX_TIMESTAMP.to_precision(9),
                    Timestamp(seconds=MAX_TIMESTAMP.seconds()).to_precision(9),
                ])),
        {
            'id': 1,
            'time': '-290308-12-21T19:59:05.225000000Z',
            'history': [
                '294247-01-10T04:00:54.775000000Z', '294247-01-10T04:00:54Z'
            ],
        })

  def test_json_formater_dataclasses_and_sequences(self):
    visit = Visit(day=datetime.date(2024, 1, 2), note='ok')
    self.assertEqual(
        self._event_to_json(
            Event(
                id=1,
                visits=(visit, ),
                anything=[
                    visit,
                    range(2),
                    collections.deque([visit.day]),
                    Nested(time=Timestamp(0)),
                ])),
        {
            'id': 1,
            'visits': [{
                'day': '2024-01-02', 'note': 'ok'
            }],
            'anything': [
                {
                    'day': '2024-01-02', 'note': 'ok'
                },
                [0, 1],
                ['2024-01-02'],
                {
                    'time': '1970-01-01T00:00:00Z'
                },
            ],
        })

  def test_json_formater_rejects_unsupported_sequences(self):
    for value in (b'abc',
                  bytearray(b'abc'),
                  memoryview(b'abc'),
                  collections.UserString('abc')):
      with self.subTest(type=type(value)):
        with self.assertRaisesRegex(TypeError, 'not JSON serializable'):
          self._event_to_json(Event(id=1, anything=[value]))

  def test_json_formater_null_fields(self):
    self.assertEqual(self._event_to_json(Event(id=1)), {'id': 1})
    # Empty values are not null, so they are kept.
    self.assertEqual(
        self._event_to_json(
            Event(id=1, history=[], by_name={}, nested=Nested(time=None))), {
                'id': 1, 'history': [], 'by_name': {}, 'nested': {}
            })

  def test_json_formater_rejects_non_finite_decimals(self):
    for price in ('NaN', 'Infinity', '-Infinity', '1e309'):
      with self.subTest(price=price):
        with self.assertRaisesRegex(ValueError, 'Json number'):
          self._event_to_json(Event(id=1, price=decimal.Decimal(price)))

  @unittest.skipIf(jsonschema is None, "Yaml dependencies not installed")
  def test_row_validator_null_and_logical_fields(self):
    string = {'type': 'string'}
    validate = json_utils.row_validator(
        schemas.schema_from_element_type(Event),
        {
            'type': 'object',
            'properties': {
                'id': {
                    'type': 'integer'
                },
                'time': string,
                'local_time': string,
                'day': string,
                'clock': string,
                'price': {
                    'type': 'number'
                },
                'history': {
                    'type': 'array', 'items': string
                },
                'by_name': {
                    'type': 'object', 'additionalProperties': string
                },
                'nested': {
                    'type': 'object',
                    'properties': {
                        'time': string
                    },
                    'required': ['time']
                },
                'days': {
                    'type': 'array', 'items': string
                },
            }
        })
    validate(Event(id=1))
    validate(
        Event(
            id=1,
            time=Timestamp(0),
            local_time=DateTime(0, 0),
            day=datetime.date(2024, 1, 2),
            clock=datetime.time(3, 4, 5),
            price=decimal.Decimal('1.25'),
            history=[Timestamp(0)],
            by_name={'a': datetime.date(2024, 1, 2)},
            nested=Nested(time=Timestamp(0)),
            days=(datetime.date(2024, 1, 2), )))
    with self.assertRaisesRegex(jsonschema.ValidationError, 'time'):
      validate(Event(id=1, nested=Nested(time=None)))

  @unittest.skipIf(jsonschema is None, "Yaml dependencies not installed")
  def test_row_validator_map_fields(self):
    def validate(value_type, value, **field_schema):
      row_type = NamedTuple('MapRow', [('field', Mapping[str, value_type])])
      json_utils.row_validator(
          schemas.schema_from_element_type(row_type),
          {
              'type': 'object',
              'properties': {
                  'field': {
                      'type': 'object', **field_schema
                  }
              }
          })(
              row_type(field={'a': value}))

    for value_type, value in [(str, 'x'),
                              (datetime.date, datetime.date(2024, 1, 2))]:
      with self.subTest(value_type=value_type):
        validate(value_type, value)
        validate(value_type, value, additionalProperties=True)
        validate(value_type, value, additionalProperties={})
        validate(value_type, value, additionalProperties={'type': 'string'})
        with self.assertRaisesRegex(ValueError, "'field'") as cm:
          validate(value_type, value, additionalProperties=False)
        self.assertIn('map vs object', str(cm.exception.__cause__))
    with self.assertRaisesRegex(ValueError, "'field'"):
      validate(str, 'x', additionalProperties={'type': 'integer'})


if __name__ == '__main__':
  unittest.main()
