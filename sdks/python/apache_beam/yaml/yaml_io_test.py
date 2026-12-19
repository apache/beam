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

import datetime
import gzip
import io
import json
import logging
import os
import shutil
import tempfile
import unittest
from typing import Optional

import fastavro
import mock

import apache_beam as beam
from apache_beam.coders.row_coder import RowCoder
from apache_beam.io.gcp.pubsub import PubsubMessage
from apache_beam.testing.util import AssertThat
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.typehints import schemas as schema_utils
from apache_beam.utils import subprocess_server
from apache_beam.utils.timestamp import Timestamp
from apache_beam.yaml import yaml_io
from apache_beam.yaml.yaml_transform import YamlTransform
from apache_beam.yaml.yaml_transform import expand_pipeline

try:
  import jsonschema
except ImportError:
  jsonschema = None


class FakeReadFromPubSub:
  def __init__(
      self,
      topic,
      messages,
      subscription=None,
      id_attribute=None,
      timestamp_attribute=None):
    self._topic = topic
    self._subscription = subscription
    self._messages = messages
    self._id_attribute = id_attribute
    self._timestamp_attribute = timestamp_attribute

  def __call__(
      self,
      *,
      topic,
      subscription,
      with_attributes,
      id_label,
      timestamp_attribute):
    assert topic == self._topic
    assert id_label == self._id_attribute
    assert timestamp_attribute == self._timestamp_attribute
    assert subscription == self._subscription
    if with_attributes:
      data = self._messages
    else:
      data = [x.data for x in self._messages]
    return beam.Create(data)


class FakeWriteToPubSub:
  def __init__(
      self, topic, messages, id_attribute=None, timestamp_attribute=None):
    self._topic = topic
    self._messages = messages
    self._id_attribute = id_attribute
    self._timestamp_attribute = timestamp_attribute

  def __call__(self, topic, *, with_attributes, id_label, timestamp_attribute):
    assert topic == self._topic
    assert with_attributes is True
    assert id_label == self._id_attribute
    assert timestamp_attribute == self._timestamp_attribute
    return AssertThat(equal_to(self._messages))


@unittest.skipIf(jsonschema is None, "Yaml dependencies not installed")
class YamlPubSubTest(unittest.TestCase):
  def test_simple_read(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'}),
                                    PubsubMessage(b'msg2',
                                                  {'attr': 'value2'})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: RAW
            ''')
        assert_that(
            result,
            equal_to([beam.Row(payload=b'msg1'), beam.Row(payload=b'msg2')]))

  def test_simple_read_string(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage('äter'.encode('utf-8'),
                                                  {'attr': 'value1'}),
                                    PubsubMessage('köttbullar'.encode('utf-8'),
                                                  {'attr': 'value2'})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: STRING
            ''')
        assert_that(
            result,
            equal_to([beam.Row(payload='äter'),
                      beam.Row(payload='köttbullar')]))

  def test_read_with_attribute(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'}),
                                    PubsubMessage(b'msg2',
                                                  {'attr': 'value2'})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: RAW
              attributes: [attr]
            ''')
        assert_that(
            result,
            equal_to([
                beam.Row(payload=b'msg1', attr='value1'),
                beam.Row(payload=b'msg2', attr='value2')
            ]))

  def test_read_with_attribute_map(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'}),
                                    PubsubMessage(b'msg2',
                                                  {'attr': 'value2'})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: RAW
              attributes_map: attrMap
            ''')
        assert_that(
            result,
            equal_to([
                beam.Row(payload=b'msg1', attrMap={'attr': 'value1'}),
                beam.Row(payload=b'msg2', attrMap={'attr': 'value2'})
            ]))

  def test_read_with_publish_time_field(self):
    publish_time_1 = datetime.datetime(
        2018, 3, 12, 13, 37, 1, 234567, tzinfo=datetime.timezone.utc)
    publish_time_2 = datetime.datetime(
        2018, 3, 12, 13, 38, 2, 345678, tzinfo=datetime.timezone.utc)
    publish_time_3 = Timestamp.from_utc_datetime(
        datetime.datetime(
            2018, 3, 12, 13, 39, 3, 456789, tzinfo=datetime.timezone.utc))
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'},
                                                  publish_time=publish_time_1),
                                    PubsubMessage(b'msg2', {'attr': 'value2'},
                                                  publish_time=publish_time_2),
                                    PubsubMessage(b'msg3', {'attr': 'value3'},
                                                  publish_time=publish_time_3),
                                    PubsubMessage(b'msg4',
                                                  {'attr': 'value4'})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: RAW
              publish_time_field: publish_time
            ''')
        assert_that(
            result,
            equal_to([
                beam.Row(
                    payload=b'msg1',
                    publish_time=Timestamp.from_utc_datetime(publish_time_1)),
                beam.Row(
                    payload=b'msg2',
                    publish_time=Timestamp.from_utc_datetime(publish_time_2)),
                beam.Row(payload=b'msg3', publish_time=publish_time_3),
                beam.Row(payload=b'msg4', publish_time=None)
            ]))

  def test_read_with_attributes_and_publish_time_field(self):
    publish_time_1 = Timestamp.from_utc_datetime(
        datetime.datetime(
            2018, 3, 12, 13, 37, 1, 234567, tzinfo=datetime.timezone.utc))
    publish_time_2 = Timestamp.from_utc_datetime(
        datetime.datetime(
            2018, 3, 12, 13, 38, 2, 345678, tzinfo=datetime.timezone.utc))
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'},
                                                  publish_time=publish_time_1),
                                    PubsubMessage(b'msg2', {'attr': 'value2'},
                                                  publish_time=publish_time_2)
                                    ])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: RAW
              attributes: [attr]
              attributes_map: attrMap
              publish_time_field: publish_time
            ''')
        assert_that(
            result,
            equal_to([
                beam.Row(
                    payload=b'msg1',
                    attr='value1',
                    attrMap={'attr': 'value1'},
                    publish_time=publish_time_1),
                beam.Row(
                    payload=b'msg2',
                    attr='value2',
                    attrMap={'attr': 'value2'},
                    publish_time=publish_time_2)
            ]))

  def test_read_with_empty_publish_time_field(self):
    for publish_time_field in ('', '   '):
      with self.subTest(publish_time_field=publish_time_field):
        with self.assertRaisesRegex(
            ValueError, 'publish_time_field must be a non-empty field name'):
          with beam.Pipeline(
              options=beam.options.pipeline_options.PipelineOptions(
                  pickle_library='cloudpickle')) as p:
            _ = p | YamlTransform(
                '''
                type: ReadFromPubSub
                config:
                  topic: my_topic
                  format: RAW
                  publish_time_field: "%s"
                ''' % publish_time_field)

  def test_read_with_id_attribute(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'}),
                                    PubsubMessage(b'msg2', {'attr': 'value2'})],
                          id_attribute='some_attr')):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: RAW
              id_attribute: some_attr
            ''')
        assert_that(
            result,
            equal_to([beam.Row(payload=b'msg1'), beam.Row(payload=b'msg2')]))

  _avro_schema = {
      'type': 'record',
      'name': 'ec',
      'fields': [{
          'name': 'label', 'type': 'string'
      }, {
          'name': 'rank', 'type': 'int'
      }]
  }

  def _encode_avro(self, data):
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, self._avro_schema, data)
    buffer.seek(0)
    return buffer.read()

  def test_read_avro(self):

    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch(
          'apache_beam.io.ReadFromPubSub',
          FakeReadFromPubSub(
              topic='my_topic',
              messages=[PubsubMessage(self._encode_avro({'label': '37a',
                                                         'rank': 1}), {}),
                        PubsubMessage(self._encode_avro({'label': '389a',
                                                         'rank': 2}), {})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: AVRO
              schema: %s
            ''' % json.dumps(self._avro_schema))
        assert_that(
            result,
            equal_to([
                beam.Row(label='37a', rank=1),  # linebreak
                beam.Row(label='389a', rank=2)
            ]))

  def test_read_json(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(
                              b'{"generator": {"x": 0, "y": 0}, "rank": 1}',
                              {'weierstrass': 'y^2+y=x^3-x', 'label': '37a'})
                                    ])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: JSON
              schema:
                type: object
                properties:
                  generator:
                    type: object
                    properties:
                      x: {type: integer}
                      y: {type: integer}
                  rank: {type: integer}
              attributes: [label]
              attributes_map: other
            ''')
        assert_that(
            result,
            equal_to([
                beam.Row(
                    generator=beam.Row(x=0, y=0),
                    rank=1,
                    label='37a',
                    other={
                        'label': '37a', 'weierstrass': 'y^2+y=x^3-x'
                    })
            ]))

  def test_read_json_with_error_handling(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch(
          'apache_beam.io.ReadFromPubSub',
          FakeReadFromPubSub(topic='my_topic',
                             messages=[PubsubMessage('{"some_int": 123}',
                                                     attributes={}),
                                       PubsubMessage('unparsable',
                                                     attributes={})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: JSON
              schema:
                type: object
                properties:
                  some_int: {type: integer}
              error_handling:
                output: errors
            ''')
        assert_that(
            result['good'],
            equal_to([beam.Row(some_int=123)]),
            label='CheckGood')
        assert_that(
            result['errors'] | beam.Map(lambda error: error.element),
            equal_to(['unparsable']),
            label='CheckErrors')

  def test_read_json_without_error_handling(self):
    with self.assertRaises(Exception):
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        with mock.patch(
            'apache_beam.io.ReadFromPubSub',
            FakeReadFromPubSub(topic='my_topic',
                               messages=[PubsubMessage('{"some_int": 123}',
                                                       attributes={}),
                                         PubsubMessage('unparsable',
                                                       attributes={})])):
          _ = p | YamlTransform(
              '''
              type: ReadFromPubSub
              config:
                topic: my_topic
                format: JSON
                schema:
                  type: object
                  properties:
                    some_int: {type: integer}
              ''')

  def test_read_json_with_bad_schema(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage('{"some_int": 123}',
                                                  attributes={}),
                                    PubsubMessage('{"some_int": "NOT"}',
                                                  attributes={})])):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: JSON
              schema:
                type: object
                properties:
                  some_int: {type: integer}
              error_handling:
                output: errors
            ''')
        assert_that(
            result['good'],
            equal_to([beam.Row(some_int=123)]),
            label='CheckGood')
        assert_that(
            result['errors'] | beam.Map(lambda error: error.element),
            equal_to(['{"some_int": "NOT"}']),
            label='CheckErrors')

  def test_simple_write(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.WriteToPubSub',
                      FakeWriteToPubSub(topic='my_topic',
                                        messages=[PubsubMessage(b'msg1', {}),
                                                  PubsubMessage(b'msg2', {})])):
        _ = (
            p | beam.Create([beam.Row(a=b'msg1'), beam.Row(a=b'msg2')])
            | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: RAW
            '''))

  def test_write_with_attribute(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.WriteToPubSub',
                      FakeWriteToPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(b'msg1', {'attr': 'value1'}),
                                    PubsubMessage(b'msg2',
                                                  {'attr': 'value2'})])):
        _ = (
            p | beam.Create([
                beam.Row(a=b'msg1', attr='value1'),
                beam.Row(a=b'msg2', attr='value2')
            ]) | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: RAW
              attributes: [attr]
            '''))

  def test_write_with_attribute_map(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.WriteToPubSub',
                      FakeWriteToPubSub(topic='my_topic',
                                        messages=[PubsubMessage(b'msg1',
                                                                {'a': 'b'}),
                                                  PubsubMessage(b'msg2',
                                                                {'c': 'd'})])):
        _ = (
            p | beam.Create([
                beam.Row(a=b'msg1', attrMap={'a': 'b'}),
                beam.Row(a=b'msg2', attrMap={'c': 'd'})
            ]) | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: RAW
              attributes_map: attrMap
            '''))

  def test_write_with_id_attribute(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.WriteToPubSub',
                      FakeWriteToPubSub(topic='my_topic',
                                        messages=[PubsubMessage(b'msg1', {}),
                                                  PubsubMessage(b'msg2', {})],
                                        id_attribute='some_attr')):
        _ = (
            p | beam.Create([beam.Row(a=b'msg1'), beam.Row(a=b'msg2')])
            | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: RAW
              id_attribute: some_attr
            '''))

  def test_write_avro(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch(
          'apache_beam.io.WriteToPubSub',
          FakeWriteToPubSub(
              topic='my_topic',
              messages=[PubsubMessage(self._encode_avro({'label': '37a',
                                                         'rank': 1}), {}),
                        PubsubMessage(self._encode_avro({'label': '389a',
                                                         'rank': 2}), {})])):
        _ = (
            p | beam.Create(
                [beam.Row(label='37a', rank=1), beam.Row(label='389a', rank=2)])
            | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: AVRO
            '''))

  def test_write_json(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      with mock.patch('apache_beam.io.WriteToPubSub',
                      FakeWriteToPubSub(
                          topic='my_topic',
                          messages=[PubsubMessage(
                              b'{"generator": {"x": 0, "y": 0}, "rank": 1}',
                              {'weierstrass': 'y^2+y=x^3-x', 'label': '37a'})
                                    ])):
        _ = (
            p | beam.Create([
                beam.Row(
                    label='37a',
                    generator=beam.Row(x=0, y=0),
                    rank=1,
                    other={'weierstrass': 'y^2+y=x^3-x'})
            ]) | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: JSON
              attributes: [label]
              attributes_map: other
            '''))

  def test_write_proto(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      data = [beam.Row(label='37a', rank=1), beam.Row(label='389a', rank=2)]
      coder = RowCoder(
          schema_utils.named_fields_to_schema([('label', str), ('rank', int)]))
      expected_messages = [PubsubMessage(coder.encode(r), {}) for r in data]
      with mock.patch('apache_beam.io.WriteToPubSub',
                      FakeWriteToPubSub(topic='my_topic',
                                        messages=expected_messages)):
        _ = (
            p | beam.Create(data) | YamlTransform(
                '''
            type: WriteToPubSub
            config:
              topic: my_topic
              format: PROTO
            '''))

  def test_read_proto(self):
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle')) as p:
      data = [beam.Row(label='37a', rank=1), beam.Row(label='389a', rank=2)]
      coder = RowCoder(
          schema_utils.named_fields_to_schema([('label', str), ('rank', int)]))
      expected_messages = [PubsubMessage(coder.encode(r), {}) for r in data]
      with mock.patch('apache_beam.io.ReadFromPubSub',
                      FakeReadFromPubSub(topic='my_topic',
                                         messages=expected_messages)):
        result = p | YamlTransform(
            '''
            type: ReadFromPubSub
            config:
              topic: my_topic
              format: PROTO
              schema:
                type: object
                properties:
                  label: {type: string}
                  rank: {type: integer}
            ''')
        assert_that(result, equal_to(data))


class YamlMatchAllTest(unittest.TestCase):
  def test_match_all_simple(self):
    with tempfile.TemporaryDirectory() as temp_dir:
      file1 = os.path.join(temp_dir, 'file1.txt')
      file2 = os.path.join(temp_dir, 'file2.txt')
      for f in [file1, file2]:
        with open(f, 'w') as fout:
          fout.write('data')

      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        result = (
            p
            | beam.Create(
                [beam.Row(pattern=os.path.join(temp_dir, 'file*.txt'))])
            | YamlTransform(
                '''
                type: MatchAll
                config:
                  file_pattern: pattern
                '''))
        paths = result | beam.Map(lambda row: row.path)
        assert_that(paths, equal_to([file1, file2]))

  def test_match_all_single_field_default(self):
    with tempfile.TemporaryDirectory() as temp_dir:
      file1 = os.path.join(temp_dir, 'file1.txt')
      with open(file1, 'w') as fout:
        fout.write('data')

      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        result = (
            p
            | beam.Create([beam.Row(my_sole_pattern=file1)])
            | YamlTransform(
                '''
                type: MatchAll
                '''))
        paths = result | beam.Map(lambda row: row.path)
        assert_that(paths, equal_to([file1]))

  def test_match_all_multiple_fields_error(self):
    with self.assertRaises(Exception):
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        _ = (
            p
            | beam.Create([beam.Row(pattern='foo', other_field='bar')])
            | YamlTransform(
                '''
                type: MatchAll
                '''))

  def test_match_all_empty_match_disallow_error(self):
    with self.assertRaises(Exception):
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        _ = (
            p
            | beam.Create([beam.Row(pattern='does_not_exist*.txt')])
            | YamlTransform(
                '''
                type: MatchAll
                config:
                  empty_match_treatment: DISALLOW
                '''))

  def test_match_all_invalid_field_error(self):
    with self.assertRaisesRegex(
        ValueError, "Field 'invalid_field' not found in input schema fields"):
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        _ = (
            p
            | beam.Create([beam.Row(pattern='foo')])
            | YamlTransform(
                '''
                type: MatchAll
                config:
                  file_pattern: invalid_field
                '''))

  def test_match_all_none_timestamp(self):
    from apache_beam.io.filesystem import FileMetadata

    class MockMatchAll(beam.PTransform):
      def expand(self, pcoll):
        return pcoll.pipeline | beam.Create([
            FileMetadata(
                path='file.txt',
                size_in_bytes=100,
                last_updated_in_seconds=None)
        ])

    with mock.patch('apache_beam.io.fileio.MatchAll',
                    return_value=MockMatchAll()):
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        result = (
            p
            | beam.Create([beam.Row(pattern='file.txt')])
            | YamlTransform(
                '''
                type: MatchAll
                '''))
        assert_that(
            result,
            equal_to([
                beam.Row(
                    path='file.txt',
                    size_in_bytes=100,
                    last_updated_in_seconds=None)
            ]))


class ReadFromBigQueryTest(unittest.TestCase):
  def test_query_without_schema_raises(self):
    from apache_beam.yaml.yaml_io import read_from_bigquery
    with self.assertRaisesRegex(ValueError, 'schema'):
      read_from_bigquery(query='SELECT id FROM dataset.table')

  def test_table_without_schema_ok(self):
    import unittest.mock as mock

    from apache_beam.yaml.yaml_io import read_from_bigquery
    with mock.patch('apache_beam.yaml.yaml_io.ReadFromBigQuery') as mock_rfbq:
      mock_rfbq.return_value = mock.MagicMock()
      read_from_bigquery(table='project:dataset.table')
      mock_rfbq.assert_called_once()
      call_kwargs = mock_rfbq.call_args[1]
      self.assertIsNone(call_kwargs.get('query_output_schema'))

  def test_query_with_schema_passes_through(self):
    import unittest.mock as mock

    from apache_beam.yaml.yaml_io import read_from_bigquery
    schema = {
        'fields': [
            {
                'name': 'id', 'type': 'INTEGER', 'mode': 'NULLABLE'
            },
        ]
    }
    with mock.patch('apache_beam.yaml.yaml_io.ReadFromBigQuery') as mock_rfbq:
      mock_rfbq.return_value = mock.MagicMock()
      read_from_bigquery(query='SELECT id FROM dataset.table', schema=schema)
      call_kwargs = mock_rfbq.call_args[1]
      self.assertEqual(call_kwargs['query_output_schema'], schema)

  def test_query_and_table_both_raises(self):
    from apache_beam.yaml.yaml_io import read_from_bigquery
    with self.assertRaises(AssertionError):
      read_from_bigquery(
          table='project:dataset.table',
          query='SELECT id FROM dataset.table',
          schema={'fields': []})


class FakeDicomSearch(beam.PTransform):
  def __init__(
      self, buffer_size=8, max_workers=5, client=None, credential=None):
    self.buffer_size = buffer_size
    self.max_workers = max_workers

  def expand(self, pcoll):
    def do_search(element):
      required = [
          'project_id',
          'region',
          'dataset_id',
          'dicom_store_id',
          'search_type',
      ]
      for key in required:
        if key not in element:
          return {
              'result': [],
              'status': 'Must have %s in the dict.' % key,
              'input': element,
              'success': False,
          }
      if element['search_type'] not in ('instances', 'studies', 'series'):
        return {
            'result': [],
            'status': (
                'Search type can only be "studies", '
                '"instances" or "series"'),
            'input': element,
            'success': False,
        }
      if element.get('project_id') == 'bad_project':
        return {
            'result': [],
            'status': 500,
            'input': element,
            'success': False,
        }
      params = element.get('params') or {}
      result = [{'PatientName': 'Alice', 'params': params}]
      return {
          'result': result,
          'status': 200,
          'input': element,
          'success': True,
      }

    return pcoll | beam.Map(do_search)


def _patch_dicom_search():
  """Install a fake dicomio module so tests do not require GCP extras."""
  import sys
  import types

  dicomio_mod = types.ModuleType('apache_beam.io.gcp.healthcare.dicomio')
  dicomio_mod.DicomSearch = FakeDicomSearch
  return mock.patch.dict(
      sys.modules, {'apache_beam.io.gcp.healthcare.dicomio': dicomio_mod})


class YamlDicomSearchTest(unittest.TestCase):
  def test_dicom_search_success(self):
    with _patch_dicom_search():
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        result = (
            p
            | beam.Create([
                beam.Row(
                    project_id='proj',
                    region='us-central1',
                    dataset_id='dataset',
                    dicom_store_id='store',
                    search_type='instances',
                    params={'PatientName': 'Alice'})
            ])
            | YamlTransform(
                '''
                type: DicomSearch
                '''))
        assert_that(
            result
            | beam.Map(
                lambda row:
                (row.status, json.loads(row.result)[0]['PatientName'])),
            equal_to([('200', 'Alice')]))

  def test_dicom_search_coerces_string_limit_offset(self):
    with _patch_dicom_search():
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        result = (
            p
            | beam.Create([
                beam.Row(
                    project_id='proj',
                    region='us-central1',
                    dataset_id='dataset',
                    dicom_store_id='store',
                    search_type='instances',
                    params={
                        'PatientName': 'Alice', 'limit': '500', 'offset': '0'
                    })
            ])
            | YamlTransform(
                '''
                type: DicomSearch
                '''))
        assert_that(
            result
            | beam.Map(
                lambda row: (
                    row.status, json.loads(row.result)[0]['params']['limit'],
                    json.loads(row.result)[0]['params']['offset'])),
            equal_to([('200', 500, 0)]))

  def test_dicom_search_with_error_handling(self):
    with _patch_dicom_search():
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          pickle_library='cloudpickle')) as p:
        result = (
            p
            | beam.Create([
                beam.Row(
                    project_id='proj',
                    region='us-central1',
                    dataset_id='dataset',
                    dicom_store_id='store',
                    search_type='instances'),
                beam.Row(
                    project_id='bad_project',
                    region='us-central1',
                    dataset_id='dataset',
                    dicom_store_id='store',
                    search_type='instances'),
            ])
            | YamlTransform(
                '''
                type: DicomSearch
                config:
                  error_handling:
                    output: errors
                '''))
        assert_that(
            result['good'] | beam.Map(lambda row: row.status),
            equal_to(['200']),
            label='CheckGood')
        assert_that(
            result['errors'] | beam.Map(lambda error: error.msg),
            equal_to(['DicomSearch failed with status: 500']),
            label='CheckErrors')

  def test_dicom_search_without_error_handling_raises(self):
    with self.assertRaises(Exception):
      with _patch_dicom_search():
        with beam.Pipeline(
            options=beam.options.pipeline_options.PipelineOptions(
                pickle_library='cloudpickle')) as p:
          _ = (
              p
              | beam.Create([
                  beam.Row(
                      project_id='bad_project',
                      region='us-central1',
                      dataset_id='dataset',
                      dicom_store_id='store',
                      search_type='instances')
              ])
              | YamlTransform(
                  '''
                  type: DicomSearch
                  '''))


class YamlDeltaTest(unittest.TestCase):
  def test_read_from_delta(self):
    from apache_beam.yaml.yaml_io import read_from_delta
    transform = read_from_delta(
        table="my_table", version=5, timestamp="2026-01-01T00:00:00Z")
    self.assertIsInstance(transform, beam.managed.Read)
    self.assertEqual(transform._source, "delta")

  def test_read_from_delta_cdc(self):
    from apache_beam.yaml.yaml_io import read_from_delta_cdc
    transform = read_from_delta_cdc(
        table="my_table",
        start_version=0,
        end_version=10,
        include_metadata_columns=["_change_type"])
    self.assertIsInstance(transform, beam.managed.Read)
    self.assertEqual(transform._source, "delta_cdc")


@unittest.skipIf(
    not os.path.exists(
        subprocess_server.JavaJarServer.path_to_dev_beam_jar(
            'sdks:java:io:expansion-service:shadowJar')),
    "Requires expansion service jars.")
class YamlKafkaTest(unittest.TestCase):
  def test_read_from_kafka_json_schema_expansion(self):
    # Regression test for https://github.com/apache/beam/issues/35186.
    # Verifies that ReadFromKafka expands with a nested JSON schema map without
    # UnsupportedOperationException.
    p = beam.Pipeline(
        options=beam.options.pipeline_options.PipelineOptions(
            pickle_library='cloudpickle'))
    expand_pipeline(
        p,
        '''
        pipeline:
          type: chain
          transforms:
            - type: ReadFromKafka
              name: ReadFromMyTopic
              config:
                format: JSON
                schema:
                  type: "object"
                  properties:
                    value: { type: "string" }
                topic: test
                bootstrap_servers: kafka:9092
                auto_offset_reset_config: earliest

            - type: LogForTesting
        ''')

  def test_read_from_kafka_avro_schema_expansion(self):
    # Verifies that ReadFromKafka expands with a nested AVRO schema map without
    # UnsupportedOperationException.
    p = beam.Pipeline(
        options=beam.options.pipeline_options.PipelineOptions(
            pickle_library='cloudpickle'))
    _ = p | YamlTransform(
        '''
        type: ReadFromKafka
        config:
          topic: my-topic
          bootstrap_servers: kafka:9092
          format: AVRO
          schema:
            type: record
            name: my_record
            fields:
              - name: bool
                type: boolean
        ''')


class YamlFileErrorHandlingTest(unittest.TestCase):
  def setUp(self):
    self.temp_dir = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.temp_dir)

  def write_file(self, name, content):
    path = os.path.join(self.temp_dir, name)
    with open(path, 'wb') as f:
      f.write(content)
    return path

  def read_with_errors(self, transform_type, path, extra_config=''):
    p = beam.Pipeline()
    result = p | YamlTransform(
        f'''
        type: {transform_type}
        config:
          path: {path}
          {extra_config}
          error_handling:
            output: errors
        ''')
    return p, result

  def test_read_csv_with_error_handling(self):
    path = self.write_file(
        'input.csv',
        b'# a "comment\n'
        b'name,count\n'
        b'a,1 # inline, comment\n'
        b'"b\nwith newline",2\n'
        b'c,not_a_number\n'
        b'd,4,extra\n'
        b'\xff,5\n'
        b'e,6\n')
    # Infer the column types from the first record only, so that the
    # 'not_a_number' record fails type conversion.
    with mock.patch.object(yaml_io, '_SAMPLE_SIZE', 1):
      p, result = self.read_with_errors(
          'ReadFromCsv',
          path,
          'comment: "#"\n          filename_column: source')
    self.assertEqual(
        result['good'].element_type.get_type_for('name'), Optional[str])
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', count=1, source=path),
              beam.Row(name='b\nwith newline', count=2, source=path),
              beam.Row(name='e', count=6, source=path),
          ]),
          label='CheckGood')
      assert_that(
          result['errors']
          | beam.Map(lambda e: (e.element.path, e.element.record)),
          equal_to([
              (path, 'c,not_a_number\n'),
              (path, 'd,4,extra\n'),
              (path, '\ufffd,5\n'),
          ]),
          label='CheckErrors')

  def test_read_csv_with_error_handling_without_filename_column(self):
    path = self.write_file('input.csv', b'name,count\na,1\nb,2,extra\n')
    p, result = self.read_with_errors('ReadFromCsv', path)
    with p:
      assert_that(
          result['good'],
          equal_to([beam.Row(name='a', count=1)]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to(['b,2,extra\n']),
          label='CheckErrors')

  def test_read_csv_with_error_handling_unclosed_quote(self):
    path = self.write_file(
        'input.csv',
        b'name,count\n'
        b'a,1\n'
        b'5"ft,3\n'
        b'"b,2\n'
        b'c,4,extra\n'
        b'd,5\n')
    # The unclosed quote is in the sample, and should not fail the read.
    p, result = self.read_with_errors('ReadFromCsv', path)
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', count=1),
              beam.Row(name='5"ft', count=3),
              beam.Row(name='d', count=5),
          ]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to(['"b,2\n', 'c,4,extra\n']),
          label='CheckErrors')

  def test_read_csv_with_error_handling_unclosed_quote_before_quote(self):
    path = self.write_file(
        'input.csv',
        b'name,count\n'
        b'a,1\n'
        b'"b,2\n'
        b'c,3\n'
        b'd,4\n'
        b'e,"5"\n'
        b'"f\ng",6\n')
    # The unclosed quote should not take c and d with it, up to the
    # quote on the e line. A real multi-line field (f, g) is still read.
    p, result = self.read_with_errors('ReadFromCsv', path)
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', count=1),
              beam.Row(name='c', count=3),
              beam.Row(name='d', count=4),
              beam.Row(name='e', count=5),
              beam.Row(name='f\ng', count=6),
          ]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to(['"b,2\n']),
          label='CheckErrors')

  def test_split_csv_records_ignores_comment_in_field_count(self):
    # A comment with a separator in it, after a multi-line field, does
    # not count as extra fields. A comment character inside a quoted
    # field is part of the field.
    lines = ['name,count # a,b,c\n', '"x\n', 'y",1 #c,d\n', '"p\n', '#q",2\n']
    self.assertEqual(
        list(yaml_io._split_csv_records(lines, comment='#')),
        ['name,count # a,b,c\n', '"x\ny",1 #c,d\n', '"p\n#q",2\n'])

  def test_read_compressed_csv_with_error_handling(self):
    path = self.write_file(
        'input.csv.gz', gzip.compress(b'name,count\na,1\nb,2,extra\n'))
    p, result = self.read_with_errors('ReadFromCsv', path)
    with p:
      assert_that(
          result['good'],
          equal_to([beam.Row(name='a', count=1)]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to(['b,2,extra\n']),
          label='CheckErrors')

  def test_read_compressed_json_with_error_handling(self):
    path = self.write_file(
        'input.json.gz', gzip.compress(b'{"name": "a"}\n{"name": \n'))
    p, result = self.read_with_errors('ReadFromJson', path)
    with p:
      assert_that(
          result['good'], equal_to([beam.Row(name='a')]), label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to(['{"name": \n']),
          label='CheckErrors')

  def test_read_json_with_error_handling(self):
    path = self.write_file(
        'input.json',
        b'{"name": "a", "count": 1}\n'
        b'{"name": "b", "count": \n'
        b'[{"name": "c", "count": 3}]\n'
        b'{"name": "c", "unknown": 3}\n'
        b'{"name": "d", "count": 4}\n')
    # Infer the columns from the first line only, so that the 'unknown'
    # field is not one of the columns.
    with mock.patch.object(yaml_io, '_SAMPLE_SIZE', 1):
      p, result = self.read_with_errors('ReadFromJson', path)
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', count=1),
              beam.Row(name='d', count=4),
          ]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to([
              '{"name": "b", "count": \n',
              '[{"name": "c", "count": 3}]\n',
              '{"name": "c", "unknown": 3}\n',
          ]),
          label='CheckErrors')

  def test_read_json_with_error_handling_checks_types(self):
    path = self.write_file(
        'input.json',
        b'{"name": "a", "count": 1, "flag": true, "score": 1.5}\n'
        b'{"name": "b", "count": 3.7, "flag": true, "score": 1.5}\n'
        b'{"name": "c", "count": "7", "flag": true, "score": 1.5}\n'
        b'{"name": "d", "count": true, "flag": true, "score": 1.5}\n'
        b'{"name": "e", "count": 1, "flag": "false", "score": 1.5}\n'
        b'{"name": "f", "count": 1, "flag": null, "score": 1.5}\n'
        b'{"name": "g", "count": 1, "flag": 0, "score": 1.5}\n'
        b'{"name": "h", "count": 1, "flag": true, "score": "2.5"}\n'
        b'{"name": 5, "count": 1, "flag": true, "score": 1.5}\n'
        b'{"name": "i", "count": 2, "flag": false, "score": 2}\n')
    # Infer the column types from the first line only.
    with mock.patch.object(yaml_io, '_SAMPLE_SIZE', 1):
      p, result = self.read_with_errors('ReadFromJson', path)
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', count=1, flag=True, score=1.5),
              beam.Row(name='i', count=2, flag=False, score=2.0),
          ]),
          label='CheckGood')
      assert_that(
          result['errors']
          | beam.Map(lambda e: json.loads(e.element.record)['name']),
          equal_to(['b', 'c', 'd', 'e', 'f', 'g', 'h', 5]),
          label='CheckErrors')

  def test_read_json_with_error_handling_skips_bad_lines_in_sample(self):
    path = self.write_file(
        'input.json',
        b'not json\n'
        b'["a", 1]\n'
        b'{"name": "a", "count": 1}\n'
        b'{"name": "b", "count": 2}\n')
    # The sample should skip the bad lines and use the first good one.
    with mock.patch.object(yaml_io, '_SAMPLE_SIZE', 1):
      p, result = self.read_with_errors('ReadFromJson', path)
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', count=1),
              beam.Row(name='b', count=2),
          ]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record.strip()),
          equal_to(['not json', '["a", 1]']),
          label='CheckErrors')

  def test_read_json_with_error_handling_rejects_nested_values(self):
    path = self.write_file(
        'input.json',
        b'{"name": "a", "meta": null}\n'
        b'{"name": "b", "meta": {"k": 1}}\n'
        b'{"name": "c", "meta": [1, 2]}\n'
        b'{"name": {"first": "d"}, "meta": "x"}\n'
        b'{"name": "e", "meta": "text"}\n')
    p, result = self.read_with_errors('ReadFromJson', path)
    with p:
      assert_that(
          result['good'],
          equal_to([
              beam.Row(name='a', meta=None),
              beam.Row(name='e', meta='text'),
          ]),
          label='CheckGood')
      assert_that(
          result['errors']
          | beam.Map(lambda e: e.msg.startswith('Nested JSON values')),
          equal_to([True, True, True]),
          label='CheckErrors')

  def test_split_csv_records_passes_undecodable_lines_in_order(self):
    bad1 = yaml_io._UndecodableLine(b'\xff,1\n', ValueError())
    bad2 = yaml_io._UndecodableLine(b'\xfe\n', ValueError())
    lines = ['name,count\n', bad1, 'a,1\n', '"b\n', bad2, '"c\nd",2\n']
    # Bad lines come out where they were read, instead of being kept
    # until the end, and they end an open record.
    self.assertEqual(
        list(yaml_io._split_csv_records(lines)),
        ['name,count\n', bad1, 'a,1\n', '"b\n', bad2, '"c\nd",2\n'])

  def test_read_json_with_error_handling_bad_utf8(self):
    path = self.write_file(
        'input.json', b'{"name": "a"}\n{"name": "\xff"}\n{"name": "b"}\n')
    p, result = self.read_with_errors('ReadFromJson', path)
    with p:
      assert_that(
          result['good'],
          equal_to([beam.Row(name='a'), beam.Row(name='b')]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.msg.startswith("'utf-8'")),
          equal_to([True]),
          label='CheckErrors')

  def test_read_with_error_handling_needs_output(self):
    path = self.write_file('input.json', b'{"name": "a"}\n')
    with self.assertRaisesRegex(ValueError, 'Missing output'):
      _ = beam.Pipeline() | yaml_io.read_from_json(
          path, error_handling={'outptu': 'errors'})

  def test_read_with_error_handling_output_cannot_be_good(self):
    path = self.write_file('input.csv', b'name\na\n')
    with self.assertRaisesRegex(ValueError, "cannot be named 'good'"):
      _ = beam.Pipeline() | yaml_io.read_from_csv(
          path, error_handling={'output': 'good'})

  def test_read_csv_with_error_handling_filename_column_is_a_column(self):
    path = self.write_file('input.csv', b'name,source\na,x\nb,y,extra\n')
    p, result = self.read_with_errors(
        'ReadFromCsv', path, extra_config='filename_column: source')
    with p:
      # The column is replaced with the file path, as without error_handling.
      assert_that(
          result['good'],
          equal_to([beam.Row(name='a', source=path)]),
          label='CheckGood')
      assert_that(
          result['errors'] | beam.Map(lambda e: e.element.record),
          equal_to(['b,y,extra\n']),
          label='CheckErrors')

  def test_read_csv_without_error_handling_fails(self):
    path = self.write_file('input.csv', b'name,count\na,1\nb,2,extra\n')
    with self.assertRaises(Exception):
      with beam.Pipeline() as p:
        _ = p | YamlTransform(
            f'''
            type: ReadFromCsv
            config:
              path: {path}
            ''')

  def test_read_csv_with_error_handling_in_batches(self):
    path = self.write_file(
        'input.csv',
        b'name,count\n'
        b'a,1\n'
        b'b,2\n'
        b'c,not_a_number\n'
        b'd,4\n'
        b'e,5,extra\n'
        b'f,6\n'
        b'g,7')
    # Parse four records at a time. The first batch (a to d) fails because
    # of 'c', so it is split until only 'c' goes to the error output.
    # The last batch (f and g) ends in a line with no newline.
    with mock.patch.object(yaml_io, '_SAMPLE_SIZE', 1), \
        mock.patch.object(yaml_io, '_BATCH_SIZE', 4):
      p, result = self.read_with_errors('ReadFromCsv', path)
      with p:
        assert_that(
            result['good'],
            equal_to([
                beam.Row(name='a', count=1),
                beam.Row(name='b', count=2),
                beam.Row(name='d', count=4),
                beam.Row(name='f', count=6),
                beam.Row(name='g', count=7),
            ]),
            label='CheckGood')
        assert_that(
            result['errors'] | beam.Map(lambda e: e.element.record),
            equal_to(['c,not_a_number\n', 'e,5,extra\n']),
            label='CheckErrors')

  def test_read_json_with_error_handling_in_batches(self):
    path = self.write_file(
        'input.json',
        b'{"name": "a", "count": 1}\n'
        b'{"count": 2, "name": "b"}\n'
        b'{"name": "c", "count": "3"}\n'
        b'{"name": "d"}\n'
        b'{"name": "e", "count": 5}')
    # Parse two records at a time, so that there are three batches and the
    # last one ends in a line with no newline.
    with mock.patch.object(yaml_io, '_SAMPLE_SIZE', 1), \
        mock.patch.object(yaml_io, '_BATCH_SIZE', 2):
      p, result = self.read_with_errors('ReadFromJson', path)
      with p:
        assert_that(
            result['good'],
            equal_to([
                beam.Row(name='a', count=1),
                beam.Row(name='b', count=2),
                beam.Row(name='e', count=5),
            ]),
            label='CheckGood')
        assert_that(
            result['errors'] | beam.Map(lambda e: e.element.record),
            equal_to(['{"name": "c", "count": "3"}\n', '{"name": "d"}\n']),
            label='CheckErrors')


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
