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
import unittest
from typing import NamedTuple

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms.window import TimestampedValue
from apache_beam.typehints.row_type import RowTypeConstraint
from apache_beam.yaml import yaml_provider
from apache_beam.yaml.yaml_interval_join import _interval_join
from apache_beam.yaml.yaml_transform import YamlTransform


class Record(NamedTuple):
  key: str
  event_time: float
  value: str


class YamlIntervalJoinTest(unittest.TestCase):
  def test_registered_transform_resolves_multi_input_and_durations(self):
    self.assertIn('IntervalJoin', yaml_provider.standard_providers())

    left_record = Record(key='k', event_time=0, value='left')
    right_record = Record(key='k', event_time=10, value='right')
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([left_record])
      right = p | 'Right' >> beam.Create([right_record])
      result = {
          'left': left,
          'right': right,
      } | YamlTransform(
          '''
          type: composite
          input:
            left: left
            right: right
          output: Join.out
          transforms:
            - type: IntervalJoin
              name: Join
              input:
                left: left
                right: right
              config:
                key: key
                left_timestamp: event_time
                right_timestamp: event_time
                lower_bound: "0s"
                upper_bound: "10s"
          ''')
      assert_that(
          result, equal_to([beam.Row(left=left_record, right=right_record)]))

  def test_yaml_windowing_with_row_inputs_and_negative_duration(self):
    left_row = beam.Row(key='k', event_time=6, value='left')
    right_row = beam.Row(key='k', event_time=1, value='right')
    other_window = beam.Row(key='k', event_time=11, value='other window')
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([left_row]) | 'LeftTime' >> beam.Map(
          lambda row: TimestampedValue(row, row.event_time)).with_output_types(
              RowTypeConstraint.from_fields([('key', str), ('event_time', int),
                                             ('value', str)]))
      right = p | 'Right' >> beam.Create([
          right_row, other_window
      ]) | 'RightTime' >> beam.Map(
          lambda row: TimestampedValue(row, row.event_time)).with_output_types(
              left.element_type)
      result = {
          'left': left, 'right': right
      } | YamlTransform(
          '''
          type: IntervalJoin
          input:
            left: left
            right: right
          windowing:
            type: fixed
            size: 10s
          config:
            key: key
            left_timestamp: event_time
            right_timestamp: event_time
            lower_bound: "\\n  -5s  "
            upper_bound: "5s"
          ''')
      self.assertEqual(result.windowing.windowfn.size, 10)
      assert_that(result, equal_to([beam.Row(left=left_row, right=right_row)]))

  def test_duration_errors_identify_interval_join_and_field(self):
    config = dict(
        key='key',
        left_timestamp='event_time',
        right_timestamp='event_time',
        lower_bound='0s',
        upper_bound='10s')
    for field, value in (
        ('lower_bound', True),
        ('upper_bound', False),
        ('upper_bound', '\n  '),
        ('lower_bound', '5fortnights'),
        ('upper_bound', float('inf')),
        ('lower_bound', '-inf'),
        ('max_watermark_skew', {'seconds': 5})):
      with self.subTest(field=field, value=value):
        with self.assertRaisesRegex(ValueError,
                                    f'Invalid IntervalJoin {field} duration'):
          _interval_join(**dict(config, **{field: value}))

  def test_duration_units_and_numeric_seconds(self):
    for duration, expected_micros in (
        ('1.5ms', 1500), ('-1s', -1_000_000), ('2m', 120_000_000),
        ('1h', 3_600_000_000), ('1d', 86_400_000_000), ('1e-6', 1), (2, 2_000_000)):
      with self.subTest(duration=duration):
        transform = _interval_join(
            'key', 'event_time', 'event_time', duration, '2d')
        self.assertEqual(transform.lower_bound_micros, expected_micros)

  def test_duration_validation_matches_python_microsecond_conversion(self):
    transform = _interval_join(
        'key',
        'event_time',
        'event_time',
        datetime.timedelta(microseconds=-1),
        0)
    self.assertEqual(transform.lower_bound_micros, -1)
    with self.assertRaisesRegex(ValueError, 'IntervalJoin upper_bound.*finite'):
      _interval_join('key', 'event_time', 'event_time', 0, '1e308s')

  def test_rejects_requested_watermark_skew(self):
    with TestPipeline() as p:
      left = (p | 'Left' >> beam.Create([]).with_output_types(Record))
      right = (p | 'Right' >> beam.Create([]).with_output_types(Record))
      with self.assertRaisesRegex(ValueError, 'individual input'):
        _ = {
            'left': left,
            'right': right,
        } | YamlTransform(
            '''
            type: IntervalJoin
            input:
              left: left
              right: right
            config:
              key: key
              left_timestamp: event_time
              right_timestamp: event_time
              lower_bound: "0s"
              upper_bound: "10s"
              max_watermark_skew: "5m"
              skew_action: drop
            ''')

  def test_rejects_dlq_without_supported_skew_detection(self):
    with TestPipeline() as p:
      left = (p | 'Left' >> beam.Create([]).with_output_types(Record))
      right = (p | 'Right' >> beam.Create([]).with_output_types(Record))
      with self.assertRaisesRegex(ValueError, 'requires max_watermark_skew'):
        _ = {
            'left': left,
            'right': right,
        } | YamlTransform(
            '''
            type: IntervalJoin
            input:
              left: left
              right: right
            config:
              key: key
              left_timestamp: event_time
              right_timestamp: event_time
              lower_bound: "0s"
              upper_bound: "10s"
              skew_action: dlq
            ''')


if __name__ == '__main__':
  unittest.main()
