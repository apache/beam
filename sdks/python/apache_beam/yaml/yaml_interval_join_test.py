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

import unittest
from typing import NamedTuple

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.yaml import yaml_provider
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
          ''')
      assert_that(
          result, equal_to([beam.Row(left=left_record, right=right_record)]))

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
