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
from apache_beam.coders import coders
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import window
from apache_beam.transforms.interval_join import IntervalJoin
from apache_beam.transforms.interval_join import _timer_timestamp
from apache_beam.transforms.window import TimestampedValue
from apache_beam.utils.timestamp import MAX_TIMESTAMP


class Record(NamedTuple):
  key: str
  event_time: float
  value: str


class MapKeyRecord(NamedTuple):
  key: dict[str, int]
  event_time: float
  value: str


class _BagState:
  def __init__(self, values=()):
    self.values = list(values)

  def read(self):
    return iter(self.values)

  def clear(self):
    self.values.clear()

  def add(self, value):
    self.values.append(value)


class _ValueState:
  def __init__(self, value=None):
    self.value = value

  def read(self):
    return self.value

  def write(self, value):
    self.value = value

  def clear(self):
    self.value = None


class _Timer:
  def __init__(self):
    self.timestamps = []

  def set(self, timestamp):
    self.timestamps.append(timestamp)


def _record(key, event_time, value):
  return Record(key, event_time, value)


class IntervalJoinTest(unittest.TestCase):
  def test_inclusive_boundaries_and_multiple_matches(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([
          _record('k', 10, 'left'),
          _record('unmatched', 30, 'unmatched'),
      ])
      right = p | 'Right' >> beam.Create([
          _record('k', 5, 'lower'),
          _record('k', 20, 'upper'),
          _record('k', 21, 'outside'),
      ])
      result = ({
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=-5,
          upper_bound=10))
      assert_that(
          result['output'],
          equal_to([
              beam.Row(
                  left=_record('k', 10, 'left'), right=_record('k', 5,
                                                               'lower')),
              beam.Row(
                  left=_record('k', 10, 'left'),
                  right=_record('k', 20, 'upper')),
          ]))

  def test_matching_retains_microsecond_timestamp_precision(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([_record('k', 0.000001, 'left')])
      right = p | 'Right' >> beam.Create([_record('k', 0.000002, 'right')])
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0.000001,
          upper_bound=0.000001)
      assert_that(
          result['output'],
          equal_to([
              beam.Row(
                  left=_record('k', 0.000001, 'left'),
                  right=_record('k', 0.000002, 'right'))
          ]))

  def test_duplicate_keys_and_records_emit_cartesian_matches(self):
    left_record = _record('k', 1, 'left')
    right_record = _record('k', 1, 'right')
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([left_record, left_record])
      right = p | 'Right' >> beam.Create([right_record, right_record])
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=0)
      assert_that(
          result['output'],
          equal_to([
              beam.Row(left=left_record, right=right_record),
              beam.Row(left=left_record, right=right_record),
              beam.Row(left=left_record, right=right_record),
              beam.Row(left=left_record, right=right_record),
          ]))

  def test_empty_inputs_produce_no_matches(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([]).with_output_types(Record)
      right = p | 'Right' >> beam.Create([]).with_output_types(Record)
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=10)
      assert_that(result['output'], equal_to([]))

  def test_matches_using_configured_event_timestamps(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([_record('k', 0, 'left')])
      right = p | 'Right' >> beam.Create([_record('k', 10, 'right')])
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=10)
      assert_that(
          result['output'],
          equal_to([
              beam.Row(
                  left=_record('k', 0, 'left'), right=_record('k', 10, 'right'))
          ]))

  def test_state_is_isolated_between_windows(self):
    with TestPipeline() as p:
      left = (
          p
          |
          'Left' >> beam.Create([TimestampedValue(_record('k', 0, 'left'), 0)
                                 ]).with_output_types(Record)
          | 'LeftWindow' >> beam.WindowInto(window.FixedWindows(1)))
      right = (
          p
          | 'Right' >> beam.Create([
              TimestampedValue(_record('k', 1, 'right'), 1)
          ]).with_output_types(Record)
          | 'RightWindow' >> beam.WindowInto(window.FixedWindows(1)))
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=1,
          max_buffered_records_per_key=1)
      assert_that(result['output'], equal_to([]))

  def test_event_time_timer_evicts_and_reschedules(self):
    class _SplitInputs(beam.DoFn):
      def process(self, element):
        side, record = element
        yield beam.pvalue.TaggedOutput(side, record)

    test_stream = (
        TestStream(coder=coders.FastPrimitivesCoder()).add_elements([
            TimestampedValue(('left', _record('k', 0, 'left-0')), 0),
            TimestampedValue(('left', _record('k', 1, 'left-1')), 1),
        ]).advance_watermark_to(1).add_elements([
            TimestampedValue(('right', _record('k', 1, 'right-1')), 1),
        ]).advance_watermark_to(1.001).add_elements([
            TimestampedValue(('right', _record('k', 1, 'late-right-1')), 1),
        ]).advance_watermark_to(2).add_elements([
            TimestampedValue(('right', _record('k', 2, 'right-2')), 2),
        ]).advance_watermark_to(2.001).add_elements([
            TimestampedValue(('left', _record('k', 2.002, 'left-2')), 2.002),
            TimestampedValue(('left', _record('k', 2.003, 'left-3')), 2.003),
        ]).advance_watermark_to_infinity())

    with TestPipeline() as p:
      inputs = (
          p | test_stream
          | beam.ParDo(_SplitInputs()).with_outputs('left', 'right'))
      left = (
          inputs.left | 'TypeLeft' >>
          beam.Map(lambda record: record).with_output_types(Record))
      right = (
          inputs.right | 'TypeRight' >>
          beam.Map(lambda record: record).with_output_types(Record))
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=1,
          max_buffered_records_per_key=3)
      assert_that(
          result['output'],
          equal_to([
              beam.Row(
                  left=_record('k', 0, 'left-0'),
                  right=_record('k', 1, 'right-1')),
              beam.Row(
                  left=_record('k', 1, 'left-1'),
                  right=_record('k', 1, 'right-1')),
              beam.Row(
                  left=_record('k', 1, 'left-1'),
                  right=_record('k', 1, 'late-right-1')),
              beam.Row(
                  left=_record('k', 1, 'left-1'),
                  right=_record('k', 2, 'right-2')),
          ]))

  def test_timer_timestamp_clamps_at_max_timestamp(self):
    self.assertEqual(_timer_timestamp(MAX_TIMESTAMP.micros + 1), MAX_TIMESTAMP)

  def test_terminal_cleanup_clears_left_and_right_state(self):
    event_timestamp_micros = MAX_TIMESTAMP.micros - 10_000_000
    join = IntervalJoin(
        key='key',
        left_timestamp='event_time',
        right_timestamp='event_time',
        lower_bound=-20,
        upper_bound=20)
    self.assertGreater(
        event_timestamp_micros + join.upper_bound_micros + 1,
        MAX_TIMESTAMP.micros)
    self.assertGreater(
        event_timestamp_micros - join.lower_bound_micros + 1,
        MAX_TIMESTAMP.micros)
    state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), coders.StrUtf8Coder()))
    dofn = join._create_dofn(state_coder, state_coder)
    left_state = _BagState([(event_timestamp_micros, 'left')])
    right_state = _BagState([(event_timestamp_micros, 'right')])
    next_expiry_state = _ValueState(MAX_TIMESTAMP.micros)
    count_state = _ValueState(2)
    cleanup_timer = _Timer()

    dofn.cleanup(
        left_state=left_state,
        right_state=right_state,
        next_expiry_state=next_expiry_state,
        count_state=count_state,
        timestamp=MAX_TIMESTAMP,
        cleanup_timer=cleanup_timer)

    self.assertEqual(left_state.values, [])
    self.assertEqual(right_state.values, [])
    self.assertIsNone(next_expiry_state.value)
    self.assertIsNone(count_state.value)
    self.assertEqual(cleanup_timer.timestamps, [])

  def test_terminal_teststream_cleans_up_out_of_range_expiries(self):
    global_window_end = window.GlobalWindow().end
    event_time = float(global_window_end.micros // 1_000_000 - 10)
    bound_seconds = 200000

    class _SplitInputs(beam.DoFn):
      def process(self, element):
        side, record = element
        yield beam.pvalue.TaggedOutput(side, record)

    test_stream = (
        TestStream(coder=coders.FastPrimitivesCoder()).add_elements([
            TimestampedValue(
                ('left', _record('left-only', event_time, 'left-only')),
                event_time),
            TimestampedValue(('left', _record('pair', event_time, 'left')),
                             event_time),
        ]).advance_watermark_to(MAX_TIMESTAMP - 1).add_elements([
            TimestampedValue(
                ('right', _record('right-only', event_time, 'right-only')),
                event_time),
            TimestampedValue(('right', _record('pair', event_time, 'right')),
                             event_time),
        ]).advance_watermark_to_infinity())

    with TestPipeline() as p:
      inputs = (
          p | test_stream
          | beam.ParDo(_SplitInputs()).with_outputs('left', 'right'))
      left = (
          inputs.left
          | 'LeftAllowedLateness' >> beam.WindowInto(
              window.GlobalWindows(), allowed_lateness=bound_seconds)
          | 'TypeLeft' >>
          beam.Map(lambda record: record).with_output_types(Record))
      right = (
          inputs.right
          | 'RightAllowedLateness' >> beam.WindowInto(
              window.GlobalWindows(), allowed_lateness=bound_seconds)
          | 'TypeRight' >>
          beam.Map(lambda record: record).with_output_types(Record))
      result = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=-bound_seconds,
          upper_bound=bound_seconds)
      assert_that(
          result['output'],
          equal_to([
              beam.Row(
                  left=_record('pair', event_time, 'left'),
                  right=_record('pair', event_time, 'right'))
          ]))

  def test_buffer_limit_fails_pipeline(self):
    # Assert the SDK exception before a job service wraps worker errors.
    with self.assertRaisesRegex(RuntimeError, 'max_buffered_records_per_key'):
      with TestPipeline(runner='BundleBasedDirectRunner') as p:
        left = p | 'Left' >> beam.Create([
            _record('k', 0, 'first'),
            _record('k', 0, 'second'),
        ])
        right = p | 'Right' >> beam.Create([_record('k', 0, 'right')])
        _ = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10,
            max_buffered_records_per_key=1)

  def test_rejects_non_matching_windowing(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([_record('k', 0, 'left')])
      right = (
          p
          | 'Right' >> beam.Create([_record('k', 0, 'right')])
          | 'RightWindows' >> beam.WindowInto(window.FixedWindows(10)))
      with self.assertRaisesRegex(ValueError, 'identical windowing'):
        _ = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10)

  def test_rejects_non_deterministic_key_coder(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([]).with_output_types(MapKeyRecord)
      right = p | 'Right' >> beam.Create([]).with_output_types(MapKeyRecord)
      with self.assertRaisesRegex(ValueError, 'non-deterministic coder'):
        _ = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10)

  def test_rejects_merging_windows(self):
    with TestPipeline() as p:
      left = (
          p
          | 'Left' >> beam.Create([_record('k', 0, 'left')])
          | 'LeftSessions' >> beam.WindowInto(window.Sessions(10)))
      right = (
          p
          | 'Right' >> beam.Create([_record('k', 0, 'right')])
          | 'RightSessions' >> beam.WindowInto(window.Sessions(10)))
      with self.assertRaisesRegex(ValueError, 'merging windows'):
        _ = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10)

  def test_rejects_invalid_timestamps(self):
    with self.assertRaisesRegex(ValueError, 'timestamp field'):
      with TestPipeline(runner='BundleBasedDirectRunner') as p:
        left = p | 'Left' >> beam.Create([_record('k', 'invalid', 'left')])
        right = (p | 'Right' >> beam.Create([]).with_output_types(Record))
        _ = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10)

  def test_rejects_timestamps_outside_assigned_window(self):
    with self.assertRaisesRegex(ValueError, 'assigned window'):
      with TestPipeline(runner='BundleBasedDirectRunner') as p:
        left = (
            p
            | 'Left' >> beam.Create([
                TimestampedValue(_record('k', 1, 'left'), 0)
            ]).with_output_types(Record)
            | 'LeftWindow' >> beam.WindowInto(window.FixedWindows(1)))
        right = (
            p
            | 'Right' >> beam.Create([]).with_output_types(Record)
            | 'RightWindow' >> beam.WindowInto(window.FixedWindows(1)))
        result = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10)
        assert_that(result['output'], equal_to([]))

  def test_rejects_invalid_bounds_and_skew_configuration(self):
    with self.assertRaisesRegex(ValueError, 'lower_bound'):
      IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=10,
          upper_bound=0)

    with self.assertRaisesRegex(ValueError, 'skew_action'):
      IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=1,
          skew_action='ignore')

    with self.assertRaisesRegex(NotImplementedError, 'individual input'):
      IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=1,
          max_watermark_skew=5)

    with self.assertRaisesRegex(ValueError, 'requires max_watermark_skew'):
      IntervalJoin(
          key='key',
          left_timestamp='event_time',
          right_timestamp='event_time',
          lower_bound=0,
          upper_bound=1,
          skew_action='dlq')


if __name__ == '__main__':
  unittest.main()
