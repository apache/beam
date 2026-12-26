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
from typing import Optional
from unittest.mock import Mock

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.coders import registry
from apache_beam.internal import pickler
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import window
from apache_beam.transforms.interval_join import IntervalJoin
from apache_beam.transforms.interval_join import _as_timestamp
from apache_beam.transforms.interval_join import _normalize_key_type
from apache_beam.transforms.interval_join import _PrepareRecordFn
from apache_beam.transforms.interval_join import _timer_timestamp
from apache_beam.transforms.window import TimestampedValue
from apache_beam.typehints import typehints
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import Timestamp


class Record(NamedTuple):
  key: str
  event_time: float
  value: str


class MapKeyRecord(NamedTuple):
  key: dict[str, int]
  event_time: float
  value: str


class IntKeyRecord(NamedTuple):
  key: int
  event_time: float
  value: str


class FloatKeyRecord(NamedTuple):
  key: float
  event_time: float
  value: str


class TimestampKeyRecord(NamedTuple):
  key: Timestamp
  event_time: float
  value: str


class OptionalStringKeyRecord(NamedTuple):
  key: Optional[str]
  event_time: float
  value: str


class LeftRecord(NamedTuple):
  key: str
  left_time: float
  left_value: str


class RightRecord(NamedTuple):
  key: str
  right_time: float
  right_value: int
  extra: str


class _SplitInputs(beam.DoFn):
  def process(self, element):
    side, record = element
    yield beam.pvalue.TaggedOutput(side, record)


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


def _join(lower_bound=0, upper_bound=10, **kwargs):
  return IntervalJoin(
      key='key',
      left_timestamp='event_time',
      right_timestamp='event_time',
      lower_bound=lower_bound,
      upper_bound=upper_bound,
      **kwargs)


def _fixed_window_inputs(pipeline, stream, allowed_lateness=0):
  inputs = (
      pipeline | stream
      | beam.WindowInto(
          window.FixedWindows(10), allowed_lateness=allowed_lateness)
      | beam.ParDo(_SplitInputs()).with_outputs('left', 'right'))
  return {
      'left': inputs.left
      | 'TypeLeft' >> beam.Map(lambda x: x).with_output_types(Record),
      'right': inputs.right
      | 'TypeRight' >> beam.Map(lambda x: x).with_output_types(Record),
  }


def _observe_match(
    row,
    timestamp=beam.DoFn.TimestampParam,
    assigned_window=beam.DoFn.WindowParam):
  return row.left.value, row.right.value, timestamp.micros, assigned_window.start.micros


def _restrict_right_window(record, assigned_window=beam.DoFn.WindowParam):
  if record.key != 'restricted' or assigned_window.start == 5:
    yield record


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
          result,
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
          result,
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
          result,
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
      assert_that(result, equal_to([]))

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
          result,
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
      assert_that(result, equal_to([]))

  def test_sliding_windows_preserve_membership_and_buffer_counts(self):
    with TestPipeline(runner='BundleBasedDirectRunner') as p:
      left = (
          p | 'Left' >> beam.Create([
              TimestampedValue(_record('shared', 7, 'both-left'), 7),
              TimestampedValue(_record('partial', 7, 'partial-left'), 7),
              TimestampedValue(_record('restricted', 7, 'restricted-left'), 7),
          ]).with_output_types(Record)
          | 'LeftWindows' >> beam.WindowInto(window.SlidingWindows(10, 5)))
      right = (
          p | 'Right' >> beam.Create([
              TimestampedValue(_record('shared', 8, 'both-right'), 8),
              TimestampedValue(_record('partial', 11, 'partial-right'), 11),
              TimestampedValue(_record('restricted', 8, 'restricted-right'), 8),
          ]).with_output_types(Record)
          | 'RightWindows' >> beam.WindowInto(window.SlidingWindows(10, 5))
          | beam.FlatMap(_restrict_right_window).with_output_types(Record))
      result = {
          'left': left, 'right': right
      } | _join(max_buffered_records_per_key=2)
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([
              ('both-left', 'both-right', 8_000_000, 0),
              ('both-left', 'both-right', 8_000_000, 5_000_000),
              ('partial-left', 'partial-right', 11_000_000, 5_000_000),
              ('restricted-left', 'restricted-right', 8_000_000, 5_000_000),
          ]))

  def test_output_timestamp_is_later_configured_time_in_either_order(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([
          TimestampedValue(_record('left-later', 8, 'left-8'), 6),
          TimestampedValue(_record('right-later', 7, 'left-7'), 5),
      ]).with_output_types(Record)
      right = p | 'Right' >> beam.Create([
          TimestampedValue(_record('left-later', 6, 'right-6'), 5),
          TimestampedValue(_record('right-later', 9, 'right-9'), 8),
      ]).with_output_types(Record)
      result = {
          'left': left, 'right': right
      } | _join(datetime.timedelta(seconds=-2), datetime.timedelta(seconds=2))
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([
              (
                  'left-8',
                  'right-6',
                  8_000_000,
                  window.GlobalWindow().start.micros),
              (
                  'left-7',
                  'right-9',
                  9_000_000,
                  window.GlobalWindow().start.micros),
          ]))

  def test_rejects_event_timestamp_before_beam_timestamp(self):
    with self.assertRaisesRegex(ValueError,
                                'right timestamp field.*incoming Beam'):
      with TestPipeline(runner='BundleBasedDirectRunner') as p:
        left = p | 'Left' >> beam.Create([_record('k', 4, 'left')])
        right = p | 'Right' >> beam.Create([
            TimestampedValue(_record('k', 4, 'right'), 5),
        ]).with_output_types(Record)
        _ = {'left': left, 'right': right} | _join()

  def test_preparation_pickles_with_only_its_worker_configuration(self):
    fn = pickler.loads(pickler.dumps(_PrepareRecordFn('right', 'id', 'time')))
    self.assertEqual(
        vars(fn), {
            'side': 'right', 'key_field': 'id', 'timestamp_field': 'time'
        })
    assigned_window = window.IntervalWindow(0, 10)
    record = {'id': 'k', 'time': 7}
    result, = fn.process(record, Timestamp(5), assigned_window)
    self.assertEqual(result.value, ('k', ('right', record, 7_000_000)))
    self.assertEqual(result.timestamp, Timestamp(7))
    self.assertEqual(result.windows, (assigned_window, ))

  def test_timestamp_conversion_preserves_exact_microseconds(self):
    expected = Timestamp(5, micros=123)
    for value in (expected,
                  Timestamp(5, 123_000, precision=9),
                  datetime.datetime(1970,
                                    1,
                                    1,
                                    0,
                                    0,
                                    5,
                                    123,
                                    tzinfo=datetime.timezone.utc)):
      with self.subTest(value=value):
        result = _as_timestamp(value, 'event_time', 'left')
        self.assertEqual(result.precision(), 6)
        self.assertEqual(result.micros, expected.micros)

  def test_rejects_invalid_timestamp_types_and_submicroseconds(self):
    for value in (True,
                  False,
                  'bad time',
                  float('inf'),
                  datetime.datetime(1970, 1, 1)):
      with self.subTest(value=value):
        with self.assertRaisesRegex(
            ValueError, "right timestamp field 'time'.*Beam timestamp value"):
          _as_timestamp(value, 'time', 'right')
    with self.assertRaisesRegex(ValueError,
                                "left timestamp field 'time'.*microsecond"):
      _as_timestamp(Timestamp(5, 123_001, precision=9), 'time', 'left')

  def test_rejects_invalid_record_keys(self):
    fn = _PrepareRecordFn('left', 'key', 'event_time')
    for key, message in ((None, 'cannot be None'), ([], 'must be hashable')):
      with self.subTest(key=key):
        with self.assertRaisesRegex(ValueError,
                                    f"left join key field 'key' {message}"):
          next(
              fn.process(
                  beam.Row(key=key, event_time=0),
                  Timestamp(0),
                  window.GlobalWindow()))
    with self.assertRaisesRegex(
        ValueError, "left record has no configured field 'event_time'"):
      next(fn.process(beam.Row(key='k'), Timestamp(0), window.GlobalWindow()))

  def test_rejects_mismatched_key_schema_types(self):
    with TestPipeline() as p:
      left = p | 'Left' >> beam.Create([_record('1', 0, 'left')])
      right = p | 'Right' >> beam.Create([IntKeyRecord(1, 0, 'right')])
      with self.assertRaisesRegex(ValueError, 'same schema type'):
        _ = {'left': left, 'right': right} | _join()

  def test_right_expiry_evicts_before_late_left_with_either_lower_bound(self):
    for lower_bound, left_time in ((2, 4), (-2, 8)):
      with self.subTest(lower_bound=lower_bound):
        timer_deadline = max(6, left_time + 0.001)
        stream = (
            TestStream().add_elements([
                TimestampedValue(('right', _record('k', 6, 'right')), 6),
            ]).advance_watermark_to(left_time).add_elements([
                TimestampedValue(('left', _record('k', left_time, 'on-time')),
                                 left_time),
            ]).advance_watermark_to(timer_deadline + 0.001).add_elements([
                TimestampedValue(('left', _record('k', left_time, 'too-late')),
                                 left_time),
            ]).advance_watermark_to_infinity())
        with TestPipeline() as p:
          result = _fixed_window_inputs(p, stream) | _join(lower_bound, 3)
          assert_that(
              result | beam.Map(_observe_match),
              equal_to([('on-time', 'right', max(6, left_time) * 1_000_000, 0)
                        ]))

  def test_negative_upper_bound_keeps_valid_left_record_until_timer(self):
    stream = (
        TestStream().add_elements([
            TimestampedValue(('left', _record('k', 5, 'left')), 5),
        ]).advance_watermark_to(4).add_elements([
            TimestampedValue(('right', _record('k', 3, 'before-timer')), 3),
        ]).advance_watermark_to(5.001).add_elements([
            TimestampedValue(('right', _record('k', 3, 'after-timer')), 3),
        ]).advance_watermark_to_infinity())
    with TestPipeline() as p:
      result = _fixed_window_inputs(p, stream) | _join(-4, -2)
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([('left', 'before-timer', 5_000_000, 0)]))

  def test_expiry_before_window_start_does_not_use_buffer_capacity(self):
    for side, opposite, bounds in (
        ('left', 'right', (-4, -2)), ('right', 'left', (2, 4))):
      with self.subTest(side=side):
        stream = (
            TestStream().add_elements([
                TimestampedValue((side, _record('k', 1, 'impossible-1')), 1),
                TimestampedValue((side, _record('k', 1, 'impossible-2')), 1),
                TimestampedValue((side, _record('k', 2, side)), 2),
                TimestampedValue((opposite, _record('k', 0, opposite)), 0),
            ]).advance_watermark_to_infinity())
        with TestPipeline() as p:
          result = _fixed_window_inputs(p, stream) | _join(
              *bounds, max_buffered_records_per_key=2)
          assert_that(
              result | beam.Map(_observe_match),
              equal_to([('left', 'right', 2_000_000, 0)]))

  def test_matching_right_record_arriving_before_allowed_lateness_gc(self):
    stream = (
        TestStream().add_elements([
            TimestampedValue(('left', _record('near-end', 8, 'left-8')), 8),
            TimestampedValue(('left', _record('early', 1, 'left-1')), 1),
        ]).advance_watermark_to(11).add_elements([
            TimestampedValue(('right', _record('near-end', 9, 'right-9')), 9),
            TimestampedValue(('right', _record('early', 2, 'right-2')), 2),
        ]).advance_watermark_to_infinity())
    with TestPipeline(runner='BundleBasedDirectRunner') as p:
      result = _fixed_window_inputs(
          p, stream, allowed_lateness=20) | _join(0, 3)
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([('left-8', 'right-9', 9_000_000, 0),
                    ('left-1', 'right-2', 2_000_000, 0)]))

  def test_fixed_window_terminal_cleanup_releases_unmatched_buffers(self):
    stream = (
        TestStream().add_elements([
            TimestampedValue(('left', _record('left-old', 3, 'left-1')), 3),
            TimestampedValue(('left', _record('left-old', 4, 'left-2')), 4),
            TimestampedValue(('right', _record('right-old', 3, 'right-1')), 3),
            TimestampedValue(('right', _record('right-old', 4, 'right-2')), 4),
            TimestampedValue(('left', _record('pair', 8, 'left-before-end')),
                             8),
        ]).advance_watermark_to(9).add_elements([
            TimestampedValue(('right', _record('pair', 9, 'right-before-end')),
                             9),
        ]).advance_watermark_to(31).add_elements([
            TimestampedValue(('right', _record('left-old', 5, 'late-right')),
                             5),
            TimestampedValue(('left', _record('right-old', 5, 'late-left')), 5),
        ]).advance_watermark_to_infinity())
    with TestPipeline() as p:
      result = _fixed_window_inputs(
          p, stream, allowed_lateness=20) | _join(
              -20, 20, max_buffered_records_per_key=2)
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([('left-before-end', 'right-before-end', 9_000_000, 0)]))

  def test_event_time_timer_evicts_and_reschedules(self):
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
          result,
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

  def test_timer_timestamp_rounds_up_to_millisecond(self):
    for requested, expected in ((999, 1000), (1000, 1000), (1001, 2000)):
      with self.subTest(requested=requested):
        self.assertEqual(_timer_timestamp(requested).micros, expected)

  def test_timer_respects_element_timestamp_and_window_end(self):
    assigned_window = window.IntervalWindow(0, 10)
    state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), coders.StrUtf8Coder()))
    for lower, upper, side, event_time, expected in (
        (0, 20, 'left', 5_000_000, assigned_window.end),
        (2, 4, 'right', 5_000_001, Timestamp(micros=5_001_000)),
        (-4, -2, 'left', 5_000_001, Timestamp(micros=5_001_000))):
      with self.subTest(lower=lower, upper=upper):
        dofn = _join(lower, upper)._create_dofn(state_coder, state_coder)
        expiry = _ValueState()
        count = _ValueState()
        timer = _Timer()
        self.assertEqual(
            list(
                dofn.process(('k', (side, 'record', event_time)),
                             left_state=_BagState(),
                             right_state=_BagState(),
                             next_expiry_state=expiry,
                             count_state=count,
                             cleanup_timer=timer,
                             assigned_window=assigned_window)), [])
        self.assertEqual(count.value, 1)
        self.assertEqual(expiry.value, expected.micros)
        self.assertEqual(timer.timestamps, [expected])

  def test_terminal_cleanup_clears_left_and_right_state(self):
    assigned_window = window.IntervalWindow(0, 10)
    terminal_timestamp = assigned_window.end
    event_timestamp_micros = 5_000_000
    join = IntervalJoin(
        key='key',
        left_timestamp='event_time',
        right_timestamp='event_time',
        lower_bound=-20,
        upper_bound=20)
    self.assertGreater(
        event_timestamp_micros + join.upper_bound_micros + 1,
        terminal_timestamp.micros)
    self.assertGreater(
        event_timestamp_micros - join.lower_bound_micros + 1,
        terminal_timestamp.micros)
    state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), coders.StrUtf8Coder()))
    dofn = join._create_dofn(state_coder, state_coder)
    for fired_timestamp in (terminal_timestamp, ):
      with self.subTest(fired_timestamp=fired_timestamp):
        left_state = _BagState([(event_timestamp_micros, 'left')])
        right_state = _BagState([(event_timestamp_micros, 'right')])
        next_expiry_state = _ValueState(terminal_timestamp.micros)
        count_state = _ValueState(2)
        cleanup_timer = _Timer()

        dofn.cleanup(
            left_state=left_state,
            right_state=right_state,
            next_expiry_state=next_expiry_state,
            count_state=count_state,
            timestamp=fired_timestamp,
            cleanup_timer=cleanup_timer,
            assigned_window=assigned_window)

        self.assertEqual(left_state.values, [])
        self.assertEqual(right_state.values, [])
        self.assertIsNone(next_expiry_state.value)
        self.assertIsNone(count_state.value)
        self.assertEqual(cleanup_timer.timestamps, [])

        # A callback after state was cleared also leaves the timer unset.
        dofn.cleanup(
            left_state=left_state,
            right_state=right_state,
            next_expiry_state=next_expiry_state,
            count_state=count_state,
            timestamp=fired_timestamp,
            cleanup_timer=cleanup_timer,
            assigned_window=assigned_window)
        self.assertEqual(cleanup_timer.timestamps, [])

  def test_terminal_teststream_cleans_up_out_of_range_expiries(self):
    global_window_end = window.GlobalWindow().end
    event_time = float(global_window_end.micros // 1_000_000 - 10)
    bound_seconds = 200000

    test_stream = (
        TestStream(coder=coders.FastPrimitivesCoder()).add_elements([
            TimestampedValue(
                ('left', _record('left-only', event_time, 'left-only')),
                event_time),
            TimestampedValue(('left', _record('pair', event_time, 'left')),
                             event_time),
        ]).advance_watermark_to(global_window_end - 1).add_elements([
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
          result,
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

  def test_buffer_limit_fails_before_scanning_or_yielding_matches(self):
    state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), coders.StrUtf8Coder()))
    dofn = _join(max_buffered_records_per_key=1)._create_dofn(
        state_coder, state_coder)
    left_state = _BagState()
    right_state = _BagState([(0, 'would match')])
    right_state.read = Mock(side_effect=right_state.read)
    count_state = _ValueState(1)
    expiry_state = _ValueState(1_000)
    timer = _Timer()
    output = dofn.process(('k', ('left', 'over limit', 0)),
                          left_state=left_state,
                          right_state=right_state,
                          count_state=count_state,
                          next_expiry_state=expiry_state,
                          cleanup_timer=timer,
                          assigned_window=window.IntervalWindow(0, 10))
    with self.assertRaisesRegex(RuntimeError, 'max_buffered_records_per_key'):
      next(output)
    right_state.read.assert_not_called()
    self.assertEqual(right_state.values, [(0, 'would match')])
    self.assertEqual(left_state.values, [])
    self.assertEqual(count_state.value, 1)
    self.assertEqual(expiry_state.value, 1_000)
    self.assertEqual(timer.timestamps, [])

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
        assert_that(result, equal_to([]))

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

  def test_rejects_invalid_field_bounds_and_buffer_limit(self):
    for kwargs, error, message in (
        ({'left_timestamp': ''}, ValueError, 'left_timestamp.*non-empty'),
        ({'lower_bound': True}, TypeError, 'lower_bound.*seconds or timedelta'),
        ({'upper_bound': float('nan')}, ValueError, 'upper_bound.*finite'),
        ({'max_watermark_skew': -1}, ValueError, 'max_watermark_skew.*non-negative'),
        ({'max_buffered_records_per_key': True}, ValueError, 'positive int'),
        ({'max_buffered_records_per_key': 0}, ValueError, 'positive int'),
        ({'max_buffered_records_per_key': 1.5}, ValueError, 'positive int')):
      with self.subTest(kwargs=kwargs):
        config = dict(
            key='key',
            left_timestamp='event_time',
            right_timestamp='event_time',
            lower_bound=0,
            upper_bound=10)
        with self.assertRaisesRegex(error, message):
          IntervalJoin(**dict(config, **kwargs))

  def test_rejects_invalid_input_mapping_and_schemas(self):
    with TestPipeline() as p, TestPipeline() as other:
      records = p | 'Records' >> beam.Create([]).with_output_types(Record)
      foreign = other | 'ForeignRecords' >> beam.Create(
          []).with_output_types(Record)
      scalars = p | 'Integers' >> beam.Create([1])
      for inputs, join, error, message in (
          ({'left': records}, _join(), ValueError, 'exactly.*left.*right'),
          ({'left': records, 'right': 1}, _join(), TypeError, 'both be PCollections'),
          ({'left': records, 'right': foreign}, _join(), ValueError, 'same pipeline'),
          ({'left': records, 'right': scalars}, _join(), ValueError, 'schema-bearing'),
          ({'left': records, 'right': records},
           IntervalJoin('missing', 'event_time', 'event_time', 0, 10),
           ValueError, 'Join key field.*both input schemas'),
          ({'left': records, 'right': records},
           IntervalJoin('key', 'event_time', 'missing', 0, 10),
           ValueError, 'Configured timestamp fields.*exist')):
        with self.subTest(message=message):
          with self.assertRaisesRegex(error, message):
            join.expand(inputs)

  def test_schema_derived_key_types_select_deterministic_coders(self):
    cases = (
        (IntKeyRecord, 7, coders.VarIntCoder),
        (FloatKeyRecord, 7.5, coders.FloatCoder),
        (TimestampKeyRecord, Timestamp(7), coders.TimestampCoder),
        (OptionalStringKeyRecord, 'k', coders.NullableCoder),
    )
    for record_type, key_value, coder_type in cases:
      with self.subTest(record_type=record_type):
        fields = dict(named_fields_from_element_type(record_type))
        normalized = _normalize_key_type(fields['key'])
        coder = registry.get_coder(normalized)
        self.assertIsInstance(coder, coder_type)
        self.assertTrue(coder.is_deterministic())

        left_record = record_type(key_value, 0, 'left')
        right_record = record_type(key_value, 5, 'right')
        with TestPipeline() as p:
          left = p | 'Left' >> beam.Create([left_record])
          right = p | 'Right' >> beam.Create([right_record])
          result = {
              'left': left,
              'right': right,
          } | _join(0, 5)
          assert_that(
              result,
              equal_to([beam.Row(left=left_record, right=right_record)]))

  def test_nullable_string_key_rejects_null_key(self):
    with self.assertRaisesRegex(ValueError,
                                "left join key field 'key' cannot be None"):
      with TestPipeline(runner='BundleBasedDirectRunner') as p:
        left = p | 'Left' >> beam.Create(
            [OptionalStringKeyRecord(None, 0, 'left')])
        right = p | 'Right' >> beam.Create(
            [OptionalStringKeyRecord('k', 0, 'right')])
        _ = {
            'left': left,
            'right': right,
        } | _join(0, 5)

  def test_heterogeneous_record_schemas_keep_deterministic_key_coder(self):
    left_record = LeftRecord('k', 0, 'left')
    right_record = RightRecord('k', 5, 42, 'extra')
    with self.assertNoLogs('apache_beam.transforms.core', level='WARNING'):
      with TestPipeline(runner='BundleBasedDirectRunner') as p:
        left = p | 'Left' >> beam.Create([left_record])
        right = p | 'Right' >> beam.Create([right_record])
        result = {
            'left': left,
            'right': right,
        } | IntervalJoin(
            key='key',
            left_timestamp='left_time',
            right_timestamp='right_time',
            lower_bound=0,
            upper_bound=10)
        unified = result.producer.inputs[0]
        unified_type = unified.element_type
        self.assertIsInstance(unified_type, typehints.TupleConstraint)
        key_type, value_type = unified_type.tuple_types
        self.assertEqual(key_type, str)
        self.assertIsInstance(value_type, typehints.TupleConstraint)
        side_type, record_type, timestamp_type = value_type.tuple_types
        self.assertEqual(side_type, str)
        self.assertEqual(timestamp_type, int)
        self.assertIsInstance(record_type, typehints.UnionConstraint)
        self.assertEqual(
            set(record_type.inner_types()), {LeftRecord, RightRecord})
        unified_coder = registry.get_coder(unified_type)
        self.assertIsInstance(unified_coder.key_coder(), coders.StrUtf8Coder)
        self.assertTrue(unified_coder.key_coder().is_deterministic())
        assert_that(
            result, equal_to([beam.Row(left=left_record, right=right_record)]))

  def test_terminal_deadline_rounds_up_exclusive_window_end(self):
    assigned_window = window.IntervalWindow(0, 10)
    state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), coders.StrUtf8Coder()))
    for allowed_lateness_micros, expected_micros in (
        (0, 10_000_000), (1, 10_001_000), (1500, 10_002_000),
        (2000, 10_002_000)):
      for side in ('left', 'right'):
        for event_time in (5_000_000, 9_999_999):
          with self.subTest(allowed_lateness_micros=allowed_lateness_micros,
                            side=side,
                            event_time=event_time):
            dofn = _join(-10, 10)._create_dofn(
                state_coder, state_coder, allowed_lateness_micros)
            expiry = _ValueState()
            count = _ValueState()
            timer = _Timer()
            self.assertEqual(
                list(
                    dofn.process(('k', (side, 'record', event_time)),
                                 left_state=_BagState(),
                                 right_state=_BagState(),
                                 next_expiry_state=expiry,
                                 count_state=count,
                                 cleanup_timer=timer,
                                 assigned_window=assigned_window)), [])
            self.assertEqual(expiry.value, expected_micros)
            self.assertEqual(
                timer.timestamps, [Timestamp(micros=expected_micros)])

  def test_terminal_cleanup_waits_for_rounded_deadline_for_both_buffers(self):
    assigned_window = window.IntervalWindow(0, 10)
    state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), coders.StrUtf8Coder()))
    for allowed_lateness_micros, terminal_micros, early_micros in (
        (0, 10_000_000, 9_999_000), (1, 10_001_000, 10_000_000)):
      with self.subTest(allowed_lateness_micros=allowed_lateness_micros):
        dofn = _join(-10, 10)._create_dofn(
            state_coder, state_coder, allowed_lateness_micros)
        left_state = _BagState([(8_000_000, 'left')])
        right_state = _BagState([(8_000_000, 'right')])
        next_expiry_state = _ValueState(terminal_micros)
        count_state = _ValueState(2)
        cleanup_timer = _Timer()

        dofn.cleanup(
            left_state=left_state,
            right_state=right_state,
            next_expiry_state=next_expiry_state,
            count_state=count_state,
            timestamp=Timestamp(micros=early_micros),
            cleanup_timer=cleanup_timer,
            assigned_window=assigned_window)

        self.assertEqual(left_state.values, [(8_000_000, 'left')])
        self.assertEqual(right_state.values, [(8_000_000, 'right')])
        self.assertEqual(next_expiry_state.value, terminal_micros)
        self.assertEqual(
            cleanup_timer.timestamps, [Timestamp(micros=terminal_micros)])

        cleanup_timer.timestamps.clear()
        dofn.cleanup(
            left_state=left_state,
            right_state=right_state,
            next_expiry_state=next_expiry_state,
            count_state=count_state,
            timestamp=Timestamp(micros=terminal_micros),
            cleanup_timer=cleanup_timer,
            assigned_window=assigned_window)

        self.assertEqual(left_state.values, [])
        self.assertEqual(right_state.values, [])
        self.assertIsNone(next_expiry_state.value)
        self.assertIsNone(count_state.value)
        self.assertEqual(cleanup_timer.timestamps, [])

  def test_zero_lateness_preserves_match_before_actual_window_end(self):
    stream = (
        TestStream().add_elements([
            TimestampedValue(('left', _record('k', 9.999999, 'left')),
                             9.999999),
        ]).advance_watermark_to(9.999).add_elements([
            TimestampedValue(('right', _record('k', 9.999999, 'right')),
                             9.999999),
        ]).advance_watermark_to_infinity())
    with TestPipeline() as p:
      result = _fixed_window_inputs(p, stream) | _join(0, 1)
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([('left', 'right', 9_999_999, 0)]))

  def test_submillisecond_allowed_lateness_preserves_match_and_clears_state(
      self):
    stream = (
        TestStream().add_elements([
            TimestampedValue(('left', _record('k', 9.999999, 'left')),
                             9.999999),
        ]).advance_watermark_to(10).add_elements([
            TimestampedValue(('right', _record('k', 9.999999, 'right')),
                             9.999999),
        ]).advance_watermark_to_infinity())
    with TestPipeline() as p:
      result = _fixed_window_inputs(
          p, stream, allowed_lateness=0.000001) | _join(0, 1)
      assert_that(
          result | beam.Map(_observe_match),
          equal_to([('left', 'right', 9_999_999, 0)]))

  def test_zero_lateness_terminal_cleanup_releases_buffers_after_window_end(
      self):
    stream = (
        TestStream().add_elements([
            TimestampedValue(('left', _record('left-old', 5, 'left-1')), 5),
            TimestampedValue(('left', _record('left-old', 6, 'left-2')), 6),
            TimestampedValue(('right', _record('right-old', 5, 'right-1')), 5),
            TimestampedValue(('right', _record('right-old', 6, 'right-2')), 6),
        ]).advance_watermark_to(10).add_elements([
            TimestampedValue(('right', _record('left-old', 5, 'late-right')),
                             5),
            TimestampedValue(('left', _record('right-old', 5, 'late-left')), 5),
        ]).advance_watermark_to_infinity())
    with TestPipeline() as p:
      result = _fixed_window_inputs(p, stream) | _join(
          -10, 10, max_buffered_records_per_key=2)
      assert_that(result, equal_to([]))


if __name__ == '__main__':
  unittest.main()
