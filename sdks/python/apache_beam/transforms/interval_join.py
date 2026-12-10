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

"""Event-time interval joins for two keyed PCollections."""

import datetime
import math
from collections.abc import Mapping
from typing import Any
from typing import Optional

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.coders import registry
from apache_beam.transforms import userstate
from apache_beam.transforms.timeutil import TimeDomain
from apache_beam.transforms.window import TimestampedValue
from apache_beam.typehints import row_type
from apache_beam.typehints import typehints
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.utils.timestamp import MAX_TIMESTAMP
from apache_beam.utils.timestamp import MIN_TIMESTAMP
from apache_beam.utils.timestamp import Timestamp

_MICROS_PER_SECOND = 1000000
_TIMER_GRANULARITY_MICROS = 1000


def _clamp_timestamp_micros(timestamp_micros: int) -> int:
  return max(MIN_TIMESTAMP.micros, min(timestamp_micros, MAX_TIMESTAMP.micros))


def _timer_timestamp(expiry_micros: int) -> Timestamp:
  # Round up because runner timer timestamps have millisecond resolution.
  timer_micros = (
      expiry_micros // _TIMER_GRANULARITY_MICROS +
      1) * _TIMER_GRANULARITY_MICROS
  return Timestamp(micros=_clamp_timestamp_micros(timer_micros))


def _duration_micros(value: Any, name: str) -> int:
  if isinstance(value, datetime.timedelta):
    micros = ((value.days * 86400 + value.seconds) * _MICROS_PER_SECOND +
              value.microseconds)
  elif isinstance(value, bool) or not isinstance(value, (int, float)):
    raise TypeError(f'{name} must be a number of seconds or timedelta.')
  elif isinstance(value, float) and not math.isfinite(value):
    raise ValueError(f'{name} must be finite.')
  else:
    micros = round(value * _MICROS_PER_SECOND)
  return int(micros)


def _field_value(element: Any, field: str, side: str) -> Any:
  try:
    if isinstance(element, Mapping):
      return element[field]
    return getattr(element, field)
  except (AttributeError, KeyError) as exc:
    raise ValueError(
        f'{side} record has no configured field {field!r}.') from exc


def _as_timestamp(value: Any, field: str, side: str) -> Timestamp:
  try:
    return Timestamp.of(value)
  except (TypeError, ValueError, OverflowError) as exc:
    raise ValueError(
        f'{side} timestamp field {field!r} must contain a Beam timestamp '
        f'value; got {value!r}.') from exc


class IntervalJoin(beam.PTransform):
  """Joins two PCollections on a key and inclusive event-time interval.

  Apply this transform to a mapping with ``left`` and ``right`` PCollections::

      joined = {
          'left': left,
          'right': right,
      } | IntervalJoin(
          key='user_id',
          left_timestamp='click_time',
          right_timestamp='order_time',
          lower_bound=0,
          upper_bound=900)

  A match is emitted when::

      lower_bound <= right_timestamp - left_timestamp <= upper_bound

  Bounds and numeric timestamps are expressed in seconds. Timestamp fields
  must be convertible to ``apache_beam.utils.timestamp.Timestamp``. Output
  elements are ``beam.Row(left=<left record>, right=<right record>)`` values,
  timestamped with the later input event timestamp. Every matching pair is
  emitted; ordering is unspecified.

  State is scoped by key and window. The inputs must use identical, non-merging
  windowing strategies, and each configured timestamp must fall within the
  record's assigned window. A watermark timer expires a left record after the
  right-side match horizon, and a right record after the corresponding
  left-side horizon. Timer deadlines are rounded up to the next millisecond
  boundary to avoid early eviction at inclusive interval boundaries. As with
  other watermark-based state cleanup, records that arrive after the relevant
  timer has fired cannot match against evicted state.

  The Python SDK does not currently expose the individual input watermarks to
  a stateful DoFn. Consequently, ``max_watermark_skew`` is rejected rather
  than approximated using event timestamps or a merged watermark. State can
  therefore grow while an input watermark stalls; an optional per-key/window
  record limit can fail the pipeline before the buffer exceeds that limit.

  Args:
    key: Field name used as the join key in both input records.
    left_timestamp: Field name containing the left event timestamp.
    right_timestamp: Field name containing the right event timestamp.
    lower_bound: Inclusive lower bound in seconds (or a timedelta).
    upper_bound: Inclusive upper bound in seconds (or a timedelta).
    max_watermark_skew: Reserved for actual per-input watermark support. A
      non-None value currently raises ``NotImplementedError``.
    skew_action: ``'drop'`` or ``'dlq'``. Only validated until per-input
      watermark access is available.
    max_buffered_records_per_key: Optional maximum number of buffered records
      per key and window. Exceeding it fails the pipeline; records are not
      silently dropped.
  """
  def __init__(
      self,
      key: str,
      left_timestamp: str,
      right_timestamp: str,
      lower_bound: Any,
      upper_bound: Any,
      max_watermark_skew: Optional[Any] = None,
      skew_action: Optional[str] = None,
      max_buffered_records_per_key: Optional[int] = None):
    super().__init__()
    for name, value in (
        ('key', key),
        ('left_timestamp', left_timestamp),
        ('right_timestamp', right_timestamp)):
      if not isinstance(value, str) or not value:
        raise ValueError(f'{name} must be a non-empty field name.')

    self.key = key
    self.left_timestamp = left_timestamp
    self.right_timestamp = right_timestamp
    self.lower_bound_micros = _duration_micros(lower_bound, 'lower_bound')
    self.upper_bound_micros = _duration_micros(upper_bound, 'upper_bound')
    if self.lower_bound_micros > self.upper_bound_micros:
      raise ValueError('lower_bound must be less than or equal to upper_bound.')

    if skew_action is not None and skew_action not in ('drop', 'dlq'):
      raise ValueError("skew_action must be either 'drop' or 'dlq'.")
    if max_watermark_skew is not None:
      skew_micros = _duration_micros(max_watermark_skew, 'max_watermark_skew')
      if skew_micros < 0:
        raise ValueError('max_watermark_skew must be non-negative.')
      raise NotImplementedError(
          'IntervalJoin cannot inspect individual input PCollection '
          'watermarks with the current Python SDK. max_watermark_skew is not '
          'supported; no timestamp-based approximation is used.')
    if skew_action is not None:
      raise ValueError(
          'skew_action requires max_watermark_skew, which is not supported by '
          'the current Python SDK.')

    if (max_buffered_records_per_key is not None and
        (isinstance(max_buffered_records_per_key, bool) or
         not isinstance(max_buffered_records_per_key, int) or
         max_buffered_records_per_key < 1)):
      raise ValueError('max_buffered_records_per_key must be a positive int.')
    self.max_buffered_records_per_key = max_buffered_records_per_key

  def _prepare(
      self, record: Any, side: str, assigned_window) -> TimestampedValue:
    timestamp_field = (
        self.left_timestamp if side == 'left' else self.right_timestamp)
    key = _field_value(record, self.key, side)
    if key is None:
      raise ValueError(f'{side} join key field {self.key!r} cannot be None.')
    try:
      hash(key)
    except TypeError as exc:
      raise ValueError(
          f'{side} join key field {self.key!r} must be hashable.') from exc
    event_timestamp = _as_timestamp(
        _field_value(record, timestamp_field, side), timestamp_field, side)
    if not assigned_window.start <= event_timestamp < assigned_window.end:
      raise ValueError(
          f'{side} timestamp field {timestamp_field!r} must fall within its '
          f'assigned window {assigned_window!r}.')
    return TimestampedValue((key, (side, record, event_timestamp.micros)),
                            event_timestamp)

  def expand(self, pcolls):
    if not isinstance(pcolls, Mapping) or set(pcolls) != {'left', 'right'}:
      raise ValueError(
          "IntervalJoin expects a mapping with exactly 'left' and 'right' "
          'PCollections.')
    left = pcolls['left']
    right = pcolls['right']
    if not isinstance(left, beam.PCollection) or not isinstance(
        right, beam.PCollection):
      raise TypeError('IntervalJoin inputs must both be PCollections.')
    if left.pipeline is not right.pipeline:
      raise ValueError('IntervalJoin inputs must belong to the same pipeline.')
    if left.windowing != right.windowing:
      raise ValueError(
          'IntervalJoin inputs must have identical windowing strategies.')
    if left.windowing.windowfn.is_merging():
      raise ValueError('IntervalJoin does not support merging windows.')

    try:
      left_fields = dict(named_fields_from_element_type(left.element_type))
      right_fields = dict(named_fields_from_element_type(right.element_type))
    except (TypeError, ValueError) as exc:
      raise ValueError(
          'IntervalJoin requires schema-bearing input records to validate '
          'join fields and key coders.') from exc
    if self.key not in left_fields or self.key not in right_fields:
      raise ValueError(
          f'Join key field {self.key!r} must exist in both input schemas.')
    if (self.left_timestamp not in left_fields or
        self.right_timestamp not in right_fields):
      raise ValueError(
          'Configured timestamp fields must exist in their respective input '
          'schemas.')
    left_key_type = left_fields[self.key]
    right_key_type = right_fields[self.key]
    if left_key_type != right_key_type:
      raise ValueError(
          'Join key fields must have the same schema type on both inputs.')
    key_coder = registry.get_coder(left_key_type)
    if not key_coder.is_deterministic():
      raise ValueError(
          f'Join key field type {left_key_type!r} has non-deterministic coder '
          f'{key_coder!r}.')

    left_value_coder = registry.get_coder(left.element_type)
    right_value_coder = registry.get_coder(right.element_type)
    left_state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), left_value_coder))
    right_state_coder = coders.TupleCoder(
        (coders.VarIntCoder(), right_value_coder))
    output_type = row_type.RowTypeConstraint.from_fields([
        ('left', left.element_type),
        ('right', right.element_type),
    ])

    prepare = self._prepare

    class _PrepareRecordFn(beam.DoFn):
      def __init__(self, side):
        self.side = side

      def process(self, record, assigned_window=beam.DoFn.WindowParam):
        yield prepare(record, self.side, assigned_window)

    prepared = {
        'left': left
        | 'PrepareLeftIntervalJoinRecords' >> beam.ParDo(
            _PrepareRecordFn('left')).with_output_types(
                typehints.KV[left_key_type,
                             typehints.Tuple[str, left.element_type, int]]),
        'right': right
        | 'PrepareRightIntervalJoinRecords' >> beam.ParDo(
            _PrepareRecordFn('right')).with_output_types(
                typehints.KV[right_key_type,
                             typehints.Tuple[str, right.element_type, int]]),
    }
    unified = tuple(
        prepared.values()) | 'FlattenIntervalJoinInputs' >> beam.Flatten()
    result = unified | 'MatchIntervalJoinRecords' >> beam.ParDo(
        self._create_dofn(left_state_coder,
                          right_state_coder)).with_output_types(output_type)
    return {'output': result}

  def _create_dofn(self, left_state_coder, right_state_coder):
    lower_bound_micros = self.lower_bound_micros
    upper_bound_micros = self.upper_bound_micros
    max_records = self.max_buffered_records_per_key

    class _IntervalJoinFn(beam.DoFn):
      LEFT_STATE = userstate.BagStateSpec('left_records', left_state_coder)
      RIGHT_STATE = userstate.BagStateSpec('right_records', right_state_coder)
      NEXT_EXPIRY = userstate.ReadModifyWriteStateSpec(
          'next_expiry_micros', coders.VarIntCoder())
      BUFFERED_COUNT = userstate.ReadModifyWriteStateSpec(
          'buffered_count', coders.VarIntCoder())
      CLEANUP_TIMER = userstate.TimerSpec('cleanup', TimeDomain.WATERMARK)

      def process(
          self,
          element,
          left_state=beam.DoFn.StateParam(LEFT_STATE),
          right_state=beam.DoFn.StateParam(RIGHT_STATE),
          next_expiry_state=beam.DoFn.StateParam(NEXT_EXPIRY),
          count_state=beam.DoFn.StateParam(BUFFERED_COUNT),
          cleanup_timer=beam.DoFn.TimerParam(CLEANUP_TIMER)):
        _, (side, record, event_timestamp_micros) = element
        opposite_state = right_state if side == 'left' else left_state

        for opposite_timestamp_micros, opposite_record in opposite_state.read():
          delta = opposite_timestamp_micros - event_timestamp_micros
          if side == 'left':
            matches = lower_bound_micros <= delta <= upper_bound_micros
            left_record, right_record = record, opposite_record
            left_event_timestamp_micros = event_timestamp_micros
            right_event_timestamp_micros = opposite_timestamp_micros
          else:
            matches = lower_bound_micros <= -delta <= upper_bound_micros
            left_record, right_record = opposite_record, record
            left_event_timestamp_micros = opposite_timestamp_micros
            right_event_timestamp_micros = event_timestamp_micros
          if matches:
            yield TimestampedValue(
                beam.Row(left=left_record, right=right_record),
                Timestamp(
                    micros=max(
                        left_event_timestamp_micros,
                        right_event_timestamp_micros)))

        buffered_count = count_state.read() or 0
        if max_records is not None and buffered_count + 1 > max_records:
          raise RuntimeError(
              'IntervalJoin max_buffered_records_per_key exceeded for '
              f'key {element[0]!r}: limit is {max_records}.')

        own_state = left_state if side == 'left' else right_state
        own_state.add((event_timestamp_micros, record))
        count_state.write(buffered_count + 1)

        if side == 'left':
          expiry_micros = event_timestamp_micros + upper_bound_micros
        else:
          expiry_micros = event_timestamp_micros - lower_bound_micros
        deadline_micros = expiry_micros + 1
        current_deadline_micros = next_expiry_state.read()
        if (current_deadline_micros is None or
            deadline_micros < current_deadline_micros):
          cleanup_timer.set(_timer_timestamp(deadline_micros))
          next_expiry_state.write(_clamp_timestamp_micros(deadline_micros))

      @userstate.on_timer(CLEANUP_TIMER)
      def cleanup(
          self,
          left_state=beam.DoFn.StateParam(LEFT_STATE),
          right_state=beam.DoFn.StateParam(RIGHT_STATE),
          next_expiry_state=beam.DoFn.StateParam(NEXT_EXPIRY),
          count_state=beam.DoFn.StateParam(BUFFERED_COUNT),
          timestamp=beam.DoFn.TimestampParam,
          cleanup_timer=beam.DoFn.TimerParam(CLEANUP_TIMER)):
        if next_expiry_state.read() is None:
          return

        fired_deadline_micros = timestamp.micros
        if fired_deadline_micros >= MAX_TIMESTAMP.micros:
          left_state.clear()
          right_state.clear()
          next_expiry_state.clear()
          count_state.clear()
          return

        left_records = list(left_state.read())
        right_records = list(right_state.read())
        remaining_left = [
            item for item in left_records
            if item[0] + upper_bound_micros + 1 > fired_deadline_micros
        ]
        remaining_right = [
            item for item in right_records
            if item[0] - lower_bound_micros + 1 > fired_deadline_micros
        ]

        left_state.clear()
        right_state.clear()
        for item in remaining_left:
          left_state.add(item)
        for item in remaining_right:
          right_state.add(item)
        remaining_count = len(remaining_left) + len(remaining_right)
        count_state.write(remaining_count)

        deadlines = [
            item[0] + upper_bound_micros + 1 for item in remaining_left
        ] + [item[0] - lower_bound_micros + 1 for item in remaining_right]
        if deadlines:
          next_deadline_micros = min(deadlines)
          next_expiry_state.write(_clamp_timestamp_micros(next_deadline_micros))
          cleanup_timer.set(_timer_timestamp(next_deadline_micros))
        else:
          next_expiry_state.clear()
          count_state.clear()

    return _IntervalJoinFn()
