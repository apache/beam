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

"""Beam YAML provider for the Python IntervalJoin transform."""

import datetime
import math
import re
from typing import Any
from typing import Optional

from apache_beam.transforms.interval_join import IntervalJoin
from apache_beam.yaml import yaml_provider

_DURATION_UNITS = {'ms': 0.001, 's': 1, 'm': 60, 'h': 3600, 'd': 86400}


def _parse_duration(value, name):
  if isinstance(value, datetime.timedelta):
    return value
  try:
    if isinstance(value, str):
      number, unit = re.fullmatch(
          r'(.*?)(ms|[smhd])?', value.strip(), re.DOTALL).groups()
      seconds = float(number) * _DURATION_UNITS[unit or 's']
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
      raise TypeError
    else:
      seconds = value
    if isinstance(seconds, float) and not math.isfinite(seconds):
      raise ValueError
  except (TypeError, ValueError, OverflowError) as exc:
    raise ValueError(
        f'Invalid IntervalJoin {name} duration {value!r}. '
        'Expected finite seconds or a duration with units ms, s, m, h, or d.'
    ) from exc
  return seconds


def _interval_join(
    key: str,
    left_timestamp: str,
    right_timestamp: str,
    lower_bound: Any,
    upper_bound: Any,
    max_watermark_skew: Optional[Any] = None,
    skew_action: Optional[str] = None,
    max_buffered_records_per_key: Optional[int] = None):
  """Joins two schema-bearing inputs on a key and inclusive event-time bounds.

  The transform accepts the standard top-level YAML `windowing` setting,
  which applies the same windowing strategy to both inputs.
  Actual per-input watermark skew detection and its drop/DLQ actions are
  currently unsupported.

  Args:
    key: Join key field shared by the two input schemas.
    left_timestamp: Left input field containing the event timestamp.
    right_timestamp: Right input field containing the event timestamp.
    lower_bound: Inclusive lower bound on right minus left event time.
      Use numeric seconds or a signed duration string such as `-5s`.
    upper_bound: Inclusive upper bound on right minus left event time.
      Accepts the same durations as `lower_bound`.
    max_watermark_skew: Reserved for actual per-input watermark detection.
      Providing a value currently raises an error.
    skew_action: Reserved drop or DLQ action for watermark skew. Leave unset.
    max_buffered_records_per_key: Optional maximum total records buffered per
      key and window. The pipeline fails if the limit would be exceeded.
  """
  return IntervalJoin(
      key=key,
      left_timestamp=left_timestamp,
      right_timestamp=right_timestamp,
      lower_bound=_parse_duration(lower_bound, 'lower_bound'),
      upper_bound=_parse_duration(upper_bound, 'upper_bound'),
      max_watermark_skew=(
          _parse_duration(max_watermark_skew, 'max_watermark_skew')
          if max_watermark_skew is not None else None),
      skew_action=skew_action,
      max_buffered_records_per_key=max_buffered_records_per_key)


def create_interval_join_providers():
  return [yaml_provider.InlineProvider({'IntervalJoin': _interval_join})]
