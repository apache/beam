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

from typing import Any
from typing import Optional

from apache_beam.transforms.interval_join import IntervalJoin
from apache_beam.yaml import yaml_provider


def _interval_join(
    key: str,
    left_timestamp: str,
    right_timestamp: str,
    lower_bound: Any,
    upper_bound: Any,
    max_watermark_skew: Optional[Any] = None,
    skew_action: Optional[str] = None,
    max_buffered_records_per_key: Optional[int] = None):
  parse_duration = yaml_provider.YamlProviders.WindowInto._parse_duration
  lower_bound_seconds = parse_duration(lower_bound, 'lower_bound')
  upper_bound_seconds = parse_duration(upper_bound, 'upper_bound')
  max_skew_seconds = (
      parse_duration(max_watermark_skew, 'max_watermark_skew')
      if max_watermark_skew is not None else None)
  return IntervalJoin(
      key=key,
      left_timestamp=left_timestamp,
      right_timestamp=right_timestamp,
      lower_bound=lower_bound_seconds,
      upper_bound=upper_bound_seconds,
      max_watermark_skew=max_skew_seconds,
      skew_action=skew_action,
      max_buffered_records_per_key=max_buffered_records_per_key)


def create_interval_join_providers():
  return [yaml_provider.InlineProvider({'IntervalJoin': _interval_join})]
