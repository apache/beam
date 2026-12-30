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

"""Read tagged load test metrics from the InfluxDB 1.x query API."""

import logging
import math
import re
from urllib.parse import urlparse

import pandas as pd
import requests

from apache_beam.testing.analyzers import constants
from apache_beam.testing.analyzers.perf_analysis_utils import MetricContainer
from apache_beam.testing.analyzers.perf_analysis_utils import MetricsFetcher
from apache_beam.testing.analyzers.perf_analysis_utils import TestConfigContainer


class InfluxDBMetricsFetcher(MetricsFetcher):
  """Read the value field for one measurement and exact metric tag."""
  def __init__(self, host: str, user: str, password: str):
    if not all(isinstance(s, str) and s.strip()
               for s in (host, user, password)):
      raise ValueError('InfluxDB host and credentials are required.')
    host = host.strip()
    parsed = urlparse(host)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname or
        parsed.username is not None or parsed.params or '?' in host or
        '#' in host or re.search(r'\s', host) or parsed.port == 0):
      raise ValueError('Expected an HTTP or HTTPS base URL for InfluxDB.')
    self._url = host.rstrip('/') + '/query'
    self._auth = (user.strip(), password)

  def fetch_metric_data(
      self, *, test_config: TestConfigContainer) -> MetricContainer:
    measurement = test_config.metrics_table
    metric = test_config.metric_name
    database = test_config.metrics_dataset
    if not isinstance(database, str) or not database.strip():
      raise ValueError('InfluxDB database is required.')
    if not all(isinstance(name, str) and re.fullmatch(r'[a-zA-Z0-9_]+', name)
               for name in (measurement, metric)):
      raise ValueError('Invalid InfluxDB measurement or metric name.')

    limit = constants._NUM_DATA_POINTS_TO_RUN_CHANGE_POINT_ANALYSIS
    query = (
        f'SELECT "value" FROM "{measurement}" '
        f"""WHERE "metric" = '{metric}' AND time <= now() """
        f'ORDER BY time DESC LIMIT {limit}')
    response = requests.get(
        self._url,
        params={
            'db': database.strip(),
            'q': query,
        },
        auth=self._auth,
        timeout=(5, 30),
        allow_redirects=False)
    response.raise_for_status()
    if 300 <= response.status_code < 400:
      raise RuntimeError(
          f'Unexpected HTTP redirect ({response.status_code}) from InfluxDB.')
    payload = response.json()
    if 'error' in payload:
      raise RuntimeError(payload['error'])
    result, = payload['results']
    if 'error' in result:
      raise RuntimeError(result['error'])

    timestamps = []
    values = []
    for series in result.get('series') or []:
      rows = series.get('values')
      if not rows:
        continue
      columns = series['columns']
      if 'time' not in columns:
        raise ValueError('Missing timestamp for %s' % measurement)
      time_index = columns.index('time')
      value_index = columns.index('value')
      for row in rows:
        value = row[value_index] if value_index < len(row) else None
        if (isinstance(value, bool) or not isinstance(value, (int, float)) or
            not math.isfinite(value)):
          continue
        timestamp = pd.to_datetime(
            row[time_index] if time_index < len(row) else None, utc=True)
        if pd.isna(timestamp):
          raise ValueError('Missing timestamp for %s' % measurement)
        timestamps.append(timestamp)
        values.append(value)

    logging.info(
        'Fetched %d samples for %s (%s)', len(values), measurement, metric)
    return MetricContainer(values=values, timestamps=timestamps)
