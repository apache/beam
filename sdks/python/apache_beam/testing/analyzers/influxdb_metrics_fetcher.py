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

import pandas as pd
import requests

from apache_beam.testing.analyzers import constants
from apache_beam.testing.analyzers.perf_analysis_utils import MetricContainer
from apache_beam.testing.analyzers.perf_analysis_utils import MetricsFetcher
from apache_beam.testing.analyzers.perf_analysis_utils import TestConfigContainer


class InfluxDBMetricsFetcher(MetricsFetcher):
  """Read the value field for one measurement and exact metric tag."""

  def __init__(self, host: str, user: str, password: str):
    if not host or not user or not password:
      raise ValueError('InfluxDB host and credentials are required.')
    self._url = host.rstrip('/') + '/query'
    self._auth = (user, password)

  def fetch_metric_data(
      self, *, test_config: TestConfigContainer) -> MetricContainer:
    measurement = test_config.metrics_table
    metric = test_config.metric_name
    if not all(
        re.fullmatch(r'[a-zA-Z0-9_]+', name) for name in (measurement, metric)):
      raise ValueError('Invalid InfluxDB measurement or metric name.')

    limit = constants._NUM_DATA_POINTS_TO_RUN_CHANGE_POINT_ANALYSIS
    query = (
        f'SELECT "value" FROM "{measurement}" '
        f"""WHERE "metric" = '{metric}' AND time <= now() """
        f'ORDER BY time DESC LIMIT {limit}')
    response = requests.get(
        self._url,
        params={'db': test_config.metrics_dataset, 'q': query},
        auth=self._auth,
        timeout=(5, 30),
        allow_redirects=False)
    response.raise_for_status()
    payload = response.json()
    if 'error' in payload:
      raise RuntimeError(payload['error'])
    result, = payload['results']
    if 'error' in result:
      raise RuntimeError(result['error'])

    timestamps = []
    values = []
    for series in result.get('series', []):
      columns = series['columns']
      time_index = columns.index('time')
      value_index = columns.index('value')
      for row in series['values']:
        value = row[value_index]
        if value is None or not math.isfinite(value):
          continue
        timestamp = pd.to_datetime(row[time_index], utc=True)
        if pd.isna(timestamp):
          raise ValueError('Missing timestamp for %s' % measurement)
        timestamps.append(timestamp)
        values.append(value)

    logging.info(
        'Fetched %d samples for %s (%s)', len(values), measurement, metric)
    return MetricContainer(values=values, timestamps=timestamps)
