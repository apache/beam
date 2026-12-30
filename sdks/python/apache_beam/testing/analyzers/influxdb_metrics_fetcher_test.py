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
import os
import unittest
from pathlib import Path
from unittest import mock

try:
  import pandas as pd

  from apache_beam.testing.analyzers import constants
  from apache_beam.testing.analyzers import perf_analysis
  from apache_beam.testing.analyzers import perf_analysis_utils
  from apache_beam.testing.analyzers.influxdb_metrics_fetcher import InfluxDBMetricsFetcher
except ModuleNotFoundError as exc:
  if exc.name not in ('pandas', 'google', 'google.api_core'):
    raise
  raise unittest.SkipTest('Missing performance analysis dependencies.') from exc


class InfluxDBMetricsFetcherTest(unittest.TestCase):
  def setUp(self):
    self.fetcher = InfluxDBMetricsFetcher('http://localhost:8086/', 'u', 'p')
    self.config = perf_analysis_utils.TestConfigContainer(
        metric_name='flink_runtime',
        project='apache-beam-testing',
        metrics_dataset='beam_test_metrics',
        metrics_table='go_batch_gbk_1',
        test_id='go_flink_batch_gbk_1',
        test_description='GBK')
    patcher = mock.patch('requests.get')
    self.get = patcher.start()
    self.addCleanup(patcher.stop)
    self.response = self.get.return_value
    self.response.status_code = 200

  def test_invalid_host(self):
    for host in ('10.128.0.96:8086',
                 'http://',
                 '///',
                 'ftp://localhost',
                 'http://bad host',
                 'http://localhost:bad',
                 'http://u:p@host',
                 'http://localhost:0',
                 'http://localhost:8086?',
                 'http://localhost:8086#',
                 'http://localhost:8086/;p=1',
                 'http://host?db=test',
                 'http://host#fragment'):
      with self.subTest(host=host), self.assertRaises(ValueError):
        InfluxDBMetricsFetcher(host, 'u', 'p')
    self.get.assert_not_called()

  def test_https_base_path(self):
    fetcher = InfluxDBMetricsFetcher('https://host/influx/', 'u', 'p')
    self.response.json.return_value = {'results': [{}]}
    fetcher.fetch_metric_data(test_config=self.config)
    self.assertEqual(self.get.call_args.args[0], 'https://host/influx/query')

  def test_fetch(self):
    self.response.json.return_value = {
        'results': [{
            'series': [{
                'columns': ['value', 'time'],
                'values': [
                    [3.25, '2026-12-03T10:00:00.123Z'],
                    [],
                    [float('nan'), '2026-12-02T10:00:00Z'],
                    [float('inf'), '2026-12-02T10:00:00Z'],
                    [True, '2026-12-02T10:00:00Z'],
                    ['3.2', '2026-12-02T10:00:00Z'],
                    [None, '2026-12-02T10:00:00Z'],
                    [0, '2026-12-01T10:00:00Z'],
                ],
            }]
        }]
    }
    data = self.fetcher.fetch_metric_data(test_config=self.config)
    self.response.raise_for_status.assert_called_once()
    self.get.assert_called_once_with(
        'http://localhost:8086/query',
        params={
            'db': 'beam_test_metrics',
            'q': (
                'SELECT "value" FROM "go_batch_gbk_1" '
                '''WHERE "metric" = 'flink_runtime' AND time <= now() '''
                'ORDER BY time DESC LIMIT %d' %
                constants._NUM_DATA_POINTS_TO_RUN_CHANGE_POINT_ANALYSIS)
        },
        auth=('u', 'p'),
        timeout=(5, 30),
        allow_redirects=False)
    data.sort_by_timestamp()
    self.assertEqual(list(data.values), [0, 3.25])
    self.assertEqual(
        list(data.timestamps),
        [
            pd.Timestamp('2026-12-01T10:00Z'),
            pd.Timestamp('2026-12-03T10:00:00.123Z')
        ])

  def test_missing_series(self):
    self.response.json.return_value = {'results': [{'statement_id': 0}]}
    self.assertFalse(
        perf_analysis.run_change_point_analysis(self.config, self.fetcher))

  def test_query_error(self):
    for body in [{'error': 'bad query'}, {'results': [{'error': 'bad query'}]}]:
      self.response.json.return_value = body
      with self.assertRaisesRegex(RuntimeError, 'bad query'):
        self.fetcher.fetch_metric_data(test_config=self.config)

  def test_invalid_config(self):
    for key, value in [
        ('metric_name', "invalid'tag"),
        ('metric_name', 42),
        ('metrics_table', 'invalid"table'),
        ('metrics_table', None),
        ('metrics_dataset', '   '),
        ('metrics_dataset', None),
    ]:
      with self.subTest(key=key, value=value):
        with mock.patch.object(self.config, key, value):
          with self.assertRaises(ValueError):
            self.fetcher.fetch_metric_data(test_config=self.config)
    self.get.assert_not_called()

  def test_empty_credentials(self):
    for index in range(3):
      for blank in ('', '  '):
        with self.subTest(index=index, blank=blank):
          args = ['http://localhost:8086', 'u', 'p']
          args[index] = blank
          with self.assertRaisesRegex(ValueError, 'host and credentials'):
            InfluxDBMetricsFetcher(*args)

  def test_redirect(self):
    self.response.status_code = 302
    with self.assertRaisesRegex(RuntimeError, 'redirect.*302'):
      self.fetcher.fetch_metric_data(test_config=self.config)
    self.response.json.assert_not_called()

  def test_missing_values(self):
    self.response.json.return_value = {
        'results': [{
            'series': [{}, {
                'values': None
            }, {
                'values': []
            }]
        }]
    }
    data = self.fetcher.fetch_metric_data(test_config=self.config)
    self.assertEqual(data.values, [])
    self.assertEqual(data.timestamps, [])

  def test_missing_timestamp(self):
    for columns, row in [
        (['time', 'value'], [None, 1]),
        (['value', 'time'], [1]),
        (['value'], [1]),
    ]:
      with self.subTest(columns=columns):
        self.response.json.return_value = {
            'results': [{
                'series': [{
                    'columns': columns, 'values': [row]
                }]
            }]
        }
        with self.assertRaisesRegex(ValueError, 'Missing timestamp'):
          self.fetcher.fetch_metric_data(test_config=self.config)

  @mock.patch.dict(os.environ, {}, clear=True)
  def test_cli_missing_environment(self):
    with self.assertRaisesRegex(ValueError, 'host and credentials'):
      perf_analysis.main(['--config_file_path=x', '--metrics_source=influxdb'])

  @mock.patch.object(perf_analysis, 'run')
  def test_cli_default(self, run):
    perf_analysis.main(['--config_file_path=tests_config.yaml'])
    options = run.call_args.kwargs
    self.assertIsInstance(
        options['big_query_metrics_fetcher'],
        perf_analysis.BigQueryMetricsFetcher)
    self.assertTrue(options['check_issue_history'])
    self.assertFalse(options['save_alert_metadata'])

  @mock.patch.dict(
      os.environ,
      {
          'INFLUXDB_HOST': ' http://localhost:8086/ ',
          'INFLUXDB_USER': ' u ',
          'INFLUXDB_USER_PASSWORD': ' p ',
      })
  @mock.patch.object(perf_analysis, 'run')
  def test_cli_influxdb(self, run):
    args = [
        '--config_file_path=.test-infra/performance/go_tests_config.yaml',
        '--metrics_source=influxdb'
    ]
    for publish in (False, True):
      with self.subTest(publish=publish):
        perf_analysis.main(
            args + (['--save_alert_metadata'] if publish else []))
        options = run.call_args.kwargs
        self.assertEqual(options['check_issue_history'], publish)
        self.assertEqual(options['save_alert_metadata'], publish)
        fetcher = options['big_query_metrics_fetcher']
        self.assertIsInstance(fetcher, InfluxDBMetricsFetcher)
        self.response.json.return_value = {'results': [{}]}
        fetcher.fetch_metric_data(test_config=self.config)
        self.assertEqual(
            self.get.call_args.args[0], 'http://localhost:8086/query')
        self.assertEqual(self.get.call_args.kwargs['auth'], ('u', ' p '))

  def test_go_config(self):
    # Gradle runs tox from a nested copy of the SDK without .test-infra.
    for parent in Path(__file__).resolve().parents:
      infra = parent / '.test-infra'
      if infra.is_dir():
        break
    else:
      self.skipTest('Go configuration requires a Beam source checkout.')

    config_path = infra / 'performance' / 'go_tests_config.yaml'
    config = perf_analysis_utils.read_test_config(str(config_path))
    expected = set()
    for runner, counts in [('dataflow', (4, 3, 7, 4, 2)),
                           ('flink', (3, 3, 6, 4, 2))]:
      groups = ('cogbk', 'combine', 'gbk', 'pardo', 'sideinput')
      for group, count in zip(groups, counts):
        for i in range(1, count + 1):
          expected.add((f'go_batch_{group}_{i}', f'{runner}_runtime'))
    actual = set()
    for test_id, params in config.items():
      test = perf_analysis.get_test_config_container(
          params, test_id, params['metric_name'])
      self.assertEqual(test.metrics_dataset, 'beam_test_metrics')
      actual.add((test.metrics_table, test.metric_name))
    self.assertEqual(len(config), 38)
    self.assertEqual(actual, expected)

  @mock.patch.object(perf_analysis, 'publish_issue_metadata_to_big_query')
  @mock.patch.object(perf_analysis, 'create_performance_alert')
  @mock.patch.object(
      perf_analysis, 'get_existing_issues_data', return_value=None)
  @mock.patch.object(
      perf_analysis, 'find_latest_change_point_index', return_value=5)
  def test_alert_modes(self, detect, history, alert, publish):
    fetcher = mock.Mock()
    metric_data = perf_analysis_utils.MetricContainer(
        values=[1] * 5 + [5] * 5,
        timestamps=list(pd.date_range('2026-12-01', periods=10, tz='UTC')))
    fetcher.fetch_metric_data.return_value = metric_data
    self.assertTrue(
        perf_analysis.run_change_point_analysis(
            self.config, fetcher, check_issue_history=False))
    history.assert_not_called()
    alert.assert_not_called()
    publish.assert_not_called()

    alert.return_value = (42, 'https://example.org/42')
    perf_analysis.run_change_point_analysis(
        self.config,
        fetcher,
        save_alert_metadata=True,
        check_issue_history=False)
    history.assert_called_once_with(table_name='go_batch_gbk_1_flink_runtime')
    alert.assert_called_once()
    publish.assert_called_once()


if __name__ == '__main__':
  unittest.main()
