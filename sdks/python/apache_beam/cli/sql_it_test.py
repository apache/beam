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

"""Integration tests for `beam sql` (`BeamSqlLine` + resolved IO connectors).

Skipped during normal offline unit-test runs unless `--test-pipeline-options`
is provided (as in `sdks/python/test-suites/direct/common.gradle`'s
`postCommitIT`) or `BEAM_SQL_IT=1` is set in the environment.
"""

import contextlib
import io
import os
import shutil
import tempfile
import unittest
from unittest import mock

from apache_beam.cli import main as cli
from apache_beam.cli import sql
from apache_beam.testing.test_pipeline import TestPipeline


def _require_integration_test() -> None:
  if os.environ.get('BEAM_SQL_IT'):
    return
  # Raises unittest.SkipTest when `--test-pipeline-options` is not provided so
  # normal offline unit-test suites stay fast and do not hit Maven Central.
  TestPipeline(is_integration_test=True)


class SqlShellIT(unittest.TestCase):
  def setUp(self):
    _require_integration_test()
    self.tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
    self.beam_home = os.path.join(self.tmp, '.beam')

  def test_e2e_csv_filter_aggregate_to_parquet(self):
    _, detected_home = sql._find_java()
    self.assertNotEqual(detected_home, '/usr')

    # Pass an explicit published Beam release from Maven Central so release
    # branches do not break between branch cut (when `version.py` drops `.dev`)
    # and Maven Central publication.
    versions = sql._fetch_maven_versions()
    self.assertTrue(
        versions, 'expected published Beam releases from Maven Central')
    published_version = versions[0]

    work_dir = os.path.join(self.tmp, 'e2e_sql')
    os.makedirs(work_dir)
    with open(os.path.join(work_dir, 'orders.csv'), 'w', encoding='utf-8') as f:
      f.write('alice,120\nbob,40\nalice,80\ncarol,200\n')
    os.makedirs(os.path.join(work_dir, 'totals'))
    os.makedirs(os.path.join(work_dir, 'totals_from_file'))

    sql_script = os.path.join(work_dir, 'query.sql')
    with open(sql_script, 'w', encoding='utf-8') as f:
      f.write(
          'CREATE EXTERNAL TABLE orders (customer VARCHAR, amount INTEGER) '
          "TYPE text LOCATION 'orders.csv';\n"
          'CREATE EXTERNAL TABLE totals (customer VARCHAR, total_amount BIGINT) '
          "TYPE parquet LOCATION 'totals_from_file/';\n"
          'INSERT INTO totals SELECT customer, SUM(amount) FROM orders '
          'WHERE amount >= 50 GROUP BY customer;\n')

    old_cwd = os.getcwd()
    try:
      os.chdir(work_dir)
      with mock.patch.dict(os.environ, {'BEAM_HOME': self.beam_home}):
        rc_e = cli.main([
            'sql',
            '--version',
            published_version,
            '--io',
            'parquet',
            '-e',
            'CREATE EXTERNAL TABLE orders (customer VARCHAR, amount INTEGER) '
            "TYPE text LOCATION 'orders.csv';",
            '-e',
            'CREATE EXTERNAL TABLE totals '
            '(customer VARCHAR, total_amount BIGINT) '
            "TYPE parquet LOCATION 'totals/';",
            '-e',
            'INSERT INTO totals SELECT customer, SUM(amount) FROM orders '
            'WHERE amount >= 50 GROUP BY customer;',
        ])
        self.assertEqual(rc_e, 0)

        cached_err = io.StringIO()
        with contextlib.redirect_stderr(cached_err):
          rc_f = cli.main([
              'sql',
              '--version',
              published_version,
              '--io',
              'parquet',
              '-f',
              'query.sql',
          ])
        self.assertEqual(rc_f, 0)
        self.assertIn('Using cached Beam SQL classpath.', cached_err.getvalue())
    finally:
      os.chdir(old_cwd)

    expected_rows = [
        {
            'customer': 'alice', 'total_amount': 200
        },
        {
            'customer': 'carol', 'total_amount': 200
        },
    ]
    for out_subdir in ('totals', 'totals_from_file'):
      out_path = os.path.join(work_dir, out_subdir)
      shards = [
          os.path.join(out_path, name) for name in os.listdir(out_path)
          if not name.startswith('.') and
          os.path.isfile(os.path.join(out_path, name))
      ]
      self.assertTrue(shards, f'expected Parquet shard files in {out_path}')
      with open(shards[0], 'rb') as pf:
        self.assertEqual(pf.read(4), b'PAR1')
      try:
        import pyarrow.parquet as pq
      except ImportError:
        pq = None
      if pq is not None:
        rows = sorted(
            pq.read_table(out_path).to_pylist(), key=lambda r: r['customer'])
        self.assertEqual(rows, expected_rows)


if __name__ == '__main__':
  unittest.main()
