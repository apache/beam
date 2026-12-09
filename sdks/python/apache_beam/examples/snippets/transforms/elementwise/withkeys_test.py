# coding=utf-8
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

# pytype: skip-file
# pylint:disable=line-too-long

import unittest

import mock

from apache_beam.examples.snippets.util import assert_matches_stdout
from apache_beam.testing.test_pipeline import TestPipeline

from . import withkeys_constant
from . import withkeys_lambda


def check_garden_plants(actual):
  expected = '''[START garden_plants]
('garden', {'icon': '🍓', 'name': 'Strawberry', 'duration': 'perennial'})
('garden', {'icon': '🥕', 'name': 'Carrot', 'duration': 'biennial'})
('garden', {'icon': '🍆', 'name': 'Eggplant', 'duration': 'perennial'})
('garden', {'icon': '🍅', 'name': 'Tomato', 'duration': 'annual'})
('garden', {'icon': '🥔', 'name': 'Potato', 'duration': 'perennial'})
[END garden_plants]'''.splitlines()[1:-1]
  assert_matches_stdout(actual, expected)


def check_plants_by_duration(actual):
  expected = '''[START plants_by_duration]
('perennial', {'icon': '🍓', 'name': 'Strawberry', 'duration': 'perennial'})
('biennial', {'icon': '🥕', 'name': 'Carrot', 'duration': 'biennial'})
('perennial', {'icon': '🍆', 'name': 'Eggplant', 'duration': 'perennial'})
('annual', {'icon': '🍅', 'name': 'Tomato', 'duration': 'annual'})
('perennial', {'icon': '🥔', 'name': 'Potato', 'duration': 'perennial'})
[END plants_by_duration]'''.splitlines()[1:-1]
  assert_matches_stdout(actual, expected)


@mock.patch('apache_beam.Pipeline', TestPipeline)
@mock.patch(
    'apache_beam.examples.snippets.transforms.elementwise.withkeys_constant.print',
    str)
@mock.patch(
    'apache_beam.examples.snippets.transforms.elementwise.withkeys_lambda.print',
    str)
class WithKeysTest(unittest.TestCase):
  def test_withkeys_constant(self):
    withkeys_constant.withkeys_constant(check_garden_plants)

  def test_withkeys_lambda(self):
    withkeys_lambda.withkeys_lambda(check_plants_by_duration)


if __name__ == '__main__':
  unittest.main()
