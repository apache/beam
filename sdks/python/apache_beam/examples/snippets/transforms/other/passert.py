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

# beam-playground:
#   name: AssertThat
#   description: Demonstration of assert_that usage to check the contents of a PCollection.
#   multifile: false
#   default_example: false
#   context_line: 42
#   categories:
#     - Core Transforms
#   complexity: BASIC
#   tags:
#     - transforms
#     - testing


def passert():
  # [START passert]
  import apache_beam as beam
  from apache_beam.testing.util import assert_that
  from apache_beam.testing.util import equal_to

  with beam.Pipeline() as pipeline:
    plants = (
        pipeline
        | 'Garden plants' >> beam.Create([
            '🍓Strawberry',
            '🥕Carrot',
            '🍆Eggplant',
            '🍅Tomato',
            '🥔Potato',
        ])
        | 'Uppercase' >> beam.Map(str.upper))

    # The pipeline fails if the elements differ. Their order does not matter.
    assert_that(
        plants,
        equal_to([
            '🥔POTATO',
            '🍅TOMATO',
            '🍆EGGPLANT',
            '🥕CARROT',
            '🍓STRAWBERRY',
        ]))
    # [END passert]


if __name__ == '__main__':
  passert()
