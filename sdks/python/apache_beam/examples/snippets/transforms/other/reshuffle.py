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

# beam-playground:
#   name: Reshuffle
#   description: Redistribute individual items after expanding batches.
#   multifile: false
#   default_example: false
#   context_line: 42
#   categories:
#     - Core Transforms
#   complexity: BASIC
#   tags:
#     - transforms
#     - parallelism


def reshuffle(test=None):
  # [START reshuffle]
  import apache_beam as beam

  with beam.Pipeline() as pipeline:
    plants = (
        pipeline
        | 'Seed orders' >> beam.Create([['carrot', 'pea'], ['pea', 'corn']])
        | 'Unpack orders' >> beam.FlatMap(lambda order: order)
        | 'Redistribute plants' >> beam.Reshuffle())

    plants | beam.Map(print)
    # [END reshuffle]

    if test:
      test(plants)


if __name__ == '__main__':
  reshuffle()
