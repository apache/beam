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

from apache_beam.transforms.external import ExternalTransform
from apache_beam.transforms.external import ImplicitSchemaPayloadBuilder


class GenerateSequence(ExternalTransform):
  """

        An external PTransform which provides a bounded or unbounded stream of
        integers using the Beam Java SDK.

        This transform uses a Java expansion service. By default, it connects to
        `localhost:8097`; the service must be running when the pipeline is
        constructed. Flink's Job Server provides a built-in expansion service on
        port 8097. To use a different service, pass its address with the
        `expansion_service` parameter. A Java runtime is required when starting
        a local Java expansion service.

        For more information, see the `Use cross-language transforms
        <https://beam.apache.org/documentation/programming-guide/#use-x-lang-transforms>`__
        and `Multi-language pipelines
        <https://beam.apache.org/documentation/programming-guide/#multi-language-pipelines>`__
        sections of the Beam Programming Guide.

        Note: Runners need to support translating Read operations in order to use
        this source.

        Experimental; no backwards compatibility guarantees.
  """
  URN = 'beam:external:java:generate_sequence:v1'

  def __init__(
      self,
      start,
      stop=None,
      elements_per_period=None,
      max_read_time=None,
      expansion_service=None):
    super().__init__(
        self.URN,
        ImplicitSchemaPayloadBuilder({
            'start': start,
            'stop': stop,
            'elements_per_period': elements_per_period,
            'max_read_time': max_read_time,
        }),
        expansion_service)
