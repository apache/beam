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

"""Unit tests for apache_beam.io.debezium."""

# pytype: skip-file

import unittest

from apache_beam.coders import RowCoder
from apache_beam.io.debezium import DriverClassName
from apache_beam.io.debezium import ReadFromDebezium
from apache_beam.transforms.external import NamedTupleBasedPayloadBuilder


class ReadFromDebeziumTest(unittest.TestCase):
  def test_omitted_connection_properties_encodes(self):
    """connection_properties defaults to None and must be Optional in the
    payload schema so expansion does not fail before the expansion service.
    """
    transform = ReadFromDebezium(
        connector_class=DriverClassName.MYSQL,
        username='user',
        password='password',
        host='localhost',
        port=3306)
    self.assertIsNone(transform.params.connection_properties)

    payload = NamedTupleBasedPayloadBuilder(transform.params).build()
    decoded = RowCoder(payload.schema).decode(payload.payload)
    self.assertIsNone(decoded.connection_properties)


if __name__ == '__main__':
  unittest.main()
