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

"""Unbounded source transform for
    `Debezium <https://debezium.io/>`_.

    **Cross-language setup**

    The transforms in this module are cross-language transforms implemented in
    the Beam Java SDK. During pipeline construction, the Python SDK starts the
    module's default Java expansion service automatically. A Java runtime must
    be available on the machine that constructs the pipeline. The SDK downloads
    the published expansion-service JAR for a released Beam version or builds
    it from a Beam source checkout. To use a separately managed service, pass
    its address with the `expansion_service` parameter.

    The default expansion service for this module uses the
    `beam-sdks-java-io-debezium-expansion-service` JAR.

    If you use Flink's Job Server, its built-in expansion service is available
    on port 8097. Set `expansion_service` to a different address when needed.

    For more information, see the `Use cross-language transforms
    <https://beam.apache.org/documentation/programming-guide/#use-x-lang-transforms>`__
    and `Multi-language pipelines
    <https://beam.apache.org/documentation/programming-guide/#multi-language-pipelines>`__
    sections of the Beam Programming Guide."""

# pytype: skip-file

import json
from enum import Enum
from typing import NamedTuple
from typing import Optional

from apache_beam.transforms import Map
from apache_beam.transforms import PTransform
from apache_beam.transforms.external import BeamJarExpansionService
from apache_beam.transforms.external import ExternalTransform
from apache_beam.transforms.external import NamedTupleBasedPayloadBuilder

__all__ = ['ReadFromDebezium', 'DriverClassName']


def default_io_expansion_service():
  return BeamJarExpansionService(
      'sdks:java:io:debezium:expansion-service:shadowJar')


class DriverClassName(Enum):
  MYSQL = 'MySQL'
  POSTGRESQL = 'PostgreSQL'
  ORACLE = 'Oracle'
  DB2 = 'Db2'


ReadFromDebeziumSchema = NamedTuple(
    'ReadFromDebeziumSchema',
    [('connector_class', str), ('username', str), ('password', str),
     ('host', str), ('port', str), ('max_number_of_records', Optional[int]),
     ('connection_properties', list[str]),
     ('start_offset', Optional[list[str]]),
     ('offset_storage_path', Optional[str]), ('full_metadata', Optional[bool])])


class ReadFromDebezium(PTransform):
  """
        An external PTransform which reads from Debezium and returns
        a Dictionary for each item in the specified database
        connection.

        Experimental; no backwards compatibility guarantees.
    """
  URN = 'beam:transform:org.apache.beam:debezium_read:v1'

  def __init__(
      self,
      connector_class,
      username,
      password,
      host,
      port,
      max_number_of_records=None,
      connection_properties=None,
      start_offset=None,
      offset_storage_path=None,
      full_metadata=None,
      expansion_service=None):
    """
        Initializes a read operation from Debezium.

        :param connector_class: name of the jdbc driver class
        :param username: database username
        :param password: database password
        :param host: database host
        :param port: database port
        :param max_number_of_records: maximum number of records
                                      to be fetched before stop.
        :param connection_properties: properties of the debezium
                                      connection passed as string
                                      with format [propertyName=property;]*
                                      Set ``provide.transaction.metadata=true``
                                      to add a ``transaction`` key to records
                                      and emit transaction BEGIN/END records.
        :param start_offset: starting offset to resume the connector from
                             a previously seen position. Provided as a list
                             of "key=value" strings, where numeric values are
                             encoded as their decimal string representation.
                             Example for PostgreSQL::

                               start_offset=["lsn=28160840"]

                             Example for MySQL::

                               start_offset=["file=binlog.000001", "pos=156"]

                             Obtain the offset from the JSON output of a
                             previous pipeline run (the "metadata" field
                             contains connector-specific position info) or
                             via ``SourceRecord.sourceOffset()`` in a custom
                             Java SourceRecordMapper.
        :param offset_storage_path: path to a file where the connector offset
                                    is automatically saved after each checkpoint
                                    and loaded on pipeline startup, allowing the
                                    pipeline to resume from where it left off.
                                    Supports any filesystem available to the
                                    Beam runner (local, GCS, S3, etc.).
                                    Example::

                                      offset_storage_path=(
                                        "gs://my-bucket/debezium/offset.json"
                                      )

                                    When set, takes precedence over
                                    ``start_offset``.
        :param full_metadata: when True, adds ``op`` and all Debezium source
                              fields not already present (e.g. MySQL
                              ``file``, ``pos``, ``row``, ``ts_ms``;
                              PostgreSQL ``lsn``, ``txId``, ``ts_ms``) to
                              ``metadata``. Defaults to False.
        :param expansion_service: The address (host:port)
                                  of the ExpansionService.
    """

    self.params = ReadFromDebeziumSchema(
        connector_class=connector_class.value,
        username=username,
        password=password,
        host=host,
        port=str(port),
        max_number_of_records=max_number_of_records,
        connection_properties=connection_properties,
        start_offset=start_offset,
        offset_storage_path=offset_storage_path,
        full_metadata=full_metadata)
    self.expansion_service = expansion_service or default_io_expansion_service()

  def expand(self, pbegin):
    return (
        pbegin | ExternalTransform(
            self.URN,
            NamedTupleBasedPayloadBuilder(self.params),
            self.expansion_service,
        ).with_output_types(str)
        | 'JsonToDict' >> Map(json.loads).with_output_types(dict))
