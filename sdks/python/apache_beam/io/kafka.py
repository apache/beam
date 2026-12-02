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

"""Unbounded source and sink transforms for
    `Kafka <https://kafka.apache.org/>`_.

    **Cross-language setup**

    The transforms in this module are cross-language transforms implemented in
    the Beam Java SDK. During pipeline construction, the Python SDK starts the
    module's default Java expansion service automatically. A Java runtime must
    be available on the machine that constructs the pipeline. The SDK downloads
    the published expansion-service JAR for a released Beam version or builds
    it from a Beam source checkout. To use a separately managed service, pass
    its address with the `expansion_service` parameter.

    The default expansion service for this module uses the
    `beam-sdks-java-io-expansion-service` JAR.

    If you use Flink's Job Server, its built-in expansion service is available
    on port 8097. Set `expansion_service` to a different address when needed.

    For more information, see the `Use cross-language transforms
    <https://beam.apache.org/documentation/programming-guide/#use-x-lang-transforms>`__
    and `Multi-language pipelines
    <https://beam.apache.org/documentation/programming-guide/#multi-language-pipelines>`__
    sections of the Beam Programming Guide.

    The KafkaIO read transform supports two modes:

    * `ReadFromKafkaViaUnbounded` (legacy)
    * `ReadFromKafkaViaSDF` (default)

    To use the legacy mode, set the `use_deprecated_read` flag in the IO
    expansion service. For example:

        kafka.default_io_expansion_service(
            append_args=["--experiments=use_deprecated_read"])

    To use the legacy mode with Dataflow, set the `use_unbounded_sdf_wrapper`
    flag in the IO expansion service. For example:

        kafka.default_io_expansion_service(
            append_args=["--experiments=use_unbounded_sdf_wrapper"])"""

# pytype: skip-file

import collections
import typing

import numpy as np

from apache_beam.transforms.external import BeamJarExpansionService
from apache_beam.transforms.external import ExternalTransform
from apache_beam.transforms.external import NamedTupleBasedPayloadBuilder

ReadFromKafkaSchema = typing.NamedTuple(
    'ReadFromKafkaSchema',
    [('consumer_config', typing.Mapping[str, str]), ('topics', list[str]),
     ('key_deserializer', str), ('value_deserializer', str),
     ('start_read_time', typing.Optional[int]),
     ('max_num_records', typing.Optional[int]),
     ('max_read_time', typing.Optional[int]),
     ('commit_offset_in_finalize', bool), ('timestamp_policy', str),
     ('consumer_polling_timeout', typing.Optional[int]),
     ('redistribute', typing.Optional[bool]),
     ('redistribute_num_keys', typing.Optional[np.int32]),
     ('allow_duplicates', typing.Optional[bool]),
     ('dynamic_read_poll_interval_seconds', typing.Optional[int]),
     ('consumer_factory_fn_class', typing.Optional[str]),
     (
         'consumer_factory_fn_params',
         typing.Optional[collections.abc.Mapping[str, str]])])


def default_io_expansion_service(append_args=None):
  return BeamJarExpansionService(
      'sdks:java:io:expansion-service:shadowJar', append_args=append_args)


class ReadFromKafka(ExternalTransform):
  """
    An external PTransform which reads from Kafka and returns a KV pair for
    each item in the specified Kafka topics. If no Kafka Deserializer for
    key/value is provided, then the data will be returned as a raw byte array.

    Experimental; no backwards compatibility guarantees.
  """

  # Returns the key/value data as raw byte arrays
  byte_array_deserializer = (
      'org.apache.kafka.common.serialization.ByteArrayDeserializer')

  processing_time_policy = 'ProcessingTime'
  create_time_policy = 'CreateTime'
  log_append_time = 'LogAppendTime'

  URN_WITH_METADATA = (
      'beam:transform:org.apache.beam:kafka_read_with_metadata:v1')
  URN_WITHOUT_METADATA = (
      'beam:transform:org.apache.beam:kafka_read_without_metadata:v1')

  def __init__(
      self,
      consumer_config,
      topics,
      key_deserializer=byte_array_deserializer,
      value_deserializer=byte_array_deserializer,
      start_read_time=None,
      max_num_records=None,
      max_read_time=None,
      commit_offset_in_finalize=False,
      timestamp_policy=processing_time_policy,
      consumer_polling_timeout=2,
      with_metadata=False,
      expansion_service=None,
      redistribute=False,
      redistribute_num_keys=np.int32(0),
      allow_duplicates=False,
      dynamic_read_poll_interval_seconds: typing.Optional[int] = None,
      consumer_factory_fn_class: typing.Optional[str] = None,
      consumer_factory_fn_params: typing.Optional[
          collections.abc.Mapping] = None):
    """
    Initializes a read operation from Kafka.

    :param consumer_config: A dictionary containing the consumer configuration.
    :param topics: A list of topic strings.
    :param key_deserializer: A fully-qualified Java class name of a Kafka
        Deserializer for the topic's key, e.g.
        'org.apache.kafka.common.serialization.LongDeserializer'.
        Default: 'org.apache.kafka.common.serialization.ByteArrayDeserializer'.
    :param value_deserializer: A fully-qualified Java class name of a Kafka
        Deserializer for the topic's value, e.g.
        'org.apache.kafka.common.serialization.LongDeserializer'.
        Default: 'org.apache.kafka.common.serialization.ByteArrayDeserializer'.
    :param start_read_time: Use timestamp to set up start offset in milliseconds
        epoch.
    :param max_num_records: Maximum amount of records to be read. Mainly used
        for tests and demo applications.
    :param max_read_time: Maximum amount of time in seconds the transform
        executes. Mainly used for tests and demo applications.
    :param commit_offset_in_finalize: Whether to commit offsets when finalizing.
    :param timestamp_policy: The built-in timestamp policy which is used for
        extracting timestamp from KafkaRecord.
    :param consumer_polling_timeout: Kafka client polling request
        timeout time in seconds. A lower timeout optimizes for latency. Increase
        the timeout if the consumer is not fetching any records. Default is 2
        seconds.
    :param with_metadata: whether the returned PCollection should contain
        Kafka related metadata or not. If False (default), elements of the
        returned PCollection will be of type 'bytes' if True, elements of the
        returned PCollection will be of the type 'Row'. Note that, currently
        this only works when using default key and value deserializers where
        Java Kafka Reader reads keys and values as 'byte[]'.
    :param expansion_service: The address (host:port) of the ExpansionService.
    :param redistribute: whether a Redistribute transform should be applied
        immediately after the read.
    :param redistribute_num_keys: Configures how many keys the Redistribute
        spreads the data across. If 0, the KafkaIO default of 32768 is used.
    :param allow_duplicates: whether the Redistribute transform allows for
        duplicates (this serves solely as a hint to the underlying runner).
    :param dynamic_read_poll_interval_seconds: The interval in seconds at which
        to check for new partitions. If not None, dynamic partition discovery
        is enabled.
    :param consumer_factory_fn_class: A fully qualified classpath to an
        existing provided consumerFactoryFn. If not None, this will construct
        Kafka consumers with a custom configuration.
    :param consumer_factory_fn_params: A map which specifies the parameters for
        the provided consumer_factory_fn_class. If not None, the values in this
        map will be used when constructing the consumer_factory_fn_class object.
        This cannot be null if the consumer_factory_fn_class is not null.
    """
    if timestamp_policy not in [ReadFromKafka.processing_time_policy,
                                ReadFromKafka.create_time_policy,
                                ReadFromKafka.log_append_time]:
      raise ValueError(
          'timestamp_policy should be one of '
          '[ProcessingTime, CreateTime, LogAppendTime]')

    super().__init__(
        self.URN_WITH_METADATA if with_metadata else self.URN_WITHOUT_METADATA,
        NamedTupleBasedPayloadBuilder(
            ReadFromKafkaSchema(
                consumer_config=consumer_config,
                topics=topics,
                key_deserializer=key_deserializer,
                value_deserializer=value_deserializer,
                max_num_records=max_num_records,
                max_read_time=max_read_time,
                start_read_time=start_read_time,
                commit_offset_in_finalize=commit_offset_in_finalize,
                timestamp_policy=timestamp_policy,
                consumer_polling_timeout=consumer_polling_timeout,
                redistribute=redistribute,
                redistribute_num_keys=redistribute_num_keys,
                allow_duplicates=allow_duplicates,
                dynamic_read_poll_interval_seconds=
                dynamic_read_poll_interval_seconds,
                consumer_factory_fn_class=consumer_factory_fn_class,
                consumer_factory_fn_params=consumer_factory_fn_params)),
        expansion_service or default_io_expansion_service())


WriteToKafkaSchema = typing.NamedTuple(
    'WriteToKafkaSchema',
    [
        ('producer_config', typing.Mapping[str, str]),
        ('topic', str),
        ('key_serializer', str),
        ('value_serializer', str),
    ])


class WriteToKafka(ExternalTransform):
  """
    An external PTransform which writes KV data to a specified Kafka topic.
    If no Kafka Serializer for key/value is provided, then key/value are
    assumed to be byte arrays.

    Experimental; no backwards compatibility guarantees.

    When with_headers=True, the input PCollection elements must be beam.Row
    objects with the following schema:

      - key: bytes (required) - The key of the record.
      - value: bytes (required) - The value of the record.
      - headers: List[Row(key=str, value=bytes)] (optional) - Record headers.
      - topic: str (optional) - Per-record topic override.
      - partition: int (optional) - Per-record partition.
      - timestamp: int (optional) - Per-record timestamp in milliseconds.
  """

  # Default serializer which passes raw bytes to Kafka
  byte_array_serializer = (
      'org.apache.kafka.common.serialization.ByteArraySerializer')

  URN = 'beam:transform:org.apache.beam:kafka_write:v1'
  URN_WITH_HEADERS = (
      'beam:transform:org.apache.beam:kafka_write_with_headers:v1')

  def __init__(
      self,
      producer_config,
      topic,
      key_serializer=byte_array_serializer,
      value_serializer=byte_array_serializer,
      with_headers=False,
      expansion_service=None):
    """
    Initializes a write operation to Kafka.

    :param producer_config: A dictionary containing the producer configuration.
    :param topic: A Kafka topic name.
    :param key_serializer: A fully-qualified Java class name of a Kafka
        Serializer for the topic's key, e.g.
        'org.apache.kafka.common.serialization.LongSerializer'.
        Default: 'org.apache.kafka.common.serialization.ByteArraySerializer'.
    :param value_serializer: A fully-qualified Java class name of a Kafka
        Serializer for the topic's value, e.g.
        'org.apache.kafka.common.serialization.LongSerializer'.
        Default: 'org.apache.kafka.common.serialization.ByteArraySerializer'.
    :param with_headers: If True, input elements must be beam.Row objects
        containing 'key', 'value', and optional 'headers' fields.
        Only ByteArraySerializer is supported when with_headers=True.
    :param expansion_service: The address (host:port) of the ExpansionService.
    """
    if with_headers and (key_serializer != self.byte_array_serializer or
                         value_serializer != self.byte_array_serializer):
      raise ValueError(
          'WriteToKafka(with_headers=True) only supports '
          'ByteArraySerializer for key and value.')

    urn = self.URN_WITH_HEADERS if with_headers else self.URN
    super().__init__(
        urn,
        NamedTupleBasedPayloadBuilder(
            WriteToKafkaSchema(
                producer_config=producer_config,
                topic=topic,
                key_serializer=key_serializer,
                value_serializer=value_serializer,
            )),
        expansion_service or default_io_expansion_service())
