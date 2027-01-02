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

"""Unit tests for the managed transforms module."""

import unittest

import yaml

import apache_beam as beam
from apache_beam.portability.common_urns import ManagedTransforms
from apache_beam.transforms.external import MANAGED_TRANSFORM_URN_TO_JAR_TARGET_MAPPING
from apache_beam.transforms.managed import DELTA
from apache_beam.transforms.managed import DELTA_CDC
from apache_beam.transforms.managed import ICEBERG
from apache_beam.transforms.managed import ICEBERG_ADD_FILES
from apache_beam.transforms.managed import ICEBERG_CDC
from apache_beam.transforms.managed import KAFKA
from apache_beam.transforms.managed import Read
from apache_beam.transforms.managed import Write
from apache_beam.utils.secret import GcpSecret
from apache_beam.utils.secret import RawSecret


class ManagedTest(unittest.TestCase):
  def test_delta_constants(self):
    self.assertEqual(DELTA, "delta")
    self.assertEqual(DELTA_CDC, "delta_cdc")
    self.assertIn("DELTA", beam.managed.__all__)
    self.assertIn("DELTA_CDC", beam.managed.__all__)

  def test_read_delta_transforms(self):
    read_delta = Read(DELTA, config={"table": "test_table"})
    self.assertEqual(read_delta._source, "delta")
    self.assertEqual(
        read_delta._underlying_identifier,
        ManagedTransforms.Urns.DELTA_LAKE_READ.urn)

    read_delta_cdc = Read(DELTA_CDC, config={"table": "test_table"})
    self.assertEqual(read_delta_cdc._source, "delta_cdc")
    self.assertEqual(
        read_delta_cdc._underlying_identifier,
        ManagedTransforms.Urns.DELTA_LAKE_CDC_READ.urn)

  def test_invalid_source_raises(self):
    with self.assertRaises(ValueError):
      Read("unsupported_source", config={})

  def test_expansion_service_resolution(self):
    self.assertIn(
        ManagedTransforms.Urns.DELTA_LAKE_READ.urn,
        MANAGED_TRANSFORM_URN_TO_JAR_TARGET_MAPPING)
    self.assertIn(
        ManagedTransforms.Urns.DELTA_LAKE_CDC_READ.urn,
        MANAGED_TRANSFORM_URN_TO_JAR_TARGET_MAPPING)


class ManagedIcebergSecretsTest(unittest.TestCase):
  TOKEN = GcpSecret('projects/p/secrets/token/versions/1')
  TOKEN_PLACEHOLDER = (
      '${type:GcpSecret;version_name:projects/p/secrets/token/versions/1}')
  KEY = GcpSecret('projects/p/secrets/key/versions/2')
  KEY_PLACEHOLDER = (
      '${type:GcpSecret;version_name:projects/p/secrets/key/versions/2}')

  def _config(self):
    return {
        'table': 'db.table1',
        'catalog_properties': {
            'uri': 'https://catalog.example.com',
            'token': self.TOKEN,
            'header.Authorization': f'Bearer {self.TOKEN.to_placeholder()}',
        },
        'config_properties': {
            'fs.s3a.secret.key': self.KEY
        },
    }

  def _assert_placeholders(self, yaml_config):
    config = yaml.safe_load(yaml_config)
    self.assertEqual({
        'uri': 'https://catalog.example.com',
        'token': self.TOKEN_PLACEHOLDER,
        'header.Authorization': f'Bearer {self.TOKEN_PLACEHOLDER}',
    },
                     config['catalog_properties'])
    self.assertEqual({'fs.s3a.secret.key': self.KEY_PLACEHOLDER},
                     config['config_properties'])
    self.assertEqual('db.table1', config['table'])

  def test_iceberg_transforms_replace_secrets_with_placeholders(self):
    for transform in [
        Read(ICEBERG, config=self._config()),
        Read(ICEBERG_CDC, config=self._config()),
        Write(ICEBERG, config=self._config()),
        Write(ICEBERG_ADD_FILES, config=self._config()),
    ]:
      self._assert_placeholders(transform._yaml_config)

  def test_config_is_not_modified(self):
    config = self._config()
    Read(ICEBERG, config=config)
    self.assertIs(self.TOKEN, config['catalog_properties']['token'])
    self.assertIs(self.KEY, config['config_properties']['fs.s3a.secret.key'])

  def test_other_transforms_and_fields_are_unchanged(self):
    config = {'topic': 'foo', 'catalog_properties': {'token': self.TOKEN}}
    self.assertEqual(yaml.dump(config), Read(KAFKA, config=config)._yaml_config)
    config = {'table': 'db.table1', 'other_properties': {'token': self.TOKEN}}
    self.assertEqual(
        yaml.dump(config), Read(ICEBERG, config=config)._yaml_config)

  def test_transform_name_is_case_insensitive(self):
    self._assert_placeholders(
        Read('ICEBERG', config=self._config())._yaml_config)

  def test_config_url_without_config(self):
    read = Read(ICEBERG, config_url='path/to/config.yaml')
    self.assertEqual(yaml.dump(None), read._yaml_config)

  def test_raw_secret_raises(self):
    config = {'catalog_properties': {'token': RawSecret('plain')}}
    with self.assertRaises(NotImplementedError):
      Read(ICEBERG, config=config)
    with self.assertRaises(NotImplementedError):
      Write(ICEBERG, config=config)


if __name__ == '__main__':
  unittest.main()
