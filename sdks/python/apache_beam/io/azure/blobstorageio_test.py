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

"""Tests for Azure Blob Storage client.
"""
# pytype: skip-file

import logging
import os
import unittest
from unittest import mock

from parameterized import parameterized

from apache_beam.options.pipeline_options import PipelineOptions

# Protect against environments where azure library is not available.
# pylint: disable=wrong-import-order, wrong-import-position
try:
  from apache_beam.io.azure import blobstorageio
except ImportError:
  blobstorageio = None  # type: ignore[assignment]
# pylint: enable=wrong-import-order, wrong-import-position


@unittest.skipIf(blobstorageio is None, 'Azure dependencies are not installed')
class TestAZFSPathParser(unittest.TestCase):

  BAD_AZFS_PATHS = [
      'azfs://'
      'azfs://storage-account/'
      'azfs://storage-account/**'
      'azfs://storage-account/**/*'
      'azfs://container'
      'azfs:///name'
      'azfs:///'
      'azfs:/blah/container/name'
      'azfs://ab/container/name'
      'azfs://accountwithmorethan24chars/container/name'
      'azfs://***/container/name'
      'azfs://storageaccount/my--container/name'
      'azfs://storageaccount/CONTAINER/name'
      'azfs://storageaccount/ct/name'
  ]

  def test_azfs_path(self):
    self.assertEqual(
        blobstorageio.parse_azfs_path(
            'azfs://storageaccount/container/name', get_account=True),
        ('storageaccount', 'container', 'name'))
    self.assertEqual(
        blobstorageio.parse_azfs_path(
            'azfs://storageaccount/container/name/sub', get_account=True),
        ('storageaccount', 'container', 'name/sub'))

  def test_bad_azfs_path(self):
    for path in self.BAD_AZFS_PATHS:
      self.assertRaises(ValueError, blobstorageio.parse_azfs_path, path)
    self.assertRaises(
        ValueError,
        blobstorageio.parse_azfs_path,
        'azfs://storageaccount/container/')

  def test_azfs_path_blob_optional(self):
    self.assertEqual(
        blobstorageio.parse_azfs_path(
            'azfs://storageaccount/container/name',
            blob_optional=True,
            get_account=True), ('storageaccount', 'container', 'name'))
    self.assertEqual(
        blobstorageio.parse_azfs_path(
            'azfs://storageaccount/container/',
            blob_optional=True,
            get_account=True), ('storageaccount', 'container', ''))

  def test_bad_azfs_path_blob_optional(self):
    for path in self.BAD_AZFS_PATHS:
      self.assertRaises(ValueError, blobstorageio.parse_azfs_path, path, True)


@unittest.skipIf(blobstorageio is None, 'Azure dependencies are not installed')
class TestBlobStorageIOConnectionString(unittest.TestCase):
  @parameterized.expand([
      (
          'default_protocol_http',
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'),
      (
          'blob_endpoint_http',
          'BlobEndpoint=http://acct.blob.core.windows.net;AccountName=acct;'),
      (
          'blob_secondary_endpoint_http',
          'BlobEndpoint=https://acct.blob.core.windows.net;'
          'BlobSecondaryEndpoint=http://acct-secondary.blob.core.windows.net;'),
      (
          'blob_endpoint_missing_scheme',
          'BlobEndpoint=acct.blob.core.windows.net;AccountName=acct;'),
      (
          'default_protocol_uppercase_http',
          'defaultendpointsprotocol=HTTP;AccountName=acct;AccountKey=key;'),
      (
          'dev_storage_with_remote_blob_endpoint',
          'UseDevelopmentStorage=true;BlobEndpoint=http://remote.example.com;'),
      (
          'dev_storage_with_remote_proxy_uri',
          'UseDevelopmentStorage=true;'
          'DevelopmentStorageProxyUri=http://remote.example.com;'),
      (
          'default_protocol_http_with_secondary_only',
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'
          'BlobSecondaryEndpoint=https://acct2.blob.core.windows.net;'),
      (
          'duplicate_blob_endpoint_http_first',
          'BlobEndpoint=http://remote.example.com;'
          'BlobEndpoint=https://acct.blob.core.windows.net;'),
      (
          'non_http_scheme_on_loopback',
          'BlobEndpoint=ftp://localhost:10000/devstoreaccount1;AccountName=a;'),
      (
          'dev_storage_reset_to_false',
          'UseDevelopmentStorage=true;UseDevelopmentStorage=false;'
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'),
      (
          'padded_blob_endpoint_key',
          ' BlobEndpoint=https://acct.blob.core.windows.net;'
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'),
      (
          'padded_dev_storage_key',
          ' UseDevelopmentStorage=true;'
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'),
      (
          'padded_dev_storage_value',
          'UseDevelopmentStorage= true;'
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'),
      (
          'uppercase_dev_storage_value',
          'UseDevelopmentStorage=TRUE;'
          'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'),
      ('malformed_ipv6_url', 'BlobEndpoint=http://[bad;AccountName=acct;'),
      ('hostless_https_uri', 'BlobEndpoint=https://;AccountName=acct;'),
      (
          'opaque_https_uri',
          'BlobEndpoint=https:acct.blob.core.windows.net;AccountName=acct;'),
      (
          'backslash_userinfo_blob_endpoint',
          'BlobEndpoint=http://example.com\\@127.0.0.1:10000/devstoreaccount1;'
          'AccountName=a;'),
      (
          'backslash_userinfo_dev_proxy',
          'UseDevelopmentStorage=true;'
          'DevelopmentStorageProxyUri=http://example.com\\@localhost;'),
  ])
  def test_rejects_non_https_remote_connection_string(self, _, conn_str):
    options = PipelineOptions(['--azure_connection_string=' + conn_str])
    with mock.patch.object(blobstorageio, 'AZURE_DEPS_INSTALLED', True), \
         mock.patch.object(
             blobstorageio, 'BlobServiceClient', create=True) as mock_client:
      with self.assertRaises(ValueError):
        blobstorageio.BlobStorageIO(pipeline_options=options)
      mock_client.from_connection_string.assert_not_called()

  def test_rejects_non_https_env_connection_string(self):
    conn_str = 'DefaultEndpointsProtocol=http;AccountName=acct;AccountKey=key;'
    with mock.patch.dict(
        os.environ, {'AZURE_STORAGE_CONNECTION_STRING': conn_str}), \
         mock.patch.object(blobstorageio, 'AZURE_DEPS_INSTALLED', True), \
         mock.patch.object(
             blobstorageio, 'BlobServiceClient', create=True) as mock_client:
      with self.assertRaises(ValueError):
        blobstorageio.BlobStorageIO(pipeline_options=PipelineOptions([]))
      mock_client.from_connection_string.assert_not_called()

  @parameterized.expand([
      ('omitted_protocol', 'AccountName=acct;AccountKey=key;'),
      (
          'https_protocol',
          'DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key;'),
      (
          'https_blob_endpoint',
          'DefaultEndpointsProtocol=http;AccountName=acct;'
          'BlobEndpoint=https://acct.blob.core.windows.net;'),
      ('development_storage', 'UseDevelopmentStorage=true'),
      (
          'loopback_ipv4',
          'BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;AccountName=a;'
      ),
      (
          'loopback_localhost',
          'BlobEndpoint=http://localhost:10000/devstoreaccount1;AccountName=a;'
      ),
      (
          'loopback_ipv6',
          'BlobEndpoint=http://[::1]:10000/devstoreaccount1;AccountName=a;'),
  ])
  def test_accepts_https_and_loopback_connection_string(self, _, conn_str):
    options = PipelineOptions(['--azure_connection_string=' + conn_str])
    with mock.patch.object(blobstorageio, 'AZURE_DEPS_INSTALLED', True), \
         mock.patch.object(
             blobstorageio, 'BlobServiceClient', create=True) as mock_client:
      blobstorageio.BlobStorageIO(pipeline_options=options)
      mock_client.from_connection_string.assert_called_once_with(
          conn_str=conn_str)

  @parameterized.expand([
      ('http_remote', 'http://acct.blob.core.windows.net'),
      ('backslash_userinfo', 'http://example.com\\@localhost'),
  ])
  def test_rejects_non_https_remote_blob_service_endpoint(self, _, endpoint):
    options = PipelineOptions(['--blob_service_endpoint=' + endpoint])
    with mock.patch.dict(
        os.environ, {'AZURE_STORAGE_CONNECTION_STRING': ''}), \
         mock.patch.object(blobstorageio, 'AZURE_DEPS_INSTALLED', True), \
         mock.patch.object(
             blobstorageio, 'BlobServiceClient', create=True) as mock_client:
      with self.assertRaises(ValueError):
        blobstorageio.BlobStorageIO(pipeline_options=options)
      mock_client.assert_not_called()

  @parameterized.expand([
      ('https', 'https://acct.blob.core.windows.net'),
      ('loopback_http', 'http://127.0.0.1:10000/devstoreaccount1'),
  ])
  def test_accepts_https_and_loopback_blob_service_endpoint(self, _, endpoint):
    options = PipelineOptions(['--blob_service_endpoint=' + endpoint])
    with mock.patch.dict(
        os.environ, {'AZURE_STORAGE_CONNECTION_STRING': ''}), \
         mock.patch.object(blobstorageio, 'AZURE_DEPS_INSTALLED', True), \
         mock.patch.object(blobstorageio.auth, 'get_service_credentials',
                           return_value=None), \
         mock.patch.object(
             blobstorageio, 'BlobServiceClient', create=True) as mock_client:
      blobstorageio.BlobStorageIO(pipeline_options=options)
      mock_client.assert_called_once_with(account_url=endpoint, credential=None)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
