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

"""Unit tests for the sdk container builder module."""

# pytype: skip-file

import datetime
import gc
import json
import logging
import ntpath
import os
import tarfile
import tempfile
import types
import unittest
import unittest.mock

from apache_beam.options import pipeline_options
from apache_beam.runners.portability import sdk_container_builder

try:
  from google.api_core import operation as api_operation
  from google.api_core import operations_v1
  from google.auth import credentials as google_auth_credentials
  from google.cloud import storage
  from google.cloud.devtools import cloudbuild_v1
  from google.cloud.devtools.cloudbuild_v1.services import cloud_build
  from google.cloud.exceptions import Forbidden
  from google.cloud.exceptions import NotFound
  from google.longrunning import operations_pb2
except ImportError:
  cloudbuild_v1 = None


class SdkContainerBuilderTest(unittest.TestCase):
  def tearDown(self):
    # Ensures SdkContainerImageBuilder subclasses are cleared
    gc.collect()

  def test_can_find_local_builder(self):
    local_builder = (
        sdk_container_builder.SdkContainerImageBuilder._get_subclass_by_key(
            'local_docker'))
    self.assertEqual(
        local_builder, sdk_container_builder._SdkContainerImageLocalBuilder)

  def test_can_find_cloud_builder(self):
    local_builder = (
        sdk_container_builder.SdkContainerImageBuilder._get_subclass_by_key(
            'cloud_build'))
    self.assertEqual(
        local_builder, sdk_container_builder._SdkContainerImageCloudBuilder)

  def test_missing_builder_key_throws_value_error(self):
    with self.assertRaises(ValueError):
      sdk_container_builder.SdkContainerImageBuilder._get_subclass_by_key(
          'missing-id')

  def test_multiple_matchings_keys_throws_value_error(self):
    # pylint: disable=unused-variable
    class _PluginSdkBuilder(sdk_container_builder.SdkContainerImageBuilder):
      @classmethod
      def _builder_key(cls):
        return 'test-id'

    class _PluginSdkBuilder2(sdk_container_builder.SdkContainerImageBuilder):
      @classmethod
      def _builder_key(cls):
        return 'test-id'

    # pylint: enable=unused-variable

    with self.assertRaises(ValueError):
      sdk_container_builder.SdkContainerImageBuilder._get_subclass_by_key(
          'test-id')

  def test_can_find_new_subclass(self):
    class _PluginSdkBuilder(sdk_container_builder.SdkContainerImageBuilder):
      pass

    expected_key = f'{_PluginSdkBuilder.__module__}._PluginSdkBuilder'
    local_builder = (
        sdk_container_builder.SdkContainerImageBuilder._get_subclass_by_key(
            expected_key))
    self.assertEqual(local_builder, _PluginSdkBuilder)

  @unittest.mock.patch(
      'apache_beam.runners.portability.sdk_container_builder._SdkContainerImageLocalBuilder'  # pylint: disable=line-too-long
  )
  @unittest.mock.patch.object(
      sdk_container_builder.SdkContainerImageBuilder, "_get_subclass_by_key")
  def test_build_container_image_locates_subclass_invokes_build(
      self, mock_get_subclass, mocked_local_builder):
    mock_get_subclass.return_value = mocked_local_builder
    options = pipeline_options.PipelineOptions()
    sdk_container_builder.SdkContainerImageBuilder.build_container_image(
        options)
    mocked_local_builder.assert_called_once_with(options)
    mocked_local_builder.return_value._build.assert_called_once_with()

  def test_container_image_name_uses_forward_slashes(self):
    """Verify container image names use forward slashes as URI separators."""
    options = pipeline_options.PipelineOptions([
        '--docker_registry_push_url=europe-west1-docker.pkg.dev/project-id'\
          '/repo-name',
    ])
    builder = sdk_container_builder._SdkContainerImageLocalBuilder(options)

    # Mock the file and docker operations
    with unittest.mock.patch(
        'apache_beam.runners.portability.sdk_container_builder.tempfile.' \
          'TemporaryDirectory'
    ):
      with unittest.mock.patch.object(builder, '_prepare_dependencies'):
        with unittest.mock.patch.object(builder,
                                        '_invoke_docker_build_and_push'):
          container_image_name = builder._build()

    expected_prefix = 'europe-west1-docker.pkg.dev/project-id/repo-name/' \
      'beam_python_prebuilt_sdk:'
    self.assertTrue(
        container_image_name.startswith(expected_prefix),
        f'Expected image name to start with {expected_prefix},'\
           f' got: {container_image_name}'
    )

  @staticmethod
  def _make_cloud_build_operation(build_id, log_url):
    from google.cloud.devtools.cloudbuild_v1 import types as cloud_build_types
    metadata = cloud_build_types.BuildOperationMetadata(
        build=cloud_build_types.Build(id=build_id, log_url=log_url))
    operation_pb = operations_pb2.Operation(
        name=f'operations/build/test-project/{build_id}')
    operation_pb.metadata.Pack(
        cloud_build_types.BuildOperationMetadata.pb(metadata))
    ops_client = unittest.mock.create_autospec(
        operations_v1.OperationsClient, instance=True)
    return api_operation.from_gapic(
        operation_pb,
        ops_client,
        cloud_build_types.Build,
        metadata_type=cloud_build_types.BuildOperationMetadata)

  @staticmethod
  def _make_cloud_builder(*extra_args):
    options = pipeline_options.PipelineOptions([
        '--project=test-project',
        '--temp_location=gs://test-bucket/temp',
        '--no_auth',
        *extra_args,
    ])
    mock_storage_client = unittest.mock.create_autospec(
        storage.Client, instance=True)
    mock_cloudbuild_client = unittest.mock.create_autospec(
        cloud_build.CloudBuildClient, instance=True)
    with unittest.mock.patch('apache_beam.io.gcp.gcsio.create_storage_client',
                             autospec=True,
                             return_value=mock_storage_client):
      with unittest.mock.patch(
          'google.cloud.devtools.cloudbuild_v1.services.cloud_build.'
          'CloudBuildClient',
          autospec=True,
          return_value=mock_cloudbuild_client):
        builder = sdk_container_builder._SdkContainerImageCloudBuilder(options)
    return builder, mock_cloudbuild_client, mock_storage_client

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_client_auth_wiring(self):
    mock_creds = unittest.mock.MagicMock()
    mock_storage_client = unittest.mock.create_autospec(
        storage.Client, instance=True)
    mock_cloudbuild_client = unittest.mock.create_autospec(
        cloud_build.CloudBuildClient, instance=True)

    auth_options = pipeline_options.PipelineOptions([
        '--project=test-project',
        '--temp_location=gs://test-bucket/temp',
    ])
    with unittest.mock.patch.object(sdk_container_builder,
                                    'get_service_credentials',
                                    autospec=True,
                                    return_value=mock_creds) as mock_get_creds:
      with unittest.mock.patch(
          'apache_beam.io.gcp.gcsio.create_storage_client',
          autospec=True,
          return_value=mock_storage_client) as mock_create_storage:
        with unittest.mock.patch(
            'google.cloud.devtools.cloudbuild_v1.services.cloud_build.'
            'CloudBuildClient',
            autospec=True,
            return_value=mock_cloudbuild_client) as mock_cb_cls:
          sdk_container_builder._SdkContainerImageCloudBuilder(auth_options)
    mock_get_creds.assert_called_once_with(auth_options)
    mock_create_storage.assert_called_once_with(auth_options, True)
    mock_cb_cls.assert_called_once_with(credentials=mock_creds)

    with unittest.mock.patch.object(sdk_container_builder,
                                    'get_service_credentials',
                                    autospec=True,
                                    return_value=None) as mock_get_creds:
      with unittest.mock.patch(
          'apache_beam.io.gcp.gcsio.create_storage_client',
          autospec=True,
          return_value=mock_storage_client) as mock_create_storage:
        with unittest.mock.patch(
            'google.cloud.devtools.cloudbuild_v1.services.cloud_build.'
            'CloudBuildClient',
            autospec=True,
            return_value=mock_cloudbuild_client) as mock_cb_cls:
          sdk_container_builder._SdkContainerImageCloudBuilder(auth_options)
    mock_get_creds.assert_called_once_with(auth_options)
    mock_create_storage.assert_called_once_with(auth_options, True)
    mock_cb_cls.assert_called_once()
    self.assertIsInstance(
        mock_cb_cls.call_args.kwargs['credentials'],
        google_auth_credentials.AnonymousCredentials)

    no_auth_options = pipeline_options.PipelineOptions([
        '--project=test-project',
        '--temp_location=gs://test-bucket/temp',
        '--no_auth',
    ])
    with unittest.mock.patch.object(sdk_container_builder,
                                    'get_service_credentials',
                                    autospec=True,
                                    return_value=mock_creds) as mock_get_creds:
      with unittest.mock.patch(
          'apache_beam.io.gcp.gcsio.create_storage_client',
          autospec=True,
          return_value=mock_storage_client) as mock_create_storage:
        with unittest.mock.patch(
            'google.cloud.devtools.cloudbuild_v1.services.cloud_build.'
            'CloudBuildClient',
            autospec=True,
            return_value=mock_cloudbuild_client) as mock_cb_cls:
          sdk_container_builder._SdkContainerImageCloudBuilder(no_auth_options)
    mock_get_creds.assert_not_called()
    mock_create_storage.assert_called_once_with(no_auth_options, False)
    mock_cb_cls.assert_called_once()
    self.assertIsInstance(
        mock_cb_cls.call_args.kwargs['credentials'],
        google_auth_credentials.AnonymousCredentials)

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_registry_push_url(self):
    default_builder, _, _ = self._make_cloud_builder()
    self.assertEqual(
        default_builder._docker_registry_push_url,
        'gcr.io/test-project/prebuilt_beam_sdk')

    custom_builder, _, _ = self._make_cloud_builder(
        '--docker_registry_push_url=us.gcr.io/test-project/custom')
    self.assertEqual(
        custom_builder._docker_registry_push_url,
        'us.gcr.io/test-project/custom')

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_assign_machine_type(self):
    """Verify Cloud Build machine_type is correctly set on BuildOptions."""
    from google.cloud.devtools.cloudbuild_v1 import types as cloud_build_types

    with tempfile.TemporaryDirectory() as temp_dir:
      builder, mock_cloudbuild_client, _ = self._make_cloud_builder(
          '--cloud_build_machine_type=n1-highcpu-8')
      builder._temp_src_dir = temp_dir
      mock_cloudbuild_client.create_build.return_value = (
          self._make_cloud_build_operation('dummy-id', 'http://dummy.url'))
      mock_cloudbuild_client.get_build.return_value = cloud_build_types.Build(
          status=cloud_build_types.Build.Status.SUCCESS)

      with unittest.mock.patch.object(builder, '_upload_to_gcs'):
        builder._invoke_docker_build_and_push(
            'gcr.io/test-project/prebuilt_beam_sdk:latest')

      mock_cloudbuild_client.create_build.assert_called_once()
      create_build_request = mock_cloudbuild_client.create_build.call_args[0][0]
      self.assertEqual(
          create_build_request.build.options.machine_type,
          cloud_build_types.BuildOptions.MachineType.N1_HIGHCPU_8)

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_invalid_machine_type_raises(self):
    with self.assertRaises(ValueError):
      self._make_cloud_builder('--cloud_build_machine_type=invalid-type')

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_creates_request_packages_tarball_and_polls(self):
    from google.cloud.devtools.cloudbuild_v1 import types as cloud_build_types

    image_name = 'us.gcr.io/test-project/prebuilt/beam_python_prebuilt_sdk:t123'
    uploaded = {}

    builder, mock_cloudbuild_client, mock_storage_client = (
        self._make_cloud_builder(
            '--docker_registry_push_url=us.gcr.io/test-project/prebuilt'))

    def populate_dependencies():
      with open(os.path.join(builder._temp_src_dir, 'Dockerfile'), 'w') as f:
        f.write('FROM apache/beam_python3.11_sdk:latest\n')
      with open(os.path.join(builder._temp_src_dir, 'artifact.whl'), 'wb') as f:
        f.write(b'wheel-bytes')

    def record_upload(local_file_path):
      with tarfile.open(local_file_path, 'r:gz') as tar:
        uploaded['names'] = set(tar.getnames())
        dockerfile = tar.extractfile('source/Dockerfile')
        self.assertIsNotNone(dockerfile)
        uploaded['dockerfile'] = dockerfile.read().decode('utf-8')

    mock_bucket = unittest.mock.create_autospec(storage.Bucket, instance=True)
    mock_blob = unittest.mock.create_autospec(storage.Blob, instance=True)
    mock_blob.upload_from_filename.side_effect = record_upload
    mock_bucket.get_blob.return_value = mock_blob
    mock_storage_client.get_bucket.return_value = mock_bucket

    mock_cloudbuild_client.create_build.return_value = (
        self._make_cloud_build_operation(
            'build-123',
            'https://console.cloud.google.com/cloud-build/builds/build-123'))
    mock_cloudbuild_client.get_build.side_effect = [
        cloud_build_types.Build(status=cloud_build_types.Build.Status.QUEUED),
        cloud_build_types.Build(status=cloud_build_types.Build.Status.PENDING),
        cloud_build_types.Build(status=cloud_build_types.Build.Status.WORKING),
        cloud_build_types.Build(status=cloud_build_types.Build.Status.SUCCESS),
    ]

    # On POSIX, os.path is posixpath, so wrap sdk_container_builder.os without
    # mutating posixpath.join; any regression back to os.path.join fails here.
    real_os = sdk_container_builder.os
    real_os_path = real_os.path
    real_os_path_join = real_os_path.join

    def windows_gcs_os_path_join(path, *paths):
      if isinstance(path, str) and path.startswith('gs://'):
        return ntpath.join(path, *paths)
      return real_os_path_join(path, *paths)

    fake_os_path = unittest.mock.MagicMock(wraps=real_os_path)
    fake_os_path.join.side_effect = windows_gcs_os_path_join
    fake_os = unittest.mock.MagicMock(wraps=real_os)
    fake_os.path = fake_os_path

    with unittest.mock.patch.object(sdk_container_builder, 'os', fake_os):
      with unittest.mock.patch.object(builder,
                                      '_prepare_dependencies',
                                      side_effect=populate_dependencies):
        with unittest.mock.patch.object(sdk_container_builder.uuid,
                                        'uuid4',
                                        return_value='t123'):
          with unittest.mock.patch.object(sdk_container_builder.time,
                                          'sleep') as mock_sleep:
            returned_image = builder._build()

    self.assertEqual(returned_image, image_name)
    mock_storage_client.get_bucket.assert_called_once_with('test-bucket')
    mock_bucket.get_blob.assert_called_once_with('temp/source-t123.tgz')
    mock_blob.upload_from_filename.assert_called_once()
    self.assertIn('source/Dockerfile', uploaded['names'])
    self.assertIn('source/artifact.whl', uploaded['names'])
    self.assertEqual(
        uploaded['dockerfile'], 'FROM apache/beam_python3.11_sdk:latest\n')

    mock_cloudbuild_client.create_build.assert_called_once()
    req = mock_cloudbuild_client.create_build.call_args[0][0]
    self.assertIsInstance(req, cloud_build_types.CreateBuildRequest)
    self.assertEqual(req.project_id, 'test-project')
    self.assertEqual(req.build.source.storage_source.bucket, 'test-bucket')
    self.assertEqual(
        req.build.source.storage_source.object_, 'temp/source-t123.tgz')
    self.assertEqual(req.build.timeout, datetime.timedelta(seconds=7200))
    self.assertEqual(len(req.build.steps), 1)
    step = req.build.steps[0]
    self.assertEqual(step.name, 'quay.io/buildah/stable:latest')
    self.assertEqual(step.entrypoint, 'sh')
    self.assertEqual(step.dir, 'source')
    self.assertEqual(
        list(step.args),
        [
            '-c',
            f'buildah bud --storage-driver=vfs -t {image_name} . && '
            f'buildah push --storage-driver=vfs {image_name} '
            f'docker://{image_name}',
        ])

    # Verify proto-plus serialization and JSON wire field names.
    self.assertTrue(cloud_build_types.CreateBuildRequest.serialize(req))
    wire = json.loads(cloud_build_types.CreateBuildRequest.to_json(req))
    self.assertEqual(wire['projectId'], 'test-project')
    self.assertEqual(wire['build']['timeout'], '7200s')
    self.assertEqual(
        wire['build']['source']['storageSource']['bucket'], 'test-bucket')
    self.assertEqual(
        wire['build']['source']['storageSource']['object'],
        'temp/source-t123.tgz')

    expected_get_req = cloud_build_types.GetBuildRequest(
        id='build-123', project_id='test-project')
    self.assertEqual(mock_cloudbuild_client.get_build.call_count, 4)
    for call in mock_cloudbuild_client.get_build.call_args_list:
      get_req = call.kwargs.get('request', call.args[0] if call.args else None)
      self.assertEqual(get_req, expected_get_req)
    self.assertEqual(
        mock_sleep.call_args_list, [
            unittest.mock.call(10),
            unittest.mock.call(10),
            unittest.mock.call(10)
        ])

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_raises_on_failed_build(self):
    from google.cloud.devtools.cloudbuild_v1 import types as cloud_build_types

    with tempfile.TemporaryDirectory() as temp_dir:
      builder, mock_cloudbuild_client, _ = self._make_cloud_builder()
      builder._temp_src_dir = temp_dir
      mock_cloudbuild_client.create_build.return_value = (
          self._make_cloud_build_operation('build-fail', 'http://dummy.url'))
      mock_cloudbuild_client.get_build.return_value = cloud_build_types.Build(
          status=cloud_build_types.Build.Status.FAILURE)

      with unittest.mock.patch.object(builder, '_upload_to_gcs'):
        with self.assertRaises(RuntimeError):
          builder._invoke_docker_build_and_push(
              'us.gcr.io/test-project/prebuilt/beam_python_prebuilt_sdk:fail')

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_metadata_extraction(self):
    builder, _, _ = self._make_cloud_builder()

    op = self._make_cloud_build_operation(
        'build-456', 'https://example.com/builds/456')
    self.assertEqual(
        builder._get_cloud_build_id_and_log_url(op.metadata),
        ('build-456', 'https://example.com/builds/456'))

    legacy_metadata = types.SimpleNamespace(
        additionalProperties=[
            types.SimpleNamespace(
                key='build',
                value=types.SimpleNamespace(
                    object_value=types.SimpleNamespace(
                        properties=[
                            types.SimpleNamespace(
                                key='id',
                                value=types.SimpleNamespace(
                                    string_value='legacy-id')),
                            types.SimpleNamespace(
                                key='logUrl',
                                value=types.SimpleNamespace(
                                    string_value='https://example.com/legacy')),
                        ]))),
        ])
    self.assertEqual(
        builder._get_cloud_build_id_and_log_url(legacy_metadata),
        ('legacy-id', 'https://example.com/legacy'))

  @unittest.skipIf(
      cloudbuild_v1 is None, 'GCP Cloud Build dependencies are not installed')
  def test_cloud_builder_upload_to_gcs(self):
    builder, _, mock_storage_client = self._make_cloud_builder()
    mock_bucket = unittest.mock.create_autospec(storage.Bucket, instance=True)
    mock_storage_client.get_bucket.return_value = mock_bucket

    self.assertEqual(
        builder._get_gcs_bucket_and_name('gs://my-bucket/a/b/source.tgz'),
        ['my-bucket', 'a/b/source.tgz'])

    existing_blob = unittest.mock.create_autospec(storage.Blob, instance=True)
    mock_bucket.get_blob.return_value = existing_blob
    builder._upload_to_gcs('/tmp/source.tgz', 'gs://my-bucket/temp/source.tgz')
    mock_storage_client.get_bucket.assert_called_with('my-bucket')
    mock_bucket.get_blob.assert_called_with('temp/source.tgz')
    existing_blob.upload_from_filename.assert_called_once_with(
        '/tmp/source.tgz')

    mock_bucket.get_blob.return_value = None
    created_blob = unittest.mock.create_autospec(storage.Blob, instance=True)
    with unittest.mock.patch('google.cloud.storage.Blob',
                             autospec=True,
                             return_value=created_blob) as mock_blob_cls:
      builder._upload_to_gcs('/tmp/new.tgz', 'gs://my-bucket/temp/new.tgz')
    mock_blob_cls.assert_called_once_with(
        name='temp/new.tgz', bucket=mock_bucket)
    created_blob.upload_from_filename.assert_called_once_with('/tmp/new.tgz')

    for exc in (Forbidden('denied'), NotFound('missing')):
      mock_storage_client.get_bucket.side_effect = exc
      with self.assertRaises(IOError):
        builder._upload_to_gcs('/tmp/source.tgz', 'gs://my-bucket/x.tgz')

    mock_storage_client.get_bucket.side_effect = RuntimeError('boom')
    with self.assertRaisesRegex(RuntimeError, 'boom'):
      builder._upload_to_gcs('/tmp/source.tgz', 'gs://my-bucket/x.tgz')


if __name__ == '__main__':
  # Run the tests.
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
