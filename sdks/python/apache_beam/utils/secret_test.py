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

import base64
import json
import pickle
import unittest
from unittest import mock

from parameterized import param
from parameterized import parameterized

from apache_beam.utils.annotations import BeamDeprecationWarning
from apache_beam.utils.secret import AwsSecret
from apache_beam.utils.secret import GcpHsmGeneratedSecret
from apache_beam.utils.secret import GcpSecret
from apache_beam.utils.secret import RawSecret
from apache_beam.utils.secret import Secret

try:
  from google.cloud import secretmanager
except ImportError:
  secretmanager = None  # type: ignore[assignment]

try:
  import boto3
except ImportError:
  boto3 = None  # type: ignore[assignment]


class SecretTest(unittest.TestCase):
  @parameterized.expand([
      param(
          secret_string='type:GcpSecret;version_name:my_secret/versions/latest',
          secret=GcpSecret('my_secret/versions/latest')),
      param(
          secret_string='type:GcpSecret;version_name:foo',
          secret=GcpSecret('foo')),
      param(
          secret_string='type:gcpsecreT;version_name:my_secret/versions/latest',
          secret=GcpSecret('my_secret/versions/latest')),
      param(
          secret_string='type:AwsSecret;secret_id:my_aws_secret',
          secret=AwsSecret('my_aws_secret')),
      param(
          secret_string='type:awssecreT;name:my_aws_secret;version:v1',
          secret=AwsSecret('my_aws_secret', version_id='v1')),
      param(
          secret_string=(
              'type:AwsSecret;'
              'name:arn:aws:secretsmanager:us-east-1:123:secret:my-secret'),
          secret=AwsSecret(
              'arn:aws:secretsmanager:us-east-1:123:secret:my-secret')),
      param(
          secret_string=(
              'type:AwsSecret;name:my_aws_secret;'
              'endpoint_url:http://localhost:4566;'),
          secret=AwsSecret(
              'my_aws_secret', endpoint_url='http://localhost:4566')),
  ])
  def test_secret_manager_parses_correctly(self, secret_string, secret):
    self.assertEqual(secret, Secret.parse_secret_option(secret_string))

  @parameterized.expand([
      param(
          secret_string='version_name:foo',
          exception_str='must contain a valid type parameter'),
      param(
          secret_string='type:gcpsecreT',
          exception_str='Secret name must be specified in secret spec'),
      param(
          secret_string='type:gcpsecreT;version_name:foo;extra:val',
          exception_str='Invalid secret parameter extra'),
      param(
          secret_string='type:gcpsecreT;version_name:foo;extra',
          exception_str="Invalid secret parameter 'extra'"),
      param(
          secret_string='type:awssecreT',
          exception_str='Secret ID or name must be specified in secret spec'),
      param(
          secret_string='type:awssecreT;name:foo;invalid_key:bar',
          exception_str='Invalid secret parameter invalid_key'),
      param(
          secret_string='type:awssecreT;name:foo;access_key_id:bar',
          exception_str='Use the --aws_access_key_id pipeline option'),
  ])
  def test_secret_manager_throws_on_invalid(self, secret_string, exception_str):
    with self.assertRaisesRegex(Exception, exception_str):
      Secret.parse_secret_option(secret_string)


@unittest.skipIf(secretmanager is None, 'GCP dependencies are not installed')
class GcpSecretTest(unittest.TestCase):
  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_gcp_secret_success(self, mock_client_cls):
    mock_client = mock.MagicMock()
    mock_client_cls.return_value = mock_client
    mock_response = mock.MagicMock()
    mock_response.payload.data = b"secret-payload-value"
    mock_client.access_secret_version.return_value = mock_response

    spec_dict = {"name": "my-secret", "version": "1", "project": "my-project"}
    secret = GcpSecret.from_dict(spec_dict)

    secret_val = secret.get_str(cacheSecret=True)
    self.assertEqual(secret_val, "secret-payload-value")
    secret_bytes = secret.get_bytes(cacheSecret=True)
    self.assertEqual(secret_bytes, b"secret-payload-value")
    mock_client.access_secret_version.assert_called_once_with(
        request={"name": "projects/my-project/secrets/my-secret/versions/1"})

    # Second call with cacheSecret=True should return cached value without calling client again
    mock_client.reset_mock()
    secret_val_cached = secret.get_str(cacheSecret=True)
    self.assertEqual(secret_val_cached, "secret-payload-value")
    mock_client.access_secret_version.assert_not_called()

  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_gcp_secret_get_bytes_uncached(self, mock_client_cls):
    mock_client = mock.MagicMock()
    mock_client_cls.return_value = mock_client
    mock_response = mock.MagicMock()
    mock_response.payload.data = b"secret-payload-value"
    mock_client.access_secret_version.return_value = mock_response

    spec_dict = {"name": "my-secret", "project": "my-project"}
    secret = GcpSecret.from_dict(spec_dict)

    secret_bytes = secret.get_bytes()
    self.assertEqual(secret_bytes, b"secret-payload-value")
    self.assertIsNone(secret._cached_secret_bytes)

  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_gcp_secret_getstate_clears_cached_secret(self, mock_client_cls):
    mock_client = mock.MagicMock()
    mock_client_cls.return_value = mock_client
    mock_response = mock.MagicMock()
    mock_response.payload.data = b"secret-payload-value"
    mock_client.access_secret_version.return_value = mock_response

    spec_dict = {"name": "my-secret", "project": "my-project"}
    secret = GcpSecret.from_dict(spec_dict)

    # Cache the secret in memory
    secret.get_str(cacheSecret=True)
    self.assertEqual(secret._cached_secret_bytes, b"secret-payload-value")

    # When pickled / getstate is called during pipeline submission
    state = secret.__getstate__()
    self.assertIsNone(state["_cached_secret_bytes"])

  @mock.patch.dict("os.environ", {"GOOGLE_CLOUD_PROJECT": "env-project-123"})
  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_gcp_secret_env_project_fallback(self, mock_client_cls):
    mock_client = mock.MagicMock()
    mock_client_cls.return_value = mock_client
    mock_response = mock.MagicMock()
    mock_response.payload.data = b"env-secret-val"
    mock_client.access_secret_version.return_value = mock_response

    # Project omitted from spec
    spec_dict = {"name": "env-secret", "version": "latest"}
    secret = GcpSecret.from_dict(spec_dict)

    secret_val = secret.get_str(cacheSecret=False)
    self.assertEqual(secret_val, "env-secret-val")
    self.assertEqual(secret.get_bytes(cacheSecret=False), b"env-secret-val")
    mock_client.access_secret_version.assert_called_with(
        request={
            "name": "projects/env-project-123/secrets/env-secret/versions/latest"
        })

  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_gcp_secret_failure_raises_exception(self, mock_client_cls):
    mock_client = mock.MagicMock()
    mock_client_cls.return_value = mock_client
    mock_client.access_secret_version.side_effect = RuntimeError(
        "Permission denied or secret not found")

    spec_dict = {"name": "non-existent-secret", "project": "my-project"}
    secret = GcpSecret.from_dict(spec_dict)

    with self.assertRaises(RuntimeError) as ctx:
      secret.get_str(cacheSecret=False)
    self.assertIn("Permission denied or secret not found", str(ctx.exception))

  @mock.patch.dict("os.environ", {}, clear=True)
  @mock.patch("google.auth.default", side_effect=Exception("No ADC"))
  def test_ill_formed_missing_project_raises_value_error(
      self, mock_auth_default):
    spec_dict = {"name": "my-secret"}
    with self.assertRaises(ValueError) as ctx:
      GcpSecret.from_dict(spec_dict)
    self.assertIn("Could not resolve GCP project ID", str(ctx.exception))

  def test_ill_formed_missing_secret_name_raises_value_error(self):
    spec_dict = {"project": "my-project"}
    with self.assertRaises(ValueError) as ctx:
      GcpSecret.from_dict(spec_dict)
    self.assertIn("Secret name must be specified", str(ctx.exception))


@unittest.skipIf(secretmanager is None, 'GCP dependencies are not installed')
class GcpHsmGeneratedSecretTest(unittest.TestCase):
  def setUp(self):
    self.mock_secret_manager_client = mock.MagicMock()
    self.mock_kms_client = mock.MagicMock()

    # Patch the clients
    self.secretmanager_patcher = mock.patch(
        'google.cloud.secretmanager.SecretManagerServiceClient',
        return_value=self.mock_secret_manager_client)
    self.kms_patcher = mock.patch(
        'google.cloud.kms.KeyManagementServiceClient',
        return_value=self.mock_kms_client)
    self.os_urandom_patcher = mock.patch('os.urandom', return_value=b'0' * 32)
    self.hkdf_patcher = mock.patch(
        'cryptography.hazmat.primitives.kdf.hkdf.HKDF.derive',
        return_value=b'derived_key')

    self.secretmanager_patcher.start()
    self.kms_patcher.start()
    self.os_urandom_patcher.start()
    self.hkdf_patcher.start()

  def tearDown(self):
    self.secretmanager_patcher.stop()
    self.kms_patcher.stop()
    self.os_urandom_patcher.stop()
    self.hkdf_patcher.stop()

  def test_happy_path_secret_creation(self):
    from google.api_core import exceptions as api_exceptions

    project_id = 'test-project'
    location_id = 'global'
    key_ring_id = 'test-key-ring'
    key_id = 'test-key'
    job_name = 'test-job'

    secret = GcpHsmGeneratedSecret(
        project_id, location_id, key_ring_id, key_id, job_name)

    # Mock responses for secret creation path
    self.mock_secret_manager_client.access_secret_version.side_effect = [
        api_exceptions.NotFound('not found'),  # first check
        api_exceptions.NotFound('not found'),  # second check
        mock.MagicMock(payload=mock.MagicMock(data=b'derived_key'))
    ]
    self.mock_kms_client.encrypt.return_value = mock.MagicMock(
        ciphertext=b'encrypted_nonce')

    secret_bytes = secret.get_secret_bytes()
    self.assertEqual(secret_bytes, b'derived_key')

    # Assertions on mocks
    secret_version_path = (
        f'projects/{project_id}/secrets/{secret._secret_version_name}'
        '/versions/1')
    self.mock_secret_manager_client.access_secret_version.assert_any_call(
        request={'name': secret_version_path})
    self.assertEqual(
        self.mock_secret_manager_client.access_secret_version.call_count, 3)
    self.mock_secret_manager_client.create_secret.assert_called_once()
    self.mock_kms_client.encrypt.assert_called_once()
    self.mock_secret_manager_client.add_secret_version.assert_called_once()

  def test_secret_already_exists(self):
    from google.api_core import exceptions as api_exceptions

    project_id = 'test-project'
    location_id = 'global'
    key_ring_id = 'test-key-ring'
    key_id = 'test-key'
    job_name = 'test-job'

    secret = GcpHsmGeneratedSecret(
        project_id, location_id, key_ring_id, key_id, job_name)

    # Mock responses for secret creation path
    self.mock_secret_manager_client.access_secret_version.side_effect = [
        api_exceptions.NotFound('not found'),
        api_exceptions.NotFound('not found'),
        mock.MagicMock(payload=mock.MagicMock(data=b'derived_key'))
    ]
    self.mock_secret_manager_client.create_secret.side_effect = (
        api_exceptions.AlreadyExists('exists'))
    self.mock_kms_client.encrypt.return_value = mock.MagicMock(
        ciphertext=b'encrypted_nonce')

    secret_bytes = secret.get_secret_bytes()
    self.assertEqual(secret_bytes, b'derived_key')

    # Assertions on mocks
    self.mock_secret_manager_client.create_secret.assert_called_once()
    self.mock_secret_manager_client.add_secret_version.assert_called_once()

  def test_secret_version_already_exists(self):
    project_id = 'test-project'
    location_id = 'global'
    key_ring_id = 'test-key-ring'
    key_id = 'test-key'
    job_name = 'test-job'

    secret = GcpHsmGeneratedSecret(
        project_id, location_id, key_ring_id, key_id, job_name)

    self.mock_secret_manager_client.access_secret_version.return_value = (
        mock.MagicMock(payload=mock.MagicMock(data=b'existing_dek')))

    secret_bytes = secret.get_secret_bytes()
    self.assertEqual(secret_bytes, b'existing_dek')

    # Assertions
    self.mock_secret_manager_client.access_secret_version.assert_called_once()
    self.mock_secret_manager_client.create_secret.assert_not_called()
    self.mock_secret_manager_client.add_secret_version.assert_not_called()
    self.mock_kms_client.encrypt.assert_not_called()

  def test_from_dict_success(self):
    spec_dict = {
        "project_id": "test-proj",
        "location_id": "global",
        "key_ring_id": "ring",
        "key_id": "key",
        "job_name": "my-job"
    }
    secret = GcpHsmGeneratedSecret.from_dict(spec_dict)
    self.assertEqual(secret._project_id, "test-proj")
    self.assertEqual(secret._location_id, "global")
    self.assertEqual(secret._key_ring_id, "ring")
    self.assertEqual(secret._key_id, "key")
    self.assertEqual(secret._job_name, "my-job")
    self.assertEqual(secret._secret_version_name, "HsmGeneratedSecret_my-job")

  def test_from_dict_missing_params_raises_value_error(self):
    spec_dict = {"project_id": "test-proj", "location_id": "global"}
    with self.assertRaises(ValueError) as ctx:
      GcpHsmGeneratedSecret.from_dict(spec_dict)
    self.assertIn("Missing required parameter(s)", str(ctx.exception))

  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_get_bytes_cached(self, mock_sm_client_cls):
    mock_client = mock.MagicMock()
    mock_sm_client_cls.return_value = mock_client
    mock_response = mock.MagicMock()
    mock_response.payload.data = b"hsm-derived-key"
    mock_client.access_secret_version.return_value = mock_response

    secret = GcpHsmGeneratedSecret("p", "l", "r", "k", "j")
    secret_bytes = secret.get_bytes(cacheSecret=True)
    self.assertEqual(secret_bytes, b"hsm-derived-key")

    # Second call uses cache
    mock_client.reset_mock()
    self.assertEqual(secret.get_bytes(cacheSecret=True), b"hsm-derived-key")
    mock_client.access_secret_version.assert_not_called()

  @mock.patch("google.cloud.secretmanager.SecretManagerServiceClient")
  def test_getstate_clears_cached_secret(self, mock_sm_client_cls):
    mock_client = mock.MagicMock()
    mock_sm_client_cls.return_value = mock_client
    mock_response = mock.MagicMock()
    mock_response.payload.data = b"hsm-derived-key"
    mock_client.access_secret_version.return_value = mock_response

    secret = GcpHsmGeneratedSecret("p", "l", "r", "k", "j")
    secret.get_bytes(cacheSecret=True)
    self.assertEqual(secret._cached_secret_bytes, b"hsm-derived-key")

    state = secret.__getstate__()
    self.assertIsNone(state["_cached_secret_bytes"])


@unittest.skipIf(boto3 is None, 'AWS dependencies are not installed')
class AwsSecretTest(unittest.TestCase):
  def setUp(self):
    from apache_beam.io.aws.clients import client_options
    client_options._fetch_secret.cache_clear()
    patcher = mock.patch('boto3.client')
    self.mock_boto3_client = patcher.start()
    self.addCleanup(patcher.stop)
    self.mock_sm = self.mock_boto3_client.return_value
    self.mock_sm.get_secret_value.return_value = {'SecretString': 'aws-value'}

  def _options(self, *flags):
    from apache_beam.options.pipeline_options import PipelineOptions
    return PipelineOptions(list(flags))

  def _client_kwargs(self):
    args, kwargs = self.mock_boto3_client.call_args
    self.assertEqual(args, ('secretsmanager', ))
    return kwargs

  def test_get_secret_string_cached(self):
    secret = AwsSecret('my-secret')
    self.assertEqual(secret.get_str(cacheSecret=True), 'aws-value')
    self.assertEqual(secret.get_bytes(cacheSecret=True), b'aws-value')
    self.mock_boto3_client.assert_called_once_with('secretsmanager')
    self.mock_sm.get_secret_value.assert_called_once_with(SecretId='my-secret')
    self.assertIsNone(secret.__getstate__()['_cached_secret_bytes'])

    # Keyword settings apply without pipeline options.
    AwsSecret('my-secret', region_name='eu-west-1').get_str()
    self.assertEqual(
        self._client_kwargs(), {
            'region_name': 'eu-west-1', 'use_ssl': True
        })

    AwsSecret.from_dict({
        'name': 'my-secret', 'version_id': 'v-12345', 'stage': 'AWSCURRENT'
    }).get_str()
    self.mock_sm.get_secret_value.assert_called_with(
        SecretId='my-secret', VersionId='v-12345', VersionStage='AWSCURRENT')

  def test_get_secret_binary(self):
    self.mock_sm.get_secret_value.return_value = {'SecretBinary': b'binary'}
    self.assertEqual(AwsSecret('my-secret').get_bytes(), b'binary')

    # A base64-encoded string payload is decoded.
    self.mock_sm.get_secret_value.return_value = {
        'SecretBinary': base64.b64encode(b'binary').decode('utf-8')
    }
    self.assertEqual(AwsSecret('my-secret').get_bytes(), b'binary')

  def test_fetch_failure_raises_runtime_error(self):
    self.mock_sm.get_secret_value.side_effect = Exception('Secret not found')
    with self.assertRaisesRegex(RuntimeError, 'Secret not found'):
      AwsSecret('my-secret').get_str()

    self.mock_sm.get_secret_value.side_effect = None
    self.mock_sm.get_secret_value.return_value = {}
    with self.assertRaisesRegex(
        RuntimeError, 'contains neither SecretString nor SecretBinary'):
      AwsSecret('my-secret').get_str()

  def test_aws_options_and_spec_overrides(self):
    secret = Secret.parse_secret_option(
        'type:awssecret;name:my-secret;region_name:us-west-2;disable_ssl:true',
        self._options(
            '--aws_access_key_id=AKIDEXAMPLE',
            '--aws_secret_access_key=SECRETEXAMPLE',
            '--aws_region_name=us-east-2',
            '--aws_endpoint_url=http://localhost:4566',
            '--s3_region_name=eu-west-1'))
    restored = pickle.loads(pickle.dumps(secret))
    self.assertEqual(restored, secret)
    self.assertNotEqual(secret, AwsSecret('my-secret', region_name='us-west-2'))
    self.assertEqual(restored.get_str(), 'aws-value')
    self.assertEqual(
        self._client_kwargs(),
        {
            'aws_access_key_id': 'AKIDEXAMPLE',
            'aws_secret_access_key': 'SECRETEXAMPLE',
            'region_name': 'us-west-2',
            'endpoint_url': 'http://localhost:4566',
            'use_ssl': False,
        })

  def test_credentials_in_aws_secrets_manager_rejected(self):
    # Credential specs are resolved lazily, so construction succeeds and the
    # error is only raised on fetch.
    secret = Secret.from_json(
        '{"name": "my-secret"}',
        'AwsSecretsManager',
        self._options(
            '--aws_credentials_secret_manager=AwsSecretsManager',
            '--aws_access_key_id={"name": "key-id"}'))
    with self.assertRaisesRegex(RuntimeError, 'cannot be AWS Secrets Manager'):
      secret.get_str()
    self.mock_boto3_client.assert_not_called()


class RawSecretTest(unittest.TestCase):
  def test_raw_secret_str(self):
    secret = RawSecret("STATIC_SECRET_")
    self.assertEqual(secret.get_str(cacheSecret=True), "STATIC_SECRET_")
    self.assertEqual(secret.get_bytes(cacheSecret=True), b"STATIC_SECRET_")

  def test_raw_secret_bytes(self):
    secret = RawSecret(b"STATIC_BYTES_")
    self.assertEqual(secret.get_str(cacheSecret=True), "STATIC_BYTES_")
    self.assertEqual(secret.get_bytes(cacheSecret=True), b"STATIC_BYTES_")


class SecretFactoryTest(unittest.TestCase):
  def test_secret_factory(self):
    spec = json.dumps({"name": "test-secret", "project": "proj"})

    # When provider is set to 'GoogleCloudSecretManager'
    secret_gcp = Secret.from_json(
        spec=spec, secret_manager="GoogleCloudSecretManager")
    self.assertIsInstance(secret_gcp, GcpSecret)

    # When spec is a valid JSON string
    single_quoted_spec = "{\"name\": \"test-secret\", \"project\": \"proj\"}"
    secret_single_quoted = Secret.from_json(
        spec=single_quoted_spec, secret_manager="GoogleCloudSecretManager")
    self.assertIsInstance(secret_single_quoted, GcpSecret)
    self.assertEqual(
        secret_single_quoted._version_name,
        "projects/proj/secrets/test-secret/versions/latest")

    # When spec is a single-quoted JSON string, we still allow it for convienence
    # though it is not a valid JSON string.
    single_quoted_spec = "{'name': 'test-secret', 'project': 'proj'}"
    secret_single_quoted = Secret.from_json(
        spec=single_quoted_spec, secret_manager="GoogleCloudSecretManager")
    self.assertIsInstance(secret_single_quoted, GcpSecret)
    self.assertEqual(
        secret_single_quoted._version_name,
        "projects/proj/secrets/test-secret/versions/latest")

    # When provider is None or empty with plain string
    secret_raw = Secret.from_json(spec="STATIC_SECRET_", secret_manager=None)
    self.assertIsInstance(secret_raw, RawSecret)

    # Unsupported provider raises ValueError
    with self.assertRaises(ValueError):
      Secret.from_json(spec="spec", secret_manager="unsupported_provider")

    # Non-string spec raises TypeError
    spec_dict = {"name": "test-secret"}
    with self.assertRaises(TypeError):
      Secret.from_json(
          spec=spec_dict,  # type: ignore[arg-type]
          secret_manager="GoogleCloudSecretManager")

  def test_secret_factory_aws(self):
    spec = json.dumps({"name": "test-aws-secret", "version": "v1"})

    secret_aws = Secret.from_json(spec=spec, secret_manager="AwsSecretsManager")
    self.assertIsInstance(secret_aws, AwsSecret)
    self.assertEqual(secret_aws._secret_id, "test-aws-secret")
    self.assertEqual(secret_aws._version_id, "v1")

    # When spec is a plain string
    secret_plain = Secret.from_json(
        spec="my-secret-arn", secret_manager="AwsSecretsManager")
    self.assertIsInstance(secret_plain, AwsSecret)
    self.assertEqual(secret_plain._secret_id, "my-secret-arn")

    # When pipeline options are provided
    secret_with_options = Secret.from_json(
        spec=json.dumps({
            "name": "test-aws-secret", "region_name": "us-west-2"
        }),
        secret_manager="AwsSecretsManager",
        options={"aws_region_name": "us-east-2"})
    self.assertIsInstance(secret_with_options, AwsSecret)
    self.assertEqual(
        secret_with_options._aws_options, {"aws_region_name": "us-east-2"})
    self.assertEqual(
        secret_with_options._client_settings, {"region_name": "us-west-2"})

  def test_secret_factory_hsm(self):
    hsm_spec = json.dumps({
        "project_id": "p",
        "location_id": "l",
        "key_ring_id": "r",
        "key_id": "k",
        "job_name": "j"
    })
    secret_hsm = Secret.from_json(
        spec=hsm_spec, secret_manager="GoogleCloudHsmGeneratedSecretManager")
    self.assertIsInstance(secret_hsm, GcpHsmGeneratedSecret)
    self.assertEqual(secret_hsm._project_id, "p")

  def test_json_secret_without_secret_manager_warning(self):
    json_spec = json.dumps({"name": "my-secret", "project": "my-proj"})
    with self.assertWarns(UserWarning):
      secret = Secret.from_json(spec=json_spec, secret_manager=None)
    self.assertIsInstance(secret, RawSecret)

  def test_generate_secret_bytes(self):
    key = Secret.generate_secret_bytes()
    self.assertIsInstance(key, bytes)
    self.assertTrue(len(key) > 0)

  def test_equality(self):
    raw1 = RawSecret("secret_value")
    raw2 = RawSecret("secret_value")
    raw3 = RawSecret("other_value")
    self.assertEqual(raw1, raw2)
    self.assertNotEqual(raw1, raw3)
    self.assertNotEqual(raw1, "secret_value")

    gcp1 = GcpSecret.from_dict({"name": "sec", "project": "proj"})
    gcp2 = GcpSecret.from_dict({"name": "sec", "project": "proj"})
    gcp3 = GcpSecret.from_dict({"name": "other", "project": "proj"})
    self.assertEqual(gcp1, gcp2)
    self.assertNotEqual(gcp1, gcp3)
    self.assertNotEqual(gcp1, raw1)

    aws1 = AwsSecret.from_dict({"name": "sec", "version": "v1"})
    aws2 = AwsSecret.from_dict({"name": "sec", "version": "v1"})
    aws3 = AwsSecret.from_dict({"name": "other", "version": "v1"})
    self.assertEqual(aws1, aws2)
    self.assertNotEqual(aws1, aws3)
    self.assertNotEqual(aws1, gcp1)
    self.assertNotEqual(aws1, raw1)

    hsm1 = GcpHsmGeneratedSecret("p", "l", "r", "k", "j")
    hsm2 = GcpHsmGeneratedSecret("p", "l", "r", "k", "j")
    hsm3 = GcpHsmGeneratedSecret("p", "l", "r", "k", "other")
    self.assertEqual(hsm1, hsm2)
    self.assertNotEqual(hsm1, hsm3)
    self.assertNotEqual(hsm1, gcp1)


class SecretOptionTest(unittest.TestCase):
  def test_gcp_secret(self):
    secret = GcpSecret('projects/p/secrets/s/versions/1')
    self.assertEqual(
        'type:GcpSecret;version_name:projects/p/secrets/s/versions/1',
        secret.to_secret_option())
    self.assertEqual(
        '${type:GcpSecret;version_name:projects/p/secrets/s/versions/1}',
        secret.to_placeholder())
    self.assertEqual(
        secret, Secret.parse_secret_option(secret.to_secret_option()))

  def test_gcp_hsm_generated_secret(self):
    secret = GcpHsmGeneratedSecret(
        project_id='p',
        location_id='global',
        key_ring_id='ring',
        key_id='key',
        job_name='job')
    self.assertEqual(
        'type:GcpHsmGeneratedSecret;project_id:p;location_id:global;'
        'key_ring_id:ring;key_id:key;job_name:job',
        secret.to_secret_option())
    self.assertEqual(
        secret, Secret.parse_secret_option(secret.to_secret_option()))

  def test_aws_secret(self):
    secret = AwsSecret('arn:aws:secretsmanager:us-east-1:123:secret:s')
    self.assertEqual(
        'type:AwsSecret;secret_id:arn:aws:secretsmanager:us-east-1:123:secret:s',
        secret.to_secret_option())
    self.assertEqual(
        secret, Secret.parse_secret_option(secret.to_secret_option()))

  def test_aws_secret_with_version_and_client_settings(self):
    secret = AwsSecret(
        'my-secret',
        version_stage='AWSCURRENT',
        region_name='us-west-2',
        endpoint_url='https://secretsmanager.example.com')
    self.assertEqual(
        'type:AwsSecret;secret_id:my-secret;version_stage:AWSCURRENT;'
        'endpoint_url:https://secretsmanager.example.com;'
        'region_name:us-west-2',
        secret.to_secret_option())
    self.assertEqual(
        secret, Secret.parse_secret_option(secret.to_secret_option()))

  def test_aws_secret_with_unsupported_client_setting_raises(self):
    secret = AwsSecret('my-secret', disable_ssl=True)
    with self.assertRaisesRegex(ValueError, 'disable_ssl'):
      secret.to_secret_option()
    # A falsy value is still a setting that can't be written.
    secret = AwsSecret('my-secret', disable_ssl=False)
    with self.assertRaisesRegex(ValueError, 'disable_ssl'):
      secret.to_secret_option()

  def test_aws_secret_with_non_string_client_setting_raises(self):
    secret = AwsSecret('my-secret', region_name=123)
    with self.assertRaisesRegex(ValueError, 'region_name'):
      secret.to_secret_option()

  def test_aws_secret_with_version_id(self):
    secret = AwsSecret('my-secret', version_id='v1')
    self.assertEqual(
        'type:AwsSecret;secret_id:my-secret;version_id:v1',
        secret.to_secret_option())
    self.assertEqual(
        secret, Secret.parse_secret_option(secret.to_secret_option()))

  def test_aws_secret_empty_optional_values_are_unset(self):
    secret = AwsSecret('my-secret', version_id='', version_stage='')
    self.assertEqual(
        'type:AwsSecret;secret_id:my-secret', secret.to_secret_option())

  def test_aws_secret_pipeline_options_are_not_written(self):
    secret = AwsSecret('my-secret')
    secret.apply_pipeline_options({
        'aws_access_key_id': 'test-access-key-id',
        'aws_secret_access_key': 'test-secret-access-key',
        'aws_disable_ssl': True,
    })
    # Neither credentials nor other settings from pipeline options are written.
    self.assertEqual(
        'type:AwsSecret;secret_id:my-secret', secret.to_secret_option())

  def test_raw_secret_raises(self):
    secret = RawSecret('plain')
    with self.assertRaises(NotImplementedError):
      secret.to_secret_option()
    with self.assertRaises(NotImplementedError):
      secret.to_placeholder()

  def test_value_that_cannot_be_written_raises(self):
    for version_name in ['projects/p/secrets/s;x', 'projects/p/secrets/s}', '']:
      with self.assertRaises(ValueError):
        GcpSecret(version_name).to_secret_option()
    with self.assertRaises(ValueError):
      AwsSecret('').to_secret_option()

  def test_missing_required_value_raises(self):
    for secret in [
        GcpSecret(None),
        AwsSecret(None),
        GcpHsmGeneratedSecret(project_id=None,
                              location_id='global',
                              key_ring_id='ring',
                              key_id='key',
                              job_name='job'),
    ]:
      with self.assertRaisesRegex(ValueError, 'must be set'):
        secret.to_secret_option()
      with self.assertRaisesRegex(ValueError, 'must be set'):
        secret.to_placeholder()

  def test_aws_secret_falsy_non_string_version_raises(self):
    with self.assertRaisesRegex(ValueError, 'version_id'):
      AwsSecret('my-secret', version_id=0).to_secret_option()


if __name__ == "__main__":
  unittest.main()
