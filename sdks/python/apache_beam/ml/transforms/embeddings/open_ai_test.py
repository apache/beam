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

"""Unit tests for apache_beam.ml.transforms.embeddings.open_ai.

These tests don't require openai to be installed, except for the ones that use
openai's error types.
"""

import contextlib
import importlib.util
import os
import shutil
import sys
import tempfile
import types
import unittest
from unittest import mock

import apache_beam as beam
from apache_beam.ml.transforms import base
from apache_beam.ml.transforms.base import MLTransform
from apache_beam.ml.transforms.embeddings import open_ai
from apache_beam.ml.transforms.embeddings.open_ai import OpenAITextEmbeddings
from apache_beam.testing import test_utils
from apache_beam.utils.secret import GcpSecret
from apache_beam.utils.secret import Secret

# pylint: disable=ungrouped-imports
try:
  import httpx
  from openai import APIConnectionError
  from openai import APIStatusError
except ImportError:
  APIStatusError = None

_MODEL_NAME = 'text-embedding-3-small'
_COLUMN = 'text'
_SECRET_VERSION = 'projects/my-project/secrets/openai-key/versions/1'
_BASE_URL = 'http://localhost:8000/v1'


class _FakeSecret(Secret):
  """A Secret with a fixed value, which counts how often it was read."""
  def __init__(self, value: bytes):
    super().__init__()
    self._value = value
    self.reads = 0

  def get_secret_bytes(self) -> bytes:
    self.reads += 1
    return self._value


@contextlib.contextmanager
def _fake_openai_module():
  """Replaces the openai module with a fake one, whose OpenAI is a mock."""
  fake_module = types.ModuleType('openai')
  fake_module.OpenAI = mock.MagicMock(name='OpenAI')
  # Also hides the real openai modules, if already imported, and restores them
  # afterwards.
  with test_utils.block_imports('openai'):
    sys.modules['openai'] = fake_module
    try:
      yield fake_module
    finally:
      del sys.modules['openai']


def _embeddings_response(*embeddings):
  return types.SimpleNamespace(
      data=[types.SimpleNamespace(embedding=e) for e in embeddings])


class OpenAITextEmbeddingHandlerTest(unittest.TestCase):
  def test_request_sends_dimensions_as_int(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN],
        dimensions=256).get_model_handler()
    client = mock.MagicMock()
    client.embeddings.create.return_value = _embeddings_response([0.1, 0.2])

    embeddings = model_handler.request(['hello'], client)

    client.embeddings.create.assert_called_once_with(
        model=_MODEL_NAME, input=['hello'], dimensions=256)
    self.assertEqual(embeddings, [[0.1, 0.2]])

  def test_request_without_dimensions(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN],
        user='user-1').get_model_handler()
    client = mock.MagicMock()
    client.embeddings.create.return_value = _embeddings_response([0.1], [0.2])

    embeddings = model_handler.request(['a', 'b'], client)

    client.embeddings.create.assert_called_once_with(
        model=_MODEL_NAME, input=['a', 'b'], user='user-1')
    self.assertEqual(embeddings, [[0.1], [0.2]])

  def test_max_batch_size(self):
    embeddings_config = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN], max_batch_size=8)
    self.assertEqual(
        embeddings_config.get_model_handler().batch_elements_kwargs(),
        {'max_batch_size': 8})

  def test_default_max_batch_size(self):
    embeddings_config = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN])
    self.assertEqual(
        embeddings_config.get_model_handler().batch_elements_kwargs(),
        {'max_batch_size': 20})

  def test_create_client_with_api_key(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME,
        columns=[_COLUMN],
        api_key='sk-key',
        organization='org-1').get_model_handler()
    with _fake_openai_module() as fake_openai:
      model_handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(
        api_key='sk-key', organization='org-1')

  def test_create_client_from_env(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN]).get_model_handler()
    with _fake_openai_module() as fake_openai:
      model_handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(organization=None)

  def test_create_client_with_base_url(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME,
        columns=[_COLUMN],
        api_key='sk-key',
        base_url=_BASE_URL).get_model_handler()
    with _fake_openai_module() as fake_openai:
      model_handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(
        api_key='sk-key', organization=None, base_url=_BASE_URL)

  def test_create_client_reads_api_key_from_secret(self):
    secret = _FakeSecret(b'sk-from-secret\n')
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN],
        api_key_secret=secret).get_model_handler()
    # The secret is only read when the client is created, i.e. on the workers.
    self.assertEqual(secret.reads, 0)
    with _fake_openai_module() as fake_openai:
      model_handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(
        api_key='sk-from-secret', organization=None)
    self.assertEqual(secret.reads, 1)

  def test_create_client_fails_for_empty_api_key_secret(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME,
        columns=[_COLUMN],
        api_key_secret=_FakeSecret(b'\n')).get_model_handler()
    # Fails instead of falling back to the OPENAI_API_KEY environment variable.
    with _fake_openai_module() as fake_openai:
      with self.assertRaisesRegex(ValueError,
                                  'API key read from api_key_secret is empty'):
        model_handler.create_client()
    fake_openai.OpenAI.assert_not_called()

  def test_api_key_secret_without_version_uses_latest_version(self):
    embeddings_config = OpenAITextEmbeddings(
        model_name=_MODEL_NAME,
        columns=[_COLUMN],
        api_key_secret='projects/my-project/secrets/openai-key')
    expected_secret = GcpSecret(
        'projects/my-project/secrets/openai-key/versions/latest')
    self.assertEqual(embeddings_config.api_key_secret, expected_secret)
    self.assertEqual(
        embeddings_config.get_model_handler().api_key_secret, expected_secret)

  def test_api_key_and_api_key_secret_cannot_both_be_set(self):
    with self.assertRaisesRegex(ValueError,
                                'Only one of api_key and api_key_secret'):
      OpenAITextEmbeddings(
          model_name=_MODEL_NAME,
          columns=[_COLUMN],
          api_key='sk-key',
          api_key_secret=_SECRET_VERSION)

  def test_create_client_for_handler_from_older_artifacts(self):
    # Handlers restored from MLTransform artifacts that were written by older
    # Beam versions don't have an api_key_secret or a base_url.
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN],
        api_key='sk-key').get_model_handler()
    del model_handler.api_key_secret
    del model_handler.base_url
    with _fake_openai_module() as fake_openai:
      model_handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(
        api_key='sk-key', organization=None)


@unittest.skipIf(
    APIStatusError is None, 'OpenAI dependencies are not installed')
class RetryFilterTest(unittest.TestCase):
  def setUp(self):
    self._request = httpx.Request(
        'POST', 'https://api.openai.com/v1/embeddings')

  def _status_error(self, status_code):
    return APIStatusError(
        message='error',
        response=httpx.Response(status_code=status_code, request=self._request),
        body=None)

  def test_retries_rate_limit_server_and_connection_errors(self):
    for status_code in (429, 500, 503):
      self.assertTrue(
          open_ai._retry_on_appropriate_openai_error(
              self._status_error(status_code)),
          status_code)
    self.assertTrue(
        open_ai._retry_on_appropriate_openai_error(
            APIConnectionError(request=self._request)))

  def test_does_not_retry_client_errors(self):
    # For example, an invalid API key (401) fails without retrying.
    for status_code in (400, 401, 403, 404):
      self.assertFalse(
          open_ai._retry_on_appropriate_openai_error(
              self._status_error(status_code)),
          status_code)
    self.assertFalse(
        open_ai._retry_on_appropriate_openai_error(ValueError('error')))


def _serialize_and_deserialize(pipeline):
  """Serializes the pipeline, as done during job submission, and deserializes
  it again. Deserializing fails if the pipeline references (i.e. requires) a
  module that can't be imported."""
  return beam.Pipeline.from_runner_api(
      pipeline.to_runner_api(), pipeline.runner, pipeline.options)


class OpenAITextEmbeddingsJobSubmissionTest(unittest.TestCase):
  """Tests that openai, and the API key, are only used by the workers.

  openai should only be needed for sending requests when the pipeline is
  executed (for example, on the workers), but not for constructing and
  submitting the pipeline, or for reading MLTransform artifacts. Similarly,
  the API key secret should only be read by the workers.
  """
  def setUp(self):
    self.artifact_location = tempfile.mkdtemp(prefix='openai_embeddings_')

  def tearDown(self):
    shutil.rmtree(self.artifact_location)

  def _apply_ml_transform(self, pipeline, ml_transform):
    _ = pipeline | beam.Create([{_COLUMN: 'Hello, Beam!'}]) | ml_transform

  def _write_artifacts_transform(self):
    return MLTransform(
        write_artifact_location=self.artifact_location).with_transform(
            OpenAITextEmbeddings(
                model_name=_MODEL_NAME,
                columns=[_COLUMN],
                api_key_secret=_SECRET_VERSION,
                dimensions=256,
                base_url=_BASE_URL))

  def test_importing_module_does_not_import_openai(self):
    # Executes the module in a new module object, i.e. without replacing the
    # already imported module.
    spec = importlib.util.find_spec(open_ai.__name__)
    with test_utils.block_imports('openai') as attempted_imports:
      spec.loader.exec_module(importlib.util.module_from_spec(spec))
    self.assertEqual(attempted_imports, [])

  def test_job_submission_does_not_use_openai_or_api_key_secret(self):
    with mock.patch.object(GcpSecret, 'get_secret_bytes') as get_secret_bytes:
      with test_utils.block_imports('openai') as attempted_imports:
        pipeline = beam.Pipeline()
        self._apply_ml_transform(pipeline, self._write_artifacts_transform())
        _serialize_and_deserialize(pipeline)
    self.assertEqual(attempted_imports, [])
    get_secret_bytes.assert_not_called()

  def test_reading_artifacts_does_not_use_openai(self):
    with test_utils.block_imports('openai') as attempted_imports:
      # Artifacts are written when constructing the pipeline.
      self._apply_ml_transform(
          beam.Pipeline(), self._write_artifacts_transform())
      pipeline = beam.Pipeline()
      self._apply_ml_transform(
          pipeline, MLTransform(read_artifact_location=self.artifact_location))
      _serialize_and_deserialize(pipeline)
    self.assertEqual(attempted_imports, [])

  def test_artifacts_refer_to_api_key_secret(self):
    self._apply_ml_transform(beam.Pipeline(), self._write_artifacts_transform())

    with open(os.path.join(self.artifact_location,
                           base._ATTRIBUTE_FILE_NAME)) as f:
      self.assertIn(_SECRET_VERSION, f.read())
    ptransforms = base._MLTransformToPTransformMapper.load_transforms_from_artifact_location(  # pylint: disable=line-too-long
        self.artifact_location)
    model_handler = ptransforms[0]._model_handler._underlying
    self.assertIsNone(model_handler.api_key)
    self.assertEqual(model_handler.api_key_secret, GcpSecret(_SECRET_VERSION))
    self.assertEqual(model_handler.dimensions, 256)
    self.assertEqual(model_handler.base_url, _BASE_URL)

  def test_loading_model_requires_openai(self):
    model_handler = OpenAITextEmbeddings(
        model_name=_MODEL_NAME, columns=[_COLUMN]).get_model_handler()
    with test_utils.block_imports('openai'):
      with self.assertRaisesRegex(ImportError, 'openai is required'):
        model_handler.load_model()


if __name__ == '__main__':
  unittest.main()
