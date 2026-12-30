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

"""Unit tests for apache_beam.ml.transforms.embeddings.gemini."""

import os
import pickle
import shutil
import tempfile
import types
import unittest
from unittest import mock

import pytest

import apache_beam as beam
from apache_beam.ml.transforms.base import MLTransform
from apache_beam.ml.transforms.embeddings import gemini
from apache_beam.ml.transforms.embeddings.gemini import GeminiTextEmbeddings
from apache_beam.ml.transforms.embeddings.gemini import _GeminiTextEmbeddingHandler
from apache_beam.ml.transforms.embeddings.gemini import _retry_on_appropriate_gemini_error
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.utils.secret import Secret

pytest.importorskip('google.genai', reason='google-genai not installed')


class _FakeSecret(Secret):
  def __init__(self, value: str):
    self._value = value

  def get_secret_bytes(self) -> bytes:
    return self._value.encode('utf-8')


def _make_embed_response(vectors):
  return types.SimpleNamespace(
      embeddings=[types.SimpleNamespace(values=v) for v in vectors])


class GeminiTextEmbeddingsConfigTest(unittest.TestCase):
  def test_validation_errors(self):
    with self.assertRaisesRegex(ValueError, 'project and location cannot'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='key',
          project='proj',
          location='us-central1')

    with self.assertRaisesRegex(ValueError, 'project and location cannot'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key_secret=_FakeSecret('key'),
          project='proj')

    with self.assertRaisesRegex(ValueError, 'Only one of api_key'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='key',
          api_key_secret=_FakeSecret('secret'))

    with self.assertRaisesRegex(ValueError, 'project and location must both'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001', columns=['x'], project='proj')

    with self.assertRaisesRegex(ValueError, 'project and location must both'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          location='us-central1')

    with self.assertRaisesRegex(ValueError, 'output_dimensionality must be'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          output_dimensionality=0)

    with self.assertRaisesRegex(ValueError, 'output_dimensionality must be'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          output_dimensionality=True)

    with self.assertRaisesRegex(ValueError, 'use_vertex_flex_api can only'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          use_vertex_flex_api=True)

    with self.assertRaisesRegex(ValueError, 'max_batch_size must be'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          max_batch_size=0)

    with self.assertRaisesRegex(ValueError, 'cannot exceed max_batch_size'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          min_batch_size=10,
          max_batch_size=5)

  def test_batch_elements_kwargs(self):
    handler_default = GeminiTextEmbeddings(
        model_name='gemini-embedding-001', columns=['x'],
        api_key='k').get_model_handler()
    self.assertEqual(
        handler_default.batch_elements_kwargs(), {'max_batch_size': 20})

    handler_custom = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['x'],
        api_key='k',
        min_batch_size=4,
        max_batch_size=16).get_model_handler()
    self.assertEqual(
        handler_custom.batch_elements_kwargs(), {
            'min_batch_size': 4, 'max_batch_size': 16
        })

  def test_pickle_roundtrip_handler(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001',
        api_key='k',
        task_type='RETRIEVAL_DOCUMENT',
        output_dimensionality=256,
        title='Doc Title',
        mime_type='text/plain',
        auto_truncate=True,
        min_batch_size=2,
        max_batch_size=10,
        env_vars={'MY_VAR': 'abc'})
    restored = pickle.loads(pickle.dumps(handler))
    self.assertEqual(restored.model_name, 'gemini-embedding-001')
    self.assertEqual(restored.task_type, 'RETRIEVAL_DOCUMENT')
    self.assertEqual(restored.output_dimensionality, 256)
    self.assertEqual(restored.title, 'Doc Title')
    self.assertEqual(restored.auto_truncate, True)
    self.assertEqual(restored._env_vars, {'MY_VAR': 'abc'})


class GeminiClientCreationAndRequestTest(unittest.TestCase):
  def test_create_client_developer_api_key(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='secret-key')
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    mock_client_cls.assert_called_once_with(api_key='secret-key')

  def test_create_client_api_key_secret_strips_newline(self):
    secret = mock.MagicMock(spec=Secret)
    secret.get_str.return_value = '  secret-from-manager\n'
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key_secret=secret)
    # Secret must not be resolved until create_client is invoked on workers.
    secret.get_str.assert_not_called()
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    secret.get_str.assert_called_once()
    mock_client_cls.assert_called_once_with(api_key='secret-from-manager')

  def test_create_client_empty_secret_raises(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key_secret=_FakeSecret('   \n'))
    with mock.patch('google.genai.Client'):
      with self.assertRaisesRegex(ValueError, 'empty'):
        handler.create_client()

  def test_create_client_vertex_ai_and_flex_api(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True)
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    kwargs = mock_client_cls.call_args.kwargs
    self.assertTrue(kwargs['vertexai'])
    self.assertEqual(kwargs['project'], 'my-gcp-project')
    self.assertEqual(kwargs['location'], 'us-central1')
    self.assertEqual(kwargs['http_options'].api_version, 'v1')
    self.assertEqual(
        kwargs['http_options'].headers['X-Vertex-AI-LLM-Request-Type'], 'flex')

  def test_create_client_vertex_flex_merges_http_options_object(self):
    from google.genai import types
    custom_opts = types.HttpOptions(headers={'X-Custom': '1'}, timeout=12345)
    handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True,
        http_options=custom_opts)
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    opts = mock_client_cls.call_args.kwargs['http_options']
    self.assertEqual(opts.api_version, 'v1')
    self.assertEqual(opts.timeout, 12345)
    self.assertEqual(opts.headers['X-Custom'], '1')
    self.assertEqual(opts.headers['X-Vertex-AI-LLM-Request-Type'], 'flex')

  def test_create_client_env_fallback(self):
    handler = _GeminiTextEmbeddingHandler(model_name='gemini-embedding-001')
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    mock_client_cls.assert_called_once_with()

  def test_request_passes_embed_config_and_inference_args(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001',
        api_key='k',
        task_type='RETRIEVAL_DOCUMENT',
        output_dimensionality=256,
        title='Initial Title',
        auto_truncate=True)
    fake_client = mock.MagicMock()
    fake_client.models.embed_content.return_value = _make_embed_response(
        [[0.1, 0.2], [0.3, 0.4]])

    result = handler.request(['hello', 'world'],
                             fake_client,
                             inference_args={'title': 'Override Title'})
    self.assertEqual(result, [[0.1, 0.2], [0.3, 0.4]])

    call_kwargs = fake_client.models.embed_content.call_args.kwargs
    self.assertEqual(call_kwargs['model'], 'gemini-embedding-001')
    self.assertEqual(call_kwargs['contents'], ['hello', 'world'])
    config = call_kwargs['config']
    self.assertEqual(config.task_type, 'RETRIEVAL_DOCUMENT')
    self.assertEqual(config.output_dimensionality, 256)
    self.assertEqual(config.title, 'Override Title')
    self.assertTrue(config.auto_truncate)

  def test_request_validation_errors(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='k')
    fake_client = mock.MagicMock()

    self.assertEqual(handler.request([], fake_client), [])

    fake_client.models.embed_content.return_value = _make_embed_response([[1.0]
                                                                          ])
    with self.assertRaisesRegex(ValueError, 'Expected 2 embeddings'):
      handler.request(['a', 'b'], fake_client)

    fake_client.models.embed_content.return_value = _make_embed_response([None])
    with self.assertRaisesRegex(ValueError, 'values=None'):
      handler.request(['a'], fake_client)

    with self.assertRaisesRegex(ValueError, 'output_dimensionality must be'):
      handler.request(['a'],
                      fake_client,
                      inference_args={'output_dimensionality': -1})

  def test_retry_filter(self):
    from google.genai import errors
    self.assertTrue(
        _retry_on_appropriate_gemini_error(
            errors.APIError(429, {'error': {
                'message': 'rate limit'
            }})))
    self.assertTrue(
        _retry_on_appropriate_gemini_error(
            errors.APIError(503, {'error': {
                'message': 'unavailable'
            }})))
    self.assertFalse(
        _retry_on_appropriate_gemini_error(
            errors.APIError(400, {'error': {
                'message': 'bad request'
            }})))
    self.assertFalse(
        _retry_on_appropriate_gemini_error(
            errors.APIError(
                None, {'error': {
                    'message': 'missing status code'
                }})))
    self.assertFalse(_retry_on_appropriate_gemini_error(ValueError('other')))


class GeminiMLTransformPipelineTest(unittest.TestCase):
  def setUp(self):
    self.artifact_location = tempfile.mkdtemp(prefix='gemini_mltransform_')

  def tearDown(self):
    shutil.rmtree(self.artifact_location)

  def test_mltransform_write_and_read_artifact_pipeline(self):
    observed_env = []

    def fake_embed_content(*, model, contents, config=None):
      observed_env.append(os.environ.get('GEMINI_TEST_ENV_VAR'))
      return _make_embed_response([[float(len(text)), float(len(text) * 2)]
                                   for text in contents])

    fake_client = mock.MagicMock()
    fake_client.models.embed_content.side_effect = fake_embed_content

    embedder = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['text'],
        api_key='test-key',
        task_type='RETRIEVAL_DOCUMENT',
        output_dimensionality=2,
        env_vars={'GEMINI_TEST_ENV_VAR': 'configured'})

    with mock.patch.dict(os.environ):
      os.environ.pop('GEMINI_TEST_ENV_VAR', None)
      with mock.patch('google.genai.Client',
                      return_value=fake_client) as mock_client:
        with TestPipeline() as p:
          actual = (
              p
              | 'Create' >> beam.Create([{
                  'text': 'hi'
              }, {
                  'text': 'beam'
              }])
              | 'WriteTransform' >>
              MLTransform(write_artifact_location=self.artifact_location
                          ).with_transform(embedder))
          assert_that(
              actual, equal_to([
                  {
                      'text': [2.0, 4.0]
                  },
                  {
                      'text': [4.0, 8.0]
                  },
              ]))
        self.assertGreaterEqual(mock_client.call_count, 1)
        self.assertTrue(observed_env)
        self.assertTrue(all(v == 'configured' for v in observed_env))

        # Re-read the saved MLTransform artifact and verify identical outputs.
        with TestPipeline() as p2:
          reloaded = (
              p2
              | 'CreateRead' >> beam.Create([{
                  'text': 'abc'
              }])
              | 'ReadTransform' >>
              MLTransform(read_artifact_location=self.artifact_location))
          assert_that(reloaded, equal_to([{'text': [3.0, 6.0]}]))

  def test_import_error_message_helpful(self):
    orig_import = __import__

    def failing_import(name, *args, **kwargs):
      if name == 'google':
        raise ImportError('No module named google')
      return orig_import(name, *args, **kwargs)

    with mock.patch('builtins.__import__', side_effect=failing_import):
      with self.assertRaisesRegex(ImportError, 'google-genai is required'):
        gemini._import_genai()


if __name__ == '__main__':
  unittest.main()
