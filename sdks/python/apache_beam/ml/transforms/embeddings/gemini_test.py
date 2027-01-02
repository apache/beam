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

"""Unit tests for apache_beam.ml.transforms.embeddings.gemini.

These tests don't require google-genai to be installed, except for the ones
that construct real google.genai error or HttpOptions types.
"""

import contextlib
import enum
import importlib.util
import os
import pickle
import shutil
import sys
import tempfile
import types
import unittest
from typing import Any
from unittest import mock

import apache_beam as beam
from apache_beam.ml.transforms.base import MLTransform
from apache_beam.ml.transforms.embeddings import gemini
from apache_beam.ml.transforms.embeddings.gemini import GeminiTextEmbeddings
from apache_beam.ml.transforms.embeddings.gemini import _GeminiTextEmbeddingHandler
from apache_beam.ml.transforms.embeddings.gemini import _retry_on_appropriate_gemini_error
from apache_beam.testing import test_utils
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.utils.secret import GcpSecret
from apache_beam.utils.secret import Secret

# pylint: disable=ungrouped-imports
try:
  import httpx
except ImportError:
  httpx = None  # type: ignore[assignment]
try:
  from google.genai import errors as genai_errors
  from google.genai import types as genai_types
except ImportError:
  genai_errors = None  # type: ignore[assignment]
  genai_types = None  # type: ignore[assignment]

_SECRET_NAME = 'projects/my-project/secrets/gemini-key'


class _FakeEnum(enum.Enum):
  COLLECTION = 'COLLECTION'


class _FakeSecret(Secret):
  def __init__(self, value: str):
    super().__init__()
    self._value = value

  def get_secret_bytes(self) -> bytes:
    return self._value.encode('utf-8')


class _FakeModelConfig:
  def __init__(self, data):
    self._data = data

  def model_dump(self, exclude_none=False):
    if exclude_none:
      return {k: v for k, v in self._data.items() if v is not None}
    return dict(self._data)


@contextlib.contextmanager
def _block_google_genai():
  """Blocks importing google.genai even if google is already loaded."""
  existing_google = sys.modules.get('google')
  had_attr = existing_google is not None and hasattr(existing_google, 'genai')
  orig_attr = getattr(existing_google, 'genai', None) if had_attr else None
  try:
    if existing_google is not None and had_attr:
      delattr(existing_google, 'genai')
    with test_utils.block_imports('google.genai') as attempted_imports:
      yield attempted_imports
  finally:
    if existing_google is not None and had_attr:
      setattr(existing_google, 'genai', orig_attr)


@contextlib.contextmanager
def _fake_genai_module():
  """Replaces google.genai with a fake module hierarchy for unit tests."""
  fake_genai: Any = types.ModuleType('google.genai')
  fake_genai.Client = mock.MagicMock(name='Client')

  class _FakeAPIError(Exception):
    def __init__(self, code=None, response_json=None):
      super().__init__(str(response_json))
      self.code = code

  fake_errors: Any = types.ModuleType('google.genai.errors')
  fake_errors.APIError = _FakeAPIError
  fake_types: Any = types.ModuleType('google.genai.types')
  fake_types.HttpOptions = mock.MagicMock(
      name='HttpOptions', side_effect=lambda **kw: types.SimpleNamespace(**kw))
  fake_types.EmbedContentConfig = mock.MagicMock(
      name='EmbedContentConfig',
      side_effect=lambda **kw: types.SimpleNamespace(**kw))
  fake_genai.errors = fake_errors
  fake_genai.types = fake_types

  existing_google = sys.modules.get('google')
  with _block_google_genai():
    if existing_google is None:
      fake_google: Any = types.ModuleType('google')
      fake_google.__path__ = []
      fake_google.genai = fake_genai
      sys.modules['google'] = fake_google
    else:
      setattr(existing_google, 'genai', fake_genai)
    sys.modules['google.genai'] = fake_genai
    sys.modules['google.genai.errors'] = fake_errors
    sys.modules['google.genai.types'] = fake_types
    try:
      yield fake_genai, fake_types
    finally:
      for name in ('google.genai.types', 'google.genai.errors', 'google.genai'):
        sys.modules.pop(name, None)
      if existing_google is None:
        sys.modules.pop('google', None)
      elif hasattr(existing_google, 'genai'):
        delattr(existing_google, 'genai')


def _make_embed_response(vectors):
  return types.SimpleNamespace(
      embeddings=[types.SimpleNamespace(values=v) for v in vectors])


def _serialize_and_deserialize(pipeline):
  return beam.Pipeline.from_runner_api(
      pipeline.to_runner_api(), pipeline.runner, pipeline.options)


class GeminiTextEmbeddingsConfigTest(unittest.TestCase):
  def test_validation_errors(self):
    for bad_model_name in ('', '   '):
      with self.subTest(model_name=bad_model_name):
        with self.assertRaisesRegex(ValueError, 'model_name'):
          GeminiTextEmbeddings(
              model_name=bad_model_name, columns=['x'], api_key='k')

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

    with self.assertRaisesRegex(ValueError, 'Only one of api_key'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='',
          api_key_secret=_FakeSecret('secret'))

    with self.assertRaisesRegex(ValueError, 'project and location must both'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001', columns=['x'], project='proj')

    with self.assertRaisesRegex(ValueError, 'project and location must both'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          location='us-central1')

    bad_str_cases: tuple[dict[str, Any], ...] = (
        {
            'api_key': ''
        },
        {
            'api_key': '   '
        },
        {
            'api_key': 'k', 'project': '', 'location': ''
        },
        {
            'project': 'proj', 'location': ''
        },
        {
            'project': '   ', 'location': '   ', 'use_vertex_flex_api': True
        },
    )
    for bad_kwargs in bad_str_cases:
      with self.subTest(bad_kwargs=bad_kwargs):
        with self.assertRaisesRegex(ValueError, 'non-empty string'):
          GeminiTextEmbeddings(
              model_name='gemini-embedding-001', columns=['x'], **bad_kwargs)

    with self.assertRaises(ValueError) as ctx:
      raw_bytes: Any = b'super-secret-value'
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001', columns=['x'], api_key=raw_bytes)
    self.assertIn('bytes', str(ctx.exception))
    self.assertNotIn('super-secret-value', str(ctx.exception))

    with self.assertRaisesRegex(ValueError, 'use_vertex_flex_api can only'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          use_vertex_flex_api=True)

    with self.assertRaisesRegex(ValueError, 'use_vertex_flex_api must be'):
      bad_flag: Any = 'false'
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          project='proj',
          location='us-central1',
          use_vertex_flex_api=bad_flag)

    vertex_only_cases: tuple[dict[str, Any], ...] = (
        {
            'mime_type': 'text/plain'
        },
        {
            'auto_truncate': True
        },
        {
            'inference_args': {
                'mime_type': 'text/plain'
            }
        },
        {
            'inference_args': {
                'mimeType': 'text/plain'
            }
        },
        {
            'inference_args': {
                'config': {
                    'auto_truncate': True
                }
            }
        },
        {
            'inference_args': {
                'config': {
                    'autoTruncate': True
                }
            }
        },
    )
    for vertex_only_kw in vertex_only_cases:
      with self.subTest(vertex_only_kw=vertex_only_kw):
        with self.assertRaisesRegex(ValueError, 'only supported with Vertex'):
          GeminiTextEmbeddings(
              model_name='gemini-embedding-001',
              columns=['x'],
              api_key='k',
              **vertex_only_kw)

    with self.assertRaisesRegex(ValueError, 'only supported with Vertex'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key_secret=_FakeSecret('sec'),
          auto_truncate=True)

    # Env-var fallback stays allowed in case GOOGLE_GENAI_USE_VERTEXAI=true.
    env_fallback_cfg = GeminiTextEmbeddings(
        model_name='gemini-embedding-001', columns=['x'], auto_truncate=True)
    self.assertTrue(env_fallback_cfg.auto_truncate)

    with self.assertRaisesRegex(TypeError, 'http_options must be'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          http_options='invalid')

    with self.assertRaisesRegex(TypeError, 'http_options\\["headers"\\]'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          http_options={'headers': 'bad'})

    for bad_nested_http in (
        {'config': {'http_options': 'invalid'}},
        {'config': {'httpOptions': {'headers': 'bad'}}},
    ):
      with self.subTest(bad_nested_http=bad_nested_http):
        with self.assertRaises(TypeError):
          GeminiTextEmbeddings(
              model_name='gemini-embedding-001',
              columns=['x'],
              project='proj',
              location='us-central1',
              inference_args=bad_nested_http)

    with self.assertRaisesRegex(TypeError, 'inference_args must be'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          inference_args='bad')

    bad_columns: Any
    for bad_columns in ([], 'text', ['']):
      with self.subTest(bad_columns=bad_columns):
        with self.assertRaises(ValueError):
          GeminiTextEmbeddings(
              model_name='gemini-embedding-001',
              columns=bad_columns,
              api_key='k')

    with self.assertRaisesRegex(TypeError, 'type_adapter is not supported'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          type_adapter=object())

    bad_dim: Any
    for bad_dim in (0, -1, True, 2.9, '128'):
      with self.subTest(output_dimensionality=bad_dim):
        with self.assertRaisesRegex(ValueError, 'output_dimensionality'):
          GeminiTextEmbeddings(
              model_name='gemini-embedding-001',
              columns=['x'],
              api_key='k',
              output_dimensionality=bad_dim)

    with self.assertRaisesRegex(ValueError, 'output_dimensionality'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['x'],
          api_key='k',
          inference_args={'outputDimensionality': -1})

    bad_batch_cases: tuple[dict[str, Any], ...] = (
        {
            'max_batch_size': 0
        },
        {
            'max_batch_size': True
        },
        {
            'min_batch_size': '10', 'max_batch_size': 5
        },
        {
            'min_batch_size': 10, 'max_batch_size': 5
        },
    )
    for bad_batch_kwargs in bad_batch_cases:
      with self.subTest(bad_batch_kwargs=bad_batch_kwargs):
        with self.assertRaises(ValueError):
          GeminiTextEmbeddings(
              model_name='gemini-embedding-001',
              columns=['x'],
              api_key='k',
              **bad_batch_kwargs)

  def test_api_key_secret_resource_string_parsing(self):
    config = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['x'],
        api_key_secret=_SECRET_NAME)
    expected = GcpSecret(f'{_SECRET_NAME}/versions/latest')
    self.assertEqual(config.api_key_secret, expected)
    self.assertEqual(config.get_model_handler().api_key_secret, expected)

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

    handler_large_min = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['x'],
        api_key='k',
        min_batch_size=32).get_model_handler()
    self.assertEqual(
        handler_large_min.batch_elements_kwargs(), {
            'min_batch_size': 32, 'max_batch_size': 32
        })

    # Explicit Vertex AI single-content models default to max_batch_size=1,
    # while still honoring a larger min_batch_size or explicit max_batch_size.
    handler_vertex_single = GeminiTextEmbeddings(
        model_name='gemini-embedding-2-preview',
        columns=['x'],
        project='my-gcp-project',
        location='us-central1').get_model_handler()
    self.assertEqual(
        handler_vertex_single.batch_elements_kwargs(), {'max_batch_size': 1})

    handler_vertex_single_min = GeminiTextEmbeddings(
        model_name='gemini-embedding-2-preview',
        columns=['x'],
        project='my-gcp-project',
        location='us-central1',
        min_batch_size=4).get_model_handler()
    self.assertEqual(
        handler_vertex_single_min.batch_elements_kwargs(), {
            'min_batch_size': 4, 'max_batch_size': 4
        })

    handler_vertex_qualified_001 = GeminiTextEmbeddings(
        model_name='publishers/google/models/gemini-embedding-001',
        columns=['x'],
        project='my-gcp-project',
        location='us-central1').get_model_handler()
    self.assertEqual(
        handler_vertex_qualified_001.batch_elements_kwargs(),
        {'max_batch_size': 20})

  def test_duplicate_columns_rejected(self):
    with self.assertRaisesRegex(ValueError, 'duplicate'):
      GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['text', 'text'],
          api_key='k')

  def test_is_vertex_single_content_model_qualified_names(self):
    self.assertFalse(
        gemini._is_vertex_single_content_model('gemini-embedding-001'))
    self.assertFalse(
        gemini._is_vertex_single_content_model('models/gemini-embedding-001'))
    self.assertFalse(
        gemini._is_vertex_single_content_model(
            'publishers/google/models/gemini-embedding-001'))
    self.assertFalse(
        gemini._is_vertex_single_content_model(
            'projects/my-gemini-proj/locations/us-central1/publishers/google/'
            'models/text-embedding-005'))
    self.assertTrue(
        gemini._is_vertex_single_content_model(
            'publishers/google/models/gemini-embedding-2-preview'))
    self.assertTrue(
        gemini._is_vertex_single_content_model(
            'publishers/mistralai/models/embed-maas'))

  def test_http_options_dict_conversion_non_flex_and_per_request(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001',
        api_key='k',
        http_options={
            'apiVersion': 'v1beta',
            'timeout': 5000,
        })
    with _fake_genai_module() as (fake_genai, fake_types):
      handler.create_client()
      opts = fake_genai.Client.call_args.kwargs['http_options']
      self.assertEqual(opts.api_version, 'v1beta')
      self.assertEqual(opts.timeout, 5000)
      self.assertEqual(
          fake_types.HttpOptions.call_args.kwargs, {
              'api_version': 'v1beta', 'timeout': 5000
          })

      cfg_snake = handler._build_embed_config(
          fake_types, {'http_options': {
              'apiVersion': 'v1', 'timeout': 2000
          }})
      self.assertEqual(cfg_snake.http_options.api_version, 'v1')
      self.assertEqual(cfg_snake.http_options.timeout, 2000)
      self.assertEqual(
          fake_types.HttpOptions.call_args.kwargs, {
              'api_version': 'v1', 'timeout': 2000
          })

      cfg_camel = handler._build_embed_config(
          fake_types, {'httpOptions': {
              'apiVersion': 'v1alpha'
          }})
      self.assertEqual(cfg_camel.http_options.api_version, 'v1alpha')
      self.assertEqual(
          fake_types.HttpOptions.call_args.kwargs, {'api_version': 'v1alpha'})

  def test_pickle_roundtrip_and_recursive_normalization(self):
    cfg = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['x'],
        project='my-gcp-project',
        location='us-central1',
        task_type='RETRIEVAL_DOCUMENT',
        output_dimensionality=256,
        title='Doc Title',
        mime_type='text/plain',
        auto_truncate=True,
        http_options={
            'timeout': 3000,
            'retry_options': _FakeModelConfig({'attempts': 3}),
            'base_url_resource_scope': _FakeEnum.COLLECTION,
        },
        inference_args={
            'http_options': _FakeModelConfig({'timeout': 4500}),
            'config': _FakeModelConfig({'title': 'FromConfig'}),
        },
        min_batch_size=2,
        max_batch_size=10,
        env_vars={'MY_VAR': 'abc'})
    self.assertEqual(
        cfg.http_options,
        {
            'timeout': 3000,
            'retry_options': {
                'attempts': 3
            },
            'base_url_resource_scope': 'COLLECTION',
        })
    self.assertEqual(
        cfg.inference_args, {
            'http_options': {
                'timeout': 4500
            },
            'config': {
                'title': 'FromConfig'
            },
        })
    handler = cfg.get_model_handler()
    restored = pickle.loads(pickle.dumps(handler))
    self.assertEqual(restored.model_name, 'gemini-embedding-001')
    self.assertEqual(restored.task_type, 'RETRIEVAL_DOCUMENT')
    self.assertEqual(restored.output_dimensionality, 256)
    self.assertEqual(restored.title, 'Doc Title')
    self.assertEqual(restored.auto_truncate, True)
    self.assertEqual(restored.http_options, cfg.http_options)
    self.assertEqual(restored._env_vars, {'MY_VAR': 'abc'})


class GeminiClientCreationAndRequestTest(unittest.TestCase):
  def test_create_client_developer_api_key(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='secret-key')
    with _fake_genai_module() as (fake_genai, _):
      handler.create_client()
    fake_genai.Client.assert_called_once_with(
        vertexai=False, api_key='secret-key')

  def test_create_client_api_key_secret_strips_newline(self):
    secret = mock.MagicMock(spec=Secret)
    secret.get_str.return_value = '  secret-from-manager\n'
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key_secret=secret)
    secret.get_str.assert_not_called()
    with _fake_genai_module() as (fake_genai, _):
      handler.create_client()
    secret.get_str.assert_called_once()
    fake_genai.Client.assert_called_once_with(
        vertexai=False, api_key='secret-from-manager')

  def test_create_client_empty_secret_raises(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key_secret=_FakeSecret('   \n'))
    with _fake_genai_module():
      with self.assertRaisesRegex(ValueError, 'empty'):
        handler.create_client()

  def test_create_client_vertex_ai_and_flex_api(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True)
    with _fake_genai_module() as (fake_genai, _):
      handler.create_client()
    kwargs = fake_genai.Client.call_args.kwargs
    self.assertTrue(kwargs['vertexai'])
    self.assertEqual(kwargs['project'], 'my-gcp-project')
    self.assertEqual(kwargs['location'], 'us-central1')
    self.assertEqual(kwargs['http_options'].api_version, 'v1')
    self.assertEqual(
        kwargs['http_options'].headers['X-Vertex-AI-LLM-Request-Type'], 'flex')

  def test_create_client_vertex_flex_merges_and_canonicalizes_http_options(
      self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True,
        http_options={
            'api_version': None,
            'timeout': None,
            'headers': {
                'x-vertex-ai-llm-request-type': 'standard',
                'X-Vertex-AI-LLM-Request-Type': '',
                'X-Custom': '1',
            },
        })
    with _fake_genai_module() as (fake_genai, _):
      handler.create_client()
    opts = fake_genai.Client.call_args.kwargs['http_options']
    self.assertEqual(opts.api_version, 'v1')
    self.assertEqual(opts.timeout, gemini._FLEX_HTTP_TIMEOUT_MS)
    self.assertEqual(
        opts.headers, {
            'x-vertex-ai-llm-request-type': 'standard',
            'X-Custom': '1',
        })

    camel_handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True,
        http_options={
            'api_version': None,
            'apiVersion': 'v1beta1',
            'headers': {
                'X-Vertex-AI-LLM-Request-Type': None
            },
        })
    with _fake_genai_module() as (fake_genai, _):
      camel_handler.create_client()
    camel_opts = fake_genai.Client.call_args.kwargs['http_options']
    self.assertEqual(camel_opts.api_version, 'v1beta1')
    self.assertFalse(hasattr(camel_opts, 'apiVersion'))
    self.assertEqual(camel_opts.headers['X-Vertex-AI-LLM-Request-Type'], 'flex')

    blank_version_handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True,
        http_options={
            'api_version': '', 'apiVersion': None
        })
    with _fake_genai_module() as (fake_genai, _):
      blank_version_handler.create_client()
    blank_opts = fake_genai.Client.call_args.kwargs['http_options']
    self.assertEqual(blank_opts.api_version, 'v1')
    self.assertFalse(hasattr(blank_opts, 'apiVersion'))

  def test_create_client_env_fallback(self):
    handler = _GeminiTextEmbeddingHandler(model_name='gemini-embedding-001')
    with _fake_genai_module() as (fake_genai, _):
      handler.create_client()
    fake_genai.Client.assert_called_once_with()

  def test_request_passes_embed_config_and_camelcase_overrides(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001',
        project='my-gcp-project',
        location='us-central1',
        task_type='RETRIEVAL_DOCUMENT',
        output_dimensionality=256,
        title='Initial Title',
        mime_type='text/plain',
        auto_truncate=True)
    fake_client = mock.MagicMock()
    fake_client.models.embed_content.return_value = _make_embed_response(
        [[0.1, 0.2], [0.3, 0.4]])

    with _fake_genai_module():
      result = handler.request(['hello', 'world'],
                               fake_client,
                               inference_args={
                                   'title': 'Override Title',
                                   'outputDimensionality': 128,
                               })
    self.assertEqual(result, [[0.1, 0.2], [0.3, 0.4]])

    call_kwargs = fake_client.models.embed_content.call_args.kwargs
    self.assertEqual(call_kwargs['model'], 'gemini-embedding-001')
    self.assertEqual(call_kwargs['contents'], ['hello', 'world'])
    config = call_kwargs['config']
    self.assertEqual(config.task_type, 'RETRIEVAL_DOCUMENT')
    self.assertEqual(config.output_dimensionality, 128)
    self.assertFalse(hasattr(config, 'outputDimensionality'))
    self.assertEqual(config.title, 'Override Title')
    self.assertEqual(config.mime_type, 'text/plain')
    self.assertTrue(config.auto_truncate)

    dev_handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='k')
    with _fake_genai_module():
      with self.assertRaisesRegex(ValueError, 'only supported with Vertex'):
        dev_handler.request(['hello'],
                            fake_client,
                            inference_args={'autoTruncate': True})

  def test_request_config_dict_model_dump_and_invalid_type(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='k')
    fake_client = mock.MagicMock()
    fake_client.models.embed_content.return_value = _make_embed_response([[1.0]
                                                                          ])

    with _fake_genai_module():
      handler.request(['a'],
                      fake_client,
                      inference_args={'config': {
                          'title': 'From Dict'
                      }})
      self.assertEqual(
          fake_client.models.embed_content.call_args.kwargs['config'].title,
          'From Dict')

      handler.request(['a'],
                      fake_client,
                      inference_args={
                          'config': _FakeModelConfig({
                              'title': 'From Model',
                              'mime_type': None,
                          })
                      })
      cfg = fake_client.models.embed_content.call_args.kwargs['config']
      self.assertEqual(cfg.title, 'From Model')
      self.assertFalse(hasattr(cfg, 'mime_type'))

      with self.assertRaisesRegex(TypeError, 'inference_args\\["config"\\]'):
        handler.request(['a'], fake_client, inference_args={'config': 'bad'})

  def test_request_sub_batches_and_model_routing(self):
    # Standard gemini-embedding-001 sub-batches by max_batch_size.
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='k', max_batch_size=2)
    fake_client = mock.MagicMock()
    seen_batches: list[Any] = []

    def fake_embed_content(*, model, contents, config=None):
      seen_batches.append(list(contents))
      return _make_embed_response([[float(len(t))] for t in contents])

    fake_client.models.embed_content.side_effect = fake_embed_content
    with _fake_genai_module():
      result = handler.request(['a', 'bb', 'ccc', 'dddd', 'eeeee'], fake_client)
    self.assertEqual(seen_batches, [['a', 'bb'], ['ccc', 'dddd'], ['eeeee']])
    self.assertEqual(result, [[1.0], [2.0], [3.0], [4.0], [5.0]])

    # Developer API gemini-embedding-2* wraps strings individually so
    # google-genai does not merge them into a single multi-part Content.
    dev_v2_handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-2-preview', api_key='k', max_batch_size=3)
    dev_v2_client = mock.MagicMock()
    dev_v2_client.models.embed_content.side_effect = (
        lambda *, model, contents, config=None: _make_embed_response(
            [[float(len(c[0]))] for c in contents]))
    with _fake_genai_module():
      dev_v2_res = dev_v2_handler.request(['a', 'bb', 'ccc'], dev_v2_client)
    self.assertEqual(
        dev_v2_client.models.embed_content.call_args.kwargs['contents'],
        [['a'], ['bb'], ['ccc']])
    self.assertEqual(dev_v2_res, [[1.0], [2.0], [3.0]])

    # Vertex AI :embedContent models send 1 item per call.
    vertex_v2_handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-2-preview',
        project='my-gcp-project',
        location='us-central1',
        max_batch_size=10)
    vertex_calls = []

    def fake_vertex_embed(*, model, contents, config=None):
      vertex_calls.append(list(contents))
      return _make_embed_response([[float(len(t))] for t in contents])

    vertex_client = mock.MagicMock()
    vertex_client.models.embed_content.side_effect = fake_vertex_embed
    with _fake_genai_module():
      vertex_res = vertex_v2_handler.request(['ab', 'cde'], vertex_client)
    self.assertEqual(vertex_calls, [['ab'], ['cde']])
    self.assertEqual(vertex_res, [[2.0], [3.0]])

    # Env fallback reaching a single-content Vertex model latches single-content
    # mode and sends un-nested [text] requests without retrying multi-item
    # batches on subsequent sub-batches.
    env_v2_handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-2-preview', max_batch_size=2)
    env_calls = []

    def fake_env_embed(*, model, contents, config=None):
      env_calls.append(contents)
      if len(contents) > 1:
        raise ValueError(
            'The embedContent API for this model only supports one content at '
            'a time.')
      return _make_embed_response([[float(len(contents[0]))]])

    env_client = mock.MagicMock()
    env_client.models.embed_content.side_effect = fake_env_embed
    with _fake_genai_module():
      env_res = env_v2_handler.request(['hi', 'four', 'six'], env_client)
    self.assertEqual(env_res, [[2.0], [4.0], [3.0]])
    self.assertEqual(env_calls, [[['hi'], ['four']], ['hi'], ['four'], ['six']])

    # Env fallback with client._api_client.vertexai=False validates Vertex-only
    # embed options before calling the API.
    env_dev_handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', mime_type='text/plain')
    env_dev_client = mock.MagicMock()
    env_dev_client._api_client.vertexai = False
    with _fake_genai_module():
      with self.assertRaisesRegex(ValueError, 'mime_type'):
        env_dev_handler.request(['hi'], env_dev_client)

    # Env fallback with live client reporting _api_client.vertexai=True uses
    # per-item step=1 proactively for MaaS / :embedContent models.
    maas_handler = _GeminiTextEmbeddingHandler(
        model_name='text-multilingual-embedding-maas', max_batch_size=10)
    maas_calls = []
    maas_client = mock.MagicMock()
    maas_client._api_client.vertexai = True
    maas_client.models.embed_content.side_effect = (
        lambda *, model, contents, config=None: (
            maas_calls.append(list(contents)),
            _make_embed_response([[float(len(t))] for t in contents]), )[1])
    with _fake_genai_module():
      maas_res = maas_handler.request(['ab', 'cde'], maas_client)
    self.assertEqual(maas_calls, [['ab'], ['cde']])
    self.assertEqual(maas_res, [[2.0], [3.0]])

  def test_request_validation_errors(self):
    handler = _GeminiTextEmbeddingHandler(
        model_name='gemini-embedding-001', api_key='k')
    fake_client = mock.MagicMock()

    self.assertEqual(handler.request([], fake_client), [])

    bad_batch: Any = ['ok', '']
    with self.assertRaisesRegex(ValueError, 'Expected non-empty string'):
      handler.request(bad_batch, fake_client)

    with _fake_genai_module():
      fake_client.models.embed_content.return_value = None
      with self.assertRaisesRegex(ValueError, 'None response'):
        handler.request(['a'], fake_client)

      fake_client.models.embed_content.return_value = _make_embed_response(
          [[1.0]])
      with self.assertRaisesRegex(ValueError, 'Expected 2 embeddings'):
        handler.request(['a', 'b'], fake_client)

      fake_client.models.embed_content.return_value = _make_embed_response(
          [None])
      with self.assertRaisesRegex(ValueError, 'values=None'):
        handler.request(['a'], fake_client)

      fake_client.models.embed_content.return_value = types.SimpleNamespace(
          embeddings=[None])
      with self.assertRaisesRegex(ValueError, 'values=None'):
        handler.request(['a'], fake_client)

      with self.assertRaisesRegex(ValueError, 'output_dimensionality must be'):
        handler.request(['a'],
                        fake_client,
                        inference_args={'output_dimensionality': -1})

  def test_retry_filter_behavior(self):
    with _block_google_genai():
      self.assertFalse(_retry_on_appropriate_gemini_error(RuntimeError('boom')))

    with _fake_genai_module() as (fake_genai, _):
      APIError = fake_genai.errors.APIError
      self.assertTrue(_retry_on_appropriate_gemini_error(APIError(408, {})))
      self.assertTrue(_retry_on_appropriate_gemini_error(APIError(429, {})))
      self.assertTrue(_retry_on_appropriate_gemini_error(APIError(503, {})))
      self.assertFalse(_retry_on_appropriate_gemini_error(APIError(400, {})))
      self.assertFalse(_retry_on_appropriate_gemini_error(APIError(None, {})))
      self.assertFalse(
          _retry_on_appropriate_gemini_error(
              APIError('RESOURCE_EXHAUSTED', {})))
      self.assertFalse(_retry_on_appropriate_gemini_error(ValueError('other')))
      if httpx is not None:
        self.assertTrue(
            _retry_on_appropriate_gemini_error(httpx.ReadTimeout('timed out')))


@unittest.skipIf(
    genai_errors is None or genai_types is None,
    'google-genai is not installed')
class GeminiRealSDKIntegrationTest(unittest.TestCase):
  def test_create_client_vertex_flex_merges_http_options_object(self):
    assert genai_types is not None
    custom_opts = genai_types.HttpOptions(
        headers={'X-Custom': '1'}, timeout=12345)
    handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True,
        http_options=custom_opts)
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    opts = mock_client_cls.call_args.kwargs['http_options']
    self.assertIsInstance(opts, genai_types.HttpOptions)
    self.assertEqual(opts.api_version, 'v1')
    self.assertEqual(opts.timeout, 12345)
    self.assertEqual(opts.headers['X-Custom'], '1')
    self.assertEqual(opts.headers['X-Vertex-AI-LLM-Request-Type'], 'flex')

  def test_create_client_vertex_flex_camel_case_alias_validates(self):
    assert genai_types is not None
    handler = _GeminiTextEmbeddingHandler(
        model_name='text-embedding-005',
        project='my-gcp-project',
        location='us-central1',
        use_vertex_flex_api=True,
        http_options={
            'api_version': None,
            'apiVersion': 'v1beta1',
            'headers': {
                'X-Vertex-AI-LLM-Request-Type': None
            },
        })
    with mock.patch('google.genai.Client') as mock_client_cls:
      handler.create_client()
    opts = mock_client_cls.call_args.kwargs['http_options']
    self.assertIsInstance(opts, genai_types.HttpOptions)
    self.assertEqual(opts.api_version, 'v1beta1')
    self.assertEqual(opts.headers['X-Vertex-AI-LLM-Request-Type'], 'flex')

  def test_artifacts_with_real_sdk_types_load_without_google_genai(self):
    assert genai_types is not None
    artifact_dir = tempfile.mkdtemp(prefix='gemini_sdk_artifacts_')
    try:
      embedder = GeminiTextEmbeddings(
          model_name='gemini-embedding-001',
          columns=['text'],
          project='my-gcp-project',
          location='us-central1',
          use_vertex_flex_api=True,
          http_options=genai_types.HttpOptions(
              base_url='https://example.com',
              base_url_resource_scope=genai_types.ResourceScope.COLLECTION,
              retry_options=genai_types.HttpRetryOptions(attempts=3),
              api_version='v1beta1',
              headers={'X-Custom': '1'},
              timeout=9000),
          inference_args={
              'http_options': genai_types.HttpOptions(timeout=4000),
              'config': genai_types.EmbedContentConfig(
                  task_type='RETRIEVAL_QUERY', output_dimensionality=128),
          })
      _ = (
          beam.Pipeline()
          | beam.Create([{
              'text': 'hello'
          }])
          | MLTransform(
              write_artifact_location=artifact_dir).with_transform(embedder))

      with _block_google_genai() as attempted_imports:
        read_transform = MLTransform(read_artifact_location=artifact_dir)
        read_pipeline = beam.Pipeline()
        _ = read_pipeline | beam.Create([{'text': 'world'}]) | read_transform
        restored_pipeline = _serialize_and_deserialize(read_pipeline)
        self.assertIsNotNone(restored_pipeline)
      self.assertEqual(attempted_imports, [])
    finally:
      shutil.rmtree(artifact_dir)

  def test_retry_filter(self):
    assert genai_errors is not None
    self.assertTrue(
        _retry_on_appropriate_gemini_error(
            genai_errors.APIError(408, {'error': {
                'message': 'timeout'
            }})))
    self.assertTrue(
        _retry_on_appropriate_gemini_error(
            genai_errors.APIError(429, {'error': {
                'message': 'rate limit'
            }})))
    self.assertTrue(
        _retry_on_appropriate_gemini_error(
            genai_errors.APIError(503, {'error': {
                'message': 'unavailable'
            }})))
    self.assertFalse(
        _retry_on_appropriate_gemini_error(
            genai_errors.APIError(400, {'error': {
                'message': 'bad request'
            }})))
    self.assertFalse(
        _retry_on_appropriate_gemini_error(
            genai_errors.APIError(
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
      with _fake_genai_module() as (fake_genai, _):
        fake_genai.Client.return_value = fake_client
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
        self.assertGreaterEqual(fake_genai.Client.call_count, 1)
        self.assertTrue(observed_env)
        self.assertTrue(all(v == 'configured' for v in observed_env))

        observed_env.clear()
        os.environ.pop('GEMINI_TEST_ENV_VAR', None)
        with TestPipeline() as p2:
          reloaded = (
              p2
              | 'CreateRead' >> beam.Create([{
                  'text': 'abc'
              }])
              | 'ReadTransform' >>
              MLTransform(read_artifact_location=self.artifact_location))
          assert_that(reloaded, equal_to([{'text': [3.0, 6.0]}]))
        self.assertTrue(observed_env)
        self.assertTrue(all(v == 'configured' for v in observed_env))

  def test_mltransform_multicolumn_sub_batches_by_max_batch_size(self):
    seen_call_sizes = []

    def fake_embed_content(*, model, contents, config=None):
      seen_call_sizes.append(len(contents))
      return _make_embed_response([[float(len(text))] for text in contents])

    fake_client = mock.MagicMock()
    fake_client.models.embed_content.side_effect = fake_embed_content

    embedder = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['title', 'body'],
        api_key='test-key',
        min_batch_size=2,
        max_batch_size=2)

    with _fake_genai_module() as (fake_genai, _):
      fake_genai.Client.return_value = fake_client
      with TestPipeline() as p:
        actual = (
            p
            | beam.Create([
                {
                    'title': 'ab', 'body': 'cdef'
                },
                {
                    'title': 'ghi', 'body': 'jklmn'
                },
            ])
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder))
        assert_that(
            actual,
            equal_to([
                {
                    'title': [2.0], 'body': [4.0]
                },
                {
                    'title': [3.0], 'body': [5.0]
                },
            ]))
    self.assertEqual(seen_call_sizes, [2, 2])

  def test_mltransform_with_exception_handling(self):
    fake_client = mock.MagicMock()
    fake_client.models.embed_content.side_effect = (
        lambda *, model, contents, config=None: _make_embed_response(
            [[float(len(text))] for text in contents]))

    embedder = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['text'],
        api_key='test-key',
        min_batch_size=1,
        max_batch_size=1)

    with _fake_genai_module() as (fake_genai, _):
      fake_genai.Client.return_value = fake_client
      with TestPipeline() as p:
        good, bad = (
            p
            | beam.Create([{'text': 'ok'}, {'text': ''}])
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder).with_exception_handling())
        assert_that(good, equal_to([{'text': [2.0]}]), label='AssertGood')
        assert_that(
            bad | beam.Map(lambda row: (row.element, row.transform_name)),
            equal_to([([{
                'text': ''
            }], 'GeminiTextEmbeddings')]),
            label='AssertBad')

  def test_importing_module_does_not_import_google_genai(self):
    spec = importlib.util.find_spec(gemini.__name__)
    assert spec is not None and spec.loader is not None
    with _block_google_genai() as attempted_imports:
      spec.loader.exec_module(importlib.util.module_from_spec(spec))
    self.assertEqual(attempted_imports, [])

  def test_job_submission_does_not_use_google_genai_or_api_key_secret(self):
    with mock.patch.object(GcpSecret, 'get_secret_bytes') as get_secret_bytes:
      with _block_google_genai() as attempted_imports:
        embedder = GeminiTextEmbeddings(
            model_name='gemini-embedding-001',
            columns=['text'],
            api_key_secret=_SECRET_NAME,
            output_dimensionality=256)
        pipeline = beam.Pipeline()
        _ = (
            pipeline
            | beam.Create([{
                'text': 'Hello, Beam!'
            }])
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder))
        _serialize_and_deserialize(pipeline)
    self.assertEqual(attempted_imports, [])
    get_secret_bytes.assert_not_called()

  def test_reading_artifacts_does_not_use_google_genai(self):
    embedder = GeminiTextEmbeddings(
        model_name='gemini-embedding-001',
        columns=['text'],
        api_key_secret=_SECRET_NAME)
    with _block_google_genai() as attempted_imports:
      _ = (
          beam.Pipeline()
          | beam.Create([{
              'text': 'Hello, Beam!'
          }])
          | MLTransform(write_artifact_location=self.artifact_location).
          with_transform(embedder))
      read_pipeline = beam.Pipeline()
      _ = (
          read_pipeline
          | beam.Create([{
              'text': 'Hello again!'
          }])
          | MLTransform(read_artifact_location=self.artifact_location))
      _serialize_and_deserialize(read_pipeline)
    self.assertEqual(attempted_imports, [])

  def test_import_error_message_helpful(self):
    with _block_google_genai():
      with self.assertRaisesRegex(ImportError, 'google-genai is required'):
        gemini._import_genai()


if __name__ == '__main__':
  unittest.main()
