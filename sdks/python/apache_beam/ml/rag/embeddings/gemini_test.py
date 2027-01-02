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

"""Unit tests for apache_beam.ml.rag.embeddings.gemini.

These tests don't require google-genai to be installed.
"""

import contextlib
import importlib.util
import shutil
import sys
import tempfile
import types
import unittest
from typing import Any
from unittest import mock

import apache_beam as beam
from apache_beam.ml.rag.embeddings import gemini as rag_gemini
from apache_beam.ml.rag.embeddings.gemini import GeminiTextEmbeddings
from apache_beam.ml.rag.types import Chunk
from apache_beam.ml.rag.types import Content
from apache_beam.ml.rag.types import EmbeddableItem
from apache_beam.ml.rag.types import Embedding
from apache_beam.ml.transforms.base import EmbeddingTypeAdapter
from apache_beam.ml.transforms.base import MLTransform
from apache_beam.testing import test_utils
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to


def _custom_input_fn(batch):
  return [el['raw'] for el in batch]


def _custom_output_fn(batch, embs):
  return [{'raw': el['raw'], 'vec': vec} for el, vec in zip(batch, embs)]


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
  fake_errors: Any = types.ModuleType('google.genai.errors')
  fake_errors.APIError = type('APIError', (Exception, ), {})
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


class RAGGeminiTextEmbeddingsTest(unittest.TestCase):
  def setUp(self):
    self.artifact_location = tempfile.mkdtemp(prefix='rag_gemini_')

  def tearDown(self):
    shutil.rmtree(self.artifact_location)

  def test_default_model_and_validation(self):
    embedder = GeminiTextEmbeddings(api_key='k')
    self.assertEqual(embedder.model_name, 'gemini-embedding-001')

    with self.assertRaisesRegex(ValueError, 'project and location cannot'):
      GeminiTextEmbeddings(api_key='k', project='p', location='us-central1')

    with self.assertRaisesRegex(ValueError, 'output_dimensionality must be'):
      GeminiTextEmbeddings(api_key='k', output_dimensionality=-4)

    with self.assertRaisesRegex(ValueError, 'non-empty string'):
      GeminiTextEmbeddings(api_key='   ')

    with self.assertRaisesRegex(TypeError, 'columns is not supported'):
      GeminiTextEmbeddings(api_key='k', columns=['text'])

    with self.assertRaisesRegex(ValueError, 'only supported with Vertex'):
      GeminiTextEmbeddings(api_key='k', mime_type='text/plain')

  def test_rag_pipeline_with_exception_handling(self):
    items = [
        EmbeddableItem.from_text('alpha', id='c1', index=0),
        EmbeddableItem(id='c_bad', index=1, content=Content(text=None)),
    ]
    expected_good = [
        EmbeddableItem(
            id='c1',
            index=0,
            content=Content(text='alpha'),
            embedding=Embedding(dense_embedding=[5.0, 0.5])),
    ]
    fake_client = mock.MagicMock()
    fake_client.models.embed_content.side_effect = (
        lambda *, model, contents, config=None: _make_embed_response(
            [[float(len(t)), 0.5] for t in contents]))
    embedder = GeminiTextEmbeddings(
        api_key='k', min_batch_size=1, max_batch_size=1)

    with _fake_genai_module() as (fake_genai, _):
      fake_genai.Client.return_value = fake_client
      with TestPipeline() as p:
        good, bad = (
            p
            | beam.Create(items)
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder).with_exception_handling())
        assert_that(good, equal_to(expected_good), label='AssertGood')
        assert_that(
            bad | beam.Map(
                lambda row:
                ([item.id for item in row.element], row.transform_name)),
            equal_to([(['c_bad'], 'GeminiTextEmbeddings')]),
            label='AssertBad')

  def test_custom_type_adapter_pipeline(self):
    adapter = EmbeddingTypeAdapter(
        input_fn=_custom_input_fn, output_fn=_custom_output_fn)
    fake_client = mock.MagicMock()
    fake_client.models.embed_content.side_effect = (
        lambda *, model, contents, config=None: _make_embed_response(
            [[float(len(t))] for t in contents]))
    embedder = GeminiTextEmbeddings(api_key='k', type_adapter=adapter)

    with _fake_genai_module() as (fake_genai, _):
      fake_genai.Client.return_value = fake_client
      with TestPipeline() as p:
        out = (
            p
            | beam.Create([{
                'raw': 'hi'
            }, {
                'raw': 'beam'
            }])
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder))
        assert_that(
            out,
            equal_to([
                {
                    'raw': 'hi', 'vec': [2.0]
                },
                {
                    'raw': 'beam', 'vec': [4.0]
                },
            ]))

      with TestPipeline() as p2:
        reloaded = (
            p2
            | beam.Create([{
                'raw': 'abc'
            }])
            | MLTransform(read_artifact_location=self.artifact_location))
        assert_that(reloaded, equal_to([{'raw': 'abc', 'vec': [3.0]}]))

  def test_rag_pipeline_write_and_read_artifact(self):
    items = [
        Chunk(
            id='c1',
            index=0,
            content=Content(text='hello'),
            metadata={'source': 'a.txt'}),
        EmbeddableItem.from_text('second chunk text', id='c2', index=1),
    ]

    expected = [
        Chunk(
            id='c1',
            index=0,
            content=Content(text='hello'),
            metadata={'source': 'a.txt'},
            embedding=Embedding(dense_embedding=[5.0, 0.5])),
        EmbeddableItem(
            id='c2',
            index=1,
            content=Content(text='second chunk text'),
            metadata={},
            embedding=Embedding(dense_embedding=[17.0, 0.5])),
    ]

    def fake_embed_content(*, model, contents, config=None):
      self.assertEqual(model, 'gemini-embedding-001')
      self.assertEqual(config.task_type, 'RETRIEVAL_DOCUMENT')
      self.assertEqual(config.output_dimensionality, 2)
      return _make_embed_response([[float(len(t)), 0.5] for t in contents])

    fake_client = mock.MagicMock()
    fake_client.models.embed_content.side_effect = fake_embed_content

    embedder = GeminiTextEmbeddings(
        project='my-project',
        location='us-central1',
        use_vertex_flex_api=True,
        task_type='RETRIEVAL_DOCUMENT',
        output_dimensionality=2,
        min_batch_size=1,
        max_batch_size=4)

    with _fake_genai_module() as (fake_genai, _):
      fake_genai.Client.return_value = fake_client
      with TestPipeline() as p:
        out = (
            p
            | beam.Create(items)
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder))
        assert_that(out, equal_to(expected))

      client_kwargs = fake_genai.Client.call_args.kwargs
      self.assertTrue(client_kwargs['vertexai'])
      self.assertEqual(client_kwargs['project'], 'my-project')
      self.assertEqual(client_kwargs['location'], 'us-central1')
      self.assertEqual(client_kwargs['http_options'].api_version, 'v1')
      self.assertEqual(
          client_kwargs['http_options'].headers['X-Vertex-AI-LLM-Request-Type'],
          'flex')

      with TestPipeline() as p2:
        reloaded = (
            p2
            | beam.Create([EmbeddableItem.from_text('reloaded', id='c3')])
            | MLTransform(read_artifact_location=self.artifact_location))
        assert_that(
            reloaded,
            equal_to([
                EmbeddableItem(
                    id='c3',
                    content=Content(text='reloaded'),
                    embedding=Embedding(dense_embedding=[8.0, 0.5]))
            ]))

  def test_importing_module_does_not_import_google_genai(self):
    spec = importlib.util.find_spec(rag_gemini.__name__)
    assert spec is not None and spec.loader is not None
    with _block_google_genai() as attempted_imports:
      spec.loader.exec_module(importlib.util.module_from_spec(spec))
    self.assertEqual(attempted_imports, [])


if __name__ == '__main__':
  unittest.main()
