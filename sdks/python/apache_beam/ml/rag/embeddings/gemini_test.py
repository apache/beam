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

"""Unit tests for apache_beam.ml.rag.embeddings.gemini."""

import shutil
import tempfile
import types
import unittest
from unittest import mock

import pytest

import apache_beam as beam
from apache_beam.ml.rag.embeddings.gemini import GeminiTextEmbeddings
from apache_beam.ml.rag.types import Chunk
from apache_beam.ml.rag.types import Content
from apache_beam.ml.rag.types import EmbeddableItem
from apache_beam.ml.rag.types import Embedding
from apache_beam.ml.transforms.base import MLTransform
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to

pytest.importorskip('google.genai', reason='google-genai not installed')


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

  def test_rag_pipeline_write_and_read_artifact(self):
    items = [
        Chunk(
            id='c1',
            index=0,
            content=Content(text='hello gemini'),
            metadata={'source': 'a.txt'}),
        EmbeddableItem.from_text('second chunk', id='c2', index=1),
    ]

    expected = [
        Chunk(
            id='c1',
            index=0,
            content=Content(text='hello gemini'),
            metadata={'source': 'a.txt'},
            embedding=Embedding(dense_embedding=[12.0, 0.5])),
        EmbeddableItem(
            id='c2',
            index=1,
            content=Content(text='second chunk'),
            metadata={},
            embedding=Embedding(dense_embedding=[12.0, 0.5])),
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

    with mock.patch('google.genai.Client', return_value=fake_client):
      with TestPipeline() as p:
        out = (
            p
            | beam.Create(items)
            | MLTransform(write_artifact_location=self.artifact_location).
            with_transform(embedder))
        assert_that(out, equal_to(expected))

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


if __name__ == '__main__':
  unittest.main()
