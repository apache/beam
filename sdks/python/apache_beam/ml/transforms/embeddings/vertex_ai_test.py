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

import inspect
import pickle
import types
import unittest
from unittest import mock

import pytest
from parameterized import parameterized

from apache_beam.ml.rag.types import EmbeddableItem

pytest.importorskip("vertexai", reason="Vertex AI dependencies not available")

# pylint: disable=wrong-import-position
from google.auth.credentials import AnonymousCredentials
from vertexai.vision_models import Image
from vertexai.vision_models import Video
from vertexai.vision_models import VideoSegmentConfig

from apache_beam.ml.transforms.base import EmbeddingsManager
from apache_beam.ml.transforms.base import EmbeddingTypeAdapter
from apache_beam.ml.transforms.embeddings import vertex_ai


class VertexAIMultiModalOutputFnTest(unittest.TestCase):
  def test_output_fn_does_not_modify_input(self):
    image = vertex_ai.VertexImage(image_content=Image(image_bytes=b'img'))
    video = vertex_ai.VertexVideo(
        video_content=Video(video_bytes=b'vid'), config=VideoSegmentConfig())
    text = EmbeddableItem.from_text('hello')
    item = {'image': image, 'video': video, 'text': text, 'id': 1}
    video_embeddings = ['video-embedding']
    response = types.SimpleNamespace(
        image_embedding=[0.1, 0.2],
        video_embeddings=video_embeddings,
        text_embedding=[0.3, 0.4])

    output = vertex_ai._multimodal_dict_output_fn(
        'image', 'video', 'text', [item], [response])

    self.assertEqual(len(output), 1)
    self.assertEqual(output[0]['image'].embedding, [0.1, 0.2])
    self.assertEqual(output[0]['video'].embeddings, video_embeddings)
    self.assertEqual(output[0]['text'].embedding.dense_embedding, [0.3, 0.4])
    self.assertEqual(output[0]['id'], 1)
    # The input element and its nested objects are unchanged.
    self.assertIs(item['image'], image)
    self.assertIs(item['video'], video)
    self.assertIs(item['text'], text)
    self.assertIsNone(image.embedding)
    self.assertIsNone(video.embeddings)
    self.assertIsNone(text.embedding)


class VertexAIHandlerClientConfigTest(unittest.TestCase):
  @parameterized.expand([
      (vertex_ai._VertexAITextEmbeddingHandler, 'TextEmbeddingModel'),
      (vertex_ai._VertexAIImageEmbeddingHandler, 'MultiModalEmbeddingModel'),
      (
          vertex_ai._VertexAIMultiModalEmbeddingHandler,
          'MultiModalEmbeddingModel'),
  ])
  def test_create_client_applies_settings_after_unpickling(
      self, handler_cls, model_cls_name):
    with mock.patch.object(vertex_ai.vertexai, 'init'):
      handler = handler_cls(
          model_name='model',
          project='my-project',
          location='europe-west4',
          credentials=AnonymousCredentials())
    # Simulates loading the handler on a remote worker.
    worker_handler = pickle.loads(pickle.dumps(handler))

    with mock.patch.object(vertex_ai.vertexai, 'init') as mock_init, \
        mock.patch.object(vertex_ai, model_cls_name) as mock_model_cls:
      client = worker_handler.create_client()

    mock_init.assert_called_once()
    kwargs = mock_init.call_args.kwargs
    self.assertEqual(kwargs['project'], 'my-project')
    self.assertEqual(kwargs['location'], 'europe-west4')
    self.assertIsInstance(kwargs['credentials'], AnonymousCredentials)
    mock_model_cls.from_pretrained.assert_called_once_with('model')
    self.assertIs(client, mock_model_cls.from_pretrained.return_value)


class VertexAIEmbeddingsManagerKwargsTest(unittest.TestCase):
  @parameterized.expand([
      (
          'text',
          lambda **kw: vertex_ai.VertexAITextEmbeddings(
              model_name='text-embedding-004', columns=['text'], **kw),
      ),
      (
          'image',
          lambda **kw: vertex_ai.VertexAIImageEmbeddings(
              model_name='multimodalembedding@001', columns=['image'], dimension
              =128, **kw),
      ),
      (
          'multimodal',
          lambda **kw: vertex_ai.VertexAIMultiModalEmbeddings(
              model_name='multimodalembedding@001', text_column='text',
              dimension=128, **kw),
      ),
  ])
  def test_embeddings_manager_options_do_not_break_model_handler(
      self, _name, make_config):
    with mock.patch.object(vertex_ai.vertexai, 'init'):
      config = make_config(
          min_batch_size=1,
          max_batch_size=3,
          large_model=True,
          load_model_args={'device': 'cpu'},
          inference_args={'auto_truncate': True},
          num_retries=2)
      handler = config.get_model_handler()
      ptransform = config.get_ptransform_for_processing()

    self.assertTrue(config.large_model)
    self.assertEqual(config.load_model_args, {'device': 'cpu'})
    self.assertEqual(handler.num_retries, 2)
    self.assertEqual(
        ptransform._model_handler.batch_elements_kwargs(), {
            'min_batch_size': 1, 'max_batch_size': 3
        })
    self.assertEqual(ptransform._inference_args, {'auto_truncate': True})

  def test_embeddings_manager_kwargs_in_sync_with_signature(self):
    sig_params = {
        name
        for name, param in inspect.signature(
            EmbeddingsManager.__init__).parameters.items()
        if param.kind != inspect.Parameter.VAR_KEYWORD and name != 'self'
    }
    expected = sig_params | {'inference_args'}
    self.assertEqual(vertex_ai._EMBEDDINGS_MANAGER_KWARGS, expected)

  @parameterized.expand([
      ('columns', {
          'columns': ['text']
      }),
      (
          'type_adapter',
          {
              'type_adapter': EmbeddingTypeAdapter(
                  input_fn=lambda batch: batch,
                  output_fn=lambda batch, emb: list(emb))
          },
      ),
  ])
  def test_remove_embeddings_manager_kwargs_preserves_handler_kwargs(
      self, _name, selector_kwarg):
    original = {
        **selector_kwarg,
        'load_model_args': {
            'device': 'cpu'
        },
        'min_batch_size': 2,
        'max_batch_size': 8,
        'large_model': True,
        'inference_args': {
            'auto_truncate': False
        },
        'num_retries': 3,
        'throttle_delay_secs': 5,
        'unknown_arg': 123,
    }
    original_copy = dict(original)
    filtered = vertex_ai._remove_embeddings_manager_kwargs(original)
    self.assertEqual(
        filtered, {
            'num_retries': 3, 'throttle_delay_secs': 5, 'unknown_arg': 123
        })
    # The helper must return a new dict without mutating the caller's kwargs.
    self.assertEqual(original, original_copy)

  def test_custom_type_adapter_is_not_forwarded_to_handler(self):
    adapter = EmbeddingTypeAdapter(
        input_fn=lambda batch: batch, output_fn=lambda batch, emb: list(emb))
    with mock.patch.object(vertex_ai.vertexai, 'init'):
      text_cfg = vertex_ai.VertexAITextEmbeddings(
          model_name='text-embedding-004', columns=None, type_adapter=adapter)
      self.assertIs(text_cfg.type_adapter, adapter)
      self.assertEqual(
          text_cfg.get_model_handler().model_name, 'text-embedding-004')

      img_cfg = vertex_ai.VertexAIImageEmbeddings(
          model_name='multimodalembedding@001',
          columns=None,
          dimension=128,
          type_adapter=adapter)
      self.assertIs(img_cfg.type_adapter, adapter)
      self.assertEqual(
          img_cfg.get_model_handler().model_name, 'multimodalembedding@001')

  def test_multimodal_rejects_columns_and_type_adapter(self):
    adapter = EmbeddingTypeAdapter(
        input_fn=lambda batch: batch, output_fn=lambda batch, emb: list(emb))
    with mock.patch.object(vertex_ai.vertexai, 'init'):
      with self.assertRaises(TypeError):
        vertex_ai.VertexAIMultiModalEmbeddings(
            model_name='multimodalembedding@001',
            text_column='text',
            dimension=128,
            columns=['text'])
      with self.assertRaises(TypeError):
        vertex_ai.VertexAIMultiModalEmbeddings(
            model_name='multimodalembedding@001',
            text_column='text',
            dimension=128,
            type_adapter=adapter)

  def test_unknown_kwarg_raises_in_get_model_handler(self):
    with mock.patch.object(vertex_ai.vertexai, 'init'):
      bad_cfg = vertex_ai.VertexAITextEmbeddings(
          model_name='text-embedding-004', columns=['text'], unknown_arg=123)
      with self.assertRaises(TypeError):
        bad_cfg.get_model_handler()


if __name__ == '__main__':
  unittest.main()
