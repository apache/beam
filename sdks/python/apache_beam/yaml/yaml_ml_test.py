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

import contextlib
import logging
import sys
import tempfile
import types
import unittest
from typing import Any
from typing import Optional
from unittest import mock

import apache_beam as beam
from apache_beam.testing import test_utils
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.typehints.schemas import typing_from_runner_api
from apache_beam.typehints.schemas import typing_to_runner_api
from apache_beam.utils.secret import GcpSecret
from apache_beam.yaml.yaml_transform import YamlTransform

try:
  # pylint: disable=wrong-import-order, wrong-import-position, unused-import
  from apache_beam.ml.transforms import tft
except ImportError:
  tft = None

TRAIN_DATA = [
    beam.Row(num=0, text='And God said, Let there be light,'),
    beam.Row(num=2, text='And there was light'),
    beam.Row(num=8, text='And God saw the light, that it was good'),
]

TEST_DATA = [
    beam.Row(num=6, text='And God divided the light from the darkness.'),
]


class _FakeOpenAI:
  """A stand-in for openai.OpenAI, which answers requests locally.

  The test pipelines are executed in this process, so the clients created by
  the workers, and the requests they send, are recorded here.
  """
  clients: list['_FakeOpenAI'] = []
  requests: list[dict[str, Any]] = []

  def __init__(self, **kwargs):
    self.kwargs = kwargs
    _FakeOpenAI.clients.append(self)
    self.chat = types.SimpleNamespace(
        completions=types.SimpleNamespace(create=self._create_chat_completion))
    self.embeddings = types.SimpleNamespace(create=self._create_embeddings)

  def _create_chat_completion(self, **kwargs):
    _FakeOpenAI.requests.append(kwargs)
    text = ' '.join(message['content'] for message in kwargs['messages'])
    message = types.SimpleNamespace(content=f'{kwargs["model"]}: {text}')
    return types.SimpleNamespace(
        choices=[types.SimpleNamespace(message=message)])

  def _create_embeddings(self, **kwargs):
    _FakeOpenAI.requests.append(kwargs)
    if kwargs.get('encoding_format') == 'base64':
      return types.SimpleNamespace(
          data=[
              types.SimpleNamespace(index=i, embedding='AAAAAA==')
              for i in range(len(kwargs['input']))
          ])
    return types.SimpleNamespace(
        data=[
            types.SimpleNamespace(index=i, embedding=[float(len(text)), 0.5])
            for i, text in enumerate(kwargs['input'])
        ])


@contextlib.contextmanager
def _fake_openai_module():
  """Replaces the openai module with a fake one, whose OpenAI is _FakeOpenAI."""
  _FakeOpenAI.clients = []
  _FakeOpenAI.requests = []
  fake_module = types.ModuleType('openai')
  fake_module.OpenAI = _FakeOpenAI
  # Also hides the real openai modules, if already imported, and restores them
  # afterwards.
  with test_utils.block_imports('openai'):
    sys.modules['openai'] = fake_module
    try:
      yield
    finally:
      del sys.modules['openai']


def _ml_options():
  return beam.options.pipeline_options.PipelineOptions(
      pickle_library='cloudpickle', yaml_experimental_features=['ML'])


@unittest.skipIf(tft is None, 'tensorflow_transform is not installed.')
class MLTransformTest(unittest.TestCase):
  def test_ml_transform(self):
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with tempfile.TemporaryDirectory() as tempdir:
      with beam.Pipeline(options=ml_opts) as p:
        elements = p | beam.Create(TRAIN_DATA)
        result = elements | YamlTransform(
            f'''
            type: MLTransform
            config:
              write_artifact_location: {tempdir}
              transforms:
                - type: ScaleTo01
                  config:
                    columns: [num]
                - type: ComputeAndApplyVocabulary
                  config:
                    columns: [text]
                    split_string_by_delimiter: ' ,.'
            ''')
        assert_that(
            # Why is this an array, not a scalar?
            result | beam.Map(lambda x: x.num[0]),
            equal_to([0, .25, 1]))
        assert_that(
            result | beam.Map(lambda x: set(x.text))
            | beam.CombineGlobally(lambda xs: set.union(*xs)),
            equal_to([set(range(13))]),
            label='CheckVocab')

      with beam.Pipeline(options=ml_opts) as p:
        elements = p | beam.Create(TEST_DATA)
        result = elements | YamlTransform(
            f'''
            type: MLTransform
            config:
              read_artifact_location: {tempdir}
            ''')
        assert_that(result | beam.Map(lambda x: x.num[0]), equal_to([.75]))
        assert_that(
            result | beam.Map(lambda x: len(set(x.text))),
            equal_to([5]),
            label='CheckVocab')

  def test_ml_transform_read_with_map_to_fields(self):
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with tempfile.TemporaryDirectory() as tempdir:
      # First, write the artifacts.
      with beam.Pipeline(options=ml_opts) as p:
        elements = p | beam.Create(TRAIN_DATA)
        _ = elements | YamlTransform(
            f'''
            type: MLTransform
            config:
              write_artifact_location: {tempdir}
              transforms:
                - type: ScaleTo01
                  config:
                    columns: [num]
                - type: ComputeAndApplyVocabulary
                  config:
                    columns: [text]
                    split_string_by_delimiter: ' ,.'
            ''')

      # Now, read the artifacts and use MapToFields.
      with beam.Pipeline(options=ml_opts) as p:
        elements = p | beam.Create(TEST_DATA)
        result = elements | YamlTransform(
            f'''
            type: chain
            transforms:
              - type: MLTransform
                config:
                  read_artifact_location: {tempdir}
              - type: MapToFields
                config:
                  language: python
                  fields:
                    num_scaled: "num[0]"
                    text_vocab: text
            ''')

        def check_row(row):
          assert row.num_scaled == 0.75
          assert len(set(row.text_vocab)) == 5
          return row.num_scaled

        assert_that(result | beam.Map(check_row), equal_to([0.75]))

  def test_sentence_transformer_embedding(self):
    SENTENCE_EMBEDDING_DIMENSION = 384
    DATA = [{
        'id': 1, 'log_message': "Error in module A"
    }, {
        'id': 2, 'log_message': "Warning in module B"
    }, {
        'id': 3, 'log_message': "Info in module C"
    }]
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with tempfile.TemporaryDirectory() as tempdir:
      with beam.Pipeline(options=ml_opts) as p:
        elements = p | beam.Create(DATA)
        result = elements | YamlTransform(
            f'''
            type: MLTransform
            config:
              write_artifact_location: {tempdir}
              transforms:
                - type: SentenceTransformerEmbeddings
                  config:
                    model_name: all-MiniLM-L6-v2
                    columns: [log_message]
            ''')

        # Perform a basic check to ensure that embeddings are generated
        # and that the dimension of those embeddings is correct.
        actual_output = result | beam.Map(lambda x: len(x['log_message']))
        assert_that(
            actual_output, equal_to([SENTENCE_EMBEDDING_DIMENSION] * len(DATA)))

  def test_sentence_transformer_embedding_with_beam_rows(self):
    SENTENCE_EMBEDDING_DIMENSION = 384
    DATA = [
        beam.Row(id=1, log_message="Error in module A"),
        beam.Row(id=2, log_message="Warning in module B"),
        beam.Row(id=3, log_message="Info in module C"),
    ]
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with tempfile.TemporaryDirectory() as tempdir:
      with beam.Pipeline(options=ml_opts) as p:
        elements = p | beam.Create(DATA)
        result = elements | YamlTransform(
            f'''
            type: MLTransform
            config:
              write_artifact_location: {tempdir}
              transforms:
                - type: SentenceTransformerEmbeddings
                  config:
                    model_name: all-MiniLM-L6-v2
                    columns: [log_message]
            ''')

        # Perform a basic check to ensure that embeddings are generated
        # and that the dimension of those embeddings is correct.
        actual_output = result | beam.Map(lambda x: len(x.log_message))
        assert_that(
            actual_output, equal_to([SENTENCE_EMBEDDING_DIMENSION] * len(DATA)))

  def test_ml_transform_outputs_schema(self):
    SENTENCE_EMBEDDING_DIMENSION = 384
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with tempfile.TemporaryDirectory() as tempdir:
      with beam.Pipeline(options=ml_opts) as p:
        result = p | YamlTransform(
            f'''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {{id: 1, log_message: "Error in module A"}}
                    - {{id: 2, log_message: "Warning in module B"}}
                    - {{id: 3, log_message: "Info in module C"}}
              - type: MLTransform
                config:
                  write_artifact_location: {tempdir}
                  transforms:
                    - type: SentenceTransformerEmbeddings
                      config:
                        model_name: all-MiniLM-L6-v2
                        columns: [log_message]
              - type: MapToFields
                config:
                  language: python
                  fields:
                    id: id
                    embedding: log_message
            ''')

        def check_row(row):
          assert isinstance(row.id, int)
          assert isinstance(row.embedding, list)
          assert len(row.embedding) == SENTENCE_EMBEDDING_DIMENSION
          return row.id

        assert_that(result | beam.Map(check_row), equal_to([1, 2, 3]))


class OpenAIModelHandlerTest(unittest.TestCase):
  def test_chat_completion(self):
    with _fake_openai_module(), mock.patch.object(
        GcpSecret, 'get_secret_bytes', return_value=b'sk-test\n'):
      with beam.Pipeline(options=_ml_options()) as p:
        result = p | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {id: 1, question: "What is Beam?"}
                    - {id: 2, question: "What is YAML?"}
              - type: RunInference
                config:
                  inference_args:
                    system: "Be brief."
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: chat_completion
                      model_name: gpt-4o-mini
                      api_key_secret: projects/my-project/secrets/openai-key
                      preprocess:
                        callable: 'lambda row: row.question'
            ''')
        # The inference is the text of the response, rather than the OpenAI
        # response object, so that later transforms and sinks can use it.
        self.assertIn(('inference', Optional[str]),
                      named_fields_from_element_type(result.element_type))
        assert_that(
            result | beam.Map(lambda row: (row.id, row.inference)),
            equal_to([
                (1, 'gpt-4o-mini: Be brief. What is Beam?'),
                (2, 'gpt-4o-mini: Be brief. What is YAML?'),
            ]))
    # The API key is read from the secret by the workers.
    self.assertTrue(_FakeOpenAI.clients)
    self.assertEqual(
        {client.kwargs['api_key']
         for client in _FakeOpenAI.clients}, {'sk-test'})

  def test_embedding(self):
    with _fake_openai_module(), mock.patch.object(
        GcpSecret, 'get_secret_bytes', return_value=b'sk-test'):
      with beam.Pipeline(options=_ml_options()) as p:
        result = p | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {text: "Hello"}
                    - {text: "Beam YAML"}
              - type: RunInference
                config:
                  inference_tag: embedding
                  inference_args:
                    dimensions: 2
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: embedding
                      model_name: text-embedding-3-small
                      api_key_secret: projects/my-project/secrets/key/versions/2
                      base_url: https://my-endpoint.example.com/v1
                      preprocess:
                        callable: 'lambda row: row.text'
            ''')
        # The embedding is an array of doubles in the schema.
        embedding_type = typing_from_runner_api(
            typing_to_runner_api(list[float]))
        self.assertIn(('embedding', embedding_type),
                      named_fields_from_element_type(result.element_type))
        assert_that(
            result | beam.Map(lambda row: (row.text, row.embedding)),
            equal_to([('Hello', [5.0, 0.5]), ('Beam YAML', [9.0, 0.5])]))
    self.assertEqual({(client.kwargs['api_key'], client.kwargs['base_url'])
                      for client in _FakeOpenAI.clients},
                     {('sk-test', 'https://my-endpoint.example.com/v1')})
    self.assertEqual({(request['model'], request['dimensions'])
                      for request in _FakeOpenAI.requests},
                     {('text-embedding-3-small', 2)})

  def test_postprocess(self):
    with _fake_openai_module():
      with beam.Pipeline(options=_ml_options()) as p:
        result = p | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {question: "What is Beam?"}
              - type: RunInference
                config:
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: chat_completion
                      model_name: gpt-4o-mini
                      preprocess:
                        callable: 'lambda row: row.question'
                      postprocess:
                        callable: |
                          def fn(result):
                            return result.inference.choices[0].message.content.upper()
            ''')
        # The output type of a custom postprocess function is not known.
        self.assertIn(('inference', Any),
                      named_fields_from_element_type(result.element_type))
        assert_that(
            result | beam.Map(lambda row: row.inference),
            equal_to(['GPT-4O-MINI: WHAT IS BEAM?']))
    # Without api_key_secret, the client uses the OPENAI_API_KEY environment
    # variable.
    self.assertTrue(_FakeOpenAI.clients)
    for client in _FakeOpenAI.clients:
      self.assertNotIn('api_key', client.kwargs)

  def test_base_url_without_api_key_secret(self):
    with _fake_openai_module():
      with beam.Pipeline(options=_ml_options()) as p:
        result = p | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {question: "What is Beam?"}
              - type: RunInference
                config:
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: chat_completion
                      model_name: my-model
                      base_url: http://my-vllm-server:8000/v1
                      preprocess:
                        callable: 'lambda row: row.question'
            ''')
        assert_that(
            result | beam.Map(lambda row: row.inference),
            equal_to(['my-model: What is Beam?']))
    # A placeholder API key is used for servers that do not require
    # authentication, as the OpenAI client requires an API key.
    self.assertTrue(_FakeOpenAI.clients)
    self.assertEqual({(client.kwargs['api_key'], client.kwargs['base_url'])
                      for client in _FakeOpenAI.clients},
                     {('EMPTY', 'http://my-vllm-server:8000/v1')})

  def test_empty_postprocess_uses_default(self):
    with _fake_openai_module():
      with beam.Pipeline(options=_ml_options()) as p:
        result = p | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {question: "What is Beam?"}
              - type: RunInference
                config:
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: chat_completion
                      model_name: gpt-4o-mini
                      preprocess:
                        callable: 'lambda row: row.question'
                      postprocess: {}
            ''')
        # An empty postprocess is treated as not set, so the default
        # postprocess function, and its output type, are used.
        self.assertIn(('inference', Optional[str]),
                      named_fields_from_element_type(result.element_type))
        assert_that(
            result | beam.Map(lambda row: row.inference),
            equal_to(['gpt-4o-mini: What is Beam?']))

  def test_embedding_encoded_as_string(self):
    with self.assertRaisesRegex(Exception, 'embedding encoded as a string'):
      with _fake_openai_module():
        with beam.Pipeline(options=_ml_options()) as p:
          _ = p | YamlTransform(
              '''
              type: chain
              transforms:
                - type: Create
                  config:
                    elements:
                      - {text: "Hello"}
                - type: RunInference
                  config:
                    inference_args:
                      encoding_format: base64
                    model_handler:
                      type: OpenAIModelHandler
                      config:
                        request_type: embedding
                        model_name: text-embedding-3-small
                        preprocess:
                          callable: 'lambda row: row.text'
              ''')

  def test_invalid_request_type(self):
    with self.assertRaisesRegex(ValueError,
                                "Invalid request_type 'completion'"):
      with beam.Pipeline(options=_ml_options()) as p:
        _ = p | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {question: "What is Beam?"}
              - type: RunInference
                config:
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: completion
                      model_name: gpt-4o-mini
                      preprocess:
                        callable: 'lambda row: row.question'
            ''')


class OpenAITextEmbeddingsTest(unittest.TestCase):
  def test_openai_text_embeddings(self):
    with tempfile.TemporaryDirectory() as tempdir:
      with _fake_openai_module(), mock.patch.object(
          GcpSecret, 'get_secret_bytes', return_value=b'sk-test'):
        with beam.Pipeline(options=_ml_options()) as p:
          result = p | YamlTransform(
              f'''
              type: chain
              transforms:
                - type: Create
                  config:
                    elements:
                      - {{id: 1, text: "Hello"}}
                      - {{id: 2, text: "Beam YAML"}}
                - type: MLTransform
                  config:
                    write_artifact_location: {tempdir}
                    transforms:
                      - type: OpenAITextEmbeddings
                        config:
                          model_name: text-embedding-3-small
                          columns: [text]
                          api_key_secret: projects/my-project/secrets/key
                          dimensions: 2
              ''')
          assert_that(
              result | beam.Map(lambda row: (row.id, row.text)),
              equal_to([(1, [5.0, 0.5]), (2, [9.0, 0.5])]))
    self.assertEqual(
        {client.kwargs['api_key']
         for client in _FakeOpenAI.clients}, {'sk-test'})
    # The dimensions are sent as an integer.
    self.assertTrue(_FakeOpenAI.requests)
    for request in _FakeOpenAI.requests:
      self.assertIs(type(request['dimensions']), int)
      self.assertEqual(request['dimensions'], 2)


class MLTransformJobSubmissionTest(unittest.TestCase):
  def test_sentence_transformer_embedding_does_not_use_sentence_transformers(
      self):
    # sentence-transformers should only be needed when executing the pipeline
    # (for example, on the workers), not for constructing and submitting it.
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with tempfile.TemporaryDirectory() as tempdir:
      with test_utils.block_imports(
          'sentence_transformers') as attempted_imports:
        pipeline = beam.Pipeline(options=ml_opts)
        _ = pipeline | YamlTransform(
            f'''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {{id: 1, log_message: "Error in module A"}}
              - type: MLTransform
                config:
                  write_artifact_location: {tempdir}
                  transforms:
                    - type: SentenceTransformerEmbeddings
                      config:
                        model_name: all-MiniLM-L6-v2
                        columns: [log_message]
            ''')
        # Serializes the pipeline, as done during job submission, and
        # deserializes it again. Deserializing fails if the pipeline references
        # (i.e. requires) a module that can't be imported.
        beam.Pipeline.from_runner_api(
            pipeline.to_runner_api(), pipeline.runner, pipeline.options)
    self.assertEqual(attempted_imports, [])

  def test_openai_text_embeddings_does_not_use_openai(self):
    # openai should only be needed when executing the pipeline (for example, on
    # the workers), not for constructing and submitting it. Similarly, the API
    # key secret should only be read by the workers.
    with tempfile.TemporaryDirectory() as tempdir:
      with mock.patch.object(GcpSecret, 'get_secret_bytes') as get_secret_bytes:
        with test_utils.block_imports('openai') as attempted_imports:
          pipeline = beam.Pipeline(options=_ml_options())
          _ = pipeline | YamlTransform(
              f'''
              type: chain
              transforms:
                - type: Create
                  config:
                    elements:
                      - {{id: 1, text: "Hello"}}
                - type: MLTransform
                  config:
                    write_artifact_location: {tempdir}
                    transforms:
                      - type: OpenAITextEmbeddings
                        config:
                          model_name: text-embedding-3-small
                          columns: [text]
                          api_key_secret: projects/my-project/secrets/key
              ''')
          # Serializes the pipeline, as done during job submission, and
          # deserializes it again. Deserializing fails if the pipeline
          # references (i.e. requires) a module that can't be imported.
          beam.Pipeline.from_runner_api(
              pipeline.to_runner_api(), pipeline.runner, pipeline.options)
    self.assertEqual(attempted_imports, [])
    get_secret_bytes.assert_not_called()


class RunInferenceJobSubmissionTest(unittest.TestCase):
  def test_huggingface_pipeline_model_handler_does_not_use_ml_frameworks(self):
    # tensorflow, torch and transformers should only be needed when executing
    # the pipeline (for example, on the workers), not for constructing and
    # submitting it.
    # Imports the YAML ML module before blocking imports, since importing it
    # loads all available MLTransform transforms, and some of these (e.g. the
    # TFT based ones) do require tensorflow.
    from apache_beam.yaml import yaml_ml  # pylint: disable=unused-import
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with test_utils.block_imports('tensorflow', 'torch',
                                  'transformers') as attempted_imports:
      pipeline = beam.Pipeline(options=ml_opts)
      _ = pipeline | YamlTransform(
          '''
          type: chain
          transforms:
            - type: Create
              config:
                elements:
                  - {text: "I love Apache Beam!"}
            - type: RunInference
              config:
                model_handler:
                  type: HuggingFacePipelineModelHandler
                  config:
                    task: text-classification
                    preprocess:
                      callable: 'lambda row: row.text'
          ''')
      # Serializes the pipeline, as done during job submission, and
      # deserializes it again. Deserializing fails if the pipeline references
      # (i.e. requires) a module that can't be imported.
      beam.Pipeline.from_runner_api(
          pipeline.to_runner_api(), pipeline.runner, pipeline.options)
    self.assertEqual(attempted_imports, [])

  def test_openai_model_handler_does_not_use_openai(self):
    # openai should only be needed when executing the pipeline (for example, on
    # the workers), not for constructing and submitting it. Similarly, the API
    # key secret should only be read by the workers.
    with mock.patch.object(GcpSecret, 'get_secret_bytes') as get_secret_bytes:
      with test_utils.block_imports('openai') as attempted_imports:
        pipeline = beam.Pipeline(options=_ml_options())
        _ = pipeline | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {question: "What is Apache Beam?"}
              - type: RunInference
                config:
                  model_handler:
                    type: OpenAIModelHandler
                    config:
                      request_type: chat_completion
                      model_name: gpt-4o-mini
                      api_key_secret: projects/my-project/secrets/openai-key
                      preprocess:
                        callable: 'lambda row: row.question'
            ''')
        # Serializes the pipeline, as done during job submission, and
        # deserializes it again. Deserializing fails if the pipeline references
        # (i.e. requires) a module that can't be imported.
        beam.Pipeline.from_runner_api(
            pipeline.to_runner_api(), pipeline.runner, pipeline.options)
    self.assertEqual(attempted_imports, [])
    get_secret_bytes.assert_not_called()


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
