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

  def test_declarative_providers_lazy_offline_graph_construction(self):
    from apache_beam.yaml import yaml_ml  # pylint: disable=unused-import
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with test_utils.block_imports(
        'tensorflow', 'torch', 'transformers',
        'google.cloud.aiplatform') as attempted_imports:
      pipeline = beam.Pipeline(options=ml_opts)
      _ = pipeline | YamlTransform(
          '''
          type: chain
          transforms:
            - type: Create
              config:
                elements:
                  - {comment_text: "I love Apache Beam!"}
            - type: RunInference
              name: HFInference
              config:
                provider: HuggingFacePipeline
                model_config:
                  task: text-classification
                  model: distilbert/distilbert-base-uncased-finetuned-sst-2-english
                  large_model: true
                input_field: comment_text
                output_field: sentiment
                flatten_predictions: true
                min_batch_size: 8
                max_batch_size: 64
            - type: RunInference
              name: VertexInference
              config:
                provider: VertexAI
                model_config:
                  endpoint_id: "1234567890"
                  project: my-gcp-project
                  location: us-central1
                input_field: comment_text
                output_field: vertex_pred
          ''')
      beam.Pipeline.from_runner_api(
          pipeline.to_runner_api(), pipeline.runner, pipeline.options)
    self.assertEqual(attempted_imports, [])

  def test_declarative_run_inference_flatten_predictions_and_schema(self):
    from apache_beam.typehints.row_type import RowTypeConstraint
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    inputs = [
        beam.Row(id=1, comment_text='Apache Beam is awesome'),
        beam.Row(id=2, comment_text='Bad experience'),
    ]
    with beam.Pipeline(options=ml_opts) as p:
      input_pcoll = p | beam.Create(inputs)
      res = input_pcoll | YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: |
                def infer(batch, model, args=None):
                  return [
                    {"label": "POSITIVE" if "awesome" in x else "NEGATIVE",
                     "score": 0.95 if "awesome" in x else 0.15}
                    for x in batch
                  ]
            input_field: comment_text
            output_field: sentiment
            flatten_predictions: true
            output_type:
              label: str
              score: float
          ''')
      self.assertEqual(
          res.element_type,
          RowTypeConstraint.from_fields([
              ('id', int),
              ('comment_text', str),
              ('sentiment_label', str),
              ('sentiment_score', float),
          ]),
      )
      assert_that(
          res,
          equal_to([
              beam.Row(
                  id=1,
                  comment_text='Apache Beam is awesome',
                  sentiment_label='POSITIVE',
                  sentiment_score=0.95),
              beam.Row(
                  id=2,
                  comment_text='Bad experience',
                  sentiment_label='NEGATIVE',
                  sentiment_score=0.15),
          ]),
      )

  def test_declarative_flatten_without_output_type_and_nested_row_coder(self):
    from apache_beam.typehints import typehints
    from apache_beam.typehints.row_type import RowTypeConstraint
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    inputs = [beam.Row(id=1, text='hello')]
    with beam.Pipeline(options=ml_opts) as p:
      input_pcoll = p | beam.Create(inputs)
      # Non-{label, score} dict with flatten_predictions=True and no output_type
      # falls back to Any instead of fabricating _label/_score fields.
      flat_custom = input_pcoll | 'FlatCustom' >> YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: 'lambda x: {"summary_text": x.upper()}'
            input_field: text
            output_field: summary
            flatten_predictions: true
          ''')
      self.assertEqual(flat_custom.element_type, typehints.Any)
      assert_that(
          flat_custom,
          equal_to([beam.Row(id=1, text='hello',
                             summary_summary_text='HELLO')]),
          label='CheckFlatCustom')

      # Scalar output with flatten_predictions=True and no output_type.
      flat_scalar = input_pcoll | 'FlatScalar' >> YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: 'lambda x, scale=2: len(x) * scale'
            input_field: text
            output_field: length
            flatten_predictions: true
          ''')
      assert_that(
          flat_scalar,
          equal_to([beam.Row(id=1, text='hello', length=10)]),
          label='CheckFlatScalar')

      # Nested Mapping output_type recursively converts nested dicts to Row
      # so RowCoder encodes without AttributeError.
      nested = input_pcoll | 'NestedRow' >> YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: 'lambda x: {"meta": {"score": float(len(x))}}'
            input_field: text
            output_field: pred
            output_type:
              meta:
                score: float
          ''')
      self.assertEqual(
          nested.element_type,
          RowTypeConstraint.from_fields([
              ('id', int),
              ('text', str),
              (
                  'pred',
                  RowTypeConstraint.from_fields([(
                      'meta', RowTypeConstraint.from_fields([('score', float)]))
                                                 ])),
          ]))
      assert_that(
          nested,
          equal_to([
              beam.Row(
                  id=1, text='hello', pred=beam.Row(meta=beam.Row(score=5.0)))
          ]),
          label='CheckNestedRow')

      # 1-element list outputs must NOT be unwrapped when flatten_predictions is
      # False and output_type is not a Mapping (e.g. NER / token classification).
      list_out = input_pcoll | 'ListOut' >> YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: 'lambda x: [{"entity": x}]'
            input_field: text
            output_field: entities
          ''')
      assert_that(
          list_out,
          equal_to([
              beam.Row(id=1, text='hello', entities=[beam.Row(entity='hello')])
          ]),
          label='CheckListPreserved')

  def test_declarative_run_inference_output_type_and_overwrite(self):
    from apache_beam.typehints.row_type import RowTypeConstraint
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    inputs = [
        beam.Row(id=1, text='hi', score=0.0),
        beam.Row(id=2, text='hello', score=0.0),
    ]
    with beam.Pipeline(options=ml_opts) as p:
      input_pcoll = p | beam.Create(inputs)
      res = input_pcoll | YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              load_model_fn: 'lambda: {"mult": 2.0}'
              inference_fn: |
                def infer(batch, model):
                  return [len(x) * model["mult"] for x in batch]
            input_field: text
            output_field: score
            output_type: float
          ''')
      self.assertEqual(
          res.element_type,
          RowTypeConstraint.from_fields([
              ('id', int),
              ('text', str),
              ('score', float),
          ]),
      )
      assert_that(
          res,
          equal_to([
              beam.Row(id=1, text='hi', score=4.0),
              beam.Row(id=2, text='hello', score=10.0),
          ]),
      )

  def test_declarative_run_inference_multi_input_and_custom_output_schema(self):
    from apache_beam.typehints.row_type import RowTypeConstraint
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    inputs = [beam.Row(a=2, b=3)]
    with beam.Pipeline(options=ml_opts) as p:
      input_pcoll = p | beam.Create(inputs)
      res = input_pcoll | YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: 'lambda x: {"sum": x["a"] + x["b"], "ok": True}'
            input_field: [a, b]
            output_field: pred
            flatten_predictions: true
            output_type:
              sum: int
              ok: bool
          ''')
      self.assertEqual(
          res.element_type,
          RowTypeConstraint.from_fields([
              ('a', int),
              ('b', int),
              ('pred_sum', int),
              ('pred_ok', bool),
          ]),
      )
      assert_that(res, equal_to([beam.Row(a=2, b=3, pred_sum=5, pred_ok=True)]))

  def test_declarative_run_inference_helpers_and_validation(self):
    from typing import Any

    from apache_beam.ml.inference.base import ModelHandler
    from apache_beam.ml.inference.base import PredictionResult
    from apache_beam.typehints.row_type import RowTypeConstraint
    from apache_beam.yaml import yaml_ml

    self.assertIs(yaml_ml._parse_type_spec(None), Any)
    self.assertIs(yaml_ml._parse_type_spec(int), int)
    self.assertIs(yaml_ml._parse_type_spec('string'), str)
    self.assertEqual(
        yaml_ml._parse_type_spec({
            'x': 'int', '__line__': 1, '__uuid__': 'u'
        }),
        RowTypeConstraint.from_fields([('x', int)]))

    class _ItemObj:
      def item(self):
        return 7

    class _ListObj:
      def tolist(self):
        return [1, 2]

    self.assertEqual(yaml_ml._to_python_scalar(_ItemObj()), 7)
    self.assertEqual(yaml_ml._to_python_scalar(_ListObj()), [1, 2])
    self.assertEqual(yaml_ml._to_python_scalar('raw'), 'raw')

    extract_one = yaml_ml._make_input_field_preprocess_fn('x')
    with self.assertRaises(KeyError):
      extract_one(beam.Row(y=1))
    with self.assertRaises(ValueError):
      extract_one(beam.Row(x=None))

    extract_many = yaml_ml._make_input_field_preprocess_fn(['x', 'y'])
    with self.assertRaises(KeyError):
      extract_many(beam.Row(x=1))
    with self.assertRaises(ValueError):
      extract_many(beam.Row(x=1, y=None))

    called = {}

    class _DummyHandler(ModelHandler):
      def load_model(self):
        return {'k': 1}

      def run_inference(self, batch, model, inference_args=None):
        return [PredictionResult(x, {'v': model['k']}) for x in batch]

      def set_environment_vars(self):
        called['env'] = True

      def get_metrics_namespace(self):
        return 'CustomNS'

      def get_num_bytes(self, batch):
        return len(batch) * 4

      def update_model_path(self, model_path=None):
        called['path'] = model_path

      def validate_inference_args(self, inference_args):
        called['args'] = inference_args

    # Real worker order: get_metrics_namespace() is called BEFORE
    # set_environment_vars() and load_model().
    lazy = yaml_ml._LazyYamlModelHandler(_DummyHandler)
    self.assertEqual(lazy.get_metrics_namespace(), 'CustomNS')
    lazy.set_environment_vars()
    self.assertTrue(called['env'])
    self.assertEqual(lazy.get_num_bytes([1, 2]), 8)
    lazy.update_model_path('gs://new')
    self.assertEqual(called['path'], 'gs://new')
    model = lazy.load_model()
    self.assertEqual(model, {'k': 1})
    preds = list(lazy.run_inference(['in'], model, {'a': 1}))
    self.assertEqual(called['args'], {'a': 1})
    self.assertEqual(preds[0].inference, {'v': 1})
    self.assertIsNone(lazy.__getstate__()['_underlying'])

    # Boundary input validations.
    with self.assertRaises(ValueError):
      yaml_ml._parse_type_spec('flaot')
    with self.assertRaises(ValueError):
      yaml_ml._make_input_field_preprocess_fn('')
    with self.assertRaises(ValueError):
      yaml_ml._make_input_field_preprocess_fn([])
    with self.assertRaises(ValueError):
      yaml_ml._make_input_field_preprocess_fn([''])

    with self.assertRaises(ValueError):
      yaml_ml.VertexAIModelHandlerJSONProvider.validate({})
    with self.assertRaises(ValueError):
      yaml_ml.VertexAIModelHandlerJSONProvider.validate({'endpoint_id': '1'})
    with self.assertRaises(ValueError):
      yaml_ml.VertexAIModelHandlerJSONProvider(
          endpoint_id='1', project='p', location='l', private=True)
    with self.assertRaises(ValueError):
      yaml_ml.HuggingFacePipelineModelHandlerProvider.validate({})
    with self.assertRaises(ValueError):
      yaml_ml.CustomModelHandlerProvider.validate({})
    with self.assertRaises(ValueError):
      yaml_ml.CustomModelHandlerProvider.validate({
          'callable': 'foo', 'inference_fn': 'lambda x: x'
      })
    with self.assertRaises(ValueError):
      yaml_ml.CustomModelHandlerProvider.validate({'path': 'a.py'})
    with self.assertRaises(ValueError):
      yaml_ml.CustomModelHandlerProvider.validate({
          'inference_fn': 'lambda x: x', 'model_kwargs': {
              'a': 1
          }
      })

    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])
    with self.assertRaisesRegex(ValueError, 'Cannot specify both'):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | beam.Create([beam.Row(x=1)])
            | yaml_ml.run_inference(
                provider='Custom',
                model_handler={
                    'type': 'Custom', 'config': {}
                }))
    with self.assertRaisesRegex(ValueError, 'non-empty'):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | beam.Create([beam.Row(x=1)])
            | yaml_ml.run_inference(
                provider='Custom',
                model_config={'inference_fn': 'lambda x: x'},
                input_field='x',
                inference_tag=None))
    with self.assertRaises(ValueError):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | beam.Create([beam.Row(x=1)])
            | yaml_ml.run_inference(
                model_handler={
                    'type': 'Custom', 'config': None
                }))

  def test_custom_provider_lazy_script_model_kwargs_and_large_model(self):
    import os
    from typing import Optional

    from apache_beam.typehints.row_type import RowTypeConstraint
    ml_opts = beam.options.pipeline_options.PipelineOptions(
        pickle_library='cloudpickle', yaml_experimental_features=['ML'])

    # Verify Custom provider defers worker-only module imports during graph
    # construction (path+name).
    with tempfile.TemporaryDirectory() as tempdir:
      script_path = os.path.join(tempdir, 'worker_handler.py')
      with open(script_path, 'w', encoding='utf-8') as f:
        f.write(
            'import nonexistent_worker_ml_pkg\n'
            'def build(scale=1):\n'
            '  return None\n')
      with test_utils.block_imports(
          'nonexistent_worker_ml_pkg') as attempted_imports:
        pipeline = beam.Pipeline(options=ml_opts)
        _ = pipeline | YamlTransform(
            f'''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {{x: 1}}
              - type: RunInference
                config:
                  provider: Custom
                  model_config:
                    path: '{script_path}'
                    name: build
                    model_kwargs:
                      scale: 3
                  input_field: x
                  output_field: y
            ''')
        beam.Pipeline.from_runner_api(
            pipeline.to_runner_api(), pipeline.runner, pipeline.options)
      self.assertEqual(attempted_imports, [])

      # End-to-end execution with path+name factory, model_kwargs, and
      # large_model=True with a non-weakrefable dict model.
      runnable_script = os.path.join(tempdir, 'runnable_handler.py')
      with open(runnable_script, 'w', encoding='utf-8') as f:
        f.write(
            'from apache_beam.ml.inference.base import ModelHandler\n'
            'class _ScaleHandler(ModelHandler):\n'
            '  def __init__(self, scale=1, large_model=False):\n'
            '    super().__init__(large_model=large_model)\n'
            '    self._scale = scale\n'
            '  def load_model(self):\n'
            '    return {"scale": self._scale}\n'
            '  def run_inference(self, batch, model, inference_args=None):\n'
            '    assert type(model).__name__ == "_AutoProxyWrapper", (\n'
            '        f"Expected MultiProcessShared proxy, got {type(model)}")\n'
            '    return [x * model.get("scale") for x in batch]\n'
            'def make_handler(scale=1, large_model=False):\n'
            '  return _ScaleHandler(scale=scale, large_model=large_model)\n')
      with beam.Pipeline(options=ml_opts) as p:
        res = (
            p
            | beam.Create([beam.Row(x=2), beam.Row(x=5)])
            | YamlTransform(
                f'''
                type: RunInference
                config:
                  provider: Custom
                  model_config:
                    path: '{runnable_script}'
                    name: make_handler
                    model_kwargs:
                      scale: 4
                  input_field: x
                  output_field: y
                  output_type: int
                  large_model: true
                '''))
        assert_that(
            res,
            equal_to([beam.Row(x=2, y=8), beam.Row(x=5, y=20)]),
            label='CheckLargeModelCustom')

      # OpenAI declarative provider with input_field preserves typed output
      # schema (Optional[str]) offline without importing openai.
      with test_utils.block_imports('openai') as attempted_openai:
        pipeline = beam.Pipeline(options=ml_opts)
        out = pipeline | YamlTransform(
            '''
            type: chain
            transforms:
              - type: Create
                config:
                  elements:
                    - {question: "What is Beam?"}
              - type: RunInference
                config:
                  provider: OpenAI
                  model_config:
                    request_type: chat_completion
                    model_name: gpt-4o-mini
                  input_field: question
                  output_field: answer
            ''')
        self.assertEqual(
            out.element_type,
            RowTypeConstraint.from_fields([
                ('question', str),
                ('answer', Optional[str]),
            ]))
        beam.Pipeline.from_runner_api(
            pipeline.to_runner_api(), pipeline.runner, pipeline.options)
      self.assertEqual(attempted_openai, [])

  def test_review_edge_cases_and_validations(self):
    from apache_beam.ml.inference.base import ModelHandler
    from apache_beam.yaml import yaml_ml
    ml_opts = _ml_options()

    # Overwriting a non-trailing input field must preserve field order.
    with beam.Pipeline(options=ml_opts) as p:
      in_pcoll = p | 'CreateOverwriteOrder' >> beam.Create([
          beam.Row(score=0.0, id=1, text='hello'),
      ])
      out = in_pcoll | YamlTransform(
          '''
          type: RunInference
          config:
            provider: Custom
            model_config:
              inference_fn: "lambda x: float(len(x))"
            input_field: text
            output_field: score
            output_type: float
          ''')
      self.assertEqual([name for name, _ in out.element_type._fields],
                       ['score', 'id', 'text'])
      assert_that(
          out,
          equal_to([beam.Row(score=5.0, id=1, text='hello')]),
          label='CheckOverwriteNonTrailingOrder')

    # Legacy model_handler mode with output_type unwraps PredictionResult.
    with beam.Pipeline(options=ml_opts) as p:
      in_pcoll = p | 'CreateLegacyOutType' >> beam.Create([
          beam.Row(text='hi'),
      ])
      out = in_pcoll | YamlTransform(
          '''
          type: RunInference
          config:
            model_handler:
              type: Custom
              config:
                inference_fn: "lambda x: x.upper()"
                input_field: text
            output_field: pred
            output_type: str
          ''')
      assert_that(
          out,
          equal_to([beam.Row(text='hi', pred='HI')]),
          label='CheckLegacyOutputTypeUnwrap')

    # _FunctionModelHandler dispatch with default parameters.
    def _batch_with_default(batch, model=None):
      return [f'{model}:{x}' for x in batch]

    def _per_elem_with_defaults(x, scale=2, bias=0):
      return len(x) * scale + bias

    fn_batch = yaml_ml._FunctionModelHandler(
        inference_fn=_batch_with_default, load_model_fn=lambda: 'M')
    self.assertEqual(
        list(fn_batch.run_inference(['a', 'b'], fn_batch.load_model())),
        ['M:a', 'M:b'])
    fn_elem = yaml_ml._FunctionModelHandler(
        inference_fn=_per_elem_with_defaults)
    self.assertEqual(
        list(
            fn_elem.run_inference(['a', 'bb'],
                                  None,
                                  inference_args={'unused': 1})), [2, 4])

    # _LazyYamlModelHandler honors its own large_model/model_copies, sets
    # env_vars before _handler_factory(), and forwards update_model_paths and
    # set_model_identifier properly.
    import os
    seen_env = {}
    calls = {}

    class _TrackingHandler(ModelHandler):
      def __init__(self):
        super().__init__()
        seen_env['val'] = os.environ.get('BEAM_YAML_LAZY_ENV_TEST')

      def load_model(self):
        return 'm'

      def run_inference(self, batch, model, inference_args=None):
        return list(batch)

      def update_model_paths(self, model, model_paths=None):
        calls['update_model_paths'] = (model, model_paths)

      def set_model_identifier(self, model_identifier):
        calls['model_id'] = model_identifier

    lazy_h = yaml_ml._LazyYamlModelHandler(
        _TrackingHandler,
        large_model=True,
        model_copies=3,
        env_vars={'BEAM_YAML_LAZY_ENV_TEST': 'ok'})
    self.assertTrue(lazy_h.share_model_across_processes())
    self.assertTrue(lazy_h.should_garbage_collect_on_timeout())
    self.assertEqual(lazy_h.model_copies(), 3)
    self.assertIsNone(lazy_h._underlying)
    self.assertTrue(lazy_h.should_spawn_model_process())
    self.assertEqual(seen_env.get('val'), 'ok')
    lazy_h.set_model_identifier('id-1')
    self.assertEqual(lazy_h._model_identifier, 'id-1')
    self.assertEqual(calls.get('model_id'), 'id-1')
    lazy_h.update_model_paths('m', model_paths='p')
    self.assertEqual(calls.get('update_model_paths'), ('m', 'p'))
    self.assertIsInstance(lazy_h.override_metrics(), bool)
    self.assertIsInstance(lazy_h.override_metrics(metrics_namespace='ns'), bool)
    os.environ.pop('BEAM_YAML_LAZY_ENV_TEST', None)

    # Underlying model_copies, explicit should_spawn_model_process /
    # should_garbage_collect_on_timeout overrides, and spawn state replay.
    replayed = {}

    class _OverrideHandler(ModelHandler):
      def __init__(self):
        super().__init__(model_copies=4)

      def load_model(self):
        return (self._model_identifier, replayed.get('path'))

      def run_inference(self, batch, model, inference_args=None):
        return list(batch)

      def should_spawn_model_process(self) -> bool:
        return False

      def should_garbage_collect_on_timeout(self) -> bool:
        return False

      def update_model_path(self, model_path=None):
        replayed['path'] = model_path

    lazy_ov = yaml_ml._LazyYamlModelHandler(_OverrideHandler, large_model=True)
    self.assertFalse(lazy_ov.should_spawn_model_process())
    self.assertFalse(lazy_ov.should_garbage_collect_on_timeout())
    self.assertEqual(lazy_ov.model_copies(), 4)
    lazy_ov.set_model_identifier('mid-42')
    lazy_ov.update_model_path('gs://updated')
    replayed.clear()
    # Simulate child process unpickling (_underlying reset to None).
    state = lazy_ov.__getstate__()
    lazy_child = yaml_ml._LazyYamlModelHandler.__new__(
        yaml_ml._LazyYamlModelHandler)
    lazy_child.__dict__.update(state)
    self.assertEqual(lazy_child.load_model(), ('mid-42', 'gs://updated'))

    # Custom factory without base-kwarg params must NOT fail when model_config
    # sets base ModelHandler kwargs (e.g. model_copies, env_vars).
    strict_custom = yaml_ml.CustomModelHandlerProvider(
        callable=lambda scale=1: _TrackingHandler(),
        model_kwargs={'scale': 2},
        model_copies=2,
        env_vars={'BEAM_YAML_CUSTOM_BASE_TEST': '1'},
        input_field='x')
    self.assertEqual(strict_custom.underlying_handler().model_copies(), 2)
    self.assertEqual(strict_custom.underlying_handler().load_model(), 'm')
    os.environ.pop('BEAM_YAML_CUSTOM_BASE_TEST', None)

    # _to_python_scalar preserves 1-D/N-D 1-element arrays; _convert_value
    # recursively converts beam.Row and NamedTuple fields.
    import typing

    import numpy as np

    class _ScoreTuple(typing.NamedTuple):
      score: object
      meta: object

    self.assertEqual(yaml_ml._to_python_scalar(np.array([0.95])), [0.95])
    self.assertEqual(yaml_ml._to_python_scalar(np.array([[0.95]])), [[0.95]])
    self.assertIsInstance(yaml_ml._to_python_scalar(np.float32(0.5)), float)
    conv_row = yaml_ml._convert_value(
        beam.Row(score=np.float32(0.5), meta={'k': np.int64(3)}))
    self.assertEqual(conv_row, beam.Row(score=0.5, meta=beam.Row(k=3)))
    self.assertIs(type(conv_row.score), float)
    self.assertIs(type(conv_row.meta.k), int)
    conv_nt = yaml_ml._convert_value(
        _ScoreTuple(score=np.float32(0.5), meta={'k': np.int64(3)}))
    self.assertEqual(conv_nt, _ScoreTuple(score=0.5, meta=beam.Row(k=3)))
    self.assertIs(type(conv_nt.score), float)

    # Custom factory forwards model_kwargs batching keys and large_model.
    custom_p = yaml_ml.CustomModelHandlerProvider(
        callable=lambda min_batch_size=1, large_model=False: _TrackingHandler(),
        model_kwargs={'min_batch_size': 4},
        input_field='x',
        large_model=True)
    self.assertEqual(
        custom_p.underlying_handler().batch_elements_kwargs(),
        {'min_batch_size': 4})
    self.assertTrue(
        custom_p.underlying_handler().share_model_across_processes())

    # Eager validation checks for Custom, VertexAI, OpenAI, flatten output_type,
    # and model_config without provider.
    with self.assertRaisesRegex(ValueError, 'Unexpected parameters'):
      yaml_ml.CustomModelHandlerProvider(
          inference_fn='lambda x: x', bogus_kwarg=1)
    with self.assertRaisesRegex(ValueError, 'must be a mapping'):
      yaml_ml.CustomModelHandlerProvider(
          callable='lambda: None', model_kwargs=['not', 'a', 'mapping'])
    with self.assertRaisesRegex(ValueError, "Invalid 'callable'"):
      yaml_ml.CustomModelHandlerProvider(callable={'bad': 'dict'})
    with self.assertRaisesRegex(ValueError, 'Unexpected keys'):
      yaml_ml.CustomModelHandlerProvider(
          inference_fn={
              'callable': 'lambda x: x', 'typo': 1
          })
    with self.assertRaisesRegex(ValueError, "Invalid 'callable'"):
      yaml_ml.CustomModelHandlerProvider(inference_fn={'callable': 123})
    with self.assertRaisesRegex(ValueError, "Cannot specify 'callable'"):
      yaml_ml.CustomModelHandlerProvider.validate({
          'callable': 'f', 'path': 'a.py', 'name': 'b'
      })
    with self.assertRaisesRegex(ValueError, 'large_model'):
      yaml_ml.VertexAIModelHandlerJSONProvider(
          endpoint_id='ep', project='proj', location='loc', large_model=True)
    with self.assertRaisesRegex(ValueError, 'Unsupported parameters'):
      yaml_ml.VertexAIModelHandlerJSONProvider(
          endpoint_id='ep', project='proj', location='loc', model_copies=2)
    with self.assertRaisesRegex(ValueError, 'Unsupported parameters'):
      yaml_ml.VertexAIModelHandlerJSONProvider(
          endpoint_id='ep', project='proj', location='loc', privat=True)
    with self.assertRaisesRegex(ValueError, 'Unsupported parameters'):
      yaml_ml.VertexAIModelHandlerJSONProvider(
          endpoint_id='ep', project='proj', location='loc', namespace='dup')
    # Explicit empty output_field must raise ValueError instead of falling back;
    # numeric output_field coerces cleanly to str.
    with self.assertRaisesRegex(ValueError, 'non-empty'):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | 'CreateEmptyOutField' >> beam.Create([beam.Row(x=1)])
            | yaml_ml.run_inference(
                provider='Custom',
                model_config={'inference_fn': 'lambda x: x'},
                input_field='x',
                output_field=''))
    with beam.Pipeline(options=ml_opts) as p:
      num_out = (
          p
          | 'CreateNumOutField' >>
          beam.Create([beam.Row(x=1)]).with_output_types(object)
          | yaml_ml.run_inference(
              provider='Custom',
              model_config={'inference_fn': 'lambda x: x + 1'},
              input_field='x',
              output_field=1))  # type: ignore[arg-type]
      assert_that(
          num_out,
          equal_to([beam.Row(**{
              'x': 1, '1': 2
          })]),
          label='CheckNumericOutputField')
    with self.assertRaisesRegex(ValueError, 'large_model'):
      yaml_ml.OpenAIModelHandlerProvider(
          model_name='gpt-4o-mini',
          request_type='chat_completion',
          input_field='text',
          large_model=True)
    with self.assertRaisesRegex(ValueError, 'must not be empty'):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | 'CreateEmptyMap' >> beam.Create([beam.Row(text='a')])
            | YamlTransform(
                '''
                type: RunInference
                config:
                  provider: Custom
                  model_config:
                    inference_fn: "lambda x: {'a': 1}"
                  input_field: text
                  flatten_predictions: true
                  output_type: {}
                '''))
    with self.assertRaisesRegex(ValueError, 'Unsupported output_type'):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | 'CreateBadFlatType' >> beam.Create([beam.Row(text='a')])
            | YamlTransform(
                '''
                type: RunInference
                config:
                  provider: Custom
                  model_config:
                    inference_fn: "lambda x: {'a': 1}"
                  input_field: text
                  flatten_predictions: true
                  output_type: flaot
                '''))
    with self.assertRaisesRegex(ValueError, 'model_config.*without.*provider'):
      with beam.Pipeline(options=ml_opts) as p:
        _ = (
            p
            | 'CreateBadModelCfg' >> beam.Create([beam.Row(text='a')])
            | YamlTransform(
                '''
                type: RunInference
                config:
                  model_handler:
                    type: Custom
                    config:
                      inference_fn: "lambda x: x"
                  model_config:
                    extra: 1
                '''))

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
