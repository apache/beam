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

"""This module defines yaml wrappings for some ML transforms."""
import logging
import pkgutil
from collections.abc import Callable
from importlib import import_module
from typing import Any
from typing import Optional

import apache_beam as beam
from apache_beam.io.filesystems import FileSystems
from apache_beam.ml.inference import RunInference
from apache_beam.ml.inference.base import KeyedModelHandler
from apache_beam.typehints.row_type import RowTypeConstraint
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.utils import python_callable
from apache_beam.yaml import options
from apache_beam.yaml.yaml_utils import SafeLineLoader


def _list_submodules(package):
  """
  Lists all submodules within a given package.
  """
  submodules = []
  skip_modules = ['base', 'handlers', 'test', 'utils']
  for _, module_name, _ in pkgutil.walk_packages(
      package.__path__, package.__name__ + '.'):
    if any(skip_name in module_name for skip_name in skip_modules):
      continue
    submodules.append(module_name)
  return submodules


_transform_constructors = {}
try:
  from apache_beam.ml.transforms.base import MLTransform

  # Load all available ML Transform modules
  for module_name in _list_submodules(beam.ml.transforms):
    try:
      module = import_module(module_name)
      _transform_constructors |= module.__dict__
    except ImportError as e:
      logging.warning(
          'Could not load ML transform module %s: %s.  Please '
          'install the necessary module dependencies',
          module_name,
          e)
except ImportError:
  MLTransform = None  # type: ignore


class ModelHandlerProvider:
  handler_types: dict[str, Callable[..., "ModelHandlerProvider"]] = {}

  def __init__(
      self,
      handler,
      preprocess: Optional[dict[str, str]] = None,
      postprocess: Optional[dict[str, str]] = None):
    self._handler = handler
    self._preprocess_fn = self.parse_processing_transform(
        preprocess, 'preprocess') or self.default_preprocess_fn()
    self._postprocess_fn = self.parse_processing_transform(
        postprocess, 'postprocess') or self.default_postprocess_fn()

  def inference_output_type(self):
    return Any

  @staticmethod
  def parse_processing_transform(processing_transform, typ):
    def _parse_config(callable=None, path=None, name=None):
      if callable and (path or name):
        raise ValueError(
            f"Cannot specify 'callable' with 'path' and 'name' for {typ} "
            f"function.")
      if path and name:
        return python_callable.PythonCallableWithSource.load_from_script(
            FileSystems.open(path).read().decode(), name)
      elif callable:
        return python_callable.PythonCallableWithSource(callable)
      else:
        raise ValueError(
            f"Must specify one of 'callable' or 'path' and 'name' for {typ} "
            f"function.")

    if processing_transform:
      if isinstance(processing_transform, dict):
        return _parse_config(**processing_transform)
      else:
        raise ValueError("Invalid model_handler specification.")

  def underlying_handler(self):
    return self._handler

  @staticmethod
  def default_preprocess_fn():
    raise ValueError(
        'Model Handler does not implement a default preprocess '
        'method. Please define a preprocessing method using the '
        '\'preprocess\' tag. This is required in most cases because '
        'most models will have a different input shape, so the model '
        'cannot generalize how the input Row should be transformed. For '
        'an example preprocess method, see VertexAIModelHandlerJSONProvider')

  def _preprocess_fn_internal(self):
    return lambda row: (row, self._preprocess_fn(row))

  @staticmethod
  def default_postprocess_fn():
    return lambda x: x

  def _postprocess_fn_internal(self):
    return lambda result: (result[0], self._postprocess_fn(result[1]))

  @staticmethod
  def validate(model_handler_spec):
    raise NotImplementedError(type(ModelHandlerProvider))

  @classmethod
  def register_handler_type(cls, type_name):
    def apply(constructor):
      cls.handler_types[type_name] = constructor
      return constructor

    return apply

  @classmethod
  def create_handler(cls, model_handler_spec) -> "ModelHandlerProvider":
    typ = model_handler_spec['type']
    config = model_handler_spec['config']
    try:
      result = cls.handler_types[typ](**config)
      if not hasattr(result, 'to_json'):
        result.to_json = lambda: model_handler_spec
      return result
    except Exception as exn:
      raise ValueError(
          f'Unable to instantiate model handler of type {typ}. {exn}')


@ModelHandlerProvider.register_handler_type('VertexAIModelHandlerJSON')
class VertexAIModelHandlerJSONProvider(ModelHandlerProvider):
  def __init__(
      self,
      endpoint_id: str,
      project: str,
      location: str,
      preprocess: dict[str, str],
      postprocess: Optional[dict[str, str]] = None,
      experiment: Optional[str] = None,
      network: Optional[str] = None,
      private: bool = False,
      invoke_route: Optional[str] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None):
    """
    ModelHandler for Vertex AI.

    This Model Handler can be used with RunInference to load a model hosted
    on VertexAI. Every model that is hosted on VertexAI should have three
    distinct, required, parameters - `endpoint_id`, `project` and `location`.
    These parameters tell the Model Handler how to access the model's endpoint
    so that input data can be sent using an API request, and inferences can be
    received as a response.

    This Model Handler also requires a `preprocess` function to be defined.
    Preprocessing and Postprocessing are described in more detail in the
    RunInference docs:
    https://beam.apache.org/releases/yamldoc/current/#runinference

    Every model will have a unique input, but all requests should be
    JSON-formatted. For example, most language models such as Llama and Gemma
    expect a JSON with the key "prompt" (among other optional keys). In Python,
    JSON can be expressed as a dictionary.

    For example: ::

        - type: RunInference
          config:
            inference_tag: 'my_inference'
            model_handler:
              type: VertexAIModelHandlerJSON
              config:
                endpoint_id: 9876543210
                project: my-project
                location: us-east1
                preprocess:
                  callable: 'lambda x: {"prompt": x.prompt, "max_tokens": 50}'

    In the above example, which mimics a call to a Llama 3 model hosted on
    VertexAI, the preprocess function (in this case a lambda) takes in a Beam
    Row with a single field, "prompt", and maps it to a dict with the same
    field. It also specifies an optional parameter, "max_tokens", that tells the
    model the allowed token size (in this case input + output token size).

    Args:
      endpoint_id: the numerical ID of the Vertex AI endpoint to query.
      project: the GCP project name where the endpoint is deployed.
      location: the GCP location where the endpoint is deployed.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row before sending to the model to be
        loaded by this ModelHandler. This parameter is required by the
        `VertexAIModelHandlerJSON` ModelHandler.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row under the field name defined
        by the inference_tag.
      experiment: Experiment label to apply to the
        queries. See
        https://cloud.google.com/vertex-ai/docs/experiments/intro-vertex-ai-experiments
        for more information.
      network: The full name of the Compute Engine
        network the endpoint is deployed on; used for private
        endpoints. The network or subnetwork Dataflow pipeline
        option must be set and match this network for pipeline
        execution.
        Ex: "projects/12345/global/networks/myVPC"
      private: If the deployed Vertex AI endpoint is
        private, set to true. Requires a network to be provided
        as well.
      invoke_route: The custom route path to use when invoking
        endpoints with arbitrary prediction routes. When specified, uses
        `Endpoint.invoke()` instead of `Endpoint.predict()`. The route
        should start with a forward slash, e.g., "/predict/v1".
        See
        https://cloud.google.com/vertex-ai/docs/predictions/use-arbitrary-custom-routes
        for more information.
      min_batch_size: The minimum batch size to use when batching
        inputs.
      max_batch_size: The maximum batch size to use when batching
        inputs.
      max_batch_duration_secs: The maximum amount of time to buffer
        a batch before emitting; used in streaming contexts.
    """

    try:
      from apache_beam.ml.inference.vertex_ai_inference import VertexAIModelHandlerJSON
    except ImportError:
      raise ValueError(
          'Unable to import VertexAIModelHandlerJSON. Please '
          'install gcp dependencies: `pip install apache_beam[gcp]`')

    _handler = VertexAIModelHandlerJSON(
        endpoint_id=str(endpoint_id),
        project=project,
        location=location,
        experiment=experiment,
        network=network,
        private=private,
        invoke_route=invoke_route,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs)

    super().__init__(_handler, preprocess, postprocess)

  @staticmethod
  def validate(model_handler_spec):
    pass

  def inference_output_type(self):
    return RowTypeConstraint.from_fields([('example', Any), ('inference', Any),
                                          ('model_id', Optional[str])])


@ModelHandlerProvider.register_handler_type('HuggingFacePipelineModelHandler')
class HuggingFacePipelineModelHandlerProvider(ModelHandlerProvider):
  def __init__(
      self,
      task: Optional[str] = None,
      model: Optional[str] = None,
      preprocess: Optional[dict[str, str]] = None,
      postprocess: Optional[dict[str, str]] = None,
      device: Optional[Any] = None,
      inference_fn: Optional[dict[str, str]] = None,
      load_pipeline_args: Optional[dict[str, Any]] = None,
      **kwargs):
    """
    ModelHandler for Hugging Face Pipelines.

    This Model Handler can be used with RunInference to load a model using
    Hugging Face pipelines. Hugging Face pipelines provide a simple way to
    perform inference on various tasks (e.g. text classification, token
    classification, text generation).

    This Model Handler requires either a `task` or `model` to be specified.
    Preprocessing and Postprocessing are described in more detail in the
    RunInference docs:
    https://beam.apache.org/releases/yamldoc/current/#runinference

    For example: ::

        - type: RunInference
          config:
            model_handler:
              type: HuggingFacePipelineModelHandler
              config:
                task: text-classification
                model: distilbert-base-uncased-finetuned-sst-2-english
                preprocess:
                  callable: 'lambda x: x.text'

    Args:
      task: The task for the pipeline. See Hugging Face documentation for
        a list of supported tasks.
      model: The model name on Hugging Face hub or a path to a local directory.
        If the model already defines the task, no need to specify the task.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row before sending to the model to be
        loaded by this ModelHandler.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row.
      device: The device to run the pipeline on (e.g., 'cpu', 'cuda', 'cuda:0').
        Defaults to CPU.
      inference_fn: The custom inference function to use.
      load_pipeline_args: Extra arguments to pass to the Hugging Face pipeline
        loader (e.g. `transformers.pipeline`).
      **kwargs: Extra arguments to pass to the model handler.
    """
    try:
      from apache_beam.ml.inference.huggingface_inference import HuggingFacePipelineModelHandler
    except ImportError:
      raise ValueError(
          'Unable to import HuggingFacePipelineModelHandler. Please '
          'install transformers dependencies.')

    kwargs = {k: v for k, v in kwargs.items() if not k.startswith('_')}

    inference_fn_obj = self.parse_processing_transform(
        inference_fn, 'inference_fn') if inference_fn else None

    handler_kwargs = {}
    if inference_fn_obj:
      handler_kwargs['inference_fn'] = inference_fn_obj

    _handler = HuggingFacePipelineModelHandler(
        task=task,
        model=model,
        device=device,
        load_pipeline_args=load_pipeline_args,
        **handler_kwargs,
        **kwargs)

    super().__init__(_handler, preprocess, postprocess)

  @staticmethod
  def validate(config):
    if not config or (not config.get('task') and not config.get('model')):
      raise ValueError(
          "HuggingFacePipelineModelHandler requires either 'task' or "
          "'model' to be specified.")

  def inference_output_type(self):
    return Any


# The API key sent to OpenAI-compatible servers that do not require
# authentication, as the OpenAI client requires an API key to be set. This is
# the placeholder that vLLM's documentation uses.
_OPENAI_PLACEHOLDER_API_KEY = 'EMPTY'


def _openai_chat_completion_text(result) -> Optional[str]:
  """Returns the text of the first choice of a chat completion result.

  Only the first choice is returned, even if more than one is requested (e.g.
  using `n` in inference_args). The text is None if the response has no text
  content, e.g. for refusals or tool calls.
  """
  return result.inference.choices[0].message.content


def _openai_embedding_vector(result) -> list[float]:
  """Returns the embedding of an embedding result as a list of floats."""
  embedding = result.inference.embedding
  if isinstance(embedding, str):
    # E.g. with encoding_format: base64 in inference_args.
    raise ValueError(
        'OpenAIModelHandler received an embedding encoded as a string, but '
        'only embeddings encoded as lists of floats are supported. Remove '
        'encoding_format from inference_args, or set it to float, or use a '
        'postprocess function to decode the embedding.')
  return list(embedding)


@ModelHandlerProvider.register_handler_type('OpenAIModelHandler')
class OpenAIModelHandlerProvider(ModelHandlerProvider):
  # For each supported request type: the name of the openai_inference request
  # function to use, and the default postprocess function and its output type.
  _REQUEST_TYPES = {
      'chat_completion': (
          'chat_completion_from_string',
          _openai_chat_completion_text,
          Optional[str]),
      'embedding': (
          'embedding_from_string', _openai_embedding_vector, list[float]),
  }

  def __init__(
      self,
      model_name: str,
      request_type: str,
      preprocess: dict[str, str],
      postprocess: Optional[dict[str, str]] = None,
      api_key_secret: Optional[str] = None,
      base_url: Optional[str] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None):
    """
    ModelHandler for OpenAI models.

    This Model Handler can be used with RunInference to send requests to
    OpenAI models through the OpenAI API, or to models served by an
    OpenAI-compatible API (such as vLLM, Ollama or the Azure OpenAI v1 API)
    through `base_url`.

    The required `preprocess` function maps each input row to the text to
    send. The inference is the text of the response for `chat_completion`
    requests, or the embedding, as a list of floats, for `embedding`
    requests, so that later transforms and sinks can use it directly.

    For example: ::

        - type: RunInference
          config:
            inference_args:
              system: 'Answer in one sentence.'
            model_handler:
              type: OpenAIModelHandler
              config:
                request_type: chat_completion
                model_name: gpt-4o-mini
                api_key_secret: projects/my-project/secrets/openai-key
                preprocess:
                  callable: 'lambda row: row.question'

    The API key is read from Google Cloud Secret Manager by the workers when
    the pipeline is executed, so it is not included in the pipeline. The
    service account of the workers needs access to the secret, e.g. through
    the Secret Manager Secret Accessor role
    (roles/secretmanager.secretAccessor).

    The `inference_args` of RunInference are passed to the OpenAI API, e.g.
    `temperature` for chat completions, or `dimensions` for embeddings. For
    chat completions, `system` adds a system message to each request. Without
    a `postprocess` function, only the first choice of each chat completion
    is used (even if more are requested using `n`), and only embeddings
    encoded as floats (the default `encoding_format`) are supported.

    The `openai` package needs to be installed on the workers (for example,
    using the `requirements_file` pipeline option), but it is not needed for
    constructing and submitting the pipeline.

    Args:
      model_name: The model to send requests to, e.g. `gpt-4o-mini` for chat
        completions, or `text-embedding-3-small` for embeddings.
      request_type: The type of request to send for each input: either
        `chat_completion`, to send the text as a user message to the Chat
        Completions API, or `embedding`, to embed the text using the
        Embeddings API.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row to return the text (a string) to
        send to the model.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row under the field name defined
        by the inference_tag. The `inference` of the PredictionResult is the
        OpenAI response object: a ChatCompletion for `chat_completion`
        requests, or an Embedding for `embedding` requests. If not set, the
        inference is the text content of the first choice for
        `chat_completion` requests, which is null if the response has no
        text content (e.g. for refusals or tool calls), or the embedding (a
        list of floats) for `embedding` requests.
      api_key_secret: The Google Cloud Secret Manager secret version that
        contains the OpenAI API key, e.g.
        `projects/<project>/secrets/<secret>/versions/<version>`. For a
        secret without a version, e.g. `projects/<project>/secrets/<secret>`,
        the latest version is used. If neither `api_key_secret` nor
        `base_url` is set, the `OPENAI_API_KEY` environment variable of the
        workers is used.
      base_url: The base URL of an OpenAI-compatible API, e.g.
        `http://my-vllm-server:8000/v1`, or
        `https://<resource>.openai.azure.com/openai/v1/` for the Azure OpenAI
        v1 API. Defaults to the OpenAI API. If `base_url` is set without
        `api_key_secret`, the placeholder API key `EMPTY` is sent, for servers
        that do not require authentication.
      min_batch_size: The minimum batch size to use when batching inputs.
      max_batch_size: The maximum batch size to use when batching inputs.
        Defaults to 32 for `chat_completion` requests, which are sent
        concurrently, and to 2048 for `embedding` requests, the most inputs
        that the Embeddings API accepts in one request.
      max_batch_duration_secs: The maximum amount of time to buffer a batch
        before emitting; used in streaming contexts.
    """
    # openai_inference does not import openai, which is only needed by the
    # workers.
    from apache_beam.ml.inference import openai_inference

    if request_type not in self._REQUEST_TYPES:
      raise ValueError(
          f'Invalid request_type {request_type!r} for OpenAIModelHandler. '
          f'Supported request types are: {", ".join(self._REQUEST_TYPES)}.')
    request_fn_name, default_postprocess_fn, output_type = (
        self._REQUEST_TYPES[request_type])
    # Used by default_postprocess_fn(), which is called by
    # ModelHandlerProvider.__init__(), and by inference_output_type().
    self._default_postprocess_fn = default_postprocess_fn
    # Matches ModelHandlerProvider.__init__(), which uses the default
    # postprocess function if postprocess is not set or empty.
    self._output_type = output_type if not postprocess else Any

    # The OpenAI client requires an API key, which OpenAI-compatible servers
    # might not, so a placeholder is used for those.
    api_key = (
        _OPENAI_PLACEHOLDER_API_KEY
        if base_url is not None and api_key_secret is None else None)

    _handler = openai_inference.OpenAIModelHandler(
        model_name=model_name,
        request_fn=getattr(openai_inference, request_fn_name),
        api_key=api_key,
        api_key_secret=api_key_secret,
        base_url=base_url,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs)

    super().__init__(_handler, preprocess, postprocess)

  @staticmethod
  def validate(model_handler_spec):
    pass

  def default_postprocess_fn(self):
    # Returns plain values, rather than OpenAI response objects, that later
    # transforms and sinks can use.
    return self._default_postprocess_fn

  def inference_output_type(self):
    return self._output_type


def _gemini_response_text(result) -> Optional[str]:
  """Returns the text of a Gemini generate_content result.

  The text is None if the response has no text content, e.g. for safety blocks
  or responses containing only non-text parts.
  """
  return result.inference.text


@ModelHandlerProvider.register_handler_type('GeminiModelHandler')
class GeminiModelHandlerProvider(ModelHandlerProvider):
  def __init__(
      self,
      model_name: str,
      preprocess: dict[str, str],
      postprocess: Optional[dict[str, str]] = None,
      project: Optional[str] = None,
      location: Optional[str] = None,
      api_key_secret: Optional[str] = None,
      use_vertex_flex_api: bool = False,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None):
    """
    ModelHandler for Google Gemini models.

    This Model Handler can be used with RunInference to send text generation
    requests to Gemini models through either the Vertex AI API (using
    `project` and `location` with Application Default Credentials) or the
    Gemini Developer API (using `api_key_secret` from Google Cloud Secret
    Manager).

    The required `preprocess` function maps each input row to the prompt
    string to send. Without a `postprocess` function, the inference is the
    text of the Gemini response (`Optional[str]`), so that later transforms
    and sinks can use it directly.

    For example, using Vertex AI: ::

        - type: RunInference
          config:
            inference_args:
              config:
                system_instruction: 'Answer in one sentence.'
            model_handler:
              type: GeminiModelHandler
              config:
                model_name: gemini-2.5-flash
                project: my-project
                location: us-central1
                preprocess:
                  callable: 'lambda row: row.prompt'

    Or using the Gemini Developer API with a Secret Manager secret: ::

        - type: RunInference
          config:
            model_handler:
              type: GeminiModelHandler
              config:
                model_name: gemini-2.5-flash
                api_key_secret: projects/my-project/secrets/gemini-key
                preprocess:
                  callable: 'lambda row: row.prompt'

    When `api_key_secret` is set, the API key is read from Google Cloud Secret
    Manager by the workers when the pipeline is executed, so it is not
    included in the pipeline. The service account of the workers needs access
    to the secret, e.g. through the Secret Manager Secret Accessor role
    (roles/secretmanager.secretAccessor).

    The `inference_args` of RunInference are passed as keyword arguments to
    `client.models.generate_content`, e.g. `config` with fields such as
    `system_instruction` or `temperature`.

    The `google-genai` package needs to be installed on the workers (for
    example, using the `requirements_file` pipeline option), but it is not
    needed for constructing and submitting the pipeline.

    Args:
      model_name: The Gemini model to send requests to, e.g.
        `gemini-2.5-flash`.
      preprocess: A python callable, defined either inline, or using a file,
        that is invoked on the input row to return the prompt text (a string)
        to send to the model.
      postprocess: A python callable, defined either inline, or using a file,
        that is invoked on the PredictionResult output by the ModelHandler
        before parsing into the output Beam Row under the field name defined
        by the inference_tag. The `inference` of the PredictionResult is the
        Gemini `GenerateContentResponse` object. If not set, the inference is
        `response.text` (an `Optional[str]`, which is null if the response has
        no text content).
      project: The GCP project ID to use for Vertex AI requests. Must be
        provided together with `location`, and cannot be combined with
        `api_key_secret`.
      location: The GCP region to use for Vertex AI requests, e.g.
        `us-central1`. Must be provided together with `project`, and cannot be
        combined with `api_key_secret`.
      api_key_secret: The Google Cloud Secret Manager secret version that
        contains the Gemini Developer API key, e.g.
        `projects/<project>/secrets/<secret>/versions/<version>`. For a secret
        without a version, e.g. `projects/<project>/secrets/<secret>`, the
        latest version is used. Cannot be combined with `project`, `location`,
        or `use_vertex_flex_api`.
      use_vertex_flex_api: If true, use the Vertex AI Flex API for
        cost-effective, higher-latency batch workloads. Only applies to Vertex
        AI requests (`project` and `location`).
      min_batch_size: The minimum batch size to use when batching inputs.
      max_batch_size: The maximum batch size to use when batching inputs.
        Defaults to 32 requests sent concurrently per batch.
      max_batch_duration_secs: The maximum amount of time to buffer a batch
        before emitting; used in streaming contexts.
    """
    # gemini_inference does not import google.genai, which is only needed by
    # the workers.
    from apache_beam.ml.inference import gemini_inference

    if use_vertex_flex_api and api_key_secret is not None:
      raise ValueError(
          'use_vertex_flex_api cannot be combined with api_key_secret; '
          'it only applies to Vertex AI requests.')

    # Matches ModelHandlerProvider.__init__(), which uses the default
    # postprocess function if postprocess is not set or empty.
    self._output_type = Optional[str] if not postprocess else Any

    _handler = gemini_inference.GeminiModelHandler(
        model_name=model_name,
        request_fn=gemini_inference.generate_from_string,
        project=project,
        location=location,
        use_vertex_flex_api=use_vertex_flex_api,
        api_key_secret=api_key_secret,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        max_batch_duration_secs=max_batch_duration_secs)

    super().__init__(_handler, preprocess, postprocess)

  @staticmethod
  def validate(model_handler_spec):
    pass

  def default_postprocess_fn(self):
    # Returns plain text, rather than GenerateContentResponse objects, that
    # later transforms and sinks can use.
    return _gemini_response_text

  def inference_output_type(self):
    return self._output_type


@beam.ptransform.ptransform_fn
def run_inference(
    pcoll,
    model_handler: dict[str, Any],
    inference_tag: Optional[str] = 'inference',
    inference_args: Optional[dict[str, Any]] = None) -> beam.PCollection[beam.Row]:  # pylint: disable=line-too-long
  """
  A transform that takes the input rows, containing examples (or features), for
  use on an ML model. The transform then appends the inferences
  (or predictions) for those examples to the input row.

  A ModelHandler must be passed to the `model_handler` parameter. The
  ModelHandler is responsible for configuring how the ML model will be loaded
  and how input data will be passed to it. Every ModelHandler has a config tag,
  similar to how a transform is defined, where the parameters are defined.

  For example: ::

      - type: RunInference
        config:
          model_handler:
            type: ModelHandler
            config:
              param_1: arg1
              param_2: arg2
              ...

  By default, the RunInference transform will return the
  input row with a single field appended named by the `inference_tag` parameter
  ("inference" by default) that contains the inference directly returned by the
  underlying ModelHandler, after any optional postprocessing.

  For example, if the input had the following: ::

      Row(question="What is a car?")

  The output row would look like: ::

      Row(question="What is a car?", inference=...)

  where the `inference` tag can be overridden with the `inference_tag`
  parameter.

  However, if one specified the following transform config: ::

      - type: RunInference
        config:
          inference_tag: my_inference
          model_handler: ...

  The output row would look like: ::

      Row(question="What is a car?", my_inference=...)

  See more complete documentation on the underlying
  [RunInference](https://beam.apache.org/documentation/ml/inference-overview/)
  transform.

  ### Preprocessing input data

  In most cases, the model will be expecting data in a particular data format,
  whether it be a Python Dict, PyTorch tensor, etc. However, the outputs of all
  built-in Beam YAML transforms are Beam Rows. To allow for transforming
  the Beam Row into a data format the model recognizes, each ModelHandler is
  equipped with a `preprocessing` parameter for performing necessary data
  preprocessing. It is possible for a ModelHandler to define a default
  preprocessing function, but in most cases, one will need to be specified by
  the caller.

  For example, using `callable`: ::

      pipeline:
        type: chain

        transforms:
          - type: Create
            config:
              elements:
                - question: "What is a car?"
                - question: "Where is the Eiffel Tower located?"

          - type: RunInference
            config:
              model_handler:
                type: ModelHandler
                config:
                  param_1: arg1
                  param_2: arg2
                  preprocess:
                    callable: 'lambda row: {"prompt": row.question}'
                  ...

  In the above example, the Create transform generates a collection of two Beam
  Row elements, each with a single field - "question". The model, however,
  expects a Python Dict with a single key, "prompt". In this case, we can
  specify a simple Lambda function (alternatively could define a full function),
  to map the data.

  ### Postprocessing predictions

  It is also possible to define a postprocessing function to postprocess the
  data output by the ModelHandler. See the documentation for the ModelHandler
  you intend to use (list defined below under `model_handler` parameter doc).

  In many cases, before postprocessing, the object
  will be a
  [PredictionResult](https://beam.apache.org/releases/pydoc/BEAM_VERSION/apache_beam.ml.inference.base.html#apache_beam.ml.inference.base.PredictionResult). # pylint: disable=line-too-long
  This type behaves very similarly to a Beam Row and fields can be accessed
  using dot notation. However, make sure to check the docs for your ModelHandler
  to see which fields its PredictionResult contains or if it returns a
  different object altogether.

  For example: ::

      - type: RunInference
        config:
          model_handler:
            type: ModelHandler
            config:
              param_1: arg1
              param_2: arg2
              postprocess:
                callable: |
                  def fn(x: PredictionResult):
                    return beam.Row(x.example, x.inference, x.model_id)
              ...

  The above example demonstrates converting the original output data type (in
  this case it is PredictionResult), and converts to a Beam Row, which allows
  for easier mapping in a later transform.

  ### File-based pre/postprocessing functions

  For both preprocessing and postprocessing, it is also possible to specify a
  Python UDF (User-defined function) file that contains the function. This is
  possible by specifying the `path` to the file (local file or GCS path) and
  the `name` of the function in the file.

  For example: ::

      - type: RunInference
        config:
          model_handler:
            type: ModelHandler
            config:
              param_1: arg1
              param_2: arg2
              preprocess:
                path: gs://my-bucket/path/to/preprocess.py
                name: my_preprocess_fn
              postprocess:
                path: gs://my-bucket/path/to/postprocess.py
                name: my_postprocess_fn
              ...

  Args:
    model_handler: Specifies the parameters for the respective
          model_handler in a YAML/JSON format. To see the full set of
          handler_config parameters, see their corresponding doc pages:

            - [VertexAIModelHandlerJSON](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.VertexAIModelHandlerJSONProvider) # pylint: disable=line-too-long
            - [HuggingFacePipelineModelHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.HuggingFacePipelineModelHandlerProvider) # pylint: disable=line-too-long
            - [OpenAIModelHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.OpenAIModelHandlerProvider) # pylint: disable=line-too-long
            - [GeminiModelHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.yaml.yaml_ml.GeminiModelHandlerProvider) # pylint: disable=line-too-long
    inference_tag: The tag to use for the returned inference. Default is
      'inference'.
    inference_args: Extra arguments for models whose inference call requires
      extra parameters. Make sure to check the underlying ModelHandler docs to
      see which args are allowed.

  """

  options.YamlOptions.check_enabled(pcoll.pipeline, 'ML')

  if not isinstance(model_handler, dict):
    raise ValueError(
        'Invalid model_handler specification. Expected dict but was '
        f'{type(model_handler)}.')
  expected_model_handler_params = {'type', 'config'}
  given_model_handler_params = set(
      SafeLineLoader.strip_metadata(model_handler).keys())
  extra_params = given_model_handler_params - expected_model_handler_params
  if extra_params:
    raise ValueError(f'Unexpected parameters in model_handler: {extra_params}')
  missing_params = expected_model_handler_params - given_model_handler_params
  if missing_params:
    raise ValueError(f'Missing parameters in model_handler: {missing_params}')
  typ = model_handler['type']
  model_handler_provider_type = ModelHandlerProvider.handler_types.get(
      typ, None)
  if not model_handler_provider_type:
    raise NotImplementedError(f'Unknown model handler type: {typ}.')

  model_handler_provider = ModelHandlerProvider.create_handler(model_handler)
  model_handler_provider.validate(model_handler['config'])
  schema = RowTypeConstraint.from_fields(
      named_fields_from_element_type(pcoll.element_type) +
      [(str(inference_tag), model_handler_provider.inference_output_type())])

  return (
      pcoll | RunInference(
          model_handler=KeyedModelHandler(
              model_handler_provider.underlying_handler()).with_preprocess_fn(
                  model_handler_provider._preprocess_fn_internal()).
          with_postprocess_fn(
              model_handler_provider._postprocess_fn_internal()),
          inference_args=inference_args)
      | beam.Map(
          lambda row: beam.Row(
              **{
                  **row[0]._asdict(), str(inference_tag): row[1]
              })).with_output_types(schema))


def _config_to_obj(spec):
  if 'type' not in spec:
    raise ValueError(f"Missing type in ML transform spec {spec}")
  if 'config' not in spec:
    raise ValueError(f"Missing config in ML transform spec {spec}")
  constructor = _transform_constructors.get(spec['type'])
  if constructor is None:
    raise ValueError("Unknown ML transform type: %r" % spec['type'])
  return constructor(**spec['config'])


@beam.ptransform.ptransform_fn
def ml_transform(
    pcoll,
    write_artifact_location: Optional[str] = None,
    read_artifact_location: Optional[str] = None,
    transforms: Optional[list[Any]] = None):
  if MLTransform is None:
    raise ValueError(
        'No MLTransform found. Please install tensorflow-transform or '
        'sentence-transformers to use this transform.')
  options.YamlOptions.check_enabled(pcoll.pipeline, 'ML')
  result_ml_transform = MLTransform(
      write_artifact_location=write_artifact_location,
      read_artifact_location=read_artifact_location,
      transforms=[_config_to_obj(t) for t in transforms] if transforms else [])

  if transforms:
    embedding_transforms = [
        t for t in transforms if t.get('type', '').endswith('Embeddings')
    ]
    if embedding_transforms:
      from apache_beam.typehints import List
      try:
        if pcoll.element_type:
          columns_to_change = {
              col
              for t_spec in embedding_transforms
              for col in t_spec.get('config', {}).get('columns', [])
          }
          new_fields = named_fields_from_element_type(pcoll.element_type)
          final_fields = [
              (name, List[float] if name in columns_to_change else typ)
              for name, typ in new_fields
          ]
          output_schema = RowTypeConstraint.from_fields(final_fields)
          return pcoll | result_ml_transform.with_output_types(output_schema)
      except TypeError:
        # If we can't get a schema, just return the result.
        pass
  return pcoll | result_ml_transform


if MLTransform is not None:
  ml_transform.__doc__ = MLTransform.__doc__
