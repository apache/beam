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

"""A ModelHandler for OpenAI models using the OpenAI Python SDK.

This module provides an integration between Apache Beam's RunInference
transform and OpenAI's API, enabling batch inference and embeddings in
Beam pipelines.

Example usage::

  import apache_beam as beam
  from apache_beam.ml.inference.base import RunInference
  from apache_beam.ml.inference.openai_inference import (
      OpenAIModelHandler,
      chat_completion_from_string,
  )

  # Basic text generation with chat completions
  model_handler = OpenAIModelHandler(
      model_name='gpt-4o-mini',
      api_key='your-api-key',
      request_fn=chat_completion_from_string,
  )

  # Reads the API key from Google Cloud Secret Manager when the client is
  # created on the workers, so that the key is not stored in the pipeline.
  model_handler = OpenAIModelHandler(
      model_name='gpt-4o-mini',
      api_key_secret='projects/my-project/secrets/openai-key/versions/latest',
      request_fn=chat_completion_from_string,
  )

  # With system prompt and structured output passed via inference_args
  inference_args = {
      'system': 'You are a helpful assistant that responds concisely.',
      'response_format': {
          'type': 'json_schema',
          'json_schema': {
              'name': 'answer_response',
              'schema': {
                  'type': 'object',
                  'properties': {
                      'answer': {'type': 'string'},
                      'confidence': {'type': 'number'},
                  },
                  'required': ['answer', 'confidence'],
                  'additionalProperties': False,
              },
              'strict': True,
          },
      },
  }

  with beam.Pipeline() as p:
    results = (
        p
        | beam.Create(['What is Apache Beam?', 'Explain MapReduce.'])
        | RunInference(model_handler, inference_args=inference_args)
    )
"""

# Support forward references
from __future__ import annotations

import logging
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from types import ModuleType
from typing import TYPE_CHECKING
from typing import Any
from typing import Optional
from typing import TypeVar
from typing import Union

from apache_beam.ml.inference import utils
from apache_beam.ml.inference.base import PredictionResult
from apache_beam.ml.inference.base import RemoteModelHandler
from apache_beam.ml.inference.base import _validate_batching_args
from apache_beam.utils.secret import Secret

# openai is intentionally not imported at module import time. It is only
# needed for sending requests when the pipeline is executed (for example, on
# the workers), and should not be required for constructing and submitting
# pipelines.
# Following import is kept for type checking, but not actually imported by
# Python during execution.
if TYPE_CHECKING:
  from openai import OpenAI

__all__ = [
    'OpenAIModelHandler',
    'chat_completion_from_string',
    'chat_completion_from_conversation',
    'embedding_from_string',
]

LOGGER = logging.getLogger("OpenAIModelHandler")

# Upper bound on the number of in-flight HTTP requests issued concurrently for
# a single batch by request functions that call per-item endpoints (e.g. chat
# completions). Bounds thread usage when adaptive batching produces large
# batches; use max_batch_size to further limit per-batch concurrency. Also the
# default max_batch_size for those functions: a failed request retries the
# whole batch, so a larger batch only adds work to repeat.
_MAX_CONCURRENT_REQUESTS_PER_BATCH = 32

# The most inputs the embeddings endpoint accepts in one request.
_MAX_INPUTS_PER_EMBEDDING_REQUEST = 2048

_InputT = TypeVar('_InputT')
_OutputT = TypeVar('_OutputT')


def _retry_on_appropriate_error(exception: Exception) -> bool:
  """Retry filter that returns True for retriable OpenAI API errors.

  Retries on HTTP 429 (rate limiting), HTTP 5xx (server errors), and
  connection / timeout errors.

  Args:
    exception: the exception encountered during the request/response loop.

  Returns:
    True if the exception is retriable (429, 5xx, or connection error),
    False otherwise.
  """
  try:
    from openai import APIConnectionError
    from openai import APIStatusError
  except ImportError:
    # OpenAI API errors can only be raised if openai is installed.
    return False
  if isinstance(exception, APIConnectionError):
    return True
  if isinstance(exception, APIStatusError):
    return exception.status_code == 429 or exception.status_code >= 500
  return False


def _import_openai() -> ModuleType:
  """Returns the openai module, importing it lazily."""
  try:
    import openai
  except ImportError as e:
    raise ImportError(
        'openai is required to send requests to OpenAI, e.g. for '
        'OpenAIModelHandler and OpenAITextEmbeddings. Please install it '
        'using `pip install openai` in the environment where the pipeline is '
        'executed (for example, on the workers).') from e
  return openai


def _parse_api_key_secret(
    api_key: Optional[str],
    api_key_secret: Optional[Union[str, Secret]]) -> Optional[Secret]:
  """Validates the API key arguments and returns the API key Secret, if any.

  The value of the secret is not fetched here, i.e. when constructing the
  pipeline, but by _get_api_key() when the client is created on the workers.
  """
  if api_key_secret is None:
    return None
  if api_key:
    raise ValueError('Only one of api_key and api_key_secret can be set.')
  return utils._parse_secret(api_key_secret, 'api_key_secret')


def _get_api_key(api_key: Optional[str],
                 api_key_secret: Optional[Secret]) -> Optional[str]:
  """Returns the API key, reading it from api_key_secret if that is set."""
  if api_key_secret is None:
    return api_key
  # Secret values often end with a newline, e.g. when created using
  # `echo $KEY | gcloud secrets create ...`, which is not part of the key.
  api_key = api_key_secret.get_str().strip()
  if not api_key:
    # Fails instead of creating a client without an API key, which would
    # either fail with a less clear authentication error or silently fall back
    # to the OPENAI_API_KEY environment variable.
    raise ValueError(
        'The API key read from api_key_secret is empty. Make sure that the '
        'secret version contains the OpenAI API key.')
  return api_key


def _fan_out(fn: Callable[[_InputT], _OutputT],
             items: Sequence[_InputT]) -> list[_OutputT]:
  """Applies fn to each item concurrently and returns results in input order.

  The synchronous OpenAI client is safe to share across threads (its
  underlying connection pool is guarded by thread locks), so per-item requests
  are dispatched on a bounded thread pool while reusing the client's pooled
  connections. If any request raises, pending requests are cancelled and the
  first exception (in input order) is propagated so Beam's retry logic can
  handle the batch.
  """
  if len(items) <= 1:
    return [fn(item) for item in items]
  executor = ThreadPoolExecutor(
      max_workers=min(len(items), _MAX_CONCURRENT_REQUESTS_PER_BATCH),
      thread_name_prefix='OpenAIModelHandler')
  try:
    return list(executor.map(fn, items))
  finally:
    executor.shutdown(wait=True, cancel_futures=True)


def chat_completion_from_string(
    model_name: str,
    batch: Sequence[str],
    client: OpenAI,
    inference_args: dict[str, Any]) -> list[Any]:
  """Request function that sends string prompts to OpenAI's Chat Completions API.

  The Chat Completions endpoint accepts a single conversation per HTTP
  request, so each string in the batch is sent as a separate user message
  request, dispatched concurrently. If a 'system' parameter is provided in
  inference_args, a system message is prepended. The results are returned as a
  list of ChatCompletion response objects matching the batch order.

  Args:
    model_name: the OpenAI model to use (e.g. 'gpt-4o', 'gpt-4o-mini').
    batch: the string prompts to send to OpenAI.
    client: the OpenAI client instance.
    inference_args: additional arguments passed to the chat.completions.create
      call (e.g. 'temperature', 'max_tokens', 'response_format', 'system').
  """
  inf_args = dict(inference_args)
  system = inf_args.pop('system', None)

  def _request(prompt: str) -> Any:
    messages: list[dict[str, Any]] = []
    if system is not None:
      messages.append({"role": "system", "content": system})
    messages.append({"role": "user", "content": prompt})
    return client.chat.completions.create(
        model=model_name, messages=messages, **inf_args)

  return _fan_out(_request, batch)


def chat_completion_from_conversation(
    model_name: str,
    batch: Sequence[list[dict[str, Any]]],
    client: OpenAI,
    inference_args: dict[str, Any]) -> list[Any]:
  """Request function that sends multi-turn conversations to OpenAI.

  Each element in the batch is a list of message dicts (e.g. with 'role' and
  'content' keys), representing a multi-turn conversation. Conversations are
  sent as separate requests, dispatched concurrently. If a 'system' parameter
  is provided in inference_args, a system message is prepended.

  Args:
    model_name: the OpenAI model to use.
    batch: a sequence of conversations (each a list of message dicts).
    client: the OpenAI client instance.
    inference_args: additional arguments passed to the chat.completions.create
      call.
  """
  inf_args = dict(inference_args)
  system = inf_args.pop('system', None)

  def _request(conversation: list[dict[str, Any]]) -> Any:
    messages: list[dict[str, Any]] = []
    if system is not None:
      messages.append({"role": "system", "content": system})
    messages.extend(conversation)
    return client.chat.completions.create(
        model=model_name, messages=messages, **inf_args)

  return _fan_out(_request, batch)


def embedding_from_string(
    model_name: str,
    batch: Sequence[str],
    client: OpenAI,
    inference_args: dict[str, Any]) -> list[Any]:
  """Request function that sends string inputs to OpenAI's Embeddings API.

  The Embeddings endpoint natively accepts a list of inputs, so the entire
  batch is sent in a single request to ``client.embeddings.create``. The
  returned embeddings are sorted by their index to guarantee ordering matches
  the batch.

  Args:
    model_name: the OpenAI embedding model to use (e.g. 'text-embedding-3-small').
    batch: the string inputs to embed.
    client: the OpenAI client instance.
    inference_args: additional arguments passed to the embeddings.create call
      (e.g. 'dimensions', 'encoding_format').

  Returns:
    A list of Embedding objects matching the batch order.
  """
  inf_args = dict(inference_args)
  response = client.embeddings.create(
      model=model_name, input=list(batch), **inf_args)
  return sorted(response.data, key=lambda x: x.index)


# Unlike annotations, generic base class arguments are evaluated when the class
# is defined, so the OpenAI type is quoted (as a forward reference) to avoid
# importing openai. Type checkers resolve it via the TYPE_CHECKING import.
class OpenAIModelHandler(RemoteModelHandler[Any, PredictionResult, 'OpenAI']):
  def __init__(
      self,
      model_name: str,
      request_fn: Callable[[str, Sequence[Any], OpenAI, dict[str, Any]], Any],
      api_key: Optional[str] = None,
      *,
      api_key_secret: Optional[Union[str, Secret]] = None,
      organization: Optional[str] = None,
      project: Optional[str] = None,
      base_url: Optional[str] = None,
      client_args: Optional[dict[str, Any]] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      max_batch_duration_secs: Optional[int] = None,
      max_batch_weight: Optional[int] = None,
      element_size_fn: Optional[Callable[[Any], int]] = None,
      batch_length_fn: Optional[Callable[[Any], int]] = None,
      batch_bucket_boundaries: Optional[list[int]] = None,
      **kwargs):
    """Implementation of the ModelHandler interface for OpenAI models.

    **NOTE:** This API and its implementation are under development and
    do not provide backward compatibility guarantees.

    This handler connects to the OpenAI API using the OpenAI Python SDK
    to run inference using models such as GPT-4o, GPT-4o-mini, or embedding
    models. It supports chat completions from string prompts or multi-turn
    conversations (with each batch's per-item requests dispatched
    concurrently), natively batched embeddings, system prompts, structured
    outputs, and custom OpenAI-compatible endpoints via `base_url`.

    A single thread-safe ``OpenAI`` client is created per worker process and
    shared across bundle-processing threads, so pooled HTTP connections are
    reused across batches.

    The ``openai`` package is only needed where the pipeline is executed (for
    example, on the workers), not for constructing and submitting the
    pipeline.

    Args:
      model_name: the OpenAI model to send requests to (e.g.
        'gpt-4o', 'gpt-4o-mini', 'text-embedding-3-small').
      request_fn: the function to use to send requests. Should take the
        model name, batch, client, and inference_args and return the
        responses from OpenAI. Built-in options are chat_completion_from_string,
        chat_completion_from_conversation, and embedding_from_string.
      api_key: the OpenAI API key. The key is serialized with the pipeline;
        use api_key_secret to avoid that. If neither api_key nor
        api_key_secret is provided, the client will look for the
        OPENAI_API_KEY environment variable.
      api_key_secret: optional secret that contains the OpenAI API key. The
        key is read from the secret when the client is created on the
        workers, so it is not stored in the pipeline. This can be the
        resource name of a Google Cloud Secret Manager secret version (e.g.
        'projects/<project>/secrets/<secret>/versions/<version>'), or of a
        secret to use its latest version (e.g.
        'projects/<project>/secrets/<secret>'). The service account of the
        workers needs access to the secret, e.g. through the Secret Manager
        Secret Accessor role (roles/secretmanager.secretAccessor). A Beam
        secret string (e.g. 'type:GcpSecret;version_name:...') or an
        apache_beam.utils.secret.Secret is also accepted. Cannot be combined
        with api_key.
      organization: optional OpenAI organization ID. If not provided,
        the client will look for the OPENAI_ORG_ID environment variable.
      project: optional OpenAI project ID. If not provided, the client
        will look for the OPENAI_PROJECT_ID environment variable.
      base_url: optional base URL for the API requests. This can be used
        to target OpenAI-compatible servers (such as vLLM, Ollama, or
        Azure OpenAI endpoints).
      client_args: optional dictionary of additional keyword arguments
        passed when instantiating the OpenAI client (e.g. timeout,
        default_headers).
      min_batch_size: optional. the minimum batch size to use when
        batching inputs.
      max_batch_size: optional. the maximum batch size to use when
        batching inputs. Defaults to 2048 with embedding_from_string, the
        most inputs the API accepts in one request, and to 32 with the other
        built-in request functions. There is no default when element_size_fn
        is set without max_batch_weight, or with a custom request_fn: set it
        to the largest batch the function can send.
      max_batch_duration_secs: optional. the maximum amount of time to
        buffer a batch before emitting; used in streaming contexts.
      max_batch_weight: the maximum total weight of a batch. Cannot be
        combined with batch_length_fn or batch_bucket_boundaries.
      element_size_fn: a function that returns the size (weight) of an element.
      batch_length_fn: a callable that returns the length of an element for
        length-aware batching. Cannot be used together with max_batch_weight.
      batch_bucket_boundaries: a sorted list of positive boundary values for
        length-aware batching buckets. Cannot be used together with
        max_batch_weight.
      **kwargs: 'env_vars' can be used to set environment variables before
        creating the client. Other arguments are passed to RemoteModelHandler
        (e.g. num_retries, throttle_delay_secs, rate_limiter).
    """
    _validate_batching_args(
        max_batch_weight=max_batch_weight,
        element_size_fn=element_size_fn,
        batch_length_fn=batch_length_fn,
        batch_bucket_boundaries=batch_bucket_boundaries)
    self._batching_kwargs = {}
    self._env_vars = kwargs.pop('env_vars', {})
    if min_batch_size is not None:
      self._batching_kwargs["min_batch_size"] = min_batch_size
    # With element_size_fn and no max_batch_weight, BatchElements counts
    # max_batch_size in element_size_fn units (e.g. characters), not prompts,
    # so the default number of prompts does not apply.
    sized_by_element_size_fn = (
        element_size_fn is not None and max_batch_weight is None)
    # A custom request_fn may send the whole batch in one request.
    custom_request_fn = request_fn not in (
        chat_completion_from_string,
        chat_completion_from_conversation,
        embedding_from_string)
    skip_default = sized_by_element_size_fn or custom_request_fn
    if max_batch_size is None and not skip_default:
      max_batch_size = max(
          min_batch_size or 0,
          _MAX_INPUTS_PER_EMBEDDING_REQUEST if request_fn
          is embedding_from_string else _MAX_CONCURRENT_REQUESTS_PER_BATCH)
    if max_batch_size is not None:
      self._batching_kwargs["max_batch_size"] = max_batch_size
    if max_batch_duration_secs is not None:
      self._batching_kwargs["max_batch_duration_secs"] = max_batch_duration_secs
    if max_batch_weight is not None:
      self._batching_kwargs["max_batch_weight"] = max_batch_weight
    if element_size_fn is not None:
      self._batching_kwargs['element_size_fn'] = element_size_fn
    if batch_length_fn is not None:
      self._batching_kwargs['length_fn'] = batch_length_fn
    if batch_bucket_boundaries is not None:
      self._batching_kwargs['bucket_boundaries'] = batch_bucket_boundaries

    self.model_name = model_name
    self.request_fn = request_fn
    self.api_key = api_key
    self.api_key_secret = _parse_api_key_secret(api_key, api_key_secret)
    self.organization = organization
    self.project = project
    self.base_url = base_url
    self.client_args = client_args

    retry_filter = kwargs.pop('retry_filter', _retry_on_appropriate_error)

    super().__init__(
        namespace='OpenAIModelHandler', retry_filter=retry_filter, **kwargs)

  def batch_elements_kwargs(self):
    return self._batching_kwargs

  def create_client(self) -> OpenAI:
    """Creates the OpenAI client used to send requests.

    Sets ``max_retries=0`` by default so that Apache Beam's
    ``RemoteModelHandler`` retry and client-side throttling mechanics are the
    sole retry layer. If api_key, organization, project, base_url, or
    client_args were provided at construction time, they are passed to the
    OpenAI constructor. If api_key_secret was provided, the API key is read
    from the secret here, i.e. on the workers. Otherwise, the client falls
    back to standard environment variables (OPENAI_API_KEY, OPENAI_ORG_ID,
    etc.).
    """
    openai = _import_openai()
    params: dict[str, Any] = {'max_retries': 0}
    api_key = _get_api_key(self.api_key, self.api_key_secret)
    if api_key is not None:
      params['api_key'] = api_key
    if self.organization is not None:
      params['organization'] = self.organization
    if self.project is not None:
      params['project'] = self.project
    if self.base_url is not None:
      params['base_url'] = self.base_url
    if self.client_args is not None:
      params.update(self.client_args)
    return openai.OpenAI(**params)

  def request(
      self,
      batch: Sequence[Any],
      model: OpenAI,
      inference_args: Optional[dict[str, Any]] = None
  ) -> Iterable[PredictionResult]:
    """Sends a prediction request to the OpenAI API.

    Args:
      batch: a sequence of inputs to be passed to the request function.
      model: an OpenAI client instance.
      inference_args: additional arguments to send as part of the
        prediction request (e.g. temperature, max_tokens, system,
        response_format).

    Returns:
      An iterable of PredictionResults.
    """
    if inference_args is None:
      inference_args = {}
    else:
      inference_args = dict(inference_args)

    responses = self.request_fn(self.model_name, batch, model, inference_args)
    return utils._convert_to_result(batch, responses, self.model_name)
