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

from collections.abc import Iterable
from collections.abc import Sequence
from types import ModuleType
from typing import Any
from typing import Optional
from typing import Union

import apache_beam as beam
from apache_beam.ml.inference import utils
from apache_beam.ml.inference.base import RemoteModelHandler
from apache_beam.ml.inference.base import RunInference
from apache_beam.ml.transforms.base import EmbeddingsManager
from apache_beam.ml.transforms.base import _TextEmbeddingHandler
from apache_beam.utils.secret import Secret

# google-genai is intentionally imported lazily so pipeline construction and
# MLTransform artifact loading work without requiring google-genai locally.

__all__ = ["GeminiTextEmbeddings"]

_DEFAULT_BATCH_SIZE = 20
_FLEX_HTTP_TIMEOUT_MS = 600000


def _import_genai() -> tuple[ModuleType, ModuleType, ModuleType]:
  """Returns (genai, errors, types) from google.genai, importing lazily."""
  try:
    from google import genai
    from google.genai import errors
    from google.genai import types
  except ImportError as e:
    raise ImportError(
        'google-genai is required to generate Gemini embeddings, e.g. for '
        'GeminiTextEmbeddings. Please install `google-genai` in the worker '
        'environment.') from e
  return genai, errors, types


def _retry_on_appropriate_gemini_error(exception: Exception) -> bool:
  """Retry filter returning True for Gemini HTTP 429 or 5xx APIError."""
  try:
    _, errors, _ = _import_genai()
  except ImportError:
    # Gemini API errors can only be raised if google-genai is installed.
    return False
  if not isinstance(exception, errors.APIError):
    return False
  return exception.code is not None and (
      exception.code == 429 or exception.code >= 500)


def _parse_api_key_secret(
    api_key: Optional[str],
    api_key_secret: Optional[Union[str, Secret]]) -> Optional[Secret]:
  """Validates and parses api_key_secret without eagerly fetching it."""
  if api_key_secret is None:
    return None
  if api_key is not None:
    raise ValueError('Only one of api_key and api_key_secret can be set.')
  return utils._parse_secret(api_key_secret, 'api_key_secret')


def _get_api_key(api_key: Optional[str],
                 api_key_secret: Optional[Secret]) -> Optional[str]:
  """Resolves the Gemini API key from api_key or api_key_secret."""
  if api_key_secret is None:
    return api_key
  resolved = api_key_secret.get_str().strip()
  if not resolved:
    raise ValueError(
        'The API key read from api_key_secret is empty. Make sure the '
        'secret version contains the Gemini API key.')
  return resolved


def _validate_non_empty_str(name: str, value: Any) -> None:
  if not isinstance(value, str):
    raise ValueError(
        f'{name} must be a non-empty string, got {type(value).__name__}.')
  if not value.strip():
    raise ValueError(f'{name} must be a non-empty string, got {value!r}.')


def _validate_positive_int(name: str, value: Any) -> int:
  if isinstance(value, bool) or not isinstance(value, int):
    raise ValueError(f'{name} must be a positive integer, got {value!r}.')
  if value <= 0:
    raise ValueError(f'{name} must be a positive integer, got {value}.')
  return value


def _has_model_dump(value: Any) -> bool:
  return not isinstance(value, type) and callable(
      getattr(value, 'model_dump', None))


def _validate_client_and_embedding_config(
    model_name: str,
    api_key: Optional[str],
    api_key_secret: Optional[Union[str, Secret]],
    project: Optional[str],
    location: Optional[str],
    output_dimensionality: Optional[int],
    use_vertex_flex_api: bool = False,
    http_options: Optional[Any] = None,
    min_batch_size: Optional[int] = None,
    max_batch_size: Optional[int] = None) -> None:
  _validate_non_empty_str('model_name', model_name)
  if api_key is not None and api_key_secret is not None:
    raise ValueError('Only one of api_key and api_key_secret can be set.')
  if api_key is not None:
    _validate_non_empty_str('api_key', api_key)
  if project is not None:
    _validate_non_empty_str('project', project)
  if location is not None:
    _validate_non_empty_str('location', location)
  if ((api_key is not None or api_key_secret is not None) and
      (project is not None or location is not None)):
    raise ValueError(
        'project and location cannot be set together with api_key or '
        'api_key_secret.')
  if (project is None) != (location is None):
    raise ValueError(
        'project and location must both be provided when routing Gemini '
        'requests through Vertex AI.')
  if use_vertex_flex_api and (project is None or location is None):
    raise ValueError(
        'use_vertex_flex_api can only be enabled when project and location '
        'are provided.')
  if (http_options is not None and not isinstance(http_options, dict) and
      not _has_model_dump(http_options)):
    raise TypeError(
        'http_options must be a dict or HttpOptions, '
        f'got {type(http_options).__name__}.')
  if output_dimensionality is not None:
    _validate_positive_int('output_dimensionality', output_dimensionality)
  if min_batch_size is not None:
    _validate_positive_int('min_batch_size', min_batch_size)
  if max_batch_size is not None:
    _validate_positive_int('max_batch_size', max_batch_size)
  if (min_batch_size is not None and max_batch_size is not None and
      min_batch_size > max_batch_size):
    raise ValueError(
        f'min_batch_size ({min_batch_size}) cannot exceed max_batch_size '
        f'({max_batch_size}).')


def _apply_flex_http_options(
    http_options: Optional[Any], types: ModuleType) -> Any:
  """Merges Vertex Flex API defaults into HttpOptions or a dict."""
  if http_options is None:
    return types.HttpOptions(
        api_version='v1',
        headers={'X-Vertex-AI-LLM-Request-Type': 'flex'},
        timeout=_FLEX_HTTP_TIMEOUT_MS)
  is_dict = isinstance(http_options, dict)
  if is_dict:
    opts = dict(http_options)
  elif _has_model_dump(http_options):
    opts = http_options.model_dump(exclude_none=True)
  else:
    raise TypeError(
        'http_options must be a dict or HttpOptions, '
        f'got {type(http_options).__name__}.')
  headers = dict(opts.get('headers') or {})
  if not any(k.lower() == 'x-vertex-ai-llm-request-type' for k in headers):
    headers['X-Vertex-AI-LLM-Request-Type'] = 'flex'
  opts['headers'] = headers
  if opts.get('api_version') is None:
    opts['api_version'] = 'v1'
  if opts.get('timeout') is None:
    opts['timeout'] = _FLEX_HTTP_TIMEOUT_MS
  return opts if is_dict else types.HttpOptions(**opts)


class _GeminiTextEmbeddingHandler(RemoteModelHandler):
  """RemoteModelHandler for Google Gemini text embeddings via google-genai.

  Note: Intended for internal use and offers no backwards compatibility
  guarantees.
  """
  def __init__(
      self,
      model_name: str,
      api_key: Optional[str] = None,
      api_key_secret: Optional[Union[str, Secret]] = None,
      project: Optional[str] = None,
      location: Optional[str] = None,
      use_vertex_flex_api: bool = False,
      http_options: Optional[Any] = None,
      task_type: Optional[str] = None,
      output_dimensionality: Optional[int] = None,
      title: Optional[str] = None,
      mime_type: Optional[str] = None,
      auto_truncate: Optional[bool] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      env_vars: Optional[dict[str, str]] = None,
      rate_limiter: Optional[Any] = None,
      num_retries: int = 5,
      throttle_delay_secs: int = 5,
  ):
    _validate_client_and_embedding_config(
        model_name=model_name,
        api_key=api_key,
        api_key_secret=api_key_secret,
        project=project,
        location=location,
        output_dimensionality=output_dimensionality,
        use_vertex_flex_api=use_vertex_flex_api,
        http_options=http_options,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size)
    super().__init__(
        namespace='GeminiTextEmbeddings',
        num_retries=num_retries,
        throttle_delay_secs=throttle_delay_secs,
        retry_filter=_retry_on_appropriate_gemini_error,
        rate_limiter=rate_limiter,
        env_vars=env_vars)
    self.model_name = model_name
    self.api_key = api_key
    self.api_key_secret = _parse_api_key_secret(api_key, api_key_secret)
    self.project = project
    self.location = location
    self.use_vertex_flex_api = use_vertex_flex_api
    self.http_options = http_options
    self.task_type = task_type
    self.output_dimensionality = output_dimensionality
    self.title = title
    self.mime_type = mime_type
    self.auto_truncate = auto_truncate
    self.min_batch_size = min_batch_size
    self.max_batch_size = (
        max(_DEFAULT_BATCH_SIZE, min_batch_size or 0)
        if max_batch_size is None else max_batch_size)

  def create_client(self):
    """Creates and returns a google.genai.Client for Gemini or Vertex AI."""
    genai, _, types = _import_genai()
    client_kwargs: dict[str, Any] = {}
    resolved_http_options = self.http_options

    if self.project is not None and self.location is not None:
      client_kwargs['vertexai'] = True
      client_kwargs['project'] = self.project
      client_kwargs['location'] = self.location
      if self.use_vertex_flex_api:
        resolved_http_options = _apply_flex_http_options(
            resolved_http_options, types)
    else:
      api_key = _get_api_key(self.api_key, self.api_key_secret)
      if api_key is not None:
        client_kwargs['api_key'] = api_key

    if resolved_http_options is not None:
      client_kwargs['http_options'] = resolved_http_options
    return genai.Client(**client_kwargs)

  def _build_embed_config(
      self, types: ModuleType,
      inference_args: Optional[dict[str, Any]]) -> Optional[Any]:
    config_kwargs: dict[str, Any] = {}
    if self.task_type is not None:
      config_kwargs['task_type'] = self.task_type
    if self.output_dimensionality is not None:
      config_kwargs['output_dimensionality'] = int(self.output_dimensionality)
    if self.title is not None:
      config_kwargs['title'] = self.title
    if self.mime_type is not None:
      config_kwargs['mime_type'] = self.mime_type
    if self.auto_truncate is not None:
      config_kwargs['auto_truncate'] = self.auto_truncate

    if inference_args:
      extra = dict(inference_args)
      extra_config = extra.pop('config', None)
      if isinstance(extra_config, dict):
        config_kwargs.update(extra_config)
      elif extra_config is not None and _has_model_dump(extra_config):
        config_kwargs.update(extra_config.model_dump(exclude_none=True))
      elif extra_config is not None:
        raise TypeError(
            'inference_args["config"] must be a dict or EmbedContentConfig, '
            f'got {type(extra_config).__name__}.')
      config_kwargs.update(extra)

    if 'output_dimensionality' in config_kwargs and config_kwargs[
        'output_dimensionality'] is not None:
      config_kwargs['output_dimensionality'] = _validate_positive_int(
          'output_dimensionality', config_kwargs['output_dimensionality'])

    return types.EmbedContentConfig(**config_kwargs) if config_kwargs else None

  def request(
      self,
      batch: Sequence[str],
      model: Any,
      inference_args: Optional[dict[str, Any]] = None,
  ) -> Iterable[list[float]]:
    """Generates dense embeddings for a batch of strings."""
    if not batch:
      return []
    _, _, types = _import_genai()
    config = self._build_embed_config(types, inference_args)
    call_kwargs: dict[str, Any] = {
        'model': self.model_name,
        'contents': list(batch),
    }
    if config is not None:
      call_kwargs['config'] = config

    response = model.models.embed_content(**call_kwargs)
    embeddings = response.embeddings or []
    if len(embeddings) != len(batch):
      raise ValueError(
          f'Expected {len(batch)} embeddings from Gemini API, '
          f'got {len(embeddings)}.')
    result = []
    for emb in embeddings:
      if emb is None or emb.values is None:
        raise ValueError('Gemini API returned an embedding with values=None.')
      result.append(list(emb.values))
    return result

  def batch_elements_kwargs(self) -> dict[str, Any]:
    kwargs: dict[str, Any] = {'max_batch_size': self.max_batch_size}
    if self.min_batch_size is not None:
      kwargs['min_batch_size'] = self.min_batch_size
    return kwargs

  def __repr__(self):
    return 'GeminiTextEmbeddings'


class GeminiTextEmbeddings(EmbeddingsManager):
  def __init__(
      self,
      model_name: str,
      columns: list[str],
      api_key: Optional[str] = None,
      *,
      api_key_secret: Optional[Union[str, Secret]] = None,
      project: Optional[str] = None,
      location: Optional[str] = None,
      use_vertex_flex_api: bool = False,
      http_options: Optional[Any] = None,
      task_type: Optional[str] = None,
      output_dimensionality: Optional[int] = None,
      title: Optional[str] = None,
      mime_type: Optional[str] = None,
      auto_truncate: Optional[bool] = None,
      min_batch_size: Optional[int] = None,
      max_batch_size: Optional[int] = None,
      env_vars: Optional[dict[str, str]] = None,
      rate_limiter: Optional[Any] = None,
      num_retries: int = 5,
      throttle_delay_secs: int = 5,
      **kwargs):
    """Embedding config for Google Gemini text embedding models.

    Generates dense vector embeddings via ``google.genai`` using either the
    Gemini Developer API (with ``api_key``, ``api_key_secret``, or the
    ``GEMINI_API_KEY`` / ``GOOGLE_API_KEY`` environment variable) or Vertex AI
    (with ``project`` and ``location``).

    Args:
      model_name: Gemini embedding model name (e.g. ``'gemini-embedding-001'``
        or ``'text-embedding-005'``).
      columns: Input dictionary columns to replace with generated embeddings.
      api_key: Gemini Developer API key. Prefer ``api_key_secret`` in
        production so credentials are not serialized in pipeline artifacts.
      api_key_secret: Secret or GCP Secret Manager resource string containing
        the Gemini API key. Cannot be combined with ``api_key``, ``project``,
        or ``location``.
      project: GCP project ID when routing through Vertex AI. Requires
        ``location``.
      location: GCP region when routing through Vertex AI. Requires
        ``project``.
      use_vertex_flex_api: If True (with Vertex AI), configure flex HTTP
        options for batch workloads.
      http_options: Optional ``google.genai.types.HttpOptions`` or dict passed
        to ``genai.Client``.
      task_type: Optional downstream task hint (e.g. ``'RETRIEVAL_DOCUMENT'``,
        ``'RETRIEVAL_QUERY'``, ``'SEMANTIC_SIMILARITY'``).
      output_dimensionality: Optional truncated vector dimension (Matryoshka).
      title: Optional document title (valid when ``task_type='RETRIEVAL_DOCUMENT'``).
      mime_type: Optional MIME type for input text.
      auto_truncate: Optional flag controlling automatic token truncation.
      min_batch_size: Minimum number of input elements (dicts/rows) per batch.
      max_batch_size: Maximum number of input elements (dicts/rows) per batch
        (defaults to 20, or ``min_batch_size`` if larger).
      env_vars: Environment variables set before creating the client on workers.
      rate_limiter: Optional Beam ``RateLimiter`` for distributed quota control.
      num_retries: Maximum retry attempts on retryable 429/5xx errors.
      throttle_delay_secs: Delay in seconds when client-side throttling is
        triggered.
      **kwargs: Additional keyword arguments forwarded to
        :class:`~apache_beam.ml.transforms.base.EmbeddingsManager` (e.g.
        ``inference_args``).
    """
    _validate_client_and_embedding_config(
        model_name=model_name,
        api_key=api_key,
        api_key_secret=api_key_secret,
        project=project,
        location=location,
        output_dimensionality=output_dimensionality,
        use_vertex_flex_api=use_vertex_flex_api,
        http_options=http_options,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size)
    self.model_name = model_name
    self.api_key = api_key
    self.api_key_secret = _parse_api_key_secret(api_key, api_key_secret)
    self.project = project
    self.location = location
    self.use_vertex_flex_api = use_vertex_flex_api
    self.http_options = http_options
    self.task_type = task_type
    self.output_dimensionality = output_dimensionality
    self.title = title
    self.mime_type = mime_type
    self.auto_truncate = auto_truncate
    self.env_vars = env_vars
    self.rate_limiter = rate_limiter
    self.num_retries = num_retries
    self.throttle_delay_secs = throttle_delay_secs
    super().__init__(
        columns=columns,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        **kwargs)

  def get_model_handler(self) -> RemoteModelHandler:
    return _GeminiTextEmbeddingHandler(
        model_name=self.model_name,
        api_key=self.api_key,
        api_key_secret=self.api_key_secret,
        project=self.project,
        location=self.location,
        use_vertex_flex_api=self.use_vertex_flex_api,
        http_options=self.http_options,
        task_type=self.task_type,
        output_dimensionality=self.output_dimensionality,
        title=self.title,
        mime_type=self.mime_type,
        auto_truncate=self.auto_truncate,
        min_batch_size=self.min_batch_size,
        max_batch_size=self.max_batch_size,
        env_vars=self.env_vars,
        rate_limiter=self.rate_limiter,
        num_retries=self.num_retries,
        throttle_delay_secs=self.throttle_delay_secs,
    )

  def get_ptransform_for_processing(self, **kwargs) -> beam.PTransform:
    return RunInference(
        model_handler=_TextEmbeddingHandler(self),
        inference_args=self.inference_args)
