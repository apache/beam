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

import enum
import inspect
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

_HTTP_OPTIONS_CAMEL_TO_SNAKE = {
    'baseUrl': 'base_url',
    'baseUrlResourceScope': 'base_url_resource_scope',
    'apiVersion': 'api_version',
    'clientArgs': 'client_args',
    'asyncClientArgs': 'async_client_args',
    'extraBody': 'extra_body',
    'retryOptions': 'retry_options',
    'httpxClient': 'httpx_client',
    'httpxAsyncClient': 'httpx_async_client',
    'aiohttpClient': 'aiohttp_client',
}

_EMBED_CONFIG_CAMEL_TO_SNAKE = {
    'taskType': 'task_type',
    'outputDimensionality': 'output_dimensionality',
    'mimeType': 'mime_type',
    'autoTruncate': 'auto_truncate',
    'documentOcr': 'document_ocr',
    'audioTrackExtraction': 'audio_track_extraction',
    'httpOptions': 'http_options',
}

_VERTEX_ONLY_EMBED_FIELDS = (
    'mime_type',
    'auto_truncate',
    'document_ocr',
    'audio_track_extraction',
)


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
  """Retry filter for HTTP 408/429/5xx APIError and httpx transport errors."""
  try:
    import httpx
    if isinstance(exception, httpx.TransportError):
      return True
  except ImportError:
    pass
  try:
    _, errors, _ = _import_genai()
  except ImportError:
    # Gemini API errors can only be raised if google-genai is installed.
    return False
  if not isinstance(exception, errors.APIError):
    return False
  code = getattr(exception, 'code', None)
  return (
      isinstance(code, int) and not isinstance(code, bool) and
      (code in (408, 429) or code >= 500))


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


def _to_json_value(value: Any) -> Any:
  """Converts Pydantic SDK models and Enums recursively to plain JSON types."""
  if isinstance(value, enum.Enum):
    return value.value
  if _has_model_dump(value):
    if 'mode' in inspect.signature(value.model_dump).parameters:
      dumped = value.model_dump(mode='json', exclude_none=True)
    else:
      dumped = value.model_dump(exclude_none=True)
    return _to_json_value(dumped)
  if isinstance(value, dict):
    return {k: _to_json_value(v) for k, v in value.items()}
  if isinstance(value, (list, tuple)):
    return [_to_json_value(v) for v in value]
  return value


def _normalize_model_config(value: Any, name: str) -> Optional[dict[str, Any]]:
  if value is None:
    return None
  if isinstance(value, dict) or _has_model_dump(value):
    normalized = _to_json_value(value)
    if not isinstance(normalized, dict):
      raise TypeError(
          f'{name} must dump to a dict, got {type(normalized).__name__}.')
    return normalized
  raise TypeError(
      f'{name} must be a dict or Pydantic model, '
      f'got {type(value).__name__}.')


def _canonicalize_keys(mapping: dict[str, Any],
                       camel_to_snake: dict[str, str]) -> dict[str, Any]:
  """Normalizes camelCase aliases to snake_case without duplicate keys."""
  result = dict(mapping)
  for camel_key, snake_key in camel_to_snake.items():
    if camel_key not in result:
      continue
    camel_val = result.pop(camel_key)
    if snake_key not in result or result[snake_key] is None:
      if camel_val is not None or snake_key not in result:
        result[snake_key] = camel_val
  return result


def _normalize_inference_args(kwargs: dict[str, Any]) -> dict[str, Any]:
  """Normalizes SDK models/enums anywhere in inference_args to plain dicts."""
  if 'inference_args' not in kwargs or kwargs['inference_args'] is None:
    return kwargs
  inference_args = kwargs['inference_args']
  if not isinstance(inference_args, dict):
    raise TypeError(
        f'inference_args must be a dict, got {type(inference_args).__name__}.')
  normalized_kwargs = dict(kwargs)
  normalized = _to_json_value(inference_args)
  if 'config' in normalized and normalized['config'] is not None:
    normalized['config'] = _normalize_model_config(
        normalized['config'], 'inference_args["config"]')
  normalized_kwargs['inference_args'] = normalized
  return normalized_kwargs


def _validate_http_options_dict(opts: dict[str, Any]) -> None:
  headers = opts.get('headers')
  if headers is not None and not isinstance(headers, dict):
    raise TypeError(
        f'http_options["headers"] must be a dict, got {type(headers).__name__}.'
    )


def _validate_embed_option_values(
    opts: dict[str, Any], *, is_developer_api: bool) -> None:
  canonical = _canonicalize_keys(opts, _EMBED_CONFIG_CAMEL_TO_SNAKE)
  if is_developer_api and any(canonical.get(field) is not None
                              for field in _VERTEX_ONLY_EMBED_FIELDS):
    raise ValueError(
        'mime_type, auto_truncate, document_ocr, and audio_track_extraction '
        'are only supported with Vertex AI (project and location) and cannot '
        'be used with api_key or api_key_secret.')
  if canonical.get('mime_type') is not None:
    _validate_non_empty_str('mime_type', canonical['mime_type'])
  if canonical.get('auto_truncate') is not None and not isinstance(
      canonical['auto_truncate'], bool):
    raise ValueError(
        'auto_truncate must be a bool, got '
        f'{type(canonical["auto_truncate"]).__name__}.')
  if canonical.get('output_dimensionality') is not None:
    _validate_positive_int(
        'output_dimensionality', canonical['output_dimensionality'])
  if canonical.get('http_options') is not None:
    normalized_http = _normalize_model_config(
        canonical['http_options'], 'http_options')
    if normalized_http is not None:
      _validate_http_options_dict(
          _canonicalize_keys(normalized_http, _HTTP_OPTIONS_CAMEL_TO_SNAKE))


def _validate_client_and_embedding_config(
    model_name: str,
    api_key: Optional[str],
    api_key_secret: Optional[Union[str, Secret]],
    project: Optional[str],
    location: Optional[str],
    output_dimensionality: Optional[int],
    use_vertex_flex_api: bool = False,
    http_options: Optional[Any] = None,
    mime_type: Optional[str] = None,
    auto_truncate: Optional[bool] = None,
    min_batch_size: Optional[int] = None,
    max_batch_size: Optional[int] = None,
    inference_args: Optional[Any] = None) -> None:
  _validate_non_empty_str('model_name', model_name)
  if not isinstance(use_vertex_flex_api, bool):
    raise ValueError(
        'use_vertex_flex_api must be a bool, got '
        f'{type(use_vertex_flex_api).__name__}.')
  if api_key is not None and api_key_secret is not None:
    raise ValueError('Only one of api_key and api_key_secret can be set.')
  if api_key is not None:
    _validate_non_empty_str('api_key', api_key)
  if project is not None:
    _validate_non_empty_str('project', project)
  if location is not None:
    _validate_non_empty_str('location', location)
  has_explicit_dev_api = api_key is not None or api_key_secret is not None
  if has_explicit_dev_api and (project is not None or location is not None):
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

  normalized_http = _normalize_model_config(http_options, 'http_options')
  if normalized_http is not None:
    _validate_http_options_dict(
        _canonicalize_keys(normalized_http, _HTTP_OPTIONS_CAMEL_TO_SNAKE))

  if inference_args is not None and not isinstance(inference_args, dict):
    raise TypeError(
        f'inference_args must be a dict, got {type(inference_args).__name__}.')

  _validate_embed_option_values({
      'mime_type': mime_type,
      'auto_truncate': auto_truncate,
      'output_dimensionality': output_dimensionality,
  },
                                is_developer_api=has_explicit_dev_api)
  if isinstance(inference_args, dict):
    inf_config = inference_args.get('config')
    if inf_config is not None:
      normalized_inf_cfg = _normalize_model_config(
          inf_config, 'inference_args["config"]')
      if normalized_inf_cfg is not None:
        _validate_embed_option_values(
            normalized_inf_cfg, is_developer_api=has_explicit_dev_api)
    _validate_embed_option_values(
        inference_args, is_developer_api=has_explicit_dev_api)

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
    http_options: Optional[dict[str, Any]], types: ModuleType) -> Any:
  """Merges Vertex Flex API defaults and returns HttpOptions."""
  raw_opts = _canonicalize_keys(
      http_options or {}, _HTTP_OPTIONS_CAMEL_TO_SNAKE)
  _validate_http_options_dict(raw_opts)
  headers = dict(raw_opts.get('headers') or {})
  flex_keys = [
      k for k in headers if k.lower() == 'x-vertex-ai-llm-request-type'
  ]
  valid_val = next((
      headers[k]
      for k in flex_keys if isinstance(headers[k], str) and headers[k].strip()),
                   None)
  for k in flex_keys:
    del headers[k]
  headers[flex_keys[0]
          if valid_val is not None else 'X-Vertex-AI-LLM-Request-Type'] = (
              valid_val if valid_val is not None else 'flex')
  raw_opts['headers'] = headers
  api_version = raw_opts.get('api_version')
  if api_version is None or (isinstance(api_version, str) and
                             not api_version.strip()):
    raw_opts['api_version'] = 'v1'
  if raw_opts.get('timeout') is None:
    raw_opts['timeout'] = _FLEX_HTTP_TIMEOUT_MS
  return types.HttpOptions(**raw_opts)


def _is_vertex_single_content_model(model_name: str) -> bool:
  """Matches google.genai's t_is_vertex_embed_content_model rule."""
  base_name = model_name.rsplit('/', 1)[-1]
  return (('gemini' in base_name and base_name != 'gemini-embedding-001') or
          'maas' in model_name)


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
        mime_type=mime_type,
        auto_truncate=auto_truncate,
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
    self.http_options = _normalize_model_config(http_options, 'http_options')
    self.task_type = task_type
    self.output_dimensionality = output_dimensionality
    self.title = title
    self.mime_type = mime_type
    self.auto_truncate = auto_truncate
    self.min_batch_size = min_batch_size
    default_batch_size = (
        1 if (
            project is not None and location is not None and
            _is_vertex_single_content_model(model_name)) else
        _DEFAULT_BATCH_SIZE)
    self.max_batch_size = (
        max(default_batch_size, min_batch_size or 0)
        if max_batch_size is None else max_batch_size)

  def create_client(self) -> Any:
    """Creates and returns a google.genai.Client for Gemini or Vertex AI."""
    genai, _, types = _import_genai()
    client_kwargs: dict[str, Any] = {}
    resolved_http_options: Any = self.http_options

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
        client_kwargs['vertexai'] = False
        client_kwargs['api_key'] = api_key

    if resolved_http_options is not None:
      if isinstance(resolved_http_options, dict):
        canonical_http = _canonicalize_keys(
            resolved_http_options, _HTTP_OPTIONS_CAMEL_TO_SNAKE)
        _validate_http_options_dict(canonical_http)
        resolved_http_options = types.HttpOptions(**canonical_http)
      client_kwargs['http_options'] = resolved_http_options
    return genai.Client(**client_kwargs)

  def _build_embed_config(
      self,
      types: ModuleType,
      inference_args: Optional[dict[str, Any]],
      is_developer_api: Optional[bool] = None) -> Optional[Any]:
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
      if not isinstance(inference_args, dict):
        raise TypeError(
            'inference_args must be a dict, got '
            f'{type(inference_args).__name__}.')
      extra = dict(inference_args)
      extra_config = extra.pop('config', None)
      if extra_config is not None:
        normalized_config = _normalize_model_config(
            extra_config, 'inference_args["config"]')
        if normalized_config is not None:
          config_kwargs.update(
              _canonicalize_keys(
                  normalized_config, _EMBED_CONFIG_CAMEL_TO_SNAKE))
      config_kwargs.update(
          _canonicalize_keys(extra, _EMBED_CONFIG_CAMEL_TO_SNAKE))

    if is_developer_api is None:
      is_developer_api = (
          self.api_key is not None or self.api_key_secret is not None)
    _validate_embed_option_values(
        config_kwargs, is_developer_api=is_developer_api)

    if isinstance(config_kwargs.get('http_options'), dict):
      canonical_http = _canonicalize_keys(
          config_kwargs['http_options'], _HTTP_OPTIONS_CAMEL_TO_SNAKE)
      _validate_http_options_dict(canonical_http)
      config_kwargs['http_options'] = types.HttpOptions(**canonical_http)

    return types.EmbedContentConfig(**config_kwargs) if config_kwargs else None

  @staticmethod
  def _extract_embeddings(response: Any,
                          expected_count: int) -> list[list[float]]:
    if response is None:
      raise ValueError('Gemini API returned None response.')
    embeddings = response.embeddings or []
    if len(embeddings) != expected_count:
      raise ValueError(
          f'Expected {expected_count} embeddings from Gemini API, '
          f'got {len(embeddings)}.')
    result = []
    for emb in embeddings:
      if emb is None or emb.values is None:
        raise ValueError('Gemini API returned an embedding with values=None.')
      result.append(list(emb.values))
    return result

  def _call_embed_content(
      self,
      model: Any,
      contents: Any,
      config: Optional[Any],
      expected_count: int) -> list[list[float]]:
    call_kwargs: dict[str, Any] = {
        'model': self.model_name,
        'contents': contents,
    }
    if config is not None:
      call_kwargs['config'] = config
    response = model.models.embed_content(**call_kwargs)
    return self._extract_embeddings(response, expected_count)

  def request(
      self,
      batch: Sequence[str],
      model: Any,
      inference_args: Optional[dict[str, Any]] = None,
  ) -> Iterable[list[float]]:
    """Generates dense embeddings for a batch of strings."""
    if not batch:
      return []
    for idx, text in enumerate(batch):
      if not isinstance(text, str) or not text:
        raise ValueError(
            f'Expected non-empty string inputs in batch, got {text!r} at '
            f'index {idx}.')

    _, _, types = _import_genai()
    is_explicit_vertex = self.project is not None and self.location is not None
    client_vertexai = getattr(
        getattr(model, '_api_client', None), 'vertexai', None)
    is_vertex = (
        client_vertexai
        if isinstance(client_vertexai, bool) else is_explicit_vertex)
    is_developer_api = ((not is_vertex)
                        if isinstance(client_vertexai, bool) else None)
    config = self._build_embed_config(
        types, inference_args, is_developer_api=is_developer_api)

    single_content = is_vertex and _is_vertex_single_content_model(
        self.model_name)
    wrap_nested = (not is_vertex and 'gemini-embedding-2' in self.model_name)

    result = []
    i = 0
    while i < len(batch):
      step = 1 if single_content else self.max_batch_size
      sub_batch = list(batch[i:i + step])
      contents: Any = ([[s] for s in sub_batch] if wrap_nested else sub_batch)
      try:
        result.extend(
            self._call_embed_content(model, contents, config, len(sub_batch)))
      except ValueError as err:
        # Vertex :embedContent-only models (via GOOGLE_GENAI_USE_VERTEXAI
        # env fallback) reject multi-element requests with a single-content
        # ValueError; latch single-content mode and fall back cleanly.
        if (len(sub_batch) > 1 and
            'only supports one content at a time' in str(err)):
          single_content = True
          wrap_nested = False
          for text in sub_batch:
            result.extend(self._call_embed_content(model, [text], config, 1))
        else:
          raise
      i += len(sub_batch)
    return result

  def batch_elements_kwargs(self) -> dict[str, Any]:
    kwargs: dict[str, Any] = {'max_batch_size': self.max_batch_size}
    if self.min_batch_size is not None:
      kwargs['min_batch_size'] = self.min_batch_size
    return kwargs

  def __repr__(self) -> str:
    return 'GeminiTextEmbeddings'


class GeminiTextEmbeddings(EmbeddingsManager):
  def __init__(
      self,
      model_name: str,
      columns: Sequence[str],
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
    (with ``project`` and ``location``, or ``GOOGLE_GENAI_USE_VERTEXAI``).

    Args:
      model_name: Gemini embedding model name (e.g. ``'gemini-embedding-001'``
        or ``'text-embedding-005'``).
      columns: Non-empty sequence of input dictionary columns to replace with
        generated embeddings.
      api_key: Gemini Developer API key. Prefer ``api_key_secret`` in
        production so credentials are not serialized in pipeline artifacts.
      api_key_secret: Secret string (e.g. GCP Secret Manager resource name or
        ``'type:GcpSecret;...'``) or ``apache_beam.utils.secret.Secret``
        containing the Gemini API key. Cannot be combined with ``api_key``,
        ``project``, or ``location``.
      project: GCP project ID when routing through Vertex AI. Requires
        ``location``.
      location: GCP region when routing through Vertex AI. Requires
        ``project``.
      use_vertex_flex_api: If True (requires explicit ``project`` and
        ``location``), configure flex HTTP options for batch workloads.
      http_options: Optional ``google.genai.types.HttpOptions`` or dict passed
        to ``genai.Client`` (normalized to a plain dict for lazy artifacts).
      task_type: Optional downstream task hint (e.g. ``'RETRIEVAL_DOCUMENT'``,
        ``'RETRIEVAL_QUERY'``, ``'SEMANTIC_SIMILARITY'``).
      output_dimensionality: Optional truncated vector dimension (Matryoshka).
      title: Optional document title (valid when
        ``task_type='RETRIEVAL_DOCUMENT'``).
      mime_type: Optional MIME type for input text (Vertex AI only; cannot be
        set with explicit ``api_key`` or ``api_key_secret``).
      auto_truncate: Optional flag controlling automatic token truncation
        (Vertex AI only; cannot be set with explicit ``api_key`` or
        ``api_key_secret``).
      min_batch_size: Minimum number of input elements (dicts/rows) per batch.
      max_batch_size: Maximum number of input elements (dicts/rows) per batch
        and maximum strings per API call (defaults to 20, or 1 for explicit
        Vertex AI single-content models, or ``min_batch_size`` if larger).
      env_vars: Environment variables set before creating the client on workers.
      rate_limiter: Optional Beam ``RateLimiter`` for distributed quota control.
      num_retries: Maximum retry attempts on retryable 408/429/5xx or HTTP
        transport errors.
      throttle_delay_secs: Delay in seconds when client-side throttling is
        triggered.
      **kwargs: Additional keyword arguments forwarded to
        :class:`~apache_beam.ml.transforms.base.EmbeddingsManager` (e.g.
        ``inference_args`` for ``EmbedContentConfig`` fields or nested
        ``config``; ``load_model_args`` and ``large_model`` are accepted by
        the base class but unused by this remote handler).
    """
    if (isinstance(columns, (str, bytes)) or
        not isinstance(columns, Sequence) or not columns):
      raise ValueError(
          'columns must be a non-empty sequence of non-empty strings.')
    for col in columns:
      _validate_non_empty_str('columns entry', col)
    if len(set(columns)) != len(columns):
      raise ValueError('columns must not contain duplicate entries.')
    if 'type_adapter' in kwargs:
      raise TypeError(
          'type_adapter is not supported when columns is provided; use '
          'apache_beam.ml.rag.embeddings.gemini.GeminiTextEmbeddings for '
          'EmbeddableItem objects or EmbeddingsManager with columns=None.')
    normalized_kwargs = _normalize_inference_args(kwargs)
    _validate_client_and_embedding_config(
        model_name=model_name,
        api_key=api_key,
        api_key_secret=api_key_secret,
        project=project,
        location=location,
        output_dimensionality=output_dimensionality,
        use_vertex_flex_api=use_vertex_flex_api,
        http_options=http_options,
        mime_type=mime_type,
        auto_truncate=auto_truncate,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        inference_args=normalized_kwargs.get('inference_args'))
    self.model_name = model_name
    self.api_key = api_key
    self.api_key_secret = _parse_api_key_secret(api_key, api_key_secret)
    self.project = project
    self.location = location
    self.use_vertex_flex_api = use_vertex_flex_api
    self.http_options = _normalize_model_config(http_options, 'http_options')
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
        columns=list(columns),
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
        **normalized_kwargs)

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
