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

"""RAG-specific Gemini embedding manager for EmbeddableItem / Chunk objects."""

from typing import Any
from typing import Optional
from typing import Union

import apache_beam as beam
from apache_beam.ml.inference.base import RemoteModelHandler
from apache_beam.ml.inference.base import RunInference
from apache_beam.ml.rag.embeddings.base import create_text_adapter
from apache_beam.ml.transforms.base import EmbeddingsManager
from apache_beam.ml.transforms.base import EmbeddingTypeAdapter
from apache_beam.ml.transforms.base import _TextEmbeddingHandler
from apache_beam.ml.transforms.embeddings.gemini import _GeminiTextEmbeddingHandler
from apache_beam.ml.transforms.embeddings.gemini import _normalize_inference_args
from apache_beam.ml.transforms.embeddings.gemini import _normalize_model_config
from apache_beam.ml.transforms.embeddings.gemini import _parse_api_key_secret
from apache_beam.ml.transforms.embeddings.gemini import _validate_client_and_embedding_config
from apache_beam.utils.secret import Secret

__all__ = ["GeminiTextEmbeddings"]


class GeminiTextEmbeddings(EmbeddingsManager):
  """Generates dense text embeddings for RAG ``EmbeddableItem`` objects using
  Google Gemini via the ``google-genai`` SDK.

  Supports both the Gemini Developer API (``api_key``, ``api_key_secret``, or
  ``GEMINI_API_KEY`` / ``GOOGLE_API_KEY``) and Vertex AI (``project`` and
  ``location``, or ``GOOGLE_GENAI_USE_VERTEXAI`` with ``GOOGLE_CLOUD_PROJECT``
  and ``GOOGLE_CLOUD_LOCATION``).
  """
  def __init__(
      self,
      model_name: str = 'gemini-embedding-001',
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
      type_adapter: Optional[EmbeddingTypeAdapter[Any, Any]] = None,
      **kwargs):
    """Initializes Gemini text embeddings for RAG pipelines.

    Args:
      model_name: Gemini embedding model name (defaults to
        ``'gemini-embedding-001'``).
      api_key: Gemini Developer API key. Prefer ``api_key_secret`` in
        production so keys are not serialized into pipeline artifacts.
      api_key_secret: Secret string or ``Secret`` holding the Gemini API key.
        Cannot be combined with ``api_key``, ``project``, or ``location``.
      project: GCP project ID for Vertex AI requests (requires ``location``).
      location: GCP region for Vertex AI requests (requires ``project``).
      use_vertex_flex_api: If True (requires explicit ``project`` and
        ``location``), use the Vertex Flex API HTTP configuration.
      http_options: Optional ``HttpOptions`` or dict passed to
        ``genai.Client`` (normalized to a plain dict for lazy artifacts).
      task_type: Optional Gemini task hint (e.g. ``'RETRIEVAL_DOCUMENT'``,
        ``'RETRIEVAL_QUERY'``).
      output_dimensionality: Optional output vector dimension size.
      title: Optional document title (valid for ``RETRIEVAL_DOCUMENT``).
      mime_type: Optional MIME type hint for the input text (Vertex AI only;
        cannot be set with explicit ``api_key`` or ``api_key_secret``).
      auto_truncate: Whether to enable automatic truncation of long inputs
        (Vertex AI only; cannot be set with explicit ``api_key`` or
        ``api_key_secret``).
      min_batch_size: Minimum number of items per batch.
      max_batch_size: Maximum number of items per batch (defaults to 20, or 1
        for explicit Vertex AI single-content models, or ``min_batch_size`` if
        larger).
      env_vars: Environment variables applied before creating the client.
      rate_limiter: Optional Beam ``RateLimiter`` instance.
      num_retries: Maximum retry attempts on transient 408/429/5xx or HTTP
        transport errors.
      throttle_delay_secs: Delay in seconds when client-side throttling is
        triggered.
      type_adapter: Optional adapter converting items to strings and back;
        defaults to
        :func:`~apache_beam.ml.rag.embeddings.base.create_text_adapter`.
      **kwargs: Additional keyword arguments forwarded to
        :class:`~apache_beam.ml.transforms.base.EmbeddingsManager` (e.g.
        ``inference_args`` for ``EmbedContentConfig`` fields or nested
        ``config``; ``load_model_args`` and ``large_model`` are accepted by
        the base class but unused by this remote handler).
    """
    if 'columns' in kwargs:
      raise TypeError(
          'columns is not supported by RAG GeminiTextEmbeddings; pass a '
          'custom type_adapter for non-default object layouts, or use '
          'apache_beam.ml.transforms.embeddings.gemini.GeminiTextEmbeddings '
          'for dict/Row column embeddings.')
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
        type_adapter=(
            create_text_adapter() if type_adapter is None else type_adapter),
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
    # Do not pin a single-output .with_output_types(EmbeddableItem) hint here:
    # RunInference.with_exception_handling() returns (results, RunInferenceDLQ)
    # without clearing _type_hints, which triggers a TypeCheckError in
    # MLTransform.with_exception_handling().
    return RunInference(
        model_handler=_TextEmbeddingHandler(self),
        inference_args=self.inference_args)
