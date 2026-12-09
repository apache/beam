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

import logging
from collections.abc import Iterable
from collections.abc import Sequence
from typing import Any
from typing import Optional
from typing import TypeVar
from typing import Union

import apache_beam as beam
from apache_beam.ml.inference.base import RemoteModelHandler
from apache_beam.ml.inference.base import RunInference
from apache_beam.ml.inference.openai_inference import _get_api_key
from apache_beam.ml.inference.openai_inference import _import_openai
from apache_beam.ml.inference.openai_inference import _parse_api_key_secret
from apache_beam.ml.inference.openai_inference import _retry_on_appropriate_error
from apache_beam.ml.transforms.base import EmbeddingsManager
from apache_beam.ml.transforms.base import _TextEmbeddingHandler
from apache_beam.pvalue import PCollection
from apache_beam.pvalue import Row
from apache_beam.utils.secret import Secret

# openai is intentionally not imported at module import time. It is only
# needed for sending requests when the pipeline is executed (for example, on
# the workers), and should not be required for constructing and submitting
# pipelines, or for reading MLTransform artifacts.

__all__ = ["OpenAITextEmbeddings"]

# Define a type variable for the output
MLTransformOutputT = TypeVar('MLTransformOutputT')

# Default batch size for OpenAI API requests
_DEFAULT_BATCH_SIZE = 20

LOGGER = logging.getLogger("OpenAIEmbeddings")


def _retry_on_appropriate_openai_error(exception):
  """
  Retry filter that returns True for rate limit (429), server (5xx) or
  connection errors.

  Args:
    exception: the returned exception encountered during the request/response
      loop.

  Returns:
    boolean indication whether or not the exception is a Server Error (5xx), a
      RateLimitError (429) or a connection error.
  """
  # MLTransform artifacts refer to this function by name, so it is kept rather
  # than using _retry_on_appropriate_error directly.
  return _retry_on_appropriate_error(exception)


class _OpenAITextEmbeddingHandler(RemoteModelHandler):
  """
  Note: Intended for internal use and guarantees no backwards compatibility.
  """
  def __init__(
      self,
      model_name: str,
      api_key: Optional[str] = None,
      organization: Optional[str] = None,
      dimensions: Optional[int] = None,
      user: Optional[str] = None,
      max_batch_size: Optional[int] = None,
      api_key_secret: Optional[Union[str, Secret]] = None,
      base_url: Optional[str] = None,
  ):
    super().__init__(
        namespace="OpenAITextEmbeddings",
        num_retries=5,
        throttle_delay_secs=5,
        retry_filter=_retry_on_appropriate_openai_error)
    self.model_name = model_name
    self.api_key = api_key
    self.api_key_secret = _parse_api_key_secret(api_key, api_key_secret)
    self.organization = organization
    self.dimensions = dimensions
    self.user = user
    self.max_batch_size = max_batch_size or _DEFAULT_BATCH_SIZE
    self.base_url = base_url

  def create_client(self):
    """Creates and returns an OpenAI client."""
    openai = _import_openai()
    client_args: dict[str, Any] = {'organization': self.organization}
    # Handlers restored from MLTransform artifacts that were written by Beam
    # 2.78.0 and earlier don't have an api_key_secret or a base_url.
    api_key = _get_api_key(self.api_key, getattr(self, 'api_key_secret', None))
    if api_key:
      client_args['api_key'] = api_key
    base_url = getattr(self, 'base_url', None)
    if base_url is not None:
      client_args['base_url'] = base_url
    return openai.OpenAI(**client_args)

  def request(
      self,
      batch: Sequence[str],
      model: Any,
      inference_args: Optional[dict[str, Any]] = None,
  ) -> Iterable:
    """Makes a request to OpenAI embedding API and returns embeddings."""
    # Prepare arguments for the API call
    kwargs = {
        "model": self.model_name,
        "input": batch,
    }
    if self.dimensions is not None:
      # The API expects an integer.
      kwargs["dimensions"] = int(self.dimensions)
    if self.user:
      kwargs["user"] = self.user

    # Make the API call - let RemoteModelHandler handle retries and exceptions
    response = model.embeddings.create(**kwargs)
    return [item.embedding for item in response.data]

  def batch_elements_kwargs(self) -> dict[str, Any]:
    """Return kwargs suitable for BatchElements with appropriate batch size"""
    return {'max_batch_size': self.max_batch_size}

  def __repr__(self):
    return 'OpenAITextEmbeddings'


class OpenAITextEmbeddings(EmbeddingsManager):
  @beam.typehints.with_output_types(PCollection[Union[MLTransformOutputT, Row]])
  def __init__(
      self,
      model_name: str,
      columns: list[str],
      api_key: Optional[str] = None,
      organization: Optional[str] = None,
      dimensions: Optional[int] = None,
      user: Optional[str] = None,
      max_batch_size: Optional[int] = None,
      api_key_secret: Optional[Union[str, Secret]] = None,
      base_url: Optional[str] = None,
      **kwargs):
    """
    Embedding Config for OpenAI Text Embedding models.
    Text Embeddings are generated for a batch of text using the OpenAI API.
    
    The ``openai`` package is only needed where the pipeline is executed (for
    example, on the workers), not for constructing and submitting the
    pipeline.

    Args:
      model_name: Name of the OpenAI embedding model
      columns: The columns where the embeddings will be stored in the output
      api_key: OpenAI API key. The key is stored in the pipeline and in the
        MLTransform artifacts; use api_key_secret to avoid that. If neither
        api_key nor api_key_secret is set, the OPENAI_API_KEY environment
        variable is used.
      organization: OpenAI organization ID
      dimensions: Specific embedding dimensions to use (if model supports it)
      user: End-user identifier for tracking and rate limit calculations
      max_batch_size: Maximum batch size for requests to OpenAI API
      api_key_secret: Secret that contains the OpenAI API key. The key is read
        from the secret when the model is loaded on the workers, so it is not
        stored in the pipeline or in the MLTransform artifacts. This can be
        the resource name of a Google Cloud Secret Manager secret version,
        e.g. 'projects/<project>/secrets/<secret>/versions/<version>', or of
        a secret to use its latest version, e.g.
        'projects/<project>/secrets/<secret>'. The service account of the
        workers needs access to the secret, e.g. through the Secret Manager
        Secret Accessor role (roles/secretmanager.secretAccessor). A Beam
        secret string (e.g. 'type:GcpSecret;version_name:...') or an
        apache_beam.utils.secret.Secret is also accepted. Cannot be combined
        with api_key.
      base_url: Base URL for the API requests. This can be used to target
        OpenAI-compatible servers (such as vLLM, Ollama, or Azure OpenAI
        endpoints), e.g. 'http://my-vllm-server:8000/v1'. If not set, the
        OPENAI_BASE_URL environment variable is used, or the OpenAI API if
        that is not set either.
    """
    self.model_name = model_name
    self.api_key = api_key
    self.api_key_secret = _parse_api_key_secret(api_key, api_key_secret)
    self.organization = organization
    self.dimensions = dimensions
    self.user = user
    self.base_url = base_url
    # max_batch_size is set by EmbeddingsManager.
    super().__init__(columns=columns, max_batch_size=max_batch_size, **kwargs)

  def get_model_handler(self) -> RemoteModelHandler:
    return _OpenAITextEmbeddingHandler(
        model_name=self.model_name,
        api_key=self.api_key,
        organization=self.organization,
        dimensions=self.dimensions,
        user=self.user,
        max_batch_size=self.max_batch_size,
        api_key_secret=getattr(self, 'api_key_secret', None),
        base_url=getattr(self, 'base_url', None),
    )

  def get_ptransform_for_processing(self, **kwargs) -> beam.PTransform:
    return RunInference(
        model_handler=_TextEmbeddingHandler(self),
        inference_args=self.inference_args)
