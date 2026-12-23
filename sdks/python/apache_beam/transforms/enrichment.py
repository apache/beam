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
import logging
from collections.abc import Callable
from datetime import timedelta
from typing import Any
from typing import Optional
from typing import TypeVar
from typing import Union

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.io.requestresponse import DEFAULT_CACHE_ENTRY_TTL_SEC
from apache_beam.io.requestresponse import DEFAULT_TIMEOUT_SECS
from apache_beam.io.requestresponse import Caller
from apache_beam.io.requestresponse import DefaultThrottler
from apache_beam.io.requestresponse import ExponentialBackOffRepeater
from apache_beam.io.requestresponse import PreCallThrottler
from apache_beam.io.requestresponse import RedisCache
from apache_beam.io.requestresponse import Repeater
from apache_beam.io.requestresponse import RequestResponseIO
from apache_beam.io.requestresponse import _build_do_outputs_tuple
from apache_beam.transforms.core import DeadLetter

__all__ = [
    "EnrichmentSourceHandler",
    "Enrichment",
    "cross_join",
]

InputT = TypeVar('InputT')
OutputT = TypeVar('OutputT')

JoinFn = Callable[[dict[str, Any], dict[str, Any]], beam.Row]

_LOGGER = logging.getLogger(__name__)


def has_valid_redis_address(host: str, port: int) -> bool:
  """returns `True` if both host and port are not `None`."""
  if host and port:
    return True
  return False


def cross_join(left: dict[str, Any], right: dict[str, Any]) -> beam.Row:
  """performs a cross join on two `dict` objects.

    Joins the columns of the right row onto the left row.

    Args:
      left (dict[str, Any]): input request dictionary.
      right (dict[str, Any]): response dictionary from the API.

    Returns:
      `beam.Row` containing the merged columns.
  """
  for k, v in right.items():
    if k not in left:
      # Don't override the values in left.
      left[k] = v
    elif left[k] != v:
      _LOGGER.warning(
          '%s exists in the input row as well the row fetched '
          'from API but have different values - %s and %s. Using the input '
          'value (%s) for the enriched row. You can override this behavior by '
          'passing a custom `join_fn` to Enrichment transform.' %
          (k, left[k], v, left[k]))
  return beam.Row(**left)


class EnrichmentSourceHandler(Caller[InputT, OutputT]):
  """Wrapper class for `apache_beam.io.requestresponse.Caller`.

  Ensure that the implementation of ``__call__`` method returns a tuple
  of `beam.Row`  objects.
  """
  def get_cache_key(self, request: InputT) -> str:
    """Returns the request to be cached. This is how the response will be
    looked up in the cache as well.

    Implement this method to provide the key for the cache.
    By default, the entire request is stored as the cache key.

    For example, in `BigTableEnrichmentHandler`, the row key for the element
    is returned here.
    """
    return "request: %s" % request


class Enrichment(beam.PTransform[beam.PCollection[InputT],
                                 beam.PCollection[OutputT]]):
  """A :class:`apache_beam.transforms.enrichment.Enrichment` transform to
  enrich elements in a PCollection.

  Uses the :class:`apache_beam.transforms.enrichment.EnrichmentSourceHandler`
  to enrich elements by joining the metadata from external source.

  Processes an input :class:`~apache_beam.pvalue.PCollection` of `beam.Row` by
  applying a :class:`apache_beam.transforms.enrichment.EnrichmentSourceHandler`
  to each element and returning the enriched
  :class:`~apache_beam.pvalue.PCollection`.

  Args:
    source_handler: Handles source lookup and metadata retrieval.
      Implements the
      :class:`apache_beam.transforms.enrichment.EnrichmentSourceHandler`
    join_fn: A lambda function to join original element with lookup metadata.
      Defaults to `CROSS_JOIN`.
    timeout: (Optional) timeout for source requests. Defaults to 30 seconds.
    repeater: provides method to repeat failed requests to API due to service
      errors. Defaults to
      :class:`apache_beam.io.requestresponse.ExponentialBackOffRepeater` to
      repeat requests with exponential backoff.
    throttler: provides methods to pre-throttle a request. Defaults to
      :class:`apache_beam.io.requestresponse.DefaultThrottler` for
      client-side adaptive throttling using
      :class:`apache_beam.io.components.adaptive_throttler.AdaptiveThrottler`.
  """
  def __init__(
      self,
      source_handler: EnrichmentSourceHandler,
      join_fn: Optional[JoinFn] = None,
      timeout: Optional[float] = DEFAULT_TIMEOUT_SECS,
      repeater: Repeater = ExponentialBackOffRepeater(),
      throttler: PreCallThrottler = DefaultThrottler(),
      use_custom_types: bool = False):
    self._cache = None
    self._source_handler = source_handler
    self._join_fn = (
        join_fn if join_fn else source_handler.join_fn if hasattr(
            source_handler, 'join_fn') else cross_join)
    self._timeout = timeout
    self._repeater = repeater
    self._throttler = throttler
    self._use_custom_types = (
        source_handler.use_custom_types if hasattr(
            source_handler, 'use_custom_types') else use_custom_types)
    self._exception_handling_args: Optional[tuple] = None

  def with_exception_handling(self, *args, **kwargs):
    """Enable dead-letter outputs for failed enrichment lookups and joins.

    Arguments are forwarded to
    :meth:`apache_beam.transforms.core.ParDo.with_exception_handling`.
    See that method for accepted parameters such as ``main_tag``,
    ``dead_letter_tag``, ``exc_class``, ``threshold``,
    ``threshold_windowing``, and ``error_handler``.

    When enabled, ``expand`` returns a
    :class:`~apache_beam.pvalue.DoOutputsTuple` of the main and dead-letter
    :class:`~apache_beam.pvalue.PCollection` outputs (supporting tuple
    unpacking ``good, bad = ...``, tag indexing ``result[tag]``, and attribute
    access ``result.good``), unless ``error_handler`` is provided, in which
    case failed elements are registered with ``error_handler`` and the main
    ``PCollection`` is returned directly.

    Notes:
      - ``threshold`` and ``threshold_windowing`` are forwarded directly to
        each underlying ``ParDo`` (evaluated separately for the lookup step
        and the join step, and against cache misses / batches when caching /
        batching is enabled).
      - Prefer ``Enrichment(..., timeout=...)`` for per-RPC timeouts; passing
        ``timeout`` to ``with_exception_handling`` wraps both lookup and join
        with built-in ``TimeoutError`` and bypasses ``Repeater`` retries.
      - ``on_failure_callback`` runs before ``FlattenBatchErrors`` /
        ``NormalizeJoinErrors``, so it receives ``list[InputT]`` for batched
        lookups and ``(request, response)`` tuples for join failures.
      - Cache read/write operations (including ``get_cache_key``) execute
        outside ``with_exception_handling`` and are not routed to the
        dead-letter output.
    """
    self._exception_handling_args = (args, kwargs)
    return self

  def expand(self,
             input_row: beam.PCollection[InputT]) -> beam.PCollection[OutputT]:
    # For caching with enrichment transform, enrichment handlers provide a
    # get_cache_key() method that returns a unique string formatted
    # request for that row.
    request_coder = coders.StrUtf8Coder()
    if self._cache:
      self._cache.request_coder = request_coder

    rrio = RequestResponseIO(
        caller=self._source_handler,
        timeout=self._timeout,
        repeater=self._repeater,
        cache=self._cache,
        throttler=self._throttler)

    join_fn = self._join_fn
    use_custom_types = self._use_custom_types

    def _join_element(element):
      request, response = element
      if use_custom_types:
        return join_fn(request, response)
      return join_fn(request._asdict(), response._asdict())

    if self._exception_handling_args is not None:
      eh_args, eh_kwargs = self._exception_handling_args
      eh_kwargs = dict(eh_kwargs)
      error_handler = eh_kwargs.pop('error_handler', None)
      main_tag = eh_kwargs.get(
          'main_tag', eh_args[0] if len(eh_args) > 0 else 'good')
      dead_letter_tag = eh_kwargs.get(
          'dead_letter_tag', eh_args[1] if len(eh_args) > 1 else 'bad')
      if main_tag == dead_letter_tag:
        raise ValueError(
            f'main_tag and dead_letter_tag must be distinct, got {main_tag!r}.')
      rrio_result = (
          input_row
          | "Enrichment-RRIO" >> rrio.with_exception_handling(
              *eh_args, **eh_kwargs))
      fetched_data = rrio_result[main_tag]
      rrio_errors = rrio_result[dead_letter_tag]

      # EnrichmentSourceHandler returns a tuple of (request, response).
      join_result = (
          fetched_data
          |
          "enrichment_join" >> beam.Map(_join_element).with_exception_handling(
              *eh_args, **eh_kwargs))
      join_errors = (
          join_result[dead_letter_tag]
          | "NormalizeJoinErrors" >> beam.Map(
              lambda x: (x[0][0], x[1]) if
              (type(x[0]) is tuple or isinstance(x[0], list)) and len(x[
                  0]) == 2 else x).with_output_types(DeadLetter[Any]))
      all_errors = ((rrio_errors, join_errors)
                    | "FlattenEnrichmentErrors" >>
                    beam.Flatten().with_output_types(DeadLetter[Any]))
      if error_handler is not None:
        error_handler.add_error_pcollection(all_errors)
        return join_result[main_tag]
      return _build_do_outputs_tuple(
          input_row.pipeline,
          main_tag,
          dead_letter_tag,
          join_result[main_tag],
          all_errors,
          transform=self,
          input_element_type=input_row.element_type)  # type: ignore[return-value]

    fetched_data = input_row | "Enrichment-RRIO" >> rrio

    # EnrichmentSourceHandler returns a tuple of (request,response).
    return fetched_data | "enrichment_join" >> beam.Map(_join_element)

  def with_redis_cache(
      self,
      host: str,
      port: int,
      time_to_live: Union[int, timedelta] = DEFAULT_CACHE_ENTRY_TTL_SEC,
      *,
      request_coder: Optional[coders.Coder] = None,
      response_coder: Optional[coders.Coder] = None,
      **kwargs,
  ):
    """Configure the Redis cache to use with enrichment transform.

    Args:
      host (str): The hostname or IP address of the Redis server.
      port (int): The port number of the Redis server.
      time_to_live: `(Union[int, timedelta])` The time-to-live (TTL) for
        records stored in Redis. Provide an integer (in seconds) or a
        `datetime.timedelta` object.
      request_coder: (Optional[`coders.Coder`]) coder for requests stored
        in Redis.
      response_coder: (Optional[`coders.Coder`]) coder for decoding responses
        received from Redis.
      kwargs: Optional additional keyword arguments that
        are required to connect to your redis server. Same as `redis.Redis()`.
    """
    if has_valid_redis_address(host, port):
      self._cache = RedisCache(  # type: ignore[assignment]
          host=host,
          port=port,
          time_to_live=time_to_live,
          request_coder=request_coder,
          response_coder=response_coder,
          **kwargs)
    return self
