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
import copy
import datetime
import decimal
import logging
import re
from collections import defaultdict
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Any
from typing import Optional
from typing import Union

from google.api_core.exceptions import BadRequest
from google.cloud import bigquery

import apache_beam as beam
from apache_beam.pvalue import Row
from apache_beam.transforms.enrichment import EnrichmentSourceHandler

__all__ = ['BigQueryEnrichmentHandler']

QueryFn = Callable[[beam.Row], str]
ConditionValueFn = Callable[[beam.Row], list[Any]]

_LOGGER = logging.getLogger(__name__)

MAX_BQ_QUERY_PARAMETERS = 10000

_LEGACY_PLACEHOLDER_RE = re.compile(r"""(?:'\{\}'|"\{\}"|\{\})""")


def _normalize_restriction_template(row_restriction_template: str) -> str:
  """Converts legacy `'{}'`, `"{}"`, and `{}` placeholders into `?`."""
  return _LEGACY_PLACEHOLDER_RE.sub('?', row_restriction_template)


def _infer_bq_scalar_type(value: Any) -> str:
  if isinstance(value, bool):
    return 'BOOL'
  if isinstance(value, int):
    return 'INT64'
  if isinstance(value, float):
    return 'FLOAT64'
  if isinstance(value, decimal.Decimal):
    return 'NUMERIC'
  if isinstance(value, (bytes, bytearray)):
    return 'BYTES'
  if isinstance(value, datetime.datetime):
    return 'TIMESTAMP' if value.tzinfo is not None else 'DATETIME'
  if isinstance(value, datetime.date):
    return 'DATE'
  if isinstance(value, datetime.time):
    return 'TIME'
  return 'STRING'


def to_query_parameter(
    value: Any,
    name: Optional[str] = None,
    fallback_type: Optional[str] = None,
) -> Any:
  """Converts a Python value into a BigQuery query parameter."""
  if hasattr(value, 'to_api_repr'):
    if name is not None and getattr(value, 'name', None) != name:
      param_copy = copy.copy(value)
      param_copy.name = name
      return param_copy
    return value
  if isinstance(value, (list, tuple)):
    non_null = next((item for item in value if item is not None), None)
    elem_type = (
        _infer_bq_scalar_type(non_null) if non_null is not None else
        (fallback_type or 'STRING'))
    return bigquery.ArrayQueryParameter(name, elem_type, list(value))
  if value is None:
    return bigquery.ScalarQueryParameter(name, fallback_type or 'STRING', None)
  param_type = _infer_bq_scalar_type(value)
  if param_type == 'STRING' and not isinstance(value, str):
    value = str(value)
  return bigquery.ScalarQueryParameter(name, param_type, value)


def _make_hashable(value: Any) -> Any:
  if hasattr(value, 'to_api_repr'):
    if hasattr(value, 'value'):
      return _make_hashable(value.value)
    if hasattr(value, 'values'):
      return _make_hashable(value.values)
    return repr(value.to_api_repr())
  if isinstance(value, (list, tuple)):
    return tuple(_make_hashable(v) for v in value)
  if isinstance(value, dict):
    return tuple(sorted((k, _make_hashable(v)) for k, v in value.items()))
  if isinstance(value, bytearray):
    return bytes(value)
  return value


def _infer_slot_fallback_types(
    all_row_values: Sequence[Sequence[Any]],
) -> list[Optional[str]]:
  num_slots = max((len(row_vals) for row_vals in all_row_values), default=0)
  fallback_types: list[Optional[str]] = [None] * num_slots
  for slot_idx in range(num_slots):
    for row_vals in all_row_values:
      if slot_idx >= len(row_vals):
        continue
      val = row_vals[slot_idx]
      if hasattr(val, 'to_api_repr'):
        param_type = getattr(val, 'type_', None)
        if isinstance(param_type, str):
          fallback_types[slot_idx] = param_type
          break
      elif isinstance(val, (list, tuple)):
        non_null = next((item for item in val if item is not None), None)
        if non_null is not None:
          fallback_types[slot_idx] = _infer_bq_scalar_type(non_null)
          break
      elif val is not None:
        fallback_types[slot_idx] = _infer_bq_scalar_type(val)
        break
  return fallback_types


def _validate_bigquery_metadata(
    table_name, row_restriction_template, fields, condition_value_fn, query_fn):
  if query_fn:
    if bool(table_name or row_restriction_template or fields or
            condition_value_fn):
      raise ValueError(
          "Please provide either `query_fn` or the parameters `table_name`, "
          "`row_restriction_template`, and `fields/condition_value_fn` "
          "together.")
  else:
    if not (table_name and row_restriction_template):
      raise ValueError(
          "Please provide either `query_fn` or the parameters "
          "`table_name`, `row_restriction_template` together.")
    if ((fields and condition_value_fn) or
        (not fields and not condition_value_fn)):
      raise ValueError(
          "Please provide exactly one of `fields` or "
          "`condition_value_fn`")


class BigQueryEnrichmentHandler(EnrichmentSourceHandler[Union[Row, list[Row]],
                                                        Union[Row, list[Row]]]):
  """Enrichment handler for Google Cloud BigQuery.

  Use this handler with :class:`apache_beam.transforms.enrichment.Enrichment`
  transform.

  To use this handler you need either of the following combinations:
    * `table_name`, `row_restriction_template`, `fields`
    * `table_name`, `row_restriction_template`, `condition_value_fn`
    * `query_fn`

  By default, the handler pulls all columns from the BigQuery table.
  To override this, use the `column_names` parameter to specify a list of column
  names to fetch.

  This handler pulls data from BigQuery per element by default. To change this
  behavior, set the `min_batch_size`, `max_batch_size`, and
  `max_batch_duration_secs` parameters.
  These batching values are sent to the
  :class:`apache_beam.transforms.utils.BatchElements` transform.

  NOTE: Elements cannot be batched when using the `query_fn` parameter.
  """
  def __init__(
      self,
      project: str,
      *,
      table_name: str = "",
      row_restriction_template: str = "",
      fields: Optional[list[str]] = None,
      column_names: Optional[list[str]] = None,
      condition_value_fn: Optional[ConditionValueFn] = None,
      query_fn: Optional[QueryFn] = None,
      min_batch_size: int = 1,
      max_batch_size: int = 10000,
      max_batch_duration_secs: Optional[float] = None,
      throw_exception_on_empty_results: bool = True,
      **kwargs,
  ):
    """
    Example Usage::

      handler = BigQueryEnrichmentHandler(
          project=project_name,
          row_restriction_template="id = ?",
          table_name='project.dataset.table',
          fields=fields,
          min_batch_size=2,
          max_batch_size=100)

    Args:
      project: Google Cloud project ID for the BigQuery table.
      table_name (str): Fully qualified BigQuery table name in the format
        `project.dataset.table`.
      row_restriction_template (str): A parameterized template string for the
        `WHERE` clause in the BigQuery query. Supports positional `?`
        placeholders as well as legacy `{}` / `'{}'` / `"{}"` placeholders,
        which are normalized to `?` and bound safely via
        `bigquery.QueryJobConfig` query parameters. For partial-string patterns
        such as `LIKE`, use SQL functions like `CONCAT('%', ?, '%')` directly in
        the template.
      fields: (Optional[list[str]]) List of field names present in the input
        `beam.Row`. These are used to populate query parameters in the `WHERE`
        clause and join response rows (if `condition_value_fn` is not
        provided).
      column_names: (Optional[list[str]]) Names of columns to select from the
        BigQuery table. If not provided, all columns (`*`) are selected.
      condition_value_fn: (Optional[Callable[[beam.Row], list[Any]]]) A function
        that takes a `beam.Row` and returns a list of values to bind to the
        query parameters in the `WHERE` clause.
      query_fn: (Optional[Callable[[beam.Row], str]]) A function that takes a
        `beam.Row` and returns a custom BigQuery SQL string. Warning: returning
        a raw SQL string bypasses automatic query parameterization; do not
        interpolate untrusted row values directly into SQL text.
      min_batch_size (int): Minimum number of rows to batch together when
        querying BigQuery. Defaults to 1 if `query_fn` is not specified.
      max_batch_size (int): Maximum number of rows to batch together.
        Defaults to 10,000 if `query_fn` is not specified.
      max_batch_duration_secs (float): Maximum amount of time in seconds to
        buffer a batch before emitting it. If not provided, batching duration
        is determined by `BatchElements` defaults.
      throw_exception_on_empty_results (bool): Whether to raise `ValueError`
        when BigQuery returns no matching row for an input element.
      **kwargs: Additional keyword arguments to pass to `bigquery.Client`.

    Note:
      * `min_batch_size`, `max_batch_size`, and `max_batch_duration_secs`
        are not used if `query_fn` is provided.
      * Either `fields` or `condition_value_fn` must be provided for query
        construction if `query_fn` is not provided.
      * Ensure appropriate permissions are granted for BigQuery access.
    """
    _validate_bigquery_metadata(
        table_name,
        row_restriction_template,
        fields,
        condition_value_fn,
        query_fn)
    self.project = project
    self.column_names = column_names
    self.select_fields = ",".join(column_names) if column_names else '*'
    self.row_restriction_template = row_restriction_template
    self._normalized_row_restriction_template = _normalize_restriction_template(
        row_restriction_template)
    self._has_query_parameters = '?' in self._normalized_row_restriction_template
    self.table_name = table_name
    self.fields = fields if fields else []
    self.condition_value_fn = condition_value_fn
    self.query_fn = query_fn
    self.query_template = (
        "SELECT %s FROM %s WHERE %s" % (
            self.select_fields,
            self.table_name,
            self._normalized_row_restriction_template))
    self.throw_exception_on_empty_results = throw_exception_on_empty_results
    self.kwargs = kwargs
    self._batching_kwargs = {}
    if not query_fn:
      self._batching_kwargs['min_batch_size'] = min_batch_size
      self._batching_kwargs['max_batch_size'] = max_batch_size
      if max_batch_duration_secs is not None:
        self._batching_kwargs[
            'max_batch_duration_secs'] = max_batch_duration_secs

  def __enter__(self):
    self.client = bigquery.Client(project=self.project, **self.kwargs)

  def _build_batch_query(self, chunk_size: int) -> str:
    if chunk_size <= 1:
      return self.query_template
    batched_condition_template = ' or '.join(
        [f'({self._normalized_row_restriction_template})'] * chunk_size)
    return (
        "SELECT %s FROM %s WHERE %s" %
        (self.select_fields, self.table_name, batched_condition_template))

  def _execute_query(
      self, query: str, query_parameters: Optional[Sequence[Any]] = None):
    try:
      if query_parameters:
        job_config = bigquery.QueryJobConfig(
            query_parameters=list(query_parameters))
        results = self.client.query(query=query, job_config=job_config).result()
      else:
        results = self.client.query(query=query).result()
      row_list = [dict(row.items()) for row in results]
      if not row_list:
        return None
      if self._batching_kwargs:
        return row_list
      else:
        return row_list[0]
    except BadRequest as e:
      raise BadRequest(
          f'Could not execute the query: {query}. Please check if '
          f'the query is properly formatted and the BigQuery '
          f'table exists. {e}')
    except RuntimeError as e:
      raise RuntimeError(f"Could not complete the query request: {query}. {e}")

  def create_row_key(self, row: beam.Row):
    if self.condition_value_fn:
      return tuple(_make_hashable(v) for v in self.condition_value_fn(row))
    if self.fields:
      row_dict = row._asdict()
      return tuple(_make_hashable(row_dict[field]) for field in self.fields)
    raise ValueError("Either fields or condition_value_fn must be specified")

  def __call__(self, request: Union[beam.Row, list[beam.Row]], *args, **kwargs):
    if isinstance(request, list):
      if not request:
        return []
      responses = []
      requests_map: dict[Any, list[beam.Row]] = defaultdict(list)
      all_row_values: list[list[Any]] = []

      for req in request:
        request_dict = req._asdict()
        try:
          current_values = (
              self.condition_value_fn(req) if self.condition_value_fn else
              [request_dict[field] for field in self.fields])
        except KeyError as e:
          raise KeyError(
              "Make sure the values passed in `fields` are the "
              "keys in the input `beam.Row`." + str(e))
        all_row_values.append(list(current_values))
        requests_map[self.create_row_key(req)].append(req)

      if self._has_query_parameters:
        slot_fallback_types = _infer_slot_fallback_types(all_row_values)
        params_per_row = max((len(v) for v in all_row_values), default=0)
        max_rows_per_query = (
            max(1, MAX_BQ_QUERY_PARAMETERS //
                params_per_row) if params_per_row > 0 else len(request))
      else:
        slot_fallback_types = []
        max_rows_per_query = len(request)

      responses_dict: list[dict[str, Any]] = []
      last_query = self.query_template
      for start_idx in range(0, len(request), max_rows_per_query):
        chunk_values = all_row_values[start_idx:start_idx + max_rows_per_query]
        chunk_params: Optional[list[Any]] = None
        if self._has_query_parameters:
          chunk_params = [
              to_query_parameter(val, fallback_type=slot_fallback_types[idx])
              for row_vals in chunk_values for idx, val in enumerate(row_vals)
          ]
        last_query = self._build_batch_query(len(chunk_values))
        chunk_resp = self._execute_query(last_query, chunk_params)
        if chunk_resp:
          responses_dict.extend(chunk_resp)

      if responses_dict:
        for response in responses_dict:
          response_row = beam.Row(**response)
          response_key = self.create_row_key(response_row)
          if response_key in requests_map:
            for req in requests_map.pop(response_key):
              responses.append((req, response_row))
      if requests_map:
        if self.throw_exception_on_empty_results:
          raise ValueError(f"no matching row found for query: {last_query}")
        else:
          _LOGGER.warning('no matching row found for query: %s', last_query)
          for reqs in requests_map.values():
            for req in reqs:
              responses.append((req, beam.Row()))
      return responses
    else:
      request_dict = request._asdict()
      single_query_parameters: Optional[list[Any]] = None
      if self.query_fn:
        query = self.query_fn(request)
      else:
        try:
          values = (
              self.condition_value_fn(request) if self.condition_value_fn else
              [request_dict[field] for field in self.fields])
        except KeyError as e:
          raise KeyError(
              "Make sure the values passed in `fields` are the "
              "keys in the input `beam.Row`." + str(e))
        query = self.query_template
        if self._has_query_parameters:
          single_query_parameters = [to_query_parameter(v) for v in values]
      response_dict = self._execute_query(query, single_query_parameters)
      if response_dict is None:
        if self.throw_exception_on_empty_results:
          raise ValueError(f"no matching row found for query: {query}")
        else:
          _LOGGER.warning('no matching row found for query: %s', query)
        return request, beam.Row()
      if isinstance(response_dict, list):
        response_dict = response_dict[0]
      return request, beam.Row(**response_dict)

  def __exit__(self, exc_type, exc_val, exc_tb):
    self.client.close()

  def get_cache_key(self, request: Union[beam.Row, list[beam.Row]]):
    if isinstance(request, list):
      return [self.get_cache_key(req) for req in request]
    req_dict = request._asdict()
    try:
      current_values = (
          self.condition_value_fn(request) if self.condition_value_fn else
          [req_dict[field] for field in self.fields])
      key = ";".join(["%s"] * len(current_values))
      return key % tuple(current_values)
    except KeyError as e:
      raise KeyError(
          "Make sure the values passed in `fields` are the "
          "keys in the input `beam.Row`." + str(e))

  def batch_elements_kwargs(self) -> Mapping[str, Any]:
    """Returns a kwargs suitable for `beam.BatchElements`."""
    return self._batching_kwargs
