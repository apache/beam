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

import json
import math
import numbers
import re
import reprlib
import string
from dataclasses import dataclass
from typing import Any
from typing import Optional

import numpy as np

import apache_beam as beam
from apache_beam.ml.rag.types import Content
from apache_beam.ml.rag.types import EmbeddableItem
from apache_beam.ml.rag.types import Embedding
from apache_beam.typehints.row_type import RowTypeConstraint
from apache_beam.typehints.schemas import named_fields_from_element_type
from apache_beam.yaml import options

try:
  from apache_beam.ml.rag.enrichment.bigquery_vector_search import BigQueryVectorSearchEnrichmentHandler
  from apache_beam.ml.rag.enrichment.bigquery_vector_search import BigQueryVectorSearchParameters
  from apache_beam.transforms.enrichment import Enrichment
  from apache_beam.transforms.enrichment_handlers.bigquery import BigQueryEnrichmentHandler
  from apache_beam.transforms.enrichment_handlers.bigtable import BigTableEnrichmentHandler
  from apache_beam.transforms.enrichment_handlers.vertex_ai_feature_store import VertexAIFeatureStoreEnrichmentHandler
except ImportError:
  BigQueryVectorSearchEnrichmentHandler = None  # type: ignore
  BigQueryVectorSearchParameters = None  # type: ignore
  Enrichment = None  # type: ignore
  BigQueryEnrichmentHandler = None  # type: ignore
  BigTableEnrichmentHandler = None  # type: ignore
  VertexAIFeatureStoreEnrichmentHandler = None  # type: ignore

try:
  from apache_beam.transforms.enrichment_handlers.feast_feature_store import FeastFeatureStoreEnrichmentHandler
except ImportError:
  FeastFeatureStoreEnrichmentHandler = None  # type: ignore

_ENRICHMENT_DATA = 'enrichment_data'


@dataclass
class _RowItem(EmbeddableItem):
  """An EmbeddableItem that carries its input Row through the search."""
  row: Any = None


def _to_vector(value: Any) -> Optional[list[float]]:
  """Converts a list, tuple or 1D array of finite numbers to a list of floats.

  Returns None for any other value, and if there are no numbers.
  """
  if isinstance(value, np.ndarray) and value.ndim == 1:
    value = value.tolist()
  # A nested Row is decoded as a NamedTuple, which is not a vector.
  if hasattr(value, '_fields'):
    return None
  # float() would also accept strings and booleans.
  if not isinstance(value, (list, tuple)) or not all(
      isinstance(x, numbers.Real) and not isinstance(x, bool) for x in value):
    return None
  try:
    vector = [float(x) for x in value]
  except OverflowError:
    return None
  return vector if vector and all(map(math.isfinite, vector)) else None


def _row_to_item(row, embedding_field: str, metadata_fields: list[str]):
  embedding = getattr(row, embedding_field)
  vector = _to_vector(embedding)
  if vector is None:
    raise ValueError(
        f"Input field '{embedding_field}' must hold a non-empty list of finite "
        f"numbers to be used as an embedding, got {reprlib.repr(embedding)}.")
  return _RowItem(
      content=Content(),
      embedding=Embedding(dense_embedding=vector),
      metadata={name: getattr(row, name)
                for name in metadata_fields},
      row=row)


def _item_to_row(item, field_names: list[str]) -> beam.Row:
  # Not _asdict(), since the input may be a dataclass.
  fields = {name: getattr(item.row, name) for name in field_names}
  # The handler returns an empty dict for an item without matches.
  fields[_ENRICHMENT_DATA] = item.metadata[_ENRICHMENT_DATA].get('chunks', [])
  return beam.Row(**fields)


def _parse_input_fields(input_fields: Any,
                        available: list[str]) -> tuple[str, list[str]]:
  """Validates input_fields, returning the embedding and metadata fields."""
  if not isinstance(input_fields, dict) or not input_fields.get('embedding'):
    raise ValueError(
        "BigQueryVectorSearch requires 'input_fields' in handler_config, with "
        "'embedding' set to the input field that holds the query embedding.")
  unknown = sorted(set(input_fields) - {'embedding', 'metadata'}, key=str)
  if unknown:
    raise ValueError(
        f"Unknown keys in input_fields: {unknown}. Supported keys are "
        "'embedding' and 'metadata'.")
  embedding = input_fields['embedding']
  metadata = input_fields.get('metadata')
  if metadata is None:
    metadata = []
  if not isinstance(metadata, list):
    raise ValueError("'metadata' in input_fields must be a list of fields.")
  missing = [name for name in [embedding, *metadata] if name not in available]
  if missing:
    raise ValueError(
        f"input_fields refers to fields that are not in the input: {missing}. "
        f"Available fields: {available}.")
  return embedding, metadata


def _check_restriction_template(
    template: Optional[str], metadata_fields: list[str]):
  """Checks that a template only refers to the given metadata fields."""
  if template is None:
    return
  # A placeholder may access part of a field, such as {field.x} or {field[x]}.
  names = {
      re.split(r'[.\[]', placeholder)[0]
      for _, placeholder, _, _ in string.Formatter().parse(template)
      if placeholder is not None
  }
  missing = sorted(names - set(metadata_fields))
  if missing:
    raise ValueError(
        f"metadata_restriction_template refers to {missing}, which must be "
        "listed in 'metadata' in input_fields.")


def _is_name(value: Any) -> bool:
  return isinstance(value, str) and bool(value.strip())


def _is_positive_int(value: Any) -> bool:
  return (isinstance(value, int) and not isinstance(value, bool) and value > 0)


def _is_column_list(value: Any) -> bool:
  return isinstance(value, list) and bool(value) and all(map(_is_name, value))


def _is_json_object(value: Any) -> bool:
  if not isinstance(value, dict):
    return False
  try:
    # YAML may also hold dates and NaN, which the handler can't encode.
    json.dumps(value, allow_nan=False)
  except (TypeError, ValueError):
    return False
  return True


_REQUIRED_SEARCH_PARAMETERS = (
    'project', 'table_name', 'embedding_column', 'columns', 'neighbor_count')

# The check for each parameter, and what the parameter must be.
_SEARCH_PARAMETER_CHECKS = {
    'project': (_is_name, 'a non-empty string'),
    'table_name': (_is_name, 'a non-empty string'),
    'embedding_column': (_is_name, 'a non-empty string'),
    'columns': (_is_column_list, 'a non-empty list of column names'),
    'neighbor_count': (_is_positive_int, 'a positive integer'),
    'min_batch_size': (_is_positive_int, 'a positive integer'),
    'max_batch_size': (_is_positive_int, 'a positive integer'),
    'distance_type': (
        lambda v: v in ('COSINE', 'EUCLIDEAN', 'DOT_PRODUCT'),
        'COSINE, EUCLIDEAN or DOT_PRODUCT'),
    'metadata_restriction_template': (_is_name, 'a non-empty string'),
    'options': (_is_json_object, 'a mapping of JSON values'),
    'include_distance': (lambda v: isinstance(v, bool), 'a boolean'),
}


def _check_search_parameters(config: dict[str, Any]):
  """Checks the parameters, which would otherwise only fail in BigQuery."""
  missing = [name for name in _REQUIRED_SEARCH_PARAMETERS if name not in config]
  if missing:
    raise ValueError(
        f"BigQueryVectorSearch requires {missing} in handler_config.")
  for name, (is_valid, expected) in _SEARCH_PARAMETER_CHECKS.items():
    if name in config and not is_valid(config[name]):
      raise ValueError(
          f"'{name}' in handler_config must be {expected}, got "
          f"{config[name]!r}.")
  # Matches are returned as dicts, so each name can only be used once.
  names = [column.strip().strip('`').lower() for column in config['columns']]
  if config.get('include_distance'):
    names.append('distance')
  if len(set(names)) < len(names):
    raise ValueError(
        "'columns' in handler_config must not have duplicates, or include "
        f"'distance' if include_distance is set, got {config['columns']}.")


def _bigquery_vector_search(
    pcoll, handler_config: dict[str, Any], timeout: Optional[float]):
  """Applies BigQueryVectorSearchEnrichmentHandler to a PCollection of Rows.

  The handler takes and returns EmbeddableItems, so Rows are converted before
  and after the search.
  """
  schema = named_fields_from_element_type(pcoll.element_type)
  available = [name for name, _ in schema]
  if _ENRICHMENT_DATA in available:
    raise ValueError(
        f"The input already has a field named '{_ENRICHMENT_DATA}', which "
        "BigQueryVectorSearch adds to its output.")

  if not isinstance(handler_config, dict):
    raise ValueError(
        "BigQueryVectorSearch requires handler_config to be a mapping, got "
        f"{handler_config!r}.")
  unknown = sorted(
      set(handler_config) - {'input_fields', *_SEARCH_PARAMETER_CHECKS},
      key=str)
  if unknown:
    raise ValueError(f"Unknown keys in handler_config: {unknown}.")
  # A null parameter means its default.
  config = {k: v for k, v in handler_config.items() if v is not None}
  embedding_field, metadata_fields = _parse_input_fields(
      config.pop('input_fields', None), available)
  _check_search_parameters(config)
  _check_restriction_template(
      config.get('metadata_restriction_template'), metadata_fields)
  batching = {
      name: config.pop(name)
      for name in ('min_batch_size', 'max_batch_size') if name in config
  }
  handler = BigQueryVectorSearchEnrichmentHandler(
      BigQueryVectorSearchParameters(**config), **batching)

  return (
      pcoll
      | 'ToEmbeddableItem' >> beam.Map(
          _row_to_item, embedding_field, metadata_fields)
      | Enrichment(source_handler=handler, timeout=timeout)
      | 'ToRow' >> beam.Map(_item_to_row, available).with_output_types(
          RowTypeConstraint.from_fields([*schema, (_ENRICHMENT_DATA, Any)])))


@beam.ptransform.ptransform_fn
def enrichment_transform(
    pcoll,
    enrichment_handler: str,
    handler_config: dict[str, Any],
    timeout: Optional[float] = 30):
  # pylint: disable=line-too-long

  """
    The Enrichment transform allows one to dynamically enhance elements in a
    pipeline by performing key-value lookups against external services like
    APIs or databases.

    Example using BigTable: ::

        - type: Enrichment
          config:
            enrichment_handler: 'BigTable'
            handler_config:
              project_id: 'apache-beam-testing'
              instance_id: 'beam-test'
              table_id: 'bigtable-enrichment-test'
              row_key: 'product_id'
            timeout: 30

    Example using BigQueryVectorSearch: ::

        - type: Enrichment
          config:
            enrichment_handler: 'BigQueryVectorSearch'
            handler_config:
              project: 'my-project'
              table_name: 'my-project.my_dataset.embeddings'
              embedding_column: 'embedding'
              columns: ['content']
              neighbor_count: 5
              metadata_restriction_template: "language = '{language}'"
              input_fields:
                embedding: 'query_embedding'
                metadata: ['language']

    For BigQueryVectorSearch, `input_fields` selects the input fields to use:
    `embedding` is the field with the query embedding, and `metadata` lists the
    fields that `metadata_restriction_template` can refer to. The other
    parameters are those of BigQueryVectorSearchParameters, plus the optional
    `min_batch_size` and `max_batch_size`. The output is the input row with an
    `enrichment_data` field added, which holds a list with one dictionary for
    each match, or an empty list if there are none. This field has no portable
    type, so use a Python MapToFields to extract typed fields from it, or to
    drop it, before a cross-language transform such as Sql.

    For more information on Enrichment, see the [Beam docs](
    https://beam.apache.org/documentation/transforms/python/elementwise/enrichment/).

    Args:
        enrichment_handler (str): Specifies the source from where data needs
          to be extracted into the pipeline for enriching data. One of
          "BigQuery", "BigQueryVectorSearch", "BigTable", "FeastFeatureStore" or
          "VertexAIFeatureStore".
        handler_config (str): Specifies the parameters for the respective
          enrichment_handler in a YAML/JSON format. To see the full set of
          handler_config parameters, see their corresponding doc pages:

            - [BigQueryEnrichmentHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.transforms.enrichment_handlers.bigquery.html#apache_beam.transforms.enrichment_handlers.bigquery.BigQueryEnrichmentHandler)
            - [BigQueryVectorSearchParameters](https://beam.apache.org/releases/pydoc/current/apache_beam.ml.rag.enrichment.bigquery_vector_search.html#apache_beam.ml.rag.enrichment.bigquery_vector_search.BigQueryVectorSearchParameters)
            - [BigTableEnrichmentHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.transforms.enrichment_handlers.bigtable.html#apache_beam.transforms.enrichment_handlers.bigtable.BigTableEnrichmentHandler)
            - [FeastFeatureStoreEnrichmentHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.transforms.enrichment_handlers.feast_feature_store.html#apache_beam.transforms.enrichment_handlers.feast_feature_store.FeastFeatureStoreEnrichmentHandler)
            - [VertexAIFeatureStoreEnrichmentHandler](https://beam.apache.org/releases/pydoc/current/apache_beam.transforms.enrichment_handlers.vertex_ai_feature_store.html#apache_beam.transforms.enrichment_handlers.vertex_ai_feature_store.VertexAIFeatureStoreEnrichmentHandler)
        timeout (float): Timeout for source requests in seconds. Defaults to 30
          seconds.
    """
  options.YamlOptions.check_enabled(pcoll.pipeline, 'Enrichment')

  if not Enrichment:
    raise ValueError(
        f"gcp dependencies not installed. Cannot use {enrichment_handler} "
        f"handler. Please install using 'pip install apache-beam[gcp]'.")

  if (enrichment_handler == 'FeastFeatureStore' and
      not FeastFeatureStoreEnrichmentHandler):
    raise ValueError(
        "FeastFeatureStore handler requires 'feast' package to be installed. " +
        "Please install using 'pip install feast[gcp]' and try again.")

  if enrichment_handler == 'BigQueryVectorSearch':
    return _bigquery_vector_search(pcoll, handler_config, timeout)

  handler_map = {
      'BigQuery': BigQueryEnrichmentHandler,
      'BigTable': BigTableEnrichmentHandler,
      'FeastFeatureStore': FeastFeatureStoreEnrichmentHandler,
      'VertexAIFeatureStore': VertexAIFeatureStoreEnrichmentHandler
  }

  if enrichment_handler not in handler_map:
    raise ValueError(f"Unknown enrichment source: {enrichment_handler}")

  handler = handler_map[enrichment_handler](**handler_config)
  return pcoll | Enrichment(source_handler=handler, timeout=timeout)
