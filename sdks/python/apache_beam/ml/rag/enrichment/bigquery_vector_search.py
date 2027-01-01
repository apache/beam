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
import logging
import math
import re
import string
from collections import defaultdict
from dataclasses import dataclass
from dataclasses import replace
from typing import Any
from typing import Callable
from typing import Optional
from typing import Union

from google.cloud import bigquery

from apache_beam.ml.rag.types import EmbeddableItem
from apache_beam.transforms.enrichment import EnrichmentSourceHandler

_LOGGER = logging.getLogger(__name__)

_NUMERIC_LITERAL_RE = re.compile(
    r'[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?', re.ASCII)
_STRING_ESCAPES = {
    '\\': '\\\\', "'": "\\'", '"': '\\"', '\n': '\\n', '\r': '\\r'
}


def _escape_string_literal(value: str) -> str:
  """Returns value encoded as the contents of a quoted BigQuery string."""
  return re.sub(
      r'[\\\'"\x00-\x1f\x7f]',
      lambda m: _STRING_ESCAPES.get(m.group(), f'\\x{ord(m.group()):02x}'),
      value)


def _quote_after(text: str, quote: Optional[str]) -> Optional[str]:
  """Returns the open quote (', " or `) after text, starting from quote.

  Raises ValueError for comment markers outside quotes, or a backslash at the
  end of text inside quotes.
  """
  i = 0
  while i < len(text):
    c = text[i]
    if quote:
      # Inside a literal, a backslash escapes the next character.
      if c == '\\':
        if i + 1 == len(text):
          raise ValueError('A placeholder cannot follow a backslash.')
        i += 1
      elif c == quote:
        quote = None  # The matching quote closes the literal.
    elif c in '\'"`':
      quote = c  # An opening quote starts a literal.
    elif c == '#' or text.startswith(('--', '/*'), i):
      raise ValueError(
          'Comments are not supported in metadata_restriction_template.')
    i += 1
  return quote


def _render_restriction_template(
    template: str, metadata: dict[str, Any]) -> str:
  """Formats template like str.format, rendering values as SQL literals.

  Values inside '...' or "..." are escaped as string contents (None and bytes
  are rejected). Values outside quotes must render as a finite number or
  boolean; negative numbers are wrapped in parentheses. Comments, backticks
  and triple quotes raise ValueError.
  """
  formatter = string.Formatter()
  parts = []
  quote = None
  for literal, field, spec, conversion in formatter.parse(template):
    parts.append(literal)
    # Quote state just before this placeholder, from the template text only.
    quote = _quote_after(literal, quote)
    if field is None:
      continue  # Trailing text with no placeholder.
    # Resolve and format the value the same way str.format does.
    value, _ = formatter.get_field(field, (), metadata)
    text = formatter.format_field(
        formatter.convert_field(value, conversion), spec or '')
    if quote in ("'", '"'):
      # Inside a string literal.
      if value is None or isinstance(value, bytes):
        raise ValueError(f'Unsupported value type for {field!r}.')
      parts.append(_escape_string_literal(text))
    elif quote:
      raise ValueError(f'Placeholder {field!r} inside backticks.')
    # Outside quotes.
    elif _NUMERIC_LITERAL_RE.fullmatch(text) or (text.isascii() and text.upper()
                                                 in ('TRUE', 'FALSE')):
      parts.append(f'({text})' if text.startswith('-') else text)
    else:
      raise ValueError(f'Unquoted placeholder {field!r} must be a number.')
  rendered = ''.join(parts)
  # Checked after rendering: an empty value between quotes can form '''.
  if "'''" in rendered or '"""' in rendered:
    raise ValueError('Triple-quoted strings are not supported in templates.')
  return rendered


@dataclass
class BigQueryVectorSearchParameters:
  """Parameters for configuring BigQuery vector similarity search.

    This class is used by BigQueryVectorSearchEnrichmentHandler to perform
    vector similarity search using BigQuery's VECTOR_SEARCH function. It
    processes :class:`~apache_beam.ml.rag.types.EmbeddableItem` objects that
    contain :class:`~apache_beam.ml.rag.types.Embedding` and returns similar
    vectors from a BigQuery table.

    BigQueryVectorSearchEnrichmentHandler is used with
    :class:`~apache_beam.transforms.enrichment.Enrichment` transform to enrich
    EmbeddableItems with similar content from a vector database. For example:

    >>> # Create search parameters
    >>> params = BigQueryVectorSearchParameters(
    ...     table_name='project.dataset.embeddings',
    ...     embedding_column='embedding',
    ...     columns=['content'],
    ...     neighbor_count=5
    ... )
    >>> # Use in pipeline
    >>> enriched = (
    ...     embeddable_items
    ...     | "Generate Embeddings" >> MLTransform(...)
    ...     | "Find Similar" >> Enrichment(
    ...         BigQueryVectorSearchEnrichmentHandler(
    ...             project='my-project',
    ...             vector_search_parameters=params
    ...         )
    ...     )
    ... )

    BigQueryVectorSearchParameters encapsulates the configuration needed to
    perform vector similarity search using BigQuery's VECTOR_SEARCH function.
    It handles formatting the query with proper embedding vectors and metadata
    restrictions.

    Example with flattened metadata column:
    
    Table schema::

        embedding: ARRAY<FLOAT64>  # Vector embedding
        content: STRING           # Document content
        language: STRING          # Direct metadata column

    Code::

        >>> params = BigQueryVectorSearchParameters(
        ...     table_name='project.dataset.embeddings',
        ...     embedding_column='embedding',
        ...     columns=['content', 'language'],
        ...     neighbor_count=5,
        ...     # For column 'language', value comes from 
        ...     # embeddable_item.metadata['language']
        ...     metadata_restriction_template="language = '{language}'"
        ... )
        >>> # When processing a embeddable_item with
        >>> # metadata={'language': 'en'}, generates: WHERE language = 'en'

    Example with nested repeated metadata:
    
    Table schema::

        embedding: ARRAY<FLOAT64>  # Vector embedding
        content: STRING           # Document content
        metadata: ARRAY<STRUCT>   # Nested repeated metadata
          key: STRING,
          value: STRING
        >>

    Code::

        >>> params = BigQueryVectorSearchParameters(
        ...     table_name='project.dataset.embeddings',
        ...     embedding_column='embedding',
        ...     columns=['content', 'metadata'],
        ...     neighbor_count=5,
        ...     # check_metadata(field_name, key_to_search,
        ...     # value_from_embeddable_item)
        ...     metadata_restriction_template=(
        ...         "check_metadata(metadata, 'language', '{language}')"
        ...     )
        ... )
        >>> # When processing a embeddable_item with
        >>> # metadata={'language': 'en'},
        >>> # generates: WHERE check_metadata(metadata, 'language', 'en')
        >>> # Searches for {key: 'language', value: 'en'} in metadata array

    Args:
        project: GCP project ID containing the BigQuery dataset
        table_name: Fully qualified BigQuery table name containing vectors.
        embedding_column: Column name containing the embedding vectors.
        columns: List of columns to retrieve from matched vectors.
        neighbor_count: Number of similar vectors to return (top-k).
        metadata_restriction_template: Template string or callable for filtering
            vectors. Template string supports two formats:
            
            1. For flattened metadata columns: 
               ``column_name = '{metadata_key}'`` where column_name is the 
               BigQuery column and metadata_key is used to get the value from 
               embeddable_item.metadata[metadata_key].
            2. For nested repeated metadata (ARRAY<STRUCT<key,value>>):
               ``check_metadata(field_name, 'key_to_match', '{metadata_key}')``
               where field_name is the ARRAY<STRUCT> column in BigQuery,
               key_to_match is the literal key to search for in the array, and
               metadata_key is used to get value from
               embeddable_item.metadata[metadata_key].
            
            Multiple conditions can be combined using AND/OR operators. For
            example::
            
                >>> # Combine metadata check with column filter
                >>> template = (
                ...     "check_metadata(metadata, 'language', '{language}') "
                ...     "AND source = '{source}'"
                ... )
                >>> # When embeddable_item.metadata = {'language': 'en',
                >>> # 'source': 'web'}
                >>> # Generates: WHERE 
                >>> #             check_metadata(metadata, 'language', 'en')
                >>> #           AND source = 'web'

            Template values inside quotes (e.g. ``'{language}'``) are
            escaped as string contents; values outside quotes must be
            numbers or booleans. A callable's result is used verbatim.
        
        distance_type: Optional distance metric to use. Supported values:
            COSINE (default), EUCLIDEAN, or DOT_PRODUCT.
        options: Optional dictionary of additional VECTOR_SEARCH options.
        include_distance: Reurns the vector search similarity score if True.
    """
  project: str
  table_name: str
  embedding_column: str
  columns: list[str]
  neighbor_count: int
  metadata_restriction_template: Optional[Union[str,
                                                Callable[[EmbeddableItem],
                                                         str]]] = None
  distance_type: Optional[str] = None
  options: Optional[dict[str, Any]] = None
  include_distance: bool = False

  def _format_restrict(self, item: EmbeddableItem) -> str:
    assert self.metadata_restriction_template is not None, (
        "metadata_restriction_template cannot be None when formatting. "
        "This indicates a logical error in the code."
    )

    if callable(self.metadata_restriction_template):
      return self.metadata_restriction_template(item)
    return _render_restriction_template(
        self.metadata_restriction_template, item.metadata)

  def format_query(self, items: list[EmbeddableItem]) -> str:
    """Format the vector search query template."""
    base_columns_str = ", ".join(f"base.{col}" for col in self.columns)
    select_columns = list(self.columns)
    normalized_embedding_col = (
        self.embedding_column.strip().strip("`").lower())
    if not any(col.strip().strip("`").lower() == normalized_embedding_col
               for col in select_columns):
      select_columns.append(self.embedding_column)
    select_columns_str = ", ".join(select_columns)
    distance_clause = (
        f", distance_type => '{self.distance_type}'"
        if self.distance_type else "")
    if self.options:
      escaped_options = (
          json.dumps(self.options,
                     allow_nan=False).replace("\\", "\\\\").replace("'", "\\'"))
      options_clause = f", options => '{escaped_options}'"
    else:
      options_clause = ""

    # Create metadata check function only if needed
    metadata_fn = """
        CREATE TEMP FUNCTION check_metadata(
          metadata ARRAY<STRUCT<key STRING, value STRING>>, 
          search_key STRING, 
          search_value STRING
        ) 
        AS ((
            SELECT COUNT(*) > 0 
            FROM UNNEST(metadata) 
            WHERE key = search_key AND value = search_value
        ));
    """ if self.metadata_restriction_template else ""

    # Group items by their metadata conditions. Each item is identified in the
    # query by its position in ``items`` so that results can be mapped back
    # to the originating item, even when several items share the same id.
    condition_groups = defaultdict(list)
    if self.metadata_restriction_template:
      for idx, item in enumerate(items):
        condition = self._format_restrict(item)
        condition_groups[condition].append((idx, item))
    else:
      # No metadata filtering - all items in one group
      condition_groups[""] = list(enumerate(items))

    # Generate VECTOR_SEARCH subqueries for each condition group
    vector_searches = []
    for condition, group_items in condition_groups.items():
      # Create embeddings subquery for this group
      embedding_unions = []
      for idx, item in group_items:
        if not item.dense_embedding:
          raise ValueError(f"Item {item.id} missing embedding")
        embedding = [float(x) for x in item.dense_embedding]
        # nan/inf would render as bare identifiers in SQL.
        if not all(math.isfinite(x) for x in embedding):
          raise ValueError(f"Item {item.id} has non-finite embedding values")
        embedding_str = (
            f"SELECT {idx} as idx, "
            f"{embedding} "
            f"as embedding")
        embedding_unions.append(embedding_str)
      group_embeddings = " UNION ALL ".join(embedding_unions)

      where_clause = f"WHERE {condition}" if condition else ""
      # Create VECTOR_SEARCH for this condition group
      vector_search = f"""
            SELECT 
                query.idx,
                ARRAY_AGG(
                    STRUCT({"distance, " if self.include_distance else ""}\
 {base_columns_str})
                ) as chunks
            FROM VECTOR_SEARCH(
                (SELECT {select_columns_str}
                 FROM `{self.table_name}`
                 {where_clause}),
                '{self.embedding_column}',
                (SELECT * FROM ({group_embeddings})),
                top_k => {self.neighbor_count}
                {distance_clause}
                {options_clause}
            )
            GROUP BY query.idx
        """
      vector_searches.append(vector_search)

    # Combine all vector searches
    combined_searches = " UNION ALL ".join(vector_searches)

    return f"""
        {metadata_fn}

        {combined_searches}
    """


class BigQueryVectorSearchEnrichmentHandler(
    EnrichmentSourceHandler[Union[EmbeddableItem, list[EmbeddableItem]],
                            list[tuple[EmbeddableItem, dict[str, Any]]]]):
  """Enrichment handler that performs vector similarity search using BigQuery.
  
  This handler enriches EmbeddableItems by finding similar vectors in a
  BigQuery table using the VECTOR_SEARCH function. It supports batching
  requests for efficiency and preserves the original metadata while adding
  the search results.

  Example:
      >>> from apache_beam.ml.rag.types import EmbeddableItem
      >>> from apache_beam.ml.rag.types import Content, Embedding
      >>> 
      >>> # Configure vector search
      >>> params = BigQueryVectorSearchParameters(
      ...     table_name='project.dataset.embeddings',
      ...     embedding_column='embedding',
      ...     columns=['content', 'metadata'],
      ...     neighbor_count=2,
      ...     metadata_restriction_template="language = '{language}'"
      ... )
      >>> 
      >>> # Create handler
      >>> handler = BigQueryVectorSearchEnrichmentHandler(
      ...     project='my-project',
      ...     vector_search_parameters=params,
      ...     min_batch_size=100,
      ...     max_batch_size=1000
      ... )
      >>> 
      >>> # Use in pipeline
      >>> with beam.Pipeline() as p:
      ...     enriched = (
      ...         p 
      ...         | beam.Create([
      ...             EmbeddableItem(
      ...                 id='query1',
      ...                 embedding=Embedding(dense_embedding=[0.1, 0.2, 0.3]),
      ...                 content=Content(text='test query'),
      ...                 metadata={'language': 'en'}
      ...             )
      ...         ])
      ...         | Enrichment(handler)
      ...     )

  Args:
      vector_search_parameters: Configuration for the vector search query
      min_batch_size: Minimum number of items to process in one batch
      max_batch_size: Maximum number of items to process in one batch
      log_query: Debug option to log the BigQuery query
      **kwargs: Additional arguments passed to bigquery.Client

  The handler will:
  1. Batch incoming embeddable_items according to batch size parameters
  2. Format and execute vector search query for each batch
  3. Join results back to original embeddable_items
  4. Return tuples of (original_embeddable_item, search_results)
  """
  def __init__(
      self,
      vector_search_parameters: BigQueryVectorSearchParameters,
      *,
      min_batch_size: int = 1,
      max_batch_size: int = 1000,
      log_query=False,
      **kwargs):
    self.project = vector_search_parameters.project
    self.vector_search_parameters = vector_search_parameters
    self.kwargs = kwargs
    self._batching_kwargs = {
        'min_batch_size': min_batch_size, 'max_batch_size': max_batch_size
    }
    self.join_fn = join_fn
    self.use_custom_types = True
    self.log_query = log_query

  def __enter__(self):
    self.client = bigquery.Client(project=self.project, **self.kwargs)

  def __call__(
      self,
      request: Union[EmbeddableItem, list[EmbeddableItem]],
      *args,
      **kwargs) -> list[tuple[EmbeddableItem, dict[str, Any]]]:
    """Process request(s) using BigQuery vector search.
        
        Args:
            request: Single EmbeddableItem with embedding or list of
            EmbeddableItems with embeddings to process

        Returns:
            EmbeddableItem(s) where metadata['enrichment_output'] contains
            the data retrieved via BigQuery VECTOR_SEARCH.
        """
    # Convert single request to list for uniform processing
    requests = request if isinstance(request, list) else [request]

    # Generate and execute query
    query = self.vector_search_parameters.format_query(requests)
    if self.log_query:
      _LOGGER.info("Executing query %s", query)
    query_job = self.client.query(query)
    results = query_job.result()

    # Rows are keyed by the position of the request in the batch.
    results_by_idx = {}
    for result_row in results:
      result_dict = dict(result_row.items())
      results_by_idx[result_dict.pop('idx')] = result_dict

    # Return all embeddable_items in original order, with empty results if
    # no matches
    response = []
    for idx, embeddable_item in enumerate(requests):
      result_dict = results_by_idx.get(idx)
      if result_dict is None:
        result_dict = {}
      else:
        result_dict = {'id': embeddable_item.id, **result_dict}
      response.append((embeddable_item, result_dict))

    return response

  def __exit__(self, exc_type, exc_val, exc_tb):
    self.client.close()

  def batch_elements_kwargs(self) -> dict[str, int]:
    """Returns kwargs for beam.BatchElements."""
    return self._batching_kwargs


def join_fn(left: EmbeddableItem, right: dict[str, Any]) -> EmbeddableItem:
  return replace(left, metadata={**left.metadata, 'enrichment_data': right})
