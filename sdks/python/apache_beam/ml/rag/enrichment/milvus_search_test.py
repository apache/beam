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
import unittest
from unittest import mock

from parameterized import parameterized

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to

try:
  from apache_beam.ml.rag.enrichment.milvus_search import HybridSearchParameters
  from apache_beam.ml.rag.enrichment.milvus_search import KeywordSearchParameters
  from apache_beam.ml.rag.enrichment.milvus_search import MilvusBaseRanker
  from apache_beam.ml.rag.enrichment.milvus_search import MilvusCollectionLoadParameters
  from apache_beam.ml.rag.enrichment.milvus_search import MilvusConnectionParameters
  from apache_beam.ml.rag.enrichment.milvus_search import MilvusSearchEnrichmentHandler
  from apache_beam.ml.rag.enrichment.milvus_search import MilvusSearchParameters
  from apache_beam.ml.rag.enrichment.milvus_search import VectorSearchParameters
  from apache_beam.ml.rag.enrichment.milvus_search import join_fn
  from apache_beam.ml.rag.enrichment.milvus_search import unpack_dataclass_with_kwargs
  from apache_beam.ml.rag.types import Chunk
  from apache_beam.ml.rag.types import Content
  from apache_beam.ml.rag.types import EmbeddableItem
  from apache_beam.ml.rag.types import Embedding
  from apache_beam.transforms.enrichment import Enrichment
except ImportError as e:
  raise unittest.SkipTest(f'Milvus dependencies not installed: {str(e)}')


class MockRanker(MilvusBaseRanker):
  def dict(self):
    return {"name": "mock_ranker"}


class TestMilvusSearchEnrichment(unittest.TestCase):
  """Unit tests for general search functionality in the Enrichment Handler."""
  def test_invalid_connection_parameters(self):
    """Test validation errors for invalid connection parameters."""
    # Empty URI in connection parameters.
    with self.assertRaises(ValueError) as context:
      connection_params = MilvusConnectionParameters(uri="")
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=VectorSearchParameters(anns_field="embedding"))
      collection_load_params = MilvusCollectionLoadParameters()

      _ = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

    self.assertIn(
        "URI must be provided for Milvus connection", str(context.exception))

  @parameterized.expand([
      # Empty collection name.
      (
          lambda: MilvusSearchParameters(
              collection_name="",
              search_strategy=VectorSearchParameters(anns_field="embedding")),
          "Collection name must be provided"
      ),
      # Missing search strategy.
      (
          lambda: MilvusSearchParameters(
              collection_name="test_collection",
              search_strategy=None),  # type: ignore[arg-type]
          "Search strategy must be provided"
      ),
  ])
  def test_invalid_search_parameters(self, create_params, expected_error_msg):
    """Test validation errors for invalid general search parameters."""
    with self.assertRaises(ValueError) as context:
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      search_params = create_params()
      collection_load_params = MilvusCollectionLoadParameters()

      _ = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

    self.assertIn(expected_error_msg, str(context.exception))

  def test_unpack_dataclass_with_kwargs(self):
    """Test the unpack_dataclass_with_kwargs function."""
    # Create a test dataclass instance.
    connection_params = MilvusConnectionParameters(
        uri="http://localhost:19530",
        user="test_user",
        kwargs={"custom_param": "value"})

    # Call the actual function.
    result = unpack_dataclass_with_kwargs(connection_params)

    # Verify the function correctly unpacks the dataclass and merges kwargs.
    self.assertEqual(result["uri"], "http://localhost:19530")
    self.assertEqual(result["user"], "test_user")
    self.assertEqual(result["custom_param"], "value")

    # Verify that kwargs take precedence over existing attributes.
    connection_params_with_override = MilvusConnectionParameters(
        uri="http://localhost:19530",
        user="test_user",
        kwargs={"user": "override_user"})

    result_with_override = unpack_dataclass_with_kwargs(
        connection_params_with_override)
    self.assertEqual(result_with_override["user"], "override_user")


class TestMilvusVectorSearchEnrichment(unittest.TestCase):
  """Unit tests specific to vector search functionality"""

  @parameterized.expand([
      # Negative limit in vector search parameters.
      (
          lambda: VectorSearchParameters(anns_field="embedding", limit=-1),
          "Search limit must be positive, got -1"
      ),
      # Missing anns_field in vector search parameters.
      (
          lambda: VectorSearchParameters(anns_field=None),  # type: ignore[arg-type]
          "Approximate Nearest Neighbor Search (ANNS) field must be provided"
      ),
  ])
  def test_invalid_search_parameters(self, create_params, expected_error_msg):
    """Test validation errors for invalid vector search parameters."""
    with self.assertRaises(ValueError) as context:
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      vector_search_params = create_params()
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=vector_search_params)
      collection_load_params = MilvusCollectionLoadParameters()

      _ = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

    self.assertIn(expected_error_msg, str(context.exception))

  def test_missing_dense_embedding(self):
    with self.assertRaises(ValueError) as context:
      chunk = Chunk(
          id=1, content=None, embedding=Embedding(dense_embedding=None))
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      vector_search_params = VectorSearchParameters(anns_field="embedding")
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=vector_search_params)
      collection_load_params = MilvusCollectionLoadParameters()
      handler = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

      _ = handler._get_vector_search_data(chunk)

    err_msg = "Item 1 missing dense embedding required for vector search"
    self.assertIn(err_msg, str(context.exception))


class TestMilvusKeywordSearchEnrichment(unittest.TestCase):
  """Unit tests specific to keyword search functionality"""

  @parameterized.expand([
      # Negative limit in keyword search parameters.
      (
          lambda: KeywordSearchParameters(
              anns_field="sparse_embedding", limit=-1),
          "Search limit must be positive, got -1"
      ),
      # Missing anns_field in keyword search parameters.
      (
          lambda: KeywordSearchParameters(anns_field=None),  # type: ignore[arg-type]
          "Approximate Nearest Neighbor Search (ANNS) field must be provided"
      ),
  ])
  def test_invalid_search_parameters(self, create_params, expected_error_msg):
    """Test validation errors for invalid keyword search parameters."""
    with self.assertRaises(ValueError) as context:
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      keyword_search_params = create_params()
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=keyword_search_params)
      collection_load_params = MilvusCollectionLoadParameters()

      _ = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

    self.assertIn(expected_error_msg, str(context.exception))

  def test_missing_text_content_and_sparse_embedding(self):
    with self.assertRaises(ValueError) as context:
      chunk = Chunk(
          id=1,
          content=Content(text=None),
          embedding=Embedding(sparse_embedding=None))
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      vector_search_params = VectorSearchParameters(anns_field="embedding")
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=vector_search_params)
      collection_load_params = MilvusCollectionLoadParameters()
      handler = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

      _ = handler._get_keyword_search_data(chunk)

    err_msg = (
        "Item 1 missing both text content and sparse embedding "
        "required for keyword search")
    self.assertIn(err_msg, str(context.exception))

  def test_missing_text_content_only(self):
    try:
      chunk = Chunk(
          id=1,
          content=Content(text=None),
          embedding=Embedding(
              sparse_embedding=([1, 2, 3, 4], [0.05, 0.41, 0.05, 0.41])))
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      vector_search_params = VectorSearchParameters(anns_field="embedding")
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=vector_search_params)
      collection_load_params = MilvusCollectionLoadParameters()
      handler = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

      _ = handler._get_keyword_search_data(chunk)
    except Exception as e:
      self.fail(f"raised an unexpected exception: {e}")

  def test_missing_sparse_embedding_only(self):
    try:
      chunk = Chunk(
          id=1,
          content=Content(text="what is apache beam?"),
          embedding=Embedding(sparse_embedding=None))
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      vector_search_params = VectorSearchParameters(anns_field="embedding")
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=vector_search_params)
      collection_load_params = MilvusCollectionLoadParameters()
      handler = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

      _ = handler._get_keyword_search_data(chunk)
    except Exception as e:
      self.fail(f"raised an unexpected exception: {e}")
    pass


class TestMilvusHybridSearchEnrichment(unittest.TestCase):
  """Tests specific to hybrid search functionality"""

  @parameterized.expand([
      # Missing vector in hybrid search parameters.
      (
          lambda: HybridSearchParameters(
              vector=None,  # type: ignore[arg-type]
              keyword=KeywordSearchParameters(anns_field="sparse_embedding"),
              ranker=MockRanker()),
          "Vector and keyword search parameters must be provided for hybrid "
          "search"
      ),
      # Missing keyword in hybrid search parameters.
      (
          lambda: HybridSearchParameters(
              vector=VectorSearchParameters(anns_field="embedding"),
              keyword=None,  # type: ignore[arg-type]
              ranker=MockRanker()),
          "Vector and keyword search parameters must be provided for hybrid "
          "search"
      ),
      # Missing ranker in hybrid search parameters.
      (
          lambda: HybridSearchParameters(
              vector=VectorSearchParameters(anns_field="embedding"),
              keyword=KeywordSearchParameters(anns_field="sparse_embedding"),
              ranker=None),  # type: ignore[arg-type]
          "Ranker must be provided for hybrid search"
      ),
      # Negative limit in hybrid search parameters.
      (
          lambda: HybridSearchParameters(
              vector=VectorSearchParameters(anns_field="embedding"),
              keyword=KeywordSearchParameters(anns_field="sparse_embedding"),
              ranker=MockRanker(),
              limit=-1),
          "Search limit must be positive, got -1"
      ),
  ])
  def test_invalid_search_parameters(self, create_params, expected_error_msg):
    """Test validation errors for invalid hybrid search parameters."""
    with self.assertRaises(ValueError) as context:
      connection_params = MilvusConnectionParameters(
          uri="http://localhost:19530")
      hybrid_search_params = create_params()
      search_params = MilvusSearchParameters(
          collection_name="test_collection",
          search_strategy=hybrid_search_params)
      collection_load_params = MilvusCollectionLoadParameters()

      _ = MilvusSearchEnrichmentHandler(
          connection_parameters=connection_params,
          search_parameters=search_params,
          collection_load_parameters=collection_load_params)

    self.assertIn(expected_error_msg, str(context.exception))


def _items_with_shared_metadata(unused_element):
  metadata = {'source': 'doc'}
  return [
      EmbeddableItem(
          id=str(i),
          content=Content(text=f'question {i}'),
          index=i,
          embedding=Embedding(dense_embedding=[float(i), 0.5]),
          metadata=metadata) for i in range(3)
  ]


class TestMilvusSearchJoin(unittest.TestCase):
  @parameterized.expand([(metadata, search_result) for metadata in ({}, {
      'source': 'doc'
  }, {
      'source': 'doc', 'enrichment_data': {
          'previous': True
      }
  }) for search_result in ({}, {
      'id': ['neighbor'], 'distance': [0.1], 'fields': [{
          'content': 'neighbor'
      }]
  })])
  def test_join_fn_preserves_input(self, metadata, search_result):
    metadata = dict(metadata)
    original_metadata = dict(metadata)
    item = EmbeddableItem(
        id='query',
        content=Content(text='question', image=b'image'),
        index=7,
        embedding=Embedding(
            dense_embedding=[0.1, 0.2], sparse_embedding=([1, 3], [0.4, 0.6])),
        metadata=metadata)

    joined = join_fn(item, search_result)

    self.assertEqual(
        joined.metadata, {
            **original_metadata, 'enrichment_data': search_result
        })
    self.assertIsNot(joined, item)
    self.assertIsNot(joined.metadata, metadata)
    self.assertIs(item.metadata, metadata)
    self.assertEqual(item.metadata, original_metadata)
    self.assertEqual(joined.id, item.id)
    self.assertEqual(joined.index, item.index)
    self.assertEqual(joined.content, item.content)
    self.assertEqual(joined.embedding, item.embedding)

  def test_join_fn_shared_metadata(self):
    items = _items_with_shared_metadata(None)
    search_results = [{
        'id': [item.id],
        'distance': [0.1],
        'fields': [{
            'content': f'neighbor-{item.id}'
        }]
    } for item in items]

    joined = [
        join_fn(item, result) for item, result in zip(items, search_results)
    ]

    self.assertEqual([item.metadata['enrichment_data'] for item in joined],
                     search_results)
    self.assertEqual(items[0].metadata, {'source': 'doc'})
    for i, item in enumerate(joined):
      self.assertIsNot(item.metadata, items[i].metadata)
      for other in joined[i + 1:]:
        self.assertIsNot(item.metadata, other.metadata)

  def test_join_fn_repeated_enrichment(self):
    item = EmbeddableItem(
        content=Content(text='question'), metadata={'source': 'doc'})
    first_result = {'id': ['neighbor'], 'distance': [0.1], 'fields': []}

    first = join_fn(item, first_result)
    join_fn(item, {})
    join_fn(first, {})

    self.assertEqual(item.metadata, {'source': 'doc'})
    self.assertEqual(
        first.metadata, {
            'source': 'doc', 'enrichment_data': first_result
        })

  @mock.patch('apache_beam.ml.rag.enrichment.milvus_search.MilvusClient')
  def test_enrichment_with_shared_metadata_direct_runner(self, client_class):
    client_class.return_value.search.return_value = [[
        mock.Mock(id=str(i), distance=0.1, fields={'content': f'neighbor-{i}'})
    ] for i in range(3)]
    handler = MilvusSearchEnrichmentHandler(
        MilvusConnectionParameters(uri='http://localhost:19530'),
        MilvusSearchParameters(
            collection_name='test_collection',
            search_strategy=VectorSearchParameters(anns_field='embedding')),
        collection_load_parameters=None,
        min_batch_size=3,
        max_batch_size=3)
    expected = [(
        item.id,
        {
            'source': 'doc',
            'enrichment_data': {
                'id': [item.id],
                'distance': [0.1],
                'fields': [{
                    'content': f'neighbor-{item.id}'
                }]
            }
        }) for item in _items_with_shared_metadata(None)]

    # Create aliases on the worker, then retain all joins in a downstream batch.
    # Serializing each item before enrichment could hide metadata aliasing.
    # Keep client patches in process and avoid runner auto-selection of Prism.
    with TestPipeline(runner='BundleBasedDirectRunner') as pipeline:
      actual = (
          pipeline
          | beam.Create([None])
          | beam.FlatMap(_items_with_shared_metadata)
          | Enrichment(handler)
          | beam.BatchElements(min_batch_size=3, max_batch_size=3)
          | beam.FlatMap(
              lambda batch: [(item.id, item.metadata) for item in batch]))
      assert_that(actual, equal_to(expected))


if __name__ == '__main__':
  unittest.main()
