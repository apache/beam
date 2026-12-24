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

import datetime
import json
import re
import unittest
from unittest import mock

import numpy as np
from parameterized import parameterized

import apache_beam as beam
from apache_beam.ml.rag.types import Content
from apache_beam.ml.rag.types import EmbeddableItem
from apache_beam.ml.rag.types import Embedding
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to

# pylint: disable=ungrouped-imports
try:
  from apache_beam.ml.rag.enrichment.bigquery_vector_search import BigQueryVectorSearchEnrichmentHandler
  from apache_beam.ml.rag.enrichment.bigquery_vector_search import BigQueryVectorSearchParameters
  from apache_beam.ml.rag.enrichment.bigquery_vector_search import join_fn
  from apache_beam.transforms.enrichment import Enrichment
except ImportError:
  raise unittest.SkipTest('BigQuery dependencies not installed')


class BigQueryVectorSearchParametersTest(unittest.TestCase):
  def setUp(self):
    self.item = EmbeddableItem(
        id='1',
        content=Content(text='hello'),
        embedding=Embedding(dense_embedding=[0.1, 0.2]),
        metadata={'language': 'en'})

  def test_format_query_serializes_options_as_json_string(self):
    options = {'use_brute_force': True, 'fraction_lists_to_search': 0.01}
    params = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content'],
        neighbor_count=5,
        options=options)

    query = params.format_query([self.item])
    expected_json = json.dumps(options)
    self.assertIn(f", options => '{expected_json}'", query)

    match = re.search(r"options => '([^']+)'", query)
    assert match is not None
    self.assertEqual(json.loads(match.group(1)), options)

  def test_format_query_escapes_special_chars_in_options(self):
    options = {'note': "it's a \\test"}
    params = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content'],
        neighbor_count=5,
        options=options)

    query = params.format_query([self.item])
    self.assertIn(", options => '{\"note\": \"it\\'s a \\\\\\\\test\"}'", query)

  def test_format_query_omits_options_when_none_or_empty(self):
    params_none = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content'],
        neighbor_count=5,
        options=None)
    self.assertNotIn('options =>', params_none.format_query([self.item]))

    params_empty = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content'],
        neighbor_count=5,
        options={})
    self.assertNotIn('options =>', params_empty.format_query([self.item]))

  def test_format_query_deduplicates_embedding_column_in_subquery(self):
    params = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content', 'embedding'],
        neighbor_count=5)

    query = params.format_query([self.item])
    self.assertIn('(SELECT content, embedding\n', query)
    self.assertNotIn('embedding, embedding', query)
    self.assertIn('base.content, base.embedding', query)

  def test_format_query_appends_embedding_column_when_not_in_columns(self):
    params = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content', 'metadata'],
        neighbor_count=5)

    query = params.format_query([self.item])
    self.assertIn('(SELECT content, metadata, embedding\n', query)
    self.assertIn('base.content, base.metadata', query)

  def test_format_query_with_distance_type_and_include_distance(self):
    params = BigQueryVectorSearchParameters(
        project='my-proj',
        table_name='my-proj.ds.tbl',
        embedding_column='embedding',
        columns=['content'],
        neighbor_count=3,
        distance_type='COSINE',
        include_distance=True)

    query = params.format_query([self.item])
    self.assertIn("distance_type => 'COSINE'", query)
    self.assertRegex(query, r'STRUCT\(distance,\s+base\.content\)')

  def test_format_query_deduplicates_case_and_backtick_embedding_column(self):
    for cols in (['content', 'Embedding'], ['content', '`embedding`']):
      params = BigQueryVectorSearchParameters(
          project='my-proj',
          table_name='my-proj.ds.tbl',
          embedding_column='embedding',
          columns=cols,
          neighbor_count=5)

      query = params.format_query([self.item])
      self.assertIn(f'(SELECT {cols[0]}, {cols[1]}\n', query)
      self.assertNotIn(f'{cols[1]}, embedding', query)

  def test_format_query_rejects_nan_and_inf_options(self):
    for bad_value in (float('nan'), float('inf'), float('-inf')):
      params = BigQueryVectorSearchParameters(
          project='my-proj',
          table_name='my-proj.ds.tbl',
          embedding_column='embedding',
          columns=['content'],
          neighbor_count=5,
          options={'fraction_lists_to_search': bad_value})

      with self.assertRaises(ValueError):
        params.format_query([self.item])


def _item(item_id='1', metadata=None, value=0.1):
  return EmbeddableItem(
      id=item_id,
      content=Content(text='hello'),
      embedding=Embedding(dense_embedding=[value, value]),
      metadata=metadata or {})


def _params(template=None):
  return BigQueryVectorSearchParameters(
      project='p',
      table_name='p.d.t',
      embedding_column='embedding',
      columns=['content'],
      neighbor_count=1,
      metadata_restriction_template=template)


class _FakeRow(dict):
  """Mimics bigquery.Row: supports items() and attribute access."""
  def __getattr__(self, name):
    return self[name]


class BigQueryVectorSearchQueryTest(unittest.TestCase):
  def test_query_identifies_items_by_batch_position(self):
    ids = ["it's", 'back\\slash', 'semi;colon']
    query = _params().format_query([_item(item_id=i) for i in ids])
    for item_id in ids:
      self.assertNotIn(item_id, query)
    self.assertIn('SELECT 2 as idx', query)
    self.assertIn('GROUP BY query.idx', query)

  def test_non_finite_embedding_values_raise(self):
    for value in [float('nan'), float('inf'), float('-inf')]:
      with self.subTest(value=value):
        with self.assertRaisesRegex(ValueError, 'non-finite'):
          _params().format_query([_item(value=value)])

  def test_handler_maps_results_by_batch_position(self):
    items = [_item('dup', value=0.1), _item('dup', value=0.9), _item('other')]

    def run_query(query):
      # Mirrors BigQuery output: one row per GROUP BY key of the query.
      if 'GROUP BY query.idx' in query:
        rows = [
            _FakeRow(idx=1, chunks=['second']),
            _FakeRow(idx=0, chunks=['first']),
        ]
      else:
        rows = [_FakeRow(id='dup', chunks=['first', 'second'])]
      job = mock.MagicMock()
      job.result.return_value = rows
      return job

    handler = BigQueryVectorSearchEnrichmentHandler(_params())
    handler.client = mock.MagicMock()
    handler.client.query.side_effect = run_query
    response = handler(items)

    self.assertEqual([r[0] for r in response], items)
    self.assertEqual(response[0][1], {'id': 'dup', 'chunks': ['first']})
    self.assertEqual(response[1][1], {'id': 'dup', 'chunks': ['second']})
    self.assertEqual(response[2][1], {})


class MetadataRestrictionTemplateTest(unittest.TestCase):
  def _restrict(self, template, **metadata):
    return _params(template)._format_restrict(_item(metadata=metadata))

  def test_quoted_placeholders_escape_string_values(self):
    cases = [
        ("lang = '{v}'", 'en', "lang = 'en'"),
        ("lang = '{v}'", "it's", "lang = 'it\\'s'"),
        ('lang = "{v}"', 'say "hi"', 'lang = "say \\"hi\\""'),
        ("lang = '{v}'", 'a\\b', "lang = 'a\\\\b'"),
        ("lang = '{v}'", 'a\nb', "lang = 'a\\nb'"),
        ("d = '{v}'", datetime.date(2024, 1, 2), "d = '2024-01-02'"),
    ]
    for template, value, expected in cases:
      with self.subTest(value=value):
        self.assertEqual(self._restrict(template, v=value), expected)

  def test_unquoted_placeholders_accept_numbers_and_booleans(self):
    # Regression guard: expected to pass with and without the change.
    self.assertEqual(
        self._restrict(
            'price >= {a} AND price < {b} AND ok = {c} AND n = {d}',
            a=1,
            b='2.5',
            c=True,
            d=np.int64(7)),
        'price >= 1 AND price < 2.5 AND ok = True AND n = 7')

  def test_unquoted_placeholders_require_numeric_values(self):
    self.assertEqual(self._restrict('price > 0 -{v}', v=-3), 'price > 0 -(-3)')
    for value in ['en', '1 OR x', float('nan'), 'FALſE', '٣']:
      with self.subTest(value=value):
        with self.assertRaises(ValueError):
          self._restrict('price > {v}', v=value)

  def test_unsupported_values_and_contexts_raise(self):
    for value in [None, b'en']:
      with self.subTest(value=value):
        with self.assertRaises(ValueError):
          self._restrict("lang = '{v}'", v=value)
    for template in ['`{v}` = 1', "lang = 'en' /* {v} */", "lang = '''{v}'''"]:
      with self.subTest(template=template):
        with self.assertRaises(ValueError):
          self._restrict(template, v='en')
    with self.subTest(template="lang = '{v}'' AND n = 1", v=''):
      with self.assertRaises(ValueError):
        self._restrict("lang = '{v}'' AND n = 1", v='')

  def test_callable_template_unchanged(self):
    # Regression guard: expected to pass with and without the change.
    params = _params(lambda item: f"price >= {item.metadata['p']}")
    self.assertEqual(
        params._format_restrict(_item(metadata={'p': 5})), 'price >= 5')


def _items_with_shared_metadata(unused_element):
  metadata = {'source': 'doc'}
  return [_item(str(i), metadata=metadata, value=float(i)) for i in range(3)]


class BigQueryVectorSearchJoinTest(unittest.TestCase):
  @parameterized.expand([(metadata, search_result) for metadata in ({}, {
      'source': 'doc'
  }, {
      'source': 'doc', 'enrichment_data': {
          'previous': True
      }
  }) for search_result in ({}, {
      'id': 'query', 'chunks': [{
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
        'id': item.id, 'chunks': [{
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
    first_result = {'id': 'query', 'chunks': []}

    first = join_fn(item, first_result)
    join_fn(item, {})
    join_fn(first, {})

    self.assertEqual(item.metadata, {'source': 'doc'})
    self.assertEqual(
        first.metadata, {
            'source': 'doc', 'enrichment_data': first_result
        })

  @mock.patch(
      'apache_beam.ml.rag.enrichment.bigquery_vector_search.bigquery.Client')
  def test_enrichment_with_shared_metadata_direct_runner(self, client_class):
    client_class.return_value.query.return_value.result.return_value = [
        _FakeRow(idx=i, chunks=[{
            'content': f'neighbor-{i}'
        }]) for i in range(3)
    ]
    handler = BigQueryVectorSearchEnrichmentHandler(
        _params(), min_batch_size=3, max_batch_size=3)
    expected = [(
        item.id,
        {
            'source': 'doc',
            'enrichment_data': {
                'id': item.id, 'chunks': [{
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
