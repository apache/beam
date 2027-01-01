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
import logging
import unittest
from dataclasses import dataclass

import mock
import numpy as np

import apache_beam as beam
from apache_beam import Row
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.yaml import yaml_enrichment
from apache_beam.yaml import yaml_provider
from apache_beam.yaml.yaml_transform import YamlTransform

try:
  from google.cloud import bigquery
except ImportError:
  bigquery = None  # type: ignore


class FakeEnrichmentTransform:
  def __init__(self, enrichment_handler, handler_config, timeout=30):
    self._enrichment_handler = enrichment_handler
    self._handler_config = handler_config
    self._timeout = timeout

  def __call__(self, enrichment_handler, *, handler_config, timeout=30):
    assert enrichment_handler == self._enrichment_handler
    assert handler_config == self._handler_config
    assert timeout == self._timeout
    return beam.Map(lambda x: beam.Row(**x._asdict()))


class EnrichmentTransformTest(unittest.TestCase):
  def test_enrichment_with_bigquery(self):
    input_data = [
        Row(label="item1", rank=0),
        Row(label="item2", rank=1),
    ]

    handler = 'BigQuery'
    config = {
        "project": "apache-beam-testing",
        "table_name": "project.database.table",
        "row_restriction_template": "label='item1' or label='item2'",
        "fields": ["label"]
    }

    with beam.Pipeline() as p:
      with mock.patch('apache_beam.yaml.yaml_enrichment.enrichment_transform',
                      FakeEnrichmentTransform(enrichment_handler=handler,
                                              handler_config=config)):
        # Force a reload to respect our mock.
        yaml_provider.standard_providers.cache_clear()
        input_pcoll = p | 'CreateInput' >> beam.Create(input_data)
        result = input_pcoll | YamlTransform(
            f'''
                    type: Enrichment
                    config:
                        enrichment_handler: {handler}
                        handler_config: {config}
                    ''')
        assert_that(result, equal_to(input_data))


@dataclass
class Question:
  question: str
  query_embedding: list[float]


@unittest.skipIf(
    yaml_enrichment.Enrichment is None, 'GCP dependencies are not installed')
class BigQueryVectorSearchTest(unittest.TestCase):
  def setUp(self):
    # Other tests may have cached a mocked Enrichment provider.
    yaml_provider.standard_providers.cache_clear()
    self.config = {
        'project': 'my-project',
        'table_name': 'my-project.my_dataset.embeddings',
        'embedding_column': 'embedding',
        'columns': ['content'],
        'neighbor_count': 2,
        'input_fields': {
            'embedding': 'query_embedding'
        },
    }
    self.rows = [
        Row(question='q0', language='en', query_embedding=[0.1, 0.2]),
        Row(question='q1', language='fr', query_embedding=[0.3, 0.4]),
    ]

  def _expand(self, p, extra='', timeout=30):
    return (
        p | beam.Create(self.rows) | YamlTransform(
            f'''
            type: chain
            transforms:
              - type: Enrichment
                config:
                  enrichment_handler: BigQueryVectorSearch
                  handler_config: {json.dumps(self.config)}
                  timeout: {timeout}
              {extra}
            '''))

  def _pipeline(self):
    # Use an in-process runner so that the mocked client is visible to workers.
    return beam.Pipeline(
        'FnApiRunner',
        options=PipelineOptions(yaml_experimental_features=['Enrichment']))

  def _run(self, search, expected, extra=''):
    """Runs the pipeline, with search(query) giving the BigQuery results."""
    queries = []

    def query(sql):
      queries.append(sql)
      return mock.Mock(result=lambda: search(sql))

    with mock.patch.object(bigquery, 'Client') as client:
      client.return_value.query.side_effect = query
      with self._pipeline() as p:
        assert_that(self._expand(p, extra), equal_to(expected))
    return queries

  def test_adds_matches_to_row(self):
    # One element per batch, so that each query is for a single row.
    self.config['max_batch_size'] = 1

    def search(sql):
      # The second row has no matches.
      if '[0.1, 0.2]' in sql:
        return [{'idx': 0, 'chunks': [{'content': 'a'}, {'content': 'b'}]}]
      return []

    self._run(
        search,
        [
            Row(
                question='q0',
                language='en',
                query_embedding=[0.1, 0.2],
                enrichment_data=[{
                    'content': 'a'
                }, {
                    'content': 'b'
                }]),
            Row(
                question='q1',
                language='fr',
                query_embedding=[0.3, 0.4],
                enrichment_data=[]),
        ])

  def test_matches_are_aligned_within_a_batch(self):
    self.config.update(min_batch_size=2, max_batch_size=2)
    queries = self._run(
        # Results are not in the order of the inputs.
        lambda sql: [{
            'idx': 1, 'chunks': [{
                'content': 'b'
            }]
        }, {
            'idx': 0, 'chunks': [{
                'content': 'a'
            }]
        }],
        [
            Row(**self.rows[0]._asdict(), enrichment_data=[{
                'content': 'a'
            }]),
            Row(**self.rows[1]._asdict(), enrichment_data=[{
                'content': 'b'
            }]),
        ])
    self.assertEqual(len(queries), 1)

  def test_null_batch_sizes_use_defaults(self):
    self.config.update(min_batch_size=None, max_batch_size=None)
    self._run(
        lambda sql: [],
        [Row(**row._asdict(), enrichment_data=[]) for row in self.rows])

  def test_numpy_embedding(self):
    self.rows = [Row(question='q0', query_embedding=np.array([0.5, 0.25]))]
    queries = self._run(
        lambda sql: [], [Row(question='q0')],
        extra='''
              - type: MapToFields
                config:
                  fields:
                    question: question
        ''')
    self.assertIn('[0.5, 0.25]', queries[0])

  def test_dataclass_input(self):
    self.rows = [Question('q0', [0.1, 0.2])]
    self._run(
        lambda sql: [],
        [Row(question='q0', query_embedding=[0.1, 0.2], enrichment_data=[])])

  def test_metadata_fields_are_used_in_restriction(self):
    self.config['metadata_restriction_template'] = "language = '{language}'"
    self.config['input_fields']['metadata'] = ['language']
    queries = self._run(
        lambda sql: [],
        [Row(**row._asdict(), enrichment_data=[]) for row in self.rows])
    sql = ' '.join(queries)
    self.assertIn("WHERE language = 'en'", sql)
    self.assertIn("WHERE language = 'fr'", sql)

  def test_output_can_be_used_by_downstream_transforms(self):
    self.rows = self.rows[:1]
    self._run(
        lambda sql: [{
            'idx': 0, 'chunks': [{
                'content': 'a'
            }]
        }], [Row(question='q0', top='a')],
        extra='''
              - type: MapToFields
                config:
                  language: python
                  fields:
                    question: question
                    top:
                      callable: "lambda row: row.enrichment_data[0]['content']"
                      output_type: string
        ''')

  def test_invalid_input_fields(self):
    for input_fields, error in [
        (None, "requires 'input_fields'"),
        ({'metadata': ['language']}, "requires 'input_fields'"),
        ({'embedding': 'query_embedding', 'id': 'x'}, 'Unknown keys'),
        ({'embedding': 'query_embedding', 'metadata': 'language'},
         'must be a list'),
        ({'embedding': 'query_embedding', 'metadata': ''}, 'must be a list'),
        ({'embedding': 'missing'}, 'not in the input'),
        ({'embedding': 'query_embedding', 'metadata': ['missing']},
         'not in the input'),
    ]:
      with self.subTest(input_fields=input_fields):
        self.config['input_fields'] = input_fields
        with self.assertRaisesRegex(ValueError, error):
          self._expand(self._pipeline())

  def test_null_metadata(self):
    self.config['input_fields']['metadata'] = None
    self._run(
        lambda sql: [],
        [Row(**row._asdict(), enrichment_data=[]) for row in self.rows])

  def test_invalid_embedding(self):
    # Called directly, since not all of these values can be encoded in a Row.
    for embedding in [
        None,
        [],
        0.5,
        '123',
        b'12',
        memoryview(b'12'),
        {'0': 0.1},
        {0.1, 0.2},
        np.array(0.5),
        np.array([]),
        np.array([[0.1, 0.2]]),
        (),
        [[0.1, 0.2]],
        [0.1, None],
        ['0.1', '0.2'],
        [True, False],
        np.array([True, False]),
        [np.bool_(True)],
        [float('nan')],
        [float('-inf')],
        [10**400],
    ]:
      with self.subTest(embedding=embedding):
        with self.assertRaisesRegex(ValueError, "'query_embedding' must hold"):
          yaml_enrichment._row_to_item(
              Row(query_embedding=embedding), 'query_embedding', [])

  def test_nested_row_is_not_an_embedding(self):
    # The runner decodes the nested Row as a NamedTuple.
    self.rows = [Row(query_embedding=Row(lat=37.5, lon=-122.5))]
    with self.assertRaisesRegex(Exception, "'query_embedding' must hold"):
      self._run(lambda sql: [], [])

  def test_valid_embedding_types(self):
    for embedding in [
        [0.5, 1],
        (0.5, 1),
        np.array([0.5, 1]),
        [np.float32(0.5), np.int64(1)],
    ]:
      with self.subTest(embedding=embedding):
        item = yaml_enrichment._row_to_item(
            Row(query_embedding=embedding), 'query_embedding', [])
        self.assertEqual(item.dense_embedding, [0.5, 1])
        self.assertEqual([type(x) for x in item.dense_embedding],
                         [float, float])

  def test_restriction_on_nested_field(self):
    self.config['metadata_restriction_template'] = "language = '{meta.lang}'"
    self.config['input_fields']['metadata'] = ['meta']
    self.rows = [Row(query_embedding=[0.1, 0.2], meta=Row(lang='en'))]
    queries = self._run(
        lambda sql: [],
        [
            Row(
                query_embedding=[0.1, 0.2],
                meta=Row(lang='en'),
                enrichment_data=[])
        ])
    self.assertIn("WHERE language = 'en'", queries[0])

  def test_invalid_restriction_template(self):
    self.config['input_fields']['metadata'] = ['language']
    for template, error in [
        ("source = '{source}'", r"refers to \['source'\]"),
        ("source = '{source[0]}'", r"refers to \['source'\]"),
        ("language = '{}'", r"refers to \[''\]"),
    ]:
      with self.subTest(template=template):
        self.config['metadata_restriction_template'] = template
        with self.assertRaisesRegex(ValueError, error):
          self._expand(self._pipeline())

  def test_unknown_input_fields_of_mixed_types(self):
    # Called directly, since JSON would turn the integer key into a string.
    with self.assertRaisesRegex(ValueError, 'Unknown keys'):
      yaml_enrichment._parse_input_fields({
          'embedding': 'e', 1: 'a', 'x': 'b'
      }, ['e'])

  def test_invalid_search_parameters(self):
    for name, values in {
        'project': ['', 5],
        'table_name': [' ', 5],
        'embedding_column': ['', 5],
        'columns': ['content', [], [''], [' '], [5], [None]],
        'neighbor_count': [0, -1, True, 1.5, '5'],
        'min_batch_size': [0, -1, False, 1.5, '5'],
        'max_batch_size': [0, -1, True, 1.5, '5'],
        'distance_type': ['MANHATTAN', 5, []],
        'metadata_restriction_template': ['', ' ', 5],
        'options': ['x', []],
        'include_distance': ['yes', 1],
    }.items():
      for value in values:
        with self.subTest(name=name, value=value):
          with mock.patch.dict(self.config, {name: value}):
            with self.assertRaisesRegex(ValueError, f"'{name}' in handler"):
              self._expand(self._pipeline())

  def test_options_that_are_not_json(self):
    # Called directly, since the test config is written as JSON.
    for value in (datetime.date(2026, 1, 1), float('nan')):
      with self.subTest(value=value):
        self.config['options'] = {'x': value}
        with self.assertRaisesRegex(ValueError, "'options' in handler_config"):
          yaml_enrichment._check_search_parameters(self.config)

  def test_duplicate_columns(self):
    for columns, include_distance in [
        (['content', 'content'], False),
        (['content', '`Content`'], False),
        (['content', 'distance'], True),
    ]:
      with self.subTest(columns=columns):
        self.config.update(columns=columns, include_distance=include_distance)
        with self.assertRaisesRegex(ValueError, 'must not have duplicates'):
          self._expand(self._pipeline())

  def test_distance_column_without_include_distance(self):
    self.config['columns'] = ['content', 'distance']
    self._expand(self._pipeline())

  def test_unknown_handler_config_keys(self):
    for value in (None, 5):
      with self.subTest(value=value):
        self.config['top_k'] = value
        with self.assertRaisesRegex(ValueError, r"Unknown keys.*'top_k'"):
          self._expand(self._pipeline())

  def test_missing_search_parameters(self):
    self.config['neighbor_count'] = None
    del self.config['columns']
    with self.assertRaisesRegex(ValueError, "'columns', 'neighbor_count'"):
      self._expand(self._pipeline())

  def test_min_batch_size_above_max_batch_size(self):
    self.config.update(min_batch_size=3, max_batch_size=2)
    with self.assertRaisesRegex(ValueError, 'must not be greater than'):
      self._expand(self._pipeline())

  def test_invalid_handler_config(self):
    for config in (None, 'x', []):
      with self.subTest(config=config):
        self.config = config
        with self.assertRaisesRegex(ValueError, 'to be a mapping'):
          self._expand(self._pipeline())

  def test_optional_search_parameters(self):
    self.config.update(
        include_distance=True,
        distance_type='EUCLIDEAN',
        options={'use_brute_force': True})
    queries = self._run(
        lambda sql: [],
        [Row(**row._asdict(), enrichment_data=[]) for row in self.rows])
    self.assertIn('STRUCT(distance,', queries[0])
    self.assertIn('EUCLIDEAN', queries[0])
    self.assertIn('use_brute_force', queries[0])

  def test_timeout(self):
    with mock.patch.object(yaml_enrichment,
                           'Enrichment',
                           wraps=yaml_enrichment.Enrichment) as enrichment:
      self._expand(self._pipeline(), timeout=7)
    self.assertEqual(enrichment.call_args.kwargs['timeout'], 7)

  def test_existing_enrichment_data_field(self):
    self.rows = [Row(query_embedding=[0.1], enrichment_data='x')]
    with self.assertRaisesRegex(ValueError, 'already has a field'):
      self._expand(self._pipeline())


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
