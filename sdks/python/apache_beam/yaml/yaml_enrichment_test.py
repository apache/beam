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

import inspect
import logging
import os
import tempfile
import unittest

import mock

import apache_beam as beam
from apache_beam import Row
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.yaml import yaml_provider
from apache_beam.yaml.yaml_enrichment import FileEnrichmentHandler
from apache_beam.yaml.yaml_transform import YamlTransform

try:
  from apache_beam.io.requestresponse import UserCodeTimeoutException
  from apache_beam.transforms.enrichment import Enrichment
  from apache_beam.transforms.enrichment import EnrichmentSourceHandler
except ImportError:
  UserCodeTimeoutException = None  # type: ignore[assignment,misc]
  Enrichment = None  # type: ignore[assignment,misc]
  EnrichmentSourceHandler = object  # type: ignore[assignment,misc]

try:
  import pyarrow as pa
  import pyarrow.parquet as pq
except ImportError:
  pa = None  # type: ignore[assignment]
  pq = None  # type: ignore[assignment]


class FakeEnrichmentTransform:
  def __init__(
      self,
      enrichment_handler,
      handler_config,
      timeout=30,
      on_miss='null',
      prefix=None):
    self._enrichment_handler = enrichment_handler
    self._handler_config = handler_config
    self._timeout = timeout
    self._on_miss = on_miss
    self._prefix = prefix

  def __call__(
      self,
      enrichment_handler,
      *,
      handler_config,
      timeout=30,
      on_miss='null',
      prefix=None):
    assert enrichment_handler == self._enrichment_handler
    assert handler_config == self._handler_config
    assert timeout == self._timeout
    assert on_miss == self._on_miss
    assert prefix == self._prefix
    return beam.Map(lambda x: beam.Row(**x._asdict()))


class _TimeoutMockHandler(EnrichmentSourceHandler):
  def __init__(self, join_key: str = 'sku_id', fail_key: str = 'TIMEOUT'):
    self._join_key = join_key
    self._fail_key = fail_key

  def __call__(self, request: beam.Row, *args, **kwargs):
    key = request._asdict()[self._join_key]
    if key == self._fail_key:
      raise UserCodeTimeoutException(f'Timed out fetching {key}')
    return request, beam.Row(category='books', unit_cost=15.0)


class _FakeFileHandler:
  def __init__(self, path: str, join_key: str):
    self.path = path
    self.join_key = join_key


class _BasicMockEnrichment(beam.PTransform):
  """Mock Enrichment without on_miss/prefix support."""
  def __init__(self, source_handler, timeout=30):
    self._source_handler = source_handler
    self._timeout = timeout

  def expand(self, pcoll):
    timeout = self._timeout
    path = self._source_handler.path
    return pcoll | beam.Map(
        lambda r: beam.Row(**r._asdict(), path=path, timeout=timeout))


class _FullMockEnrichment(beam.PTransform):
  """Mock Enrichment supporting on_miss, prefix, and with_exception_handling."""
  def __init__(self, source_handler, timeout=30, on_miss='null', prefix=None):
    if on_miss not in ('null', 'drop', 'dlq', 'fail'):
      raise ValueError(f'Invalid on_miss: {on_miss!r}')
    self._source_handler = source_handler
    self._timeout = timeout
    self._on_miss = on_miss
    self._prefix = prefix
    self._exception_handling_args = None

  def with_exception_handling(self, *args, **kwargs):
    self._exception_handling_args = (args, kwargs)
    return self

  def expand(self, pcoll):
    join_key = self._source_handler.join_key
    on_miss = self._on_miss
    prefix = self._prefix or ''

    def _enrich(row):
      data = row._asdict()
      if data[join_key] == 'MISSING':
        if on_miss == 'dlq':
          raise KeyError('missing key')
        return beam.Row(**data, **{f'{prefix}category': None})
      return beam.Row(**data, **{f'{prefix}category': 'electronics'})

    pardo = beam.Map(_enrich)
    if self._exception_handling_args is not None:
      eh_args, eh_kwargs = self._exception_handling_args
      return pcoll | pardo.with_exception_handling(*eh_args, **eh_kwargs)
    return pcoll | pardo


class EnrichmentTransformTest(unittest.TestCase):
  def setUp(self):
    self.temp_dir = tempfile.TemporaryDirectory()
    self.addCleanup(self.temp_dir.cleanup)
    yaml_provider.standard_providers.cache_clear()
    self.addCleanup(yaml_provider.standard_providers.cache_clear)

  def _require_file_handler(self):
    if Enrichment is None:
      self.skipTest('Enrichment dependencies are not installed')
    if FileEnrichmentHandler is None:
      self.skipTest('FileEnrichmentHandler is added in #41452')

  def _require_on_miss_and_prefix(self):
    if Enrichment is None:
      self.skipTest('Enrichment dependencies are not installed')
    params = inspect.signature(Enrichment.__init__).parameters
    if 'on_miss' not in params or 'prefix' not in params:
      self.skipTest(
          'Enrichment on_miss and prefix land in a follow-up to #41451')

  def _require_exception_handling(self):
    if Enrichment is None:
      self.skipTest('Enrichment dependencies are not installed')
    if not hasattr(Enrichment, 'with_exception_handling'):
      self.skipTest('Enrichment.with_exception_handling lands in #41451')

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

  def test_yaml_file_enrichment_csv_basic(self):
    self._require_file_handler()
    csv_path = os.path.join(self.temp_dir.name, 'basic_catalog.csv')
    with open(csv_path, 'w', encoding='utf-8') as f:
      f.write('sku_id,category,unit_cost\nSKU-1,books,10.0\n')

    input_data = [Row(sku_id='SKU-1', qty=2)]

    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        ['--yaml_experimental_features=Enrichment'])) as p:
      input_pcoll = p | 'CreateBasicInput' >> beam.Create(input_data)
      res = input_pcoll | 'EnrichBasic' >> YamlTransform(
          f'''
          type: Enrichment
          config:
            enrichment_handler: File
            handler_config:
              path: '{csv_path}'
              join_key: sku_id
              select_fields: [category, unit_cost]
          ''')
      assert_that(
          res,
          equal_to([
              Row(sku_id='SKU-1', qty=2, category='books', unit_cost=10.0),
          ]),
          label='CheckBasicFileEnrichment',
      )

  def test_yaml_file_enrichment_parquet_dlq_and_prefix(self):
    self._require_file_handler()
    self._require_on_miss_and_prefix()
    self._require_exception_handling()
    if pa is None or pq is None:
      self.skipTest('pyarrow is not installed')
    parquet_path = os.path.join(self.temp_dir.name, 'sku_catalog.parquet')
    pq.write_table(
        pa.table({
            'sku_id': ['SKU-1', 'SKU-2'],
            'category': ['electronics', 'books'],
            'unit_cost': [99.5, 14.25],
            'ignored_col': ['x', 'y'],
        }),
        parquet_path,
    )

    input_data = [
        Row(sku_id='SKU-1', qty=2),
        Row(sku_id='SKU-MISSING', qty=1),
    ]

    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        ['--yaml_experimental_features=Enrichment'])) as p:
      input_pcoll = p | 'CreateInput' >> beam.Create(input_data)
      result = input_pcoll | YamlTransform(
          f'''
          type: composite
          input:
            events: input
          transforms:
            - type: Enrichment
              name: EnrichEvents
              input: events
              config:
                enrichment_handler: File
                handler_config:
                  path: '{parquet_path}'
                  join_key: sku_id
                  select_fields: [category, unit_cost]
                prefix: sku_
                on_miss: dlq
                error_handling:
                  output: failed_enrichment
          output:
            enriched: EnrichEvents
            dlq: EnrichEvents.failed_enrichment
          ''')
      assert_that(
          result['enriched'],
          equal_to([
              Row(
                  sku_id='SKU-1',
                  qty=2,
                  sku_category='electronics',
                  sku_unit_cost=99.5)
          ]),
          label='CheckEnriched',
      )
      assert_that(
          result['dlq']
          | beam.Map(
              lambda r:
              (r.element.sku_id, r.element.qty, bool(r.msg), bool(r.stack))),
          equal_to([('SKU-MISSING', 1, True, True)]),
          label='CheckDLQ',
      )

  def test_yaml_file_enrichment_csv_on_miss_null_and_drop(self):
    self._require_file_handler()
    self._require_on_miss_and_prefix()
    csv_path = os.path.join(self.temp_dir.name, 'catalog.csv')
    with open(csv_path, 'w', encoding='utf-8') as f:
      f.write('sku_id,category,unit_cost\nSKU-1,books,10.0\n')

    input_data = [
        Row(sku_id='SKU-1', qty=1),
        Row(sku_id='SKU-2', qty=3),
    ]

    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        ['--yaml_experimental_features=Enrichment'])) as p:
      input_pcoll = p | 'CreateNullInput' >> beam.Create(input_data)
      res_null = input_pcoll | 'EnrichNull' >> YamlTransform(
          f'''
          type: Enrichment
          config:
            enrichment_handler: File
            handler_config:
              path: '{csv_path}'
              join_key: sku_id
              select_fields: [category, unit_cost]
            prefix: sku_
            on_miss: 'null'
          ''')
      assert_that(
          res_null,
          equal_to([
              Row(
                  sku_id='SKU-1',
                  qty=1,
                  sku_category='books',
                  sku_unit_cost=10.0),
              Row(sku_id='SKU-2', qty=3, sku_category=None, sku_unit_cost=None),
          ]),
          label='CheckLeftJoin',
      )

      res_drop = input_pcoll | 'EnrichDrop' >> YamlTransform(
          f'''
          type: Enrichment
          config:
            enrichment_handler: File
            handler_config:
              path: '{csv_path}'
              join_key: sku_id
              select_fields: [category, unit_cost]
            on_miss: drop
          ''')
      assert_that(
          res_drop,
          equal_to([
              Row(sku_id='SKU-1', qty=1, category='books', unit_cost=10.0),
          ]),
          label='CheckInnerJoin',
      )

  def test_yaml_enrichment_rpc_timeout_routed_to_error_handling(self):
    self._require_exception_handling()
    input_data = [
        Row(sku_id='SKU-1'),
        Row(sku_id='TIMEOUT'),
    ]

    with mock.patch('apache_beam.utils.retry.Clock.sleep'):
      with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
          ['--yaml_experimental_features=Enrichment'])) as p:
        with mock.patch(
            'apache_beam.yaml.yaml_enrichment.FileEnrichmentHandler',
            _TimeoutMockHandler):
          input_pcoll = p | 'CreateInput' >> beam.Create(input_data)
          result = input_pcoll | YamlTransform(
              '''
              type: composite
              input:
                events: input
              transforms:
                - type: Enrichment
                  name: EnrichEvents
                  input: events
                  config:
                    enrichment_handler: File
                    handler_config:
                      join_key: sku_id
                      fail_key: TIMEOUT
                    timeout: 10
                    error_handling:
                      output: failed_enrichment
              output:
                enriched: EnrichEvents
                dlq: EnrichEvents.failed_enrichment
              ''')
          assert_that(
              result['enriched'],
              equal_to([Row(sku_id='SKU-1', category='books', unit_cost=15.0)]),
              label='CheckGood',
          )
          assert_that(
              result['dlq'] | beam.Map(
                  lambda r: (
                      r.element.sku_id, 'Timed out fetching TIMEOUT' in r.msg,
                      bool(r.stack))),
              equal_to([('TIMEOUT', True, True)]),
              label='CheckTimeoutDLQ',
          )

  def test_yaml_enrichment_unknown_and_missing_handler_errors(self):
    from apache_beam.yaml.yaml_enrichment import enrichment_transform
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        ['--yaml_experimental_features=Enrichment'])) as p:
      pcoll = p | beam.Create([Row(id=1)])
      with mock.patch('apache_beam.yaml.yaml_enrichment.Enrichment', None):
        with self.assertRaisesRegex(ValueError, 'gcp dependencies'):
          _ = pcoll | 'MissingEnrichment' >> enrichment_transform(
              enrichment_handler='BigTable', handler_config={})
      with mock.patch('apache_beam.yaml.yaml_enrichment.Enrichment',
                      _BasicMockEnrichment):
        with mock.patch('apache_beam.yaml.yaml_enrichment.'
                        'FeastFeatureStoreEnrichmentHandler',
                        None):
          with self.assertRaisesRegex(ValueError, 'feast'):
            _ = pcoll | 'MissingFeast' >> enrichment_transform(
                enrichment_handler='FeastFeatureStore', handler_config={})
        with self.assertRaisesRegex(ValueError, 'Unknown enrichment source'):
          _ = pcoll | 'Unknown' >> enrichment_transform(
              enrichment_handler='UnknownSource', handler_config={})
        with mock.patch(
            'apache_beam.yaml.yaml_enrichment.FileEnrichmentHandler',
            None), mock.patch(
                'apache_beam.yaml.yaml_enrichment.'
                '_FILE_ENRICHMENT_IMPORT_ERROR',
                ModuleNotFoundError(
                    "No module named 'apache_beam.transforms."
                    "enrichment_handlers.file'",
                    name='apache_beam.transforms.enrichment_handlers.file')):
          with self.assertRaisesRegex(ValueError,
                                      'not available in this Beam version'):
            _ = pcoll | 'MissingFile' >> enrichment_transform(
                enrichment_handler='File', handler_config={})
        with mock.patch(
            'apache_beam.yaml.yaml_enrichment.FileEnrichmentHandler',
            None), mock.patch(
                'apache_beam.yaml.yaml_enrichment.'
                '_FILE_ENRICHMENT_IMPORT_ERROR',
                ModuleNotFoundError("No module named 'pyarrow'",
                                    name='pyarrow')):
          with self.assertRaisesRegex(
              ValueError, 'Unable to import File enrichment handler.*pyarrow'):
            _ = pcoll | 'MissingFileDep' >> enrichment_transform(
                enrichment_handler='File', handler_config={})
        with mock.patch(
            'apache_beam.yaml.yaml_enrichment.BigTableEnrichmentHandler', None):
          with self.assertRaisesRegex(ValueError, 'gcp dependencies'):
            _ = pcoll | 'MissingDep' >> enrichment_transform(
                enrichment_handler='BigTable', handler_config={})

  def test_yaml_enrichment_unsupported_on_miss_and_prefix_errors(self):
    from apache_beam.yaml.yaml_enrichment import enrichment_transform
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        ['--yaml_experimental_features=Enrichment'])) as p:
      pcoll = p | beam.Create([Row(sku_id='SKU-1')])
      with mock.patch(
          'apache_beam.yaml.yaml_enrichment.FileEnrichmentHandler',
          _FakeFileHandler), mock.patch(
              'apache_beam.yaml.yaml_enrichment.Enrichment',
              _BasicMockEnrichment):
        with self.assertRaisesRegex(ValueError, 'on_miss.*#41356'):
          _ = pcoll | 'UnsupportedOnMiss' >> enrichment_transform(
              enrichment_handler='File',
              handler_config={
                  'path': 'catalog.csv', 'join_key': 'sku_id'
              },
              on_miss='drop')
        with self.assertRaisesRegex(ValueError, 'prefix.*#41356'):
          _ = pcoll | 'UnsupportedPrefix' >> enrichment_transform(
              enrichment_handler='File',
              handler_config={
                  'path': 'catalog.csv', 'join_key': 'sku_id'
              },
              prefix='sku_')
        with self.assertRaisesRegex(ValueError, 'error_handling.*#41356'):
          _ = pcoll | 'UnsupportedErrorHandling' >> enrichment_transform(
              enrichment_handler='File',
              handler_config={
                  'path': 'catalog.csv', 'join_key': 'sku_id'
              },
              error_handling={'output': 'failed_enrichment'})
        handler_cls = mock.MagicMock(side_effect=_FakeFileHandler)
        with mock.patch(
            'apache_beam.yaml.yaml_enrichment.FileEnrichmentHandler',
            handler_cls):
          with self.assertRaisesRegex(ValueError, 'prefix.*#41356'):
            _ = pcoll | 'UnsupportedFalsyPrefix' >> enrichment_transform(
                enrichment_handler='File',
                handler_config={
                    'path': 'catalog.csv', 'join_key': 'sku_id'
                },
                prefix=0)
          handler_cls.assert_not_called()
        # Positional Python call works identically to keyword call.
        pos_res = pcoll | 'PositionalCall' >> enrichment_transform(
            'File', {
                'path': 'catalog.csv', 'join_key': 'sku_id'
            })
        assert_that(
            pos_res,
            equal_to([Row(sku_id='SKU-1', path='catalog.csv', timeout=30)]),
            label='CheckPositionalArgs',
        )
        res = pcoll | 'DefaultArgs' >> enrichment_transform(
            enrichment_handler='File',
            handler_config={
                'path': 'catalog.csv', 'join_key': 'sku_id'
            },
            timeout=15)
        assert_that(
            res,
            equal_to([Row(sku_id='SKU-1', path='catalog.csv', timeout=15)]),
            label='CheckBasicMockEnrichment')

  def test_yaml_enrichment_forwards_on_miss_prefix_and_error_handling(self):
    input_data = [
        Row(sku_id='SKU-1'),
        Row(sku_id='MISSING'),
    ]
    with beam.Pipeline(options=beam.options.pipeline_options.PipelineOptions(
        ['--yaml_experimental_features=Enrichment'])) as p:
      with mock.patch(
          'apache_beam.yaml.yaml_enrichment.FileEnrichmentHandler',
          _FakeFileHandler), mock.patch(
              'apache_beam.yaml.yaml_enrichment.Enrichment',
              _FullMockEnrichment):
        yaml_provider.standard_providers.cache_clear()
        input_pcoll = p | 'CreateInput' >> beam.Create(input_data)
        result = input_pcoll | YamlTransform(
            '''
            type: composite
            input:
              events: input
            transforms:
              - type: Enrichment
                name: EnrichEvents
                input: events
                config:
                  enrichment_handler: File
                  handler_config:
                    path: 'catalog.parquet'
                    join_key: sku_id
                  prefix: sku_
                  on_miss: dlq
                  error_handling:
                    output: failed_enrichment
            output:
              enriched: EnrichEvents
              dlq: EnrichEvents.failed_enrichment
            ''')
        assert_that(
            result['enriched'],
            equal_to([Row(sku_id='SKU-1', sku_category='electronics')]),
            label='CheckMockEnriched',
        )
        assert_that(
            result['dlq'] | beam.Map(
                lambda r:
                (r.element.sku_id, 'missing key' in r.msg, bool(r.stack))),
            equal_to([('MISSING', True, True)]),
            label='CheckMockDLQ',
        )

        # Unquoted YAML `on_miss: null` parses as None and normalizes to 'null'.
        null_result = input_pcoll | 'EnrichUnquotedNull' >> YamlTransform(
            '''
            type: Enrichment
            config:
              enrichment_handler: File
              handler_config:
                path: 'catalog.parquet'
                join_key: sku_id
              on_miss: null
            ''')
        assert_that(
            null_result,
            equal_to([
                Row(sku_id='SKU-1', category='electronics'),
                Row(sku_id='MISSING', category=None),
            ]),
            label='CheckUnquotedNullOnMiss',
        )


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
