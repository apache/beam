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
import decimal
import gzip
import json
import os
import tempfile
import unittest
from typing import Any
from typing import Optional

import apache_beam as beam
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to

# pylint: disable=ungrouped-imports
try:
  from apache_beam.transforms.enrichment import Enrichment
  from apache_beam.transforms.enrichment_handlers.file import FileEnrichmentHandler
  from apache_beam.transforms.enrichment_handlers.utils import ExceptionLevel
except ImportError:
  raise unittest.SkipTest('RequestResponseIO dependencies are not installed.')

try:
  import pyarrow as pa
  import pyarrow.parquet as pq
except ImportError:
  pa = None  # type: ignore[assignment]
  pq = None  # type: ignore[assignment]


class TestFileEnrichmentHandler(unittest.TestCase):
  def setUp(self):
    self.temp_dir = tempfile.TemporaryDirectory()
    self.addCleanup(self.temp_dir.cleanup)

  def _write_csv(self, filename: str, content: str) -> str:
    path = os.path.join(self.temp_dir.name, filename)
    with open(path, 'w', encoding='utf-8') as f:
      f.write(content)
    return path

  def _write_jsonl(self, filename: str, rows: list[dict]) -> str:
    path = os.path.join(self.temp_dir.name, filename)
    with open(path, 'w', encoding='utf-8') as f:
      for r in rows:
        f.write(json.dumps(r) + '\n')
    return path

  def _write_json(self, filename: str, rows: list[dict]) -> str:
    path = os.path.join(self.temp_dir.name, filename)
    with open(path, 'w', encoding='utf-8') as f:
      json.dump(rows, f)
    return path

  def _write_parquet(self, filename: str, data: dict) -> str:
    if pa is None or pq is None:
      self.skipTest('pyarrow is not installed')
    path = os.path.join(self.temp_dir.name, filename)
    table = pa.table(data)
    pq.write_table(table, path)
    return path

  def test_validation_errors(self):
    with self.assertRaises(ValueError):
      FileEnrichmentHandler(path='', join_key='sku_id')
    with self.assertRaises(ValueError):
      FileEnrichmentHandler(path='catalog.csv')
    with self.assertRaises(ValueError):
      FileEnrichmentHandler(path='catalog.unknown', join_key='sku_id')

  def test_parquet_enrichment_with_select_fields_and_schema(self):
    path = self._write_parquet(
        'sku_catalog.parquet',
        {
            'sku_id': ['SKU-1', 'SKU-2', 'SKU-3'],
            'category': ['electronics', 'books', 'apparel'],
            'unit_cost': [199.5, 12.0, 35.25],
            'warehouse': ['US-EAST', 'US-WEST', 'EU-CENTRAL'],
        },
    )
    handler = FileEnrichmentHandler(
        path=path,
        join_key='sku_id',
        select_fields=['category', 'unit_cost'],
    )
    self.assertEqual(
        handler.get_output_schema(),
        [('category', str), ('unit_cost', float)],
    )

    inputs = [
        beam.Row(sku_id='SKU-1', qty=2),
        beam.Row(sku_id='SKU-2', qty=1),
    ]
    expected = [
        beam.Row(
            sku_id='SKU-1', qty=2, category='electronics', unit_cost=199.5),
        beam.Row(sku_id='SKU-2', qty=1, category='books', unit_cost=12.0),
    ]
    with beam.Pipeline() as p:
      res = p | beam.Create(inputs) | Enrichment(handler)
      assert_that(res, equal_to(expected))

  def test_csv_enrichment_type_inference_and_prefix(self):
    path = self._write_csv(
        'merchants.csv',
        'merchant_id,tier,fee_pct,active\n'
        '101,gold,1.5,true\n'
        '102,silver,2.25,false\n',
    )
    handler = FileEnrichmentHandler(path=path, join_key='merchant_id')
    self.assertEqual(
        handler.get_output_schema(),
        [('tier', str), ('fee_pct', float), ('active', bool)],
    )

    with handler:
      _, hit = handler(beam.Row(merchant_id=101))
      self.assertEqual(hit, beam.Row(tier='gold', fee_pct=1.5, active=True))
      _, miss = handler(beam.Row(merchant_id=999))
      self.assertEqual(miss, beam.Row())

  def test_jsonl_and_json_array_enrichment(self):
    jsonl_path = self._write_jsonl(
        'countries.jsonl',
        [
            {
                'code': 'US', 'region': 'NA', 'tax_rate': 0.08
            },
            {
                'code': 'DE', 'region': 'EU', 'tax_rate': 0.19
            },
        ],
    )
    json_path = self._write_json(
        'countries.json',
        [
            {
                'code': 'US', 'region': 'NA', 'tax_rate': 0.08
            },
            {
                'code': 'DE', 'region': 'EU', 'tax_rate': 0.19
            },
        ],
    )
    for path in (jsonl_path, json_path):
      handler = FileEnrichmentHandler(
          path=path,
          join_key='code',
          row_key='country_code',
          select_fields=['region', 'tax_rate'],
      )
      with handler:
        _, resp = handler(beam.Row(country_code='DE'))
        self.assertEqual(resp, beam.Row(region='EU', tax_rate=0.19))

  def test_exception_level_raise(self):
    path = self._write_jsonl(
        'items.jsonl',
        [{
            'id': 1, 'name': 'item1'
        }],
    )
    handler = FileEnrichmentHandler(
        path=path,
        join_key='id',
        exception_level=ExceptionLevel.RAISE,
    )
    with handler:
      with self.assertRaises(ValueError):
        handler(beam.Row(id=999))

  def test_csv_utf8_bom_and_pretty_json(self):
    bom_csv_path = os.path.join(self.temp_dir.name, 'bom_catalog.csv')
    with open(bom_csv_path, 'wb') as f:
      f.write(b'\xef\xbb\xbfsku_id,category\nSKU-1,electronics\n')
    csv_handler = FileEnrichmentHandler(path=bom_csv_path, join_key='sku_id')
    self.assertEqual(csv_handler.get_output_schema(), [('category', str)])
    with csv_handler:
      _, resp = csv_handler(beam.Row(sku_id='SKU-1'))
      self.assertEqual(resp, beam.Row(category='electronics'))

  def test_schema_inference_json_jsonl_and_arrow_types(self):
    jsonl_path = self._write_jsonl(
        'types.jsonl',
        [
            {
                'id': '001',
                'count': 5,
                'flag': True,
                'score': 1.5,
                'tags': ['a', 'b'],
                'empty_col': None,
            },
            {
                'id': '002',
                'count': 10,
                'flag': False,
                'score': 2,
                'tags': ['c'],
                'empty_col': None,
            },
        ],
    )
    jsonl_handler = FileEnrichmentHandler(path=jsonl_path, join_key='id')
    schema = dict(jsonl_handler.get_output_schema())
    self.assertEqual(schema['count'], int)
    self.assertEqual(schema['flag'], bool)
    self.assertEqual(schema['score'], float)
    self.assertEqual(schema['tags'], list[str])

    json_path = self._write_json(
        'single.json',
        [{
            'id': 1, 'label': 'one', 'nullable': None
        }, {
            'id': 2, 'label': 'two', 'nullable': 'val'
        }],
    )
    json_handler = FileEnrichmentHandler(path=json_path, join_key='id')
    self.assertEqual(
        json_handler.get_output_schema(),
        [('label', str), ('nullable', Optional[str])],
    )

    if pa is not None and pq is not None:
      pq_path = self._write_parquet(
          'all_types.parquet',
          {
              'id': [1, 2],
              'flag': [True, False],
              'raw': [b'x', b'y'],
              'items': [[1, 2], [3]],
              'opt_val': [1.0, None],
          },
      )
      pq_handler = FileEnrichmentHandler(path=pq_path, join_key='id')
      pq_schema = dict(pq_handler.get_output_schema())
      self.assertEqual(pq_schema['flag'], bool)
      self.assertEqual(pq_schema['raw'], bytes)
      self.assertEqual(pq_schema['items'], list[int])
      self.assertEqual(pq_schema['opt_val'], Optional[float])
      with pq_handler:
        _, resp = pq_handler(beam.Row(id=1))
        self.assertEqual(resp.flag, True)
        self.assertEqual(pq_handler.get_cache_key(beam.Row(id=1)), 'id: 1')
        self.assertEqual(pq_handler.get_cache_key(beam.Row(id='1')), "id: '1'")
        with self.assertRaises(KeyError):
          pq_handler.get_cache_key(beam.Row(other=1))

  def test_null_and_bool_int_key_isolation_and_multifile_csv(self):
    jsonl_path = self._write_jsonl(
        'null_and_bool_keys.jsonl',
        [
            {
                'id': None, 'label': 'null_row'
            },
            {
                'id': 1, 'label': 'int_one'
            },
            {
                'id': 0, 'label': 'int_zero'
            },
        ],
    )
    handler = FileEnrichmentHandler(path=jsonl_path, join_key='id')
    with handler:
      _, null_lookup = handler(beam.Row(id=None))
      self.assertEqual(null_lookup, beam.Row())
      _, bool_true_lookup = handler(beam.Row(id=True))
      self.assertEqual(bool_true_lookup, beam.Row())
      _, bool_false_lookup = handler(beam.Row(id=False))
      self.assertEqual(bool_false_lookup, beam.Row())
      _, int_one_lookup = handler(beam.Row(id=1))
      self.assertEqual(int_one_lookup, beam.Row(label='int_one'))

    self._write_csv('part1.csv', 'id,col_a\n1,a1\n')
    self._write_csv('part2.csv', 'id,col_b\n2,b2\n')
    multi_csv = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'part*.csv'),
        join_key='id',
    )
    self.assertEqual(
        dict(multi_csv.get_output_schema()),
        {
            'col_a': Optional[str], 'col_b': Optional[str]
        },
    )
    with multi_csv:
      _, r1 = multi_csv(beam.Row(id=1))
      self.assertEqual(r1, beam.Row(col_a='a1', col_b=None))
      _, r2 = multi_csv(beam.Row(id=2))
      self.assertEqual(r2, beam.Row(col_a=None, col_b='b2'))

    empty_csv = self._write_csv('empty_only.csv', '   \n')
    empty_csv_handler = FileEnrichmentHandler(path=empty_csv, join_key='id')
    self.assertEqual(empty_csv_handler.get_output_schema(), [])
    with self.assertRaises(ValueError):
      empty_csv_handler.__enter__()

    empty_json = self._write_csv('empty_only.json', '[]\n')
    empty_json_handler = FileEnrichmentHandler(path=empty_json, join_key='id')
    self.assertEqual(empty_json_handler.get_output_schema(), [])
    with self.assertRaises(ValueError):
      empty_json_handler.__enter__()

  def test_error_branches_and_warn_level(self):
    with self.assertRaises(ValueError):
      FileEnrichmentHandler(path='no_extension', join_key='id')
    self.assertEqual(
        FileEnrichmentHandler._infer_format('archive.csv.gz'), 'csv')

    missing_handler = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'nonexistent.csv'),
        join_key='id',
        select_fields=['name'],
    )
    self.assertEqual(missing_handler.get_output_schema(), [('name', Any)])
    with self.assertRaises(FileNotFoundError):
      missing_handler.__enter__()

    csv_path = self._write_csv('small.csv', 'id,code,val\n1,00123,abc\n')
    bad_key_handler = FileEnrichmentHandler(
        path=csv_path, join_key='missing_col')
    with self.assertRaises(KeyError):
      bad_key_handler.__enter__()

    bad_select_handler = FileEnrichmentHandler(
        path=csv_path, join_key='id', select_fields=['missing_select'])
    with self.assertRaises(KeyError):
      bad_select_handler.__enter__()

    warn_handler = FileEnrichmentHandler(
        path=csv_path,
        join_key='id',
        exception_level=ExceptionLevel.WARN,
    )
    with warn_handler:
      _, miss_resp = warn_handler(beam.Row(id=999))
      self.assertEqual(miss_resp, beam.Row())
      with self.assertRaises(KeyError):
        warn_handler(beam.Row(wrong_field=1))

    with self.assertRaises(ValueError):
      FileEnrichmentHandler(
          path=csv_path,
          join_key='id',
          exception_level='warn',  # type: ignore[arg-type]
      )

  def test_csv_type_inference_edge_cases(self):
    csv_path = self._write_csv(
        'edge_types.csv',
        'id,zip_code,underscore_id,unicode_digit,real_float\n'
        '1,00123,1_001,\u00b2,1.5\n'
        '2,00456,2026_01,\u00b3,2.5\n',
    )
    handler = FileEnrichmentHandler(path=csv_path, join_key='id')
    schema = dict(handler.get_output_schema())
    self.assertEqual(schema['zip_code'], str)
    self.assertEqual(schema['underscore_id'], str)
    self.assertEqual(schema['unicode_digit'], str)
    self.assertEqual(schema['real_float'], float)
    with handler:
      _, resp = handler(beam.Row(id=1))
      self.assertEqual(resp.zip_code, '00123')
      self.assertEqual(resp.underscore_id, '1_001')
      self.assertEqual(resp.unicode_digit, '\u00b2')
      self.assertEqual(resp.real_float, 1.5)

  def test_compressed_csv_and_jsonl_files(self):
    for ext in ('gz', 'bz2', 'zst', 'zstd', 'xz', 'lzma', 'deflate'):
      self.assertEqual(
          FileEnrichmentHandler._infer_format(f'data.csv.{ext}'), 'csv')

    gz_csv = os.path.join(self.temp_dir.name, 'ref.csv.gz')
    with gzip.open(gz_csv, 'wt', encoding='utf-8') as f:
      f.write('id,name\n1,alpha\n2,beta\n')
    csv_h = FileEnrichmentHandler(path=gz_csv, join_key='id')
    self.assertEqual(csv_h.get_output_schema(), [('name', str)])
    with csv_h:
      _, resp = csv_h(beam.Row(id=2))
      self.assertEqual(resp, beam.Row(name='beta'))

    gz_jsonl = os.path.join(self.temp_dir.name, 'ref.jsonl.gz')
    with gzip.open(gz_jsonl, 'wt', encoding='utf-8') as f:
      f.write(json.dumps({'id': 'a', 'v': 10}) + '\n')
    jsonl_h = FileEnrichmentHandler(path=gz_jsonl, join_key='id')
    self.assertEqual(jsonl_h.get_output_schema(), [('v', int)])
    with jsonl_h:
      _, resp = jsonl_h(beam.Row(id='a'))
      self.assertEqual(resp, beam.Row(v=10))

  def test_jsonl_with_unicode_line_separators_and_mutable_copy(self):
    jsonl_path = os.path.join(self.temp_dir.name, 'unicode_sep.jsonl')
    with open(jsonl_path, 'w', encoding='utf-8') as f:
      f.write(
          json.dumps({
              'id': 'k1', 'text': 'hello\u2028world\u2029!', 'tags': ['a']
          },
                     ensure_ascii=False) + '\n')
      f.write(
          json.dumps({
              'id': 'k2', 'text': 'second', 'tags': ['b']
          },
                     ensure_ascii=False) + '\n')
    handler = FileEnrichmentHandler(path=jsonl_path, join_key='id')
    with handler:
      _, r1 = handler(beam.Row(id='k1'))
      self.assertEqual(r1.text, 'hello\u2028world\u2029!')
      # Mutating returned mutable container must not corrupt cached lookup.
      r1.tags.append('mutated')
      _, r1_again = handler(beam.Row(id='k1'))
      self.assertEqual(r1_again.tags, ['a'])

  def test_nan_key_and_unhashable_key_and_empty_select_fields(self):
    nan_path = self._write_jsonl(
        'nan_keys.jsonl',
        [
            {
                'id': 'nan', 'label': 'literal_nan'
            },
            {
                'id': 1, 'label': 'one'
            },
        ],
    )
    handler = FileEnrichmentHandler(
        path=nan_path, join_key='id', exception_level=ExceptionLevel.QUIET)
    with handler:
      _, nan_resp = handler(beam.Row(id=float('nan')))
      self.assertEqual(nan_resp, beam.Row())
      _, literal_nan_resp = handler(beam.Row(id='nan'))
      self.assertEqual(literal_nan_resp, beam.Row(label='literal_nan'))

    empty_select = FileEnrichmentHandler(
        path=nan_path, join_key='id', select_fields=[])
    self.assertEqual(empty_select.get_output_schema(), [])
    self.assertEqual(empty_select._cached_schema, [])

    unhashable_path = self._write_jsonl(
        'unhashable.jsonl',
        [{
            'id': [1, 2], 'label': 'bad'
        }],
    )
    bad_h = FileEnrichmentHandler(path=unhashable_path, join_key='id')
    with self.assertRaisesRegex(TypeError, "Unhashable join_key 'id'"):
      bad_h.__enter__()

  def test_parquet_decimal_type_and_multifile_json_schema(self):
    if pa is not None and pq is not None:
      dec_type = pa.decimal128(10, 2)
      table = pa.table({
          'id': pa.array([1, 2]),
          'price': pa.array(
              [decimal.Decimal('12.34'), decimal.Decimal('56.78')],
              type=dec_type),
      })
      pq_path = os.path.join(self.temp_dir.name, 'decimal.parquet')
      pq.write_table(table, pq_path)
      h = FileEnrichmentHandler(path=pq_path, join_key='id')
      self.assertEqual(h.get_output_schema(), [('price', decimal.Decimal)])
      with h:
        _, resp = h(beam.Row(id=1))
        self.assertEqual(resp.price, decimal.Decimal('12.34'))

    # File 1 has > 100 rows; file 2 has an extra column that must still be
    # discovered by multi-file _peek_schema().
    self._write_jsonl('jpart1.jsonl', [{'id': i, 'a': i} for i in range(120)])
    self._write_jsonl('jpart2.jsonl', [{'id': 999, 'a': 1, 'extra': 'ok'}])
    multi_j = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'jpart*.jsonl'), join_key='id')
    schema = dict(multi_j.get_output_schema())
    self.assertIn('extra', schema)
    self.assertEqual(schema['extra'], Optional[str])


if __name__ == '__main__':
  unittest.main()
