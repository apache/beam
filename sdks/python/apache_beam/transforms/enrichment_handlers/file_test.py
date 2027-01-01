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
import enum
import fractions
import gzip
import json
import os
import tempfile
import unittest
from typing import Any
from typing import Optional

import pytest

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
    for bad_delim in ('', '::', 123):
      with self.assertRaises(ValueError):
        FileEnrichmentHandler(
            path='catalog.csv', join_key='sku_id', delimiter=bad_delim)  # type: ignore[arg-type]

  @pytest.mark.uses_pyarrow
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

  def test_csv_enrichment_type_inference(self):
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

    pretty_path = os.path.join(self.temp_dir.name, 'pretty_concat.jsonl')
    with open(pretty_path, 'w', encoding='utf-8') as f:
      f.write(
          '{\n  "id": 1,\n  "label": "first"\n}\n'
          '{\n  "id": 2,\n  "label": "second"\n}\n')
    pretty_handler = FileEnrichmentHandler(path=pretty_path, join_key='id')
    self.assertEqual(pretty_handler.get_output_schema(), [('label', str)])
    with pretty_handler:
      _, r1 = pretty_handler(beam.Row(id=1))
      _, r2 = pretty_handler(beam.Row(id=2))
      self.assertEqual(r1, beam.Row(label='first'))
      self.assertEqual(r2, beam.Row(label='second'))

  @pytest.mark.uses_pyarrow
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
    self.assertIs(schema['empty_col'], Any)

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

  @pytest.mark.uses_pyarrow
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

  def test_duplicate_keys_select_fields_tsv_delimiter_and_parse_csv_types(self):
    # Duplicate CSV join_key with differing raw text ('1' vs '1.0'):
    # last-write-wins must apply atomically across typed and string lookups.
    dup_csv = self._write_csv(
        'dup_keys.csv',
        'id,label\n1,old\n1.0,new\n',
    )
    dup_handler = FileEnrichmentHandler(path=dup_csv, join_key='id')
    with dup_handler:
      for query_key in (1, 1.0, '1', '1.0'):
        _, resp = dup_handler(beam.Row(id=query_key))
        self.assertEqual(resp, beam.Row(label='new'))

    # Duplicate select_fields are deduplicated while preserving order.
    dedup_handler = FileEnrichmentHandler(
        path=dup_csv, join_key='id', select_fields=['label', 'label'])
    self.assertEqual(dedup_handler.get_output_schema(), [('label', str)])
    with dedup_handler:
      _, resp = dedup_handler(beam.Row(id=1.0))
      self.assertEqual(resp, beam.Row(label='new'))

    # parse_csv_types=False preserves all values as strings.
    raw_csv = self._write_csv('raw_types.csv', 'id,count,flag\n1,42,true\n')
    raw_handler = FileEnrichmentHandler(
        path=raw_csv, join_key='id', parse_csv_types=False)
    self.assertEqual(
        raw_handler.get_output_schema(), [('count', str), ('flag', str)])
    with raw_handler:
      _, resp = raw_handler(beam.Row(id='1'))
      self.assertEqual(resp, beam.Row(count='42', flag='true'))

    # TSV format and custom delimiter.
    tsv_path = self._write_csv('items.tsv', 'id\tname\n1\twidget\n')
    tsv_handler = FileEnrichmentHandler(path=tsv_path, join_key='id')
    with tsv_handler:
      _, resp = tsv_handler(beam.Row(id=1))
      self.assertEqual(resp, beam.Row(name='widget'))

    pipe_path = self._write_csv('items.csv', 'id|name\n1|gadget\n')
    pipe_handler = FileEnrichmentHandler(
        path=pipe_path, join_key='id', delimiter='|')
    with pipe_handler:
      _, resp = pipe_handler(beam.Row(id=1))
      self.assertEqual(resp, beam.Row(name='gadget'))

    # Multi-file CSV where shard 1 has > 100 rows and shard 2 widens type.
    shard1 = 'id,val\n' + ''.join(f'{i},{i}\n' for i in range(120))
    shard2 = 'id,val,extra\n999,3.5,hello\n'
    self._write_csv('cpart1.csv', shard1)
    self._write_csv('cpart2.csv', shard2)
    multi_csv = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'cpart*.csv'), join_key='id')
    csv_schema = dict(multi_csv.get_output_schema())
    self.assertEqual(csv_schema['val'], float)
    self.assertEqual(csv_schema['extra'], Optional[str])

  @pytest.mark.uses_pyarrow
  @unittest.skipIf(pa is None or pq is None, 'pyarrow is not installed')
  def test_compressed_parquet_dotted_columns_and_multifile_parquet(self):
    # Compressed Parquet (.parquet.gz) via FileSystems CompressedFile.
    raw_pq = os.path.join(self.temp_dir.name, 'raw.parquet')
    pq.write_table(
        pa.table({
            'id': [1, 2],
            'user.name': ['alice', None],
            'tags': [['a'], []],
            'opt_tags': [['x'], None],
        }),
        raw_pq,
    )
    gz_pq = os.path.join(self.temp_dir.name, 'compressed.parquet.gz')
    with open(raw_pq, 'rb') as src, gzip.open(gz_pq, 'wb') as dst:
      dst.write(src.read())

    gz_handler = FileEnrichmentHandler(path=gz_pq, join_key='id')
    peeked = gz_handler.get_output_schema()
    with gz_handler:
      loaded_schema = gz_handler._table.schema
      self.assertEqual(peeked, loaded_schema)
      self.assertEqual(dict(peeked)['user.name'], Optional[str])
      self.assertEqual(dict(peeked)['tags'], list[str])
      self.assertEqual(dict(peeked)['opt_tags'], Optional[list[str]])
      _, r1 = gz_handler(beam.Row(id=1))
      self.assertEqual(getattr(r1, 'user.name'), 'alice')
      self.assertEqual(r1.tags, ['a'])

    # Multi-file Parquet with differing columns.
    p1 = os.path.join(self.temp_dir.name, 'mpart1.parquet')
    p2 = os.path.join(self.temp_dir.name, 'mpart2.parquet')
    pq.write_table(pa.table({'id': [1], 'a': ['x']}), p1)
    pq.write_table(pa.table({'id': [2], 'a': ['y'], 'b': [10]}), p2)
    multi_pq = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'mpart*.parquet'), join_key='id')
    self.assertEqual(
        multi_pq.get_output_schema(), [('a', str), ('b', Optional[int])])
    with multi_pq:
      _, r1 = multi_pq(beam.Row(id=1))
      _, r2 = multi_pq(beam.Row(id=2))
      self.assertEqual(r1, beam.Row(a='x', b=None))
      self.assertEqual(r2, beam.Row(a='y', b=10))

    # Dotted nested column ('user.tags'), list with inner None elements,
    # dictionary/fixed-size Arrow types, and empty 0-row-group Parquet shard.
    nested_pq = os.path.join(self.temp_dir.name, 'nested_types.parquet')
    pq.write_table(
        pa.table({
            'id': [1, 2],
            'user.tags': [['a'], None],
            'inner_nulls': [['a', None], ['b']],
            'cat': pa.DictionaryArray.from_arrays(
                pa.array([0, 1], type=pa.int8()), pa.array(['x', 'y'])),
            'fixed_bin': pa.array([b'ab', b'cd'], type=pa.binary(2)),
        }),
        nested_pq,
    )
    nested_handler = FileEnrichmentHandler(path=nested_pq, join_key='id')
    nested_peeked = nested_handler.get_output_schema()
    with nested_handler:
      self.assertEqual(nested_peeked, nested_handler._table.schema)
      nested_map = dict(nested_peeked)
      self.assertEqual(nested_map['user.tags'], Optional[list[str]])
      self.assertEqual(nested_map['inner_nulls'], list[Optional[str]])
      self.assertEqual(nested_map['cat'], str)
      self.assertEqual(nested_map['fixed_bin'], bytes)

    # Empty 0-row-group Parquet shard alongside a non-null shard must NOT
    # mark non-null columns Optional in _peek_schema().
    empty_pq = os.path.join(self.temp_dir.name, 'epart1.parquet')
    nonempty_pq = os.path.join(self.temp_dir.name, 'epart2.parquet')
    pq.write_table(
        pa.table({
            'id': pa.array([], type=pa.int64()),
            'val': pa.array([], type=pa.string()),
        }),
        empty_pq,
    )
    pq.write_table(pa.table({'id': [1], 'val': ['ok']}), nonempty_pq)
    empty_shard_handler = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'epart*.parquet'), join_key='id')
    self.assertEqual(empty_shard_handler.get_output_schema(), [('val', str)])

    # Empty 0-row shard missing column 'b' alongside a non-empty shard with
    # non-null 'b' must keep 'b' non-Optional (matching _load_parquet).
    em1 = os.path.join(self.temp_dir.name, 'emiss1.parquet')
    em2 = os.path.join(self.temp_dir.name, 'emiss2.parquet')
    pq.write_table(pa.table({'id': pa.array([], type=pa.int64())}), em1)
    pq.write_table(pa.table({'id': [1], 'b': [42]}), em2)
    em_handler = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'emiss*.parquet'), join_key='id')
    em_peeked = em_handler.get_output_schema()
    self.assertEqual(em_peeked, [('b', int)])
    with em_handler:
      self.assertEqual(em_handler._table.schema, em_peeked)

    # Nested list-of-list inner nullability and write_statistics=False lists.
    deep_pq = os.path.join(self.temp_dir.name, 'deep_list.parquet')
    pq.write_table(
        pa.table({
            'id': [1, 2],
            'nested_lists': [[[1, None]], [[2]]],
        }),
        deep_pq,
    )
    deep_h = FileEnrichmentHandler(path=deep_pq, join_key='id')
    deep_peeked = deep_h.get_output_schema()
    self.assertEqual(deep_peeked, [('nested_lists', list[list[Optional[int]]])])
    with deep_h:
      self.assertEqual(deep_h._table.schema, deep_peeked)

    nostats_pq = os.path.join(self.temp_dir.name, 'nostats.parquet')
    pq.write_table(
        pa.table({
            'id': [1, 2],
            'items': [[1, None], [2]],
        }),
        nostats_pq,
        write_statistics=False,
    )
    nostats_h = FileEnrichmentHandler(path=nostats_pq, join_key='id')
    nostats_peeked = nostats_h.get_output_schema()
    self.assertEqual(nostats_peeked, [('items', list[Optional[int]])])
    with nostats_h:
      self.assertEqual(nostats_h._table.schema, nostats_peeked)

    # Multi-file FixedSizeListArray where shard 1 omits 'pair' (causing
    # pa.concat_tables to pad with outer nulls and unmasked null child slots)
    # must NOT falsely mark inner elements Optional.
    from apache_beam.transforms.enrichment_handlers.file import _parquet_list_null_depths
    self.assertEqual(
        _parquet_list_null_depths(
            pa.array([[1, 2], None], type=pa.list_(pa.int64(), 2))),
        set())
    self.assertEqual(
        _parquet_list_null_depths(
            pa.array([[1, None], None], type=pa.list_(pa.int64(), 2))), {0})
    fsl1 = os.path.join(self.temp_dir.name, 'fsl1.parquet')
    fsl2 = os.path.join(self.temp_dir.name, 'fsl2.parquet')
    pq.write_table(pa.table({'id': [1]}), fsl1)
    pq.write_table(
        pa.table({
            'id': [2],
            'pair': pa.array([[1, 2]], type=pa.list_(pa.int64(), 2)),
        }),
        fsl2,
    )
    fsl_h = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'fsl*.parquet'), join_key='id')
    fsl_peeked = fsl_h.get_output_schema()
    self.assertEqual(fsl_peeked, [('pair', Optional[list[int]])])
    with fsl_h:
      self.assertEqual(fsl_h._table.schema, fsl_peeked)

    # Multi-file Parquet with unselected column type drift must NOT degrade
    # get_output_schema() when select_fields excludes the drifting column, and
    # a shard lacking all requested columns must keep selected cols non-Optional.
    d1 = os.path.join(self.temp_dir.name, 'drift1.parquet')
    d2 = os.path.join(self.temp_dir.name, 'drift2.parquet')
    d3 = os.path.join(self.temp_dir.name, 'drift3.parquet')
    pq.write_table(pa.table({'id': [1], 'price': [9.5], 'debug': ['abc']}), d1)
    pq.write_table(pa.table({'id': [2], 'price': [10.5], 'debug': [123]}), d2)
    pq.write_table(pa.table({'unrelated': ['only']}), d3)
    drift_h = FileEnrichmentHandler(
        path=os.path.join(self.temp_dir.name, 'drift*.parquet'),
        join_key='id',
        select_fields=['price'])
    drift_peeked = drift_h.get_output_schema()
    self.assertEqual(drift_peeked, [('price', float)])
    with drift_h:
      self.assertEqual(drift_h._table.schema, drift_peeked)

  @pytest.mark.uses_pyarrow
  def test_pickle_shared_numeric_keys_directory_single_json_and_pipeline(self):
    import pickle
    from unittest import mock

    import numpy as np

    # Single JSON object file + lazy __call__ without __enter__.
    single_obj_path = os.path.join(self.temp_dir.name, 'single_obj.json')
    with open(single_obj_path, 'w', encoding='utf-8') as f:
      f.write('{"id": 1, "name": "solo"}')
    lazy_h = FileEnrichmentHandler(path=single_obj_path, join_key='id')
    _, lazy_resp = lazy_h(beam.Row(id=1))
    self.assertEqual(lazy_resp, beam.Row(name='solo'))

    # Pickling strips _table; two unpickled instances share a single load.
    self.assertIsNone(pickle.loads(pickle.dumps(lazy_h))._table)
    fresh_h = FileEnrichmentHandler(path=single_obj_path, join_key='id')
    p1 = pickle.loads(pickle.dumps(fresh_h))
    p2 = pickle.loads(pickle.dumps(fresh_h))
    orig_load = FileEnrichmentHandler._load_lookup_table
    with mock.patch.object(FileEnrichmentHandler,
                           '_load_lookup_table',
                           autospec=True,
                           side_effect=orig_load) as load_spy:
      with p1, p2:
        self.assertIs(p1._table, p2._table)
        self.assertEqual(load_spy.call_count, 1)

    # Numeric cross-type (1 vs 1.0, np.int64(1) prefers int row over str '1'),
    # Decimal('NaN'), np.float32('nan'), np.bool_(True) isolation.
    num_path = self._write_jsonl(
        'numeric_keys.jsonl',
        [
            {
                'id': 1, 'v': 'int_row'
            },
            {
                'id': '1', 'v': 'str_row'
            },
            {
                'id': 2.0, 'v': 'float_row'
            },
            {
                'id': True, 'v': 'bool_row'
            },
            {
                'id': 'nan', 'v': 'literal_nan'
            },
        ],
    )
    num_h = FileEnrichmentHandler(
        path=num_path, join_key='id', exception_level=ExceptionLevel.QUIET)
    with num_h:
      self.assertEqual(num_h(beam.Row(id=np.int64(1)))[1].v, 'int_row')
      self.assertEqual(num_h(beam.Row(id=1.0))[1].v, 'int_row')
      self.assertEqual(num_h(beam.Row(id=2))[1].v, 'float_row')
      self.assertEqual(num_h(beam.Row(id=np.bool_(True)))[1].v, 'bool_row')
      self.assertEqual(num_h(beam.Row(id=np.float32('nan')))[1], beam.Row())
      self.assertEqual(
          num_h(beam.Row(id=decimal.Decimal('NaN')))[1], beam.Row())

    # Precision-safe numeric lookups (int > 2**53, Fraction, 10**400) and
    # str/bytes subclass lookups (np.str_, StrEnum, np.bytes_).
    class _Region(str, enum.Enum):
      US = 'US'

    prec_path = self._write_jsonl(
        'precision_keys.jsonl',
        [
            {
                'id': float(2**53), 'v': 'f_2_53'
            },
            {
                'id': 'US', 'v': 'region_us'
            },
        ],
    )
    prec_h = FileEnrichmentHandler(
        path=prec_path, join_key='id', exception_level=ExceptionLevel.QUIET)
    with prec_h:
      self.assertEqual(prec_h(beam.Row(id=2**53))[1].v, 'f_2_53')
      self.assertEqual(prec_h(beam.Row(id=2**53 + 1))[1], beam.Row())
      self.assertEqual(
          prec_h(beam.Row(id=fractions.Fraction(2**53 + 1, 1)))[1], beam.Row())
      self.assertEqual(prec_h(beam.Row(id=10**400))[1], beam.Row())
      self.assertEqual(prec_h(beam.Row(id=np.str_('US')))[1].v, 'region_us')
      self.assertEqual(prec_h(beam.Row(id=_Region.US))[1].v, 'region_us')

    # Exact Decimal and large-integral Fraction cross-type lookups.
    exact_num_path = self._write_jsonl(
        'exact_num_keys.jsonl',
        [
            {
                'id': 1, 'v': 'int_one'
            },
            {
                'id': '1', 'v': 'str_one'
            },
            {
                'id': 1.5, 'v': 'float_1_5'
            },
            {
                'id': 2**53 + 1, 'v': 'big_int'
            },
            {
                'id': 10**400, 'v': 'huge_int'
            },
        ],
    )
    exact_h = FileEnrichmentHandler(
        path=exact_num_path,
        join_key='id',
        exception_level=ExceptionLevel.QUIET)
    with exact_h:
      self.assertEqual(
          exact_h(beam.Row(id=decimal.Decimal('1.00')))[1].v, 'int_one')
      self.assertEqual(
          exact_h(beam.Row(id=decimal.Decimal('1.50')))[1].v, 'float_1_5')
      self.assertEqual(
          exact_h(beam.Row(id=fractions.Fraction(2**53 + 1, 1)))[1].v,
          'big_int')
      self.assertEqual(
          exact_h(beam.Row(id=fractions.Fraction(10**400, 1)))[1].v, 'huge_int')

    if pa is not None and pq is not None:
      bin_pq = os.path.join(self.temp_dir.name, 'bin_keys.parquet')
      pq.write_table(pa.table({'id': [b'abc'], 'label': ['hit']}), bin_pq)
      bin_h = FileEnrichmentHandler(
          path=bin_pq, join_key='id', exception_level=ExceptionLevel.QUIET)
      with bin_h:
        self.assertEqual(bin_h(beam.Row(id=np.bytes_(b'abc')))[1].label, 'hit')
        self.assertEqual(bin_h(beam.Row(id=b'miss'))[1], beam.Row())

      # Decimal Parquet key matched by int, float, and Fraction.
      dec_pq = os.path.join(self.temp_dir.name, 'dec_keys.parquet')
      pq.write_table(
          pa.table({
              'id': pa.array([decimal.Decimal('1.00'), decimal.Decimal('1.50')],
                             type=pa.decimal128(10, 2)),
              'label': ['d_one', 'd_half'],
          }),
          dec_pq)
      dec_h = FileEnrichmentHandler(
          path=dec_pq, join_key='id', exception_level=ExceptionLevel.QUIET)
      with dec_h:
        self.assertEqual(dec_h(beam.Row(id=1))[1].label, 'd_one')
        self.assertEqual(dec_h(beam.Row(id=1.5))[1].label, 'd_half')
        self.assertEqual(
            dec_h(beam.Row(id=fractions.Fraction(1, 1)))[1].label, 'd_one')

      # Missing pyarrow propagates ImportError from get_output_schema() and
      # __enter__() rather than falling back via except Exception.
      from apache_beam.transforms.enrichment_handlers import file as file_mod
      no_pa_h = FileEnrichmentHandler(path=bin_pq, join_key='id')
      with mock.patch.object(file_mod, 'pa', None), mock.patch.object(
          file_mod, 'pq', None):
        with self.assertRaises(ImportError):
          no_pa_h.get_output_schema()
        with self.assertRaises(ImportError):
          no_pa_h.__enter__()

      # Missing row_key reports 'row_key' accurately in KeyError.
      rk_h = FileEnrichmentHandler(
          path=bin_pq, join_key='id', row_key='input_id')
      with rk_h:
        with self.assertRaisesRegex(KeyError, "row_key 'input_id' not found"):
          rk_h(beam.Row(other=1))
        with self.assertRaisesRegex(KeyError, "row_key 'input_id' not found"):
          rk_h.get_cache_key(beam.Row(other=1))

    # Local directory path without trailing slash expands files cleanly.
    sub_dir = os.path.join(self.temp_dir.name, 'ref_dir')
    os.makedirs(sub_dir)
    with open(os.path.join(sub_dir, 'part.csv'), 'w', encoding='utf-8') as f:
      f.write('id,label\n1,from_dir\n')
    dir_h = FileEnrichmentHandler(
        path=sub_dir, join_key='id', file_format='csv')
    with dir_h:
      self.assertEqual(dir_h(beam.Row(id=1))[1], beam.Row(label='from_dir'))

    # Explicit delimiter=',' with file_format='tsv' is preserved.
    tsv_comma = self._write_csv('explicit.tsv', 'id,label\n1,comma_tsv\n')
    tsv_comma_h = FileEnrichmentHandler(
        path=tsv_comma, join_key='id', file_format='tsv', delimiter=',')
    with tsv_comma_h:
      self.assertEqual(
          tsv_comma_h(beam.Row(id=1))[1], beam.Row(label='comma_tsv'))

    # End-to-end Enrichment pipeline with missing keys (QUIET).
    with beam.Pipeline() as p:
      res = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=999)])
          | Enrichment(
              FileEnrichmentHandler(
                  path=single_obj_path,
                  join_key='id',
                  exception_level=ExceptionLevel.QUIET)))
      assert_that(
          res, equal_to([beam.Row(id=1, name='solo'), beam.Row(id=999)]))


if __name__ == '__main__':
  unittest.main()
