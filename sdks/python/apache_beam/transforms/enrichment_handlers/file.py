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
import csv
import decimal
import io
import itertools
import json
import logging
import math
import numbers
import os
from typing import Any
from typing import Optional

import apache_beam as beam
from apache_beam.io.filesystems import FileSystems
from apache_beam.transforms.enrichment import EnrichmentSourceHandler
from apache_beam.transforms.enrichment_handlers.utils import ExceptionLevel
from apache_beam.utils import shared

try:
  import pyarrow as pa
  import pyarrow.parquet as pq
except ImportError:
  pa = None  # type: ignore[assignment]
  pq = None  # type: ignore[assignment]

__all__ = [
    'FileEnrichmentHandler',
]

_LOGGER = logging.getLogger(__name__)

_FORMAT_ALIASES = {
    'parquet': 'parquet',
    'pq': 'parquet',
    'csv': 'csv',
    'tsv': 'tsv',
    'json': 'json',
    'jsonl': 'jsonl',
    'ndjson': 'jsonl',
}

_COMPRESSED_EXTENSIONS = frozenset(
    ('gz', 'bz2', 'zst', 'zstd', 'xz', 'lzma', 'deflate'))

_MAX_JSON_SAMPLE_BUFFER_BYTES = 4 * 1024 * 1024


def _is_bool_like(value: Any) -> bool:
  return isinstance(value, bool) or (
      type(value).__module__ == 'numpy' and
      type(value).__name__ in ('bool', 'bool_'))


def _is_nan(value: Any) -> bool:
  if isinstance(value, float):
    return math.isnan(value)
  if isinstance(value, decimal.Decimal):
    return value.is_nan()
  if not _is_bool_like(value) and isinstance(value, numbers.Real):
    try:
      return math.isnan(float(value))
    except (TypeError, ValueError, OverflowError):
      return False
  return False


def _is_arrow_list_type(arrow_type: Any) -> bool:
  if pa is None:
    return False
  if pa.types.is_dictionary(arrow_type):
    return _is_arrow_list_type(arrow_type.value_type)
  return (
      pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or
      pa.types.is_fixed_size_list(arrow_type))


def _arrow_list_depth(arrow_type: Any) -> int:
  depth = 0
  cur = arrow_type
  while pa is not None:
    if pa.types.is_dictionary(cur):
      cur = cur.value_type
      continue
    if (pa.types.is_list(cur) or pa.types.is_large_list(cur) or
        pa.types.is_fixed_size_list(cur)):
      depth += 1
      cur = cur.value_type
    else:
      break
  return depth


def _arrow_list_schema_null_depths(arrow_type: Any) -> set[int]:
  depths: set[int] = set()
  depth = 0
  cur = arrow_type
  while pa is not None:
    if pa.types.is_dictionary(cur):
      cur = cur.value_type
      continue
    if (pa.types.is_list(cur) or pa.types.is_large_list(cur) or
        pa.types.is_fixed_size_list(cur)):
      if cur.value_field.nullable:
        depths.add(depth)
      cur = cur.value_type
      depth += 1
    else:
      break
  return depths


def _parquet_list_null_depths(arrow_col: Any) -> set[int]:
  depths: set[int] = set()

  def _walk(arr: Any, depth: int) -> None:
    chunks = arr.chunks if hasattr(arr, 'chunks') else [arr]
    for chunk in chunks:
      if pa is not None and pa.types.is_dictionary(chunk.type):
        chunk = chunk.dictionary_decode()
      if (pa is not None and pa.types.is_fixed_size_list(chunk.type) and
          chunk.null_count > 0):
        chunk = chunk.drop_null()
      values = getattr(chunk, 'values', None)
      if values is None:
        continue
      if values.null_count > 0:
        depths.add(depth)
      _walk(values, depth + 1)

  _walk(arrow_col, 0)
  return depths


def _copy_if_mutable(value: Any) -> Any:
  if isinstance(value, (list, dict, set, bytearray)):
    return copy.deepcopy(value)
  return value


def _read_all_bytes(file_obj: Any) -> bytes:
  """Reads a binary file-like object to EOF (handles CompressedFile chunks)."""
  chunks: list[bytes] = []
  while True:
    chunk = file_obj.read()
    if not chunk:
      break
    chunks.append(chunk)
  return b''.join(chunks)


class _ReadableStreamAdapter(io.RawIOBase):
  """Adapts Beam CompressedFile (which lacks writable and exposes
  seekable/closed as non-standard attributes) for io.TextIOWrapper."""
  def __init__(self, wrapped: Any):
    self._wrapped = wrapped

  def readable(self) -> bool:
    return True

  def writable(self) -> bool:
    return False

  def seekable(self) -> bool:
    return False

  def readinto(self, b: Any) -> int:
    data = self._wrapped.read(len(b))
    if not data:
      return 0
    n = len(data)
    b[:n] = data
    return n


def _open_text_stream(file_obj: Any, encoding: str) -> io.TextIOWrapper:
  raw: Any = (
      file_obj if hasattr(file_obj, 'writable') else io.BufferedReader(
          _ReadableStreamAdapter(file_obj)))
  return io.TextIOWrapper(raw, encoding=encoding, newline='')


def _as_seekable_binary(file_obj: Any) -> Any:
  seekable = getattr(file_obj, 'seekable', None)
  if (callable(seekable) and seekable() and
      isinstance(getattr(file_obj, 'closed', None), bool)):
    return file_obj
  return io.BytesIO(_read_all_bytes(file_obj))


class _LookupTable:
  """Weak-referenceable container for in-memory reference records and schema."""
  def __init__(
      self,
      records: dict[tuple[type, Any], dict[str, Any]],
      str_records: dict[str, tuple[type, Any]],
      schema: list[tuple[str, Any]],
  ):
    self.records = records
    self.str_records = str_records
    self.schema = schema

  def get(self, key: Any) -> Optional[dict[str, Any]]:
    if key is None or _is_nan(key):
      return None
    if _is_bool_like(key):
      return self.records.get((bool, bool(key)))
    typed_key = (type(key), key)
    try:
      if typed_key in self.records:
        return self.records[typed_key]
    except TypeError:
      return None
    if isinstance(key, bytes):
      return (
          self.records.get(
              (bytes, bytes(key))) if type(key) is not bytes else None)
    # Normalize numeric scalars (including NumPy int/float, Decimal, and
    # Rational/Real) for exact cross-type lookups before string matching.
    if isinstance(key, numbers.Integral):
      int_val = int(key)
      if (int, int_val) in self.records:
        return self.records[(int, int_val)]
      dec_val = decimal.Decimal(int_val)
      if (decimal.Decimal, dec_val) in self.records:
        return self.records[(decimal.Decimal, dec_val)]
      try:
        float_val: Optional[float] = float(int_val)
      except OverflowError:
        float_val = None
      if (float_val is not None and math.isfinite(float_val) and
          int(float_val) == int_val and (float, float_val) in self.records):
        return self.records[(float, float_val)]
    elif isinstance(key, decimal.Decimal):
      if key.is_finite():
        int_val = int(key)
        if key == int_val and (int, int_val) in self.records:
          return self.records[(int, int_val)]
        try:
          float_val = float(key)
        except OverflowError:
          float_val = None
        if (float_val is not None and math.isfinite(float_val) and
            key == decimal.Decimal.from_float(float_val) and
            (float, float_val) in self.records):
          return self.records[(float, float_val)]
    elif isinstance(key, numbers.Real):
      if isinstance(key, numbers.Rational) and key.denominator == 1:
        int_val = int(key.numerator)
        if (int, int_val) in self.records:
          return self.records[(int, int_val)]
        dec_val = decimal.Decimal(int_val)
        if (decimal.Decimal, dec_val) in self.records:
          return self.records[(decimal.Decimal, dec_val)]
      try:
        float_val = float(key)
      except OverflowError:
        float_val = None
      if float_val is not None:
        if (float, float_val) in self.records and key == float_val:
          return self.records[(float, float_val)]
        if math.isfinite(float_val):
          if float_val.is_integer():
            int_val = int(float_val)
            if (int, int_val) in self.records and key == int_val:
              return self.records[(int, int_val)]
          dec_from_float = decimal.Decimal.from_float(float_val)
          if ((decimal.Decimal, dec_from_float) in self.records and
              key == float_val):
            return self.records[(decimal.Decimal, dec_from_float)]
    str_key = str.__str__(key) if isinstance(key, str) else str(key)
    if type(key) is not str and (str, str_key) in self.records:
      return self.records[(str, str_key)]
    if str_key in self.str_records:
      return self.records.get(self.str_records[str_key])
    return None


def _arrow_type_to_python_type(
    arrow_type: Any,
    list_null_depths: Optional[set[int]] = None,
    _depth: int = 0) -> Any:
  if pa is None:
    return Any
  if pa.types.is_dictionary(arrow_type):
    return _arrow_type_to_python_type(
        arrow_type.value_type, list_null_depths=list_null_depths, _depth=_depth)
  if pa.types.is_boolean(arrow_type):
    return bool
  if pa.types.is_integer(arrow_type):
    return int
  if pa.types.is_floating(arrow_type):
    return float
  if pa.types.is_decimal(arrow_type):
    return decimal.Decimal
  if (pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type) or
      pa.types.is_unicode(arrow_type)):
    return str
  if (pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type) or
      pa.types.is_fixed_size_binary(arrow_type)):
    return bytes
  if (pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type) or
      pa.types.is_fixed_size_list(arrow_type)):
    elem_type = _arrow_type_to_python_type(
        arrow_type.value_type,
        list_null_depths=list_null_depths,
        _depth=_depth + 1)
    if (list_null_depths and _depth in list_null_depths and
        elem_type is not Any):
      elem_type = Optional[elem_type]
    return list[elem_type]  # type: ignore[valid-type]
  return Any


def _is_int_string(val: str) -> bool:
  s = val.strip()
  if not s or not s.isascii():
    return False
  unsigned = s[1:] if s[0] in ('+', '-') else s
  if not unsigned.isdigit():
    return False
  if len(unsigned) > 1 and unsigned.startswith('0'):
    return False
  return True


def _is_float_string(val: str) -> bool:
  s = val.strip()
  if not s or not s.isascii() or '_' in s:
    return False
  unsigned = s[1:] if s[0] in ('+', '-') else s
  int_part = unsigned.split('.', 1)[0].split('e', 1)[0].split('E', 1)[0]
  if len(int_part) > 1 and int_part.startswith('0'):
    return False
  try:
    parsed = float(s)
    return not (math.isnan(parsed) or math.isinf(parsed))
  except ValueError:
    return False


def _infer_and_convert_csv_column(
    raw_values: list[Optional[str]],
    parse_types: bool = True) -> tuple[list[Any], Any]:
  has_null = any(v is None or v == '' for v in raw_values)
  non_empty = [v for v in raw_values if v is not None and v != '']
  if not non_empty or not parse_types:
    converted = [None if (v is None or v == '') else v for v in raw_values]
    base_type: Any = str
    return converted, (Optional[base_type] if has_null else base_type)

  if all(v.strip().lower() in ('true', 'false') for v in non_empty):
    converted = [
        None if (v is None or v == '') else (v.strip().lower() == 'true')
        for v in raw_values
    ]
    base_type = bool
  elif all(_is_int_string(v) for v in non_empty):
    converted = [
        None if (v is None or v == '') else int(v.strip()) for v in raw_values
    ]
    base_type = int
  elif all(_is_float_string(v) for v in non_empty):
    converted = [
        None if (v is None or v == '') else float(v.strip()) for v in raw_values
    ]
    base_type = float
  else:
    converted = [None if (v is None or v == '') else v for v in raw_values]
    base_type = str

  return converted, (Optional[base_type] if has_null else base_type)


def _infer_python_column_type(values: list[Any]) -> Any:
  has_null = any(v is None for v in values)
  non_null = [v for v in values if v is not None]
  if not non_null:
    return Any

  types_seen = {type(v) for v in non_null}
  if types_seen == {bool}:
    base_type: Any = bool
  elif types_seen == {int}:
    base_type = int
  elif types_seen <= {int, float}:
    base_type = float
  elif types_seen == {str}:
    base_type = str
  elif types_seen == {bytes}:
    base_type = bytes
  elif types_seen == {list}:
    elem_values = [elem for v in non_null for elem in v]
    elem_type = (_infer_python_column_type(elem_values) if elem_values else Any)
    base_type = list[elem_type]  # type: ignore[valid-type]
  elif types_seen == {dict}:
    key_values = [k for v in non_null for k in v.keys()]
    val_values = [val for v in non_null for val in v.values()]
    key_type = _infer_python_column_type(key_values) if key_values else str
    val_type = _infer_python_column_type(val_values) if val_values else Any
    base_type = dict[key_type, val_type]  # type: ignore[valid-type]
  else:
    base_type = Any

  return Optional[base_type] if (
      has_null and base_type is not Any) else base_type


class FileEnrichmentHandler(EnrichmentSourceHandler[beam.Row, beam.Row]):
  """Enrichment handler for file-backed reference tables (Parquet, CSV, JSON/JSONL).

  Loads a reference file via :class:`apache_beam.io.filesystems.FileSystems`
  in worker ``__enter__`` and shares the in-memory lookup dictionary across
  worker threads via :class:`apache_beam.utils.shared.Shared`.

  The shared lookup table is loaded once per worker process and remains static
  for the worker's lifetime (there is no automatic TTL or periodic reload in
  streaming pipelines). Duplicate ``join_key`` rows use last-write-wins
  semantics in file order. Lookup keys match by exact ``(type, value)`` first,
  then exact numeric cross-type normalization (``numbers.Integral`` /
  ``numbers.Real``, including NumPy scalars, without lossy rounding), and
  finally string-representation fallback for non-``bool``, non-``bytes``,
  non-``NaN`` keys; ``None`` and ``NaN`` keys never match.

  Args:
    path (str): Path or file pattern to the reference file (e.g. `.parquet`,
      `.csv`, `.json`, or `.jsonl` on local disk, GCS, or S3).
    join_key (str): Key column name in the reference file (and in the input
      `beam.Row` unless `row_key` is specified separately).
    row_key (Optional[str]): Field name in the input `beam.Row` to use for
      lookup. Defaults to `join_key`.
    select_fields (Optional[list[str]]): List of column names to select from
      the reference file. If `None`, all columns other than `join_key` are
      returned.
    file_format (Optional[str]): Explicit file format (`"parquet"`, `"csv"`,
      `"tsv"`, `"json"`, or `"jsonl"`). If omitted, inferred from `path`.
    delimiter (Optional[str]): Single-character field delimiter for delimited
      files. Defaults to `"\t"` for TSV and `","` for CSV.
    encoding (str): Text encoding for CSV/JSON/JSONL files. Defaults to
      `"utf-8"`.
    parse_csv_types (bool): Whether to infer primitive types (`int`, `float`,
      `bool`, `str`) for CSV columns. Defaults to `True`.
    exception_level (ExceptionLevel): Controls behavior when a key is not
      found in the reference file. Defaults to `ExceptionLevel.WARN`.
  """
  def __init__(
      self,
      path: str,
      join_key: str = "",
      *,
      row_key: Optional[str] = None,
      select_fields: Optional[list[str]] = None,
      file_format: Optional[str] = None,
      delimiter: Optional[str] = None,
      encoding: str = 'utf-8',
      parse_csv_types: bool = True,
      exception_level: ExceptionLevel = ExceptionLevel.WARN,
  ):
    if not path:
      raise ValueError("`path` must be provided for FileEnrichmentHandler.")
    if not join_key and not row_key:
      raise ValueError(
          "Please specify `join_key` (or `row_key`) to identify the lookup "
          "key column.")
    if not isinstance(exception_level, ExceptionLevel):
      raise ValueError(
          f"`exception_level` must be an ExceptionLevel, got "
          f"{type(exception_level).__name__}.")
    self._path = path
    self._join_key = join_key or (row_key or "")
    self._row_key = row_key or self._join_key
    self._select_fields = (
        list(dict.fromkeys(select_fields))
        if select_fields is not None else None)
    raw_format = file_format or self._infer_format(path)
    normalized_format = _FORMAT_ALIASES.get(raw_format.lower())
    if not normalized_format:
      raise ValueError(
          f"Unsupported file format '{raw_format}'. Supported formats are: "
          "parquet, csv, tsv, json, jsonl.")
    self._format = normalized_format
    if delimiter is not None and (not isinstance(delimiter, str) or
                                  len(delimiter) != 1):
      raise ValueError(
          f"`delimiter` must be a single-character string, got {delimiter!r}.")
    self._delimiter = (
        delimiter if delimiter is not None else
        ('\t' if self._format == 'tsv' else ','))
    self._encoding = encoding
    self._parse_csv_types = parse_csv_types
    self._exception_level = exception_level
    self._shared_handle = shared.Shared()
    self._table: Optional[_LookupTable] = None
    self._cached_schema: Optional[list[tuple[str, Any]]] = None

  @staticmethod
  def _infer_format(path: str) -> str:
    clean_path = path.rstrip('*')
    _, ext = os.path.splitext(clean_path)
    ext = ext.lstrip('.').lower()
    if ext in _COMPRESSED_EXTENSIONS:
      _, ext = os.path.splitext(clean_path[:-len(ext) - 1])
      ext = ext.lstrip('.').lower()
    if not ext:
      raise ValueError(
          f"Could not infer file format from path '{path}'. Please specify "
          "`file_format` explicitly.")
    return ext

  def _resolve_paths(self) -> list[str]:
    pattern = (
        os.path.join(self._path, '*')
        if os.path.isdir(self._path) else self._path)
    match_results = FileSystems.match([pattern])
    if match_results and match_results[0].metadata_list:
      matched = sorted(
          m.path for m in match_results[0].metadata_list
          if not m.path.endswith(('/', '\\')) and not os.path.isdir(m.path))
      if matched:
        return matched
    if (not self._path.endswith(('/', '\\')) and
        not os.path.isdir(self._path) and FileSystems.exists(self._path)):
      return [self._path]
    raise FileNotFoundError(f"Reference file not found at path: {self._path}")

  def _determine_target_columns(self, all_columns: list[str]) -> list[str]:
    if self._join_key not in all_columns:
      raise KeyError(
          f"join_key '{self._join_key}' not found in reference file columns: "
          f"{all_columns}")
    if self._select_fields is not None:
      missing = [c for c in self._select_fields if c not in all_columns]
      if missing:
        raise KeyError(
            f"select_fields {missing} not found in reference file columns: "
            f"{all_columns}")
      return list(self._select_fields)
    return [c for c in all_columns if c != self._join_key]

  def _effective_text_encoding(self) -> str:
    if self._encoding.lower().replace('_', '-') in ('utf-8', 'utf8'):
      return 'utf-8-sig'
    return self._encoding

  def _insert_record(
      self,
      records: dict[tuple[type, Any], dict[str, Any]],
      str_records: dict[str, tuple[type, Any]],
      key: Any,
      projected: dict[str, Any],
      file_path: str,
      raw_str_key: Optional[str] = None,
  ) -> None:
    if key is None or _is_nan(key):
      return
    if _is_bool_like(key):
      key = bool(key)
    typed_key = (type(key), key)
    try:
      records[typed_key] = projected
    except TypeError as e:
      raise TypeError(
          f"Unhashable join_key '{self._join_key}' value of type "
          f"{type(key).__name__} in '{file_path}': {e}") from e
    if not isinstance(key, (str, bool, bytes)):
      str_records[str(key)] = typed_key
    if raw_str_key is not None and raw_str_key.strip() != '' and not isinstance(
        key, (bool, bytes)):
      if not (isinstance(key, str) and raw_str_key == key):
        str_records[raw_str_key] = typed_key

  def _load_parquet(self, file_paths: list[str]) -> _LookupTable:
    if pa is None or pq is None:
      raise ImportError(
          "pyarrow is required to read Parquet files in FileEnrichmentHandler.")
    tables = []
    all_columns: list[str] = []
    seen_columns: set[str] = set()
    requested_cols = (
        list(dict.fromkeys([self._join_key, *self._select_fields]))
        if self._select_fields is not None else None)
    for file_path in file_paths:
      with FileSystems.open(file_path) as f:
        source = _as_seekable_binary(f)
        pf = pq.ParquetFile(source)
        file_cols = list(pf.schema_arrow.names)
        for c in file_cols:
          if c not in seen_columns:
            seen_columns.add(c)
            all_columns.append(c)
        if requested_cols is not None:
          cols_to_read = [c for c in requested_cols if c in file_cols]
          if cols_to_read:
            tables.append(pf.read(columns=cols_to_read))
        else:
          tables.append(pf.read())

    target_cols = self._determine_target_columns(all_columns)
    combined = (
        pa.concat_tables(tables, promote_options='default')
        if len(tables) > 1 else tables[0])

    rows = combined.to_pylist()
    records: dict[tuple[type, Any], dict[str, Any]] = {}
    str_records: dict[str, tuple[type, Any]] = {}

    for row in rows:
      key = row.get(self._join_key)
      projected = {c: row.get(c) for c in target_cols}
      self._insert_record(records, str_records, key, projected, self._path)

    schema: list[tuple[str, Any]] = []
    arrow_schema = combined.schema
    for c in target_cols:
      field = arrow_schema.field(c)
      col = combined.column(c)
      list_null_depths = (
          _parquet_list_null_depths(col)
          if _is_arrow_list_type(field.type) else None)
      py_type = _arrow_type_to_python_type(
          field.type, list_null_depths=list_null_depths)
      has_null = col.null_count > 0
      if has_null and py_type is not Any:
        py_type = Optional[py_type]
      schema.append((c, py_type))

    return _LookupTable(records, str_records, schema)

  def _load_csv(self, file_paths: list[str]) -> _LookupTable:
    raw_rows: list[dict[str, Optional[str]]] = []
    fieldnames: list[str] = []
    seen_fieldnames: set[str] = set()
    per_file_cols: list[set[str]] = []
    text_encoding = self._effective_text_encoding()
    for file_path in file_paths:
      with FileSystems.open(file_path) as f:
        text = _read_all_bytes(f).decode(text_encoding)
      if not text.strip():
        continue
      reader = csv.DictReader(
          io.StringIO(text, newline=''), delimiter=self._delimiter)
      if reader.fieldnames:
        file_cols = list(reader.fieldnames)
        per_file_cols.append(set(file_cols))
        for col in file_cols:
          if col not in seen_fieldnames:
            seen_fieldnames.add(col)
            fieldnames.append(col)
      for row in reader:
        raw_rows.append(row)

    if not fieldnames:
      raise ValueError(
          f"No CSV header or records found in reference file(s): {self._path}")

    target_cols = self._determine_target_columns(fieldnames)
    key_raw = [r.get(self._join_key) for r in raw_rows]
    typed_keys, _ = _infer_and_convert_csv_column(
        key_raw, parse_types=self._parse_csv_types)

    typed_cols: dict[str, list[Any]] = {}
    schema: list[tuple[str, Any]] = []
    for c in target_cols:
      col_raw = [r.get(c) for r in raw_rows]
      converted, col_type = _infer_and_convert_csv_column(
          col_raw, parse_types=self._parse_csv_types)
      if any(c not in fcols for fcols in per_file_cols):
        col_type = Optional[col_type]
      typed_cols[c] = converted
      schema.append((c, col_type))

    records: dict[tuple[type, Any], dict[str, Any]] = {}
    str_records: dict[str, tuple[type, Any]] = {}
    for idx, key in enumerate(typed_keys):
      projected = {c: typed_cols[c][idx] for c in target_cols}
      self._insert_record(
          records,
          str_records,
          key,
          projected,
          self._path,
          raw_str_key=key_raw[idx])

    return _LookupTable(records, str_records, schema)

  @staticmethod
  def _parse_json_text(text: str, file_path: str) -> list[dict[str, Any]]:
    stripped = text.strip()
    if not stripped:
      return []
    if stripped.startswith('['):
      parsed = json.loads(stripped)
      if not isinstance(parsed, list):
        raise ValueError(
            f"Expected JSON array of objects in '{file_path}', got "
            f"{type(parsed).__name__}.")
      return parsed
    try:
      parsed = json.loads(stripped)
      if isinstance(parsed, list):
        return parsed
      if isinstance(parsed, dict):
        return [parsed]
      raise ValueError(
          f"Expected JSON object or array of objects in '{file_path}', got "
          f"{type(parsed).__name__}.")
    except json.JSONDecodeError:
      decoder = json.JSONDecoder()
      rows: list[dict[str, Any]] = []
      idx = 0
      length = len(stripped)
      while idx < length:
        while idx < length and stripped[idx].isspace():
          idx += 1
        if idx >= length:
          break
        obj, idx = decoder.raw_decode(stripped, idx)
        rows.append(obj)
      return rows

  @staticmethod
  def _sample_json_stream(
      text_stream: io.TextIOBase,
      file_path: str,
      max_rows: int = 100,
      chunk_size: int = 65536,
  ) -> list[dict[str, Any]]:
    decoder = json.JSONDecoder()
    buf = text_stream.read(chunk_size)
    idx = 0

    def _skip_ws(b: str, i: int) -> int:
      while i < len(b) and b[i].isspace():
        i += 1
      return i

    while True:
      idx = _skip_ws(buf, idx)
      if idx < len(buf):
        break
      more = text_stream.read(chunk_size)
      if not more:
        break
      buf += more
    if idx >= len(buf):
      return []

    in_array = False
    if buf[idx] == '[':
      in_array = True
      idx += 1

    rows: list[dict[str, Any]] = []
    while len(rows) < max_rows:
      while True:
        idx = _skip_ws(buf, idx)
        if idx < len(buf):
          break
        more = text_stream.read(chunk_size)
        if not more:
          break
        buf += more
      if idx >= len(buf):
        break
      if in_array and buf[idx] == ']':
        break

      while True:
        try:
          obj, next_idx = decoder.raw_decode(buf, idx)
          idx = next_idx
          break
        except json.JSONDecodeError:
          if len(buf) - idx >= _MAX_JSON_SAMPLE_BUFFER_BYTES:
            raise
          more = text_stream.read(chunk_size)
          if not more:
            raise
          buf += more

      if not isinstance(obj, dict):
        raise ValueError(
            f"Expected JSON object rows in '{file_path}', got "
            f"{type(obj).__name__}.")
      rows.append(obj)

      if idx > chunk_size:
        buf = buf[idx:]
        idx = 0

      while True:
        idx = _skip_ws(buf, idx)
        if idx < len(buf):
          break
        more = text_stream.read(chunk_size)
        if not more:
          break
        buf += more
      if in_array and idx < len(buf) and buf[idx] == ',':
        idx += 1

    return rows

  def _load_json(self, file_paths: list[str]) -> _LookupTable:
    raw_rows: list[dict[str, Any]] = []
    all_columns: list[str] = []
    seen_columns: set[str] = set()
    text_encoding = self._effective_text_encoding()

    for file_path in file_paths:
      with FileSystems.open(file_path) as f:
        text = _read_all_bytes(f).decode(text_encoding)
      file_rows = self._parse_json_text(text, file_path)
      for row in file_rows:
        if not isinstance(row, dict):
          raise ValueError(
              f"Expected JSON object rows in '{file_path}', got "
              f"{type(row).__name__}.")
        for k in row.keys():
          if k not in seen_columns:
            seen_columns.add(k)
            all_columns.append(k)
        raw_rows.append(row)

    if not all_columns:
      raise ValueError(
          f"No JSON object records found in reference file(s): {self._path}")

    target_cols = self._determine_target_columns(all_columns)
    records: dict[tuple[type, Any], dict[str, Any]] = {}
    str_records: dict[str, tuple[type, Any]] = {}
    col_values: dict[str, list[Any]] = {c: [] for c in target_cols}

    for row in raw_rows:
      key = row.get(self._join_key)
      projected = {c: row.get(c) for c in target_cols}
      for c in target_cols:
        col_values[c].append(projected[c])
      self._insert_record(records, str_records, key, projected, self._path)

    schema: list[tuple[str,
                       Any]] = [(c, _infer_python_column_type(col_values[c]))
                                for c in target_cols]
    return _LookupTable(records, str_records, schema)

  def _load_lookup_table(self) -> _LookupTable:
    file_paths = self._resolve_paths()
    if self._format == 'parquet':
      return self._load_parquet(file_paths)
    if self._format in ('csv', 'tsv'):
      return self._load_csv(file_paths)
    if self._format in ('json', 'jsonl'):
      return self._load_json(file_paths)
    raise ValueError(f"Unsupported file format: {self._format}")

  def _peek_schema(self) -> list[tuple[str, Any]]:
    """Infers output schema from file metadata/sample without loading all rows."""
    file_paths = self._resolve_paths()
    text_encoding = self._effective_text_encoding()

    if self._format == 'parquet':
      if pa is None or pq is None:
        raise ImportError(
            "pyarrow is required to read Parquet files in "
            "FileEnrichmentHandler.")
      arrow_schemas = []
      null_cols: dict[str, bool] = {}
      list_null_depths_by_col: dict[str, set[int]] = {}
      per_file_names: list[set[str]] = []
      requested_cols = (
          list(dict.fromkeys([self._join_key, *self._select_fields]))
          if self._select_fields is not None else None)

      for file_path in file_paths:
        with FileSystems.open(file_path) as f:
          source = _as_seekable_binary(f)
          pf = pq.ParquetFile(source)
          arrow_schema = pf.schema_arrow
          meta = pf.metadata
          file_col_set = set(arrow_schema.names)
          projected_schema = (
              pa.schema([
                  arrow_schema.field(c) for c in requested_cols
                  if c in file_col_set
              ]) if requested_cols is not None else arrow_schema)
          arrow_schemas.append(projected_schema)
          sorted_cols = sorted(file_col_set, key=len, reverse=True)
          if (meta is None or meta.num_rows > 0) and len(projected_schema) > 0:
            per_file_names.append(file_col_set)
          if meta is None:
            for name in projected_schema.names:
              field = projected_schema.field(name)
              if field.nullable:
                null_cols[name] = True
              else:
                null_cols.setdefault(name, False)
              if _is_arrow_list_type(field.type):
                list_null_depths_by_col.setdefault(name, set()).update(
                    _arrow_list_schema_null_depths(field.type))
          elif meta.num_row_groups == 0:
            for name in projected_schema.names:
              null_cols.setdefault(name, False)
          else:
            nested_rgs_to_verify: dict[str, list[int]] = {}
            for rg_idx in range(meta.num_row_groups):
              rg = meta.row_group(rg_idx)
              if rg.num_rows == 0:
                continue
              for col_idx in range(rg.num_columns):
                col = rg.column(col_idx)
                path_str = col.path_in_schema
                is_flat = path_str in file_col_set
                if is_flat:
                  top_col = path_str
                else:
                  top_col = next((
                      name for name in sorted_cols
                      if path_str.startswith(name + '.')),
                                 path_str.split('.')[0])
                is_target = (
                    (self._select_fields is None and
                     top_col != self._join_key) or (
                         self._select_fields is not None and
                         top_col in self._select_fields))
                stats = col.statistics
                if stats is not None and getattr(stats, 'has_null_count', True):
                  if (stats.null_count or 0) > 0:
                    if not is_flat and top_col in file_col_set:
                      if (is_target and _arrow_type_to_python_type(
                          arrow_schema.field(top_col).type) is not Any):
                        nested_rgs_to_verify.setdefault(top_col,
                                                        []).append(rg_idx)
                    else:
                      null_cols[top_col] = True
                  else:
                    null_cols.setdefault(top_col, False)
                elif top_col in file_col_set:
                  field = arrow_schema.field(top_col)
                  if (not is_flat and is_target and
                      _is_arrow_list_type(field.type)):
                    nested_rgs_to_verify.setdefault(top_col, []).append(rg_idx)
                  elif field.nullable:
                    null_cols[top_col] = True
                  else:
                    null_cols.setdefault(top_col, False)
            for col_name, rg_indices in nested_rgs_to_verify.items():
              field_type = arrow_schema.field(col_name).type
              is_list = _is_arrow_list_type(field_type)
              max_list_depth = _arrow_list_depth(field_type) if is_list else 0
              seen_rgs: set[int] = set()
              for rg_idx in rg_indices:
                if rg_idx in seen_rgs:
                  continue
                seen_rgs.add(rg_idx)
                rg_col = pf.read_row_group(
                    rg_idx, columns=[col_name]).column(col_name)
                if rg_col.null_count > 0:
                  null_cols[col_name] = True
                if is_list:
                  depths = _parquet_list_null_depths(rg_col)
                  if depths:
                    list_null_depths_by_col.setdefault(col_name,
                                                       set()).update(depths)
                if null_cols.get(col_name) and (not is_list or len(
                    list_null_depths_by_col.get(col_name,
                                                ())) >= max_list_depth):
                  break
              null_cols.setdefault(col_name, False)

      unified_schema = (
          pa.unify_schemas(arrow_schemas, promote_options='default')
          if len(arrow_schemas) > 1 else arrow_schemas[0])
      target_cols = self._determine_target_columns(list(unified_schema.names))
      parquet_schema: list[tuple[str, Any]] = []
      for c in target_cols:
        py_type = _arrow_type_to_python_type(
            unified_schema.field(c).type,
            list_null_depths=list_null_depths_by_col.get(c))
        is_nullable = null_cols.get(c, False) or any(
            c not in fnames for fnames in per_file_names)
        if is_nullable and py_type is not Any:
          py_type = Optional[py_type]
        parquet_schema.append((c, py_type))
      return parquet_schema

    if self._format in ('csv', 'tsv'):
      fieldnames: list[str] = []
      seen_fieldnames: set[str] = set()
      per_file_cols: list[set[str]] = []
      sample_rows: list[dict[str, Optional[str]]] = []
      per_file_sample_limit = max(1, 100 // max(1, len(file_paths)))
      for file_path in file_paths:
        with FileSystems.open(file_path) as f:
          text_stream = _open_text_stream(f, text_encoding)
          reader = csv.DictReader(text_stream, delimiter=self._delimiter)
          if reader.fieldnames and any(col.strip()
                                       for col in reader.fieldnames):
            file_cols = list(reader.fieldnames)
            per_file_cols.append(set(file_cols))
            for col in file_cols:
              if col not in seen_fieldnames:
                seen_fieldnames.add(col)
                fieldnames.append(col)
            sample_rows.extend(itertools.islice(reader, per_file_sample_limit))
      if not fieldnames:
        raise ValueError(
            f"No CSV header or records found in reference file(s): "
            f"{self._path}")
      target_cols = self._determine_target_columns(fieldnames)
      schema: list[tuple[str, Any]] = []
      for c in target_cols:
        col_raw = [r.get(c) for r in sample_rows]
        _, col_type = _infer_and_convert_csv_column(
            col_raw, parse_types=self._parse_csv_types)
        if any(c not in fcols for fcols in per_file_cols):
          col_type = Optional[col_type]
        schema.append((c, col_type))
      return schema

    if self._format in ('json', 'jsonl'):
      json_sample_rows: list[dict[str, Any]] = []
      per_file_sample_limit = max(1, 100 // max(1, len(file_paths)))
      for file_path in file_paths:
        with FileSystems.open(file_path) as f:
          text_stream = _open_text_stream(f, text_encoding)
          json_sample_rows.extend(
              self._sample_json_stream(
                  text_stream, file_path, max_rows=per_file_sample_limit))
      all_columns: list[str] = []
      seen: set[str] = set()
      for row in json_sample_rows:
        if isinstance(row, dict):
          for k in row.keys():
            if k not in seen:
              seen.add(k)
              all_columns.append(k)
      if not all_columns:
        raise ValueError(
            f"No JSON object records found in reference file(s): {self._path}")
      target_cols = self._determine_target_columns(all_columns)
      return [
          (c, _infer_python_column_type([r.get(c) for r in json_sample_rows]))
          for c in target_cols
      ]

    return []

  def get_output_schema(self) -> list[tuple[str, Any]]:
    """Returns the static `(field_name, field_type)` schema of enriched fields."""
    if self._cached_schema is not None:
      return list(self._cached_schema)
    try:
      peeked = self._peek_schema()
      if peeked is not None:
        self._cached_schema = peeked
      return list(peeked)
    except ImportError:
      raise
    except Exception as e:
      _LOGGER.warning(
          'Failed to infer output schema from %s: %s', self._path, e)
      if self._select_fields is not None:
        return [(f, Any) for f in self._select_fields]
      return []

  def __enter__(self):
    self._table = self._shared_handle.acquire(self._load_lookup_table)
    self._cached_schema = list(self._table.schema)
    return self

  def __call__(self, request: beam.Row, *args, **kwargs):
    table = self._table
    if table is None:
      table = self._shared_handle.acquire(self._load_lookup_table)
      self._table = table
      self._cached_schema = list(table.schema)

    request_dict = request._asdict()
    if self._row_key not in request_dict:
      raise KeyError(
          f"row_key '{self._row_key}' not found in input PCollection row: "
          f"{request}")

    key_val = request_dict[self._row_key]
    matched = table.get(key_val)
    if matched is None:
      if self._exception_level == ExceptionLevel.WARN:
        _LOGGER.warning(
            'no matching row found for %s: %s in %s',
            self._row_key,
            key_val,
            self._path)
      elif self._exception_level == ExceptionLevel.RAISE:
        raise ValueError(
            f"no matching row found for {self._row_key}: {key_val} in "
            f"{self._path}")
      return request, beam.Row()

    return request, beam.Row(
        **{k: _copy_if_mutable(v)
           for k, v in matched.items()})

  def __exit__(self, exc_type, exc_val, exc_tb):
    self._table = None

  def __getstate__(self):
    state = dict(self.__dict__)
    state['_table'] = None
    return state

  def get_cache_key(self, request: beam.Row) -> str:
    request_dict = request._asdict()
    if self._row_key not in request_dict:
      raise KeyError(
          f"row_key '{self._row_key}' not found in input PCollection row: "
          f"{request}")
    return f"{self._row_key}: {request_dict[self._row_key]!r}"
