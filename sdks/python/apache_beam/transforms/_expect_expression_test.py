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

"""Conformance and resource tests for the private restricted SQL evaluator."""

import itertools
import unittest
from typing import Optional
from unittest import mock

from parameterized import parameterized

import apache_beam as beam
from apache_beam.internal import pickler
from apache_beam.portability.api import schema_pb2
from apache_beam.transforms import _expect_expression as expressions
from apache_beam.transforms import expect
from apache_beam.typehints import row_type


class ExpressionTest(unittest.TestCase):
  def setUp(self):
    self.schema = expect._inspect_input_schema(
        row_type.RowTypeConstraint.from_fields([
            ('amount', Optional[float]),
            ('count', Optional[int]),
            ('email', Optional[str]),
            ('pattern', Optional[str]),
            ('active', Optional[bool]),
            ('required', int),
            ('unsupported', list[int]),
        ]))
    self.schema.fields.add(
        name='odd"name',
        type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING))
    self.compiler = expect._SqlExpressionCompiler()
    self.row = beam.Row(
        amount=2.5,
        count=2,
        email='a@b',
        pattern='%@%',
        active=True,
        required=1,
        unsupported=[],
        **{'odd"name': 'quoted'})

  def compile(self, source):
    return self.compiler.compile(source, self.schema)

  @parameterized.expand([
      ('equal', 'count = 2', True),
      ('not_equal', 'count != 3', True),
      ('sql_not_equal', 'count <> 3', True),
      ('less', 'amount < 3', True),
      ('less_equal', 'count <= 2', True),
      ('greater', 'amount > count', True),
      ('greater_equal', 'count >= 2.0', True),
      ('false', 'count = 3', False),
      ('negative', '-2 < count', True),
      ('positive', '+2 = count', True),
      ('fraction', '.5 < amount', True),
      ('exponent', '25e-1 = amount', True),
      ('boolean', 'active = TRUE', True),
      ('bare_boolean', 'active', True),
      ('boolean_false', 'active = FALSE', False),
      ('string', "email = 'a@b'", True),
      ('order_string', "email < 'z'", True),
      ('escaped_string', "'it''s' = 'it''s'", True),
      ('empty_string', "'' = ''", True),
      ('quoted_identifier', '\"odd\"\"name\" = \'quoted\'', True),
      ('precedence', 'TRUE OR FALSE AND FALSE', True),
      ('parentheses', '(TRUE OR FALSE) AND FALSE', False),
      ('not_precedence', 'NOT count = 3 AND TRUE', True),
      ('double_not', 'NOT NOT TRUE', True),
      ('parenthesized_operand', '(count) = (2)', True),
      ('null', 'NULL', None),
      ('null_comparison', 'NULL = NULL', None),
      ('null_ordering', 'count > NULL', None),
      ('is_null', 'NULL IS NULL', True),
      ('is_not_null', 'NULL IS NOT NULL', False),
      ('field_is_not_null', 'count IS NOT NULL', True),
      ('lowercase', 'not false and true', True),
      ('large_integer', '9007199254740993 > 9007199254740992', True),
      ('mixed_precision', '9007199254740993 > 9007199254740992.0', True),
  ])
  def test_supported_expressions(self, unused_name, source, expected):
    self.assertIs(self.compile(source)(self.row), expected)

  @parameterized.expand([
      ('percent', 'a@b', '%@%', True),
      ('underscore', 'ab', 'a_', True),
      ('unicode', 'aé', 'a_', True),
      ('whole_string', 'abc', 'b', False),
      ('empty_percent', '', '%', True),
      ('empty_empty', '', '', True),
      ('empty_one', '', '_', False),
      ('many_percent', 'abc', '%%a%%c%%', True),
      ('case_sensitive', 'abc', 'A%', False),
      ('regex_literal', 'a.b', 'a.b', True),
      ('regex_not_special', 'axb', 'a.b', False),
      ('backslash_literal', 'a\\b', 'a\\b', True),
      ('newline', 'a\nb', 'a_b', True),
      ('mismatch', 'aaaa', '%ab', False),
      ('null_text', None, '%', None),
      ('null_pattern', 'abc', None, None),
  ])
  def test_like(self, unused_name, text, pattern, expected):
    row = beam.Row(email=text, pattern=pattern)
    self.assertIs(self.compile('email LIKE pattern')(row), expected)
    self.assertIs(
        self.compile('email NOT LIKE pattern')(row),
        None if expected is None else not expected)

  @parameterized.expand(
      list(
          itertools.product(('TRUE', 'FALSE', 'NULL'),
                            ('TRUE', 'FALSE', 'NULL'))))
  def test_three_valued_logic(self, left, right):
    values = {'TRUE': True, 'FALSE': False, 'NULL': None}
    a, b = values[left], values[right]
    expected_and = False if a is False or b is False else None if a is None or b is None else True
    expected_or = True if a is True or b is True else None if a is None or b is None else False
    self.assertIs(self.compile(f'{left} AND {right}')(self.row), expected_and)
    self.assertIs(self.compile(f'{left} OR {right}')(self.row), expected_or)

  def test_nullable_fields(self):
    row = beam.Row(amount=None, count=None, email=None, active=None)
    for source in ['amount > 0',
                   "email = 'x'",
                   'active',
                   'NOT active',
                   'NOT NULL',
                   'count != 0']:
      with self.subTest(source=source):
        self.assertIsNone(self.compile(source)(row))
    self.assertIs(self.compile('amount IS NULL')(row), True)
    self.assertIs(self.compile('amount IS NOT NULL')(row), False)

  @parameterized.expand([
      '',
      ' ',
      'count =',
      '(TRUE',
      'TRUE)',
      'TRUE FALSE',
      'count = 2 = 2',
      'count + 1 = 3',
      'count IS TRUE',
      'email NOT NULL',
      '1e = 2',
      "email LIKE 'x' ESCAPE '!'",
      "email = 'unterminated",
      'count BETWEEN 1 AND 3',
      'count IN (1, 2)',
      'TRUE;',
      'True and False # comment',
      '__import__(\'os\').system(\'id\')',
      'import os',
      'email.upper()',
      'email.__class__',
      'count[0]',
      '[x for x in email]',
      'SELECT count FROM input',
      'EXISTS (SELECT 1)',
      'lambda x: True',
      'count = 1 -- comment',
      'count = 1 /* comment */',
  ])
  def test_invalid_or_executable_syntax(self, source):
    with self.assertRaises(ValueError):
      self.compile(source)

  @parameterized.expand([
      ('missing', 'missing > 0', 'Unknown schema field'),
      ('case_sensitive', 'Amount > 0', 'Unknown schema field'),
      ('string_number', 'email = 2', 'Incompatible'),
      ('boolean_number', 'active = 1', 'Incompatible'),
      ('boolean_ordering', 'active < TRUE', 'Ordering Boolean'),
      ('numeric_like', "amount LIKE '%'", 'string operands'),
      ('numeric_root', 'count', 'Boolean predicate'),
      ('numeric_and', 'count AND TRUE', 'Boolean predicate'),
      ('numeric_not', 'NOT count', 'Boolean predicate'),
      ('unsupported', 'unsupported IS NULL', 'Unsupported type'),
  ])
  def test_schema_type_errors(self, unused_name, source, message):
    with self.assertRaisesRegex(ValueError, message):
      self.compile(source)

  def test_unused_unsupported_field_does_not_block_compilation(self):
    self.assertTrue(self.compile('TRUE')(self.row))

  def test_position_in_syntax_error(self):
    with self.assertRaisesRegex(ValueError, 'position 7'):
      self.compile('count =')

  def test_expression_length_limit(self):
    self.assertTrue(
        self.compile('TRUE' + ' ' *
                     (expressions.MAX_EXPRESSION_LENGTH - 4))(None))
    with self.assertRaisesRegex(ValueError, 'length limit'):
      self.compile('TRUE' + ' ' * expressions.MAX_EXPRESSION_LENGTH)

  def test_token_limit(self):
    self.assertTrue(self.compile(' OR '.join(['TRUE'] * 256))(None))
    with self.assertRaisesRegex(ValueError, 'Token count'):
      self.compile(' OR '.join(['TRUE'] * 257))

  @parameterized.expand(['parentheses', 'not'])
  def test_nesting_limit(self, style):
    prefix, suffix = ('(', ')') if style == 'parentheses' else ('NOT ', '')
    self.compile(
        prefix * expressions.MAX_NESTING + 'TRUE' +
        suffix * expressions.MAX_NESTING)
    with self.assertRaisesRegex(ValueError, 'nesting limit'):
      self.compile(
          prefix * (expressions.MAX_NESTING + 1) + 'TRUE' + suffix *
          (expressions.MAX_NESTING + 1))

  def test_number_limits(self):
    self.assertTrue(
        self.compile('9' * expressions.MAX_NUMBER_LENGTH + ' > 0')(None))
    for source in ['9' * (expressions.MAX_NUMBER_LENGTH + 1) + ' > 0',
                   '1e999 = 0']:
      with self.subTest(source=source), self.assertRaises(ValueError):
        self.compile(source)

  def test_pattern_limits(self):
    pattern = 'x' * expressions.MAX_PATTERN_LENGTH
    self.assertTrue(
        self.compile(f"email LIKE '{pattern}'")(beam.Row(email=pattern)))
    with self.assertRaisesRegex(ValueError, 'pattern length'):
      self.compile(f"email LIKE '{pattern}x'")
    with self.assertRaisesRegex(ValueError, 'pattern length'):
      self.compile('email LIKE pattern')(
          beam.Row(email='x', pattern=pattern + 'x'))

  def test_runtime_limits(self):
    for source, row, message in [
        ("email = 'a'", beam.Row(email='x' * (expressions.MAX_STRING_LENGTH + 1)), 'String length'),
        ("email LIKE 'a%'", beam.Row(email='x' * (expressions.MAX_STRING_LENGTH + 1)), 'String length'),
        ('count = 0', beam.Row(count=1 << expressions.MAX_INTEGER_BITS), 'Integer size'),
        ('amount > 0', beam.Row(amount=float('inf')), 'Non-finite'),
        ('amount > 0', beam.Row(amount=float('nan')), 'Non-finite'),
    ]:
      with self.subTest(source=source), self.assertRaisesRegex(ValueError, message):
        self.compile(source)(row)

  def test_is_null_and_is_not_null_scalar_variants(self):
    cases = [
        ('amount', None, True, False),
        ('amount', 0.0, False, True),
        ('amount', float('nan'), False, True),
        ('amount', float('inf'), False, True),
        ('amount', float('-inf'), False, True),
        ('email', None, True, False),
        ('email', '', False, True),
        ('email', 'x' * (expressions.MAX_STRING_LENGTH + 1), False, True),
        ('count', 1 << expressions.MAX_INTEGER_BITS, False, True),
        ('active', False, False, True),
        ('active', True, False, True),
    ]
    for field, value, is_null, is_not_null in cases:
      row = beam.Row(**{field: value})
      with self.subTest(field=field, value=repr(value)[:32]):
        self.assertIs(self.compile(f'{field} IS NULL')(row), is_null)
        self.assertIs(self.compile(f'({field}) IS NULL')(row), is_null)
        self.assertIs(self.compile(f'{field} IS NOT NULL')(row), is_not_null)
        self.assertIs(self.compile(f'({field}) IS NOT NULL')(row), is_not_null)

    # Non-nullable float with NaN is still schema-compatible and non-null.
    non_null_float_schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='metric',
                type=schema_pb2.FieldType(
                    atomic_type=schema_pb2.DOUBLE, nullable=False))
        ])
    self.assertIs(
        self.compiler.compile('metric IS NOT NULL', non_null_float_schema)(
            beam.Row(metric=float('nan'))),
        True)

    # Runtime attribute missing on object fails rather than evaluating to NULL.
    with self.assertRaises(AttributeError):
      self.compile('amount IS NULL')(beam.Row(other=1.0))

  def test_mixed_null_inspection_retains_scalar_validation(self):
    nan_row = beam.Row(amount=float('nan'))
    inf_row = beam.Row(amount=float('inf'))
    ninf_row = beam.Row(amount=float('-inf'))
    big_int_row = beam.Row(count=1 << expressions.MAX_INTEGER_BITS)
    big_str_row = beam.Row(email='x' * (expressions.MAX_STRING_LENGTH + 1))

    for source, row, message in [
        ('amount IS NOT NULL AND amount > 0', nan_row, 'Non-finite'),
        ('amount IS NULL OR amount > 0', inf_row, 'Non-finite'),
        ('(amount > 0) IS NULL', ninf_row, 'Non-finite'),
        ('count IS NOT NULL AND count > 0', big_int_row, 'Integer size'),
        ("email IS NOT NULL AND email LIKE 'x%'", big_str_row, 'String length'),
    ]:
      with self.subTest(source=source), self.assertRaisesRegex(
          ValueError, message):
        self.compile(source)(row)

    # Short-circuiting on NULL does not touch later scalar evaluation when NULL.
    self.assertIs(
        self.compile('amount IS NULL OR amount > 0')(beam.Row(amount=None)),
        True)
    self.assertIs(
        self.compile('amount IS NOT NULL AND amount > 0')(
            beam.Row(amount=None)),
        False)

  def test_complexity_limit(self):
    predicate = self.compile('email LIKE pattern')
    with self.assertRaisesRegex(ValueError, 'complexity limit'):
      predicate(beam.Row(email='a' * 8192, pattern='%' + 'a' * 254 + 'b'))
    self.assertTrue(predicate(beam.Row(email='abc', pattern='%')))

  def test_complexity_budget_is_shared_across_operators(self):
    predicate = self.compile(' AND '.join(['email LIKE pattern'] * 100))
    with self.assertRaisesRegex(ValueError, 'complexity limit'):
      predicate(beam.Row(email='a' * 1000, pattern='%'))
    self.assertTrue(predicate(beam.Row(email='a', pattern='%')))

  @parameterized.expand([
      ('count', True),
      ('count', 1.5),
      ('amount', '2.5'),
      ('active', 1),
      ('email', 12),
  ])
  def test_runtime_schema_mismatch(self, name, value):
    predicate = self.compile(f'{name} IS NULL')
    with self.assertRaisesRegex(TypeError, 'does not match schema'):
      predicate(beam.Row(**{name: value}))

  def test_nonnullable_runtime_null(self):
    with self.assertRaisesRegex(ValueError, 'non-nullable'):
      self.compile('required IS NULL')(beam.Row(required=None))

  def test_serialization_and_repeated_evaluation(self):
    predicate = self.compile("amount > 0 AND email LIKE '%@%' AND active")
    restored = pickler.loads(pickler.dumps(predicate))
    with mock.patch.object(expressions,
                           '_tokenize',
                           side_effect=AssertionError('Reparsed')):
      for unused in range(20):
        self.assertIs(restored(self.row), True)
        self.assertIs(
            restored(beam.Row(amount=-1.0, email='bad', active=False)), False)
        self.assertIs(
            restored(beam.Row(amount=None, email='a@b', active=True)), None)

  def test_schema_snapshot(self):
    predicate = self.compile('count = 2')
    self.schema.ClearField('fields')
    self.assertTrue(predicate(self.row))

  def test_quoted_unicode_field_and_codepoint_like(self):
    schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='caf\u00e9',
                type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING))
        ])
    row = beam.Row(**{'caf\u00e9': 'e\u0301'})
    self.assertTrue(
        self.compiler.compile('"caf\u00e9" LIKE \'__\'', schema)(row))
    self.assertFalse(
        self.compiler.compile('"caf\u00e9" LIKE \'_\'', schema)(row))
    self.assertFalse(
        self.compiler.compile('"caf\u00e9" = \'\u00e9\'', schema)(row))

  def test_provisional_float_rounding_and_signed_zero(self):
    for source in ['0.1 = 0.10000000000000001', '1e-999 = 0', '-0.0 = 0.0']:
      self.assertIs(self.compile(source)(None), True)

  def test_false_boolean_field(self):
    row = beam.Row(active=False)
    for source, expected in [
        ('active', False), ('NOT active', True),
        ('active AND NULL', False), ('active OR NULL', None),
    ]:
      self.assertIs(self.compile(source)(row), expected)

  def test_sql_string_escaping_matches_actual_value(self):
    self.assertTrue(self.compile("email = 'it''s'")(beam.Row(email="it's")))
    self.assertTrue(self.compile("email LIKE '%''%'")(beam.Row(email="it's")))
    self.assertFalse(self.compile("email = 'it''s'")(beam.Row(email='its')))

  def test_like_against_independent_reference(self):
    def reference(text, pattern):
      previous = [True] + [False] * len(text)
      for char in pattern:
        current = [previous[0] and char == '%'] + [False] * len(text)
        for index, letter in enumerate(text, 1):
          if char == '%':
            current[index] = previous[index] or current[index - 1]
          else:
            current[index] = previous[index - 1] and char in ('_', letter)
        previous = current
      return previous[-1]

    predicate = self.compile('email LIKE pattern')
    texts = [
        ''.join(chars) for size in range(5)
        for chars in itertools.product('ab', repeat=size)
    ]
    patterns = [
        ''.join(chars) for size in range(5)
        for chars in itertools.product('ab%_', repeat=size)
    ]
    for text, pattern in itertools.product(texts, patterns):
      self.assertIs(
          predicate(beam.Row(email=text, pattern=pattern)),
          reference(text, pattern), (text, pattern))

  def test_combined_nesting_limit(self):
    with self.assertRaisesRegex(ValueError, 'nesting limit'):
      self.compile('(' * 16 + 'NOT ' * 17 + 'TRUE' + ')' * 16)

  def test_runtime_size_boundaries(self):
    self.assertTrue(
        self.compile('email IS NOT NULL')(
            beam.Row(email='x' * expressions.MAX_STRING_LENGTH)))
    self.assertTrue(
        self.compile('count > 0')(
            beam.Row(count=(1 << expressions.MAX_INTEGER_BITS) - 1)))

  def test_all_null_comparisons(self):
    for op in ('=', '!=', '<>', '<', '<=', '>', '>='):
      self.assertIsNone(self.compile(f'NULL {op} 1')(None))
      self.assertIsNone(self.compile(f'1 {op} NULL')(None))

  def test_duplicate_schema_fields(self):
    self.schema.fields.add().CopyFrom(self.schema.fields[0])
    with self.assertRaisesRegex(ValueError, 'duplicate field'):
      self.compile('TRUE')

  def test_dunder_reference(self):
    self.schema.fields.add(
        name='__class__',
        type=schema_pb2.FieldType(atomic_type=schema_pb2.STRING))
    with self.assertRaisesRegex(ValueError, 'Dunder'):
      self.compile('"__class__" IS NULL')

  @parameterized.expand([
      ('byte', schema_pb2.BYTE),
      ('int16', schema_pb2.INT16),
      ('int32', schema_pb2.INT32),
      ('int64', schema_pb2.INT64),
      ('float', schema_pb2.FLOAT),
      ('double', schema_pb2.DOUBLE),
  ])
  def test_numeric_schema_types(self, unused_name, atomic):
    schema = schema_pb2.Schema(
        fields=[
            schema_pb2.Field(
                name='value', type=schema_pb2.FieldType(atomic_type=atomic))
        ])
    predicate = self.compiler.compile('value > 0', schema)
    value = 1.5 if atomic in (schema_pb2.FLOAT, schema_pb2.DOUBLE) else 1
    self.assertTrue(predicate(beam.Row(value=value)))

  def test_unsupported_bytes_field(self):
    self.schema.fields.add(
        name='blob', type=schema_pb2.FieldType(atomic_type=schema_pb2.BYTES))
    with self.assertRaisesRegex(ValueError, 'Unsupported type'):
      self.compile('blob IS NULL')

  def test_serialization_of_operator_nodes(self):
    for source in [
        'count <> 3',
        'NOT (active = FALSE)',
        'count IS NOT NULL',
        "email NOT LIKE 'z%' OR amount IS NULL",
    ]:
      predicate = self.compile(source)
      restored = pickler.loads(pickler.dumps(predicate))
      self.assertIs(restored(self.row), predicate(self.row))

  @parameterized.expand([('none', None), ('number', 1), ('list', ['TRUE'])])
  def test_invalid_expression_type(self, unused_name, source):
    with self.assertRaisesRegex(ValueError, 'nonempty string'):
      self.compile(source)


if __name__ == '__main__':
  unittest.main()
