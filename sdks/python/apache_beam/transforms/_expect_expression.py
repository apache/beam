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

"""Bounded SQL-style predicates for the private Expect prototype.

Grammar (highest precedence last)::

  expression := conjunction (OR conjunction)*
  conjunction := negation (AND negation)*
  negation := NOT negation | predicate
  predicate := primary [comparison primary | IS [NOT] NULL |
                         [NOT] LIKE primary]
  primary := field | number | string | TRUE | FALSE | NULL | '(' expression ')'
  comparison := '=' | '!=' | '<>' | '<' | '<=' | '>' | '>='

Numbers are signed decimal integers or decimal/exponent floats (for example,
-2, +2.5, .5, 2., 1e-3). Signs are part of literals, not unary operators on fields.
Decimal floats follow Python binary64 rounding, including underflow to zero.
Whitespace may separate tokens; comments and semicolon terminators are rejected.

Keywords are case insensitive; field names are case sensitive. Unquoted names
are ASCII identifiers; double-quoted names escape a double quote by doubling it.
Strings use single quotes and escape a single quote by doubling it. Backslashes
are literal, including in LIKE: there is no ESCAPE clause. LIKE is case sensitive
and matches the whole string; '%' matches zero or more Unicode code points and
'_' matches one. No locale-dependent collation or Unicode normalization is used.

Only Beam integer, floating-point, Boolean and string atomic fields are supported,
including nullable fields. Integers compare exactly with integers; mixed finite
integer/float comparisons use Python numeric comparison, without converting
integers to floats first. Decimal literals/exponents are binary floats, not SQL
DECIMAL. Booleans are not numbers. There is no string/numeric coercion, arithmetic,
function invocation, nested field traversal, or SQL query execution.

Comparison and LIKE with NULL return UNKNOWN (None). Boolean operators implement
three-valued logic. Deciding whether UNKNOWN violates a rule is outside this
module. IS [NOT] NULL inspects whether a schema-compatible field is None
without triggering numeric finiteness or scalar string/integer size limits;
scalar operations still enforce those runtime bounds. Runtime type mismatches
and resource exhaustion raise exceptions.

Limits are per expression / invocation: 4096 expression characters, 512 tokens,
32 nested parentheses/NOT operators, 128 number characters, 512 integer bits,
8192 string characters, 256 LIKE pattern characters, and 65536 evaluation steps.
LIKE uses a bounded wildcard scan with constant auxiliary memory, not regex.
Expressions are parsed once into immutable nodes; only a local evaluation budget
is mutable. These bounds are prototype decisions, not a stable SQL dialect.

This is not a sandbox for hostile row objects: field access and numeric operations
assume ordinary Beam-decoded scalar values, not arbitrary user-defined objects.
"""

import math
import operator
import re
from collections.abc import Callable
from dataclasses import dataclass
from numbers import Integral
from numbers import Real
from typing import Any
from typing import Optional

from apache_beam.portability.api import schema_pb2

MAX_EXPRESSION_LENGTH = 4096
MAX_TOKENS = 512
MAX_NESTING = 32
MAX_NUMBER_LENGTH = 128
MAX_INTEGER_BITS = 512
MAX_STRING_LENGTH = 8192
MAX_PATTERN_LENGTH = 256
MAX_EVALUATION_STEPS = 65536

_IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
_NUMBER = re.compile(
    r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?')
_KEYWORDS = frozenset(
    ('TRUE', 'FALSE', 'NULL', 'AND', 'OR', 'NOT', 'IS', 'LIKE'))
_INTEGER_TYPES = frozenset(
    (schema_pb2.BYTE, schema_pb2.INT16, schema_pb2.INT32, schema_pb2.INT64))
_FLOAT_TYPES = frozenset((schema_pb2.FLOAT, schema_pb2.DOUBLE))
_COMPARISONS = {
    '=': operator.eq,
    '!=': operator.ne,
    '<>': operator.ne,
    '<': operator.lt,
    '<=': operator.le,
    '>': operator.gt,
    '>=': operator.ge,
}


@dataclass(frozen=True)
class _Token:
  kind: str
  value: Any
  position: int


def _tokenize(source: str) -> tuple[_Token, ...]:
  if not isinstance(source, str):
    raise ValueError('Expression must be a nonempty string.')
  if len(source) > MAX_EXPRESSION_LENGTH:
    raise ValueError('Expression length limit exceeded.')
  if not source.strip():
    raise ValueError('Expression must be a nonempty string.')
  result = []
  position = 0
  while position < len(source):
    char = source[position]
    if char in ' \t\r\n':
      position += 1
      continue
    start = position
    if char in "'\"":
      quote = char
      position += 1
      parts = []
      while position < len(source):
        char = source[position]
        position += 1
        if char == quote:
          if position < len(source) and source[position] == quote:
            parts.append(quote)
            position += 1
          else:
            break
        else:
          parts.append(char)
      else:
        raise ValueError(f'Unterminated quoted value at position {start}.')
      token = _Token(
          'STRING' if quote == "'" else 'FIELD', ''.join(parts), start)
    elif (match := _NUMBER.match(source, position)) is not None:
      value = match.group()
      if len(value) > MAX_NUMBER_LENGTH:
        raise ValueError(f'Number length limit exceeded at position {start}.')
      value = float(value) if any(c in value for c in '.eE') else int(value)
      if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f'Non-finite number at position {start}.')
      token = _Token('NUMBER', value, start)
      position = match.end()
    elif (match := _IDENTIFIER.match(source, position)) is not None:
      value = match.group()
      kind = value.upper() if value.upper() in _KEYWORDS else 'FIELD'
      token = _Token(kind, value, start)
      position = match.end()
    elif source[position:position + 2] in ('!=', '<>', '<=', '>='):
      token = _Token(source[position:position + 2], None, start)
      position += 2
    elif char in ('=', '<', '>', '(', ')'):
      token = _Token(char, None, start)
      position += 1
    else:
      raise ValueError(f'Unsupported character at position {start}.')
    result.append(token)
    if len(result) > MAX_TOKENS:
      raise ValueError('Token count limit exceeded.')
  result.append(_Token('END', None, len(source)))
  return tuple(result)


@dataclass(frozen=True)
class _Node:
  op: str
  kind: str
  args: tuple['_Node', ...] = ()
  value: Any = None


class _Parser:
  def __init__(
      self, tokens: tuple[_Token, ...], schema: schema_pb2.Schema) -> None:
    self.tokens = tokens
    self.position = 0
    self.depth = 0
    self.fields = {field.name: field.type for field in schema.fields}
    if len(self.fields) != len(schema.fields):
      raise ValueError('Input schema contains duplicate field names.')

  def _accept(self, kind: str) -> bool:
    if self.tokens[self.position].kind == kind:
      self.position += 1
      return True
    return False

  def _require(self, kind: str) -> None:
    if not self._accept(kind):
      token = self.tokens[self.position]
      raise ValueError(f'Expected {kind} at position {token.position}.')

  def parse(self) -> _Node:
    result = self._or()
    self._require('END')
    self._boolean(result)
    return result

  def _boolean(self, node: _Node) -> None:
    if node.kind not in ('bool', 'null'):
      raise ValueError('Boolean predicate required.')

  def _or(self) -> _Node:
    return self._logical('OR', self._and)

  def _and(self) -> _Node:
    return self._logical('AND', self._not)

  def _logical(self, op: str, parse_operand: Callable[[], _Node]) -> _Node:
    args = [parse_operand()]
    while self._accept(op):
      self._boolean(args[-1])
      args.append(parse_operand())
    if len(args) == 1:
      return args[0]
    self._boolean(args[-1])
    return _Node(op, 'bool', tuple(args))

  def _nested(self, parse_operand: Callable[[], _Node]) -> _Node:
    self.depth += 1
    if self.depth > MAX_NESTING:
      raise ValueError('Parser nesting limit exceeded.')
    try:
      return parse_operand()
    finally:
      self.depth -= 1

  def _not(self) -> _Node:
    if self._accept('NOT'):
      operand = self._nested(self._not)
      self._boolean(operand)
      return _Node('NOT', 'bool', (operand, ))
    return self._predicate()

  def _predicate(self) -> _Node:
    left = self._primary()
    if self._accept('IS'):
      negate = self._accept('NOT')
      self._require('NULL')
      return _Node('IS NOT NULL' if negate else 'IS NULL', 'bool', (left, ))
    negate = self._accept('NOT')
    if self._accept('LIKE'):
      right = self._primary()
      if any(node.kind not in ('string', 'null') for node in (left, right)):
        raise ValueError('LIKE requires string operands.')
      if right.op == 'literal' and isinstance(right.value, str):
        _check_pattern(right.value)
      return _Node('NOT LIKE' if negate else 'LIKE', 'bool', (left, right))
    if negate:
      self._require('LIKE')
    op = self.tokens[self.position].kind
    if op in _COMPARISONS:
      self.position += 1
      right = self._primary()
      if (left.kind != right.kind and left.kind != 'null' and
          right.kind != 'null'):
        raise ValueError('Incompatible comparison operand types.')
      if (op not in ('=', '!=', '<>') and
          any(node.kind == 'bool' for node in (left, right))):
        raise ValueError('Ordering Boolean operands is unsupported.')
      return _Node(op, 'bool', (left, right))
    return left

  def _primary(self) -> _Node:
    token = self.tokens[self.position]
    if self._accept('('):
      result = self._nested(self._or)
      self._require(')')
      return result
    self.position += 1
    if token.kind == 'FIELD':
      name = token.value
      if name.startswith('__'):
        raise ValueError('Dunder field references are unsupported.')
      if name not in self.fields:
        raise ValueError(
            f'Unknown schema field {name!r} at position {token.position}.')
      field_type = self.fields[name]
      atomic = field_type.atomic_type
      if field_type.WhichOneof('type_info') != 'atomic_type':
        raise ValueError(f'Unsupported type for field {name!r}.')
      if atomic in _INTEGER_TYPES or atomic in _FLOAT_TYPES:
        kind = 'number'
      elif atomic == schema_pb2.STRING:
        kind = 'string'
      elif atomic == schema_pb2.BOOLEAN:
        kind = 'bool'
      else:
        raise ValueError(f'Unsupported type for field {name!r}.')
      return _Node('field', kind, value=(name, atomic, field_type.nullable))
    if token.kind in ('TRUE', 'FALSE', 'NULL', 'NUMBER', 'STRING'):
      kind, value = {
          'TRUE': ('bool', True), 'FALSE': ('bool', False),
          'NULL': ('null', None), 'NUMBER': ('number', token.value),
          'STRING': ('string', token.value),
      }[token.kind]
      return _Node('literal', kind, value=value)
    raise ValueError(
        f'Expected field, literal, or parenthesis at position {token.position}.'
    )


class _Budget:
  def __init__(self) -> None:
    self.remaining = MAX_EVALUATION_STEPS

  def step(self) -> None:
    self.remaining -= 1
    if self.remaining < 0:
      raise ValueError('Evaluation complexity limit exceeded.')


def _check_pattern(pattern: str) -> None:
  if len(pattern) > MAX_PATTERN_LENGTH:
    raise ValueError('LIKE pattern length limit exceeded.')


def _like(text: str, pattern: str, budget: _Budget) -> bool:
  _check_pattern(pattern)
  # Retry only at the most recent '%'. Every retry consumes budget, bounding
  # the otherwise O(len(text) * len(pattern)) worst case. No regex is generated.
  text_index = pattern_index = 0
  star = -1
  retry = 0
  while text_index < len(text):
    budget.step()
    if pattern_index < len(pattern) and pattern[pattern_index] == '%':
      star = pattern_index
      retry = text_index
      pattern_index += 1
    elif (pattern_index < len(pattern) and
          (pattern[pattern_index] == '_' or
           pattern[pattern_index] == text[text_index])):
      text_index += 1
      pattern_index += 1
    elif star >= 0:
      retry += 1
      text_index = retry
      pattern_index = star + 1
    else:
      return False
  while pattern_index < len(pattern) and pattern[pattern_index] == '%':
    budget.step()
    pattern_index += 1
  return pattern_index == len(pattern)


def _read_schema_field(node: _Node, row: Any) -> Any:
  name, atomic, nullable = node.value
  value = getattr(row, name)
  if value is None:
    if not nullable:
      raise ValueError(f'Unexpected NULL in non-nullable field {name!r}.')
    return None
  if atomic in _INTEGER_TYPES:
    valid = isinstance(value, Integral) and not isinstance(value, bool)
  elif atomic in _FLOAT_TYPES:
    valid = isinstance(value, Real) and not isinstance(value, bool)
  elif atomic == schema_pb2.BOOLEAN:
    valid = isinstance(value, bool)
  else:
    valid = isinstance(value, str)
  if not valid:
    raise TypeError(f'Runtime value does not match schema for field {name!r}.')
  return value


def _field_value(node: _Node, row: Any) -> Any:
  value = _read_schema_field(node, row)
  if value is None:
    return None
  atomic = node.value[1]
  if atomic == schema_pb2.BOOLEAN:
    return value
  if isinstance(value, Integral):
    value = int(value)
    if value.bit_length() > MAX_INTEGER_BITS:
      raise ValueError('Integer size limit exceeded.')
  elif isinstance(value, Real):
    value = float(value)
    if not math.isfinite(value):
      raise ValueError('Non-finite runtime number is unsupported.')
  if isinstance(value, str) and len(value) > MAX_STRING_LENGTH:
    raise ValueError('String length limit exceeded.')
  return value


def _evaluate(node: _Node, row: Any, budget: _Budget) -> Any:
  budget.step()
  if node.op == 'literal':
    return node.value
  if node.op == 'field':
    return _field_value(node, row)
  if node.op in ('AND', 'OR'):
    unknown = False
    for child in node.args:
      value = _evaluate(child, row, budget)
      if node.op == 'AND' and value is False:
        return False
      if node.op == 'OR' and value is True:
        return True
      unknown = unknown or value is None
    return None if unknown else node.op == 'AND'
  if node.op in ('IS NULL', 'IS NOT NULL'):
    operand = node.args[0]
    if operand.op == 'field':
      budget.step()
      is_null = _read_schema_field(operand, row) is None
    else:
      is_null = _evaluate(operand, row, budget) is None
    return is_null if node.op == 'IS NULL' else not is_null
  left = _evaluate(node.args[0], row, budget)
  if node.op == 'NOT':
    return None if left is None else not left
  right = _evaluate(node.args[1], row, budget)
  if left is None or right is None:
    return None
  if node.op in ('LIKE', 'NOT LIKE'):
    result = _like(left, right, budget)
    return not result if node.op == 'NOT LIKE' else result
  return _COMPARISONS[node.op](left, right)


@dataclass(frozen=True)
class _Predicate:
  root: _Node

  def __call__(self, row: Any) -> Optional[bool]:
    return _evaluate(self.root, row, _Budget())


def compile_predicate(expression: str, schema: schema_pb2.Schema) -> _Predicate:
  """Parses and type-checks once; returns a Beam-picklable immutable predicate."""
  return _Predicate(_Parser(_tokenize(expression), schema).parse())
