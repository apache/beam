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

"""Prototype schema-aware quality rules with tagged dead-letter outputs.

The public API, expression dialect and routing policies are provisional.
"""

import re
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from typing import Optional
from typing import Protocol

from apache_beam import pvalue
from apache_beam.metrics.metric import Metrics
from apache_beam.portability.api import schema_pb2
from apache_beam.transforms import _expect_expression
from apache_beam.transforms import core
from apache_beam.transforms.ptransform import PTransform
from apache_beam.typehints import row_type
from apache_beam.typehints import schemas

__all__ = ['Expect']

_NAME_PATTERN = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
_RULE_FIELDS = frozenset(('name', 'expression', 'on_violation'))
_VIOLATION_ACTIONS = frozenset(('dlq', 'drop', 'fail'))
_RESERVED_DLQ_OUTPUTS = frozenset(('good', 'output'))
_METRICS_NAMESPACE = 'apache_beam.transforms.expect'


@dataclass(frozen=True)
class _Rule:
  """A validated configuration snapshot, not a compiled expression."""

  name: str
  expression: str
  on_violation: str


@dataclass(frozen=True)
class _ExpectConfig:
  """Immutable configuration for the proposed Expect transform."""

  rules: tuple[_Rule, ...]
  dlq_output: str


def _validate_name(value: str, description: str) -> None:
  if not isinstance(value, str) or not _NAME_PATTERN.fullmatch(value):
    raise ValueError(
        f'{description} must be a nonempty ASCII identifier '
        '(letters, digits, and underscores; not starting with a digit).')


def _validate_config(
    rules: Sequence[Mapping[str, str]],
    *,
    dlq_output: str = 'errors') -> _ExpectConfig:
  """Validates configuration and snapshots it without retaining caller mappings.

  Rule names and output tags are deliberately restricted in this prototype to
  keep metric names and YAML output references unambiguous. Expressions remain
  opaque strings here; a schema-bound compiler must validate them before use.

  Raises:
    ValueError: If a rule or output name is invalid.
  """
  _validate_name(dlq_output, 'DLQ output name')
  if dlq_output in _RESERVED_DLQ_OUTPUTS:
    raise ValueError(
        'DLQ output name must not be a reserved output name '
        '("good" or "output").')
  if (not isinstance(rules, Sequence) or isinstance(rules, (str, bytes)) or
      not rules):
    raise ValueError('rules must be a nonempty sequence of rule mappings.')

  validated = []
  names = set()
  for index, rule in enumerate(rules):
    if not isinstance(rule, Mapping):
      raise ValueError(f'Rule at index {index} must be a mapping.')
    missing = _RULE_FIELDS.difference(rule)
    if missing:
      raise ValueError(
          f'Rule at index {index} is missing required fields: '
          f'{", ".join(sorted(missing))}.')
    if set(rule).difference(_RULE_FIELDS):
      raise ValueError(f'Rule at index {index} contains unknown fields.')

    name = rule['name']
    _validate_name(name, f'Rule name at index {index}')
    if name in names:
      raise ValueError(f'Duplicate rule name: {name!r}.')
    names.add(name)

    expression = rule['expression']
    if not isinstance(expression, str) or not expression.strip():
      raise ValueError(
          f'Expression for rule {name!r} must be a nonempty string.')
    action = rule['on_violation']
    if not isinstance(action, str) or action not in _VIOLATION_ACTIONS:
      raise ValueError(
          f'on_violation for rule {name!r} must be one of: dlq, drop, fail.')
    validated.append(_Rule(name, expression, action))

  return _ExpectConfig(tuple(validated), dlq_output)


def _inspect_input_schema(element_type: Any) -> schema_pb2.Schema:
  """Resolves a Beam element type without inspecting or consuming records.

  The caller should supply a PCollection's element_type during expansion.
  Referenced-field and expression type checks belong to the compiler boundary.
  """
  try:
    return schemas.schema_from_element_type(element_type)
  except TypeError as exc:
    raise TypeError(
        'Expect requires a schema-aware input PCollection.') from exc


class _CompiledPredicate(Protocol):
  """A schema-bound predicate returning SQL TRUE, FALSE, or UNKNOWN (None)."""
  def __call__(self, row: Any) -> Optional[bool]:
    ...


class _ExpressionCompiler(Protocol):
  """Private replaceable boundary for schema-bound expression evaluation.

  Implementations must validate syntax, field references, and result types in
  compile(), and return a serializable predicate. This interface alone provides
  no security guarantees and must never be backed by unrestricted eval/exec.
  """
  def compile(
      self, expression: str, schema: schema_pb2.Schema) -> _CompiledPredicate:
    ...


class _SqlExpressionCompiler:
  """Compiles the provisional restricted SQL subset, without record routing."""
  def compile(
      self, expression: str, schema: schema_pb2.Schema) -> _CompiledPredicate:
    return _expect_expression.compile_predicate(expression, schema)


def _dlq_type(input_type: Any) -> row_type.RowTypeConstraint:
  """Keeps the provisional diagnostic schema separate from routing policy."""
  violation_type = row_type.RowTypeConstraint.from_fields([('rule_name', str),
                                                           ('expression', str),
                                                           ('action', str)])
  return row_type.RowTypeConstraint.from_fields([
      ('element', input_type),
      ('violations', list[violation_type]),
      ('msg', str),
      ('stack', str),
  ])


class _RecordView:
  """Lazily caches original field reads for one input occurrence only."""
  def __init__(self, record):
    self._record = record
    self._values = {}

  def __getattribute__(self, name):
    if name.startswith('__'):
      return object.__getattribute__(self, name)
    values = object.__getattribute__(self, '_values')
    if name not in values:
      values[name] = getattr(object.__getattribute__(self, '_record'), name)
    return values[name]


class _ExpectDoFn(core.DoFn):
  def __init__(
      self, config: _ExpectConfig, predicates: tuple[_CompiledPredicate, ...]):
    self._config = config
    self._predicates = predicates
    self._rule_metrics = tuple((
        Metrics.counter(_METRICS_NAMESPACE, f'{rule.name}.evaluated'),
        Metrics.counter(_METRICS_NAMESPACE, f'expectation_passed:{rule.name}'),
        Metrics.counter(_METRICS_NAMESPACE, f'{rule.name}.violated'),
        Metrics.
        counter(_METRICS_NAMESPACE, f'expectation_quarantined:{rule.name}'
                ) if rule.on_violation == 'dlq' else None,
    ) for rule in config.rules)
    self._routing_metrics = {
        outcome: Metrics.counter(_METRICS_NAMESPACE, f'records_{outcome}')
        for outcome in ('valid', 'quarantined', 'dropped', 'failed')
    }

  def process(self, element):
    view = _RecordView(element)
    violations = []
    quarantined_counters = []
    for rule, predicate, counters in zip(
        self._config.rules, self._predicates, self._rule_metrics):
      evaluated, passed, violated, quarantined = counters
      evaluated.inc()
      try:
        result = predicate(view)
        if result is not True and result is not False and result is not None:
          raise TypeError('Expected a Boolean or UNKNOWN predicate result.')
      except Exception as exc:
        raise RuntimeError(
            f'Expect evaluation failed for rule {rule.name!r}.') from exc
      if result is True:
        passed.inc()
      else:
        violated.inc()
        violations.append(rule)
        if quarantined is not None:
          quarantined_counters.append(quarantined)

    if not violations:
      self._routing_metrics['valid'].inc()
      yield element
    elif any(rule.on_violation == 'fail' for rule in violations):
      self._routing_metrics['failed'].inc()
      names = ', '.join(rule.name for rule in violations)
      raise ValueError(f'Expect quality violation in rules: {names}.')
    elif any(rule.on_violation == 'dlq' for rule in violations):
      self._routing_metrics['quarantined'].inc()
      for counter in quarantined_counters:
        counter.inc()
      names = ', '.join(rule.name for rule in violations)
      yield pvalue.TaggedOutput(
          self._config.dlq_output,
          pvalue.Row(
              element=element,
              violations=[
                  pvalue.Row(
                      rule_name=rule.name,
                      expression=rule.expression,
                      action=rule.on_violation) for rule in violations
              ],
              msg=f'Expect quality violation in rules: {names}.',
              stack=''))
    else:
      self._routing_metrics['dropped'].inc()


class Expect(PTransform):
  """Checks schema-aware records against provisional SQL-style quality rules.

  Each rule expression is evaluated in configured order against every input
  record. A rule passes when its expression evaluates to `TRUE` and is violated
  when it evaluates to `FALSE` or `UNKNOWN` (`NULL`). When multiple rules are
  violated on the same record, routing uses `fail` > `dlq` > `drop` precedence:

  - `fail`: raises `ValueError` with the violated rule names (never record
    values).
  - `dlq`: emits a diagnostic row on `dlq_output` containing `element` (the
    original record), `violations` (ordered rows with `rule_name`,
    `expression`, and `action`), `msg`, and `stack` (`""`).
  - `drop`: discards the record without emitting it to any output.

  Valid records are emitted unchanged on `good`. Outputs (`good` and, if any
  rule uses `dlq`, the configured `dlq_output`) are present even when empty, and
  inherit timestamps and windows from each input occurrence. Unexpected
  evaluation errors (such as runtime type mismatches, non-nullable `NULL`
  values, non-finite floats or oversized scalars in scalar operations, or
  complexity limits) fail processing instead of being routed to the DLQ. `IS NULL`
  and `IS NOT NULL` inspect whether a schema-compatible field is `None` without
  requiring finite numbers or scalar size limits.

  Supported expressions are a restricted SQL-style Boolean predicate subset over
  scalar integer, floating-point, Boolean, and string fields (including nullable
  fields): comparisons (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`), `IS [NOT] NULL`,
  case-sensitive `[NOT] LIKE` (`%` and `_` wildcards, literal backslashes, no
  `ESCAPE`), `AND`, `OR`, `NOT`, and parentheses. Keywords are case-insensitive;
  field names are case-sensitive (double-quoted with `""` escaping); strings use
  single quotes (`''` escaping). Arbitrary Python, arithmetic, function calls,
  nested fields, and full SQL queries are unsupported. This is a provisional
  prototype, not a finalized API.

  Metrics are emitted as standard Beam user counters under namespace
  `apache_beam.transforms.expect` (provisional counter layout):

  - Per-rule pass counter: `expectation_passed:<rule_name>`, incremented only
    when that rule evaluates to `TRUE`.
  - Per-rule quarantine counter: `expectation_quarantined:<rule_name>`,
    incremented only when that rule is violated (`FALSE` or `UNKNOWN`), its
    configured action is `dlq`, and final routing selects the DLQ (not
    incremented for `drop`-only records, accompanying `drop` rules on a DLQ
    record, `fail`-overridden records, or unexpected evaluator errors).
  - Per-rule evaluation/violation counters: `<rule_name>.evaluated` and
    `<rule_name>.violated`. Evaluation errors increment `evaluated` as an
    attempt only, not `violated` or `expectation_quarantined:<rule_name>`.
  - Routing counters: `records_valid`, `records_quarantined`,
    `records_dropped`, and `records_failed`. `records_quarantined` counts once
    per quarantined input occurrence, and `records_failed` counts only
    intentional quality-rule failures (`on_violation: fail`), not unexpected
    evaluator errors.

  Counters follow runner retry semantics and do not provide exactly-once
  accounting or guaranteed failed-bundle metrics.

  Example YAML configuration::

      type: Expect
      input: SomeInput
      config:
        rules:
          - name: positive_amount
            expression: "amount > 0.0"
            on_violation: dlq
        dlq_output: InvalidRecords

  In Python, apply `Expect(rules, dlq_output='InvalidRecords')` to a
  schema-aware PCollection to obtain a dictionary with `'good'` and
  `'InvalidRecords'` PCollections.

  Args:
    rules: Nonempty sequence of rule mappings, each with `name`, `expression`,
      and `on_violation` (`dlq`, `drop`, or `fail`). Rule names must be unique
      ASCII identifiers.
    dlq_output: Optional DLQ output tag (defaults to `'errors'`); must be an
      ASCII identifier other than `'good'` or `'output'` (provisional restriction
      pending maintainer confirmation, reserving `Expect`'s main output tag
      `'good'` and Beam YAML's main-output key `'output'`). Only emitted when at
      least one rule uses `on_violation='dlq'`.

  Returns:
    A dictionary containing `'good'` and, if any rule uses `'dlq'`, the
    configured `dlq_output` PCollection.
  """
  def __init__(
      self, rules: Sequence[Mapping[str, str]], *, dlq_output: str = 'errors'):
    super().__init__()
    self._config = _validate_config(rules, dlq_output=dlq_output)

  def expand(self, pcoll):
    schema = _inspect_input_schema(pcoll.element_type)
    compiler: _ExpressionCompiler = _SqlExpressionCompiler()
    predicates = []
    for rule in self._config.rules:
      try:
        predicates.append(compiler.compile(rule.expression, schema))
      except ValueError as exc:
        raise ValueError(f'Invalid Expect rule {rule.name!r}: {exc}') from exc
    has_dlq = any(rule.on_violation == 'dlq' for rule in self._config.rules)
    output_types = {
        self._config.dlq_output: _dlq_type(pcoll.element_type)
    } if has_dlq else {}
    outputs = pcoll | core.ParDo(_ExpectDoFn(
        self._config, tuple(predicates))).with_output_types(
            pcoll.element_type, **output_types).with_outputs(
                *output_types, main='good')
    return {tag: outputs[tag] for tag in ('good', *output_types)}
