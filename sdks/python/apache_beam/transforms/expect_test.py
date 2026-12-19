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

"""Tests for Expect configuration, routing, schemas and pipeline behavior."""

import itertools
import unittest
from dataclasses import FrozenInstanceError
from typing import NamedTuple
from typing import Optional
from unittest import mock

from parameterized import parameterized

import apache_beam as beam
from apache_beam.coders import registry
from apache_beam.internal import pickler
from apache_beam.metrics import monitoring_infos
from apache_beam.metrics.execution import MetricsContainer
from apache_beam.metrics.execution import MetricsEnvironment
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.portability.api import schema_pb2
from apache_beam.runners.direct.direct_runner import DirectRunner
from apache_beam.runners.portability.fn_api_runner import fn_runner
from apache_beam.runners.worker import statesampler
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import expect
from apache_beam.transforms import window
from apache_beam.typehints import row_type
from apache_beam.typehints import typehints
from apache_beam.utils import counters


def _rule(**overrides):
  rule = dict(
      name='positive_amount', expression='amount > 0.0', on_violation='dlq')
  rule.update(overrides)
  return rule


class _Purchase(NamedTuple):
  amount: float
  customer_id: Optional[str]


class ExpectConfigTest(unittest.TestCase):
  @parameterized.expand(['dlq', 'drop', 'fail'])
  def test_supported_actions(self, action):
    rule = _rule()
    rule['on_violation'] = action
    config = expect._validate_config([rule])
    self.assertEqual(
        config.rules,
        (expect._Rule('positive_amount', 'amount > 0.0', action), ))
    self.assertEqual(config.dlq_output, 'errors')

  def test_custom_output_and_rule_order(self):
    second = _rule()
    second['name'] = 'customer_present'
    second['expression'] = 'customer_id IS NOT NULL'
    config = expect._validate_config((_rule(), second),
                                     dlq_output='InvalidRecords')
    self.assertEqual(config.dlq_output, 'InvalidRecords')
    self.assertEqual([rule.name for rule in config.rules],
                     ['positive_amount', 'customer_present'])

  @parameterized.expand([
      ('none', None),
      ('empty', []),
      ('string', 'rule'),
      ('bytes', b'rule'),
      ('mapping', {
          'rule': {}
      }),
      ('iterator', iter([{}])),
  ])
  def test_invalid_rule_sequence(self, unused_name, rules):
    with self.assertRaisesRegex(ValueError, 'nonempty sequence'):
      expect._validate_config(rules)

  @parameterized.expand([('none', None), ('string', 'rule'), ('list', [])])
  def test_rule_must_be_mapping(self, unused_name, rule):
    with self.assertRaisesRegex(ValueError, 'index 0 must be a mapping'):
      expect._validate_config([rule])

  @parameterized.expand(['name', 'expression', 'on_violation'])
  def test_missing_required_field(self, field):
    rule = _rule()
    del rule[field]
    with self.assertRaisesRegex(ValueError,
                                f'missing required fields: {field}'):
      expect._validate_config([rule])

  def test_unknown_field(self):
    with self.assertRaisesRegex(ValueError, 'unknown fields'):
      expect._validate_config([_rule(extra='unexpected')])

  def test_duplicate_names(self):
    with self.assertRaisesRegex(ValueError, 'Duplicate rule name'):
      expect._validate_config([_rule(), _rule()])

  @parameterized.expand([
      ('empty', ''),
      ('spaces', 'bad name'),
      ('dot', 'bad.name'),
      ('digit', '1name'),
      ('unicode', 'caf\u00e9'),
      ('newline', 'name\n'),
      ('none', None),
      ('number', 3),
  ])
  def test_invalid_rule_name(self, unused_name, name):
    rule = _rule()
    rule['name'] = name
    with self.assertRaisesRegex(ValueError, 'Rule name'):
      expect._validate_config([rule])

  @parameterized.expand([('empty', ''), ('blank', ' \n'), ('none', None),
                         ('number', 1)])
  def test_invalid_expression_value(self, unused_name, expression):
    rule = _rule()
    rule['expression'] = expression
    with self.assertRaisesRegex(ValueError, 'nonempty string'):
      expect._validate_config([rule])

  @parameterized.expand([
      ('unknown', 'ignore'),
      ('uppercase', 'DLQ'),
      ('none', None),
      ('list', ['dlq']),
  ])
  def test_invalid_action(self, unused_name, action):
    rule = _rule()
    rule['on_violation'] = action
    with self.assertRaisesRegex(ValueError, 'must be one of: dlq, drop, fail'):
      expect._validate_config([rule])

  @parameterized.expand([
      ('empty', ''),
      ('spaces', 'invalid records'),
      ('dot', 'invalid.records'),
      ('digit', '1invalid'),
      ('newline', 'errors\n'),
      ('none', None),
      ('number', 3),
      ('reserved', 'good'),
      ('reserved_output', 'output'),
  ])
  def test_invalid_dlq_name(self, unused_name, output):
    with self.assertRaisesRegex(ValueError, 'DLQ output name'):
      expect._validate_config([_rule()], dlq_output=output)

  def test_defensive_copy(self):
    rule = _rule()
    rules = [rule]
    config = expect._validate_config(rules)
    rule.update(name='changed', expression='False', on_violation='drop')
    rules.clear()
    self.assertEqual(
        config.rules,
        (expect._Rule('positive_amount', 'amount > 0.0', 'dlq'), ))
    with self.assertRaises(FrozenInstanceError):
      config.dlq_output = 'changed'
    with self.assertRaises(FrozenInstanceError):
      config.rules[0].expression = 'False'


class ExpectSchemaTest(unittest.TestCase):
  def test_named_tuple_schema(self):
    schema = expect._inspect_input_schema(_Purchase)
    self.assertEqual([f.name for f in schema.fields], ['amount', 'customer_id'])
    self.assertEqual(schema.fields[0].type.atomic_type, schema_pb2.DOUBLE)
    self.assertTrue(schema.fields[1].type.nullable)

  def test_row_type_constraint(self):
    element_type = row_type.RowTypeConstraint.from_fields([
        ('amount', float), ('customer_id', Optional[str])
    ])
    schema = expect._inspect_input_schema(element_type)
    self.assertEqual([f.name for f in schema.fields], ['amount', 'customer_id'])
    self.assertTrue(schema.fields[1].type.nullable)

  def test_pcollection_schema_inspection(self):
    pipeline = beam.Pipeline()
    rows = pipeline | beam.Create([beam.Row(amount=1.0, customer_id='a')])
    original_type = rows.element_type
    schema = expect._inspect_input_schema(rows.element_type)
    self.assertEqual([f.name for f in schema.fields], ['amount', 'customer_id'])
    self.assertIs(rows.element_type, original_type)

  @parameterized.expand([
      ('integer', int),
      ('dictionary', dict[str, str]),
      ('tuple', tuple[str, int]),
      ('unknown', typehints.Any),
      ('none', None),
  ])
  def test_rejects_non_schema_types(self, unused_name, element_type):
    with self.assertRaisesRegex(TypeError, 'schema-aware input') as caught:
      expect._inspect_input_schema(element_type)
    self.assertIsInstance(caught.exception.__cause__, TypeError)


class _QualityRecord(NamedTuple):
  amount: Optional[float]
  customer_id: Optional[str]
  email: Optional[str]


def _quality_rules():
  return [
      dict(
          name='positive_amount', expression='amount > 0.0',
          on_violation='dlq'),
      dict(
          name='non_null_customer',
          expression='customer_id IS NOT NULL',
          on_violation='fail'),
      dict(
          name='valid_email',
          expression="email LIKE '%@%'",
          on_violation='drop'),
  ]


def _dofn(rules, element_type=_Purchase, dlq_output='errors'):
  config = expect._validate_config(rules, dlq_output=dlq_output)
  compiler = expect._SqlExpressionCompiler()
  schema = expect._inspect_input_schema(element_type)
  return expect._ExpectDoFn(
      config,
      tuple(compiler.compile(rule.expression, schema) for rule in config.rules))


class ExpectProcessingTest(unittest.TestCase):
  @parameterized.expand([
      ('drop', ('drop', )),
      ('dlq', ('dlq', )),
      ('fail', ('fail', )),
      ('drop_dlq', ('drop', 'dlq')),
      ('drop_fail', ('drop', 'fail')),
      ('dlq_fail', ('dlq', 'fail')),
      ('all', ('drop', 'dlq', 'fail')),
  ])
  def test_action_precedence(self, unused_name, actions):
    for ordering in itertools.permutations(actions):
      rules = [
          dict(name=f'r{i}', expression='FALSE', on_violation=action)
          for i, action in enumerate(ordering)
      ]
      fn = _dofn(rules)
      record = _Purchase(1.0, 'private_customer')
      if 'fail' in actions:
        with self.assertRaisesRegex(ValueError,
                                    'Expect quality violation') as caught:
          list(fn.process(record))
        self.assertNotIn('private_customer', str(caught.exception))
        self.assertIn(
            ', '.join(rule['name'] for rule in rules), str(caught.exception))
      elif 'dlq' in actions:
        result, = fn.process(record)
        self.assertEqual(result.tag, 'errors')
        self.assertIs(result.value.element, record)
        self.assertEqual([v.action for v in result.value.violations],
                         list(ordering))
        self.assertEqual(result.value.stack, '')
      else:
        self.assertEqual(list(fn.process(record)), [])

  def test_unknown_is_violation(self):
    fn = _dofn([_rule()], element_type=_QualityRecord)
    result, = fn.process(_QualityRecord(None, None, None))
    self.assertEqual(result.value.violations[0].rule_name, 'positive_amount')

  def test_valid_record_identity_and_repeated_execution(self):
    fn = _dofn([_rule()])
    record = _Purchase(1.0, None)
    for unused in range(3):
      output, = fn.process(record)
      self.assertIs(output, record)

  def test_unexpected_evaluation_error_is_not_dlq(self):
    fn = _dofn([_rule()])
    with self.assertRaisesRegex(RuntimeError,
                                "rule 'positive_amount'") as caught:
      list(fn.process(_Purchase('secret_value', None)))
    self.assertIsInstance(caught.exception.__cause__, TypeError)
    self.assertNotIn('secret_value', str(caught.exception))

  def test_non_boolean_evaluator_result_is_error(self):
    config = expect._validate_config([_rule()])
    fn = expect._ExpectDoFn(config, (lambda row: 1, ))
    with self.assertRaisesRegex(RuntimeError, 'evaluation failed'):
      list(fn.process(_Purchase(1.0, None)))

  def test_all_rules_evaluated_in_order_before_fail(self):
    calls = []

    def predicate(name):
      def evaluate(row):
        calls.append(name)
        return False

      return evaluate

    config = expect._validate_config(
        [_rule(name='first', on_violation='fail'), _rule(name='second')])
    fn = expect._ExpectDoFn(config, (predicate('first'), predicate('second')))
    with self.assertRaises(ValueError):
      list(fn.process(_Purchase(1.0, None)))
    self.assertEqual(calls, ['first', 'second'])

  def test_field_reads_cached_per_occurrence(self):
    class Record:
      reads = 0

      @property
      def amount(self):
        self.reads += 1
        return 1.0

    record = Record()
    fn = _dofn([_rule(), _rule(name='second', expression='amount = amount')])
    list(fn.process(record))
    self.assertEqual(record.reads, 1)
    list(fn.process(record))
    self.assertEqual(record.reads, 2)

  def test_record_view_storage_names_do_not_shadow_fields(self):
    record = beam.Row(_record='field1', _values='field2')
    view = expect._RecordView(record)
    self.assertEqual(view._record, 'field1')
    self.assertEqual(view._values, 'field2')

  def test_dofn_and_dlq_coder_round_trip(self):
    fn = pickler.loads(pickler.dumps(_dofn([_rule()])))
    output, = fn.process(_Purchase(-1.0, None))
    coder = registry.get_coder(expect._dlq_type(_Purchase))
    restored = coder.decode(coder.encode(output.value))
    self.assertEqual(restored.element, output.value.element)
    self.assertEqual([(v.rule_name, v.expression, v.action)
                      for v in restored.violations],
                     [(v.rule_name, v.expression, v.action)
                      for v in output.value.violations])
    self.assertEqual(coder.encode(restored), coder.encode(output.value))
    self.assertEqual(restored.msg, output.value.msg)
    self.assertEqual(restored.stack, '')

  def _run_dofn_with_metrics(self, fn, *records):
    sampler = statesampler.StateSampler('', counters.CounterFactory())
    statesampler.set_current_tracker(sampler)
    state = sampler.scoped_state(
        'expect_step',
        'process',
        metrics_container=MetricsContainer('expect_step'))
    try:
      sampler.start()
      with state:
        for record in records:
          try:
            list(fn.process(record))
          except Exception:
            pass
        container = MetricsEnvironment.current_container()
        recorded = {
            metric_key.metric.name: value
            for metric_key, value in
            container.get_cumulative().counters.items()
            if metric_key.metric.namespace == expect._METRICS_NAMESPACE
        }
        infos = container.to_runner_api_monitoring_infos('expect_step')
        return recorded, infos
    finally:
      sampler.stop()
      statesampler.set_current_tracker(None)

  def test_metrics_false_and_unknown_never_pass(self):
    fn = _dofn([_rule(name='positive_amount', on_violation='dlq')],
               element_type=_QualityRecord)
    recorded, _ = self._run_dofn_with_metrics(
        fn,
        _QualityRecord(1.0, 'a', 'a@b'),
        _QualityRecord(-1.0, 'b', 'a@b'),
        _QualityRecord(None, 'c', 'a@b'))
    self.assertEqual(
        recorded,
        {
            'positive_amount.evaluated': 3,
            'expectation_passed:positive_amount': 1,
            'positive_amount.violated': 2,
            'expectation_quarantined:positive_amount': 2,
            'records_valid': 1,
            'records_quarantined': 2,
        })

  def test_metrics_multiple_dlq_violations(self):
    fn = _dofn([
        _rule(
            name='positive_amount', expression='amount > 0',
            on_violation='dlq'),
        _rule(
            name='non_null_customer',
            expression='customer_id IS NOT NULL',
            on_violation='dlq'),
    ],
               element_type=_QualityRecord)
    recorded, _ = self._run_dofn_with_metrics(
        fn, _QualityRecord(-1.0, None, 'a@b'))
    self.assertEqual(
        recorded,
        {
            'positive_amount.evaluated': 1,
            'positive_amount.violated': 1,
            'expectation_quarantined:positive_amount': 1,
            'non_null_customer.evaluated': 1,
            'non_null_customer.violated': 1,
            'expectation_quarantined:non_null_customer': 1,
            'records_quarantined': 1,
        })

  def test_metrics_drop_only_does_not_quarantine(self):
    fn = _dofn([_rule(name='positive_amount', on_violation='drop')])
    recorded, _ = self._run_dofn_with_metrics(fn, _Purchase(-1.0, 'c1'))
    self.assertEqual(
        recorded,
        {
            'positive_amount.evaluated': 1,
            'positive_amount.violated': 1,
            'records_dropped': 1,
        })

  def test_metrics_fail_only_does_not_quarantine(self):
    fn = _dofn([_rule(name='positive_amount', on_violation='fail')])
    recorded, _ = self._run_dofn_with_metrics(fn, _Purchase(-1.0, 'c1'))
    self.assertEqual(
        recorded,
        {
            'positive_amount.evaluated': 1,
            'positive_amount.violated': 1,
            'records_failed': 1,
        })

  def test_metrics_dlq_and_drop_only_quarantines_dlq_rule(self):
    fn = _dofn([
        _rule(
            name='positive_amount', expression='amount > 0',
            on_violation='dlq'),
        _rule(
            name='non_null_customer',
            expression='customer_id IS NOT NULL',
            on_violation='drop'),
    ],
               element_type=_QualityRecord)
    recorded, _ = self._run_dofn_with_metrics(
        fn, _QualityRecord(-1.0, None, 'a@b'))
    self.assertEqual(
        recorded,
        {
            'positive_amount.evaluated': 1,
            'positive_amount.violated': 1,
            'expectation_quarantined:positive_amount': 1,
            'non_null_customer.evaluated': 1,
            'non_null_customer.violated': 1,
            'records_quarantined': 1,
        })

  def test_metrics_for_intentional_fail_evaluates_all_rules(self):
    fn = _dofn([
        _rule(name='dlq_first', expression='amount < 0', on_violation='dlq'),
        _rule(
            name='fail_second',
            expression='customer_id IS NOT NULL',
            on_violation='fail'),
        _rule(name='pass_third', expression='TRUE', on_violation='drop'),
    ])
    recorded, _ = self._run_dofn_with_metrics(fn, _Purchase(1.0, None))
    self.assertEqual(
        recorded,
        {
            'dlq_first.evaluated': 1,
            'dlq_first.violated': 1,
            'fail_second.evaluated': 1,
            'fail_second.violated': 1,
            'pass_third.evaluated': 1,
            'expectation_passed:pass_third': 1,
            'records_failed': 1,
        })

  def test_metrics_for_evaluation_error_counts_attempt_only(self):
    fn = _dofn([
        _rule(
            name='customer_present',
            expression='customer_id IS NOT NULL',
            on_violation='dlq'),
        _rule(
            name='positive_amount',
            expression='amount > 0.0',
            on_violation='fail'),
        _rule(name='never_reached', expression='TRUE', on_violation='drop'),
    ])
    recorded, _ = self._run_dofn_with_metrics(fn, _Purchase(float('nan'), 'c1'))
    self.assertEqual(
        recorded,
        {
            'customer_present.evaluated': 1,
            'expectation_passed:customer_present': 1,
            'positive_amount.evaluated': 1,
        })

  def test_pickled_dofn_records_metrics(self):
    fn = pickler.loads(pickler.dumps(_dofn([_rule()])))
    recorded, _ = self._run_dofn_with_metrics(
        fn, _Purchase(1.0, 'c1'), _Purchase(-1.0, 'c2'))
    self.assertEqual(
        recorded,
        {
            'positive_amount.evaluated': 2,
            'expectation_passed:positive_amount': 1,
            'positive_amount.violated': 1,
            'expectation_quarantined:positive_amount': 1,
            'records_valid': 1,
            'records_quarantined': 1,
        })

  def test_monitoring_info_representation(self):
    fn = _dofn([_rule(name='positive_amount', on_violation='dlq')])
    _, infos = self._run_dofn_with_metrics(
        fn, _Purchase(1.0, 'c1'), _Purchase(-1.0, 'c2'))
    by_name = {}
    for mi in infos.values():
      if mi.labels.get(
          monitoring_infos.NAMESPACE_LABEL) == (expect._METRICS_NAMESPACE):
        self.assertEqual(mi.urn, monitoring_infos.USER_COUNTER_URN)
        self.assertEqual(mi.type, monitoring_infos.SUM_INT64_TYPE)
        self.assertEqual(
            mi.labels.get(monitoring_infos.PTRANSFORM_LABEL), 'expect_step')
        by_name[mi.labels[monitoring_infos.NAME_LABEL]] = (
            monitoring_infos.extract_counter_value(mi))
    self.assertEqual(
        by_name,
        {
            'positive_amount.evaluated': 2,
            'expectation_passed:positive_amount': 1,
            'positive_amount.violated': 1,
            'expectation_quarantined:positive_amount': 1,
            'records_valid': 1,
            'records_quarantined': 1,
        })


class ExpectPipelineTest(unittest.TestCase):
  def test_duplicate_occurrences_and_same_rule_metrics_are_step_scoped(self):
    good = _QualityRecord(1.0, 'a', 'a@b')
    bad = _QualityRecord(-1.0, 'b', 'bad')
    p = TestPipeline()
    first = (
        p | beam.Create([good, good, bad, bad, bad])
        | 'FirstQuality' >> expect.Expect([_rule()]))
    second = first['good'] | 'SecondQuality' >> expect.Expect([_rule()])
    assert_that(second['good'], equal_to([good, good]), label='GoodDuplicates')
    assert_that(
        first['errors'] | beam.Map(lambda row: row.element),
        equal_to([bad, bad, bad]),
        label='BadDuplicates')
    assert_that(second['errors'], equal_to([]), label='SecondErrors')
    result = p.run()
    result.wait_until_finish()
    for metric_name, expected_counts in (
        ('positive_amount.evaluated', [2, 5]),
        ('expectation_passed:positive_amount', [2, 2]),
        ('expectation_quarantined:positive_amount', [3]),
    ):
      entries = result.metrics().query(
          MetricsFilter().with_namespace('apache_beam.transforms.expect').
          with_name(metric_name))['counters']
      self.assertEqual(
          sorted(entry.committed for entry in entries),
          expected_counts,
          metric_name)
      if len(expected_counts) > 1:
        self.assertEqual(len({entry.key.step for entry in entries}), 2)

  def test_original_three_predicates(self):
    valid = _QualityRecord(2.0, 'c1', 'a@b')
    invalid = _QualityRecord(-1.0, 'c2', 'bad')
    dropped = _QualityRecord(3.0, 'c3', 'bad')
    unknown = _QualityRecord(None, 'c4', 'a@b')
    with TestPipeline() as p:
      records = p | beam.Create([valid, invalid, dropped, unknown])
      outputs = records | expect.Expect(
          _quality_rules(), dlq_output='InvalidRecords')
      self.assertEqual(set(outputs), {'good', 'InvalidRecords'})
      self.assertEqual(outputs['good'].element_type, records.element_type)
      assert_that(outputs['good'], equal_to([valid]), label='Good')
      assert_that(
          outputs['InvalidRecords'] | beam.Map(
              lambda row:
              (row.element, [v.rule_name for v in row.violations], row.stack)),
          equal_to([
              (invalid, ['positive_amount', 'valid_email'], ''),
              (unknown, ['positive_amount'], ''),
          ]),
          label='DLQ')

  @parameterized.expand(['drop', 'fail'])
  def test_without_dlq_output(self, action):
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Purchase(1.0, None)])
          | expect.Expect([_rule(on_violation=action)]))
      self.assertEqual(set(outputs), {'good'})
      assert_that(outputs['good'], equal_to([_Purchase(1.0, None)]))

  def test_intentional_fail_in_pipeline(self):
    with self.assertRaisesRegex(
        (ValueError, RuntimeError),
        'Expect quality violation in rules: non_null_customer'):
      with TestPipeline() as p:
        _ = (
            p | beam.Create([_QualityRecord(1.0, None, 'a@b')])
            | expect.Expect(_quality_rules()))

  def test_evaluation_error_fails_pipeline_instead_of_quarantining(self):
    with self.assertRaisesRegex(RuntimeError, 'Expect evaluation failed'):
      with TestPipeline() as p:
        _ = (
            p | beam.Create([_Purchase(float('nan'), None)])
            | expect.Expect([_rule()]))

  def test_transform_reuse_has_independent_outputs(self):
    transform = expect.Expect([_rule()])
    with TestPipeline() as p:
      first = (
          p | 'FirstInput' >> beam.Create([_Purchase(1.0, None)])
          | 'FirstCheck' >> transform)
      second = (
          p | 'SecondInput' >> beam.Create([_Purchase(-1.0, None)])
          | 'SecondCheck' >> transform)
      assert_that(
          first['good'], equal_to([_Purchase(1.0, None)]), label='FirstGood')
      assert_that(first['errors'], equal_to([]), label='FirstErrors')
      assert_that(second['good'], equal_to([]), label='SecondGood')
      assert_that(
          second['errors'] | beam.Map(lambda row: row.element),
          equal_to([_Purchase(-1.0, None)]),
          label='SecondErrors')

  @parameterized.expand(['empty', 'all_good', 'all_dlq', 'all_drop'])
  def test_empty_collections(self, scenario):
    records = [] if scenario == 'empty' else [_Purchase(1.0, None)]
    expression = 'TRUE' if scenario in ('empty', 'all_good') else 'FALSE'
    action = 'drop' if scenario == 'all_drop' else 'dlq'
    with TestPipeline() as p:
      outputs = (
          p | beam.Create(records).with_output_types(_Purchase)
          | expect.Expect([_rule(expression=expression, on_violation=action)]))
      assert_that(
          outputs['good'], equal_to(records if scenario == 'all_good' else []))
      if action == 'dlq':
        assert_that(
            outputs['errors'] | beam.Map(lambda row: row.element),
            equal_to(records if scenario == 'all_dlq' else []),
            label='Errors')

  def test_constructor_validation_and_snapshot(self):
    with self.assertRaisesRegex(ValueError, 'Duplicate'):
      expect.Expect([_rule(), _rule()])
    with self.assertRaisesRegex(ValueError, 'DLQ output'):
      expect.Expect([_rule()], dlq_output='good')
    rules = [_rule()]
    transform = expect.Expect(rules)
    rules[0]['expression'] = 'FALSE'
    with TestPipeline() as p:
      outputs = p | beam.Create([_Purchase(1.0, None)]) | transform
      assert_that(outputs['good'], equal_to([_Purchase(1.0, None)]))

  def test_invalid_expression_at_expansion(self):
    p = TestPipeline()
    records = p | beam.Create([_Purchase(1.0, None)])
    with self.assertRaisesRegex(ValueError,
                                "Invalid Expect rule 'positive_amount'"):
      _ = records | expect.Expect([_rule(expression='missing > 0')])

  def test_rejects_unschematized_input(self):
    p = TestPipeline()
    with self.assertRaisesRegex(TypeError, 'schema-aware'):
      _ = p | beam.Create([1]) | expect.Expect([_rule()])

  def test_compiles_only_during_expansion(self):
    compiler = expect._SqlExpressionCompiler()
    with mock.patch.object(expect._SqlExpressionCompiler,
                           'compile',
                           wraps=compiler.compile) as compile_mock:
      p = TestPipeline()
      outputs = (
          p | beam.Create([_Purchase(1.0, None), _Purchase(2.0, 'a')])
          | expect.Expect([_rule()]))
      self.assertEqual(compile_mock.call_count, 1)
    with mock.patch.object(expect._SqlExpressionCompiler,
                           'compile',
                           side_effect=AssertionError('Recompiled')):
      assert_that(
          outputs['good'],
          equal_to([_Purchase(1.0, None), _Purchase(2.0, 'a')]))
      p.run().wait_until_finish()

  def test_metrics(self):
    p = TestPipeline()
    rules = [
        _rule(name='positive'),
        _rule(
            name='present',
            expression='customer_id IS NOT NULL',
            on_violation='drop')
    ]
    records = [
        _QualityRecord(1.0, 'a', 'a@b'),
        _QualityRecord(-1.0, 'b', 'a@b'),
        _QualityRecord(2.0, None, 'a@b'),
        _QualityRecord(None, None, 'a@b')
    ]
    _ = p | beam.Create(records) | expect.Expect(rules)
    result = p.run()
    result.wait_until_finish()
    counters = result.metrics().query(
        MetricsFilter().with_namespace(
            'apache_beam.transforms.expect'))['counters']
    actual = {entry.key.metric.name: entry.committed for entry in counters}
    self.assertEqual(
        actual,
        {
            'positive.evaluated': 4,
            'expectation_passed:positive': 2,
            'positive.violated': 2,
            'expectation_quarantined:positive': 2,
            'present.evaluated': 4,
            'expectation_passed:present': 2,
            'present.violated': 2,
            'records_valid': 1,
            'records_quarantined': 2,
            'records_dropped': 1,
        })

  @parameterized.expand([
      ('direct_runner', 'direct', {}),
      ('embedded_fn_api_runner', 'fnapi', {}),
      (
          'two_threaded_workers',
          'fnapi', {
              'direct_num_workers': 2, 'direct_running_mode': 'multi_threading'
          }),
      (
          'two_subprocess_workers',
          'fnapi', {
              'direct_num_workers': 2,
              'direct_running_mode': 'multi_processing'
          }),
  ])
  def test_metrics_portability_across_local_runners(
      self, unused_name, runner_kind, option_kwargs):
    input_type = row_type.RowTypeConstraint.from_fields([
        ('amount', Optional[float]),
        ('customer_id', Optional[str]),
    ])
    rules = [
        _rule(name='positive'),
        _rule(
            name='present',
            expression='customer_id IS NOT NULL',
            on_violation='drop'),
    ]
    records = [
        beam.Row(amount=1.0, customer_id='a'),
        beam.Row(amount=-1.0, customer_id='b'),
        beam.Row(amount=2.0, customer_id=None),
        beam.Row(amount=None, customer_id=None),
    ]
    runner = (
        DirectRunner() if runner_kind == 'direct' else fn_runner.FnApiRunner())
    p = beam.Pipeline(runner=runner, options=PipelineOptions(**option_kwargs))
    _ = p | beam.Create(records).with_output_types(input_type) | expect.Expect(
        rules)
    result = p.run()
    result.wait_until_finish()
    counters = result.metrics().query(
        MetricsFilter().with_namespace(expect._METRICS_NAMESPACE))['counters']
    actual = {entry.key.metric.name: entry.committed for entry in counters}
    self.assertEqual(
        actual,
        {
            'positive.evaluated': 4,
            'expectation_passed:positive': 2,
            'positive.violated': 2,
            'expectation_quarantined:positive': 2,
            'present.evaluated': 4,
            'expectation_passed:present': 2,
            'present.violated': 2,
            'records_valid': 1,
            'records_quarantined': 2,
            'records_dropped': 1,
        })

  def test_nested_nullable_dlq_schema(self):
    input_type = row_type.RowTypeConstraint.from_fields([
        ('amount', Optional[float]),
        (
            'nested',
            row_type.RowTypeConstraint.from_fields([('value', Optional[str])]))
    ])
    p = TestPipeline()
    records = p | beam.Create([
        beam.Row(amount=-1.0, nested=beam.Row(value=None))
    ]).with_output_types(input_type)
    outputs = records | expect.Expect([_rule()])
    schema = expect._inspect_input_schema(outputs['errors'].element_type)
    self.assertEqual([f.name for f in schema.fields],
                     ['element', 'violations', 'msg', 'stack'])
    nested = schema.fields[0].type.row_type.schema
    self.assertTrue(nested.fields[0].type.nullable)
    self.assertTrue(
        nested.fields[1].type.row_type.schema.fields[0].type.nullable)
    assert_that(
        outputs['errors'] | beam.Map(lambda row: row.element.nested.value),
        equal_to([None]))
    p.run().wait_until_finish()

  def test_bounded_teststream_preserves_windows_and_timestamps(self):
    options = PipelineOptions(['--streaming'])
    good = _Purchase(1.0, None)
    bad = _Purchase(-1.0, None)
    stream = (
        TestStream().advance_watermark_to(0).add_elements([
            window.TimestampedValue(good, 3), window.TimestampedValue(bad, 12)
        ]).advance_watermark_to_infinity())

    def capture(
        row, timestamp=beam.DoFn.TimestampParam, win=beam.DoFn.WindowParam):
      return (row, float(timestamp), float(win.start), float(win.end))

    with TestPipeline(options=options) as p:
      records = p | stream.with_output_types(_Purchase) | beam.WindowInto(
          window.FixedWindows(10))
      outputs = records | expect.Expect([_rule()])
      assert_that(
          outputs['good'] | 'CaptureGood' >> beam.Map(capture),
          equal_to([(good, 3.0, 0.0, 10.0)]),
          label='GoodWindows')
      assert_that(
          outputs['errors'] | beam.Map(lambda row: row.element)
          | 'CaptureBad' >> beam.Map(capture),
          equal_to([(bad, 12.0, 10.0, 20.0)]),
          label='BadWindows')

  def test_is_null_inspection_allows_non_finite_without_poisoning_cache(self):
    input_type = row_type.RowTypeConstraint.from_fields([
        ('amount', Optional[float]),
        ('email', Optional[str]),
    ])
    good = beam.Row(amount=1.0, email='a@b')
    nan_row = beam.Row(amount=float('nan'), email='a@b')
    inf_row = beam.Row(amount=float('inf'), email='a@b')
    ninf_row = beam.Row(amount=float('-inf'), email='a@b')
    null_row = beam.Row(amount=None, email='a@b')
    oversized = beam.Row(
        amount=1.0,
        email='x' * (expect._expect_expression.MAX_STRING_LENGTH + 1))

    with TestPipeline() as p:
      outputs = (
          p
          | beam.Create([good, nan_row, inf_row, ninf_row, null_row, oversized
                         ]).with_output_types(input_type)
          | expect.Expect([
              _rule(
                  name='amount_not_null',
                  expression='amount IS NOT NULL',
                  on_violation='dlq'),
              _rule(
                  name='email_not_null',
                  expression='email IS NOT NULL',
                  on_violation='dlq'),
          ]))
      assert_that(
          outputs['good'] | beam.Map(lambda r: (str(r.amount), len(r.email))),
          equal_to([('1.0', 3), ('nan', 3), ('inf', 3), ('-inf', 3),
                    ('1.0', expect._expect_expression.MAX_STRING_LENGTH + 1)]),
          label='NullCheckPasses')
      assert_that(
          outputs['errors'] | beam.Map(lambda row: row.element.amount),
          equal_to([None]),
          label='NullRowToDlq')

    # Rule 1 uses _RecordView to cache raw non-finite float / oversized string;
    # Rule 2 operates on the same cached field and must still fail validation.
    with self.assertRaisesRegex(RuntimeError, 'Expect evaluation failed'):
      with TestPipeline() as p:
        _ = (
            p | beam.Create([nan_row]).with_output_types(input_type)
            | expect.Expect([
                _rule(name='first_null_check', expression='amount IS NOT NULL'),
                _rule(name='second_compare', expression='amount > 0.0'),
            ]))

    with self.assertRaisesRegex(RuntimeError, 'Expect evaluation failed'):
      with TestPipeline() as p:
        _ = (
            p | beam.Create([oversized]).with_output_types(input_type)
            | expect.Expect([
                _rule(name='first_null_check', expression='email IS NOT NULL'),
                _rule(name='second_like', expression="email LIKE 'x%'"),
            ]))


if __name__ == '__main__':
  unittest.main()
