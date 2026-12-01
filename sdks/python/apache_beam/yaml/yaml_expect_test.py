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

"""Local integration tests for provisional YAML Expect support."""

import unittest
from typing import NamedTuple
from typing import Optional

import yaml
from parameterized import parameterized

import apache_beam as beam
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms.expect import Expect
from apache_beam.yaml import generate_yaml_docs
from apache_beam.yaml import yaml_mapping
from apache_beam.yaml import yaml_provider
from apache_beam.yaml.yaml_transform import YamlTransform


class _Record(NamedTuple):
  amount: Optional[float]
  customer_id: Optional[str]
  email: Optional[str]


def _rules():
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


def _spec(config=None, name='Expect', main=None, export=True, consume=False):
  config = dict(
      rules=_rules(), dlq_output='InvalidRecords') if config is None else config
  tag = config.get('dlq_output', 'errors')
  transforms = [
      dict(type='Expect', name=name, input='input', config=config),
      dict(
          type='Filter',
          name='Keep',
          input=main or name,
          config=dict(language='python', keep='True')),
  ]
  outputs = dict(good='Keep')
  if consume:
    transforms.append(
        dict(
            type='Filter',
            name='HandleErrors',
            input=f'{name}.{tag}',
            config=dict(language='python', keep='True')))
    outputs['errors'] = 'HandleErrors'
  elif export:
    outputs['errors'] = f'{name}.{tag}'
  return dict(
      type='composite', input='input', transforms=transforms, output=outputs)


class YamlExpectTest(unittest.TestCase):
  @parameterized.expand(['leaf', 'composite'])
  def test_custom_expect_provider_keeps_precedence(self, form):
    class CustomExpect(beam.PTransform):
      def __init__(self, limit):
        self.limit = limit

      def expand(self, pcoll):
        limit = self.limit
        return pcoll | beam.Filter(lambda row: row.amount > limit)

    leaf = dict(type='Expect', config=dict(limit=3))
    spec = leaf if form == 'leaf' else dict(
        type='composite',
        input='input',
        transforms=[dict(leaf, input='input')],
        output=dict(out='Expect'))
    with TestPipeline() as p:
      output = (
          p | beam.Create([_Record(2.0, 'a', 'a@b'), _Record(5.0, 'b', 'b@c')])
          | YamlTransform(
              yaml.safe_dump(spec), providers={'Expect': CustomExpect}))
      assert_that(output | beam.Map(lambda row: row.amount), equal_to([5.0]))

  @parameterized.expand(['leaf', 'composite'])
  def test_expect_output_schema_uses_framework_normalization(self, form):
    config = dict(
        rules=_rules(),
        dlq_output='InvalidRecords',
        output_schema=dict(
            type='object',
            properties=dict(
                amount=dict(type='number'),
                customer_id=dict(type='string'),
                email=dict(type='string'))))
    spec = dict(
        type='Expect', config=config) if form == 'leaf' else _spec(config)
    with TestPipeline() as p:
      output = (
          p | beam.Create([_Record(1.0, 'a', 'a@b'), _Record(-1.0, 'b', 'b@c')])
          | YamlTransform(yaml.safe_dump(spec)))
      error_tag = 'InvalidRecords' if form == 'leaf' else 'errors'
      assert_that(
          output['good'] | beam.Map(lambda row: row.amount), equal_to([1.0]))
      assert_that(
          output[error_tag] | beam.Map(lambda row: row.element.amount),
          equal_to([-1.0]),
          label='Errors')

  def test_output_schema_is_enforced_after_expect(self):
    config = dict(
        rules=_rules(),
        output_schema=dict(
            type='object',
            properties=dict(amount=dict(type='number', maximum=0))))
    with self.assertRaisesRegex(Exception, 'greater than the maximum'):
      with TestPipeline() as p:
        _ = (
            p | beam.Create([_Record(1.0, 'a', 'a@b')])
            | YamlTransform(yaml.safe_dump(_spec(config))))

  def test_custom_expect_error_handling_keeps_existing_conventions(self):
    class CustomExpect(beam.PTransform):
      def __init__(self, limit, error_handling):
        self.limit = limit
        self.error_output = error_handling['output']

      def expand(self, pcoll):
        limit = self.limit
        return {
            'accepted': pcoll
            | 'Accept' >> beam.Filter(lambda row: row.amount > limit),
            self.error_output: pcoll
            | 'Reject' >> beam.Filter(lambda row: row.amount <= limit),
        }

    spec = dict(
        type='composite',
        input='input',
        transforms=[
            dict(
                type='Expect',
                input='input',
                config=dict(limit=3, error_handling=dict(output='rejected')))
        ],
        output=dict(good='Expect', errors='Expect.rejected'))
    with TestPipeline() as p:
      output = (
          p | beam.Create([_Record(2.0, 'a', 'a@b'), _Record(5.0, 'b', 'b@c')])
          | YamlTransform(
              yaml.safe_dump(spec), providers={'Expect': CustomExpect}))
      assert_that(
          output['good'] | beam.Map(lambda row: row.amount), equal_to([5.0]))
      assert_that(
          output['errors'] | beam.Map(lambda row: row.amount),
          equal_to([2.0]),
          label='Rejected')

  @parameterized.expand([('named_main', 'good'), ('none_main', None)])
  def test_custom_expect_multioutput_remains_ambiguous(
      self, unused_name, main_tag):
    class CustomExpect(beam.PTransform):
      def expand(self, pcoll):
        return {main_tag: pcoll, 'errors': pcoll}

    spec = dict(
        type='composite',
        input='input',
        transforms=[dict(type='Expect', input='input', config={})],
        output=dict(out='Expect'))
    p = TestPipeline()
    with self.assertRaisesRegex(ValueError, 'Ambiguous output'):
      _ = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')]) | YamlTransform(
              yaml.safe_dump(spec), providers={'Expect': CustomExpect}))

  def test_native_expect_alias_uses_selected_instance(self):
    spec = _spec(name='CheckQuality')
    spec['transforms'][0]['type'] = 'QualityGate'
    with TestPipeline() as p:
      output = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')]) | YamlTransform(
              yaml.safe_dump(spec), providers={'QualityGate': Expect}))
      assert_that(
          output['good'] | beam.Map(lambda row: row.amount), equal_to([1.0]))

  def test_terminal_chain_implicitly_exports_dlq(self):
    spec = dict(
        type='chain',
        transforms=[dict(type='Expect', config=dict(rules=_rules()))])
    with TestPipeline() as p:
      output = (
          p | beam.Create([_Record(1.0, 'a', 'a@b'), _Record(-1.0, 'b', 'b@c')])
          | YamlTransform(yaml.safe_dump(spec)))
      self.assertEqual(set(output), {'good', 'errors'})
      assert_that(
          output['good'] | beam.Map(lambda row: row.amount), equal_to([1.0]))
      assert_that(
          output['errors'] | beam.Map(lambda row: row.element.amount),
          equal_to([-1.0]),
          label='Errors')

  def test_provider_registration_and_schema(self):
    provider, = [p for p in yaml_mapping.create_mapping_providers()
                 if 'Expect' in p.provided_transforms()]
    self.assertIsInstance(
        provider.create_transform('Expect', {'rules': _rules()}, None), Expect)
    self.assertEqual(
        [field.name for field in provider.config_schema('Expect').fields],
        ['rules', 'dlq_output'])
    standard = yaml_provider.standard_providers()
    self.assertIn('Expect', standard)
    docs = generate_yaml_docs.transform_docs('Expect', ['Expect'], standard)
    self.assertIn('Example YAML configuration', docs)
    self.assertIn('`apache_beam.transforms.expect`', docs)
    self.assertIn('`expectation_passed:<rule_name>`', docs)
    self.assertIn('`expectation_quarantined:<rule_name>`', docs)
    self.assertIn('`<rule_name>.evaluated`', docs)
    self.assertNotIn('<rule_name>.passed', docs)
    self.assertNotIn('outputs = records | Expect', docs)

  @parameterized.expand([
      ('type_implicit_export', 'Expect', 'Expect', False),
      ('type_explicit_consumed', 'Expect', 'Expect.good', True),
      ('named_implicit_consumed', 'CheckQuality', 'CheckQuality', True),
      ('named_explicit_export', 'CheckQuality', 'CheckQuality.good', False),
  ])
  def test_original_predicates_and_output_references(
      self, unused_name, name, main, consume):
    valid = _Record(2.0, 'a', 'a@b')
    bad = _Record(-1.0, 'b', 'bad')
    dropped = _Record(3.0, 'c', 'bad')
    unknown = _Record(None, 'd', 'a@b')
    spec = _spec(name=name, main=main, consume=consume)
    with TestPipeline() as p:
      records = p | beam.Create([valid, bad, dropped, unknown])
      outputs = records | YamlTransform(yaml.safe_dump(spec))
      self.assertEqual(outputs['good'].element_type, records.element_type)
      assert_that(outputs['good'], equal_to([valid]), label='Good')
      assert_that(
          outputs['errors'] | beam.Map(
              lambda row:
              (row.element, [v.rule_name for v in row.violations], row.stack)),
          equal_to([(bad, ['positive_amount', 'valid_email'], ''),
                    (unknown, ['positive_amount'], '')]),
          label='Errors')

  def test_unconsumed_native_dlq_policy_is_deferred(self):
    # Mandatory consumption is not an original requirement. Keep that policy
    # open without applying native validation before custom provider selection.
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec(export=False))))
      assert_that(outputs | beam.Map(lambda row: row.amount), equal_to([1.0]))

  def test_empty_dlq_exported(self):
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec())))
      assert_that(outputs['errors'], equal_to([]))

  def test_default_dlq_tag(self):
    config = dict(rules=[_rules()[0]])
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Record(-1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec(config))))
      assert_that(
          outputs['errors'] | beam.Map(lambda row: row.element.amount),
          equal_to([-1.0]))

  @parameterized.expand(['drop', 'fail'])
  def test_rules_without_dlq(self, action):
    config = dict(
        rules=[
            dict(name='positive', expression='amount > 0', on_violation=action)
        ])
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec(config, export=False))))
      self.assertIsInstance(outputs, beam.PCollection)
      assert_that(outputs | beam.Map(lambda row: row.amount), equal_to([1.0]))

  def test_drop_action_in_pipeline(self):
    config = dict(
        rules=[
            dict(name='positive', expression='amount > 0', on_violation='drop')
        ])
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Record(-1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec(config, export=False))))
      assert_that(outputs, equal_to([]))

  def test_fail_is_not_converted_to_dlq(self):
    with self.assertRaisesRegex(ValueError, 'non_null_customer'):
      with TestPipeline() as p:
        _ = (
            p | beam.Create([_Record(-1.0, None, 'bad')])
            | YamlTransform(yaml.safe_dump(_spec())))

  @parameterized.expand([
      ('missing_rules', {}),
      ('empty_rules', {
          'rules': []
      }),
      ('duplicate_names', {
          'rules': [_rules()[0], _rules()[0]]
      }),
      ('unknown_key', {
          'rules': _rules(), 'unknown': True
      }),
      (
          'invalid_action', {
              'rules': [
                  dict(name='x', expression='TRUE', on_violation='ignore')
              ]
          }),
      ('invalid_tag', {
          'rules': _rules(), 'dlq_output': 'bad.tag'
      }),
      ('reserved_tag', {
          'rules': _rules(), 'dlq_output': 'good'
      }),
      ('reserved_output_tag', {
          'rules': _rules(), 'dlq_output': 'output'
      }),
      (
          'error_handling', {
              'rules': _rules(), 'error_handling': {
                  'output': 'recover'
              }
          }),
      ('empty_error_handling', {
          'rules': _rules(), 'error_handling': {}
      }),
  ])
  def test_invalid_configuration(self, unused_name, config):
    p = TestPipeline()
    with self.assertRaisesRegex(
        ValueError,
        'Invalid transform specification|error_handling|error output'):
      _ = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec(config, export=False))))

  @parameterized.expand(['missing > 0', 'amount + 1 > 0', "__import__('os')"])
  def test_invalid_expression_at_expansion(self, expression):
    config = dict(
        rules=[dict(name='invalid', expression=expression, on_violation='dlq')])
    p = TestPipeline()
    with self.assertRaisesRegex(ValueError, 'Invalid Expect rule'):
      _ = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(_spec(config))))

  def test_other_multioutput_transform_still_ambiguous(self):
    class Split(beam.PTransform):
      def expand(self, pcoll):
        return {'good': pcoll, 'errors': pcoll}

    spec = _spec()
    spec['transforms'][0] = dict(
        type='Split', name='Expect', input='input', config={})
    with self.assertRaisesRegex(ValueError, 'Ambiguous output'):
      p = TestPipeline()
      _ = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(spec), providers={'Split': Split}))

  def test_metrics(self):
    config = dict(
        rules=[
            dict(
                name='positive_amount',
                expression='amount > 0.0',
                on_violation='dlq'),
            dict(
                name='non_null_customer',
                expression='customer_id IS NOT NULL',
                on_violation='dlq'),
            dict(
                name='valid_email',
                expression="email LIKE '%@%'",
                on_violation='drop'),
        ],
        dlq_output='InvalidRecords')
    p = TestPipeline()
    _ = (
        p | beam.Create([
            _Record(1.0, 'a', 'a@b'),
            _Record(-1.0, None, 'bad'),
            _Record(2.0, 'c', 'bad'),
        ]) | YamlTransform(yaml.safe_dump(_spec(config))))
    result = p.run()
    result.wait_until_finish()
    entries = result.metrics().query(
        MetricsFilter().with_namespace(
            'apache_beam.transforms.expect'))['counters']
    counters = {entry.key.metric.name: entry.committed for entry in entries}
    self.assertEqual(
        counters,
        {
            'positive_amount.evaluated': 3,
            'expectation_passed:positive_amount': 2,
            'positive_amount.violated': 1,
            'expectation_quarantined:positive_amount': 1,
            'non_null_customer.evaluated': 3,
            'expectation_passed:non_null_customer': 2,
            'non_null_customer.violated': 1,
            'expectation_quarantined:non_null_customer': 1,
            'valid_email.evaluated': 3,
            'expectation_passed:valid_email': 1,
            'valid_email.violated': 2,
            'records_valid': 1,
            'records_quarantined': 1,
            'records_dropped': 1,
        })

  def test_metrics_are_step_scoped_across_yaml_transforms(self):
    spec = dict(
        type='composite',
        input='input',
        transforms=[
            dict(
                type='Expect',
                name='FirstExpect',
                input='input',
                config=dict(rules=[_rules()[0]])),
            dict(
                type='Expect',
                name='SecondExpect',
                input='FirstExpect.good',
                config=dict(rules=[_rules()[0]])),
        ],
        output=dict(
            good='SecondExpect',
            first_errors='FirstExpect.errors',
            second_errors='SecondExpect.errors'))
    p = TestPipeline()
    _ = (
        p | beam.Create([_Record(1.0, 'a', 'a@b'), _Record(-1.0, 'b', 'b@c')])
        | YamlTransform(yaml.safe_dump(spec)))
    result = p.run()
    result.wait_until_finish()
    for metric_name, expected_counts in (
        ('positive_amount.evaluated', [1, 2]),
        ('expectation_passed:positive_amount', [1, 1]),
        ('expectation_quarantined:positive_amount', [1]),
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

  def test_strip_error_metadata_accepts_expect_dlq(self):
    spec = dict(
        type='composite',
        input='input',
        transforms=[
            dict(type='Expect', input='input', config=dict(rules=_rules())),
            dict(
                type='StripErrorMetadata',
                name='Recovered',
                input='Expect.errors'),
        ],
        output=dict(good='Expect', recovered='Recovered'))
    good = _Record(2.0, 'a', 'a@b')
    bad = _Record(-1.0, 'b', 'bad')
    with TestPipeline() as p:
      outputs = p | beam.Create([good, bad]) | YamlTransform(
          yaml.safe_dump(spec))
      assert_that(outputs['good'], equal_to([good]), label='Good')
      assert_that(outputs['recovered'], equal_to([bad]), label='Recovered')

  def test_leaf_transform_returns_named_outputs(self):
    with TestPipeline() as p:
      outputs = (
          p | beam.Create([_Record(-1.0, 'a', 'a@b')]) | YamlTransform(
              yaml.safe_dump(
                  dict(
                      type='Expect',
                      config=dict(rules=_rules(),
                                  dlq_output='InvalidRecords')))))
      self.assertEqual(set(outputs), {'good', 'InvalidRecords'})
      assert_that(
          outputs['InvalidRecords'] | beam.Map(lambda row: row.element.amount),
          equal_to([-1.0]))

  def test_reserved_output_dlq_tag_rejected_with_output_schema(self):
    spec = dict(
        type='composite',
        input='input',
        transforms=[
            dict(
                type='Expect',
                input='input',
                config=dict(
                    rules=_rules(),
                    dlq_output='output',
                    output_schema=dict(
                        type='object',
                        required=['amount'],
                        properties=dict(amount=dict(type='number')))))
        ],
        output=dict(good='Expect', errors='Expect.output'))
    p = TestPipeline()
    with self.assertRaisesRegex(ValueError, 'DLQ output name'):
      _ = (
          p | beam.Create([_Record(1.0, 'a', 'a@b')])
          | YamlTransform(yaml.safe_dump(spec)))


if __name__ == '__main__':
  unittest.main()
