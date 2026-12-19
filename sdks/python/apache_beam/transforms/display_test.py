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

"""Unit tests for the DisplayData API."""

# pytype: skip-file

import calendar
import json
import unittest
from datetime import datetime
from datetime import timedelta

# pylint: disable=ungrouped-imports
import hamcrest as hc
from hamcrest.core.base_matcher import BaseMatcher

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms.display import DisplayData
from apache_beam.transforms.display import DisplayDataItem
from apache_beam.transforms.display import HasDisplayData

# pylint: enable=ungrouped-imports


class DisplayDataItemMatcher(BaseMatcher):
  """ Matcher class for DisplayDataItems in unit tests.
  """
  IGNORED = object()

  def __init__(
      self,
      key=IGNORED,
      value=IGNORED,
      namespace=IGNORED,
      label=IGNORED,
      shortValue=IGNORED):
    if all(member == DisplayDataItemMatcher.IGNORED
           for member in [key, value, namespace, label, shortValue]):
      raise ValueError('Must receive at least one item attribute to match')

    self.key = key
    self.value = value
    self.namespace = namespace
    self.label = label
    self.shortValue = shortValue

  def _matches(self, item):
    if self.key != DisplayDataItemMatcher.IGNORED and item.key != self.key:
      return False
    if (self.namespace != DisplayDataItemMatcher.IGNORED and
        item.namespace != self.namespace):
      return False
    if (self.value != DisplayDataItemMatcher.IGNORED and
        item.value != self.value):
      return False
    if (self.label != DisplayDataItemMatcher.IGNORED and
        item.label != self.label):
      return False
    if (self.shortValue != DisplayDataItemMatcher.IGNORED and
        item.shortValue != self.shortValue):
      return False
    return True

  def describe_to(self, description):
    descriptors = []
    if self.key != DisplayDataItemMatcher.IGNORED:
      descriptors.append('key is {}'.format(self.key))
    if self.value != DisplayDataItemMatcher.IGNORED:
      descriptors.append('value is {}'.format(self.value))
    if self.namespace != DisplayDataItemMatcher.IGNORED:
      descriptors.append('namespace is {}'.format(self.namespace))
    if self.label != DisplayDataItemMatcher.IGNORED:
      descriptors.append('label is {}'.format(self.label))
    if self.shortValue != DisplayDataItemMatcher.IGNORED:
      descriptors.append('shortValue is {}'.format(self.shortValue))

    item_description = '{}'.format(' and '.join(descriptors))
    description.append(item_description)


class DisplayDataTest(unittest.TestCase):
  def test_display_data_item_matcher(self):
    with self.assertRaises(ValueError):
      DisplayDataItemMatcher()

  def test_inheritance_ptransform(self):
    class MyTransform(beam.PTransform):
      pass

    display_pt = MyTransform()
    # PTransform inherits from HasDisplayData.
    self.assertTrue(isinstance(display_pt, HasDisplayData))
    self.assertEqual(display_pt.display_data(), {})

  def test_inheritance_dofn(self):
    class MyDoFn(beam.DoFn):
      pass

    display_dofn = MyDoFn()
    self.assertTrue(isinstance(display_dofn, HasDisplayData))
    self.assertEqual(display_dofn.display_data(), {})

  def test_unsupported_type_display_data(self):
    class MyDisplayComponent(HasDisplayData):
      def display_data(self):
        return {'item_key': 'item_value'}

    with self.assertRaises(ValueError):
      DisplayData.create_from_options(MyDisplayComponent())

  def test_value_provider_display_data(self):
    class TestOptions(PipelineOptions):
      @classmethod
      def _add_argparse_args(cls, parser):
        parser.add_value_provider_argument(
            '--int_flag', type=int, help='int_flag description')
        parser.add_value_provider_argument(
            '--str_flag',
            type=str,
            default='hello',
            help='str_flag description')
        parser.add_value_provider_argument(
            '--float_flag', type=float, help='float_flag description')

    options = TestOptions(['--int_flag', '1'])
    items = DisplayData.create_from_options(options).items
    expected_items = [
        DisplayDataItemMatcher('int_flag', '1'),
        DisplayDataItemMatcher(
            'str_flag',
            'RuntimeValueProvider(option: str_flag,'
            ' type: str, default_value: \'hello\')'),
        DisplayDataItemMatcher(
            'float_flag',
            'RuntimeValueProvider(option: float_flag,'
            ' type: float, default_value: None)')
    ]
    hc.assert_that(items, hc.has_items(*expected_items))

  def test_create_list_display_data(self):
    flags = ['--extra_package', 'package1', '--extra_package', 'package2']
    pipeline_options = PipelineOptions(flags=flags)
    items = DisplayData.create_from_options(pipeline_options).items
    hc.assert_that(
        items,
        hc.has_items(
            DisplayDataItemMatcher(
                'extra_packages', str(['package1', 'package2']))))

  def test_unicode_type_display_data(self):
    class MyDoFn(beam.DoFn):
      def display_data(self):
        return {
            'unicode_string': 'my string',
            'unicode_literal_string': 'my literal string'
        }

    fn = MyDoFn()
    dd = DisplayData.create_from(fn)
    for item in dd.items:
      self.assertEqual(item.type, 'STRING')

  def test_base_cases(self):
    """ Tests basic display data cases (key:value, key:dict)
    It does not test subcomponent inclusion
    """
    class MyDoFn(beam.DoFn):
      def __init__(self, my_display_data=None):
        self.my_display_data = my_display_data

      def process(self, element):
        yield element + 1

      def display_data(self):
        return {
            'static_integer': 120,
            'static_string': 'static me!',
            'complex_url': DisplayDataItem(
                'github.com', url='http://github.com', label='The URL'),
            'python_class': HasDisplayData,
            'my_dd': self.my_display_data
        }

    now = datetime.now()
    fn = MyDoFn(my_display_data=now)
    dd = DisplayData.create_from(fn)
    nspace = '{}.{}'.format(fn.__module__, fn.__class__.__name__)
    expected_items = [
        DisplayDataItemMatcher(
            key='complex_url',
            value='github.com',
            namespace=nspace,
            label='The URL'),
        DisplayDataItemMatcher(key='my_dd', value=now, namespace=nspace),
        DisplayDataItemMatcher(
            key='python_class',
            value=HasDisplayData,
            namespace=nspace,
            shortValue='HasDisplayData'),
        DisplayDataItemMatcher(
            key='static_integer', value=120, namespace=nspace),
        DisplayDataItemMatcher(
            key='static_string', value='static me!', namespace=nspace)
    ]

    hc.assert_that(dd.items, hc.has_items(*expected_items))
    expected_items.append(
        DisplayDataItemMatcher(
            key='extra_key', value='extra_value', namespace=nspace))
    hc.assert_that(
        DisplayData.create_from(fn, extra_items={
            'extra_key': 'extra_value'
        }).items,
        hc.has_items(*expected_items))

  def test_drop_if_none(self):
    class MyDoFn(beam.DoFn):
      def display_data(self):
        return {
            'some_val': DisplayDataItem('something').drop_if_none(),
            'non_val': DisplayDataItem(None).drop_if_none(),
            'def_val': DisplayDataItem(True).drop_if_default(True),
            'nodef_val': DisplayDataItem(True).drop_if_default(False)
        }

    dd = DisplayData.create_from(MyDoFn())
    expected_items = [
        DisplayDataItemMatcher('some_val', 'something'),
        DisplayDataItemMatcher('nodef_val', True)
    ]
    hc.assert_that(dd.items, hc.has_items(*expected_items))

  def test_subcomponent(self):
    class SpecialDoFn(beam.DoFn):
      def display_data(self):
        return {'dofn_value': 42}

    dofn = SpecialDoFn()
    pardo = beam.ParDo(dofn)
    dd = DisplayData.create_from(pardo)
    dofn_nspace = '{}.{}'.format(dofn.__module__, dofn.__class__.__name__)
    pardo_nspace = '{}.{}'.format(pardo.__module__, pardo.__class__.__name__)
    expected_items = [
        DisplayDataItemMatcher('dofn_value', 42, dofn_nspace),
        DisplayDataItemMatcher('fn', SpecialDoFn, pardo_nspace)
    ]

    hc.assert_that(dd.items, hc.has_items(*expected_items))

  def test_display_data_item_repr(self):
    def parse_repr(item):
      text = repr(item)
      self.assertTrue(text.startswith('DisplayDataItem('), text)
      self.assertTrue(text.endswith(')'), text)
      return json.loads(text[len('DisplayDataItem('):-1])

    self.assertEqual(
        parse_repr(DisplayDataItem('abc', namespace='ns', key='k_str')), {
            'key': 'k_str',
            'namespace': 'ns',
            'type': 'STRING',
            'value': 'abc',
        })
    self.assertEqual(
        parse_repr(DisplayDataItem(42, namespace='ns', key='k_int')), {
            'key': 'k_int',
            'namespace': 'ns',
            'type': 'INTEGER',
            'value': 42,
        })
    self.assertEqual(
        parse_repr(DisplayDataItem(3.5, namespace='ns', key='k_float')), {
            'key': 'k_float',
            'namespace': 'ns',
            'type': 'FLOAT',
            'value': 3.5,
        })
    self.assertEqual(
        parse_repr(DisplayDataItem(True, namespace='ns', key='k_bool')), {
            'key': 'k_bool',
            'namespace': 'ns',
            'type': 'BOOLEAN',
            'value': True,
        })

    cls_item = DisplayDataItem(
        HasDisplayData,
        url='https://beam.apache.org',
        label='cls_label',
        namespace='ns',
        key='k_cls')
    self.assertEqual(
        parse_repr(cls_item),
        {
            'key': 'k_cls',
            'namespace': 'ns',
            'type': 'STRING',
            'url': 'https://beam.apache.org',
            'shortValue': 'HasDisplayData',
            'label': 'cls_label',
            'value': '{}.{}'.format(
                HasDisplayData.__module__, HasDisplayData.__name__),
        })

    custom_short_item = DisplayDataItem(
        HasDisplayData,
        namespace='ns',
        key='k_cls_short',
        shortValue='CustomShort')
    self.assertEqual(parse_repr(custom_short_item)['shortValue'], 'CustomShort')

    dur_item = DisplayDataItem(
        timedelta(seconds=2.5), namespace='ns', key='k_dur')
    self.assertEqual(
        parse_repr(dur_item),
        {
            'key': 'k_dur',
            'namespace': 'ns',
            'type': 'DURATION',
            'value': 2500.0,
        })

    ts = datetime(2026, 1, 2, 3, 4, 5, 678000)
    expected_ms = calendar.timegm(
        ts.timetuple()) * 1000 + ts.microsecond // 1000
    ts_item = DisplayDataItem(ts, namespace='ns', key='k_ts')
    self.assertEqual(
        parse_repr(ts_item),
        {
            'key': 'k_ts',
            'namespace': 'ns',
            'type': 'TIMESTAMP',
            'value': expected_ms,
        })

    none_item = DisplayDataItem(None)
    self.assertEqual(
        parse_repr(none_item), {
            'key': None,
            'namespace': None,
            'type': 'STRING',
            'value': None,
        })

  def test_display_data_item_eq_and_hash(self):
    item1 = DisplayDataItem(
        'val', url='https://example.com', label='lbl', namespace='ns', key='k')
    item2 = DisplayDataItem(
        'val', url='https://example.com', label='lbl', namespace='ns', key='k')
    item_with_flags = DisplayDataItem(
        'val', url='https://example.com', label='lbl', namespace='ns',
        key='k').drop_if_none().drop_if_default('other')

    self.assertEqual(item1, item2)
    self.assertEqual(hash(item1), hash(item2))
    self.assertEqual(item1, item_with_flags)
    self.assertEqual(hash(item1), hash(item_with_flags))

    cls_implicit = DisplayDataItem(HasDisplayData, namespace='ns', key='cls')
    cls_explicit = DisplayDataItem(
        HasDisplayData, namespace='ns', key='cls', shortValue='HasDisplayData')
    self.assertEqual(cls_implicit, cls_explicit)
    self.assertEqual(hash(cls_implicit), hash(cls_explicit))

    int_item = DisplayDataItem(1, namespace='ns', key='num')
    bool_item = DisplayDataItem(True, namespace='ns', key='num')
    str_item = DisplayDataItem('1', namespace='ns', key='num')
    self.assertNotEqual(int_item, bool_item)
    self.assertNotEqual(int_item, str_item)

    self.assertNotEqual(
        item1,
        DisplayDataItem(
            'other',
            url='https://example.com',
            label='lbl',
            namespace='ns',
            key='k'))
    self.assertNotEqual(
        item1,
        DisplayDataItem(
            'val',
            url='https://other.com',
            label='lbl',
            namespace='ns',
            key='k'))
    self.assertNotEqual(
        item1,
        DisplayDataItem(
            'val',
            url='https://example.com',
            label='other_lbl',
            namespace='ns',
            key='k'))
    self.assertNotEqual(
        item1,
        DisplayDataItem(
            'val',
            url='https://example.com',
            label='lbl',
            namespace='other_ns',
            key='k'))
    self.assertNotEqual(
        item1,
        DisplayDataItem(
            'val',
            url='https://example.com',
            label='lbl',
            namespace='ns',
            key='other_k'))
    self.assertNotEqual(
        item1,
        DisplayDataItem(
            'val',
            url='https://example.com',
            label='lbl',
            namespace='ns',
            key='k',
            shortValue='sv'))

    self.assertNotEqual(item1, 'not-a-display-item')
    self.assertNotEqual(item1, item1._get_dict())
    self.assertNotEqual(item1, None)

    items_set = {item1, item2, int_item}
    self.assertEqual(len(items_set), 2)
    items_dict = {item1: 'mapped'}
    self.assertEqual(items_dict[item2], 'mapped')

  def test_display_data_item_is_valid_and_get_dict(self):
    valid_item = DisplayDataItem('val', namespace='ns', key='k')
    valid_item.is_valid()
    self.assertEqual(
        valid_item.get_dict(), {
            'key': 'k',
            'namespace': 'ns',
            'type': 'STRING',
            'value': 'val',
        })

    missing_key = DisplayDataItem('val', namespace='ns', key=None)
    with self.assertRaisesRegex(ValueError, r'Key must not be None'):
      missing_key.is_valid()
    with self.assertRaisesRegex(ValueError, r'Key must not be None'):
      missing_key.get_dict()

    missing_ns = DisplayDataItem('val', namespace=None, key='k')
    with self.assertRaisesRegex(ValueError, r'Namespace must not be None'):
      missing_ns.is_valid()
    with self.assertRaisesRegex(ValueError, r'Namespace must not be None'):
      missing_ns.get_dict()

    missing_val = DisplayDataItem(None, namespace='ns', key='k')
    with self.assertRaisesRegex(ValueError, r'Value must not be None'):
      missing_val.is_valid()
    with self.assertRaisesRegex(ValueError, r'Value must not be None'):
      missing_val.get_dict()

    unsupported_val = DisplayDataItem(['unsupported'], namespace='ns', key='k')
    with self.assertRaisesRegex(ValueError, r'unsupported type'):
      unsupported_val.is_valid()
    with self.assertRaisesRegex(ValueError, r'unsupported type'):
      unsupported_val.get_dict()


# TODO: Test PATH when added by swegner@
if __name__ == '__main__':
  unittest.main()
