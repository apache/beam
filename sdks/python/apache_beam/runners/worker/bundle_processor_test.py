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

"""Unit tests for bundle processing."""
# pytype: skip-file

import random
import unittest
from unittest import mock

import apache_beam as beam
from apache_beam.coders import StrUtf8Coder
from apache_beam.coders.coders import FastPrimitivesCoder
from apache_beam.portability import common_urns
from apache_beam.portability.api import beam_fn_api_pb2
from apache_beam.runners import common
from apache_beam.runners.portability.fn_api_runner.worker_handlers import StateServicer
from apache_beam.runners.worker import bundle_processor
from apache_beam.runners.worker import operations
from apache_beam.runners.worker import sdk_worker
from apache_beam.runners.worker.bundle_processor import BeamTransformFactory
from apache_beam.runners.worker.bundle_processor import BundleProcessor
from apache_beam.runners.worker.bundle_processor import DataInputOperation
from apache_beam.runners.worker.bundle_processor import FnApiUserStateContext
from apache_beam.runners.worker.bundle_processor import SynchronousOrderedListRuntimeState
from apache_beam.runners.worker.bundle_processor import TimerInfo
from apache_beam.runners.worker.data_plane import SizeBasedBufferingClosableOutputStream
from apache_beam.runners.worker.data_sampler import DataSampler
from apache_beam.runners.worker.sdk_worker import GlobalCachingStateHandler
from apache_beam.runners.worker.statecache import StateCache
from apache_beam.transforms import userstate
from apache_beam.transforms.window import GlobalWindow
from apache_beam.utils import timestamp
from apache_beam.utils.windowed_value import WindowedValue


class FnApiUserStateContextTest(unittest.TestCase):
  def testOutputTimerTimestamp(self):
    class Coder(object):
      """Dummy coder to capture the timer result befor encoding."""
      def encode_to_stream(self, timer, *args, **kwargs):
        self.timer = timer

    coder = Coder()

    ctx = FnApiUserStateContext(None, 'transform_id', None, None)
    ctx.add_timer_info(
        'ts-event-timer',
        TimerInfo(coder, SizeBasedBufferingClosableOutputStream()))
    ctx.add_timer_info(
        'ts-proc-timer',
        TimerInfo(coder, SizeBasedBufferingClosableOutputStream()))

    timer_spec1 = userstate.TimerSpec(
        'event-timer', userstate.TimeDomain.WATERMARK)
    timer_spec2 = userstate.TimerSpec(
        'proc-timer', userstate.TimeDomain.REAL_TIME)

    # Set event time timer
    event_timer = ctx.get_timer(timer_spec1, 'key', GlobalWindow, 23, None)
    event_timer.set(42)
    # Output timestamp should be equal to the fire timestamp
    self.assertEqual(coder.timer.hold_timestamp, 42)

    # Set processing time timer
    proc_timer = ctx.get_timer(timer_spec2, 'key', GlobalWindow, 23, None)
    proc_timer.set(42)
    # Output timestamp should be equal to the input timestamp
    self.assertEqual(coder.timer.hold_timestamp, 23)


class SplitTest(unittest.TestCase):
  def split(
      self,
      index,
      current_element_progress,
      fraction_of_remainder,
      buffer_size,
      allowed=(),
      sdf=False):
    return DataInputOperation._compute_split(
        index,
        current_element_progress,
        float('inf'),
        fraction_of_remainder,
        buffer_size,
        allowed_split_points=allowed,
        try_split=lambda frac: element_split(frac, 0)[1:3] if sdf else None)

  def sdf_split(self, *args, **kwargs):
    return self.split(*args, sdf=True, **kwargs)

  def test_simple_split(self):
    # Split as close to the beginning as possible.
    self.assertEqual(self.split(0, 0, 0, 16), simple_split(1))
    # The closest split is at 4, even when just above or below it.
    self.assertEqual(self.split(0, 0, 0.24, 16), simple_split(4))
    self.assertEqual(self.split(0, 0, 0.25, 16), simple_split(4))
    self.assertEqual(self.split(0, 0, 0.26, 16), simple_split(4))
    # Split the *remainder* in half.
    self.assertEqual(self.split(0, 0, 0.5, 16), simple_split(8))
    self.assertEqual(self.split(2, 0, 0.5, 16), simple_split(9))
    self.assertEqual(self.split(6, 0, 0.5, 16), simple_split(11))

  def test_split_with_element_progress(self):
    # Progress into the active element influences where the split of the
    # remainder falls.
    self.assertEqual(self.split(0, 0.5, 0.25, 4), simple_split(1))
    self.assertEqual(self.split(0, 0.9, 0.25, 4), simple_split(2))
    self.assertEqual(self.split(1, 0.0, 0.25, 4), simple_split(2))
    self.assertEqual(self.split(1, 0.1, 0.25, 4), simple_split(2))

  def test_split_with_element_allowed_splits(self):
    # The desired split point is at 4.
    self.assertEqual(
        self.split(0, 0, 0.25, 16, allowed=(2, 3, 4, 5)), simple_split(4))
    # If we can't split at 4, choose the closest possible split point.
    self.assertEqual(
        self.split(0, 0, 0.25, 16, allowed=(2, 3, 5)), simple_split(5))
    self.assertEqual(
        self.split(0, 0, 0.25, 16, allowed=(2, 3, 6)), simple_split(3))

    # Also test the case where all possible split points lie above or below
    # the desired split point.
    self.assertEqual(
        self.split(0, 0, 0.25, 16, allowed=(5, 6, 7)), simple_split(5))
    self.assertEqual(
        self.split(0, 0, 0.25, 16, allowed=(1, 2, 3)), simple_split(3))

    # We have progressed beyond all possible split points, so can't split.
    self.assertEqual(self.split(5, 0, 0.25, 16, allowed=(1, 2, 3)), None)

  def test_sdf_split(self):
    # Split between future elements at element boundaries.
    self.assertEqual(self.sdf_split(0, 0, 0.51, 4), simple_split(2))
    self.assertEqual(self.sdf_split(0, 0, 0.49, 4), simple_split(2))
    self.assertEqual(self.sdf_split(0, 0, 0.26, 4), simple_split(1))
    self.assertEqual(self.sdf_split(0, 0, 0.25, 4), simple_split(1))

    # If the split falls inside the first, splittable element, split there.
    self.assertEqual(
        self.sdf_split(0, 0, 0.20, 4),
        (-1, ['Primary(0.8)'], ['Residual(0.2)'], 1))
    # The choice of split depends on the progress into the first element.
    self.assertEqual(
        self.sdf_split(0, 0, .125, 4),
        (-1, ['Primary(0.5)'], ['Residual(0.5)'], 1))
    # Here we are far enough into the first element that splitting at 0.2 of the
    # remainder falls outside the first element.
    self.assertEqual(self.sdf_split(0, .5, 0.2, 4), simple_split(1))

    # Verify the above logic when we are partially through the stream.
    self.assertEqual(self.sdf_split(2, 0, 0.6, 4), simple_split(3))
    self.assertEqual(self.sdf_split(2, 0.9, 0.6, 4), simple_split(4))
    self.assertEqual(
        self.sdf_split(2, 0.5, 0.2, 4),
        (1, ['Primary(0.6)'], ['Residual(0.4)'], 3))

  def test_sdf_split_with_allowed_splits(self):
    # This is where we would like to split, when all split points are available.
    self.assertEqual(
        self.sdf_split(2, 0, 0.2, 5, allowed=(1, 2, 3, 4, 5)),
        (1, ['Primary(0.6)'], ['Residual(0.4)'], 3))
    # We can't split element at index 2, because 3 is not a split point.
    self.assertEqual(
        self.sdf_split(2, 0, 0.2, 5, allowed=(1, 2, 4, 5)), simple_split(4))
    # We can't even split element at index 4 as above, because 4 is also not a
    # split point.
    self.assertEqual(
        self.sdf_split(2, 0, 0.2, 5, allowed=(1, 2, 5)), simple_split(5))
    # We can't split element at index 2, because 2 is not a split point.
    self.assertEqual(
        self.sdf_split(2, 0, 0.2, 5, allowed=(1, 3, 4, 5)), simple_split(3))


def simple_split(first_residual_index):
  return first_residual_index - 1, [], [], first_residual_index


def element_split(frac, index):
  return (
      index - 1, ['Primary(%0.1f)' % frac], ['Residual(%0.1f)' % (1 - frac)],
      index + 1)


class TestOperation(operations.Operation):
  """Test operation that forwards its payload to consumers."""
  class Spec:
    def __init__(self, transform_proto):
      self.output_coders = [
          FastPrimitivesCoder() for _ in transform_proto.outputs
      ]

  def __init__(
      self,
      transform_proto,
      name_context,
      counter_factory,
      state_sampler,
      consumers,
      payload,
  ):
    super().__init__(
        name_context,
        self.Spec(transform_proto),
        counter_factory,
        state_sampler)
    self.payload = payload

    for _, consumer_ops in consumers.items():
      for consumer in consumer_ops:
        self.add_receiver(consumer, 0)

  def start(self):
    super().start()

    # Not using windowing logic, so just using simple defaults here.
    if self.payload:
      self.process(
          WindowedValue(self.payload, timestamp=0, windows=[GlobalWindow()]))

  def process(self, windowed_value):
    self.output(windowed_value)


@BeamTransformFactory.register_urn('beam:internal:testop:v1', bytes)
def create_test_op(factory, transform_id, transform_proto, payload, consumers):
  return TestOperation(
      transform_proto,
      common.NameContext(transform_proto.unique_name, transform_id),
      factory.counter_factory,
      factory.state_sampler,
      consumers,
      payload)


@BeamTransformFactory.register_urn('beam:internal:testexn:v1', bytes)
def create_exception_dofn(
    factory, transform_id, transform_proto, payload, consumers):
  """Returns a test DoFn that raises the given exception."""
  class RaiseException(beam.DoFn):
    def __init__(self, msg):
      self.msg = msg.decode()

    def process(self, _):
      raise RuntimeError(self.msg)

  return bundle_processor._create_simple_pardo_operation(
      factory,
      transform_id,
      transform_proto,
      consumers,
      RaiseException(payload))


class DataSamplingTest(unittest.TestCase):
  def test_disabled_by_default(self):
    """Test that not providing the sampler does not enable Data Sampling.

    Note that data sampling is enabled by providing the sampler to the
    processor.
    """
    descriptor = beam_fn_api_pb2.ProcessBundleDescriptor()
    descriptor.pcollections['a'].unique_name = 'a'
    _ = BundleProcessor(set(), descriptor, None, None)
    self.assertEqual(len(descriptor.transforms), 0)

  def test_can_sample(self):
    """Test that elements are sampled.

    This is a small integration test with the BundleProcessor and the
    DataSampler. It ensures that samples are taken from in-flight elements.
    These elements are then finally queried.
    """
    data_sampler = DataSampler(sample_every_sec=0.1)
    descriptor = beam_fn_api_pb2.ProcessBundleDescriptor()

    # Create the PCollection to sample from.
    PCOLLECTION_ID = 'pc'
    CODER_ID = 'c'
    descriptor.pcollections[PCOLLECTION_ID].unique_name = PCOLLECTION_ID
    descriptor.pcollections[PCOLLECTION_ID].coder_id = CODER_ID
    descriptor.coders[
        CODER_ID].spec.urn = common_urns.StandardCoders.Enum.BYTES.urn

    # Add a simple transform to inject an element into the data sampler. This
    # doesn't use the FnApi, so this uses a simple operation to forward its
    # payload to consumers.
    TRANSFORM_ID = 'test_transform'
    test_transform = descriptor.transforms[TRANSFORM_ID]
    test_transform.outputs['None'] = PCOLLECTION_ID
    test_transform.spec.urn = 'beam:internal:testop:v1'
    test_transform.spec.payload = b'hello, world!'

    try:
      # Create and process a fake bundle. The instruction id doesn't matter
      # here.
      processor = BundleProcessor(
          set(), descriptor, None, None, data_sampler=data_sampler)
      processor.process_bundle('instruction_id')

      samples = data_sampler.wait_for_samples([PCOLLECTION_ID])
      expected = beam_fn_api_pb2.SampleDataResponse(
          element_samples={
              PCOLLECTION_ID: beam_fn_api_pb2.SampleDataResponse.ElementList(
                  elements=[
                      beam_fn_api_pb2.SampledElement(
                          element=b'\rhello, world!')
                  ])
          })
      self.assertEqual(samples, expected)
    finally:
      data_sampler.stop()

  def test_can_sample_exceptions(self):
    """Test that exceptions are sampled."""
    data_sampler = DataSampler(sample_every_sec=0.1)
    descriptor = beam_fn_api_pb2.ProcessBundleDescriptor()

    # Boiler plate for the DoFn.
    WINDOWING_ID = 'window'
    WINDOW_CODER_ID = 'cw'
    window = descriptor.windowing_strategies[WINDOWING_ID]
    window.window_fn.urn = common_urns.global_windows.urn
    window.window_coder_id = WINDOW_CODER_ID
    window.trigger.default.SetInParent()
    window_coder = descriptor.coders[WINDOW_CODER_ID]
    window_coder.spec.urn = common_urns.StandardCoders.Enum.GLOBAL_WINDOW.urn

    # Input collection to the exception raising DoFn.
    INPUT_PCOLLECTION_ID = 'pc-in'
    INPUT_CODER_ID = 'c-in'
    descriptor.pcollections[
        INPUT_PCOLLECTION_ID].unique_name = INPUT_PCOLLECTION_ID
    descriptor.pcollections[INPUT_PCOLLECTION_ID].coder_id = INPUT_CODER_ID
    descriptor.pcollections[
        INPUT_PCOLLECTION_ID].windowing_strategy_id = WINDOWING_ID
    descriptor.coders[
        INPUT_CODER_ID].spec.urn = common_urns.StandardCoders.Enum.BYTES.urn

    # Output collection to the exception raising DoFn. Because the transform
    # "failed" to process the input element, we do NOT expect to see a sample in
    # this PCollection.
    OUTPUT_PCOLLECTION_ID = 'pc-out'
    OUTPUT_CODER_ID = 'c-out'
    descriptor.pcollections[
        OUTPUT_PCOLLECTION_ID].unique_name = OUTPUT_PCOLLECTION_ID
    descriptor.pcollections[OUTPUT_PCOLLECTION_ID].coder_id = OUTPUT_CODER_ID
    descriptor.pcollections[
        OUTPUT_PCOLLECTION_ID].windowing_strategy_id = WINDOWING_ID
    descriptor.coders[
        OUTPUT_CODER_ID].spec.urn = common_urns.StandardCoders.Enum.BYTES.urn

    # Add a simple transform to inject an element into the data sampler. This
    # doesn't use the FnApi, so this uses a simple operation to forward its
    # payload to consumers.
    TEST_OP_TRANSFORM_ID = 'test_op'
    test_transform = descriptor.transforms[TEST_OP_TRANSFORM_ID]
    test_transform.outputs['None'] = INPUT_PCOLLECTION_ID
    test_transform.spec.urn = 'beam:internal:testop:v1'
    test_transform.spec.payload = b'hello, world!'

    # Add the DoFn to create an exception to sample from.
    TEST_EXCEPTION_TRANSFORM_ID = 'test_transform'
    test_transform = descriptor.transforms[TEST_EXCEPTION_TRANSFORM_ID]
    test_transform.inputs['0'] = INPUT_PCOLLECTION_ID
    test_transform.outputs['None'] = OUTPUT_PCOLLECTION_ID
    test_transform.spec.urn = 'beam:internal:testexn:v1'
    test_transform.spec.payload = b'expected exception'

    try:
      # Create and process a fake bundle. The instruction id doesn't matter
      # here.
      processor = BundleProcessor(
          set(), descriptor, None, None, data_sampler=data_sampler)

      with self.assertRaisesRegex(RuntimeError, 'expected exception'):
        processor.process_bundle('instruction_id')

      # NOTE: The expected sample comes from the input PCollection. This is very
      # important because there can be coder issues if the sample is put in the
      # wrong PCollection.
      samples = data_sampler.wait_for_samples([INPUT_PCOLLECTION_ID])
      self.assertEqual(len(samples.element_samples), 1)

      element = samples.element_samples[INPUT_PCOLLECTION_ID].elements[0]
      self.assertEqual(element.element, b'\rhello, world!')
      self.assertTrue(element.HasField('exception'))

      exception = element.exception
      self.assertEqual(exception.instruction_id, 'instruction_id')
      self.assertEqual(exception.transform_id, TEST_EXCEPTION_TRANSFORM_ID)
      self.assertRegex(
          exception.error, 'Traceback(\n|.)*RuntimeError: expected exception')

    finally:
      data_sampler.stop()


class EnvironmentCompatibilityTest(unittest.TestCase):
  def test_rc_environments_are_compatible_with_released_images(self):
    # TODO(https://github.com/apache/beam/issues/28084): remove when
    # resolved.
    self.assertTrue(
        bundle_processor._environments_compatible(
            "beam:version:sdk_base:apache/beam_python3.5_sdk:2.1.0rc1",
            "beam:version:sdk_base:apache/beam_python3.5_sdk:2.1.0"))

  def test_user_modified_sdks_need_to_be_installed_in_runtime_env(self):
    self.assertFalse(
        bundle_processor._environments_compatible(
            "beam:version:sdk_base:apache/beam_python3.5_sdk:2.1.0-custom",
            "beam:version:sdk_base:apache/beam_python3.5_sdk:2.1.0"))
    self.assertTrue(
        bundle_processor._environments_compatible(
            "beam:version:sdk_base:apache/beam_python3.5_sdk:2.1.0-custom",
            "beam:version:sdk_base:apache/beam_python3.5_sdk:2.1.0-custom"))


class RuntimeStateCommitTest(unittest.TestCase):
  STATE_TYPES = (
      bundle_processor.SynchronousBagRuntimeState,
      bundle_processor.SynchronousSetRuntimeState,
      SynchronousOrderedListRuntimeState)

  def setUp(self):
    # Keep set compaction deterministic; it is exercised separately below.
    patcher = mock.patch.object(random, 'random', return_value=0)
    patcher.start()
    self.addCleanup(patcher.stop)

  def _create_state(self, state_type, append_errors=('', ), clear_error=''):
    futures = []

    def response_future(error):
      future = sdk_worker._Future().set(
          beam_fn_api_pb2.StateResponse(error=error))
      future.get = mock.Mock(wraps=future.get)
      futures.append(future)
      return future

    append_errors = iter(append_errors)
    underlying = mock.Mock(spec=sdk_worker.StateHandler)
    underlying.append_raw.side_effect = (
        lambda *args: response_future(next(append_errors)))
    underlying.clear.side_effect = lambda *args: response_future(clear_error)
    underlying.get_raw.return_value = (b'', None)
    handler = GlobalCachingStateHandler(StateCache(0), underlying)
    if state_type is SynchronousOrderedListRuntimeState:
      key = beam_fn_api_pb2.StateKey(
          ordered_list_user_state=beam_fn_api_pb2.StateKey.OrderedListUserState(
          ))
    else:
      key = beam_fn_api_pb2.StateKey(
          bag_user_state=beam_fn_api_pb2.StateKey.BagUserState())
    return state_type(handler, key, StrUtf8Coder()), futures

  def _add(self, state, value):
    if isinstance(state, SynchronousOrderedListRuntimeState):
      state.add((timestamp.Timestamp(1), value))
    else:
      state.add(value)

  def test_commit_rejects_failed_append(self):
    for state_type in self.STATE_TYPES:
      with self.subTest(state_type=state_type):
        state, _ = self._create_state(
            state_type, append_errors=('append failed', ))
        self._add(state, 'value')
        with self.assertRaisesRegex(RuntimeError, 'append failed'):
          state.commit()

  def test_commit_rejects_failed_clear(self):
    for state_type in self.STATE_TYPES:
      with self.subTest(state_type=state_type):
        state, _ = self._create_state(state_type, clear_error='clear failed')
        state.clear()
        with self.assertRaisesRegex(RuntimeError, 'clear failed'):
          state.commit()

  def test_clear_then_append_checks_every_response(self):
    for state_type in self.STATE_TYPES:
      for clear_error, append_error in (
          ('', ''), ('clear failed', ''), ('clear failed', 'append failed')):
        with self.subTest(state_type=state_type,
                          clear_error=clear_error,
                          append_error=append_error):
          state, futures = self._create_state(
              state_type, (append_error, ), clear_error)
          state.clear()
          self._add(state, 'replacement')
          if clear_error:
            with self.assertRaises(RuntimeError) as raised:
              state.commit()
            self.assertEqual(
                str(raised.exception),
                '\n'.join(
                    error for error in (clear_error, append_error) if error))
          else:
            state.commit()
          self.assertEqual(len(futures), 2)
          for future in futures:
            future.get.assert_called_once()

  def test_commit_rejects_failure_in_earlier_append_chunk(self):
    state, futures = self._create_state(
        bundle_processor.SynchronousBagRuntimeState,
        append_errors=('first append failed', ''))
    state.add('first')
    state.add('second')
    with mock.patch.object(sdk_worker.data_plane,
                           '_DEFAULT_SIZE_FLUSH_THRESHOLD',
                           1):
      with self.assertRaisesRegex(RuntimeError, 'first append failed'):
        state.commit()
    self.assertEqual(len(futures), 2)
    for future in futures:
      future.get.assert_called_once()

  def test_commit_rejects_failed_set_compaction(self):
    state, futures = self._create_state(
        bundle_processor.SynchronousSetRuntimeState, clear_error='clear failed')
    with mock.patch.object(random, 'random', return_value=1):
      state.add('value')
    with self.assertRaisesRegex(RuntimeError, 'clear failed'):
      state.commit()
    self.assertEqual(len(futures), 2)

  def test_combining_value_state_per_bundle_accumulator_and_read(self):
    state_handler = mock.Mock(spec=sdk_worker.CachingStateHandler)
    state_handler.blocking_get.return_value = [10]
    state_handler.clear.side_effect = (
        lambda *args: sdk_worker._Future().set(beam_fn_api_pb2.StateResponse()))
    state_handler.extend.side_effect = (
        lambda *args: sdk_worker._Future().set(beam_fn_api_pb2.StateResponse()))

    state_key = beam_fn_api_pb2.StateKey(
        bag_user_state=beam_fn_api_pb2.StateKey.BagUserState())
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())

    for i in range(1, 101):
      combining_state.add(1)
      self.assertEqual(combining_state.read(), 10 + i)

    self.assertEqual(state_handler.blocking_get.call_count, 1)
    self.assertEqual(state_handler.clear.call_count, 0)
    self.assertEqual(state_handler.extend.call_count, 0)

    combining_state.commit()
    self.assertEqual(state_handler.blocking_get.call_count, 1)
    self.assertEqual(state_handler.clear.call_count, 1)
    self.assertEqual(state_handler.extend.call_count, 1)
    self.assertEqual(state_handler.extend.call_args[0][2], [110])

  def test_combining_value_state_blind_write_and_clear(self):
    state_handler = mock.Mock(spec=sdk_worker.CachingStateHandler)
    state_handler.blocking_get.return_value = [10, 20]
    state_handler.clear.side_effect = (
        lambda *args: sdk_worker._Future().set(beam_fn_api_pb2.StateResponse()))
    state_handler.extend.side_effect = (
        lambda *args: sdk_worker._Future().set(beam_fn_api_pb2.StateResponse()))

    state_key = beam_fn_api_pb2.StateKey(
        bag_user_state=beam_fn_api_pb2.StateKey.BagUserState())
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())

    with mock.patch.object(random, 'random', return_value=0.5):
      for _ in range(100):
        combining_state.add(1)
      combining_state.commit()

    self.assertEqual(state_handler.blocking_get.call_count, 0)
    self.assertEqual(state_handler.clear.call_count, 0)
    self.assertEqual(state_handler.extend.call_count, 1)
    self.assertEqual(state_handler.extend.call_args[0][2], [100])

    # Blind write when random.random() < _BLIND_WRITE_COMPACT_PROBABILITY
    # (setUp defaults random.random to 0) folds persisted [10, 20], clears the
    # underlying bag, and writes the merged accumulator [130].
    state_handler.clear.reset_mock()
    state_handler.extend.reset_mock()
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())
    for _ in range(100):
      combining_state.add(1)
    combining_state.commit()
    self.assertEqual(state_handler.blocking_get.call_count, 1)
    self.assertEqual(state_handler.clear.call_count, 1)
    self.assertEqual(state_handler.extend.call_count, 1)
    self.assertEqual(state_handler.extend.call_args[0][2], [130])

    # Clear followed by read returns empty accumulator output without reading
    # underlying state.
    state_handler.blocking_get.reset_mock()
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())
    combining_state.add(1)
    combining_state.clear()
    self.assertEqual(combining_state.read(), 0)
    self.assertEqual(state_handler.blocking_get.call_count, 0)

  def test_combining_value_state_read_only_and_mutating_extract_output(self):
    state_handler = mock.Mock(spec=sdk_worker.CachingStateHandler)
    state_handler.clear.side_effect = (
        lambda *args: sdk_worker._Future().set(beam_fn_api_pb2.StateResponse()))
    state_handler.extend.side_effect = (
        lambda *args: sdk_worker._Future().set(beam_fn_api_pb2.StateResponse()))
    state_key = beam_fn_api_pb2.StateKey(
        bag_user_state=beam_fn_api_pb2.StateKey.BagUserState())

    # 1. Read-only on empty state sends no clear or extend on commit.
    state_handler.blocking_get.return_value = []
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())
    self.assertEqual(combining_state.read(), 0)
    combining_state.commit()
    self.assertEqual(state_handler.clear.call_count, 0)
    self.assertEqual(state_handler.extend.call_count, 0)

    # 2. Read-only on single compacted accumulator sends no clear or extend.
    state_handler.blocking_get.return_value = [10]
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())
    self.assertEqual(combining_state.read(), 10)
    combining_state.commit()
    self.assertEqual(state_handler.clear.call_count, 0)
    self.assertEqual(state_handler.extend.call_count, 0)

    # 3. add() + read() on empty persisted state sends extend without clear.
    state_handler.blocking_get.return_value = []
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, beam.coders.VarIntCoder())
    combining_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.CountCombineFn())
    combining_state.add(1)
    self.assertEqual(combining_state.read(), 1)
    combining_state.commit()
    self.assertEqual(state_handler.clear.call_count, 0)
    self.assertEqual(state_handler.extend.call_count, 1)
    self.assertEqual(state_handler.extend.call_args[0][2], [1])

    # 4. CombineFn with in-place mutating extract_output (TopCombineFn).
    state_handler.clear.reset_mock()
    state_handler.extend.reset_mock()
    state_handler.blocking_get.return_value = []
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, FastPrimitivesCoder())
    top_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.TopCombineFn(3))
    for v in [10, 30, 20]:
      top_state.add(v)
    self.assertEqual(top_state.read(), [30, 20, 10])
    top_state.add(25)
    self.assertEqual(top_state.read(), [30, 25, 20])
    top_state.add(5)
    self.assertEqual(top_state.read(), [30, 25, 20])
    top_state.commit()
    self.assertEqual(state_handler.clear.call_count, 0)
    self.assertEqual(state_handler.extend.call_count, 1)
    persisted_acc, = state_handler.extend.call_args[0][2]
    self.assertEqual(
        beam.transforms.combiners.TopCombineFn(3).extract_output(persisted_acc),
        [30, 25, 20])

    # 5. CombineFns relying on compact() (SmallestComparableValue unwrapping and
    # CallableWrapperCombineFn buffer reduction).
    state_handler.clear.reset_mock()
    state_handler.extend.reset_mock()
    state_handler.blocking_get.return_value = []
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, FastPrimitivesCoder())
    smallest_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.transforms.combiners.Smallest(2))
    for v in [30, 10, 20]:
      smallest_state.add(v)
    self.assertEqual(smallest_state.read(), [10, 20])
    smallest_state.add(5)
    self.assertEqual(smallest_state.read(), [5, 10])
    smallest_state.commit()
    persisted_smallest, = state_handler.extend.call_args[0][2]
    self.assertEqual(persisted_smallest[0], False)
    self.assertCountEqual(persisted_smallest[1], [5, 10])

    state_handler.extend.reset_mock()
    bag_state = bundle_processor.SynchronousBagRuntimeState(
        state_handler, state_key, FastPrimitivesCoder())
    callable_state = bundle_processor.CombiningValueRuntimeState(
        bag_state, beam.CombineFn.from_callable(sum))
    for v in [1, 2, 3]:
      callable_state.add(v)
    callable_state.commit()
    self.assertEqual(state_handler.extend.call_args[0][2], [[6]])


class OrderedListStateTest(unittest.TestCase):
  class NoStateCache(StateCache):
    def __init__(self):
      super().__init__(max_weight=0)

  @staticmethod
  def _create_state(window=b"my_window", key=b"my_key", coder=StrUtf8Coder()):
    state_handler = GlobalCachingStateHandler(
        OrderedListStateTest.NoStateCache(), StateServicer())
    state_key = beam_fn_api_pb2.StateKey(
        ordered_list_user_state=beam_fn_api_pb2.StateKey.OrderedListUserState(
            window=window, key=key))
    return SynchronousOrderedListRuntimeState(state_handler, state_key, coder)

  def setUp(self):
    self.state = self._create_state()

  def test_read_range(self):
    T0 = timestamp.Timestamp.of(0)
    T1 = timestamp.Timestamp.of(1)
    T2 = timestamp.Timestamp.of(2)
    T3 = timestamp.Timestamp.of(3)
    T4 = timestamp.Timestamp.of(4)
    T5 = timestamp.Timestamp.of(5)
    T9 = timestamp.Timestamp.of(9)
    A1, B1, A4 = [(T1, "a1"), (T1, "b1"), (T4, "a4")]
    self.assertEqual([], list(self.state.read_range(T0, T5)))

    self.state.add(A1)
    self.assertEqual([A1], list(self.state.read_range(T0, T5)))

    self.state.add(B1)
    self.assertEqual([A1, B1], list(self.state.read_range(T0, T5)))

    self.state.add(A4)
    self.assertEqual([A1, B1, A4], list(self.state.read_range(T0, T5)))

    self.assertEqual([], list(self.state.read_range(T0, T1)))
    self.assertEqual([], list(self.state.read_range(T5, T9)))
    self.assertEqual([A1, B1], list(self.state.read_range(T1, T2)))
    self.assertEqual([], list(self.state.read_range(T2, T3)))
    self.assertEqual([], list(self.state.read_range(T2, T4)))
    self.assertEqual([A4], list(self.state.read_range(T4, T5)))

  def test_read(self):
    T1 = timestamp.Timestamp.of(1)
    T4 = timestamp.Timestamp.of(4)
    A1, B1, A4 = [(T1, "a1"), (T1, "b1"), (T4, "a4")]
    self.assertEqual([], list(self.state.read()))

    self.state.add(A1)
    self.assertEqual([A1], list(self.state.read()))

    self.state.add(A1)
    self.assertEqual([A1, A1], list(self.state.read()))

    self.state.add(B1)
    self.assertEqual([A1, A1, B1], list(self.state.read()))

    self.state.add(A4)
    self.assertEqual([A1, A1, B1, A4], list(self.state.read()))

  def test_clear_range(self):
    T0 = timestamp.Timestamp.of(0)
    T1 = timestamp.Timestamp.of(1)
    T2 = timestamp.Timestamp.of(2)
    T3 = timestamp.Timestamp.of(3)
    T4 = timestamp.Timestamp.of(4)
    T5 = timestamp.Timestamp.of(5)
    A1, B1, A4, A5 = [(T1, "a1"), (T1, "b1"), (T4, "a4"), (T5, "a5")]
    self.state.clear_range(T0, T1)
    self.assertEqual([], list(self.state.read()))

    self.state.add(A1)
    self.state.add(B1)
    self.state.add(A4)
    self.state.add(A5)
    self.assertEqual([A1, B1, A4, A5], list(self.state.read()))

    self.state.clear_range(T0, T1)
    self.assertEqual([A1, B1, A4, A5], list(self.state.read()))

    self.state.clear_range(T1, T2)
    self.assertEqual([A4, A5], list(self.state.read()))

    # no side effect on clearing the same range twice
    self.state.clear_range(T1, T2)
    self.assertEqual([A4, A5], list(self.state.read()))

    self.state.clear_range(T3, T4)
    self.assertEqual([A4, A5], list(self.state.read()))

    self.state.clear_range(T3, T5)
    self.assertEqual([A5], list(self.state.read()))

  def test_add_and_clear_range_after_commit(self):
    T1 = timestamp.Timestamp.of(1)
    T4 = timestamp.Timestamp.of(4)
    T5 = timestamp.Timestamp.of(5)
    T6 = timestamp.Timestamp.of(6)
    A1, B1, C1, A4, A5, A6 = [(T1, "a1"), (T1, "b1"), (T1, "c1"),
                              (T4, "a4"), (T5, "a5"), (T6, "a6")]
    self.state.add(A1)
    self.state.add(B1)
    self.state.add(A4)
    self.state.add(A5)
    self.state.clear_range(T4, T5)
    self.assertEqual([A1, B1, A5], list(self.state.read()))

    self.state.commit()
    self.assertEqual(len(self.state._pending_adds), 0)
    self.assertEqual(len(self.state._pending_removes), 0)
    self.assertEqual([A1, B1, A5], list(self.state.read()))

    self.state.add(C1)
    self.state.add(A6)
    self.assertEqual([A1, B1, C1, A5, A6], list(self.state.read()))

    self.state.clear_range(T5, T6)
    self.assertEqual([A1, B1, C1, A6], list(self.state.read()))

    self.state.commit()
    self.assertEqual(len(self.state._pending_adds), 0)
    self.assertEqual(len(self.state._pending_removes), 0)
    self.assertEqual([A1, B1, C1, A6], list(self.state.read()))

  def test_clear(self):
    T1 = timestamp.Timestamp.of(1)
    T4 = timestamp.Timestamp.of(4)
    T5 = timestamp.Timestamp.of(5)
    T9 = timestamp.Timestamp.of(9)
    A1, B1, C1, A4, A5, B5 = [(T1, "a1"), (T1, "b1"), (T1, "c1"),
                              (T4, "a4"), (T5, "a5"), (T5, "b5")]
    self.state.add(A1)
    self.state.add(B1)
    self.state.add(A4)
    self.state.add(A5)
    self.state.clear_range(T4, T5)
    self.assertEqual([A1, B1, A5], list(self.state.read()))
    self.state.commit()

    self.state.add(C1)
    self.state.clear_range(T5, T9)
    self.assertEqual([A1, B1, C1], list(self.state.read()))
    self.state.clear()
    self.assertEqual(len(self.state._pending_adds), 0)
    self.assertEqual(len(self.state._pending_removes), 1)

    self.state.add(B5)
    self.assertEqual([B5], list(self.state.read()))
    self.state.commit()

    self.assertEqual(len(self.state._pending_adds), 0)
    self.assertEqual(len(self.state._pending_removes), 0)

    self.assertEqual([B5], list(self.state.read()))

  def test_multiple_iterators(self):
    T1 = timestamp.Timestamp.of(1)
    T3 = timestamp.Timestamp.of(3)
    T9 = timestamp.Timestamp.of(9)
    A1, B1, A3, B3 = [(T1, "a1"), (T1, "b1"), (T3, "a3"), (T3, "b3")]
    self.state.add(A1)
    self.state.add(A3)
    self.state.commit()

    iter_before_b1 = iter(self.state.read())
    self.assertEqual(A1, next(iter_before_b1))

    self.state.add(B1)
    self.assertEqual(A3, next(iter_before_b1))
    self.assertRaises(StopIteration, lambda: next(iter_before_b1))

    self.state.add(B3)
    iter_before_clear_range = iter(self.state.read())
    self.assertEqual(A1, next(iter_before_clear_range))
    self.state.clear_range(T3, T9)
    self.assertEqual(B1, next(iter_before_clear_range))
    self.assertEqual(A3, next(iter_before_clear_range))
    self.assertEqual(B3, next(iter_before_clear_range))
    self.assertRaises(StopIteration, lambda: next(iter_before_clear_range))
    self.assertEqual([A1, B1], list(self.state.read()))

    iter_before_clear = iter(self.state.read())
    self.assertEqual(A1, next(iter_before_clear))
    self.state.clear()
    self.assertEqual(B1, next(iter_before_clear))
    self.assertRaises(StopIteration, lambda: next(iter_before_clear))

    self.assertEqual([], list(self.state.read()))

  def fuzz_test_helper(self, seed=0, lower=0, upper=20):
    class NaiveState:
      def __init__(self):
        self._data = [[] for i in range((upper - lower + 1))]
        self._logs = []

      def add(self, elem):
        k, v = elem
        k = k.micros
        self._data[k - lower].append(v)
        self._logs.append("add(%d, %s)" % (k, v))

      def clear_range(self, lo, hi):
        lo = lo.micros
        hi = hi.micros
        for i in range(lo, hi):
          self._data[i - lower] = []
        self._logs.append("clear_range(%d, %d)" % (lo, hi))

      def clear(self):
        for i in range(len(self._data)):
          self._data[i] = []
        self._logs.append("clear()")

      def read(self):
        self._logs.append("read()")
        for i in range(len(self._data)):
          for v in self._data[i]:
            yield (timestamp.Timestamp(micros=(i + lower)), v)

    random.seed(seed)

    state = self._create_state()
    bench_state = NaiveState()

    steps = random.randint(20, 50)
    for i in range(steps):
      op = random.randint(1, 100)
      if 1 <= op < 70:
        num = random.randint(lower, upper)
        state.add((timestamp.Timestamp(micros=num), "a%d" % num))
        bench_state.add((timestamp.Timestamp(micros=num), "a%d" % num))
      elif 70 <= op < 95:
        num1 = random.randint(lower, upper)
        num2 = random.randint(lower, upper)
        min_time = timestamp.Timestamp(micros=min(num1, num2))
        max_time = timestamp.Timestamp(micros=max(num1, num2))
        state.clear_range(min_time, max_time)
        bench_state.clear_range(min_time, max_time)
      elif op >= 95:
        state.clear()
        bench_state.clear()

      op = random.randint(1, 10)
      if 1 <= op <= 9:
        pass
      else:
        state.commit()

      a = list(bench_state.read())
      b = list(state.read())
      self.assertEqual(
          a,
          b,
          "Mismatch occurred on seed=%d, step=%d, logs=%s" %
          (seed, i, ';'.join(bench_state._logs)))

  def test_fuzz(self):
    for _ in range(1000):
      seed = random.randint(0, 0xffffffffffffffff)
      try:
        self.fuzz_test_helper(seed=seed)
      except Exception as e:
        raise RuntimeError("Exception occurred on seed=%d: %s" % (seed, e))

  def test_min_max(self):
    T_MIN = timestamp.Timestamp(micros=(-(1 << 63)))
    T_MAX_MINUS_ONE = timestamp.Timestamp(micros=((1 << 63) - 2))
    T_MAX = timestamp.Timestamp(micros=((1 << 63) - 1))
    T0 = timestamp.Timestamp(micros=0)
    INT64_MIN, INT64_MAX_MINUS_ONE, INT64_MAX = [(T_MIN, "min"),
                                                 (T_MAX_MINUS_ONE, "max"),
                                                 (T_MAX, "err")]
    self.state.add(INT64_MIN)
    self.state.add(INT64_MAX_MINUS_ONE)
    self.assertRaises(ValueError, lambda: self.state.add(INT64_MAX))

    self.assertEqual([INT64_MIN, INT64_MAX_MINUS_ONE], list(self.state.read()))
    self.assertEqual([INT64_MIN], list(self.state.read_range(T_MIN, T0)))
    self.assertEqual([INT64_MAX_MINUS_ONE],
                     list(self.state.read_range(T0, T_MAX)))

  def test_continuation_token(self):
    T1 = timestamp.Timestamp.of(1)
    T2 = timestamp.Timestamp.of(2)
    T7 = timestamp.Timestamp.of(7)
    T8 = timestamp.Timestamp.of(8)
    A1, A2, A7, B7, A8 = [(T1, "a1"), (T2, "a2"), (T7, "a7"),
                          (T7, "b7"), (T8, "a8")]
    self.state._state_handler._underlying._use_continuation_tokens = True
    self.assertEqual([], list(self.state.read_range(T1, T8)))

    self.state.add(A1)
    self.state.add(A2)
    self.state.add(A7)
    self.state.add(B7)
    self.state.add(A8)

    self.assertEqual([A2, A7, B7], list(self.state.read_range(T2, T8)))

    self.state.commit()
    self.assertEqual([A2, A7, B7], list(self.state.read_range(T2, T8)))

    self.assertEqual([A1, A2, A7, B7, A8], list(self.state.read()))


class NamedDataStreamsTest(unittest.TestCase):
  def test_named_data_streams_routing(self):
    descriptor = beam_fn_api_pb2.ProcessBundleDescriptor(id='descriptor_id')

    # Coders
    CODER_ID = 'coder'
    descriptor.coders[
        CODER_ID].spec.urn = common_urns.StandardCoders.Enum.BYTES.urn

    # PCollections
    PCOLLECTION_IN = 'pcoll_in'
    descriptor.pcollections[PCOLLECTION_IN].unique_name = PCOLLECTION_IN
    descriptor.pcollections[PCOLLECTION_IN].coder_id = CODER_ID

    PCOLLECTION_OUT = 'pcoll_out'
    descriptor.pcollections[PCOLLECTION_OUT].unique_name = PCOLLECTION_OUT
    descriptor.pcollections[PCOLLECTION_OUT].coder_id = CODER_ID

    # Source transform
    SOURCE_ID = 'source'
    source_transform = descriptor.transforms[SOURCE_ID]
    source_transform.spec.urn = bundle_processor.DATA_INPUT_URN
    source_port = beam_fn_api_pb2.RemoteGrpcPort(coder_id=CODER_ID)
    source_port.api_service_descriptor.url = 'localhost:123'
    source_transform.spec.payload = source_port.SerializeToString()
    source_transform.outputs['None'] = PCOLLECTION_IN

    # Sink transform
    SINK_ID = 'sink'
    sink_transform = descriptor.transforms[SINK_ID]
    sink_transform.spec.urn = bundle_processor.DATA_OUTPUT_URN
    sink_port = beam_fn_api_pb2.RemoteGrpcPort(coder_id=CODER_ID)
    sink_port.api_service_descriptor.url = 'localhost:123'
    sink_transform.spec.payload = sink_port.SerializeToString()
    sink_transform.inputs['None'] = PCOLLECTION_IN
    sink_transform.outputs['None'] = PCOLLECTION_OUT

    data_channel_factory = mock.MagicMock()
    mock_channel_default = mock.MagicMock()
    mock_channel_named = mock.MagicMock()

    def get_channel(port, data_stream_id):
      if data_stream_id == 'named_stream':
        return mock_channel_named
      return mock_channel_default

    data_channel_factory.create_data_channel.side_effect = get_channel

    mock_channel_default.input_elements.return_value = []
    mock_channel_named.input_elements.return_value = []

    processor = BundleProcessor(
        frozenset(), descriptor, None, data_channel_factory)

    # Process on default stream
    processor.process_bundle('inst_1')
    data_channel_factory.create_data_channel.assert_any_call(source_port, None)
    data_channel_factory.create_data_channel.assert_any_call(sink_port, None)
    mock_channel_default.output_stream.assert_called_once_with(
        'inst_1', SINK_ID)

    processor.reset()

    # Process on named stream
    processor.process_bundle('inst_2', data_stream_id='named_stream')

    data_channel_factory.create_data_channel.assert_any_call(
        source_port, 'named_stream')
    data_channel_factory.create_data_channel.assert_any_call(
        sink_port, 'named_stream')
    self.assertEqual(mock_channel_named.output_stream.call_count, 1)
    mock_channel_named.output_stream.assert_called_once_with('inst_2', SINK_ID)


class MonitoringDataTest(unittest.TestCase):
  def _build_processor_with_descriptor(self):
    descriptor = beam_fn_api_pb2.ProcessBundleDescriptor(id='mon_desc')
    coder_id = 'coder'
    descriptor.coders[
        coder_id].spec.urn = common_urns.StandardCoders.Enum.BYTES.urn

    descriptor.pcollections['pcoll_in'].unique_name = 'pcoll_in'
    descriptor.pcollections['pcoll_in'].coder_id = coder_id
    descriptor.pcollections['pcoll_out'].unique_name = 'pcoll_out'
    descriptor.pcollections['pcoll_out'].coder_id = coder_id

    src = descriptor.transforms['source']
    src.spec.urn = bundle_processor.DATA_INPUT_URN
    src_port = beam_fn_api_pb2.RemoteGrpcPort(coder_id=coder_id)
    src_port.api_service_descriptor.url = 'localhost:123'
    src.spec.payload = src_port.SerializeToString()
    src.outputs['None'] = 'pcoll_in'

    sink = descriptor.transforms['sink']
    sink.spec.urn = bundle_processor.DATA_OUTPUT_URN
    sink_port = beam_fn_api_pb2.RemoteGrpcPort(coder_id=coder_id)
    sink_port.api_service_descriptor.url = 'localhost:123'
    sink.spec.payload = sink_port.SerializeToString()
    sink.inputs['None'] = 'pcoll_in'
    sink.outputs['None'] = 'pcoll_out'

    data_channel_factory = mock.MagicMock()
    mock_channel = mock.MagicMock()
    mock_channel.input_elements.return_value = []
    data_channel_factory.create_data_channel.return_value = mock_channel

    return BundleProcessor(frozenset(), descriptor, None, data_channel_factory)

  def test_monitoring_data_matches_monitoring_infos(self):
    from apache_beam.internal import pickler
    from apache_beam.io.restriction_trackers import RestrictionProgress
    from apache_beam.metrics import monitoring_infos
    from apache_beam.metrics.cells import HistogramCellFactory
    from apache_beam.metrics.execution import _TypedMetricName
    from apache_beam.metrics.metricbase import MetricName
    from apache_beam.runners.worker import operation_specs
    from apache_beam.runners.worker import statesampler
    from apache_beam.transforms.core import Windowing
    from apache_beam.transforms.window import GlobalWindows
    from apache_beam.utils.histogram import LinearBucket

    processor = self._build_processor_with_descriptor()
    sampler = statesampler.StateSampler('test', processor.counter_factory)

    # Set DataInputOperation index and pcollection counters.
    src_op = processor.ops['source']
    src_op.index = 17
    src_op.receivers[0].opcounter.element_counter.update(5)
    src_op.receivers[0].opcounter.mean_byte_counter.update(42)

    # Add user metrics of every type (including HistogramCell returning None).
    src_op.metrics_container.get_counter(MetricName('ns', 'cnt')).inc(12)
    src_op.metrics_container.get_distribution(MetricName('ns',
                                                         'dist')).update(7)
    src_op.metrics_container.get_distribution(MetricName('ns',
                                                         'dist')).update(19)
    src_op.metrics_container.get_gauge(MetricName('ns', 'gauge')).set(99)
    src_op.metrics_container.get_string_set(MetricName('ns',
                                                       'sset')).add('alpha')
    hist_cell = src_op.metrics_container.get_metric_cell(
        _TypedMetricName(
            HistogramCellFactory(LinearBucket(0, 1, 10)),
            MetricName('ns', 'hist')))
    hist_cell.update(3)

    # Create a real DoOperation via setup() so tagged_receivers naturally
    # contains both None and 'None' for the main output plus a side output.
    serialized_dofn = pickler.dumps(
        (beam.DoFn(), [], {}, [], Windowing(GlobalWindows())))
    do_spec = operation_specs.WorkerDoFn(
        serialized_fn=serialized_dofn,
        output_tags=['None', 'side', 'unmapped'],
        input=None,
        side_inputs=[],
        output_coders=[
            FastPrimitivesCoder(),
            FastPrimitivesCoder(),
            FastPrimitivesCoder(),
        ])
    do_op = operations.DoOperation(
        common.NameContext('do_step'),
        do_spec,
        processor.counter_factory,
        sampler)
    do_op.setup()
    do_op.receivers[0].opcounter.element_counter.update(11)
    do_op.receivers[0].opcounter.mean_byte_counter.update(100)
    do_op.receivers[1].opcounter.element_counter.update(3)
    do_op.receivers[1].opcounter.mean_byte_counter.update(25)
    do_tag_map = {'None': 'pcoll_do_main', 'side': 'pcoll_do_side'}

    # Create a real SdfProcessSizedElements subclass overriding only
    # current_element_progress (compatible with Cython cdef readonly attrs).
    progress_holder = [RestrictionProgress(completed=4.5, remaining=1.5)]

    class ProgressSdfOp(operations.SdfProcessSizedElements):
      def current_element_progress(self):
        return progress_holder[0]

    sdf_spec = operation_specs.WorkerDoFn(
        serialized_fn=serialized_dofn,
        output_tags=[],
        input=None,
        side_inputs=[],
        output_coders=[])
    sdf_op = ProgressSdfOp(
        common.NameContext('sdf_step'),
        sdf_spec,
        processor.counter_factory,
        sampler)
    sdf_op.setup()

    # Add a custom Operation subclass overriding monitoring_infos (fallback).
    class CustomMonitoringOp(operations.Operation):
      def monitoring_infos(self, transform_id, tag_to_pcollection_id):
        infos = super().monitoring_infos(transform_id, tag_to_pcollection_id)
        custom = monitoring_infos.int64_counter(
            'beam:metric:custom:test:v1', 123, ptransform=transform_id)
        infos[monitoring_infos.to_key(custom)] = custom
        return infos

    custom_op = CustomMonitoringOp(
        common.NameContext('custom_step'),
        mock.MagicMock(),
        processor.counter_factory,
        sampler)
    custom_op.receivers = []

    processor._op_tag_to_pcoll.extend([
        ('do_transform', do_op, do_tag_map),
        ('sdf_transform', sdf_op, {}),
        ('custom_transform', custom_op, {}),
    ])
    processor._monitoring_plan_cache = None

    cache = sdk_worker.ShortIdCache()

    def assert_parity():
      fast = processor.monitoring_data(cache)
      slow = {
          cache.get_short_id(mi): mi.payload
          for mi in processor.monitoring_infos()
      }
      self.assertEqual(fast, slow)

    # First call builds the plan and populates user metric key_cache.
    assert_parity()

    # Mutate metrics and switch SDF progress to fraction_completed/remaining,
    # then call again to exercise cached fast paths (kind 1, 2, 0, -1).
    src_op.index = 29
    src_op.metrics_container.get_counter(MetricName('ns', 'cnt')).inc(5)
    src_op.metrics_container.get_distribution(MetricName('ns',
                                                         'dist')).update(33)
    src_op.metrics_container.get_gauge(MetricName('ns', 'gauge')).set(105)
    src_op.metrics_container.get_string_set(MetricName('ns',
                                                       'sset')).add('beta')
    progress_holder[0] = RestrictionProgress(completed=0.0, remaining=1.0)
    assert_parity()

    # Verify switching ShortIdCache rebuilds the plan cleanly.
    cache2 = sdk_worker.ShortIdCache()
    fast2 = processor.monitoring_data(cache2)
    slow2 = {
        cache2.get_short_id(mi): mi.payload
        for mi in processor.monitoring_infos()
    }
    self.assertEqual(fast2, slow2)
    self.assertIs(processor._monitoring_plan_cache[0], cache2)

    # Verify DoOperation deduplicates None/'None' tagged_receivers.
    self.assertEqual(
        len(do_op.pcollection_count_monitoring_infos(do_tag_map)), 4)

  def test_environments_compatible_dev_suffix(self):
    prefix = 'beam:version:sdk_base:apache/beam_python3.11_sdk:'
    self.assertTrue(
        bundle_processor._environments_compatible(
            prefix + '2.72.0-dev', prefix + '2.72.0.dev'))
    self.assertTrue(
        bundle_processor._environments_compatible(
            prefix + '2.72.0.dev', prefix + '2.72.0-dev'))
    self.assertFalse(
        bundle_processor._environments_compatible(
            prefix + '2.72.0-dev', prefix + '2.73.0.dev'))


if __name__ == '__main__':
  unittest.main()
