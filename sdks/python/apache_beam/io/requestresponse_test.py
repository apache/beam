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
import logging
import time
import unittest

from tenacity import retry
from tenacity import retry_if_exception_type
from tenacity import stop_after_attempt

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import error_handling

# pylint: disable=ungrouped-imports
try:
  from google.api_core.exceptions import TooManyRequests

  from apache_beam.io.requestresponse import Cache
  from apache_beam.io.requestresponse import Caller
  from apache_beam.io.requestresponse import DefaultThrottler
  from apache_beam.io.requestresponse import NoOpsRepeater
  from apache_beam.io.requestresponse import RequestResponseIO
  from apache_beam.io.requestresponse import UserCodeExecutionException
  from apache_beam.io.requestresponse import retry_on_exception
except ImportError:
  raise unittest.SkipTest('RequestResponseIO dependencies are not installed.')

_LOGGER = logging.getLogger()

MAX_TEST_RETRIES = 3


class AckCaller(Caller[str, str]):
  """AckCaller acknowledges the incoming request by returning a
  request with ACK."""
  def __enter__(self):
    pass

  def __call__(self, request: str):
    return f"ACK: {request}"

  def __exit__(self, exc_type, exc_val, exc_tb):
    return None


class CallerWithTimeout(AckCaller):
  """CallerWithTimeout sleeps for 2 seconds before responding.
  Used to test timeout in RequestResponseIO."""
  def __call__(self, request: str, *args, **kwargs):
    time.sleep(2)
    return f"ACK: {request}"


class CallerWithRuntimeError(AckCaller):
  """CallerWithRuntimeError raises a `RuntimeError` for RequestResponseIO
  to raise a UserCodeExecutionException."""
  def __call__(self, request: str, *args, **kwargs):
    if not request:
      raise RuntimeError("Exception expected, not an error.")
    return f"ACK: {request}"


class BatchedAckCaller(AckCaller):
  """Batched caller that raises RuntimeError if any element in the batch is
  empty."""
  def __init__(self, batch_size: int = 2):
    self._batch_size = batch_size

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._batch_size,
        'max_batch_size': self._batch_size,
    }

  def __call__(self, requests: list[str], *args, **kwargs):
    if any(not req for req in requests):
      raise RuntimeError("Batch failed on empty request.")
    return [f"ACK: {req}" for req in requests]


class InMemoryStringCache(Cache):
  """In-memory Cache for unit testing RequestResponseIO."""
  def __init__(self, pre_populated: dict[str, str]):
    self._pre_populated = dict(pre_populated)
    self._request_coder = coders.StrUtf8Coder()
    self._source_caller = None

  def get_read(self):
    pre_populated = self._pre_populated
    return 'ReadCache' >> beam.Map(lambda req: (req, pre_populated.get(req)))

  def get_write(self):
    return 'WriteCache' >> beam.Map(lambda elem: elem)

  @property
  def request_coder(self):
    return self._request_coder

  @request_coder.setter
  def request_coder(self, request_coder):
    self._request_coder = request_coder

  @property
  def source_caller(self):
    return self._source_caller

  @source_caller.setter
  def source_caller(self, caller):
    self._source_caller = caller


class CallerThatRetries(AckCaller):
  def __init__(self):
    self.count = -1

  def __call__(self, request: str, *args, **kwargs):
    try:
      pass
    except Exception as e:
      raise e
    finally:
      self.count += 1
      raise TooManyRequests('retries = %d' % self.count)


class TestCaller(unittest.TestCase):
  def test_valid_call(self):
    caller = AckCaller()
    with TestPipeline() as test_pipeline:
      output = (
          test_pipeline
          | beam.Create(["sample_request"])
          | RequestResponseIO(caller=caller))

    self.assertIsNotNone(output)

  def test_valid_call_without_throttler(self):
    caller = AckCaller()
    with TestPipeline() as test_pipeline:
      output = (
          test_pipeline
          | beam.Create(["sample_request"])
          | RequestResponseIO(caller=caller, throttler=None))

    self.assertIsNotNone(output)

  def test_call_timeout(self):
    caller = CallerWithTimeout()
    with self.assertRaisesRegex(Exception, "Timeout"):
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create(["timeout_request"])
            | RequestResponseIO(caller=caller, timeout=1))

  def test_call_runtime_error(self):
    caller = CallerWithRuntimeError()
    with self.assertRaisesRegex(Exception, "could not complete request"):
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create([""])
            | RequestResponseIO(caller=caller))

  def test_retry_on_exception(self):
    self.assertFalse(retry_on_exception(RuntimeError()))
    self.assertTrue(retry_on_exception(TooManyRequests("HTTP 429")))

  def test_caller_backoff_retry_strategy(self):
    caller = CallerThatRetries()
    with self.assertRaises(Exception) as cm:
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create(["sample_request"])
            | RequestResponseIO(caller=caller))
    self.assertRegex(str(cm.exception), 'retries = 2')

  def test_caller_no_retry_strategy(self):
    caller = CallerThatRetries()
    with self.assertRaises(Exception) as cm:
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create(["sample_request"])
            | RequestResponseIO(caller=caller, repeater=None))
    self.assertRegex(str(cm.exception), 'retries = 0')

  @retry(
      retry=retry_if_exception_type(IndexError),
      reraise=True,
      stop=stop_after_attempt(MAX_TEST_RETRIES))
  def test_default_throttler(self):
    caller = CallerWithTimeout()
    throttler = DefaultThrottler(
        window_ms=10000, bucket_ms=5000, overload_ratio=1)
    # manually override the number of received requests for testing.
    throttler.throttler._all_requests.add(time.time() * 1000, 100)
    # TODO(https://github.com/apache/beam/issues/34549): This test relies on
    # metrics filtering which doesn't work on Prism yet because Prism renames
    # steps (e.g. "Do" becomes "ref_AppliedPTransform_Do_7").
    # https://github.com/apache/beam/blob/5f9cd73b7c9a2f37f83971ace3a399d633201dd1/sdks/python/apache_beam/runners/portability/fn_api_runner/fn_runner.py#L1590
    test_pipeline = TestPipeline('FnApiRunner')
    _ = (
        test_pipeline
        | beam.Create(['sample_request'])
        | RequestResponseIO(caller=caller, throttler=throttler))
    result = test_pipeline.run()
    result.wait_until_finish()
    metrics = result.metrics().query(
        beam.metrics.MetricsFilter().with_name('throttled_requests'))
    self.assertEqual(metrics['counters'][0].committed, 1)
    metrics = result.metrics().query(
        beam.metrics.MetricsFilter().with_name('cumulativeThrottlingSeconds'))
    self.assertGreater(metrics['counters'][0].committed, 0)
    metrics = result.metrics().query(
        beam.metrics.MetricsFilter().with_name('responses'))
    self.assertEqual(metrics['counters'][0].committed, 1)

  def test_with_exception_handling_default_tags(self):
    from apache_beam.transforms.core import DeadLetter
    from apache_beam.typehints import typehints
    caller = CallerWithRuntimeError()
    with TestPipeline() as test_pipeline:
      res = (
          test_pipeline
          | beam.Create(["valid", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling().with_output_types(str))
      good, bad = res
      self.assertIs(good, res.good)
      self.assertIs(bad, res.bad)
      self.assertEqual(good.element_type, str)
      self.assertEqual(bad.element_type, DeadLetter[str])
      assert_that(good, equal_to(["ACK: valid"]), label='CheckGood')
      assert_that(
          bad | beam.Map(lambda err: (err[0], err[1][0])),
          equal_to([("", UserCodeExecutionException)]),
          label='CheckBad',
      )

      # Without .with_output_types(...), good.element_type must stay Any
      # (not leak an unbound TypeVariable[ResponseT]).
      default_good, default_bad = (
          test_pipeline
          | 'CreateDefault' >> beam.Create(["valid", ""])
          | 'DefaultRRIO' >> RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling())
      self.assertEqual(default_good.element_type, typehints.Any)
      self.assertEqual(default_bad.element_type, DeadLetter[str])
      assert_that(
          default_good, equal_to(["ACK: valid"]), label='CheckDefaultGood')

  def test_with_exception_handling_custom_tags(self):
    from apache_beam.transforms.core import DeadLetter
    caller = CallerWithRuntimeError()
    with TestPipeline() as test_pipeline:
      res = (
          test_pipeline
          | beam.Create(["valid", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling(main_tag='ok',
                                    dead_letter_tag='failed').with_output_types(
                                        str, failed=DeadLetter[str]))
      self.assertEqual(res['ok'].element_type, str)
      self.assertEqual(res['failed'].element_type, DeadLetter[str])
      assert_that(res['ok'], equal_to(["ACK: valid"]), label='CheckCustomGood')
      assert_that(
          res['failed'] | beam.Map(lambda err: (err[0], err[1][0])),
          equal_to([("", UserCodeExecutionException)]),
          label='CheckCustomBad',
      )

    with self.assertRaisesRegex(ValueError, 'must be distinct'):
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create(["valid"])
            | RequestResponseIO(
                caller=caller,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(main_tag='bad'))

  def test_with_exception_handling_batched_flatten_batch_errors(self):
    from apache_beam.transforms.core import DeadLetter

    class _KeyedBatchedAckCaller(BatchedAckCaller):
      def batch_elements_kwargs(self):
        return {
            'min_batch_size': 2,
            'max_batch_size': 2,
            'key_fn': lambda req: 'ok' if req.startswith('ok') else 'fail',
        }

    caller = _KeyedBatchedAckCaller(batch_size=2)
    with TestPipeline() as test_pipeline:
      good, bad = (
          test_pipeline
          | beam.Create(["ok1", "ok2", "req1", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling())
      self.assertEqual(bad.element_type, DeadLetter[str])
      assert_that(
          good, equal_to(["ACK: ok1", "ACK: ok2"]), label='CheckBatchedGood')
      assert_that(
          bad | beam.Map(lambda err: (err[0], err[1][0])),
          equal_to([
              ("req1", UserCodeExecutionException),
              ("", UserCodeExecutionException),
          ]),
          label='CheckBatchedBad',
      )

  def test_with_exception_handling_batched_error_handler(self):
    caller = BatchedAckCaller(batch_size=2)
    with TestPipeline() as test_pipeline:
      with error_handling.CollectingErrorHandler() as eh:
        good = (
            test_pipeline
            | beam.Create(["req1", ""])
            | RequestResponseIO(
                caller=caller,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(error_handler=eh))
      errors = eh.output()
      assert_that(good, equal_to([]), label='CheckBatchedEHGood')
      assert_that(
          errors | beam.Map(lambda err: err[0]),
          equal_to(["req1", ""]),
          label='CheckBatchedEHBad',
      )

  def test_with_exception_handling_cache(self):
    from apache_beam.transforms.core import DeadLetter
    caller = CallerWithRuntimeError()
    cache = InMemoryStringCache({'cached': 'ACK: cached'})
    with TestPipeline() as test_pipeline:
      good, bad = (
          test_pipeline
          | beam.Create(["cached", "live", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
              cache=cache,
          ).with_exception_handling())
      self.assertEqual(bad.element_type, DeadLetter[str])
      assert_that(
          good,
          equal_to([("cached", "ACK: cached"), "ACK: live"]),
          label='CheckCacheGood',
      )
      assert_that(
          bad | beam.Map(lambda err: err[0]),
          equal_to([""]),
          label='CheckCacheBad',
      )

  def test_with_exception_handling_exc_class_and_error_handler(self):
    caller = CallerWithRuntimeError()
    with TestPipeline() as test_pipeline:
      with error_handling.CollectingErrorHandler() as eh:
        good = (
            test_pipeline
            | beam.Create(["valid", ""])
            | RequestResponseIO(
                caller=caller,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(
                exc_class=UserCodeExecutionException,
                error_handler=eh,
            ))
      errors = eh.output()
      assert_that(good, equal_to(["ACK: valid"]), label='CheckEHGood')
      assert_that(
          errors | beam.Map(lambda err: err[0]),
          equal_to([""]),
          label='CheckEHBad',
      )

  def test_with_exception_handling_threshold(self):
    caller = CallerWithRuntimeError()
    with self.assertRaisesRegex(Exception, 'exceeded threshold'):
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create(["valid", "", ""])
            | RequestResponseIO(
                caller=caller,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(threshold=0.5))

  def test_with_exception_handling_type_hints_validation_and_binding(self):
    from apache_beam.transforms.core import DeadLetter
    from apache_beam.typehints import typehints
    from apache_beam.typehints.decorators import TypeCheckError

    T = typehints.TypeVariable('T')
    caller = CallerWithRuntimeError()

    with TestPipeline() as test_pipeline:
      good, bad = (
          test_pipeline
          | beam.Create(["valid", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling().with_input_types(T).with_output_types(
              T, bad=DeadLetter[T]))
      self.assertEqual(good.element_type, str)
      self.assertEqual(bad.element_type, DeadLetter[str])

    with self.assertRaises(TypeCheckError):
      with TestPipeline() as test_pipeline:
        _ = (
            test_pipeline
            | beam.Create(["valid"])
            | RequestResponseIO(
                caller=caller,
                repeater=NoOpsRepeater(),
            ).with_exception_handling().with_output_types(str, bad=int))

    # Broad output hint must not widen an already-concrete DeadLetter[str].
    with TestPipeline() as test_pipeline:
      _, bad_kept = (
          test_pipeline
          | beam.Create(["valid", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling().with_output_types(
              str, bad=DeadLetter[typehints.Any]))
      self.assertEqual(bad_kept.element_type, DeadLetter[str])

    # --no_pipeline_type_check skips validation and does not mutate element_type.
    from apache_beam.options.pipeline_options import PipelineOptions
    with TestPipeline(
        options=PipelineOptions(['--no_pipeline_type_check'])) as test_pipeline:
      _, bad_unchecked = (
          test_pipeline
          | beam.Create(["valid"])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling().with_output_types(str, bad=int))
      self.assertEqual(bad_unchecked.element_type, DeadLetter[None])

    # --update_compatibility_version=2.79.0 preserves Any on cache_misses.
    cache = InMemoryStringCache({'cached': 'ACK: cached'})
    with TestPipeline(options=PipelineOptions(
        ['--update_compatibility_version=2.79.0'])) as test_pipeline:
      _, bad_compat = (
          test_pipeline
          | beam.Create(["cached", "live", ""])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
              cache=cache,
          ).with_exception_handling())
      self.assertEqual(bad_compat.element_type, DeadLetter[typehints.Any])


if __name__ == '__main__':
  unittest.main()
