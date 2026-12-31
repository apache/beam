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
import typing
import unittest

from tenacity import retry
from tenacity import retry_if_exception_type
from tenacity import stop_after_attempt

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline

# pylint: disable=ungrouped-imports
try:
  from google.api_core.exceptions import TooManyRequests

  from apache_beam.io.requestresponse import Caller
  from apache_beam.io.requestresponse import DefaultThrottler
  from apache_beam.io.requestresponse import RequestResponseIO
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

  def test_batched_caller_preserves_event_timestamps_and_windows(self):
    from apache_beam.testing.util import assert_that
    from apache_beam.testing.util import equal_to
    from apache_beam.transforms.enrichment import Enrichment
    from apache_beam.transforms.enrichment import EnrichmentSourceHandler
    from apache_beam.transforms.window import FixedWindows
    from apache_beam.transforms.window import TimestampedValue

    class _OutOfOrderBatchedHandler(EnrichmentSourceHandler):
      def __call__(self, request, *args, **kwargs):
        # Return responses in reverse order to verify per-request timestamp
        # matching even when the handler reorders batch results.
        return [(req, beam.Row(tier=f'tier_{req.id}'))
                for req in reversed(request)]

      def batch_elements_kwargs(self):
        return {
            'min_batch_size': 2,
            'max_batch_size': 10,
            'element_size_fn': lambda row: 1 if row.id > 0 else 1,
        }

    inputs = [
        TimestampedValue(beam.Row(id=1), 1700000045.0),
        TimestampedValue(beam.Row(id=2), 1700000055.0),
        TimestampedValue(beam.Row(id=3), 1700000125.0),
    ]

    with TestPipeline() as p:
      enriched = (
          p
          | beam.Create(inputs, reshuffle=False)
          | Enrichment(_OutOfOrderBatchedHandler()))
      with_timestamps = enriched | 'CaptureTimestamps' >> beam.Map(
          lambda row, ts=beam.DoFn.TimestampParam:
          (row.id, row.tier, float(ts)))
      assert_that(
          with_timestamps,
          equal_to([
              (1, 'tier_1', 1700000045.0),
              (2, 'tier_2', 1700000055.0),
              (3, 'tier_3', 1700000125.0),
          ]),
          label='CheckTimestamps',
      )

      windowed_counts = (
          enriched
          | beam.WindowInto(FixedWindows(60))
          | beam.Map(lambda _: ('k', 1))
          | beam.CombinePerKey(sum))
      assert_that(
          windowed_counts,
          equal_to([('k', 2), ('k', 1)]),
          label='CheckFixedWindows',
      )

      pre_windowed = (
          p
          | 'CreatePreWindowed' >> beam.Create(inputs, reshuffle=False)
          | 'PreWindow' >> beam.WindowInto(FixedWindows(60))
          | 'EnrichPreWindowed' >> Enrichment(_OutOfOrderBatchedHandler())
          | 'CapturePreWindowed' >> beam.Map(
              lambda row, ts=beam.DoFn.TimestampParam, w=beam.DoFn.WindowParam:
              (row.id, float(ts), float(w.start), float(w.end))))
      assert_that(
          pre_windowed,
          equal_to([
              (1, 1700000045.0, 1700000040.0, 1700000100.0),
              (2, 1700000055.0, 1700000040.0, 1700000100.0),
              (3, 1700000125.0, 1700000100.0, 1700000160.0),
          ]),
          label='CheckPreWindowed',
      )

  def test_batched_caller_drops_adds_and_merges_keep_batch_metadata(self):
    from apache_beam.testing.util import assert_that
    from apache_beam.testing.util import equal_to
    from apache_beam.transforms.window import GlobalWindow
    from apache_beam.transforms.window import TimestampedValue

    class _DropAddMergeCaller(Caller):
      def __enter__(self):
        pass

      def __exit__(self, exc_type, exc_val, exc_tb):
        return None

      def batch_elements_kwargs(self):
        return {'min_batch_size': 3, 'max_batch_size': 3}

      def __call__(self, requests, *args, **kwargs):
        return [
            (requests[1], 'matched_resp'),
            ('synthetic_key', 'added_resp'),
            'merged_' + '_'.join(str(r.id) for r in requests),
        ]

    inputs = [
        TimestampedValue(beam.Row(id=1), 100.0),
        TimestampedValue(beam.Row(id=2), 200.0),
        TimestampedValue(beam.Row(id=3), 300.0),
    ]
    batch_ts = GlobalWindow().max_timestamp()

    with TestPipeline() as p:
      out = (
          p
          | beam.Create(inputs, reshuffle=False)
          | RequestResponseIO(caller=_DropAddMergeCaller())
          | beam.Map(lambda elem, ts=beam.DoFn.TimestampParam: (elem, ts)))
      assert_that(
          out,
          equal_to([
              ((beam.Row(id=2), 'matched_resp'),
               beam.utils.timestamp.Timestamp(200.0)),
              (('synthetic_key', 'added_resp'), batch_ts),
              ('merged_1_2_3', batch_ts),
          ]),
      )

  def test_reattach_window_metadata_matching_and_fallbacks(self):
    import numpy as np

    from apache_beam.io.requestresponse import FlattenBatch
    from apache_beam.io.requestresponse import _adapt_batching_kwargs
    from apache_beam.io.requestresponse import _reattach_window_metadata
    from apache_beam.io.requestresponse import _WindowedElement
    from apache_beam.transforms.util import BatchElements
    from apache_beam.transforms.window import GlobalWindow
    from apache_beam.utils.timestamp import Timestamp

    batch_ts = GlobalWindow().max_timestamp()
    req1 = beam.Row(id=1)
    req2 = beam.Row(id=2)
    w1 = _WindowedElement(req1, Timestamp(100), (GlobalWindow(), ))
    w2 = _WindowedElement(req2, Timestamp(200), (GlobalWindow(), ))

    # Reconstructed Row objects (different object id, equal value) in reverse.
    reconstructed_responses = [
        (beam.Row(id=2), beam.Row(val='b')),
        (beam.Row(id=1), beam.Row(val='a')),
    ]
    matched = _reattach_window_metadata([w1, w2],
                                        reconstructed_responses,
                                        batch_timestamp=batch_ts)
    self.assertEqual([float(m.timestamp) for m in matched], [200.0, 100.0])

    # Plain non-tuple responses (even when len matches) do NOT guess
    # positionally; they keep the batch's original metadata.
    plain_same_len = _reattach_window_metadata([w1, w2], ['resp1', 'resp2'],
                                               batch_timestamp=batch_ts)
    self.assertEqual([m.timestamp for m in plain_same_len],
                     [batch_ts, batch_ts])

    # 2-field NamedTuple responses must not be mistaken for (request, response)
    # plain 2-tuples and misattributed to another request's timestamp.
    class _ApiResult(typing.NamedTuple):
      status_code: int
      body: str

    w_int1 = _WindowedElement(1, Timestamp(100), (GlobalWindow(), ))
    w_int2 = _WindowedElement(2, Timestamp(200), (GlobalWindow(), ))
    nt_matched = _reattach_window_metadata(
        [w_int1, w_int2],
        [_ApiResult(status_code=2, body='err')],
        batch_timestamp=batch_ts,
    )
    self.assertEqual([m.timestamp for m in nt_matched], [batch_ts])

    # Unmatched tuple after out-of-order match keeps batch metadata.
    mixed_responses = [
        (beam.Row(id=2), 'resp_b'),
        (beam.Row(id=1, normalized=True), 'resp_a'),
    ]
    mixed_matched = _reattach_window_metadata([w1, w2],
                                              mixed_responses,
                                              batch_timestamp=batch_ts)
    self.assertEqual([m.timestamp for m in mixed_matched],
                     [Timestamp(200), batch_ts])

    # 1-to-N fan-out: multiple (request, response) tuples for the same request
    # object retain that request's event-time timestamp.
    fanout = _reattach_window_metadata(
        [w1, w2],
        [(req1, 'm1'), (req1, 'm2'), (req2, 'm3')],
        batch_timestamp=batch_ts,
    )
    self.assertEqual([float(m.timestamp) for m in fanout],
                     [100.0, 100.0, 200.0])

    # 1-to-N fan-out with reconstructed request objects (different id, equal
    # value) also preserves the matched request's event-time timestamp.
    reconstructed_fanout = _reattach_window_metadata(
        [w1, w2],
        [(beam.Row(id=1), 'm1'), (beam.Row(id=1), 'm2'),
         (beam.Row(id=2), 'm3')],
        batch_timestamp=batch_ts,
    )
    self.assertEqual([float(m.timestamp) for m in reconstructed_fanout],
                     [100.0, 100.0, 200.0])

    # 1-to-N fan-out with distinct equal request objects must keep each
    # request's own timestamp rather than stealing the other equal request's
    # timestamp.
    eq_req1 = beam.Row(id=1)
    eq_req2 = beam.Row(id=1)
    eq_w1 = _WindowedElement(eq_req1, Timestamp(100), (GlobalWindow(), ))
    eq_w2 = _WindowedElement(eq_req2, Timestamp(200), (GlobalWindow(), ))
    eq_fanout = _reattach_window_metadata(
        [eq_w1, eq_w2],
        [(eq_req1, 'a'), (eq_req1, 'b'), (eq_req2, 'c')],
        batch_timestamp=batch_ts,
    )
    self.assertEqual([float(m.timestamp) for m in eq_fanout],
                     [100.0, 100.0, 200.0])

    # None response from batched Caller must fail fast with TypeError.
    with self.assertRaises(TypeError):
      _reattach_window_metadata([w1], None, batch_timestamp=batch_ts)

    # Duplicate equal requests with distinct timestamps match in FIFO order.
    dup_a = _WindowedElement(
        beam.Row(id=1), Timestamp(100), (GlobalWindow(), ))
    dup_b = _WindowedElement(
        beam.Row(id=1), Timestamp(250), (GlobalWindow(), ))
    dup_matched = _reattach_window_metadata(
        [dup_a, dup_b],
        [(beam.Row(id=1), 'first'), (beam.Row(id=1), 'second')],
        batch_timestamp=batch_ts,
    )
    self.assertEqual([float(m.timestamp) for m in dup_matched], [100.0, 250.0])

    # Requests containing numpy arrays must not raise ValueError on ==.
    arr_row = beam.Row(vec=np.array([1, 2, 3]))
    w_arr = _WindowedElement(arr_row, Timestamp(150), (GlobalWindow(), ))
    arr_resp = _reattach_window_metadata(
        [w_arr],
        [(beam.Row(vec=np.array([1, 2, 3])), 'ok')],
        batch_timestamp=batch_ts,
    )
    self.assertEqual([m.timestamp for m in arr_resp], [batch_ts])

    # Scalar response fallback: size 1 keeps element timestamp; size > 1 uses
    # batch_timestamp.
    scalar_matched = _reattach_window_metadata([w1],
                                               'single_resp',
                                               batch_timestamp=batch_ts)
    self.assertEqual(float(scalar_matched[0].timestamp), 100.0)
    multi_scalar = _reattach_window_metadata([w1, w2],
                                             'batch_resp',
                                             batch_timestamp=batch_ts)
    self.assertEqual(multi_scalar[0].timestamp, batch_ts)

    # Non-callable key_fn passes through so BatchElements raises ValueError.
    adapted_invalid = _adapt_batching_kwargs({'key_fn': 'user_id'})
    self.assertEqual(adapted_invalid['key_fn'], 'user_id')
    with self.assertRaises(ValueError):
      BatchElements(**adapted_invalid)

    # Callable key_fn and length_fn receive unwrapped request values.
    adapted_valid = _adapt_batching_kwargs({
        'key_fn': lambda r: r.id, 'length_fn': lambda r: r.id * 2
    })
    self.assertEqual(adapted_valid['key_fn'](w2), 2)
    self.assertEqual(adapted_valid['length_fn'](w2), 4)

    self.assertEqual(
        list(FlattenBatch().process(['raw_a', 'raw_b'])), ['raw_a', 'raw_b'])

  def test_batched_caller_stateful_key_fn_preserves_timestamps(self):
    from apache_beam.testing.util import assert_that
    from apache_beam.testing.util import equal_to
    from apache_beam.transforms.enrichment import Enrichment
    from apache_beam.transforms.enrichment import EnrichmentSourceHandler
    from apache_beam.transforms.window import TimestampedValue

    class _StatefulKeyedHandler(EnrichmentSourceHandler):
      def batch_elements_kwargs(self):
        return {
            'min_batch_size': 2,
            'max_batch_size': 4,
            'max_batch_duration_secs': 5,
            'key_fn': lambda row: row.group,
        }

      def __call__(self, requests, *args, **kwargs):
        return [(req, beam.Row(tag=f'{req.group}_{req.id}'))
                for req in reversed(requests)]

    inputs = [
        TimestampedValue(beam.Row(id=1, group='a'), 100.0),
        TimestampedValue(beam.Row(id=2, group='a'), 120.0),
        TimestampedValue(beam.Row(id=3, group='b'), 200.0),
        TimestampedValue(beam.Row(id=4, group='b'), 240.0),
    ]
    with TestPipeline() as p:
      out = (
          p
          | beam.Create(inputs)
          | Enrichment(_StatefulKeyedHandler())
          | beam.Map(
              lambda row, ts=beam.DoFn.TimestampParam:
              (row.id, row.tag, float(ts))))
      assert_that(
          out,
          equal_to([
              (1, 'a_1', 100.0),
              (2, 'a_2', 120.0),
              (3, 'b_3', 200.0),
              (4, 'b_4', 240.0),
          ]),
      )

  def test_unbatched_caller_sliding_windows_invokes_once_per_element(self):
    from apache_beam.metrics import MetricsFilter
    from apache_beam.transforms.window import SlidingWindows
    from apache_beam.transforms.window import TimestampedValue

    class _CountingCaller(Caller[str, str]):
      def __enter__(self):
        pass

      def __exit__(self, exc_type, exc_val, exc_tb):
        return None

      def __call__(self, request: str, *args, **kwargs) -> str:
        return f'ack:{request}'

    with TestPipeline() as p:
      _ = (
          p
          | beam.Create([
              TimestampedValue('a', 15.0),
              TimestampedValue('b', 25.0),
          ],
                        reshuffle=False)
          | beam.WindowInto(SlidingWindows(size=60, period=10))
          | RequestResponseIO(caller=_CountingCaller()))
    res = p.result
    req_counters = res.metrics().query(
        MetricsFilter().with_name('requests'))['counters']
    self.assertEqual(sum(c.committed for c in req_counters), 2)


if __name__ == '__main__':
  unittest.main()
