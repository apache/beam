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

import collections
import logging
import unittest
from typing import Any

import apache_beam as beam
from apache_beam.coders import coders
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import error_handling
from apache_beam.transforms.core import DeadLetter

# pylint: disable=ungrouped-imports
try:
  from apache_beam.io.requestresponse import Cache
  from apache_beam.io.requestresponse import Caller
  from apache_beam.io.requestresponse import NoOpsRepeater
  from apache_beam.io.requestresponse import RequestResponseIO
  from apache_beam.io.requestresponse import UserCodeTimeoutException
  from apache_beam.transforms.enrichment import Enrichment
  from apache_beam.transforms.enrichment import EnrichmentSourceHandler
  from apache_beam.transforms.enrichment import cross_join
except ImportError:
  raise unittest.SkipTest('RequestResponseIO dependencies are not installed.')

_MalformedPair = collections.namedtuple('_MalformedPair', ['a', 'b'])


class _StaticDictHandler(EnrichmentSourceHandler[beam.Row, beam.Row]):
  def __init__(self, data: dict, key_field: str = 'id', timeout_keys=()):
    self._data = data
    self._key_field = key_field
    self._timeout_keys = set(timeout_keys)

  def __call__(self, request: beam.Row, *args, **kwargs):
    key = request._asdict()[self._key_field]
    if key in self._timeout_keys:
      raise UserCodeTimeoutException(f'Simulated RPC timeout for key={key}')
    matched = self._data.get(key)
    if matched is None:
      return request, beam.Row()
    return request, beam.Row(**matched)


class _BatchedDictCaller(Caller):
  """A batched Caller that fails batches containing any key in fail_keys."""
  def __init__(self, data: dict, fail_keys=(), batch_size: int = 2):
    self._data = data
    self._fail_keys = set(fail_keys)
    self._batch_size = batch_size

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._batch_size,
        'max_batch_size': self._batch_size,
    }

  def __call__(self, requests: list[beam.Row], *args, **kwargs):
    for req in requests:
      if req.id in self._fail_keys:
        raise UserCodeTimeoutException(
            f'Simulated batch timeout for id={req.id}')
    return [(req, beam.Row(**self._data.get(req.id, {}))) for req in requests]


class _InMemoryCache(Cache):
  """Simple in-memory Cache implementation for unit testing."""
  def __init__(self, pre_populated: dict):
    self._pre_populated = dict(pre_populated)
    self._request_coder = coders.StrUtf8Coder()
    self._source_caller = None

  def get_read(self):
    pre_populated = self._pre_populated
    return 'ReadCache' >> beam.Map(lambda req: (req, pre_populated.get(req.id)))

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


class TestEnrichmentTransform(unittest.TestCase):
  def test_cross_join(self):
    left = {'id': 1, 'key': 'city'}
    right = {'id': 1, 'value': 'durham'}
    expected = beam.Row(id=1, key='city', value='durham')
    output = cross_join(left, right)
    self.assertEqual(expected, output)

  def test_exception_handling_routes_rpc_failures(self):
    handler = _StaticDictHandler(
        {1: {
            'value': 'durham', 'cost': 9.5
        }},
        timeout_keys={2},
    )
    inputs = [beam.Row(id=1), beam.Row(id=2)]
    with beam.Pipeline() as p:
      result = (
          p
          | beam.Create(inputs)
          | Enrichment(
              handler,
              repeater=NoOpsRepeater(),
          ).with_exception_handling('good', 'failed_enrichment'))
      assert_that(
          result['good'] | beam.Map(lambda r: r._asdict()),
          equal_to([{
              'id': 1, 'value': 'durham', 'cost': 9.5
          }]),
          label='CheckGood',
      )
      assert_that(
          result['failed_enrichment'] | beam.Map(lambda x: x[0]._asdict()),
          equal_to([{
              'id': 2
          }]),
          label='CheckDLQ',
      )

  def test_exception_handling_routes_join_failures(self):
    def _failing_join(left, right):
      if left.get('id') == 1:
        raise RuntimeError('join failure')
      return cross_join(left, right)

    handler = _StaticDictHandler({1: {'value': 'ok'}, 2: {'value': 'ok'}})
    with beam.Pipeline() as p:
      res = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2)])
          | Enrichment(
              handler,
              join_fn=_failing_join,
          ).with_exception_handling(main_tag='good', dead_letter_tag='errors'))
      assert_that(
          res['good'] | beam.Map(lambda r: r._asdict()),
          equal_to([{
              'id': 2, 'value': 'ok'
          }]),
          label='CheckGoodJoin',
      )
      assert_that(
          res['errors'] | beam.Map(lambda x: x[0]._asdict()),
          equal_to([{
              'id': 1
          }]),
          label='CheckJoinDLQ',
      )

  def test_exception_handling_default_tags_and_unpacking(self):
    from apache_beam.typehints import typehints
    handler = _StaticDictHandler(
        {1: {
            'value': 'durham'
        }},
        timeout_keys={2},
    )
    with beam.Pipeline() as p:
      res = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2)])
          | Enrichment(
              handler,
              repeater=NoOpsRepeater(),
          ).with_exception_handling())
      good, bad = res
      self.assertIs(good, res.good)
      self.assertIs(bad, res.bad)
      self.assertEqual(good.element_type, typehints.Any)
      self.assertEqual(bad.element_type, DeadLetter[typehints.Any])
      assert_that(
          good | beam.Map(lambda r: r._asdict()),
          equal_to([{
              'id': 1, 'value': 'durham'
          }]),
          label='CheckDefaultGood',
      )
      assert_that(
          bad | beam.Map(lambda x: x[0]._asdict()),
          equal_to([{
              'id': 2
          }]),
          label='CheckDefaultBad',
      )

  def test_request_response_io_with_exception_handling_direct(self):
    handler = _StaticDictHandler(
        {1: {
            'value': 'durham'
        }},
        timeout_keys={2},
    )
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2)])
          | RequestResponseIO(
              caller=handler,
              repeater=NoOpsRepeater(),
          ).with_exception_handling())
      assert_that(
          good | beam.Map(lambda pair: (pair[0].id, pair[1]._asdict())),
          equal_to([(1, {
              'value': 'durham'
          })]),
          label='CheckRRIOGood',
      )
      assert_that(
          bad | beam.Map(lambda err: err[0]._asdict()),
          equal_to([{
              'id': 2
          }]),
          label='CheckRRIOBad',
      )

  def test_request_response_io_batched_flatten_batch_errors(self):
    caller = _BatchedDictCaller(
        data={},
        fail_keys={1, 2},
        batch_size=2,
    )
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2)])
          | RequestResponseIO(
              caller=caller,
              repeater=NoOpsRepeater(),
          ).with_exception_handling())
      assert_that(good, equal_to([]), label='CheckBatchedGood')
      assert_that(
          bad | beam.Map(lambda err: err[0]._asdict()),
          equal_to([{
              'id': 1
          }, {
              'id': 2
          }]),
          label='CheckBatchedFlattenedBad',
      )

  def test_with_exception_handling_and_cache(self):
    handler = _StaticDictHandler(
        {2: {
            'value': 'live'
        }},
        timeout_keys={1, 3},
    )
    cache = _InMemoryCache(
        pre_populated={1: beam.Row(value='cached')},
    )
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
          | RequestResponseIO(
              caller=handler,
              repeater=NoOpsRepeater(),
              cache=cache,
          ).with_exception_handling())
      assert_that(
          good | beam.Map(lambda pair: (pair[0].id, pair[1]._asdict())),
          equal_to([
              (1, {
                  'value': 'cached'
              }),
              (2, {
                  'value': 'live'
              }),
          ]),
          label='CheckCachedGood',
      )
      assert_that(
          bad | beam.Map(lambda err: err[0]._asdict()),
          equal_to([{
              'id': 3
          }]),
          label='CheckCachedBad',
      )

  def test_with_exception_handling_exc_class(self):
    class _SelectiveFailJoin:
      def __call__(self, left, right):
        if left.get('id') == 2:
          raise KeyError('caught key error')
        if left.get('id') == 3:
          raise TypeError('uncaught type error')
        return cross_join(left, right)

    handler = _StaticDictHandler({1: {'value': 'ok'}, 2: {'value': 'ok'}})
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2)])
          | Enrichment(
              handler,
              join_fn=_SelectiveFailJoin(),
              repeater=NoOpsRepeater(),
          ).with_exception_handling(exc_class=KeyError))
      assert_that(
          good | beam.Map(lambda r: r._asdict()),
          equal_to([{
              'id': 1, 'value': 'ok'
          }]),
          label='CheckExcClassGood',
      )
      assert_that(
          bad | beam.Map(lambda err: err[0]._asdict()),
          equal_to([{
              'id': 2
          }]),
          label='CheckExcClassBad',
      )

    with self.assertRaisesRegex(Exception, 'uncaught type error'):
      with beam.Pipeline() as p:
        _ = (
            p
            | beam.Create([beam.Row(id=3)])
            | Enrichment(
                handler,
                join_fn=_SelectiveFailJoin(),
                repeater=NoOpsRepeater(),
            ).with_exception_handling(exc_class=KeyError))

  def test_with_exception_handling_error_handler(self):
    def _failing_join(left, right):
      if left.get('id') == 3:
        raise RuntimeError('join failure for id=3')
      return cross_join(left, right)

    handler = _StaticDictHandler(
        {
            1: {
                'value': 'ok'
            }, 3: {
                'value': 'will_fail_join'
            }
        },
        timeout_keys={2},
    )
    with beam.Pipeline() as p:
      with error_handling.CollectingErrorHandler() as eh:
        good = (
            p
            | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
            | Enrichment(
                handler,
                join_fn=_failing_join,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(error_handler=eh))
      errors = eh.output()
      assert_that(
          good | beam.Map(lambda r: r._asdict()),
          equal_to([{
              'id': 1, 'value': 'ok'
          }]),
          label='CheckErrorHandlerGood',
      )
      assert_that(
          errors | beam.Map(lambda err: err[0]._asdict()),
          equal_to([{
              'id': 2
          }, {
              'id': 3
          }]),
          label='CheckErrorHandlerDLQ',
      )

  def test_with_exception_handling_threshold(self):
    def _failing_join(left, right):
      if left.get('id') in (2, 3):
        raise RuntimeError('join failure')
      return cross_join(left, right)

    # 2/3 fail in join (> 50%) trips threshold=0.5 forwarded to the join ParDo.
    handler = _StaticDictHandler({
        1: {
            'value': 'v1'
        }, 2: {
            'value': 'v2'
        }, 3: {
            'value': 'v3'
        }
    })
    with self.assertRaisesRegex(Exception, 'exceeded threshold'):
      with beam.Pipeline() as p:
        _ = (
            p
            | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
            | Enrichment(
                handler,
                join_fn=_failing_join,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(threshold=0.5))

    # 2/3 fail in lookup (> 50%) trips threshold=0.5 forwarded to RRIO.
    lookup_fail_handler = _StaticDictHandler(
        {1: {
            'value': 'v1'
        }},
        timeout_keys={2, 3},
    )
    with self.assertRaisesRegex(Exception, 'exceeded threshold'):
      with beam.Pipeline() as p:
        _ = (
            p
            | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
            | Enrichment(
                lookup_fail_handler,
                repeater=NoOpsRepeater(),
            ).with_exception_handling(threshold=0.5))

    # 1/3 fail in lookup (<= 50%) succeeds.
    below_threshold_handler = _StaticDictHandler(
        {
            2: {
                'value': 'v2'
            }, 3: {
                'value': 'v3'
            }
        },
        timeout_keys={1},
    )
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
          | Enrichment(
              below_threshold_handler,
              repeater=NoOpsRepeater(),
          ).with_exception_handling(threshold=0.5))
      assert_that(
          good | beam.Map(lambda r: r.id),
          equal_to([2, 3]),
          label='CheckBelowThresholdGood',
      )
      assert_that(
          bad | beam.Map(lambda err: err[0].id),
          equal_to([1]),
          label='CheckBelowThresholdBad',
      )

  def test_with_exception_handling_custom_types_tuple_requests(self):
    class _TupleHandler(EnrichmentSourceHandler):
      def __call__(self, request, *args, **kwargs):
        if request[0] == 2:
          raise UserCodeTimeoutException('rpc timeout')
        return request, {'v': request[1].upper()}

    def _tuple_join(left, right):
      if left[0] == 3:
        raise RuntimeError('join failure')
      return (left[0], left[1], right['v'])

    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([(1, 'a'), (2, 'b'), (3, 'c')])
          | Enrichment(
              _TupleHandler(),
              join_fn=_tuple_join,
              repeater=NoOpsRepeater(),
              use_custom_types=True,
          ).with_exception_handling())
      assert_that(good, equal_to([(1, 'a', 'A')]), label='CheckTupleGood')
      assert_that(
          bad | beam.Map(lambda err: err[0]),
          equal_to([(2, 'b'), (3, 'c')]),
          label='CheckTupleBad',
      )

  def test_with_exception_handling_malformed_handler_return(self):
    class _MalformedHandler(EnrichmentSourceHandler):
      def __call__(self, request, *args, **kwargs):
        if request.id == 1:
          return None
        if request.id == 2:
          return ()
        return _MalformedPair(10, 'raw')

    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
          | Enrichment(
              _MalformedHandler(),
              repeater=NoOpsRepeater(),
          ).with_exception_handling())
      assert_that(good, equal_to([]), label='CheckMalformedGood')
      assert_that(
          bad | beam.Map(lambda err: err[0]),
          equal_to([None, (), _MalformedPair(10, 'raw')]),
          label='CheckMalformedBad',
      )

  def test_with_exception_handling_enrichment_batched_and_join_errors(self):
    class _KeyedBatchedHandler(EnrichmentSourceHandler[beam.Row, beam.Row]):
      def batch_elements_kwargs(self):
        return {
            'min_batch_size': 2,
            'max_batch_size': 2,
            'key_fn': lambda r: 'fail' if r.id in (1, 2) else 'ok',
        }

      def __call__(self, requests, *args, **kwargs):
        if any(r.id in (1, 2) for r in requests):
          raise UserCodeTimeoutException('batch rpc timeout')
        return [(r, beam.Row(val=f'v{r.id}')) for r in requests]

    def _join_with_error(left, right):
      if left['id'] == 4:
        raise RuntimeError('join failed')
      return cross_join(left, right)

    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([
              beam.Row(id=1),
              beam.Row(id=2),
              beam.Row(id=3),
              beam.Row(id=4),
          ])
          | Enrichment(
              _KeyedBatchedHandler(),
              join_fn=_join_with_error,
              repeater=NoOpsRepeater(),
          ).with_exception_handling().with_output_types(beam.Row))
      self.assertEqual(good.element_type, beam.Row)
      self.assertEqual(bad.element_type, DeadLetter[Any])
      assert_that(
          good | beam.Map(lambda r: r._asdict()),
          equal_to([{
              'id': 3, 'val': 'v3'
          }]),
          label='CheckEnrichBatchedGood',
      )
      assert_that(
          bad | beam.Map(lambda err: (err[0].id, err[1][0])),
          equal_to([
              (1, UserCodeTimeoutException),
              (2, UserCodeTimeoutException),
              (4, RuntimeError),
          ]),
          label='CheckEnrichBatchedBad',
      )

  def test_with_exception_handling_enrichment_with_cache(self):
    handler = _StaticDictHandler({2: {'value': 'live'}}, timeout_keys={1, 3})
    cache = _InMemoryCache(pre_populated={1: beam.Row(value='cached')})
    enrich = Enrichment(
        handler, repeater=NoOpsRepeater()).with_exception_handling()
    enrich._cache = cache
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([beam.Row(id=1), beam.Row(id=2), beam.Row(id=3)])
          | enrich)
      assert_that(
          good | beam.Map(lambda r: r._asdict()),
          equal_to([
              {
                  'id': 1, 'value': 'cached'
              },
              {
                  'id': 2, 'value': 'live'
              },
          ]),
          label='CheckEnrichCacheGood',
      )
      assert_that(
          bad | beam.Map(lambda err: (err[0].id, err[1][0])),
          equal_to([(3, UserCodeTimeoutException)]),
          label='CheckEnrichCacheBad',
      )

  def test_with_exception_handling_distinct_tags_required(self):
    handler = _StaticDictHandler({1: {'value': 'ok'}})
    with self.assertRaisesRegex(ValueError, 'must be distinct'):
      with beam.Pipeline() as p:
        _ = (
            p
            | beam.Create([beam.Row(id=1)])
            | Enrichment(handler,
                         repeater=NoOpsRepeater()).with_exception_handling(
                             main_tag='bad'))

  def test_with_exception_handling_enrichment_with_cache_and_batching(self):
    class _CachedBatchedHandler(EnrichmentSourceHandler[beam.Row, beam.Row]):
      def batch_elements_kwargs(self):
        return {
            'min_batch_size': 2,
            'max_batch_size': 2,
            'key_fn': lambda r: 'fail' if r.id in (4, 5) else 'ok',
        }

      def get_cache_key(self, request):
        return str(request.id)

      def __call__(self, requests, *args, **kwargs):
        if any(r.id in (4, 5) for r in requests):
          raise UserCodeTimeoutException('batch timed out')
        return [(r, beam.Row(value=f'live_{r.id}')) for r in requests]

    cache = _InMemoryCache(pre_populated={1: beam.Row(value='cached')})
    enrich = Enrichment(
        _CachedBatchedHandler(),
        repeater=NoOpsRepeater()).with_exception_handling()
    enrich._cache = cache
    with beam.Pipeline() as p:
      good, bad = (
          p
          | beam.Create([
              beam.Row(id=1),
              beam.Row(id=2),
              beam.Row(id=3),
              beam.Row(id=4),
              beam.Row(id=5),
          ])
          | enrich)
      self.assertEqual(bad.element_type, DeadLetter[Any])
      assert_that(
          good | beam.Map(lambda r: r._asdict()),
          equal_to([
              {
                  'id': 1, 'value': 'cached'
              },
              {
                  'id': 2, 'value': 'live_2'
              },
              {
                  'id': 3, 'value': 'live_3'
              },
          ]),
          label='CheckEnrichCacheBatchGood',
      )
      assert_that(
          bad | beam.Map(lambda err: (err[0].id, err[1][0])),
          equal_to([
              (4, UserCodeTimeoutException),
              (5, UserCodeTimeoutException),
          ]),
          label='CheckEnrichCacheBatchBad',
      )


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
