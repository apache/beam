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

import asyncio
import copy
import logging
import math
import multiprocessing
import os
import random
import tempfile
import time
import unittest
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError
from threading import Event
from threading import Lock

from parameterized import parameterized_class

import apache_beam as beam
import apache_beam.transforms.async_dofn as async_lib
from apache_beam.transforms.window import GlobalWindows
from apache_beam.transforms.window import IntervalWindow


class BasicDofn(beam.DoFn):
  def __init__(self, sleep_time=0):
    self.processed = 0
    self.sleep_time = sleep_time
    self.lock = Lock()

  def process(self, element):
    logging.info('start processing element %s', element)
    time.sleep(self.sleep_time)
    self.lock.acquire()
    self.processed += 1
    self.lock.release()
    logging.info('finish processing element %s', element)
    yield element

  def getProcessed(self):
    self.lock.acquire()
    result = self.processed
    self.lock.release()
    return result


# Used for testing multiple elements produced by a single input element.
class MultiElementDoFn(beam.DoFn):
  def finish_bundle(self):
    yield ('key', 'bundle end')

  def process(self, element):
    yield element
    yield element


class FakeBagState:
  def __init__(self, items):
    self.items = items
    # Normally SE would have a lock on the BT row protecting this from multiple
    # updates. Here without SE we must lock ourselves.
    self.lock = Lock()

  def add(self, item):
    with self.lock:
      self.items.append(item)

  def clear(self):
    with self.lock:
      self.items = []

  def read(self):
    with self.lock:
      return self.items.copy()


class FakeTimer:
  def __init__(self, time):
    self.time = time

  def set(self, time):
    self.time = time


class FakeEncodedBagState(FakeBagState):
  def __init__(self, items, coder):
    super().__init__([coder.encode(item) for item in items])
    self.coder = coder

  def add(self, item):
    super().add(self.coder.encode(item))

  def read(self):
    return [self.coder.decode(item) for item in super().read()]


class FileWritingDoFn(beam.DoFn):
  def __init__(self, directory):
    self.directory = directory

  def setup(self):
    self.file = open(os.path.join(self.directory, 'output.txt'), 'w')

  def process(self, element):
    deadline = time.monotonic() + 0.2
    closed_marker = os.path.join(self.directory, 'closed')
    while not os.path.exists(closed_marker) and time.monotonic() < deadline:
      time.sleep(0.01)
    self.file.write(element[1])

  def teardown(self):
    self.file.close()
    with open(os.path.join(self.directory, 'closed'), 'w'):
      pass


class AsyncFileWritingDoFn(FileWritingDoFn):
  async def process(self, element):
    deadline = time.monotonic() + 0.2
    closed_marker = os.path.join(self.directory, 'closed')
    while not os.path.exists(closed_marker) and time.monotonic() < deadline:
      await asyncio.sleep(0.01)
    self.file.write(element[1])


@parameterized_class([{'use_asyncio': True}, {'use_asyncio': False}])
class AsyncTeardownTest(unittest.TestCase):
  def setUp(self):
    async_lib.AsyncWrapper.reset_state()

  def tearDown(self):
    async_lib.AsyncWrapper.reset_state()

  def test_runner_teardown_preserves_active_resource(self):
    with tempfile.TemporaryDirectory() as directory:
      dofn = (
          AsyncFileWritingDoFn(directory)
          if self.use_asyncio else FileWritingDoFn(directory))
      wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
      pipeline = beam.Pipeline(runner='DirectRunner')
      pipeline | beam.Create([('orders', 'order-123')]) | beam.ParDo(wrapper)
      result = pipeline.run()
      result.wait_until_finish()

      for _, future in async_lib.AsyncWrapper._processing_elements[
          wrapper._uuid].values():
        future.result(timeout=5)
      with open(os.path.join(directory, 'output.txt')) as output:
        self.assertEqual(output.read(), 'order-123')

  def test_teardown_without_setup_tears_down_wrapped_dofn(self):
    class TrackingDoFn(beam.DoFn):
      def __init__(self):
        self.closed = False

      def teardown(self):
        self.closed = True

    dofn = TrackingDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    wrapper.teardown()
    self.assertTrue(dofn.closed)

  def test_teardown_does_not_wait_for_other_instance(self):
    class BlockingDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.release = Event()

      def process(self, element):
        self.started.set()
        if not self.release.wait(timeout=5):
          raise TimeoutError('background work was not released')
        return element

    class AsyncBlockingDoFn(BlockingDoFn):
      async def process(self, element):
        self.started.set()
        if not await asyncio.to_thread(self.release.wait, 5):
          raise TimeoutError('background work was not released')
        return element

    dofn_type = AsyncBlockingDoFn if self.use_asyncio else BlockingDoFn
    wrapper = async_lib.AsyncWrapper(
        dofn_type(), parallelism=2, use_asyncio=self.use_asyncio)
    other = copy.copy(wrapper)
    other._sync_fn = dofn_type()
    wrapper.setup()
    other.setup()
    wrapper.schedule_item(('first', 1))
    other.schedule_item(('other', 2))
    self.assertTrue(wrapper._sync_fn.started.wait(timeout=5))
    self.assertTrue(other._sync_fn.started.wait(timeout=5))
    try:
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        wrapper._sync_fn.release.set()
        teardown.result(timeout=3)
        self.assertFalse(other._sync_fn.release.is_set())
    finally:
      wrapper._sync_fn.release.set()
      other._sync_fn.release.set()
      for _, future in async_lib.AsyncWrapper._processing_elements[
          wrapper._uuid].values():
        future.result(timeout=5)

  def test_asyncio_teardown_waits_for_cancelled_coroutine_cleanup(self):
    if not self.use_asyncio:
      self.skipTest('coroutine cancellation only applies to asyncio')

    class CancelledDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.cleaning_up = Event()
        self.cleanup_finished = Event()
        self.release = Event()
        self.closed = False
        self.closed_during_cleanup = False

      async def process(self, element):
        if element[1] == 'keep':
          return element
        self.started.set()
        try:
          await asyncio.sleep(60)
        finally:
          self.cleaning_up.set()
          await asyncio.to_thread(self.release.wait, 5)
          self.closed_during_cleanup = self.closed
          self.cleanup_finished.set()

      def teardown(self):
        self.closed = True

    dofn = CancelledDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=True)
    wrapper.setup()
    wrapper.schedule_item(('orders', 'cancel'))
    self.assertTrue(dofn.started.wait(timeout=5))
    wrapper.commit_finished_items(
        FakeBagState([('orders', 'keep')]), FakeTimer(0))
    self.assertTrue(dofn.cleaning_up.wait(timeout=5))
    try:
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release.set()
        teardown.result(timeout=3)
      self.assertFalse(dofn.closed_during_cleanup)
      self.assertTrue(dofn.closed)
    finally:
      dofn.release.set()
      self.assertTrue(dofn.cleanup_finished.wait(timeout=5))

  def test_asyncio_teardown_with_cancelled_queued_work(self):
    if not self.use_asyncio:
      self.skipTest('coroutine cancellation only applies to asyncio')

    class QueuedDoFn(beam.DoFn):
      def setup(self):
        self.closed = False
        self.closed_during_process = False
        self.closed_during_cleanup = False

      async def process(self, element):
        self.closed_during_process = self.closed
        try:
          await asyncio.sleep(0)
        finally:
          self.closed_during_cleanup = self.closed
        return element

      def teardown(self):
        self.closed = True

    dofn = QueuedDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=True)
    wrapper.setup()
    loop_blocked = Event()
    release_loop = Event()

    def block_loop():
      loop_blocked.set()
      release_loop.wait(timeout=5)

    async_lib.AsyncWrapper._event_loop.call_soon_threadsafe(block_loop)
    self.assertTrue(loop_blocked.wait(timeout=5))
    try:
      wrapper.schedule_item(('orders', 'queued'))
      future = next(
          iter(
              async_lib.AsyncWrapper._processing_elements[
                  wrapper._uuid].values()))[1]
      self.assertTrue(future.cancel())
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        release_loop.set()
        teardown.result(timeout=3)
      self.assertFalse(dofn.closed_during_process)
      self.assertFalse(dofn.closed_during_cleanup)
      self.assertTrue(dofn.closed)
    finally:
      release_loop.set()
      asyncio.run_coroutine_threadsafe(
          asyncio.sleep(0),
          async_lib.AsyncWrapper._event_loop).result(timeout=5)

  def test_asyncio_teardown_waits_for_queued_work(self):
    if not self.use_asyncio:
      self.skipTest('queued asyncio work ordering only applies to asyncio')

    class QueuedDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.release_process = Event()
        self.closed = False
        self.processed = False
        self.closed_during_process = False

      async def process(self, element):
        self.started.set()
        await asyncio.to_thread(self.release_process.wait, 5)
        self.processed = True
        self.closed_during_process = self.closed
        return element

      def teardown(self):
        self.closed = True

    dofn = QueuedDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=True)
    wrapper.setup()
    loop_blocked = Event()
    release_loop = Event()

    def block_loop():
      loop_blocked.set()
      release_loop.wait(timeout=5)

    async_lib.AsyncWrapper._event_loop.call_soon_threadsafe(block_loop)
    self.assertTrue(loop_blocked.wait(timeout=5))
    try:
      wrapper.schedule_item(('orders', 'queued'))
      self.assertEqual(wrapper._pending_async_tasks, set())
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        release_loop.set()
        self.assertTrue(dofn.started.wait(timeout=5))
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release_process.set()
        teardown.result(timeout=3)
      self.assertTrue(dofn.processed)
      self.assertFalse(dofn.closed_during_process)
      self.assertTrue(dofn.closed)
    finally:
      release_loop.set()
      dofn.release_process.set()
      if async_lib.AsyncWrapper._event_loop is not None:
        asyncio.run_coroutine_threadsafe(
            asyncio.sleep(0),
            async_lib.AsyncWrapper._event_loop).result(timeout=5)

  def test_teardown_does_not_wait_to_dequeue_cancelled_work(self):
    if self.use_asyncio:
      self.skipTest('queued threadpool cancellation only applies to threads')

    class BlockingDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.release = Event()

      def process(self, element):
        self.started.set()
        self.release.wait(timeout=5)
        return element

    class TrackingDoFn(BasicDofn):
      def setup(self):
        self.closed = False

      def teardown(self):
        self.closed = True

    dofn = TrackingDoFn()
    wrapper = async_lib.AsyncWrapper(dofn)
    other = copy.copy(wrapper)
    other._sync_fn = BlockingDoFn()
    wrapper.setup()
    other.setup()
    other.schedule_item(('orders', 'busy'))
    self.assertTrue(other._sync_fn.started.wait(timeout=5))
    wrapper.schedule_item(('orders', 'queued'))
    try:
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        other.commit_finished_items(
            FakeBagState([('orders', 'busy')]), FakeTimer(0))
        teardown.result(timeout=3)
        self.assertFalse(other._sync_fn.release.is_set())
      self.assertTrue(dofn.closed)
    finally:
      other._sync_fn.release.set()
      other.teardown()

  def test_teardown_ignores_background_exception_and_closes_wrapped_dofn(self):
    class FailingDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.release = Event()
        self.closed = False

      def process(self, element):
        self.started.set()
        self.release.wait(timeout=5)
        raise RuntimeError('boom')

      def teardown(self):
        self.closed = True

    class AsyncFailingDoFn(FailingDoFn):
      async def process(self, element):
        self.started.set()
        await asyncio.to_thread(self.release.wait, 5)
        raise RuntimeError('boom')

    dofn = AsyncFailingDoFn() if self.use_asyncio else FailingDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    wrapper.setup()
    wrapper.schedule_item(('orders', 'fail'))
    self.assertTrue(dofn.started.wait(timeout=5))
    try:
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release.set()
        teardown.result(timeout=3)
      self.assertTrue(dofn.closed)
    finally:
      dofn.release.set()

  def test_threadpool_teardown_waits_for_running_evicted_future(self):
    if self.use_asyncio:
      self.skipTest('evicted running future test only applies to threadpool')

    class RunningDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.release = Event()
        self.closed = False
        self.closed_while_running = False

      def process(self, element):
        if element[1] == 'keep':
          return element
        self.started.set()
        self.release.wait(timeout=5)
        self.closed_while_running = self.closed
        return element

      def teardown(self):
        self.closed = True

    dofn = RunningDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, parallelism=2, use_asyncio=False)
    wrapper.setup()
    wrapper.schedule_item(('orders', 'running'))
    self.assertTrue(dofn.started.wait(timeout=5))
    # Evict the running future from _processing_elements via commit_finished_items.
    wrapper.commit_finished_items(
        FakeBagState([('orders', 'keep')]), FakeTimer(0))
    try:
      with ThreadPoolExecutor(max_workers=1) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release.set()
        teardown.result(timeout=3)
      self.assertFalse(dofn.closed_while_running)
      self.assertTrue(dofn.closed)
    finally:
      dofn.release.set()

  def test_asyncio_teardown_handles_concurrent_reset_state(self):
    if not self.use_asyncio:
      self.skipTest('event loop reset only applies to asyncio')

    class SlowAsyncDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.cleaning_up = Event()
        self.release = Event()
        self.closed = False
        self.closed_during_cleanup = False

      async def process(self, element):
        self.started.set()
        try:
          await asyncio.sleep(60)
        finally:
          self.cleaning_up.set()
          await asyncio.to_thread(self.release.wait, 5)
          self.closed_during_cleanup = self.closed
        return element

      def teardown(self):
        self.closed = True

    dofn = SlowAsyncDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=True)
    wrapper.setup()
    wrapper.schedule_item(('orders', 'slow'))
    self.assertTrue(dofn.started.wait(timeout=5))
    try:
      with ThreadPoolExecutor(max_workers=2) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        reset = executor.submit(async_lib.AsyncWrapper.reset_state)
        self.assertTrue(dofn.cleaning_up.wait(timeout=5))
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release.set()
        teardown.result(timeout=5)
        reset.result(timeout=5)
      self.assertFalse(dofn.closed_during_cleanup)
      self.assertTrue(dofn.closed)
    finally:
      dofn.release.set()

  def test_asyncio_teardown_after_reset_waits_for_owning_loop(self):
    if not self.use_asyncio:
      self.skipTest('event loop reset only applies to asyncio')

    class DrainingAsyncDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.cleaning_up = Event()
        self.release = Event()
        self.closed = False
        self.closed_during_cleanup = False

      async def process(self, element):
        self.started.set()
        try:
          await asyncio.sleep(60)
        finally:
          self.cleaning_up.set()
          await asyncio.to_thread(self.release.wait, 5)
          self.closed_during_cleanup = self.closed
        return element

      def teardown(self):
        self.closed = True

    dofn = DrainingAsyncDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=True)
    wrapper.setup()
    wrapper.schedule_item(('orders', 'draining'))
    self.assertTrue(dofn.started.wait(timeout=5))
    other = async_lib.AsyncWrapper(BasicDofn(), use_asyncio=True)
    try:
      with ThreadPoolExecutor(max_workers=2) as executor:
        reset = executor.submit(async_lib.AsyncWrapper.reset_state)
        self.assertTrue(dofn.cleaning_up.wait(timeout=5))
        # Starting a new loop via another wrapper's setup() must not divert
        # wrapper.teardown() onto the new loop while its owning loop drains.
        other.setup()
        self.assertIsNotNone(async_lib.AsyncWrapper._event_loop)
        self.assertIsNot(
            async_lib.AsyncWrapper._event_loop, wrapper._owning_event_loop)
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release.set()
        teardown.result(timeout=5)
        reset.result(timeout=5)
      self.assertFalse(dofn.closed_during_cleanup)
      self.assertTrue(dofn.closed)
    finally:
      dofn.release.set()
      other.teardown()

  def test_asyncio_teardown_waits_for_default_executor_on_reset(self):
    if not self.use_asyncio:
      self.skipTest('default executor shutdown only applies to asyncio')

    class ExecutorAsyncDoFn(beam.DoFn):
      def setup(self):
        self.started = Event()
        self.release = Event()
        self.task_cancelled = Event()
        self.closed = False
        self.closed_during_work = False

      def _blocking_work(self):
        self.started.set()
        self.release.wait(timeout=5)
        self.closed_during_work = self.closed

      async def process(self, element):
        try:
          await asyncio.to_thread(self._blocking_work)
        except asyncio.CancelledError:
          self.task_cancelled.set()
          raise
        return element

      def teardown(self):
        self.closed = True

    dofn = ExecutorAsyncDoFn()
    wrapper = async_lib.AsyncWrapper(dofn, use_asyncio=True)
    wrapper.setup()
    wrapper.schedule_item(('orders', 'executor'))
    self.assertTrue(dofn.started.wait(timeout=5))
    try:
      with ThreadPoolExecutor(max_workers=2) as executor:
        teardown = executor.submit(wrapper.teardown)
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        reset = executor.submit(async_lib.AsyncWrapper.reset_state)
        self.assertTrue(dofn.task_cancelled.wait(timeout=5))
        with self.assertRaises(TimeoutError):
          teardown.result(timeout=0.05)
        dofn.release.set()
        teardown.result(timeout=5)
        reset.result(timeout=5)
      self.assertFalse(dofn.closed_during_work)
      self.assertTrue(dofn.closed)
    finally:
      dofn.release.set()


@parameterized_class([
    {
        "use_asyncio": True
    },
    {
        "use_asyncio": False
    },
])
class AsyncTest(unittest.TestCase):
  def setUp(self):
    super().setUp()
    async_lib.AsyncWrapper.reset_state()

  def wait_for_empty(self, async_dofn, timeout=10):
    count = 0
    increment = 1
    while not async_dofn.is_empty():
      time.sleep(1)
      count += increment
      if count > timeout:
        raise TimeoutError('Timed out waiting for async dofn to be empty')
    # Usually we are waiting for an item to be ready to output not just no
    # longer in the queue. These are not the same atomic operation. Sleep a bit
    # to make sure the item is also ready to output.
    time.sleep(1)

  def check_output(self, result, expected_output):
    output = []
    for x in result:
      output.append(x)
    # Ordering is not guaranteed so sort both lists before comparing.
    output.sort()
    expected_output.sort()
    self.assertEqual(output, expected_output)

  def check_items_in_buffer(self, async_dofn, expected_count):
    self.assertEqual(
        async_lib.AsyncWrapper._items_in_buffer[async_dofn._uuid],
        expected_count,
    )

  def test_custom_id_fn(self):
    class CustomIdObject:
      def __init__(self, element_id, value):
        self.element_id = element_id
        self.value = value

      def __hash__(self):
        return hash(self.element_id)

      def __eq__(self, other):
        return self.element_id == other.element_id

    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(
        dofn, id_fn=lambda x: x.element_id, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg1 = ('key1', CustomIdObject(1, 'a'))
    msg2 = ('key1', CustomIdObject(1, 'b'))

    result = async_dofn.process(
        msg1, to_process=fake_bag_state, timer=fake_timer)
    self.assertEqual(result, [])

    # The second message should be a no-op as it has the same id.
    result = async_dofn.process(
        msg2, to_process=fake_bag_state, timer=fake_timer)
    self.assertEqual(result, [])

    self.wait_for_empty(async_dofn)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [('key1', msg1[1])])
    self.assertEqual(fake_bag_state.items, [])

  def test_basic(self):
    # Setup an async dofn and send a message in to process.
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)
    result = async_dofn.process(
        msg, to_process=fake_bag_state, timer=fake_timer)

    # nothing should be produced because this is async.
    self.assertEqual(result, [])
    # there should be an element to process in the bag state.
    self.assertEqual(fake_bag_state.items, [msg])
    # The timer should be set.
    self.assertNotEqual(fake_timer.time, 0)

    # Give time for the async element to process.
    self.wait_for_empty(async_dofn)
    # Fire the (fake) timer and check that the input message has produced output
    # and the message has been removed from bag state.
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg])
    self.assertTrue(dofn.getProcessed() == 1)
    self.assertEqual(fake_bag_state.items, [])

  def test_multi_key(self):
    # Send in two messages with different keys.
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state_key1 = FakeBagState([])
    fake_bag_state_key2 = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg1 = ('key1', 1)
    msg2 = ('key2', 2)
    async_dofn.process(msg1, to_process=fake_bag_state_key1, timer=fake_timer)
    async_dofn.process(msg2, to_process=fake_bag_state_key2, timer=fake_timer)
    self.wait_for_empty(async_dofn)

    # The result should depend on which key the timer fires for. We are firing
    # 'key2' first so expect its message to be produced and msg1 to remain in
    # state.
    result = async_dofn.commit_finished_items(fake_bag_state_key2, fake_timer)
    self.check_output(result, [msg2])
    self.assertEqual(fake_bag_state_key1.items, [msg1])
    self.assertEqual(fake_bag_state_key2.items, [])

    # Now fire 'key1' and expect its message to be produced.
    result = async_dofn.commit_finished_items(fake_bag_state_key1, fake_timer)
    self.check_output(result, [msg1])
    self.assertEqual(fake_bag_state_key1.items, [])
    self.assertEqual(fake_bag_state_key2.items, [])

  def test_equal_values_in_different_keys(self):
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    first_state = FakeBagState([])
    second_state = FakeBagState([])
    timer = FakeTimer(0)
    first = ('key1', 7)
    second = ('key2', 7)
    async_dofn.process(first, to_process=first_state, timer=timer)
    async_dofn.process(second, to_process=second_state, timer=timer)
    self.wait_for_empty(async_dofn)

    self.check_output(
        async_dofn.commit_finished_items(second_state, timer), [second])
    self.assertEqual(second_state.items, [])
    self.assertEqual(first_state.items, [first])
    self.check_output(
        async_dofn.commit_finished_items(first_state, timer), [first])
    self.assertEqual(first_state.items, [])
    self.assertEqual(dofn.getProcessed(), 2)

  def test_custom_ids_are_scoped_to_key(self):
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(
        dofn, id_fn=lambda value: value['id'], use_asyncio=self.use_asyncio)
    async_dofn.setup()
    first_state = FakeBagState([])
    second_state = FakeBagState([])
    timer = FakeTimer(0)
    first = (1, {'id': 7, 'value': 'first'})
    second = (2, {'id': 7, 'value': 'second'})
    async_dofn.process(first, to_process=first_state, timer=timer)
    async_dofn.process(second, to_process=second_state, timer=timer)
    self.wait_for_empty(async_dofn)

    self.check_output(
        async_dofn.commit_finished_items(second_state, timer), [second])
    self.check_output(
        async_dofn.commit_finished_items(first_state, timer), [first])
    self.assertEqual(first_state.items, [])
    self.assertEqual(second_state.items, [])
    self.assertEqual(dofn.getProcessed(), 2)

  def test_nan_key_survives_state_roundtrip(self):
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    state = FakeEncodedBagState([], async_dofn.TO_PROCESS.coder)
    timer = FakeTimer(0)
    async_dofn.process((float('nan'), 7), to_process=state, timer=timer)
    self.wait_for_empty(async_dofn)

    result = async_dofn.commit_finished_items(state, timer)
    self.assertEqual(len(result), 1)
    self.assertTrue(math.isnan(result[0][0]))
    self.assertEqual(result[0][1], 7)
    self.assertEqual(state.read(), [])
    self.assertEqual(dofn.getProcessed(), 1)
    self.assertEqual(
        async_lib.AsyncWrapper._processing_elements[async_dofn._uuid], {})

  def test_numeric_keys_remain_distinct_after_state_roundtrip(self):
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    coder = async_dofn.TO_PROCESS.coder
    elements = [(key, 7) for key in (-0.0, 0.0, 1, 1.0, True)]
    states = [FakeEncodedBagState([], coder) for _ in elements]
    timer = FakeTimer(0)
    for element, state in zip(elements, states):
      async_dofn.process(element, to_process=state, timer=timer)
    self.wait_for_empty(async_dofn)

    for element, state in reversed(list(zip(elements, states))):
      result = async_dofn.commit_finished_items(state, timer)
      self.assertEqual(len(result), 1)
      # Python equality hides the distinctions between these encoded keys.
      self.assertEqual(coder.encode(result[0]), coder.encode(element))
      self.assertEqual(state.read(), [])
    self.assertEqual(dofn.getProcessed(), len(elements))
    self.assertEqual(
        async_lib.AsyncWrapper._processing_elements[async_dofn._uuid], {})

  def test_cancellation_uses_encoded_key_scope(self):
    for key, other_key in ((float('nan'), 1.0), (-0.0, 0.0), (1, 1.0)):
      with self.subTest(key=key, other_key=other_key):
        async_dofn = async_lib.AsyncWrapper(
            BasicDofn(), use_asyncio=self.use_asyncio)
        async_dofn.setup()
        first = (key, 'first')
        orphan = (key, 'orphan')
        other = (other_key, 'other')
        first_future, orphan_future, other_future = Future(), Future(), Future()
        first_future.set_result([first])
        processing = async_lib.AsyncWrapper._processing_elements[
            async_dofn._uuid]
        for element, future in ((first, first_future), (orphan, orphan_future),
                                (other, other_future)):
          processing[async_dofn._element_id(element)] = (element, future)
        coder = async_dofn.TO_PROCESS.coder
        state = FakeEncodedBagState([first], coder)
        timer = FakeTimer(0)

        result = async_dofn.commit_finished_items(state, timer)
        self.assertEqual([coder.encode(item) for item in result],
                         [coder.encode(first)])
        self.assertEqual(state.read(), [])
        self.assertTrue(orphan_future.cancelled())
        self.assertFalse(other_future.cancelled())
        self.assertEqual(list(processing.values()), [(other, other_future)])

        other_future.set_result([other])
        other_state = FakeEncodedBagState([other], coder)
        self.assertEqual(
            async_dofn.commit_finished_items(other_state, timer), [other])
        self.assertEqual(other_state.read(), [])
        self.assertEqual(processing, {})

  def _check_ids_across_windows(self, first, second, id_fn=None):
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(
        dofn, id_fn=id_fn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    first_window = IntervalWindow(0, 10)
    second_window = IntervalWindow(10, 20)
    first_state = FakeBagState([])
    second_state = FakeBagState([])
    timer = FakeTimer(0)
    async_dofn.process(
        first, to_process=first_state, timer=timer, window=first_window)
    async_dofn.process(
        second, to_process=second_state, timer=timer, window=second_window)
    self.wait_for_empty(async_dofn)

    self.check_output(
        async_dofn.timer_callback(second_state, timer, second_window), [second])
    self.assertEqual(second_state.items, [])
    self.assertEqual(first_state.items, [first])
    self.check_output(
        async_dofn.timer_callback(first_state, timer, first_window), [first])
    self.assertEqual(first_state.items, [])
    self.assertEqual(dofn.getProcessed(), 2)

  def test_equal_values_in_different_windows(self):
    self._check_ids_across_windows((1, 7), (1, 7))

  def test_custom_ids_are_scoped_to_window(self):
    first = (1, {'id': 7, 'value': 'first'})
    second = (1, {'id': 7, 'value': 'second'})
    self._check_ids_across_windows(
        first, second, id_fn=lambda value: value['id'])

  def test_cancellation_preserves_other_window_work(self):
    for completed in (False, True):
      with self.subTest(completed=completed):
        async_dofn = async_lib.AsyncWrapper(
            BasicDofn(), use_asyncio=self.use_asyncio)
        first_window = IntervalWindow(0, 10)
        second_window = IntervalWindow(10, 20)
        first, orphan, second = (1, 'first'), (1, 'orphan'), (1, 'second')
        first_future, orphan_future, second_future = Future(), Future(), Future()
        first_future.set_result([first])
        if completed:
          second_future.set_result([second])
        processing = async_lib.AsyncWrapper._processing_elements[
            async_dofn._uuid]
        for element, window, future in (
            (first, first_window, first_future),
            (orphan, first_window, orphan_future),
            (second, second_window, second_future)):
          element_id = async_dofn._element_id(element, window)
          processing[element_id] = (element, future)
        timer = FakeTimer(0)
        first_state, second_state = FakeBagState([first]), FakeBagState([second])

        self.check_output(
            async_dofn.timer_callback(first_state, timer, first_window),
            [first])
        self.assertTrue(orphan_future.cancelled())
        self.assertEqual(list(processing.values()), [(second, second_future)])
        self.assertFalse(second_future.cancelled())
        if not completed:
          second_future.set_result([second])
        self.check_output(
            async_dofn.timer_callback(second_state, timer, second_window),
            [second])
        self.assertEqual(second_state.items, [])

  def test_timer_reschedules_work_in_its_window(self):
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    window = IntervalWindow(10, 20)
    element = (1, 'retry')
    state, timer = FakeBagState([element]), FakeTimer(0)

    self.check_output(async_dofn.timer_callback(state, timer, window), [])
    self.wait_for_empty(async_dofn)
    self.check_output(
        async_dofn.timer_callback(state, timer, window), [element])
    self.assertEqual(state.items, [])
    self.assertEqual(dofn.getProcessed(), 1)

  def test_long_item(self):
    # Test that everything still works with a long running time for the dofn.
    dofn = BasicDofn(sleep_time=5)
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)

    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [])
    self.assertTrue(dofn.getProcessed() == 0)
    self.assertEqual(fake_bag_state.items, [msg])

    self.wait_for_empty(async_dofn, 20)

    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg])
    self.assertTrue(dofn.getProcessed() == 1)
    self.assertEqual(fake_bag_state.items, [])

  def test_lost_item(self):
    # Setup an element in the bag state that's not in processing state.
    # The async dofn should reschedule this element.
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)
    fake_bag_state = FakeBagState([msg])

    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [])
    # The element should be rescheduled and still processed.
    self.wait_for_empty(async_dofn)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg])

  def test_cancelled_item(self):
    # Test that an item gets removed for processing and does not get output when
    # it is not present in the bag state. Either this item moved or a commit
    # failed making the local state and bag state inconsistent.
    dofn = BasicDofn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    msg = ('key1', 1)
    msg2 = ('key1', 2)
    fake_timer = FakeTimer(0)
    fake_bag_state = FakeBagState([])
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    async_dofn.process(msg2, to_process=fake_bag_state, timer=fake_timer)

    self.wait_for_empty(async_dofn)
    fake_bag_state.clear()
    fake_bag_state.add(msg2)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg2])
    self.assertEqual(fake_bag_state.items, [])

  def test_multi_element_dofn(self):
    # Test that async works when a dofn produces multiple elements in process
    # and finish_bundle.
    dofn = MultiElementDoFn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)

    self.wait_for_empty(async_dofn)

    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg, msg, ('key', 'bundle end')])
    self.assertEqual(fake_bag_state.items, [])

  def test_duplicates(self):
    # Test that async will produce a single output when a given input is sent
    # multiple times.
    dofn = BasicDofn(5)
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    # SE will only deliver the message again if the commit failed and so bag
    # state should still be empty.
    fake_bag_state.clear()
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    self.assertEqual(fake_bag_state.items, [msg])

    self.wait_for_empty(async_dofn)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg])
    self.assertEqual(fake_bag_state.items, [])

  def test_slow_duplicates(self):
    # Test that async will produce a single output when a given input is sent
    # multiple times.
    dofn = BasicDofn(5)
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    time.sleep(10)
    # SE will only deliver the message again if the commit failed and so bag
    # state should still be empty.
    fake_bag_state.clear()
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [])
    self.assertEqual(fake_bag_state.items, [])

    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    self.assertEqual(fake_bag_state.items, [msg])
    self.wait_for_empty(async_dofn)

    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_output(result, [msg])
    self.assertEqual(fake_bag_state.items, [])

  def test_buffer_count(self):
    # Test that the buffer count is correctly incremented when adding items.
    dofn = BasicDofn(5)
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    msg = ('key1', 1)
    fake_timer = FakeTimer(0)
    fake_bag_state = FakeBagState([])
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    self.check_items_in_buffer(async_dofn, 1)
    self.wait_for_empty(async_dofn)
    self.check_items_in_buffer(async_dofn, 0)

    # Commiting already finished items should not change the count.
    async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_items_in_buffer(async_dofn, 0)

  def test_buffer_stops_accepting_items(self):
    # Test that the buffer stops accepting items when it is full.
    dofn = BasicDofn(5)
    async_dofn = async_lib.AsyncWrapper(
        dofn,
        parallelism=1,
        max_items_to_buffer=5,
        use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_timer = FakeTimer(0)
    fake_bag_state = FakeBagState([])

    # Send more elements than the buffer can hold.
    pool = ThreadPoolExecutor(max_workers=10)
    expected_output = []
    for i in range(0, 10):

      def add_item(i):
        item = ('key', i)
        expected_output.append(item)
        pool.submit(
            lambda: async_dofn.process(
                item, to_process=fake_bag_state, timer=fake_timer))

      add_item(i)

    # Assert that the buffer stops accepting items at its limit.
    time.sleep(1)
    self.assertEqual(async_dofn._max_items_to_buffer, 5)
    self.check_items_in_buffer(async_dofn, 5)

    # Wait for all buffered items to finish.
    self.wait_for_empty(async_dofn, 100)
    # This will commit buffered items and add new items which didn't fit in the
    # buffer.
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)

    # Wait for the new buffered items to finish.
    self.wait_for_empty(async_dofn, 100)
    result.extend(async_dofn.commit_finished_items(fake_bag_state, fake_timer))
    self.check_output(result, expected_output)
    self.check_items_in_buffer(async_dofn, 0)

  def test_buffer_with_cancellation(self):
    dofn = BasicDofn(3)
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    msg = ('key1', 1)
    msg2 = ('key1', 2)
    fake_timer = FakeTimer(0)
    fake_bag_state = FakeBagState([])
    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    async_dofn.process(msg2, to_process=fake_bag_state, timer=fake_timer)
    self.check_items_in_buffer(async_dofn, 2)
    self.assertEqual(fake_bag_state.items, [msg, msg2])

    # Remove one item from the bag state to simulate the user worker being out
    # of sync with SE state. The item should be cancelled and also removed from
    # the buffer.
    fake_bag_state.clear()
    fake_bag_state.add(msg2)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    # Note buffer may still be 2 as msg1 can start processing before we get to
    # cancel it but also not be finished yet.
    self.check_output(result, [])
    self.assertEqual(fake_bag_state.items, [msg2])

    self.wait_for_empty(async_dofn)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    self.check_items_in_buffer(async_dofn, 0)
    self.check_output(result, [msg2])
    self.assertEqual(fake_bag_state.items, [])

  def test_load_correctness(self):
    # Test AsyncDofn over heavy load.
    dofn = BasicDofn(1)
    max_sleep = 10
    async_dofn = async_lib.AsyncWrapper(
        dofn, max_wait_time=max_sleep, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    bag_states = {}
    timers = {}
    expected_outputs = {}
    pool = ThreadPoolExecutor(max_workers=10)
    futures = []

    for i in range(0, 10):
      bag_states['key' + str(i)] = FakeBagState([])
      timers['key' + str(i)] = FakeTimer(0)
      expected_outputs['key' + str(i)] = []

    for i in range(0, 100):

      def add_item(i):
        item = ('key' + str(random.randint(0, 9)), i)
        expected_outputs[item[0]].append(item)
        futures.append(
            pool.submit(
                lambda: async_dofn.process(
                    item, to_process=bag_states[item[0]], timer=timers[item[0]])
            ))

      add_item(i)
      time.sleep(random.random())

    # Run for a while. Should be enough to start all items but not finish them
    # all.
    time.sleep(random.randint(30, 50))

    done = False
    results = [[] for _ in range(0, 10)]
    while not done:
      done = True
      for i in range(0, 10):
        results[i].extend(
            async_dofn.commit_finished_items(
                bag_states['key' + str(i)], timers['key' + str(i)]))
        if not bag_states['key' + str(i)].items:
          self.check_output(results[i], expected_outputs['key' + str(i)])
        else:
          done = False
      time.sleep(random.randint(10, 30))

    for i in range(0, 10):
      self.check_output(results[i], expected_outputs['key' + str(i)])
      self.assertEqual(bag_states['key' + str(i)].items, [])

  @staticmethod
  def _run_reset_state_concurrent_teardown(use_asyncio, reset_started):
    dofn = BasicDofn(sleep_time=0.5)
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)

    # Start processing an item. This starts a worker thread/coroutine sleeping for 0.5s.
    async_dofn.process(('key1', 1), to_process=fake_bag_state, timer=fake_timer)
    time.sleep(0.05)

    # Verify that calling reset_state() while background tasks are actively running
    # completes cleanly without causing lock-ordering deadlocks.
    reset_started.set()
    async_lib.AsyncWrapper.reset_state()

  def test_reset_state_concurrent_teardown(self):
    # Verify concurrent teardown safety in a separate process to prevent any potential
    # regressions from freezing the main pytest process at exit.
    reset_started = multiprocessing.Event()
    p = multiprocessing.Process(
        target=AsyncTest._run_reset_state_concurrent_teardown,
        args=(self.use_asyncio, reset_started))
    p.start()

    # Python 3.14 uses forkserver by default on POSIX. Wait for child startup
    # before measuring reset_state() so import and process startup time cannot
    # be mistaken for a teardown deadlock.
    if not reset_started.wait(timeout=30.0):
      p.terminate()
      p.join()
      self.fail("child process did not reach reset_state() before timeout")

    p.join(timeout=10.0)

    if p.is_alive():
      p.terminate()
      p.join()
      self.fail(
          "reset_state() deadlocked/hung waiting for active threads/tasks to finish"
      )
    else:
      self.assertEqual(p.exitcode, 0)

  def _schedule_lifecycle_item(self, dofn):
    wrapper = async_lib.AsyncWrapper(
        dofn, parallelism=1, use_asyncio=self.use_asyncio)
    wrapper.setup()
    state, timer = FakeBagState([]), FakeTimer(0)
    wrapper.process(('key', 7), to_process=state, timer=timer)
    self.wait_for_empty(wrapper)
    return wrapper, state, timer

  def test_finish_bundle_flushes_generator_process(self):
    class BufferedWriter(beam.DoFn):
      def __init__(self):
        self.persisted = []

      def start_bundle(self):
        self.pending = []

      def process(self, element):
        self.pending.append(element)
        yield from ()

      def finish_bundle(self):
        self.persisted.extend(self.pending)
        self.pending.clear()

    dofn = BufferedWriter()
    wrapper, state, timer = self._schedule_lifecycle_item(dofn)
    self.assertEqual([], wrapper.commit_finished_items(state, timer))
    self.assertEqual([], state.items)
    self.assertEqual([('key', 7)], dofn.persisted)
    self.assertEqual([], dofn.pending)

  def test_process_accepts_non_generator_iterables(self):
    for iterable_type in (list, tuple, iter):
      with self.subTest(iterable_type=iterable_type):

        class IterableOutput(beam.DoFn):
          def process(self, element):
            return iterable_type([element, element])

        wrapper, state, timer = self._schedule_lifecycle_item(IterableOutput())
        self.assertEqual([('key', 7), ('key', 7)],
                         wrapper.commit_finished_items(state, timer))
        self.assertEqual([], state.items)

  def test_finish_bundle_accepts_list_output(self):
    output = GlobalWindows.windowed_value(('key', 'finished'))

    class ListFinishOutput(beam.DoFn):
      def process(self, element):
        return None

      def finish_bundle(self):
        return [output]

    wrapper, state, timer = self._schedule_lifecycle_item(ListFinishOutput())
    self.assertEqual([output], wrapper.commit_finished_items(state, timer))
    self.assertEqual([], state.items)

  def test_generator_failure_does_not_finish_bundle(self):
    class FailingProcess(beam.DoFn):
      def __init__(self):
        self.finished = False

      def process(self, element):
        yield element
        raise RuntimeError('process iteration failed')

      def finish_bundle(self):
        self.finished = True

    dofn = FailingProcess()
    wrapper, state, timer = self._schedule_lifecycle_item(dofn)
    with self.assertRaisesRegex(RuntimeError, 'process iteration failed'):
      wrapper.commit_finished_items(state, timer)
    self.assertEqual([('key', 7)], state.items)
    self.assertFalse(dofn.finished)

  def test_transient_rpc_failure_retry(self):
    # Verify DoFn exceptions wipe local active state so retries reschedule work.
    class FlakyDoFn(beam.DoFn):
      def __init__(self):
        self.attempts = 0
        self.lock = Lock()

      def process(self, element):
        with self.lock:
          self.attempts += 1
          current_attempt = self.attempts
        if current_attempt == 1:
          raise RuntimeError("Transient RPC Error")
        yield element

    dofn = FlakyDoFn()
    async_dofn = async_lib.AsyncWrapper(dofn, use_asyncio=self.use_asyncio)
    async_dofn.setup()
    fake_bag_state = FakeBagState([])
    fake_timer = FakeTimer(0)
    msg = ('key1', 1)

    async_dofn.process(msg, to_process=fake_bag_state, timer=fake_timer)
    self.wait_for_empty(async_dofn)

    # Attempt 1 should raise the RuntimeError stored in the future
    with self.assertRaises(RuntimeError):
      async_dofn.commit_finished_items(fake_bag_state, fake_timer)

    # Verify the failed future was popped from local processing_elements
    with async_lib.AsyncWrapper._lock:
      self.assertNotIn(
          async_dofn._element_id(msg),
          async_lib.AsyncWrapper._processing_elements[async_dofn._uuid],
      )

    # Simulate runner bundle retry: commit_finished_items runs again with msg still in state.
    # Because the dead future was popped, it will reschedule msg and succeed on Attempt 2.
    self.wait_for_empty(async_dofn)
    result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)
    if not result:
      self.wait_for_empty(async_dofn)
      result = async_dofn.commit_finished_items(fake_bag_state, fake_timer)

    self.check_output(result, [msg])
    self.assertEqual(fake_bag_state.items, [])


if __name__ == '__main__':
  unittest.main()
