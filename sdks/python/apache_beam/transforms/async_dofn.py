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

from __future__ import absolute_import

import asyncio
import inspect
import logging
import random
import threading
import uuid
from collections.abc import AsyncIterable
from collections.abc import Iterable
from concurrent.futures import CancelledError
from concurrent.futures import ThreadPoolExecutor
from math import floor
from threading import RLock
from time import sleep
from time import time
from types import GeneratorType
from typing import Optional

import apache_beam as beam
from apache_beam import TimeDomain
from apache_beam.coders import coders
from apache_beam.transforms.userstate import BagStateSpec
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec
from apache_beam.transforms.userstate import TimerSpec
from apache_beam.transforms.userstate import on_timer
from apache_beam.utils.shared import Shared
from apache_beam.utils.timestamp import Duration
from apache_beam.utils.timestamp import Timestamp


# A wrapper around a dofn that processes that dofn in an asynchronous manner.
class AsyncWrapper(beam.DoFn):
  """Class that wraps a dofn and converts it from one which process elements
  synchronously to one which processes them asynchronously.

  For synchronous dofns the default settings mean that many (100s) of elements
  will be processed in parallel and that processing an element will block all
  other work on that key.  In addition runners are optimized for latencies less
  than a few seconds and longer operations can result in high retry rates. Async
  should be considered when the default parallelism is not correct and/or items
  are expected to take longer than a few seconds to process.
  """

  TIMER = TimerSpec('timer', TimeDomain.REAL_TIME)
  TIMER_SET = ReadModifyWriteStateSpec('timer_set', coders.BooleanCoder())
  TO_PROCESS = BagStateSpec(
      'to_process',
      coders.TupleCoder(
          [coders.FastPrimitivesCoder(), coders.FastPrimitivesCoder()]))
  # The below items are one per dofn (not instance) so are maps of UUID to
  # value.
  _event_loop: Optional[asyncio.AbstractEventLoop] = None
  _event_loop_thread: Optional[threading.Thread] = None
  _loop_started: Optional[threading.Event] = None
  _processing_elements = {}
  _items_in_buffer = {}
  _pool = {}
  # Must be reentrant lock so that callbacks can either be called by a pool
  # thread OR the thread submitting the callback which must already hold this
  # lock.
  _lock = RLock()
  _verbose_logging = False

  def __init__(
      self,
      sync_fn,
      parallelism=1,
      callback_frequency=5,
      max_items_to_buffer=None,
      timeout=1,
      max_wait_time=0.5,
      id_fn=None,
      use_asyncio=False,
  ):
    """Wraps the sync_fn to create an asynchronous version.

    Args:
      sync_fn: The dofn to wrap.  Must take (K, V) as input.
      parallelism: The maximum number of elements to process in parallel per
        worker for this dofn.  By default this is set to 1 as the most common
        case for async dofns are heavy CPU or GPU dofns where the dofn requires
        the a signficant fraction of the CPU/GPU.
      callback_frequency: The frequency with which the runner will check for
        elements to commit.  A short callback frequency will mean items are
        commited shortly after processing but cause additional work for the
        worker.  A large callback frequency will result in slower commits but
        less busy work.  The default of 5s will result in a maximum added
        latency of 5s while requiring relatively few resources.  If your
        messages take significantly longer than 5s to process it is recommended
        to raise this.
      max_items_to_buffer: We should ideally buffer enough to always be busy but
        not so much that the worker ooms.  By default will be 2x the parallelism
        which should be good for most pipelines.
      timeout: The maximum amount of time an item should try to be scheduled
        locally before it goes in the queue of waiting work.
      max_wait_time: The maximum amount of sleep time while attempting to
        schedule an item.  Used in testing to ensure timeouts are met.
      id_fn: A function that returns a hashable object from an element. This
        will be used to track items instead of the element's default hash.
        Identifiers are scoped to the input key and window.
      use_asyncio: If true, use asyncio and coroutines to process items. If
        false, use ThreadPoolExecutor. Use asyncio when the work being done
        is not CPU intensive and heavily waits on network or IO which can
        benefit from higher parallelism.
    """
    self._sync_fn = sync_fn
    self._uuid = uuid.uuid4().hex
    self._pending_futures = set()
    self._pending_async_tasks = set()
    self._owning_event_loop: Optional[asyncio.AbstractEventLoop] = None
    self._owning_event_loop_thread: Optional[threading.Thread] = None
    self._parallelism = parallelism
    self._timeout = timeout
    self._max_wait_time = max_wait_time
    self._timer_frequency = callback_frequency
    self._id_fn = id_fn or (lambda x: x)
    self._use_asyncio = use_asyncio
    if max_items_to_buffer is None:
      self._max_items_to_buffer = max(parallelism * 2, 10)
    else:
      self._max_items_to_buffer = max_items_to_buffer

    AsyncWrapper._processing_elements[self._uuid] = {}
    AsyncWrapper._items_in_buffer[self._uuid] = 0
    self.max_wait_time = max_wait_time
    self._shared_handle = Shared()

  @staticmethod
  def initialize_pool(parallelism):
    return lambda: ThreadPoolExecutor(max_workers=parallelism)

  @staticmethod
  def _run_event_loop():
    """Sets up and runs the asyncio event loop in a background thread."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    AsyncWrapper._event_loop = loop
    AsyncWrapper._loop_started.set()
    try:
      loop.run_forever()
    finally:
      try:
        pending = asyncio.all_tasks(loop)
        for task in pending:
          task.cancel()
        if pending:
          loop.run_until_complete(
              asyncio.gather(*pending, return_exceptions=True))
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.run_until_complete(loop.shutdown_default_executor())
      finally:
        loop.close()

  @staticmethod
  def reset_state():
    event_loop_thread_to_join = None
    with AsyncWrapper._lock:
      if AsyncWrapper._event_loop:
        AsyncWrapper._event_loop.call_soon_threadsafe(
            AsyncWrapper._event_loop.stop)
      if AsyncWrapper._event_loop_thread:
        event_loop_thread_to_join = AsyncWrapper._event_loop_thread

      AsyncWrapper._event_loop = None
      AsyncWrapper._event_loop_thread = None
      if AsyncWrapper._loop_started is not None:
        AsyncWrapper._loop_started.clear()

      pools = list(AsyncWrapper._pool.values())

    # We must join the asyncio event loop thread outside of the lock block.
    # If joined inside the lock, the waiting thread holds the lock while blocking,
    # preventing active coroutines' done callbacks from acquiring the lock on the
    # event loop thread, resulting in a deadlock.
    if event_loop_thread_to_join:
      event_loop_thread_to_join.join()

    # We must acquire and shut down the thread pools outside of the lock block.
    # If shutdown(wait=True) is called inside the lock, the caller blocks holding
    # the lock, preventing active worker threads from acquiring the lock to run
    # their done callbacks, resulting in a deadlock.
    pools_to_shutdown = [
        pool.acquire(AsyncWrapper.initialize_pool(1)) for pool in pools
    ]

    for pool in pools_to_shutdown:
      pool.shutdown(wait=True, cancel_futures=True)

    with AsyncWrapper._lock:
      AsyncWrapper._pool = {}
      AsyncWrapper._processing_elements = {}
      AsyncWrapper._items_in_buffer = {}

  def setup(self):
    """Forwards to the wrapped dofn's setup method."""
    self._pending_futures = set()
    self._pending_async_tasks = set()
    self._owning_event_loop = None
    self._owning_event_loop_thread = None
    self._sync_fn.setup()
    with AsyncWrapper._lock:
      if self._use_asyncio and AsyncWrapper._event_loop_thread is None:
        AsyncWrapper._loop_started = threading.Event()
        AsyncWrapper._event_loop_thread = threading.Thread(
            target=AsyncWrapper._run_event_loop, daemon=True)
        AsyncWrapper._event_loop_thread.start()
        AsyncWrapper._loop_started.wait()

      if not self._uuid in AsyncWrapper._pool:
        AsyncWrapper._pool[self._uuid] = Shared()
        AsyncWrapper._processing_elements[self._uuid] = {}
        AsyncWrapper._items_in_buffer[self._uuid] = 0

  def teardown(self):
    """Waits for this instance's work before tearing down the wrapped dofn."""
    if self._use_asyncio:
      wait_future = None
      with AsyncWrapper._lock:
        event_loop = self._owning_event_loop
        event_loop_thread = self._owning_event_loop_thread
        if event_loop is not None and event_loop is AsyncWrapper._event_loop:
          wait_future = asyncio.run_coroutine_threadsafe(
              self._wait_for_async_tasks(), event_loop)
      if wait_future is not None:
        try:
          wait_future.result()
        except CancelledError:
          # The event loop was stopped concurrently (e.g., via reset_state()).
          # Wait for the loop thread to finish draining cancelled tasks before
          # tearing down the wrapped DoFn.
          if (event_loop_thread is not None and
              threading.current_thread() is not event_loop_thread):
            event_loop_thread.join()
      elif (event_loop_thread is not None and
            threading.current_thread() is not event_loop_thread):
        event_loop_thread.join()
    else:
      with AsyncWrapper._lock:
        pending_futures = list(self._pending_futures)
      for future in pending_futures:
        try:
          future.exception()
        except CancelledError:
          pass
    self._sync_fn.teardown()

  async def _wait_for_async_tasks(self):
    # Run on the loop after previously submitted work. Await the actual tasks,
    # because cancelling their concurrent futures can precede coroutine cleanup.
    await asyncio.gather(*self._pending_async_tasks, return_exceptions=True)

  def sync_fn_process(self, element, *args, **kwargs):
    """Calls the wrapped dofn's start_bundle, process and finish_bundle methods.

    Collects process outputs before finishing the bundle.

    Args:
      element: The element to process.
      *args: Any additional arguments to pass to the wrapped dofn's process
        method.  Will be the same args that the async wrapper is called with.
      **kwargs: Any additional keyword arguments to pass to the wrapped dofn's
        process method.  Will be the same kwargs that the async wrapper is
        called with.

    Returns:
      A list of elements produced by the input element.
    """
    def _collect(result):
      if result is None:
        return []
      if isinstance(result, Iterable) and not isinstance(result, (str, bytes)):
        return list(result)
      return [result]

    self._sync_fn.start_bundle()
    # Exhaust lazy process outputs before finish_bundle flushes or closes any
    # resources used by the process iterator.
    process_result = _collect(self._sync_fn.process(element, *args, **kwargs))
    bundle_result = _collect(self._sync_fn.finish_bundle())
    return process_result + bundle_result

  async def async_fn_process(self, element, *args, **kwargs):
    """Makes the call to the wrapped dofn's start_bundle, process
    and finish_bundle methods for asynchronous DoFns.

    Args:
      element: The element to process.
      *args: Any additional arguments to pass to the wrapped dofn's process
        method.
      **kwargs: Any additional keyword arguments to pass to the wrapped dofn's
        process method.

    Returns:
      A list of elements produced by the input element.
    """
    async def _collect(result):
      if result is None:
        return []
      if inspect.isawaitable(result):
        result = await result
      if isinstance(result, AsyncIterable):
        return [item async for item in result]
      if isinstance(result,
                    (GeneratorType, Iterable)) and not isinstance(result,
                                                                  (str, bytes)):
        return list(result)
      return [result]

    task = asyncio.current_task()
    self._pending_async_tasks.add(task)
    try:
      self._sync_fn.start_bundle()
      process_result = await _collect(
          self._sync_fn.process(element, *args, **kwargs))
      bundle_result = await _collect(self._sync_fn.finish_bundle())
      return process_result + bundle_result
    finally:
      self._pending_async_tasks.discard(task)

  def decrement_items_in_buffer(self, future):
    with AsyncWrapper._lock:
      self._pending_futures.discard(future)
      if self._uuid in AsyncWrapper._items_in_buffer:
        AsyncWrapper._items_in_buffer[self._uuid] -= 1

  def _element_id(self, element, window=beam.DoFn.WindowParam):
    # Encoded keys survive state decoding and distinguish numeric keys that
    # compare equal in Python, such as signed zero or bool and int values.
    encoded_key = self.TO_PROCESS.coder.key_coder().encode(element[0])
    return (encoded_key, window, self._id_fn(element[1]))

  def schedule_if_room(
      self,
      element,
      ignore_buffer=False,
      *args,
      window=beam.DoFn.WindowParam,
      **kwargs):
    """Schedules an item to be processed asynchronously if there is room.

    Args:
      element: The element to process.
      ignore_buffer: If true will ignore the buffer limit and schedule the item
        regardless of the buffer size.  Used when an item needs to skip to the
        front such as retries.
      window: The Beam window owning the item. Not passed to the wrapped dofn.
      *args: arguments that the wrapped dofn requires.
      **kwargs: keyword arguments that the wrapped dofn requires.

    Returns:
      True if the item was scheduled False otherwise.
    """
    with AsyncWrapper._lock:
      element_id = self._element_id(element, window)
      if element_id in AsyncWrapper._processing_elements[self._uuid]:
        logging.info('item %s already in processing elements', element)
        return True
      if self.accepting_items() or ignore_buffer:
        if self._use_asyncio:
          event_loop = AsyncWrapper._event_loop
          event_loop_thread = AsyncWrapper._event_loop_thread
          result = asyncio.run_coroutine_threadsafe(
              self.async_fn_process(element, *args, **kwargs),
              event_loop,
          )
          self._owning_event_loop = event_loop
          self._owning_event_loop_thread = event_loop_thread
        else:
          result = AsyncWrapper._pool[self._uuid].acquire(
              AsyncWrapper.initialize_pool(self._parallelism)).submit(
                  lambda: self.sync_fn_process(element, *args, **kwargs),
              )
          self._pending_futures.add(result)
        result.add_done_callback(self.decrement_items_in_buffer)
        AsyncWrapper._processing_elements[self._uuid][element_id] = (
            element, result)
        AsyncWrapper._items_in_buffer[self._uuid] += 1
        return True
      else:
        return False

  # Add an item to the processing pool. Add the future returned by that item to
  # processing_elements_.
  def schedule_item(
      self,
      element,
      ignore_buffer=False,
      *args,
      window=beam.DoFn.WindowParam,
      **kwargs):
    """Schedules an item to be processed asynchronously.

    If the queue is full will block until room opens up.

    After calling AsyncWrapper will hold a future pointing to the
    result of this processing

    Args:
      element: The element to process.
      ignore_buffer: If true will ignore the buffer limit and schedule the item
        regardless of the buffer size.  Used when an item needs to skip to the
        front such as retries.
      window: The Beam window owning the item. Not passed to the wrapped dofn.
      *args: arguments that the wrapped dofn requires.
      **kwargs: keyword arguments that the wrapped dofn requires.
    """
    done = False
    sleep_time = 0.01
    total_sleep = 0
    while not done and total_sleep < self._timeout:
      done = self.schedule_if_room(
          element, ignore_buffer, *args, window=window, **kwargs)
      if not done:
        sleep_time = min(self.max_wait_time, sleep_time * 2)
        if self._verbose_logging or total_sleep > 10:
          logging.info(
              'buffer is full for item %s, %s waiting %s seconds.  Have waited'
              ' for %s seconds.',
              element,
              AsyncWrapper._items_in_buffer[self._uuid],
              sleep_time,
              total_sleep,
          )
        total_sleep += sleep_time
        sleep(sleep_time)

  def next_time_to_fire(self, key):
    random.seed(key)
    return (
        floor((time() + self._timer_frequency) / self._timer_frequency) *
        self._timer_frequency) + (
            random.random() * self._timer_frequency)

  def accepting_items(self):
    with AsyncWrapper._lock:
      return (
          AsyncWrapper._items_in_buffer[self._uuid] < self._max_items_to_buffer)

  def is_empty(self):
    with AsyncWrapper._lock:
      return AsyncWrapper._items_in_buffer[self._uuid] == 0

  # Add the incoming element to a pool of elements to process asynchronously.
  def process(
      self,
      element,
      timer=beam.DoFn.TimerParam(TIMER),
      to_process=beam.DoFn.StateParam(TO_PROCESS),
      window=beam.DoFn.WindowParam,
      *args,
      **kwargs):
    """Add the elements to the list of items to be processed asynchronously.

    Performs additional bookkeeping to maintain exactly once and set timers to
    commit item after it has finished processing.

    Args:
      element: The element to process.
      timer: Callback timer that will commit elements.
      to_process: State that keeps track of queued items for exactly once.
      window: The Beam window owning the item. Not passed to the wrapped dofn.
      *args: arguments that the wrapped dofn requires.
      **kwargs: keyword arguments that the wrapped dofn requires.

    Returns:
      An empty list. The elements will be output asynchronously.
    """

    self.schedule_item(element, window=window)

    to_process.add(element)

    # Set a timer to fire on the next round increment of timer_frequency_. Note
    # we do this so that each messages timer doesn't get overwritten by the
    # next.
    time_to_fire = self.next_time_to_fire(element[0])
    timer.set(time_to_fire)

    # Don't output any elements.  This will be done in commit_finished_items.
    return []

  # Synchronises local state (processing_elements_) with SE state (to_process).
  # Then outputs all finished elements. Finally, sets a timer to fire on the
  # next round increment of timer_frequency_.
  def commit_finished_items(
      self,
      to_process=beam.DoFn.StateParam(TO_PROCESS),
      timer=beam.DoFn.TimerParam(TIMER),
      window=beam.DoFn.WindowParam,
  ):
    """Commits finished items and synchronizes local state with runner state.

    Timer firings are per key and window while local state contains messages
    for all keys and windows. Only messages for the given key and window will
    be output/cleaned up.

    Args:
      to_process: State that keeps track of queued messagees for this key.
      timer: Timer that initiated this commit and can be reset if not all items
        have finished.
      window: The Beam window owning the state and timer.

    Returns:
      A list of elements that have finished processing for this key.
    """
    # For all elements that are in processing state:
    # If the element is done processing, delete it from all state and yield the
    # output.
    # If the element is not yet done, print it. If the element is not in
    # local state, schedule it for processing.
    items_finished = 0
    items_not_yet_finished = 0
    items_rescheduled = 0
    items_cancelled = 0
    items_in_processing_state = 0
    items_in_se_state = 0

    to_process_local = list(to_process.read())

    key = None
    to_reschedule = []
    if to_process_local:
      key = to_process_local[0][0]
    else:
      logging.error(
          'no elements in state during timer callback. Timer should not have'
          ' been set.')
    if self._verbose_logging:
      logging.info('procesing timer for key: %s', key)
    encoded_key = self.TO_PROCESS.coder.key_coder().encode(key)
    # Runner state is scoped to a key and window. Leave work belonging to
    # other state cells alone when synchronizing the shared local map.
    with AsyncWrapper._lock:
      processing_elements = AsyncWrapper._processing_elements[self._uuid]
      to_process_local_ids = {
          self._element_id(e, window)
          for e in to_process_local
      }
      to_remove_ids = []
      for element_id, (element, future) in processing_elements.items():
        if (element_id[:2] == (encoded_key, window) and
            element_id not in to_process_local_ids):
          items_cancelled += 1
          future.cancel()
          to_remove_ids.append(element_id)
          logging.info(
              'cancelling item %s which is no longer in processing state',
              element)
      for element_id in to_remove_ids:
        processing_elements.pop(element_id)

      # For all elements which have finished processing output their result.
      to_return = []
      finished_items = []
      for x in to_process_local:
        items_in_se_state += 1
        x_id = self._element_id(x, window)
        if x_id in processing_elements:
          _, future = processing_elements[x_id]
          if future.done():
            # Pop from local active map before checking the result
            processing_elements.pop(x_id)
            to_return.append(future.result())
            # Only mark as finished if result() succeeded without exception
            finished_items.append(x)
            items_finished += 1
          else:
            items_not_yet_finished += 1
        else:
          logging.info(
              'item %s found in processing state but not local state,'
              ' scheduling now',
              x)
          to_reschedule.append(x)
          items_rescheduled += 1

    # Reschedule the items not under a lock
    for x in to_reschedule:
      self.schedule_item(x, ignore_buffer=False, window=window)

    # Update processing state to remove elements we've finished
    to_process.clear()
    for x in to_process_local:
      if x not in finished_items:
        items_in_processing_state += 1
        to_process.add(x)

    logging.info('items finished %d', items_finished)
    logging.info('items not yet finished %d', items_not_yet_finished)
    logging.info('items rescheduled %d', items_rescheduled)
    logging.info('items cancelled %d', items_cancelled)
    logging.info('items in processing state %d', items_in_processing_state)
    logging.info(
        'items in buffer %d', AsyncWrapper._items_in_buffer[self._uuid])

    # If there are items not yet finished then set a timer to fire in the
    # future.
    self._next_time_to_fire = Timestamp.now() + Duration(seconds=5)
    if items_in_processing_state > 0:
      time_to_fire = self.next_time_to_fire(key)
      timer.set(time_to_fire)

    # Each result is a list. We want to combine them into a single
    # list of all elements we wish to output.
    merged_return = []
    for x in to_return:
      merged_return.extend(x)
    return merged_return

  @on_timer(TIMER)
  def timer_callback(
      self,
      to_process=beam.DoFn.StateParam(TO_PROCESS),
      timer=beam.DoFn.TimerParam(TIMER),
      window=beam.DoFn.WindowParam,
  ):
    """Helper method to commit finished items in response to timer firing.

    Args:
      to_process: State that keeps track of queued items for exactly once.
      timer: Timer that initiated this commit and can be reset if not all items
        have finished.
      window: The Beam window owning the state and timer.

    Returns:
      A generator of elements that have finished processing for this key.
    """
    return self.commit_finished_items(to_process, timer, window)
