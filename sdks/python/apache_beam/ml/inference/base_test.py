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

"""Tests for apache_beam.ml.base."""
import gc
import inspect
import math
import multiprocessing
import os
import pickle
import random
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import uuid
from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from typing import Any
from typing import Optional
from typing import Union

import pytest

import apache_beam as beam
from apache_beam.examples.inference import run_inference_side_inputs
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.ml.inference import base
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import trigger
from apache_beam.transforms import window
from apache_beam.transforms.periodicsequence import TimestampedValue
from apache_beam.utils import multi_process_shared


class FakeModel:
  def predict(self, example: int) -> int:
    return example + 1


class _Unpicklable:
  """Mimics an object that cannot be pickled, e.g. a C extension object."""
  def __init__(self):
    self._lock = threading.Lock()


class FakeModelHandlerSendsUnpicklableData(base.ModelHandler[int,
                                                             int,
                                                             FakeModel]):
  def load_model(self):
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    # Calls on a model shared across processes pickle their arguments.
    return [model.predict(_Unpicklable()) for _ in batch]

  def share_model_across_processes(self):
    return True


class FakeStatefulModel:
  def __init__(self, state: int):
    if state == 100:
      raise Exception('Oh no')
    self._state = state

  def predict(self, example: int) -> int:
    return self._state

  def increment_state(self, amount: int):
    self._state += amount


class FakeSlowModel:
  def __init__(self, sleep_on_load_seconds=0, file_path_write_on_del=None):

    self._file_path_write_on_del = file_path_write_on_del
    time.sleep(sleep_on_load_seconds)

  def predict(self, example: int) -> int:
    time.sleep(example)
    return example

  def __del__(self):
    if self._file_path_write_on_del is not None:
      with open(self._file_path_write_on_del, 'a') as myfile:
        myfile.write('Deleted FakeSlowModel')


class FakeIncrementingModel:
  def __init__(self):
    self._state = 0

  def predict(self, example: int) -> int:
    self._state += 1
    return self._state


class FakeSlowModelHandler(base.ModelHandler[int, int, FakeModel]):
  def __init__(
      self,
      sleep_on_load: int,
      multi_process_shared=False,
      file_path_write_on_del=None):
    self._sleep_on_load = sleep_on_load
    self._multi_process_shared = multi_process_shared
    self._file_path_write_on_del = file_path_write_on_del

  def load_model(self):
    return FakeSlowModel(self._sleep_on_load, self._file_path_write_on_del)

  def run_inference(
      self,
      batch: Sequence[int],
      model: FakeModel,
      inference_args=None) -> Iterable[int]:
    for example in batch:
      yield model.predict(example)

  def share_model_across_processes(self) -> bool:
    return self._multi_process_shared

  def batch_elements_kwargs(self):
    return {'min_batch_size': 1, 'max_batch_size': 1}


_LOAD_COUNTS: dict[str, int] = {}


class LoadCountingModelHandler(base.ModelHandler[int, int, FakeModel]):
  """Counts load_model() calls per key in the module-level _LOAD_COUNTS."""
  def __init__(self, key: str):
    self._key = key

  def load_model(self):
    _LOAD_COUNTS[self._key] = _LOAD_COUNTS.get(self._key, 0) + 1
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    return [model.predict(x) for x in batch]


class DictModelHandler(base.ModelHandler[int, int, dict[str, int]]):
  """Returns a dict, which can't be weakly referenced, from load_model()."""
  def __init__(self, key: Optional[str] = None):
    self._key = key

  def load_model(self):
    if self._key is not None:
      _LOAD_COUNTS[self._key] = _LOAD_COUNTS.get(self._key, 0) + 1
    return {'increment': 1}

  def run_inference(self, batch, model, inference_args=None):
    return [x + model['increment'] for x in batch]


class BlockingLoadModelHandler(base.ModelHandler[int, int, FakeModel]):
  """load_model() waits until finish_load is set, to test in-flight loads."""
  def __init__(self):
    self.load_count = 0
    self.load_started = threading.Event()
    self.finish_load = threading.Event()

  def load_model(self):
    self.load_count += 1
    self.load_started.set()
    if not self.finish_load.wait(timeout=60):
      raise TimeoutError('finish_load was never set')
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    return [model.predict(x) for x in batch]

  def update_model_path(self, model_path: Optional[str] = None):
    pass


class FakeModelHandler(base.ModelHandler[int, int, FakeModel]):
  def __init__(
      self,
      clock=None,
      min_batch_size=1,
      max_batch_size=9999,
      multi_process_shared=False,
      state=None,
      incrementing=False,
      max_copies=1,
      num_bytes_per_element=None,
      **kwargs):
    self._fake_clock = clock
    self._min_batch_size = min_batch_size
    self._max_batch_size = max_batch_size
    self._env_vars = kwargs.get('env_vars', {})
    self._multi_process_shared = multi_process_shared
    self._state = state
    self._incrementing = incrementing
    self._max_copies = max_copies
    self._num_bytes_per_element = num_bytes_per_element

  def load_model(self):
    assert (not self._incrementing or self._state is None)
    if self._fake_clock:
      self._fake_clock.current_time_ns += 500_000_000  # 500ms
    if self._incrementing:
      return FakeIncrementingModel()
    if self._state is not None:
      return FakeStatefulModel(self._state)
    return FakeModel()

  def run_inference(
      self,
      batch: Sequence[int],
      model: FakeModel,
      inference_args=None) -> Iterable[int]:
    multi_process_shared_loaded = "multi_process_shared" in str(type(model))
    if self._multi_process_shared != multi_process_shared_loaded:
      raise Exception(
          f'Loaded model of type {type(model)}, was' +
          f'{"" if self._multi_process_shared else " not"} ' +
          'expecting multi_process_shared_model')
    if self._fake_clock:
      self._fake_clock.current_time_ns += 3_000_000  # 3 milliseconds
    for example in batch:
      yield model.predict(example)

  def update_model_path(self, model_path: Optional[str] = None):
    pass

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._min_batch_size,
        'max_batch_size': self._max_batch_size
    }

  def share_model_across_processes(self):
    return self._multi_process_shared

  def model_copies(self):
    return self._max_copies

  def get_num_bytes(self, batch: Sequence[int]) -> int:
    if self._num_bytes_per_element:
      return self._num_bytes_per_element * len(batch)
    return super().get_num_bytes(batch)


class FakeModelHandlerReturnsPredictionResult(
    base.ModelHandler[int, base.PredictionResult, FakeModel]):
  def __init__(
      self,
      clock=None,
      model_id='fake_model_id_default',
      multi_process_shared=False,
      state=None):
    self.model_id = model_id
    self._fake_clock = clock
    self._env_vars = {}
    self._multi_process_shared = multi_process_shared
    self._state = state

  def load_model(self):
    if self._state is not None:
      return FakeStatefulModel(0)
    return FakeModel()

  def run_inference(
      self,
      batch: Sequence[int],
      model: Union[FakeModel, FakeStatefulModel],
      inference_args=None) -> Iterable[base.PredictionResult]:
    multi_process_shared_loaded = "multi_process_shared" in str(type(model))
    if self._multi_process_shared != multi_process_shared_loaded:
      raise Exception(
          f'Loaded model of type {type(model)}, was' +
          f'{"" if self._multi_process_shared else " not"} ' +
          'expecting multi_process_shared_model')
    for example in batch:
      yield base.PredictionResult(
          model_id=self.model_id,
          example=example,
          inference=model.predict(example))
      if self._state is not None:
        model.increment_state(1)  # type: ignore[union-attr]

  def update_model_path(self, model_path: Optional[str] = None):
    self.model_id = model_path if model_path else self.model_id

  def share_model_across_processes(self):
    return self._multi_process_shared


class FakeModelWithPath:
  """A model that reports the path it was loaded from."""
  def __init__(self, path: str):
    self._path = path

  def predict(self, example: int) -> str:
    return self._path


class FakeModelHandlerWithPath(base.ModelHandler[int, str, FakeModelWithPath]):
  """Predicts the path of the model that actually served each example."""
  def __init__(self, path: str):
    self._path = path

  def load_model(self):
    return FakeModelWithPath(self._path)

  def run_inference(
      self,
      batch: Sequence[int],
      model: FakeModelWithPath,
      inference_args=None) -> Iterable[str]:
    return [model.predict(example) for example in batch]

  def update_model_path(self, model_path: Optional[str] = None):
    if model_path:
      self._path = model_path


class SingleElementBatchesKeyedModelHandler(base.KeyedModelHandler):
  """Runs inference on one element at a time, so pipelines have many batches."""
  def batch_elements_kwargs(self):
    return {'min_batch_size': 1, 'max_batch_size': 1}


class FakeModelHandlerNoEnvVars(base.ModelHandler[int, int, FakeModel]):
  def __init__(
      self, clock=None, min_batch_size=1, max_batch_size=9999, **kwargs):
    self._fake_clock = clock
    self._min_batch_size = min_batch_size
    self._max_batch_size = max_batch_size

  def load_model(self):
    if self._fake_clock:
      self._fake_clock.current_time_ns += 500_000_000  # 500ms
    return FakeModel()

  def run_inference(
      self,
      batch: Sequence[int],
      model: FakeModel,
      inference_args=None) -> Iterable[int]:
    if self._fake_clock:
      self._fake_clock.current_time_ns += 3_000_000  # 3 milliseconds
    for example in batch:
      yield model.predict(example)

  def update_model_path(self, model_path: Optional[str] = None):
    pass

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._min_batch_size,
        'max_batch_size': self._max_batch_size
    }


class FakeClock:
  def __init__(self):
    # Start at 10 seconds.
    self.current_time_ns = 10_000_000_000

  def time_ns(self) -> int:
    return self.current_time_ns


class ExtractInferences(beam.DoFn):
  def process(self, prediction_result):
    yield prediction_result.inference


class FakeModelHandlerNeedsBigBatch(FakeModelHandler):
  def run_inference(self, batch, unused_model, inference_args=None):
    if len(batch) < 100:
      raise ValueError('Unexpectedly small batch')
    return batch

  def batch_elements_kwargs(self):
    return {'min_batch_size': 9999}


class FakeModelHandlerFailsOnInferenceArgs(FakeModelHandler):
  def run_inference(self, batch, unused_model, inference_args=None):
    raise ValueError(
        'run_inference should not be called because error should already be '
        'thrown from the validate_inference_args check.')

  def validate_inference_args(self, inference_args: Optional[dict[str, Any]]):
    if inference_args:
      raise ValueError(
          'inference_args were provided, but should be None because this '
          'framework does not expect extra arguments on inferences.')


class FakeModelHandlerExpectedInferenceArgs(FakeModelHandler):
  def run_inference(self, batch, unused_model, inference_args=None):
    if not inference_args:
      raise ValueError('inference_args should exist')
    return batch

  def validate_inference_args(self, inference_args):
    pass


class RunInferenceBaseTest(unittest.TestCase):
  def tearDown(self):
    for p in multiprocessing.active_children():
      if p.is_alive():
        p.terminate()
        p.join(timeout=2)

  def test_run_inference_impl_simple_examples(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(FakeModelHandler())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_dict_model(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(DictModelHandler())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_simple_examples_multi_process_shared(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler(multi_process_shared=True))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_multi_process_shared_spawns_dedicated_processes(self):
    worker_pid = os.getpid()
    dofn = base._RunInferenceDoFn(
        _PidModelHandler(model_copies=2),
        FakeClock(),
        metrics_namespace=None,
        model_tag='pid_test_' + uuid.uuid4().hex)
    dofn.setup()
    results = [dofn.process([i], None, None)[0] for i in range(4)]
    model_pids = {load_pid for load_pid, _ in results}
    self.assertEqual(len(model_pids), 2)
    self.assertNotIn(worker_pid, model_pids)
    for load_pid, infer_pid in results:
      self.assertEqual(load_pid, infer_pid)

  def test_run_inference_multi_process_shared_without_spawning(self):
    worker_pid = os.getpid()
    tag = 'in_proc_pid_test_' + uuid.uuid4().hex
    self.addCleanup(
        lambda: multi_process_shared.MultiProcessShared(
            lambda: None, tag + '0', spawn_process=False).unsafe_hard_delete())
    dofn = base._RunInferenceDoFn(
        _PidModelHandler(spawn_model_process=False),
        FakeClock(),
        metrics_namespace=None,
        model_tag=tag)
    dofn.setup()
    load_pid, infer_pid = dofn.process([0], None, None)[0]
    self.assertEqual(load_pid, worker_pid)
    self.assertEqual(infer_pid, worker_pid)
    # The owning worker gets a local _SingletonProxy (not a BaseProxy) so
    # cyclic GC cannot self-deadlock on the MultiProcessShared accepter.
    self.assertIsInstance(
        dofn._model.all_models()[0].get_auto_proxy_object(),
        multi_process_shared._SingletonProxy)
    # A sibling process still shares the owning worker's model over the proxy.
    ctx = multiprocessing.get_context('spawn')
    queue = ctx.Queue()
    proc = ctx.Process(target=_run_shared_pid_in_sibling, args=(tag, queue))
    proc.start()
    try:
      child_pid, child_load_pid, child_infer_pid = queue.get(timeout=30)
    finally:
      proc.join(timeout=10)
      if proc.is_alive():
        proc.terminate()
        proc.join(timeout=5)
    self.assertEqual(proc.exitcode, 0)
    self.assertNotEqual(child_pid, worker_pid)
    self.assertEqual(child_load_pid, worker_pid)
    self.assertEqual(child_infer_pid, worker_pid)

  def test_run_inference_unpicklable_data_multi_process_shared(self):
    with self.assertRaisesRegex(Exception, 'Pickling error encountered'):
      with TestPipeline() as pipeline:
        _ = (
            pipeline
            | 'start' >> beam.Create([1])
            | base.RunInference(FakeModelHandlerSendsUnpicklableData()))

  def test_is_pickling_error(self):
    self.assertTrue(base._is_pickling_error(pickle.PicklingError('x')))
    self.assertTrue(
        base._is_pickling_error(
            TypeError("cannot pickle '_thread.lock' object")))
    self.assertTrue(
        base._is_pickling_error(
            AttributeError("Can't pickle local object 'f.<locals>.g'")))
    self.assertFalse(base._is_pickling_error(TypeError('unsupported type')))
    self.assertFalse(base._is_pickling_error(ValueError('pickle')))

  def test_run_inference_impl_simple_examples_multi_process_shared_multi_copy(
      self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler(multi_process_shared=True, max_copies=4))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_multi_process_shared_incrementing_multi_copy(
      self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10, 1, 5, 3, 10, 1, 5, 3, 10, 1, 5, 3, 10]
      expected = [1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler(
              multi_process_shared=True,
              max_copies=4,
              incrementing=True,
              max_batch_size=1))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_mps_nobatch_incrementing_multi_copy(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10, 1, 5, 3, 10, 1, 5, 3, 10, 1, 5, 3, 10]
      expected = [1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4]
      batched_examples = [[example] for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(batched_examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler(
              multi_process_shared=True, max_copies=4,
              incrementing=True).with_no_batching())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_keyed_mps_incrementing_multi_copy(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10, 1, 5, 3, 10, 1, 5, 3, 10, 1, 5, 3, 10]
      keyed_examples = [('abc', example) for example in examples]
      expected = [1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4]
      keyed_expected = [('abc', val) for val in expected]
      pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
      actual = pcoll | base.RunInference(
          base.KeyedModelHandler(
              FakeModelHandler(
                  multi_process_shared=True,
                  max_copies=4,
                  incrementing=True,
                  max_batch_size=1)))
      assert_that(actual, equal_to(keyed_expected), label='assert:inferences')

  def test_run_inference_impl_with_keyed_examples(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [(i, example + 1) for i, example in enumerate(examples)]
      pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
      actual = pcoll | base.RunInference(
          base.KeyedModelHandler(FakeModelHandler()))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_with_keyed_examples_many_model_handlers(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [(i, example + 1) for i, example in enumerate(examples)]
      expected[0] = (0, 200)
      pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
      mhs = [
          base.KeyModelMapping([0],
                               FakeModelHandler(
                                   state=200, multi_process_shared=True)),
          base.KeyModelMapping([1, 2, 3],
                               FakeModelHandler(multi_process_shared=True))
      ]
      actual = pcoll | base.RunInference(base.KeyedModelHandler(mhs))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_with_keyed_examples_many_model_handlers_metrics(
      self):
    pipeline = TestPipeline()
    examples = [1, 5, 3, 10]
    metrics_namespace = 'test_namespace'
    keyed_examples = [(i, example) for i, example in enumerate(examples)]
    pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
    mhs = [
        base.KeyModelMapping([0],
                             FakeModelHandler(
                                 state=200, multi_process_shared=True)),
        base.KeyModelMapping([1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    _ = pcoll | base.RunInference(
        base.KeyedModelHandler(mhs), metrics_namespace=metrics_namespace)
    result = pipeline.run()
    result.wait_until_finish()

    metrics_filter = MetricsFilter().with_namespace(namespace=metrics_namespace)
    metrics = result.metrics().query(metrics_filter)
    assert len(metrics['counters']) != 0
    assert len(metrics['distributions']) != 0

    metrics_filter = MetricsFilter().with_name('0-_num_inferences')
    metrics = result.metrics().query(metrics_filter)
    num_inferences_counter_key_0 = metrics['counters'][0]
    self.assertEqual(num_inferences_counter_key_0.committed, 1)

    metrics_filter = MetricsFilter().with_name('1-_num_inferences')
    metrics = result.metrics().query(metrics_filter)
    num_inferences_counter_key_1 = metrics['counters'][0]
    self.assertEqual(num_inferences_counter_key_1.committed, 3)

    metrics_filter = MetricsFilter().with_name('num_inferences')
    metrics = result.metrics().query(metrics_filter)
    num_inferences_counter_aggregate = metrics['counters'][0]
    self.assertEqual(num_inferences_counter_aggregate.committed, 4)

    metrics_filter = MetricsFilter().with_name('0-_failed_batches_counter')
    metrics = result.metrics().query(metrics_filter)
    failed_batches_counter_key_0 = metrics['counters']
    self.assertEqual(len(failed_batches_counter_key_0), 0)

    metrics_filter = MetricsFilter().with_name('failed_batches_counter')
    metrics = result.metrics().query(metrics_filter)
    failed_batches_counter_aggregate = metrics['counters']
    self.assertEqual(len(failed_batches_counter_aggregate), 0)

    metrics_filter = MetricsFilter().with_name(
        '0-_load_model_latency_milli_secs')
    metrics = result.metrics().query(metrics_filter)
    load_latency_dist_key_0 = metrics['distributions'][0]
    self.assertEqual(load_latency_dist_key_0.committed.count, 1)

    metrics_filter = MetricsFilter().with_name('load_model_latency_milli_secs')
    metrics = result.metrics().query(metrics_filter)
    load_latency_dist_aggregate = metrics['distributions'][0]
    self.assertEqual(load_latency_dist_aggregate.committed.count, 2)

  def test_run_inference_impl_with_keyed_examples_many_mhs_max_models_hint(
      self):
    pipeline = TestPipeline()
    examples = [1, 5, 3, 10, 2, 4, 6, 8, 9, 7, 1, 5, 3, 10, 2, 4, 6, 8, 9, 7]
    metrics_namespace = 'test_namespace'
    keyed_examples = [(i, example) for i, example in enumerate(examples)]
    pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
    mhs = [
        base.KeyModelMapping([0, 2, 4, 6, 8],
                             FakeModelHandler(
                                 state=200, multi_process_shared=True)),
        base.KeyModelMapping(
            [1, 3, 5, 7, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19],
            FakeModelHandler(multi_process_shared=True))
    ]
    _ = pcoll | base.RunInference(
        base.KeyedModelHandler(mhs, max_models_per_worker_hint=1),
        metrics_namespace=metrics_namespace)
    result = pipeline.run()
    result.wait_until_finish()

    metrics_filter = MetricsFilter().with_namespace(namespace=metrics_namespace)
    metrics = result.metrics().query(metrics_filter)
    assert len(metrics['counters']) != 0
    assert len(metrics['distributions']) != 0

    metrics_filter = MetricsFilter().with_name('load_model_latency_milli_secs')
    metrics = result.metrics().query(metrics_filter)
    load_latency_dist_aggregate = metrics['distributions'][0]
    # We should flip back and forth between models a bit since
    # max_models_per_worker_hint=1, but we shouldn't thrash forever
    # since most examples belong to the second ModelMapping
    self.assertGreater(load_latency_dist_aggregate.committed.count, 2)
    self.assertLess(load_latency_dist_aggregate.committed.count, 12)

  def test_keyed_many_model_handlers_validation(self):
    def mult_two(example: str) -> int:
      return int(example) * 2

    mhs = [
        base.KeyModelMapping(
            [0],
            FakeModelHandler(
                state=200,
                multi_process_shared=True).with_preprocess_fn(mult_two)),
        base.KeyModelMapping([1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    with self.assertRaises(ValueError):
      base.KeyedModelHandler(mhs)

    mhs = [
        base.KeyModelMapping(
            [0],
            FakeModelHandler(
                state=200,
                multi_process_shared=True).with_postprocess_fn(mult_two)),
        base.KeyModelMapping([1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    with self.assertRaises(ValueError):
      base.KeyedModelHandler(mhs)

    mhs = [
        base.KeyModelMapping([0],
                             FakeModelHandler(
                                 state=200, multi_process_shared=True)),
        base.KeyModelMapping([0, 1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    with self.assertRaises(ValueError):
      base.KeyedModelHandler(mhs)

    mhs = [
        base.KeyModelMapping([],
                             FakeModelHandler(
                                 state=200, multi_process_shared=True)),
        base.KeyModelMapping([0, 1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    with self.assertRaises(ValueError):
      base.KeyedModelHandler(mhs)

  def test_run_inference_keyed_many_mhs_with_pre_and_post_processing(self):
    def mult_two_keyed(element):
      return (element[0], element[1] * 2)

    pipeline = TestPipeline()
    examples = [1, 5, 3, 10]
    keyed_examples = [(i, example) for i, example in enumerate(examples)]
    # Key 0 maps to a stateful model which always returns 200, the remaining
    # keys map to a model which returns example + 1.
    expected = [(0, 400)] + [(i, ((example * 2) + 1) * 2)
                             for i, example in enumerate(examples)][1:]
    mhs = [
        base.KeyModelMapping([0],
                             FakeModelHandler(
                                 state=200, multi_process_shared=True)),
        base.KeyModelMapping([1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
    actual = pcoll | base.RunInference(
        base.KeyedModelHandler(mhs).with_preprocess_fn(
            mult_two_keyed).with_postprocess_fn(mult_two_keyed),
        metrics_namespace='test_namespace')
    assert_that(actual, equal_to(expected), label='assert:inferences')
    result = pipeline.run()
    result.wait_until_finish()

    # Per-key metrics are still reported by the wrapped KeyedModelHandler.
    metrics_filter = MetricsFilter().with_name('0-_num_inferences')
    metrics = result.metrics().query(metrics_filter)
    self.assertEqual(metrics['counters'][0].committed, 1)
    metrics_filter = MetricsFilter().with_name('1-_num_inferences')
    metrics = result.metrics().query(metrics_filter)
    self.assertEqual(metrics['counters'][0].committed, 3)

  def test_run_inference_keyed_many_mhs_with_no_batching(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [(i, example + 1) for i, example in enumerate(examples)]
      expected[0] = (0, 200)
      mhs = [
          base.KeyModelMapping([0],
                               FakeModelHandler(
                                   state=200, multi_process_shared=True)),
          base.KeyModelMapping([1, 2, 3],
                               FakeModelHandler(multi_process_shared=True))
      ]
      # Each element is a pre-batched list of keyed examples.
      pcoll = pipeline | 'start' >> beam.Create([keyed_examples])
      actual = pcoll | base.RunInference(
          base.KeyedModelHandler(mhs).with_no_batching())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_wrapped_keyed_many_mhs_delegates_hooks(self):
    class FakeModelManager:
      def __init__(self):
        self.updates = []

      def update_model_handler(self, key, model_path, previous_key):
        self.updates.append((key, model_path, previous_key))

    wrappers = {
        'preprocess': lambda mh: mh.with_preprocess_fn(lambda x: x),
        'postprocess': lambda mh: mh.with_postprocess_fn(lambda x: x),
        'no_batching': lambda mh: mh.with_no_batching(),
    }
    for name, wrap in wrappers.items():
      with self.subTest(wrapper=name):
        keyed_mh = base.KeyedModelHandler([
            base.KeyModelMapping([0],
                                 FakeModelHandler(multi_process_shared=True)),
            base.KeyModelMapping([1, 2],
                                 FakeModelHandler(multi_process_shared=True))
        ])
        wrapped = wrap(keyed_mh)

        self.assertTrue(wrapped.override_metrics('test_namespace'))
        self.assertEqual(set(keyed_mh._metrics_collectors), {0, 1})
        self.assertIsNotNone(keyed_mh._default_metrics_collector)
        self.assertFalse(wrapped.should_garbage_collect_on_timeout())

        manager = FakeModelManager()
        wrapped.update_model_paths(
            manager,
            [
                base.KeyModelPathMapping(keys=[0], update_path='path/0'),
                base.KeyModelPathMapping(keys=[1, 2], update_path='path/1'),
            ])
        self.assertEqual(manager.updates, [(0, 'path/0', 0), (1, 'path/1', 1)])

  def test_wrapper_model_handlers_delegate_hooks(self):
    class HookRecordingModelHandler(FakeModelHandler):
      def __init__(self):
        super().__init__(multi_process_shared=True)
        self.metrics_namespace = None
        self.model_paths = None
        self.env_vars_set = False

      def override_metrics(self, metrics_namespace=''):
        self.metrics_namespace = metrics_namespace
        return True

      def should_garbage_collect_on_timeout(self):
        return False

      def should_spawn_model_process(self):
        return False

      def update_model_paths(self, model, model_paths=None):
        self.model_paths = model_paths

      def set_environment_vars(self):
        super().set_environment_vars()
        self.env_vars_set = True

    wrappers = {
        'maybe_keyed': base.MaybeKeyedModelHandler,
        'preprocess': lambda mh: mh.with_preprocess_fn(lambda x: x),
        'postprocess': lambda mh: mh.with_postprocess_fn(lambda x: x),
        'no_batching': lambda mh: mh.with_no_batching(),
    }
    for name, wrap in wrappers.items():
      with self.subTest(wrapper=name):
        inner = HookRecordingModelHandler()
        wrapped = wrap(inner)
        self.assertIsInstance(wrapped, base._DelegatingModelHandler)
        self.assertTrue(wrapped.override_metrics('test_namespace'))
        self.assertEqual(inner.metrics_namespace, 'test_namespace')
        self.assertFalse(wrapped.should_garbage_collect_on_timeout())
        self.assertFalse(wrapped.should_spawn_model_process())
        wrapped.update_model_paths(None, 'new/path')
        self.assertEqual(inner.model_paths, 'new/path')
        wrapped.set_environment_vars()
        self.assertTrue(inner.env_vars_set)

    self.assertFalse(
        base.KeyedModelHandler(
            HookRecordingModelHandler()).should_spawn_model_process())
    self.assertTrue(
        base.KeyedModelHandler([
            base.KeyModelMapping(['k1'], HookRecordingModelHandler()),
            base.KeyModelMapping(['k2'], HookRecordingModelHandler()),
        ]).should_spawn_model_process())

  def test_wrapper_model_handlers_override_all_model_handler_methods(self):
    # Wrappers must forward every ModelHandler hook to the handler they wrap,
    # otherwise behavior of the wrapped handler is silently dropped.
    not_forwarded = {
        'with_preprocess_fn',
        'with_postprocess_fn',
        'with_no_batching',
    }
    methods = [
        name for name, _ in inspect.getmembers(
            base.ModelHandler, inspect.isfunction)
        if not name.startswith('_') and name not in not_forwarded
    ]
    for cls in (base._DelegatingModelHandler,
                base.MaybeKeyedModelHandler,
                base._PrebatchedModelHandler,
                base._PreProcessingModelHandler,
                base._PostProcessingModelHandler):
      for name in methods:
        with self.subTest(cls=cls.__name__, method=name):
          self.assertIsNot(
              getattr(cls, name),
              getattr(base.ModelHandler, name),
              f'{cls.__name__} must forward {name}() to the wrapped handler')

  def test_keyed_model_handler_respects_inner_no_batching(self):
    self.assertTrue(
        base.KeyedModelHandler(
            FakeModelHandler().with_no_batching()).should_skip_batching())
    self.assertFalse(
        base.KeyedModelHandler(FakeModelHandler()).should_skip_batching())

    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [(i, example + 1) for i, example in enumerate(examples)]
      # Each element is a pre-batched list of keyed examples.
      pcoll = pipeline | 'start' >> beam.Create(
          [keyed_examples[:2], keyed_examples[2:]])
      actual = pcoll | base.RunInference(
          base.KeyedModelHandler(FakeModelHandler().with_no_batching()))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_keyed_many_mhs_ignores_inner_no_batching_with_warning(self):
    mhs = [
        base.KeyModelMapping(
            [0],
            FakeModelHandler(multi_process_shared=True).with_no_batching()),
        base.KeyModelMapping([1], FakeModelHandler(multi_process_shared=True))
    ]
    with self.assertLogs(level='WARNING') as logs:
      mh = base.KeyedModelHandler(mhs)
    self.assertFalse(mh.should_skip_batching())
    self.assertTrue(any('skips batching' in line for line in logs.output))

  def test_keyed_many_model_handlers_with_model_manager_raises(self):
    mhs = [
        base.KeyModelMapping([0],
                             FakeModelHandler(
                                 state=200, multi_process_shared=True)),
        base.KeyModelMapping([1, 2, 3],
                             FakeModelHandler(multi_process_shared=True))
    ]
    keyed_mh = base.KeyedModelHandler(mhs)
    with self.assertRaisesRegex(ValueError, r'use_model_manager=True'):
      base.RunInference(keyed_mh, use_model_manager=True)

    # Wrapped handlers should be rejected as well.
    with self.assertRaisesRegex(ValueError, r'use_model_manager=True'):
      base.RunInference(
          keyed_mh.with_preprocess_fn(lambda x: x).with_no_batching(),
          use_model_manager=True)

    # Without the model manager, or with a single keyed model, it is allowed.
    base.RunInference(keyed_mh)
    base.RunInference(
        base.KeyedModelHandler(FakeModelHandler()), use_model_manager=True)

  def test_keyed_model_handler_get_num_bytes(self):
    mh = base.KeyedModelHandler(FakeModelHandler(num_bytes_per_element=10))
    batch = [('key1', 1), ('key2', 2), ('key1', 3)]
    expected = len(pickle.dumps(('key1', 'key2', 'key1'))) + 30
    actual = mh.get_num_bytes(batch)
    self.assertEqual(expected, actual)

  def test_keyed_model_handler_multiple_models_get_num_bytes(self):
    mhs = [
        base.KeyModelMapping(['key1'],
                             FakeModelHandler(num_bytes_per_element=10)),
        base.KeyModelMapping(['key2'],
                             FakeModelHandler(num_bytes_per_element=20))
    ]
    mh = base.KeyedModelHandler(mhs)
    batch = [('key1', 1), ('key2', 2), ('key1', 3)]
    expected = len(pickle.dumps(('key1', 'key2', 'key1'))) + 40
    actual = mh.get_num_bytes(batch)
    self.assertEqual(expected, actual)

  def test_run_inference_impl_with_maybe_keyed_examples(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [example + 1 for example in examples]
      keyed_expected = [(i, example + 1) for i, example in enumerate(examples)]
      model_handler = base.MaybeKeyedModelHandler(FakeModelHandler())

      pcoll = pipeline | 'Unkeyed' >> beam.Create(examples)
      actual = pcoll | 'RunUnkeyed' >> base.RunInference(model_handler)
      assert_that(actual, equal_to(expected), label='CheckUnkeyed')

      keyed_pcoll = pipeline | 'Keyed' >> beam.Create(keyed_examples)
      keyed_actual = keyed_pcoll | 'RunKeyed' >> base.RunInference(
          model_handler)
      assert_that(keyed_actual, equal_to(keyed_expected), label='CheckKeyed')

  def test_run_inference_impl_with_keyed_examples_multi_process_shared(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [(i, example + 1) for i, example in enumerate(examples)]
      pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
      actual = pcoll | base.RunInference(
          base.KeyedModelHandler(FakeModelHandler(multi_process_shared=True)))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_impl_with_maybe_keyed_examples_multi_process_shared(
      self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [example + 1 for example in examples]
      keyed_expected = [(i, example + 1) for i, example in enumerate(examples)]
      model_handler = base.MaybeKeyedModelHandler(
          FakeModelHandler(multi_process_shared=True))

      pcoll = pipeline | 'Unkeyed' >> beam.Create(examples)
      actual = pcoll | 'RunUnkeyed' >> base.RunInference(model_handler)
      assert_that(actual, equal_to(expected), label='CheckUnkeyed')

      keyed_pcoll = pipeline | 'Keyed' >> beam.Create(keyed_examples)
      keyed_actual = keyed_pcoll | 'RunKeyed' >> base.RunInference(
          model_handler)
      assert_that(keyed_actual, equal_to(keyed_expected), label='CheckKeyed')

  def test_run_inference_preprocessing(self):
    def mult_two(example: str) -> int:
      return int(example) * 2

    with TestPipeline() as pipeline:
      examples = ["1", "5", "3", "10"]
      expected = [int(example) * 2 + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler().with_preprocess_fn(mult_two))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_prebatched(self):
    with TestPipeline() as pipeline:
      examples = [[1, 5], [3, 10]]
      expected = [int(example) + 1 for batch in examples for example in batch]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(FakeModelHandler().with_no_batching())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_preprocessing_multiple_fns(self):
    def add_one(example: str) -> int:
      return int(example) + 1

    def mult_two(example: int) -> int:
      return example * 2

    with TestPipeline() as pipeline:
      examples = ["1", "5", "3", "10"]
      expected = [(int(example) + 1) * 2 + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler().with_preprocess_fn(mult_two).with_preprocess_fn(
              add_one))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_postprocessing(self):
    def mult_two(example: int) -> str:
      return str(example * 2)

    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [str((example + 1) * 2) for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler().with_postprocess_fn(mult_two))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_postprocessing_multiple_fns(self):
    def add_one(example: int) -> str:
      return str(int(example) + 1)

    def mult_two(example: int) -> int:
      return example * 2

    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [str(((example + 1) * 2) + 1) for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandler().with_postprocess_fn(mult_two).with_postprocess_fn(
              add_one))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_preprocessing_dlq(self):
    def mult_two(example: str) -> int:
      if example == "5":
        raise Exception("TEST")
      return int(example) * 2

    with TestPipeline() as pipeline:
      examples = ["1", "5", "3", "10"]
      expected = [3, 7, 21]
      expected_bad = ["5"]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeModelHandler().with_preprocess_fn(mult_two)
          ).with_exception_handling()
      assert_that(main, equal_to(expected), label='assert:inferences')
      assert_that(
          other.failed_inferences, equal_to([]), label='assert:bad_infer')

      # bad will be in form [element, error]. Just pull out bad element.
      bad_without_error = other.failed_preprocessing[0] | beam.Map(
          lambda x: x[0])
      assert_that(
          bad_without_error, equal_to(expected_bad), label='assert:failures')

  def test_run_inference_postprocessing_dlq(self):
    def mult_two(example: int) -> str:
      if example == 6:
        raise Exception("TEST")
      return str(example * 2)

    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = ["4", "8", "22"]
      expected_bad = [6]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeModelHandler().with_postprocess_fn(mult_two)
          ).with_exception_handling()
      assert_that(main, equal_to(expected), label='assert:inferences')
      assert_that(
          other.failed_inferences, equal_to([]), label='assert:bad_infer')

      # bad will be in form [element, error]. Just pull out bad element.
      bad_without_error = other.failed_postprocessing[0] | beam.Map(
          lambda x: x[0])
      assert_that(
          bad_without_error, equal_to(expected_bad), label='assert:failures')

  def test_run_inference_pre_and_post_processing_dlq(self):
    def mult_two_pre(example: str) -> int:
      if example == "5":
        raise Exception("TEST")
      return int(example) * 2

    def mult_two_post(example: int) -> str:
      if example == 7:
        raise Exception("TEST")
      return str(example * 2)

    with TestPipeline() as pipeline:
      examples = ["1", "5", "3", "10"]
      expected = ["6", "42"]
      expected_bad_pre = ["5"]
      expected_bad_post = [7]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeModelHandler().with_preprocess_fn(
            mult_two_pre
            ).with_postprocess_fn(
              mult_two_post
              )).with_exception_handling()
      assert_that(main, equal_to(expected), label='assert:inferences')
      assert_that(
          other.failed_inferences, equal_to([]), label='assert:bad_infer')

      # bad will be in form [elements, error]. Just pull out bad element.
      bad_without_error_pre = other.failed_preprocessing[0] | beam.Map(
          lambda x: x[0])
      assert_that(
          bad_without_error_pre,
          equal_to(expected_bad_pre),
          label='assert:failures_pre')

      # bad will be in form [elements, error]. Just pull out bad element.
      bad_without_error_post = other.failed_postprocessing[0] | beam.Map(
          lambda x: x[0])
      assert_that(
          bad_without_error_post,
          equal_to(expected_bad_post),
          label='assert:failures_post')

  def test_run_inference_keyed_pre_and_post_processing(self):
    def mult_two(element):
      return (element[0], element[1] * 2)

    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [(i, ((example * 2) + 1) * 2)
                  for i, example in enumerate(examples)]
      pcoll = pipeline | 'start' >> beam.Create(keyed_examples)
      actual = pcoll | base.RunInference(
          base.KeyedModelHandler(FakeModelHandler()).with_preprocess_fn(
              mult_two).with_postprocess_fn(mult_two))
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_maybe_keyed_pre_and_post_processing(self):
    def mult_two(element):
      return element * 2

    def mult_two_keyed(element):
      return (element[0], element[1] * 2)

    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      keyed_examples = [(i, example) for i, example in enumerate(examples)]
      expected = [((2 * example) + 1) * 2 for example in examples]
      keyed_expected = [(i, ((2 * example) + 1) * 2)
                        for i, example in enumerate(examples)]
      model_handler = base.MaybeKeyedModelHandler(FakeModelHandler())

      pcoll = pipeline | 'Unkeyed' >> beam.Create(examples)
      actual = pcoll | 'RunUnkeyed' >> base.RunInference(
          model_handler.with_preprocess_fn(mult_two).with_postprocess_fn(
              mult_two))
      assert_that(actual, equal_to(expected), label='CheckUnkeyed')

      keyed_pcoll = pipeline | 'Keyed' >> beam.Create(keyed_examples)
      keyed_actual = keyed_pcoll | 'RunKeyed' >> base.RunInference(
          model_handler.with_preprocess_fn(mult_two_keyed).with_postprocess_fn(
              mult_two_keyed))
      assert_that(keyed_actual, equal_to(keyed_expected), label='CheckKeyed')

  def test_run_inference_impl_dlq(self):
    with TestPipeline() as pipeline:
      examples = [1, 'TEST', 3, 10, 'TEST2']
      expected_good = [2, 4, 11]
      expected_bad = ['TEST', 'TEST2']
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeModelHandler(
            min_batch_size=1,
            max_batch_size=1
          )).with_exception_handling()
      assert_that(main, equal_to(expected_good), label='assert:inferences')

      # bad.failed_inferences will be in form [batch[elements], error].
      # Just pull out bad element.
      bad_without_error = other.failed_inferences | beam.Map(lambda x: x[0][0])
      assert_that(
          bad_without_error, equal_to(expected_bad), label='assert:failures')

  def test_run_inference_timeout_on_load_dlq(self):
    with TestPipeline() as pipeline:
      examples = [1, 2]
      expected_good = []
      expected_bad = [1, 2]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeSlowModelHandler(10)).with_exception_handling(timeout=2)
      assert_that(main, equal_to(expected_good), label='assert:inferences')

      # bad.failed_inferences will be in form [batch[elements], error].
      # Just pull out bad element.
      bad_without_error = other.failed_inferences | beam.Map(lambda x: x[0][0])
      assert_that(
          bad_without_error, equal_to(expected_bad), label='assert:failures')

  def test_run_inference_timeout_on_inference_dlq(self):
    with TestPipeline() as pipeline:
      examples = [10, 11]
      expected_good = []
      expected_bad = [10, 11]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeSlowModelHandler(0)).with_exception_handling(timeout=5)
      assert_that(main, equal_to(expected_good), label='assert:inferences')

      # bad.failed_inferences will be in form [batch[elements], error].
      # Just pull out bad element.
      bad_without_error = other.failed_inferences | beam.Map(lambda x: x[0][0])
      assert_that(
          bad_without_error, equal_to(expected_bad), label='assert:failures')

  def test_run_inference_timeout_not_hit(self):
    with TestPipeline() as pipeline:
      examples = [1, 2]
      expected_good = [1, 2]
      expected_bad = []
      pcoll = pipeline | 'start' >> beam.Create(examples)
      main, other = pcoll | base.RunInference(
          FakeSlowModelHandler(3)).with_exception_handling(timeout=500)
      assert_that(main, equal_to(expected_good), label='assert:inferences')

      # bad.failed_inferences will be in form [batch[elements], error].
      # Just pull out bad element.
      bad_without_error = other.failed_inferences | beam.Map(lambda x: x[0][0])
      assert_that(
          bad_without_error, equal_to(expected_bad), label='assert:failures')

  @pytest.mark.no_xdist
  @unittest.skipIf(
      sys.platform == "win32" or sys.version_info < (3, 11),
      "This test relies on the __del__ lifecycle method, but __del__ does " +
      "not get invoked in the same way on older versions of Python or on " +
      "windows, breaking this test. See " +
      "github.com/python/cpython/issues/87950#issuecomment-1807570983 " +
      "for example.")
  def test_run_inference_timeout_does_garbage_collection(self):
    with tempfile.TemporaryDirectory() as tmp_dirname:
      tmp_path = os.path.join(tmp_dirname, 'tmp_filename')
      expected_file_contents = 'Deleted FakeSlowModel'
      with TestPipeline() as pipeline:
        # Start with bad example which gets timed out.
        # Then provide plenty of time (> 2 * timeout grace period) for GC to
        # happen. The 20s timeout gives sufficient headroom for reloading the
        # spawned MultiProcessShared child process inside the timeout budget
        # on loaded CI runners.
        examples = [35] + [1] * 45
        expected_good = [1] * 45
        expected_bad = [35]
        pcoll = pipeline | 'start' >> beam.Create(examples)
        main, other = pcoll | base.RunInference(
            FakeSlowModelHandler(
              0, True, tmp_path)).with_exception_handling(timeout=20)

        assert_that(main, equal_to(expected_good), label='assert:inferences')

        # # bad.failed_inferences will be in form [batch[elements], error].
        # # Just pull out bad element.
        bad_without_error = other.failed_inferences | beam.Map(
            lambda x: x[0][0])
        assert_that(
            bad_without_error, equal_to(expected_bad), label='assert:failures')

      with open(tmp_path) as f:
        s = f.read()
        self.assertEqual(s, expected_file_contents)

  def test_run_inference_impl_inference_args(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      inference_args = {'key': True}
      actual = pcoll | base.RunInference(
          FakeModelHandlerExpectedInferenceArgs(),
          inference_args=inference_args)
      assert_that(actual, equal_to(examples), label='assert:inferences')

  def test_run_inference_metrics_with_custom_namespace(self):
    metrics_namespace = 'my_custom_namespace'
    pipeline = TestPipeline()
    examples = [1, 5, 3, 10]
    pcoll = pipeline | 'start' >> beam.Create(examples)
    _ = pcoll | base.RunInference(
        FakeModelHandler(), metrics_namespace=metrics_namespace)
    result = pipeline.run()
    result.wait_until_finish()

    metrics_filter = MetricsFilter().with_namespace(namespace=metrics_namespace)
    metrics = result.metrics().query(metrics_filter)
    assert len(metrics['counters']) != 0
    assert len(metrics['distributions']) != 0

    metrics_filter = MetricsFilter().with_namespace(namespace='fake_namespace')
    metrics = result.metrics().query(metrics_filter)
    assert len(metrics['counters']) == len(metrics['distributions']) == 0

  def test_unexpected_inference_args_passed(self):
    with self.assertRaisesRegex(ValueError, r'inference_args were provided'):
      with TestPipeline() as pipeline:
        examples = [1, 5, 3, 10]
        pcoll = pipeline | 'start' >> beam.Create(examples)
        inference_args = {'key': True}
        _ = pcoll | base.RunInference(
            FakeModelHandlerFailsOnInferenceArgs(),
            inference_args=inference_args)

  def test_increment_failed_batches_counter(self):
    with self.assertRaises(ValueError):
      # TODO(https://github.com/apache/beam/issues/34549): This test relies on
      # metrics filtering which doesn't work on Prism yet because Prism renames
      # steps (e.g. "Do" becomes "ref_AppliedPTransform_Do_7").
      # https://github.com/apache/beam/blob/5f9cd73b7c9a2f37f83971ace3a399d633201dd1/sdks/python/apache_beam/runners/portability/fn_api_runner/fn_runner.py#L1590
      with TestPipeline('FnApiRunner') as pipeline:
        examples = [7]
        pcoll = pipeline | 'start' >> beam.Create(examples)
        _ = pcoll | base.RunInference(FakeModelHandlerExpectedInferenceArgs())
        run_result = pipeline.run()
        run_result.wait_until_finish()

        metric_results = (
            run_result.metrics().query(
                MetricsFilter().with_name('failed_batches_counter')))
        num_failed_batches_counter = metric_results['counters'][0]
        self.assertEqual(num_failed_batches_counter.committed, 3)
        # !!!: The above will need to be updated if retry behavior changes

  def test_failed_batches_counter_no_failures(self):
    pipeline = TestPipeline()
    examples = [7]
    pcoll = pipeline | 'start' >> beam.Create(examples)
    inference_args = {'key': True}
    _ = pcoll | base.RunInference(
        FakeModelHandlerExpectedInferenceArgs(), inference_args=inference_args)
    run_result = pipeline.run()
    run_result.wait_until_finish()

    metric_results = (
        run_result.metrics().query(
            MetricsFilter().with_name('failed_batches_counter')))
    self.assertEqual(len(metric_results['counters']), 0)

  def test_counted_metrics(self):
    pipeline = TestPipeline()
    examples = [1, 5, 3, 10]
    pcoll = pipeline | 'start' >> beam.Create(examples)
    _ = pcoll | base.RunInference(FakeModelHandler())
    run_result = pipeline.run()
    run_result.wait_until_finish()

    metric_results = (
        run_result.metrics().query(MetricsFilter().with_name('num_inferences')))
    num_inferences_counter = metric_results['counters'][0]
    self.assertEqual(num_inferences_counter.committed, 4)

    inference_request_batch_size = run_result.metrics().query(
        MetricsFilter().with_name('inference_request_batch_size'))
    self.assertTrue(inference_request_batch_size['distributions'])
    self.assertEqual(
        inference_request_batch_size['distributions'][0].result.sum, 4)
    inference_request_batch_byte_size = run_result.metrics().query(
        MetricsFilter().with_name('inference_request_batch_byte_size'))
    self.assertTrue(inference_request_batch_byte_size['distributions'])
    self.assertGreaterEqual(
        inference_request_batch_byte_size['distributions'][0].result.sum,
        len(pickle.dumps(examples)))
    inference_request_batch_byte_size = run_result.metrics().query(
        MetricsFilter().with_name('model_byte_size'))
    self.assertTrue(inference_request_batch_byte_size['distributions'])

  def test_timing_metrics(self):
    pipeline = TestPipeline()
    examples = [1, 5, 3, 10]
    pcoll = pipeline | 'start' >> beam.Create(examples)
    fake_clock = FakeClock()
    _ = pcoll | base.RunInference(
        FakeModelHandler(clock=fake_clock), clock=fake_clock)
    res = pipeline.run()
    res.wait_until_finish()

    metric_results = (
        res.metrics().query(
            MetricsFilter().with_name('inference_batch_latency_micro_secs')))
    batch_latency = metric_results['distributions'][0]
    self.assertEqual(batch_latency.result.count, 3)
    self.assertEqual(batch_latency.result.mean, 3000)

    metric_results = (
        res.metrics().query(
            MetricsFilter().with_name('load_model_latency_milli_secs')))
    load_model_latency = metric_results['distributions'][0]
    self.assertEqual(load_model_latency.result.count, 1)
    self.assertEqual(load_model_latency.result.mean, 500)

  @unittest.skipIf(
      sys.platform == 'win32',
      'The resource module is not available on Windows.')
  def test_no_resource_warning_when_model_manager_unavailable(self):
    # ModelManager needs optional dependencies (e.g. torch). RunInference should
    # still measure model memory with `resource` when ModelManager is missing.
    with unittest.mock.patch.object(base, 'ModelManager', None), \
        unittest.mock.patch.object(base.logging, 'warning') as mock_warning:
      with TestPipeline() as pipeline:
        _ = (
            pipeline
            | beam.Create([1, 5, 3, 10])
            | base.RunInference(FakeModelHandler()))
    messages = [str(call) for call in mock_warning.call_args_list]
    self.assertFalse(
        any('Resource module is not available' in m for m in messages),
        messages)

  def test_forwards_batch_args(self):
    examples = list(range(100))
    with TestPipeline('FnApiRunner') as pipeline:
      pcoll = pipeline | 'start' >> beam.Create(examples, reshuffle=False)
      actual = pcoll | base.RunInference(FakeModelHandlerNeedsBigBatch())
      assert_that(actual, equal_to(examples), label='assert:inferences')

  def test_run_inference_unkeyed_examples_with_keyed_model_handler(self):
    pipeline = TestPipeline()
    with self.assertRaisesRegex(Exception, "object is not iterable"):
      examples = [1, 3, 5]
      model_handler = base.KeyedModelHandler(FakeModelHandler())
      _ = (
          pipeline | 'Unkeyed' >> beam.Create(examples)
          | 'RunUnkeyed' >> base.RunInference(model_handler))
      pipeline.run().wait_until_finish()

  def test_run_inference_keyed_examples_with_unkeyed_model_handler(self):
    pipeline = TestPipeline()
    examples = [1, 3, 5]
    keyed_examples = [(i, example) for i, example in enumerate(examples)]
    model_handler = FakeModelHandler()
    with self.assertRaisesRegex(Exception, "can only concatenate tuple"):
      _ = (
          pipeline | 'keyed' >> beam.Create(keyed_examples)
          | 'RunKeyed' >> base.RunInference(model_handler))
      pipeline.run()

  def test_model_handler_compatibility(self):
    # ** IMPORTANT ** Do not change this test to make your PR pass without
    # first reading below.
    # Be certain that the modification will not break third party
    # implementations of ModelHandler.
    # See issue https://github.com/apache/beam/issues/23484
    # If this test fails, likely third party implementations of
    # ModelHandler will break.
    class ThirdPartyHandler(base.ModelHandler[int, int, FakeModel]):
      def __init__(self, custom_parameter=None):
        pass

      def load_model(self) -> FakeModel:
        return FakeModel()

      def run_inference(
          self,
          batch: Sequence[int],
          model: FakeModel,
          inference_args: Optional[dict[str, Any]] = None) -> Iterable[int]:
        yield 0

      def get_num_bytes(self, batch: Sequence[int]) -> int:
        return 1

      def get_metrics_namespace(self) -> str:
        return 'ThirdParty'

      def get_resource_hints(self) -> dict:
        return {}

      def batch_elements_kwargs(self) -> Mapping[str, Any]:
        return {}

      def validate_inference_args(
          self, inference_args: Optional[dict[str, Any]]):
        pass

    # This test passes if calling these methods does not cause
    # any runtime exceptions.
    third_party_model_handler = ThirdPartyHandler(custom_parameter=0)
    fake_model = third_party_model_handler.load_model()
    third_party_model_handler.run_inference([], fake_model)
    fake_inference_args = {'some_arg': 1}
    third_party_model_handler.run_inference([],
                                            fake_model,
                                            inference_args=fake_inference_args)
    third_party_model_handler.get_num_bytes([1, 2, 3])
    third_party_model_handler.get_metrics_namespace()
    third_party_model_handler.get_resource_hints()
    third_party_model_handler.batch_elements_kwargs()
    third_party_model_handler.validate_inference_args({})

  def test_run_inference_prediction_result_with_model_id(self):
    examples = [1, 5, 3, 10]
    expected = [
        base.PredictionResult(
            example=example,
            inference=example + 1,
            model_id='fake_model_id_default') for example in examples
    ]
    with TestPipeline() as pipeline:
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          FakeModelHandlerReturnsPredictionResult())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_run_inference_with_iterable_side_input(self):
    test_pipeline = TestPipeline()
    side_input = (
        test_pipeline | "CreateDummySideInput" >> beam.Create(
            [base.ModelMetadata(1, 1), base.ModelMetadata(2, 2)])
        | "ApplySideInputWindow" >> beam.WindowInto(
            window.GlobalWindows(),
            trigger=trigger.Repeatedly(trigger.AfterProcessingTime(1)),
            accumulation_mode=trigger.AccumulationMode.DISCARDING))

    test_pipeline.options.view_as(StandardOptions).streaming = True
    with self.assertRaises(Exception) as e:
      _ = (
          test_pipeline
          | beam.Create([1, 2, 3, 4])
          | base.RunInference(
              FakeModelHandler(), model_metadata_pcoll=side_input))
      test_pipeline.run()

    msg = str(e.exception)
    self.assertIn('singleton', msg, msg='Expected singleton view error')
    self.assertIn('more than one', msg, msg='Expected multiple-elements error')

  def test_run_inference_with_iterable_side_input_multi_process_shared(self):
    test_pipeline = TestPipeline()
    side_input = (
        test_pipeline | "CreateDummySideInput" >> beam.Create(
            [base.ModelMetadata(1, 1), base.ModelMetadata(2, 2)])
        | "ApplySideInputWindow" >> beam.WindowInto(
            window.GlobalWindows(),
            trigger=trigger.Repeatedly(trigger.AfterProcessingTime(1)),
            accumulation_mode=trigger.AccumulationMode.DISCARDING))

    test_pipeline.options.view_as(StandardOptions).streaming = True
    with self.assertRaises(Exception) as e:
      _ = (
          test_pipeline
          | beam.Create([1, 2, 3, 4])
          | base.RunInference(
              FakeModelHandler(multi_process_shared=True),
              model_metadata_pcoll=side_input))
      test_pipeline.run()

    msg = str(e.exception)
    self.assertIn('singleton', msg, msg='Expected singleton view error')
    self.assertIn('more than one', msg, msg='Expected multiple-elements error')

  def test_run_inference_empty_side_input(self):
    model_handler = FakeModelHandlerReturnsPredictionResult()
    main_input_elements = [1, 2]
    with TestPipeline(is_integration_test=False) as pipeline:
      side_pcoll = pipeline | "side" >> beam.Create([])
      result_pcoll = (
          pipeline
          | beam.Create(main_input_elements)
          | base.RunInference(model_handler, model_metadata_pcoll=side_pcoll))
      expected = [
          base.PredictionResult(ele, ele + 1, 'fake_model_id_default')
          for ele in main_input_elements
      ]

      assert_that(result_pcoll, equal_to(expected))

  def _count_update_model_calls(self):
    """Returns per-DoFn-instance update_model() call counts and a patcher.

    The counts are only collected when the pipeline runs in this process,
    e.g. on FnApiRunner.
    """
    calls: dict[str, int] = {}
    original_update_model = base._RunInferenceDoFn.update_model

    def counting_update_model(dofn, *args, **kwargs):
      instance_id = dofn.__dict__.setdefault(
          '_test_instance_id', uuid.uuid4().hex)
      calls[instance_id] = calls.get(instance_id, 0) + 1
      return original_update_model(dofn, *args, **kwargs)

    return calls, unittest.mock.patch.object(
        base._RunInferenceDoFn, 'update_model', counting_update_model)

  def test_run_inference_empty_side_input_loads_model_once(self):
    examples = list(range(10))
    update_model_calls, count_calls = self._count_update_model_calls()
    with count_calls, TestPipeline('FnApiRunner') as pipeline:
      side_pcoll = pipeline | 'side' >> beam.Create([])
      result_pcoll = (
          pipeline
          | beam.Create(examples)
          | base.RunInference(
              FakeModelHandler(min_batch_size=1, max_batch_size=1),
              model_metadata_pcoll=side_pcoll))
      assert_that(result_pcoll, equal_to([e + 1 for e in examples]))

    # The model is loaded once per DoFn instance, not once per batch.
    self.assertTrue(update_model_calls)
    self.assertEqual({1}, set(update_model_calls.values()))

  def test_run_inference_side_input_in_batch(self):
    first_ts = math.floor(time.time()) - 30
    interval = 7

    sample_main_input_elements = ([
        first_ts - 2,
        first_ts + 1,
        first_ts + 8,
        first_ts + 15,
        first_ts + 22,
    ])

    sample_side_input_elements = [
        (first_ts + 1, base.ModelMetadata(model_id='', model_name='')),
        # if model_id is empty string, we use the default model
        # handler model URI.
        (
            first_ts + 8,
            base.ModelMetadata(
                model_id='fake_model_id_1', model_name='fake_model_id_1')),
        (
            first_ts + 15,
            base.ModelMetadata(
                model_id='fake_model_id_2', model_name='fake_model_id_2'))
    ]

    model_handler = FakeModelHandlerReturnsPredictionResult()

    # applying GroupByKey to utilize windowing according to
    # https://beam.apache.org/documentation/programming-guide/#windowing-bounded-collections
    class _EmitElement(beam.DoFn):
      def process(self, element):
        for e in element:
          yield e

    # This test relies on poorly defined side input semantics which vary
    # across runners (including prism). Pinning to FnApiRunner which
    # consistently guarantees output.
    with TestPipeline('FnApiRunner') as pipeline:
      side_input = (
          pipeline
          |
          "CreateSideInputElements" >> beam.Create(sample_side_input_elements)
          | beam.Map(lambda x: TimestampedValue(x[1], x[0]))
          | beam.WindowInto(
              window.FixedWindows(interval),
              accumulation_mode=trigger.AccumulationMode.DISCARDING)
          | beam.Map(lambda x: ('key', x))
          | beam.GroupByKey()
          | beam.Map(lambda x: x[1])
          | "EmitSideInput" >> beam.ParDo(_EmitElement()))

      result_pcoll = (
          pipeline
          | beam.Create(sample_main_input_elements)
          | "MapTimeStamp" >> beam.Map(lambda x: TimestampedValue(x, x))
          | "ApplyWindow" >> beam.WindowInto(window.FixedWindows(interval))
          | beam.Map(lambda x: ('key', x))
          | "MainInputGBK" >> beam.GroupByKey()
          | beam.Map(lambda x: x[1])
          | beam.ParDo(_EmitElement())
          | "RunInference" >> base.RunInference(
              model_handler, model_metadata_pcoll=side_input))

      expected_model_id_order = [
          'fake_model_id_default',
          'fake_model_id_default',
          'fake_model_id_1',
          'fake_model_id_2',
          'fake_model_id_2'
      ]
      expected_result = [
          base.PredictionResult(
              example=sample_main_input_elements[i],
              inference=sample_main_input_elements[i] + 1,
              model_id=expected_model_id_order[i]) for i in range(5)
      ]

      assert_that(result_pcoll, equal_to(expected_result))

  def test_run_inference_side_input_in_batch_per_key_models(self):
    first_ts = math.floor(time.time()) - 30
    interval = 7

    sample_main_input_elements = ([
        ('key1', first_ts - 2),
        ('key2', first_ts + 1),
        ('key2', first_ts + 8),
        ('key1', first_ts + 15),
        ('key2', first_ts + 22),
        ('key1', first_ts + 29),
    ])

    sample_side_input_elements = [
        (
            first_ts + 1,
            [
                base.KeyModelPathMapping(
                    keys=['key1'], update_path='fake_model_id_default'),
                base.KeyModelPathMapping(
                    keys=['key2'], update_path='fake_model_id_default')
            ]),
        # if model_id is empty string, we use the default model
        # handler model URI.
        (
            first_ts + 8,
            [
                base.KeyModelPathMapping(
                    keys=['key1'], update_path='fake_model_id_1'),
                base.KeyModelPathMapping(
                    keys=['key2'], update_path='fake_model_id_default')
            ]),
        (
            first_ts + 15,
            [
                base.KeyModelPathMapping(
                    keys=['key1'], update_path='fake_model_id_1'),
                base.KeyModelPathMapping(
                    keys=['key2'], update_path='fake_model_id_2')
            ]),
    ]

    model_handler = base.KeyedModelHandler([
        base.KeyModelMapping(['key1'],
                             FakeModelHandlerReturnsPredictionResult(
                                 multi_process_shared=True, state=True)),
        base.KeyModelMapping(['key2'],
                             FakeModelHandlerReturnsPredictionResult(
                                 multi_process_shared=True, state=True))
    ])

    class _EmitElement(beam.DoFn):
      def process(self, element):
        for e in element:
          yield e

    # This test relies on poorly defined side input semantics which vary
    # across runners (including prism). Pinning to FnApiRunner which
    # consistently guarantees output.
    with TestPipeline('FnApiRunner') as pipeline:
      side_input = (
          pipeline
          |
          "CreateSideInputElements" >> beam.Create(sample_side_input_elements)
          | beam.Map(lambda x: TimestampedValue(x[1], x[0]))
          | beam.WindowInto(
              window.FixedWindows(interval),
              accumulation_mode=trigger.AccumulationMode.DISCARDING)
          | beam.Map(lambda x: ('key', x))
          | beam.GroupByKey()
          | beam.Map(lambda x: x[1])
          | "EmitSideInput" >> beam.ParDo(_EmitElement()))

      result_pcoll = (
          pipeline
          | beam.Create(sample_main_input_elements)
          | "MapTimeStamp" >> beam.Map(lambda x: TimestampedValue(x, x[1]))
          | "ApplyWindow" >> beam.WindowInto(window.FixedWindows(interval))
          | "RunInference" >> base.RunInference(
              model_handler, model_metadata_pcoll=side_input)
          | beam.Map(lambda x: x[1]))

      expected_model_id_order = [
          'fake_model_id_default',
          'fake_model_id_default',
          'fake_model_id_default',
          'fake_model_id_1',
          'fake_model_id_2',
          'fake_model_id_1',
      ]

      expected_inferences = [
          0,
          0,
          1,
          0,
          0,
          1,
      ]

      expected_result = [
          base.PredictionResult(
              example=sample_main_input_elements[i][1],
              inference=expected_inferences[i],
              model_id=expected_model_id_order[i])
          for i in range(len(expected_inferences))
      ]

      assert_that(result_pcoll, equal_to(expected_result))

  def test_run_inference_side_input_in_batch_per_key_models_split_cohort(self):
    first_ts = math.floor(time.time()) - 30
    interval = 7

    sample_main_input_elements = ([
        ('key1', first_ts - 2),
        ('key2', first_ts + 1),
        ('key1', first_ts + 8),
        ('key2', first_ts + 15),
        ('key1', first_ts + 22),
    ])

    sample_side_input_elements = [
        (
            first_ts + 1,
            [
                base.KeyModelPathMapping(
                    keys=['key1', 'key2'], update_path='fake_model_id_default')
            ]),
        # if model_id is empty string, we use the default model
        # handler model URI.
        (
            first_ts + 8,
            [
                base.KeyModelPathMapping(
                    keys=['key1'], update_path='fake_model_id_1'),
                base.KeyModelPathMapping(
                    keys=['key2'], update_path='fake_model_id_default')
            ]),
        (
            first_ts + 15,
            [
                base.KeyModelPathMapping(
                    keys=['key1'], update_path='fake_model_id_1'),
                base.KeyModelPathMapping(
                    keys=['key2'], update_path='fake_model_id_2')
            ]),
    ]

    model_handler = base.KeyedModelHandler([
        base.KeyModelMapping(
            ['key1', 'key2'],
            FakeModelHandlerReturnsPredictionResult(multi_process_shared=True))
    ])

    class _EmitElement(beam.DoFn):
      def process(self, element):
        for e in element:
          yield e

    # This test relies on poorly defined side input semantics which vary
    # across runners (including prism). Pinning to FnApiRunner which
    # consistently guarantees output.
    with TestPipeline('FnApiRunner') as pipeline:
      side_input = (
          pipeline
          |
          "CreateSideInputElements" >> beam.Create(sample_side_input_elements)
          | beam.Map(lambda x: TimestampedValue(x[1], x[0]))
          | beam.WindowInto(
              window.FixedWindows(interval),
              accumulation_mode=trigger.AccumulationMode.DISCARDING)
          | beam.Map(lambda x: ('key', x))
          | beam.GroupByKey()
          | beam.Map(lambda x: x[1])
          | "EmitSideInput" >> beam.ParDo(_EmitElement()))

      result_pcoll = (
          pipeline
          | beam.Create(sample_main_input_elements)
          | "MapTimeStamp" >> beam.Map(lambda x: TimestampedValue(x, x[1]))
          | "ApplyWindow" >> beam.WindowInto(window.FixedWindows(interval))
          | "RunInference" >> base.RunInference(
              model_handler, model_metadata_pcoll=side_input)
          | beam.Map(lambda x: x[1]))

      expected_model_id_order = [
          'fake_model_id_default',
          'fake_model_id_default',
          'fake_model_id_1',
          'fake_model_id_2',
          'fake_model_id_1'
      ]
      expected_result = [
          base.PredictionResult(
              example=sample_main_input_elements[i][1],
              inference=sample_main_input_elements[i][1] + 1,
              model_id=expected_model_id_order[i]) for i in range(5)
      ]

      assert_that(result_pcoll, equal_to(expected_result))

  def test_run_inference_side_input_per_key_models_used_from_first_batch(self):
    model_handler = SingleElementBatchesKeyedModelHandler([
        base.KeyModelMapping(['key1'],
                             FakeModelHandlerWithPath('original/key1')),
        base.KeyModelMapping(['key2'],
                             FakeModelHandlerWithPath('original/key2')),
    ])
    key_model_paths = [
        base.KeyModelPathMapping(keys=['key1'], update_path='updated/key1'),
        base.KeyModelPathMapping(keys=['key2'], update_path='updated/key2'),
    ]
    examples = [('key1', 1), ('key2', 2), ('key1', 3), ('key2', 4)]
    update_model_calls, count_calls = self._count_update_model_calls()
    with count_calls, TestPipeline('FnApiRunner') as pipeline:
      side_input = pipeline | 'SideInput' >> beam.Create([key_model_paths])
      result_pcoll = (
          pipeline
          | 'Examples' >> beam.Create(examples)
          | base.RunInference(model_handler, model_metadata_pcoll=side_input))
      # Every example, including the ones in the first batch, is served by
      # the model loaded from the path given in the side input.
      assert_that(
          result_pcoll,
          equal_to([(key, 'updated/' + key) for key, _ in examples]))

    # The unchanged mapping is applied once per DoFn instance, not per batch.
    self.assertTrue(update_model_calls)
    self.assertEqual({1}, set(update_model_calls.values()))

  def test_side_input_model_reloaded_after_invalidation(self):
    dofn = base._RunInferenceDoFn(
        FakeModelHandler(multi_process_shared=True),
        FakeClock(),
        metrics_namespace=None,
        load_model_at_runtime=True,
        model_tag='test_model_' + uuid.uuid4().hex)
    dofn.setup()
    model_id = 'side_input_model_' + uuid.uuid4().hex
    side_input = base.ModelMetadata(model_id=model_id, model_name='model')
    self.assertEqual([2], dofn.process([1], None, side_input))
    self.assertEqual(model_id, dofn._cur_tag)

    # Simulate an inference timeout: the model is marked invalid and, since
    # its grace period is 0s here, deleted in finish_bundle().
    dofn._model_metadata.try_mark_current_model_invalid(0)
    dofn.finish_bundle()

    # The same side input value reloads the model under a new tag instead of
    # serving the deleted one.
    self.assertEqual([3], dofn.process([2], None, side_input))
    self.assertEqual(f'{model_id}_reload_1', dofn._cur_tag)

  def test_run_inference_side_input_in_batch_multi_process_shared(self):
    first_ts = math.floor(time.time()) - 30
    interval = 7

    sample_main_input_elements = ([
        first_ts - 2,
        first_ts + 1,
        first_ts + 8,
        first_ts + 15,
        first_ts + 22,
    ])

    sample_side_input_elements = [
        (first_ts + 1, base.ModelMetadata(model_id='', model_name='')),
        # if model_id is empty string, we use the default model
        # handler model URI.
        (
            first_ts + 8,
            base.ModelMetadata(
                model_id='fake_model_id_1', model_name='fake_model_id_1')),
        (
            first_ts + 15,
            base.ModelMetadata(
                model_id='fake_model_id_2', model_name='fake_model_id_2'))
    ]

    model_handler = FakeModelHandlerReturnsPredictionResult(
        multi_process_shared=True)

    # applying GroupByKey to utilize windowing according to
    # https://beam.apache.org/documentation/programming-guide/#windowing-bounded-collections
    class _EmitElement(beam.DoFn):
      def process(self, element):
        for e in element:
          yield e

    # This test relies on poorly defined side input semantics which vary
    # across runners (including prism). Pinning to FnApiRunner which
    # consistently guarantees output.
    with TestPipeline('FnApiRunner') as pipeline:
      side_input = (
          pipeline
          |
          "CreateSideInputElements" >> beam.Create(sample_side_input_elements)
          | beam.Map(lambda x: TimestampedValue(x[1], x[0]))
          | beam.WindowInto(
              window.FixedWindows(interval),
              accumulation_mode=trigger.AccumulationMode.DISCARDING)
          | beam.Map(lambda x: ('key', x))
          | beam.GroupByKey()
          | beam.Map(lambda x: x[1])
          | "EmitSideInput" >> beam.ParDo(_EmitElement()))

      result_pcoll = (
          pipeline
          | beam.Create(sample_main_input_elements)
          | "MapTimeStamp" >> beam.Map(lambda x: TimestampedValue(x, x))
          | "ApplyWindow" >> beam.WindowInto(window.FixedWindows(interval))
          | beam.Map(lambda x: ('key', x))
          | "MainInputGBK" >> beam.GroupByKey()
          | beam.Map(lambda x: x[1])
          | beam.ParDo(_EmitElement())
          | "RunInference" >> base.RunInference(
              model_handler, model_metadata_pcoll=side_input))

      expected_model_id_order = [
          'fake_model_id_default',
          'fake_model_id_default',
          'fake_model_id_1',
          'fake_model_id_2',
          'fake_model_id_2'
      ]
      expected_result = [
          base.PredictionResult(
              example=sample_main_input_elements[i],
              inference=sample_main_input_elements[i] + 1,
              model_id=expected_model_id_order[i]) for i in range(5)
      ]

      assert_that(result_pcoll, equal_to(expected_result))

  @unittest.skipIf(
      not TestPipeline().get_pipeline_options().view_as(
          StandardOptions).streaming,
      "SideInputs to RunInference are only supported in streaming mode.")
  @pytest.mark.it_postcommit
  @pytest.mark.sickbay_direct
  @pytest.mark.it_validatesrunner
  def test_run_inference_with_side_inputin_streaming(self):
    test_pipeline = TestPipeline(is_integration_test=True)
    test_pipeline.options.view_as(StandardOptions).streaming = True
    run_inference_side_inputs.run(
        test_pipeline.get_full_options_as_args(), save_main_session=False)

  def test_env_vars_set_correctly(self):
    handler_with_vars = FakeModelHandler(env_vars={'FOO': 'bar'})
    os.environ.pop('FOO', None)
    self.assertFalse('FOO' in os.environ)
    with TestPipeline() as pipeline:
      examples = [1, 2, 3]
      _ = (
          pipeline
          | 'start' >> beam.Create(examples)
          | base.RunInference(handler_with_vars))
      pipeline.run()
      self.assertTrue('FOO' in os.environ)
      self.assertTrue((os.environ['FOO']) == 'bar')

  def test_child_class_without_env_vars(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(FakeModelHandlerNoEnvVars())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  def test_model_handler_manager_loads_shared_model(self):
    mhs = {
        'key1': FakeModelHandler(state=1),
        'key2': FakeModelHandler(state=2),
        'key3': FakeModelHandler(state=3)
    }
    mm = base._ModelHandlerManager(mh_map=mhs)
    tag1 = mm.load('key1').model_tag
    # Use bad_mh's load function to make sure we're actually loading the
    # version already stored
    bad_mh = FakeModelHandler(state=100)
    model1 = multi_process_shared.MultiProcessShared(
        bad_mh.load_model, tag=tag1).acquire()
    self.assertEqual(1, model1.predict(10))

    tag2 = mm.load('key2').model_tag
    tag3 = mm.load('key3').model_tag
    model2 = multi_process_shared.MultiProcessShared(
        bad_mh.load_model, tag=tag2).acquire()
    model3 = multi_process_shared.MultiProcessShared(
        bad_mh.load_model, tag=tag3).acquire()
    self.assertEqual(2, model2.predict(10))
    self.assertEqual(3, model3.predict(10))

  def test_model_handler_manager_evicts_models(self):
    mh1 = FakeModelHandler(state=1)
    mh2 = FakeModelHandler(state=2)
    mh3 = FakeModelHandler(state=3)
    mhs = {'key1': mh1, 'key2': mh2, 'key3': mh3}
    mm = base._ModelHandlerManager(mh_map=mhs)
    mm.increment_max_models(2)
    tag1 = mm.load('key1').model_tag
    sh1 = multi_process_shared.MultiProcessShared(mh1.load_model, tag=tag1)
    model1 = sh1.acquire()
    self.assertEqual(1, model1.predict(10))
    model1.increment_state(5)

    tag2 = mm.load('key2').model_tag
    tag3 = mm.load('key3').model_tag
    sh2 = multi_process_shared.MultiProcessShared(mh2.load_model, tag=tag2)
    model2 = sh2.acquire()
    sh3 = multi_process_shared.MultiProcessShared(mh3.load_model, tag=tag3)
    model3 = sh3.acquire()
    model2.increment_state(5)
    model3.increment_state(5)
    self.assertEqual(7, model2.predict(10))
    self.assertEqual(8, model3.predict(10))
    sh2.release(model2)
    sh3.release(model3)

    # model1 should have retained a valid reference to the model until released
    self.assertEqual(6, model1.predict(10))
    sh1.release(model1)

    # This should now have been garbage collected, so it now it should get
    # recreated and shouldn't have the state updates
    model1 = multi_process_shared.MultiProcessShared(
        mh1.load_model, tag=tag1).acquire()
    self.assertEqual(1, model1.predict(10))

    # These should not get recreated, so they should have the state updates
    model2 = multi_process_shared.MultiProcessShared(
        mh2.load_model, tag=tag2).acquire()
    self.assertEqual(7, model2.predict(10))
    model3 = multi_process_shared.MultiProcessShared(
        mh3.load_model, tag=tag3).acquire()
    self.assertEqual(8, model3.predict(10))

  def test_model_handler_manager_evicts_models_after_update(self):
    mh1 = FakeModelHandler(state=1)
    mhs = {'key1': mh1}
    mm = base._ModelHandlerManager(mh_map=mhs)
    tag1 = mm.load('key1').model_tag
    sh1 = multi_process_shared.MultiProcessShared(mh1.load_model, tag=tag1)
    model1 = sh1.acquire()
    self.assertEqual(1, model1.predict(10))
    model1.increment_state(5)
    self.assertEqual(6, model1.predict(10))
    mm.update_model_handler('key1', 'fake/path', 'key1')
    self.assertEqual(6, model1.predict(10))
    sh1.release(model1)

    tag1 = mm.load('key1').model_tag
    sh1 = multi_process_shared.MultiProcessShared(mh1.load_model, tag=tag1)
    model1 = sh1.acquire()
    self.assertEqual(1, model1.predict(10))
    model1.increment_state(5)
    self.assertEqual(6, model1.predict(10))
    sh1.release(model1)

    # Shouldn't evict if path is the same as last update
    mm.update_model_handler('key1', 'fake/path', 'key1')
    tag1 = mm.load('key1').model_tag
    sh1 = multi_process_shared.MultiProcessShared(mh1.load_model, tag=tag1)
    model1 = sh1.acquire()
    self.assertEqual(6, model1.predict(10))
    sh1.release(model1)

  def test_model_handler_manager_evicts_models_after_being_incremented(self):
    mh1 = FakeModelHandler(state=1)
    mh2 = FakeModelHandler(state=2)
    mh3 = FakeModelHandler(state=3)
    mhs = {'key1': mh1, 'key2': mh2, 'key3': mh3}
    mm = base._ModelHandlerManager(mh_map=mhs)
    mm.increment_max_models(1)
    mm.increment_max_models(1)
    tag1 = mm.load('key1').model_tag
    sh1 = multi_process_shared.MultiProcessShared(mh1.load_model, tag=tag1)
    model1 = sh1.acquire()
    self.assertEqual(1, model1.predict(10))
    model1.increment_state(5)
    self.assertEqual(6, model1.predict(10))
    sh1.release(model1)

    tag2 = mm.load('key2').model_tag
    tag3 = mm.load('key3').model_tag
    sh2 = multi_process_shared.MultiProcessShared(mh2.load_model, tag=tag2)
    model2 = sh2.acquire()
    sh3 = multi_process_shared.MultiProcessShared(mh3.load_model, tag=tag3)
    model3 = sh3.acquire()
    model2.increment_state(5)
    model3.increment_state(5)
    self.assertEqual(7, model2.predict(10))
    self.assertEqual(8, model3.predict(10))
    sh2.release(model2)
    sh3.release(model3)

    # This should get recreated, so it shouldn't have the state updates
    model1 = multi_process_shared.MultiProcessShared(
        mh1.load_model, tag=tag1).acquire()
    self.assertEqual(1, model1.predict(10))

    # These should not get recreated, so they should have the state updates
    model2 = multi_process_shared.MultiProcessShared(
        mh2.load_model, tag=tag2).acquire()
    self.assertEqual(7, model2.predict(10))
    model3 = multi_process_shared.MultiProcessShared(
        mh3.load_model, tag=tag3).acquire()
    self.assertEqual(8, model3.predict(10))

  def test_model_handler_manager_increments_once_per_process(self):
    mhs = {
        'key1': FakeModelHandler(state=1),
        'key2': FakeModelHandler(state=2),
        'key3': FakeModelHandler(state=3)
    }
    mm = base._ModelHandlerManager(mh_map=mhs)
    mm.increment_max_models(1, process_id=1)
    mm.increment_max_models(1, process_id=1)
    mm.load('key1')
    mm.load('key2')
    mm.load('key3')
    self.assertEqual(['key3'], list(mm._tag_map.keys()))

    mm.increment_max_models(1, process_id=2)
    mm.load('key1')
    self.assertEqual(['key3', 'key1'], list(mm._tag_map.keys()))

  def test_model_handler_manager_retries_failed_load(self):
    # state=100 makes FakeStatefulModel raise when the model is loaded.
    mh1 = FakeModelHandler(state=100)
    mh2 = FakeModelHandler(state=2)
    mm = base._ModelHandlerManager(mh_map={'key1': mh1, 'key2': mh2})
    mm.increment_max_models(1)
    with self.assertRaisesRegex(Exception, 'Oh no'):
      mm.load('key1')
    self.assertEqual([], list(mm._tag_map.keys()))

    # The next load of key1 loads the model again and keeps it.
    mh1._state = 1
    stats = mm.load('key1')
    self.assertIsNotNone(stats.load_latency)
    # Use bad_mh's load function to make sure the model is already stored.
    bad_mh = FakeModelHandler(state=100)
    model1 = multi_process_shared.MultiProcessShared(
        bad_mh.load_model, tag=stats.model_tag).acquire()
    self.assertEqual(1, model1.predict(10))
    self.assertIsNone(mm.load('key1').load_latency)

    # Evicting key1 to load key2 works.
    mm.load('key2')
    self.assertEqual(['key2'], list(mm._tag_map.keys()))

  def test_model_handler_manager_unknown_key_leaves_no_tag(self):
    mm = base._ModelHandlerManager(mh_map={'key1': FakeModelHandler(state=1)})
    with self.assertRaises(KeyError):
      mm.load('missing')
    self.assertEqual([], list(mm._tag_map.keys()))

  def test_model_handler_manager_with_max_models_zero_keeps_new_model(self):
    mm = base._ModelHandlerManager(
        mh_map={
            'key1': FakeModelHandler(state=1),
            'key2': FakeModelHandler(state=2)
        })
    mm.increment_max_models(0)
    tag1 = mm.load('key1').model_tag
    self.assertEqual({'key1': tag1}, dict(mm._tag_map))
    self.assertEqual([tag1], list(mm._proxy_map.keys()))
    tag2 = mm.load('key2').model_tag
    self.assertEqual({'key2': tag2}, dict(mm._tag_map))
    self.assertEqual([tag2], list(mm._proxy_map.keys()))

  def _start_blocking_load(self, mm, key):
    """Starts mm.load(key) on a thread and waits until load_model runs."""
    mh = mm._mh_map[key]
    results = []
    thread = threading.Thread(target=lambda: results.append(mm.load(key)))
    # Unblock the load even if the test fails, so the thread doesn't wait for
    # the full timeout.
    self.addCleanup(mh.finish_load.set)
    thread.start()
    self.assertTrue(mh.load_started.wait(timeout=60))
    return thread, results

  def test_model_handler_manager_concurrent_loads_share_model(self):
    mh = BlockingLoadModelHandler()
    mm = base._ModelHandlerManager(mh_map={'key1': mh})
    thread, results = self._start_blocking_load(mm, 'key1')

    # A second load of the same key while the first one is still loading
    # returns the same tag instead of loading another copy of the model.
    tag = mm.load('key1').model_tag

    mh.finish_load.set()
    thread.join(timeout=60)
    self.assertEqual(tag, results[0].model_tag)
    self.assertEqual(1, mh.load_count)
    self.assertEqual([tag], list(mm._proxy_map.keys()))

  def test_model_handler_manager_evicts_model_that_is_loading(self):
    mh1 = BlockingLoadModelHandler()
    mm = base._ModelHandlerManager(
        mh_map={
            'key1': mh1, 'key2': FakeModelHandler(state=2)
        })
    mm.increment_max_models(1)
    thread1, results1 = self._start_blocking_load(mm, 'key1')

    # Loading key2 evicts key1 while key1's model is still loading. key2's own
    # load then waits for key1's load, since models are created one at a time.
    results2 = []
    thread2 = threading.Thread(target=lambda: results2.append(mm.load('key2')))
    thread2.start()
    deadline = time.time() + 60
    while 'key1' in mm._tag_map and time.time() < deadline:
      time.sleep(0.01)
    self.assertNotIn('key1', mm._tag_map)

    mh1.finish_load.set()
    thread1.join(timeout=60)
    thread2.join(timeout=60)
    self.assertEqual(1, len(results1))
    self.assertEqual(1, len(results2))
    tag2 = results2[0].model_tag
    # key1's model is released when its load finishes, instead of being kept
    # without an entry in _tag_map.
    self.assertEqual({'key2': tag2}, dict(mm._tag_map))
    self.assertEqual([tag2], list(mm._proxy_map.keys()))

  def test_model_handler_manager_updates_model_that_is_loading(self):
    mh1 = BlockingLoadModelHandler()
    mm = base._ModelHandlerManager(mh_map={'key1': mh1})
    thread, _ = self._start_blocking_load(mm, 'key1')

    mm.update_model_handler('key1', 'new/path', 'key1')
    self.assertEqual({}, dict(mm._tag_map))

    mh1.finish_load.set()
    thread.join(timeout=60)
    self.assertEqual({}, dict(mm._tag_map))
    self.assertEqual({}, mm._proxy_map)

    # The next load uses the updated model handler.
    mm.load('key1')
    self.assertEqual(2, mh1.load_count)

  def test_keyed_model_handler_max_models_hint_with_handler_copies(self):
    mhs = [
        base.KeyModelMapping([k],
                             FakeModelHandler(
                                 state=i, multi_process_shared=True))
        for i, k in enumerate(['a', 'b', 'c'])
    ]
    keyed_mh = base.KeyedModelHandler(mhs, max_models_per_worker_hint=1)
    mm = keyed_mh.load_model()
    # Each DoFn instance in a process deserializes its own copy of the model
    # handler, but they all share the same _ModelHandlerManager.
    for _ in range(5):
      mh_copy = pickle.loads(pickle.dumps(keyed_mh))
      mh_copy.override_metrics('test_namespace')
      list(mh_copy.run_inference([('a', 1), ('b', 2), ('c', 3)], mm))
    self.assertEqual(1, len(mm._tag_map))

  def test_run_inference_loads_different_models(self):
    mh1 = FakeModelHandler(incrementing=True, min_batch_size=3)
    with TestPipeline() as pipeline:
      pcoll = pipeline | 'start' >> beam.Create([1, 2, 3])
      actual = (
          pcoll
          | 'ri1' >> base.RunInference(mh1)
          | 'ri2' >> base.RunInference(mh1))
      assert_that(actual, equal_to([1, 2, 3]), label='assert:inferences')

  def test_run_inference_loads_different_models_multi_process_shared(self):
    mh1 = FakeModelHandler(
        incrementing=True, min_batch_size=3, multi_process_shared=True)
    with TestPipeline() as pipeline:
      pcoll = pipeline | 'start' >> beam.Create([1, 2, 3])
      actual = (
          pcoll
          | 'ri1' >> base.RunInference(mh1)
          | 'ri2' >> base.RunInference(mh1))
      assert_that(actual, equal_to([1, 2, 3]), label='assert:inferences')

  def test_runinference_loads_same_model_with_identifier_multi_process_shared(
      self):
    mh1 = FakeModelHandler(
        incrementing=True, min_batch_size=3, multi_process_shared=True)
    with TestPipeline() as pipeline:
      pcoll = pipeline | 'start' >> beam.Create([1, 2, 3])
      actual = (
          pcoll
          | 'ri1' >> base.RunInference(
              mh1,
              model_identifier='same_model_with_identifier_multi_process_shared'
          )
          | 'ri2' >> base.RunInference(
              mh1,
              model_identifier='same_model_with_identifier_multi_process_shared'
          ))
      assert_that(actual, equal_to([4, 5, 6]), label='assert:inferences')

  def test_run_inference_watch_file_pattern_side_input_label(self):
    pipeline = TestPipeline()
    # label of the WatchPattern transform.
    side_input_str = 'WatchFilePattern/SelectLatestModel/EmitLatestModel'
    from apache_beam.ml.inference.utils import WatchFilePattern
    file_pattern_side_input = (
        pipeline
        | 'WatchFilePattern' >> WatchFilePattern(file_pattern='fake/path/*'))
    pcoll = pipeline | 'start' >> beam.Create([1, 2, 3])
    result_pcoll = pcoll | base.RunInference(
        FakeModelHandler(), model_metadata_pcoll=file_pattern_side_input)
    assert side_input_str in str(result_pcoll.producer.side_inputs[0])

  def test_run_inference_watch_file_pattern_keyword_arg_side_input_label(self):
    # label of the WatchPattern transform.
    side_input_str = 'WatchFilePattern/SelectLatestModel/EmitLatestModel'
    pipeline = TestPipeline()
    pcoll = pipeline | 'start' >> beam.Create([1, 2, 3])
    result_pcoll = pcoll | base.RunInference(
        FakeModelHandler(), watch_model_pattern='fake/path/*')
    assert side_input_str in str(result_pcoll.producer.side_inputs[0])

  def test_run_inference_only_attaches_model_identifier_to_inference_step(self):
    pipeline = beam.Pipeline()
    from apache_beam.ml.inference.utils import WatchFilePattern
    file_pattern_side_input = (
        pipeline
        | 'WatchFilePattern' >> WatchFilePattern(file_pattern='fake/path/*'))
    pcoll = pipeline | 'start' >> beam.Create([1, 2, 3])
    _ = pcoll | base.RunInference(
        FakeModelHandler(),
        model_metadata_pcoll=file_pattern_side_input,
        model_identifier='my_custom_model_id')
    proto = pipeline.to_runner_api()
    transforms_with_model_id = [
        t.unique_name for t in proto.components.transforms.values()
        if t.annotations.get('model_identifier') == b'my_custom_model_id'
    ]
    self.assertEqual(
        transforms_with_model_id, ['RunInference/BeamML_RunInference'])

  def test_model_status_provides_valid_tags(self):
    ms = base._ModelStatus(False)

    self.assertTrue(ms.is_valid_tag('tag1'))
    self.assertTrue(ms.is_valid_tag('tag2'))

    self.assertEqual('tag1', ms.get_valid_tag('tag1'))
    self.assertEqual('tag2', ms.get_valid_tag('tag2'))

    self.assertTrue(ms.is_valid_tag('tag1'))
    self.assertTrue(ms.is_valid_tag('tag2'))

    ms.try_mark_current_model_invalid(0)

    self.assertFalse(ms.is_valid_tag('tag1'))
    self.assertFalse(ms.is_valid_tag('tag2'))

    self.assertEqual('tag1_reload_1', ms.get_valid_tag('tag1'))
    self.assertEqual('tag2_reload_1', ms.get_valid_tag('tag2'))

    self.assertTrue(ms.is_valid_tag('tag1_reload_1'))
    self.assertTrue(ms.is_valid_tag('tag2_reload_1'))

    ms.try_mark_current_model_invalid(0)

    self.assertFalse(ms.is_valid_tag('tag1'))
    self.assertFalse(ms.is_valid_tag('tag2'))
    self.assertFalse(ms.is_valid_tag('tag1_reload_1'))
    self.assertFalse(ms.is_valid_tag('tag2_reload_1'))

    self.assertEqual('tag1_reload_2', ms.get_valid_tag('tag1'))
    self.assertEqual('tag2_reload_2', ms.get_valid_tag('tag2'))

    self.assertTrue(ms.is_valid_tag('tag1_reload_2'))
    self.assertTrue(ms.is_valid_tag('tag2_reload_2'))

  def test_load_model_status_returns_same_status_per_tag(self):
    tag = 'tag1' + uuid.uuid4().hex
    status = base.load_model_status(tag, False)
    self.assertIs(status, base.load_model_status(tag, False))
    self.assertIsNot(status, base.load_model_status(tag + '_other', False))

    self.assertTrue(status.is_valid_tag('model'))
    base.load_model_status(tag, False).try_mark_current_model_invalid(0)
    self.assertFalse(base.load_model_status(tag, False).is_valid_tag('model'))

  def test_new_dofn_instances_reuse_previously_loaded_models(self):
    # Runners may recreate DoFn instances, e.g. when the SDK
    # harness evicts an idle bundle processor.
    model_tag = 'tag2' + uuid.uuid4().hex
    handler = LoadCountingModelHandler(model_tag)
    dofn = base._RunInferenceDoFn(
        handler, clock=FakeClock(), metrics_namespace=None, model_tag=model_tag)
    serialized_dofn = pickle.dumps(dofn)

    dofn_instance = pickle.loads(serialized_dofn)
    dofn_instance.setup()
    del dofn_instance
    gc.collect()

    dofn_instance = pickle.loads(serialized_dofn)
    dofn_instance.setup()

    self.assertEqual(1, _LOAD_COUNTS[model_tag])

  def test_new_dofn_instances_reuse_previously_loaded_dict_models(self):
    model_tag = 'tag3' + uuid.uuid4().hex
    handler = DictModelHandler(model_tag)
    dofn = base._RunInferenceDoFn(
        handler, clock=FakeClock(), metrics_namespace=None, model_tag=model_tag)
    serialized_dofn = pickle.dumps(dofn)

    dofn_instance = pickle.loads(serialized_dofn)
    dofn_instance.setup()
    del dofn_instance
    gc.collect()

    dofn_instance = pickle.loads(serialized_dofn)
    dofn_instance.setup()

    self.assertEqual(1, _LOAD_COUNTS[model_tag])
    self.assertEqual({'increment': 1}, dofn_instance._model.next_model())

  def test_model_status_provides_valid_garbage_collection(self):
    ms = base._ModelStatus(True)

    self.assertTrue(ms.is_valid_tag('mspvgc_tag1'))
    self.assertTrue(ms.is_valid_tag('mspvgc_tag2'))

    ms.try_mark_current_model_invalid(1)

    tags = ms.get_tags_for_garbage_collection()

    self.assertEqual(0, len(tags))

    time.sleep(4)

    ms.try_mark_current_model_invalid(1)

    time.sleep(4)

    self.assertTrue(ms.is_valid_tag('mspvgc_tag3'))

    tags = ms.get_tags_for_garbage_collection()

    self.assertEqual(2, len(tags))
    self.assertTrue('mspvgc_tag1' in tags)
    self.assertTrue('mspvgc_tag2' in tags)

    ms.try_mark_current_model_invalid(0)

    tags = ms.get_tags_for_garbage_collection()

    self.assertEqual(3, len(tags))
    self.assertTrue('mspvgc_tag1' in tags)
    self.assertTrue('mspvgc_tag2' in tags)
    self.assertTrue('mspvgc_tag3' in tags)

    ms.mark_tags_deleted(set(['mspvgc_tag1', 'mspvgc_tag2']))
    tags = ms.get_tags_for_garbage_collection()

    self.assertEqual(['mspvgc_tag3'], tags)

    ms.mark_tags_deleted(set(['mspvgc_tag1']))
    tags = ms.get_tags_for_garbage_collection()

    self.assertEqual(1, len(tags))
    self.assertEqual('mspvgc_tag3', tags[0])

    ms.mark_tags_deleted(set(['mspvgc_tag3']))
    tags = ms.get_tags_for_garbage_collection()

    self.assertEqual(0, len(tags))


def _always_retry(e: Exception) -> bool:
  return True


class FakeRemoteModelHandler(base.RemoteModelHandler[int, int, FakeModel]):
  def __init__(
      self,
      clock=None,
      min_batch_size=1,
      max_batch_size=9999,
      retry_filter=_always_retry,
      **kwargs):
    self._fake_clock = clock
    self._min_batch_size = min_batch_size
    self._max_batch_size = max_batch_size
    self._env_vars = kwargs.get('env_vars', {})
    self._multi_process_shared = multi_process_shared
    super().__init__(
        namespace='FakeRemoteModelHandler', retry_filter=retry_filter)

  def create_client(self):
    return FakeModel()

  def request(self, batch, model, inference_args=None) -> Iterable[int]:
    responses = []
    for example in batch:
      responses.append(model.predict(example))
    return responses

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._min_batch_size,
        'max_batch_size': self._max_batch_size
    }


class FakeAlwaysFailsRemoteModelHandler(base.RemoteModelHandler[int,
                                                                int,
                                                                FakeModel]):
  def __init__(
      self,
      clock=None,
      min_batch_size=1,
      max_batch_size=9999,
      retry_filter=_always_retry,
      **kwargs):
    self._fake_clock = clock
    self._min_batch_size = min_batch_size
    self._max_batch_size = max_batch_size
    self._env_vars = kwargs.get('env_vars', {})
    super().__init__(
        namespace='FakeRemoteModelHandler',
        retry_filter=retry_filter,
        num_retries=2,
        throttle_delay_secs=1)

  def create_client(self):
    return FakeModel()

  def request(self, batch, model, inference_args=None) -> Iterable[int]:
    raise RuntimeError('fake remote inference request failed')

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._min_batch_size,
        'max_batch_size': self._max_batch_size
    }


class FakeFailsOnceRemoteModelHandler(base.RemoteModelHandler[int,
                                                              int,
                                                              FakeModel]):
  def __init__(
      self,
      clock=None,
      min_batch_size=1,
      max_batch_size=9999,
      retry_filter=_always_retry,
      **kwargs):
    self._fake_clock = clock
    self._min_batch_size = min_batch_size
    self._max_batch_size = max_batch_size
    self._env_vars = kwargs.get('env_vars', {})
    self._should_fail = True
    super().__init__(
        namespace='FakeRemoteModelHandler',
        retry_filter=retry_filter,
        num_retries=2,
        throttle_delay_secs=1)

  def create_client(self):
    return FakeModel()

  def request(self, batch, model, inference_args=None) -> Iterable[int]:
    if self._should_fail:
      self._should_fail = False
      raise Exception
    else:
      self._should_fail = True
      responses = []
      for example in batch:
        responses.append(model.predict(example))
      return responses

  def batch_elements_kwargs(self):
    return {
        'min_batch_size': self._min_batch_size,
        'max_batch_size': self._max_batch_size
    }


class RunInferenceRemoteTest(unittest.TestCase):
  def test_normal_model_execution(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(FakeRemoteModelHandler())
      assert_that(actual, equal_to(expected), label='assert:inferences')

  @unittest.mock.patch.object(base.ReactiveThrottler, 'throttle')
  @unittest.mock.patch.object(base.retry.Clock, 'sleep')
  def test_repeated_requests_fail(self, sleep, unused_throttle):
    test_pipeline = TestPipeline()
    with self.assertRaisesRegex(RuntimeError,
                                'fake remote inference request failed'):
      _ = (
          test_pipeline
          | beam.Create([1, 2, 3, 4])
          | base.RunInference(FakeAlwaysFailsRemoteModelHandler()))
      test_pipeline.run()
    self.assertEqual(sleep.call_count, 2)

  @unittest.mock.patch.object(base.ReactiveThrottler, 'throttle')
  @unittest.mock.patch.object(base.retry.Clock, 'sleep')
  def test_works_on_retry(self, sleep, unused_throttle):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(FakeFailsOnceRemoteModelHandler())
      assert_that(actual, equal_to(expected), label='assert:inferences')
    sleep.assert_called()

  def test_exception_on_load_model_override(self):
    with self.assertRaises(Exception):

      class _(base.RemoteModelHandler[int, int, FakeModel]):
        def __init__(self, clock=None, retry_filter=_always_retry, **kwargs):
          self._fake_clock = clock
          self._min_batch_size = 1
          self._max_batch_size = 1
          self._env_vars = kwargs.get('env_vars', {})
          super().__init__(
              namespace='FakeRemoteModelHandler', retry_filter=retry_filter)

        def load_model(self):
          return FakeModel()

        def request(self, batch, model, inference_args=None) -> Iterable[int]:
          responses = []
          for example in batch:
            responses.append(model.predict(example))
          return responses

  def test_exception_on_run_inference_override(self):
    with self.assertRaises(Exception):

      class _(base.RemoteModelHandler[int, int, FakeModel]):
        def __init__(self, clock=None, retry_filter=_always_retry, **kwargs):
          self._fake_clock = clock
          self._min_batch_size = 1
          self._max_batch_size = 1
          self._env_vars = kwargs.get('env_vars', {})
          super().__init__(
              namespace='FakeRemoteModelHandler', retry_filter=retry_filter)

        def create_client(self):
          return FakeModel()

        def run_inference(self,
                          batch,
                          model,
                          inference_args=None) -> Iterable[int]:
          responses = []
          for example in batch:
            responses.append(model.predict(example))
          return responses

  def test_run_inference_with_rate_limiter(self):
    class FakeRateLimiter(base.RateLimiter):
      def __init__(self):
        super().__init__(namespace='test_namespace')

      def allow(self, hits_added=1):
        self.requests_counter.inc()
        return True

    limiter = FakeRateLimiter()

    with TestPipeline() as pipeline:
      examples = [1, 5]

      class ConcreteRemoteModelHandler(base.RemoteModelHandler):
        def create_client(self):
          return FakeModel()

        def request(self, batch, model, inference_args=None):
          return [model.predict(example) for example in batch]

      model_handler = ConcreteRemoteModelHandler(
          rate_limiter=limiter, namespace='test_namespace')

      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(model_handler)

      expected = [2, 6]
      assert_that(actual, equal_to(expected))

      result = pipeline.run()
      result.wait_until_finish()

      metrics_filter = MetricsFilter().with_name(
          'RatelimitRequestsTotal').with_namespace('test_namespace')
      metrics = result.metrics().query(metrics_filter)
      self.assertGreaterEqual(metrics['counters'][0].committed, 0)

  def test_run_inference_with_rate_limiter_exceeded(self):
    class FakeRateLimiter(base.RateLimiter):
      def __init__(self):
        super().__init__(namespace='test_namespace')

      def allow(self, hits_added=1):
        return False

    class ConcreteRemoteModelHandler(base.RemoteModelHandler):
      def create_client(self):
        return FakeModel()

      def request(self, batch, model, inference_args=None):
        return [model.predict(example) for example in batch]

    model_handler = ConcreteRemoteModelHandler(
        rate_limiter=FakeRateLimiter(),
        namespace='test_namespace',
        num_retries=0)

    with self.assertRaises(base.RateLimitExceeded):
      model_handler.run_inference([1], FakeModel())

  def test_remote_model_handler_env_vars(self):
    class ConcreteRemoteModelHandler(base.RemoteModelHandler):
      def create_client(self):
        client = FakeModel()
        client.env_val = os.environ.get('REMOTE_TEST_VAR')
        return client

      def request(self, batch, model, inference_args=None):
        return [(model.env_val, os.environ.get('REMOTE_TEST_VAR'))
                for _ in batch]

    handler = ConcreteRemoteModelHandler(
        namespace='test_namespace', env_vars={'REMOTE_TEST_VAR': 'val1'})
    self.assertEqual(handler._env_vars, {'REMOTE_TEST_VAR': 'val1'})

    with unittest.mock.patch.dict(os.environ):
      os.environ.pop('REMOTE_TEST_VAR', None)
      with TestPipeline() as pipeline:
        actual = pipeline | beam.Create([1, 2]) | base.RunInference(handler)
        assert_that(actual, equal_to([('val1', 'val1'), ('val1', 'val1')]))

    # Existing _env_vars on subclass should be preserved when env_vars is None,
    # normalized to {} when None, and overridden when env_vars is explicitly set.
    _unset = object()

    class PresetEnvRemoteModelHandler(base.RemoteModelHandler):
      def __init__(self, preset=_unset, **kwargs):
        self._env_vars = {'PRESET': '1'} if preset is _unset else preset
        super().__init__(namespace='test_namespace', **kwargs)

      def create_client(self):
        return FakeModel()

      def request(self, batch, model, inference_args=None):
        return []

    self.assertEqual(PresetEnvRemoteModelHandler()._env_vars, {'PRESET': '1'})
    self.assertEqual(PresetEnvRemoteModelHandler(env_vars={})._env_vars, {})
    self.assertEqual(
        PresetEnvRemoteModelHandler(env_vars={
            'OVERRIDE': '2'
        })._env_vars, {'OVERRIDE': '2'})
    self.assertEqual(PresetEnvRemoteModelHandler(preset=None)._env_vars, {})


class FakeModelHandlerForSizing(base.ModelHandler[int, int, FakeModel]):
  """A ModelHandler used to test element sizing behavior."""
  def __init__(
      self,
      max_batch_size: int = 10,
      max_batch_weight: Optional[int] = None,
      element_size_fn=None):
    super().__init__(
        max_batch_size=max_batch_size,
        max_batch_weight=max_batch_weight,
        element_size_fn=element_size_fn)

  def load_model(self) -> FakeModel:
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    return [model.predict(x) for x in batch]


class RunInferenceSizeTest(unittest.TestCase):
  """Tests for ModelHandler.batch_elements_kwargs with element_size_fn."""
  def test_kwargs_are_passed_correctly(self):
    """Adds element_size_fn without clobbering existing kwargs."""
    def size_fn(x):
      return 10

    sized_handler = FakeModelHandlerForSizing(
        max_batch_size=20, max_batch_weight=100, element_size_fn=size_fn)

    kwargs = sized_handler.batch_elements_kwargs()

    self.assertEqual(kwargs['max_batch_size'], 20)
    self.assertEqual(kwargs['max_batch_weight'], 100)
    self.assertIn('element_size_fn', kwargs)
    self.assertEqual(kwargs['element_size_fn'](1), 10)

  def test_sizing_with_edge_cases(self):
    """Allows extreme values from element_size_fn."""
    zero_size_fn = lambda x: 0
    sized_handler = FakeModelHandlerForSizing(
        max_batch_size=1, element_size_fn=zero_size_fn)
    kwargs = sized_handler.batch_elements_kwargs()
    self.assertEqual(kwargs['element_size_fn'](999), 0)

    large_size_fn = lambda x: 1000000
    sized_handler = FakeModelHandlerForSizing(
        max_batch_size=1, element_size_fn=large_size_fn)
    kwargs = sized_handler.batch_elements_kwargs()
    self.assertEqual(kwargs['element_size_fn'](1), 1000000)


class FakeModelHandlerForBatching(base.ModelHandler[int, int, FakeModel]):
  """A ModelHandler used to test batching behavior via base class __init__."""
  def __init__(self, **kwargs):
    super().__init__(**kwargs)

  def load_model(self) -> FakeModel:
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    return [model.predict(x) for x in batch]


class ModelHandlerBatchingArgsTest(unittest.TestCase):
  """Tests for ModelHandler.__init__ batching parameters."""
  def test_batch_elements_kwargs_all_args(self):
    """All non-weight batching args are passed to batch_elements_kwargs."""
    handler = FakeModelHandlerForBatching(
        min_batch_size=5, max_batch_size=20, max_batch_duration_secs=30)

    kwargs = handler.batch_elements_kwargs()

    self.assertEqual(kwargs['min_batch_size'], 5)
    self.assertEqual(kwargs['max_batch_size'], 20)
    self.assertEqual(kwargs['max_batch_duration_secs'], 30)

  def test_batch_elements_kwargs_weight_args(self):
    """Weight-based batching args are passed through to kwargs."""
    def size_fn(x):
      return 10

    handler = FakeModelHandlerForBatching(
        max_batch_weight=100, element_size_fn=size_fn)

    kwargs = handler.batch_elements_kwargs()

    self.assertEqual(kwargs['max_batch_weight'], 100)
    self.assertIs(kwargs['element_size_fn'], size_fn)
    self.assertEqual(kwargs['element_size_fn'](1), 10)

  def test_batch_elements_kwargs_partial_args(self):
    """Only provided batching args are included in kwargs."""
    handler = FakeModelHandlerForBatching(max_batch_size=50)
    kwargs = handler.batch_elements_kwargs()

    self.assertEqual(kwargs, {'max_batch_size': 50})

  def test_batch_elements_kwargs_empty_when_no_args(self):
    """No batching kwargs when none are provided."""
    handler = FakeModelHandlerForBatching()
    kwargs = handler.batch_elements_kwargs()

    self.assertEqual(kwargs, {})

  def test_large_model_sets_share_across_processes(self):
    """Setting large_model=True enables share_model_across_processes."""
    handler = FakeModelHandlerForBatching(large_model=True)

    self.assertTrue(handler.share_model_across_processes())

  def test_model_copies_sets_share_across_processes(self):
    """Setting model_copies enables share_model_across_processes."""
    handler = FakeModelHandlerForBatching(model_copies=2)

    self.assertTrue(handler.share_model_across_processes())
    self.assertEqual(handler.model_copies(), 2)

  def test_default_share_across_processes_is_false(self):
    """Default share_model_across_processes is False."""
    handler = FakeModelHandlerForBatching()

    self.assertFalse(handler.share_model_across_processes())

  def test_default_model_copies_is_one(self):
    """Default model_copies is 1."""
    handler = FakeModelHandlerForBatching()

    self.assertEqual(handler.model_copies(), 1)

  def test_env_vars_from_kwargs(self):
    """Environment variables can be passed via kwargs."""
    handler = FakeModelHandlerForBatching(env_vars={'MY_VAR': 'value'})

    self.assertEqual(handler._env_vars, {'MY_VAR': 'value'})

  def test_min_batch_size_only(self):
    """min_batch_size can be passed alone."""
    handler = FakeModelHandlerForBatching(min_batch_size=10)
    kwargs = handler.batch_elements_kwargs()

    self.assertEqual(kwargs, {'min_batch_size': 10})

  def test_max_batch_duration_secs_only(self):
    """max_batch_duration_secs can be passed alone."""
    handler = FakeModelHandlerForBatching(max_batch_duration_secs=60)
    kwargs = handler.batch_elements_kwargs()

    self.assertEqual(kwargs, {'max_batch_duration_secs': 60})

  def test_batch_length_fn_and_batch_bucket_boundaries(self):
    """batch_length_fn and batch_bucket_boundaries passed through to kwargs."""
    handler = FakeModelHandlerForBatching(
        batch_length_fn=len, batch_bucket_boundaries=[16, 32, 64])
    kwargs = handler.batch_elements_kwargs()

    self.assertIs(kwargs['length_fn'], len)
    self.assertEqual(kwargs['bucket_boundaries'], [16, 32, 64])

  def test_batch_length_fn_only(self):
    """batch_length_fn alone is passed through without bucket_boundaries."""
    handler = FakeModelHandlerForBatching(batch_length_fn=len)
    kwargs = handler.batch_elements_kwargs()

    self.assertIs(kwargs['length_fn'], len)
    self.assertNotIn('bucket_boundaries', kwargs)

  def test_batch_bucket_boundaries_without_batch_length_fn(self):
    with self.assertRaisesRegex(
        ValueError, 'batch_bucket_boundaries requires batch_length_fn'):
      FakeModelHandlerForBatching(batch_bucket_boundaries=[10, 20])

  def test_max_batch_weight_requires_element_size_fn(self):
    with self.assertRaisesRegex(ValueError,
                                'max_batch_weight requires element_size_fn'):
      FakeModelHandlerForBatching(max_batch_weight=10)

  def test_max_batch_weight_rejects_length_based_batching(self):
    with self.assertRaisesRegex(
        ValueError, 'max_batch_weight cannot be combined with length-based'):
      FakeModelHandlerForBatching(
          max_batch_weight=10, element_size_fn=len, batch_length_fn=len)

  def test_max_batch_weight_rejects_bucket_boundaries(self):
    with self.assertRaisesRegex(
        ValueError, 'max_batch_weight cannot be combined with length-based'):
      FakeModelHandlerForBatching(
          max_batch_weight=10,
          element_size_fn=len,
          batch_bucket_boundaries=[10, 20])

  def test_batching_kwargs_none_values_omitted(self):
    """None values for batch_length_fn and batch_bucket_boundaries are not in
    kwargs."""
    handler = FakeModelHandlerForBatching(
        min_batch_size=5, batch_length_fn=None, batch_bucket_boundaries=None)
    kwargs = handler.batch_elements_kwargs()
    self.assertNotIn('length_fn', kwargs)
    self.assertNotIn('bucket_boundaries', kwargs)
    self.assertEqual(kwargs['min_batch_size'], 5)

  def test_batch_key_fn_and_num_shards_passed_to_kwargs(self):
    key_fn = lambda s: s[:4]
    handler = FakeModelHandlerForBatching(
        batch_key_fn=key_fn, batch_key_num_shards=4)
    kwargs = handler.batch_elements_kwargs()
    self.assertIs(kwargs['key_fn'], key_fn)
    self.assertEqual(kwargs['num_shards'], 4)

  def test_batch_key_num_shards_mapping_passed_to_kwargs(self):
    shard_map = {'hot_prefix': 8}
    handler = FakeModelHandlerForBatching(
        batch_key_fn=lambda s: s, batch_key_num_shards=shard_map)
    self.assertEqual(handler.batch_elements_kwargs()['num_shards'], shard_map)

  def test_batch_key_args_validated_at_construction(self):
    with self.assertRaisesRegex(ValueError, 'callable'):
      FakeModelHandlerForBatching(batch_key_fn='not callable')
    with self.assertRaisesRegex(ValueError, 'requires batch_key_fn'):
      FakeModelHandlerForBatching(batch_key_num_shards=2)
    with self.assertRaisesRegex(ValueError, 'length-based'):
      FakeModelHandlerForBatching(batch_key_fn=len, batch_length_fn=len)
    for bad_shards in (0, '4', {'a': 0}):
      with self.assertRaises(ValueError):
        FakeModelHandlerForBatching(
            batch_key_fn=len, batch_key_num_shards=bad_shards)
    # Weighted keyed batching is supported.
    FakeModelHandlerForBatching(
        batch_key_fn=len, element_size_fn=len, max_batch_weight=10)

  def test_keyed_handler_batch_key_fn_receives_example(self):
    key_fn = lambda prompt: prompt.split(':', 1)[0]
    unkeyed = FakeModelHandlerForBatching(batch_key_fn=key_fn)
    keyed_fn = base.KeyedModelHandler(unkeyed).batch_elements_kwargs()['key_fn']
    self.assertEqual(keyed_fn(('k', 'fin:1')), 'fin')
    maybe_keyed_fn = base.MaybeKeyedModelHandler(
        unkeyed).batch_elements_kwargs()['key_fn']
    self.assertEqual(maybe_keyed_fn(('k', 'fin:1')), 'fin')
    self.assertEqual(maybe_keyed_fn('med:1'), 'med')


class PaddingReportingStringModelHandler(base.ModelHandler[str, str,
                                                           FakeModel]):
  """Reports each element with the max length of the batch it ran in."""
  def load_model(self):
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    max_len = max(len(s) for s in batch)
    return [f'{s}:{max_len}' for s in batch]


class IdentifierReportingModelHandler(base.ModelHandler[int, str, FakeModel]):
  """Emits the identifier RunInference reported, as seen at load_model time.

  The DoFn works on a pickled copy of the handler, so the only way to observe
  the hook is through the pipeline output.
  """
  def __init__(self):
    super().__init__()
    self._identifier_at_load = None

  def load_model(self):
    # Relies on the default ModelHandler.set_model_identifier, which stores
    # the identifier in self._model_identifier before load_model runs.
    self._identifier_at_load = self._model_identifier
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    return [f'{x}:{self._identifier_at_load}' for x in batch]


class RunInferenceModelIdentifierTest(unittest.TestCase):
  """RunInference hands handlers the identifier the autoscaler looks up."""
  def test_default_model_identifier_is_none(self):
    self.assertIsNone(IdentifierReportingModelHandler()._model_identifier)

  def test_identifier_forwarded_through_wrappers(self):
    inner = IdentifierReportingModelHandler()
    keyed = base.KeyedModelHandler(inner)
    handler = keyed.with_preprocess_fn(lambda kv: kv).with_postprocess_fn(
        lambda kv: kv)
    handler.set_model_identifier('wrapped-id')
    for mh in (handler, keyed, inner):
      self.assertEqual(mh._model_identifier, 'wrapped-id')

  def test_identifier_forwarded_to_every_per_key_handler(self):
    mh1 = IdentifierReportingModelHandler()
    mh2 = IdentifierReportingModelHandler()
    keyed = base.KeyedModelHandler([
        base.KeyModelMapping(['k1'], mh1),
        base.KeyModelMapping(['k2'], mh2),
    ])
    keyed.set_model_identifier('multi-id')
    self.assertEqual(mh1._model_identifier, 'multi-id')
    self.assertEqual(mh2._model_identifier, 'multi-id')

  def test_explicit_model_identifier_is_reported_before_load(self):
    with TestPipeline('FnApiRunner') as p:
      out = (
          p | beam.Create([1, 2], reshuffle=False)
          | base.RunInference(
              IdentifierReportingModelHandler(),
              model_identifier='my-step-model'))
      assert_that(out, equal_to(['1:my-step-model', '2:my-step-model']))

  def test_generated_uuid_identifier_matches_annotation(self):
    # No model_identifier given: RunInference generates a uuid hex, annotates
    # the inference step with it, and reports that same value to the handler.
    with TestPipeline('FnApiRunner') as p:
      out = (
          p | beam.Create([1], reshuffle=False)
          | base.RunInference(IdentifierReportingModelHandler()))
      annotated = [
          t.annotations['model_identifier'].decode()
          for t in p.to_runner_api().components.transforms.values()
          if t.unique_name == 'RunInference/BeamML_RunInference'
      ]
      self.assertEqual(len(annotated), 1)
      self.assertRegex(annotated[0], r'^[0-9a-f]{32}$')
      assert_that(out, equal_to([f'1:{annotated[0]}']))

  def test_identifier_forwarded_through_wrappers_in_pipeline(self):
    handler = base.KeyedModelHandler(
        IdentifierReportingModelHandler()).with_preprocess_fn(
            lambda kv: kv).with_postprocess_fn(lambda kv: kv)
    with TestPipeline('FnApiRunner') as p:
      out = (
          p | beam.Create([('k', 1)], reshuffle=False)
          | base.RunInference(handler, model_identifier='wrapped-id'))
      assert_that(out, equal_to([('k', '1:wrapped-id')]))


class PrefixPeerReportingStringModelHandler(base.ModelHandler[str,
                                                              str,
                                                              FakeModel]):
  """Reports each element with the sorted prefix set of the batch it ran in."""
  def load_model(self):
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    prefixes = ','.join(sorted({s.split(':', 1)[0] for s in batch}))
    return [f'{s}|batch_prefixes={prefixes}|size={len(batch)}' for s in batch]


class RunInferenceLengthAwareBatchingTest(unittest.TestCase):
  """End-to-end tests for PR2 length-aware batching in RunInference."""
  def test_run_inference_with_length_aware_batch_elements(self):
    handler = PaddingReportingStringModelHandler(
        min_batch_size=2,
        max_batch_size=2,
        max_batch_duration_secs=60,
        batch_length_fn=len,
        batch_bucket_boundaries=[5])

    examples = ['a', 'cccccc', 'bb', 'ddddddd']
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(examples, reshuffle=False)
          | base.RunInference(handler))
      assert_that(results, equal_to(['a:2', 'bb:2', 'cccccc:7', 'ddddddd:7']))

  def test_run_inference_with_batch_key_fn_and_preprocess_fn(self):
    # batch_key_fn receives the element *after* preprocessing (the prompt
    # string here), not the raw input record.
    handler = PrefixPeerReportingStringModelHandler(
        min_batch_size=2,
        max_batch_size=2,
        max_batch_duration_secs=1.0,
        batch_key_fn=lambda prompt: prompt.split(':', 1)[0]).with_preprocess_fn(
            lambda rec: f"{rec['sector']}:{rec['id']}")

    records = [
        {
            'sector': 'fin', 'id': '1'
        },
        {
            'sector': 'med', 'id': '1'
        },
        {
            'sector': 'fin', 'id': '2'
        },
        {
            'sector': 'med', 'id': '2'
        },
    ]
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(records, reshuffle=False)
          | base.RunInference(handler))
      assert_that(
          results,
          equal_to([
              'fin:1|batch_prefixes=fin|size=2',
              'fin:2|batch_prefixes=fin|size=2',
              'med:1|batch_prefixes=med|size=2',
              'med:2|batch_prefixes=med|size=2',
          ]))

  def test_run_inference_with_batch_key_fn_and_keyed_model_handler(self):
    # A keyed handler passes the example, not the (key, example) pair, to
    # batch_key_fn.
    handler = base.KeyedModelHandler(
        PrefixPeerReportingStringModelHandler(
            min_batch_size=2,
            max_batch_size=2,
            max_batch_duration_secs=1.0,
            batch_key_fn=lambda prompt: prompt.split(':', 1)[0]))
    examples = [('k1', 'fin:1'), ('k2', 'med:1'), ('k3', 'fin:2'),
                ('k4', 'med:2')]
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(examples, reshuffle=False)
          | base.RunInference(handler))
      assert_that(
          results,
          equal_to([
              ('k1', 'fin:1|batch_prefixes=fin|size=2'),
              ('k3', 'fin:2|batch_prefixes=fin|size=2'),
              ('k2', 'med:1|batch_prefixes=med|size=2'),
              ('k4', 'med:2|batch_prefixes=med|size=2'),
          ]))


class BatchLengthsModelHandler(base.ModelHandler[str, tuple, FakeModel]):
  """Predicts the lengths of the examples in the batch of each example."""
  def load_model(self):
    return FakeModel()

  def run_inference(self, batch, model, inference_args=None):
    lengths = tuple(len(example) for example in batch)
    return [lengths] * len(batch)


class NonEmptyBatchLengthsModelHandler(BatchLengthsModelHandler):
  """Fails on an empty batch, which RunInference should never produce."""
  def run_inference(self, batch, model, inference_args=None):
    if not batch:
      raise ValueError('run_inference received an empty batch')
    return super().run_inference(batch, model, inference_args)


class RunInferenceWeightedBatchingTest(unittest.TestCase):
  """End-to-end tests for max_batch_weight and element_size_fn."""
  def _handler(self, **kwargs):
    # At most 2 examples of length 4 fit within max_batch_weight.
    return BatchLengthsModelHandler(
        min_batch_size=3,
        max_batch_size=3,
        max_batch_weight=10,
        element_size_fn=len,
        **kwargs)

  def test_max_batch_weight(self):
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(['aaaa'] * 6, reshuffle=False)
          | base.RunInference(self._handler()))
      assert_that(results, equal_to([(4, 4)] * 6))

  def test_max_batch_weight_with_max_batch_duration_secs(self):
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(['aaaa'] * 6)
          | base.RunInference(self._handler(max_batch_duration_secs=60)))
      assert_that(results, equal_to([(4, 4)] * 6))

  def test_keyed_model_handler_sizes_examples(self):
    # element_size_fn applies to examples, not to (key, example) pairs.
    handler = base.KeyedModelHandler(self._handler())
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create([(i, 'aaaa') for i in range(6)], reshuffle=False)
          | base.RunInference(handler)
          | beam.Values())
      assert_that(results, equal_to([(4, 4)] * 6))

  def test_maybe_keyed_model_handler_sizes_examples(self):
    handler = base.MaybeKeyedModelHandler(self._handler())
    with TestPipeline('FnApiRunner') as p:
      keyed = (
          p
          | 'CreateKeyed' >> beam.Create([(i, 'aaaa') for i in range(6)],
                                         reshuffle=False)
          | 'RunInferenceKeyed' >> base.RunInference(handler)
          | beam.Values())
      assert_that(keyed, equal_to([(4, 4)] * 6), label='CheckKeyed')
      unkeyed = (
          p
          | 'CreateUnkeyed' >> beam.Create(['aaaa'] * 6, reshuffle=False)
          | 'RunInferenceUnkeyed' >> base.RunInference(handler))
      assert_that(unkeyed, equal_to([(4, 4)] * 6), label='CheckUnkeyed')

  def test_keyed_model_handler_buckets_examples(self):
    # batch_length_fn applies to examples, not to (key, example) pairs.
    handler = base.KeyedModelHandler(
        PaddingReportingStringModelHandler(
            min_batch_size=2,
            max_batch_size=2,
            max_batch_duration_secs=60,
            batch_length_fn=len,
            batch_bucket_boundaries=[5]))
    examples = [('k1', 'a'), ('k2', 'cccccc'), ('k3', 'bb'), ('k4', 'ddddddd')]
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(examples, reshuffle=False)
          | base.RunInference(handler))
      assert_that(
          results,
          equal_to([('k1', 'a:2'), ('k2', 'cccccc:7'), ('k3', 'bb:2'),
                    ('k4', 'ddddddd:7')]))

  def test_keyed_batch_elements_kwargs(self):
    unkeyed = FakeModelHandlerForBatching(
        min_batch_size=2, element_size_fn=len, batch_length_fn=len)
    keyed_kwargs = base.KeyedModelHandler(unkeyed).batch_elements_kwargs()
    self.assertEqual(keyed_kwargs['min_batch_size'], 2)
    self.assertEqual(keyed_kwargs['element_size_fn'](('key', 'abc')), 3)
    self.assertEqual(keyed_kwargs['length_fn'](('key', 'abc')), 3)
    maybe_keyed_kwargs = base.MaybeKeyedModelHandler(
        unkeyed).batch_elements_kwargs()
    self.assertEqual(maybe_keyed_kwargs['element_size_fn'](('key', 'abc')), 3)
    self.assertEqual(maybe_keyed_kwargs['element_size_fn']('abc'), 3)
    # The kwargs of the unkeyed ModelHandler are unchanged.
    self.assertIs(unkeyed.batch_elements_kwargs()['element_size_fn'], len)

  def test_oversized_example_is_batched_alone(self):
    # An example heavier than max_batch_weight reaches run_inference in a
    # batch by itself, and the model never receives an empty batch. The
    # oversized example is not first, so that the estimator does not replay a
    # batch size of 1 for the batch after it.
    handler = NonEmptyBatchLengthsModelHandler(
        min_batch_size=3,
        max_batch_size=3,
        max_batch_weight=10,
        element_size_fn=len)
    with TestPipeline('FnApiRunner') as p:
      results = (
          p
          | beam.Create(['a', 'a', 'a' * 20, 'a', 'a'], reshuffle=False)
          | base.RunInference(handler))
      assert_that(results, equal_to([(1, 1)] * 4 + [(20, )]))

  def test_pipeline_construction_with_max_batch_weight(self):
    # Regression test for https://github.com/apache/beam/issues/40644:
    # RunInference.expand raised a TypeError because BatchElements did not
    # accept max_batch_weight, before any model was loaded.
    unkeyed_examples = ['a', 'bb']
    keyed_examples = [('k1', 'a'), ('k2', 'bb')]
    for handler, examples in (
        (self._handler(), unkeyed_examples),
        (self._handler(max_batch_duration_secs=60), unkeyed_examples),
        (base.KeyedModelHandler(self._handler()), keyed_examples),
        (base.MaybeKeyedModelHandler(self._handler()), unkeyed_examples)):
      p = beam.Pipeline()
      _ = p | beam.Create(examples) | base.RunInference(handler)


class SimpleFakeModelHandler(base.ModelHandler[int, int, FakeModel]):
  def load_model(self):
    return FakeModel()

  def run_inference(
      self,
      batch: Sequence[int],
      model: FakeModel,
      inference_args=None) -> Iterable[int]:
    for example in batch:
      yield model.predict(example)


class IncrementingFakeModelHandler(base.ModelHandler[int,
                                                     int,
                                                     FakeIncrementingModel]):
  def load_model(self):
    return FakeIncrementingModel()

  def run_inference(
      self,
      batch: Sequence[int],
      model: FakeIncrementingModel,
      inference_args=None) -> Iterable[int]:
    for _ in batch:
      yield model.predict(0)

  def batch_elements_kwargs(self):
    return {'min_batch_size': 2, 'max_batch_size': 2}


def try_import_model_manager():
  try:
    # pylint: disable=unused-import
    from apache_beam.ml.inference.model_manager import ModelManager
    return True
  except ImportError:
    return False


@pytest.mark.no_xdist
class ModelManagerTest(unittest.TestCase):
  """Tests for RunInference with Model Manager integration."""
  def tearDown(self):
    if multi_process_shared._process_level_singleton_manager.has_singleton(
        'model_manager'):
      multi_process_shared.MultiProcessShared(
          lambda: None, tag='model_manager',
          always_proxy=True).acquire().force_reset()
    for p in multiprocessing.active_children():
      p.terminate()
      p.join()

  @unittest.skipIf(
      not try_import_model_manager(), 'Model Manager not available')
  def test_run_inference_impl_with_model_manager(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          SimpleFakeModelHandler(), use_model_manager=True)
      assert_that(actual, equal_to(expected), label='assert:inferences')

  @unittest.skipIf(
      not try_import_model_manager(), 'Model Manager not available')
  def test_run_inference_impl_with_model_manager_args(self):
    with TestPipeline() as pipeline:
      examples = [1, 5, 3, 10]
      expected = [example + 1 for example in examples]
      pcoll = pipeline | 'start' >> beam.Create(examples)
      actual = pcoll | base.RunInference(
          SimpleFakeModelHandler(),
          use_model_manager=True,
          model_manager_args={
              'slack_percentage': 0.2,
              'poll_interval': 1.0,
              'peak_window_seconds': 10.0,
              'min_data_points': 10,
              'smoothing_factor': 0.5
          })
      assert_that(actual, equal_to(expected), label='assert:inferences')

  @unittest.skipIf(
      not try_import_model_manager(), 'Model Manager not available')
  def test_run_inference_impl_with_model_manager_oom(self):
    class OOMFakeModelHandler(SimpleFakeModelHandler):
      def run_inference(
          self,
          batch: Sequence[int],
          model: FakeModel,
          inference_args=None) -> Iterable[int]:
        if random.random() < 0.8:
          raise MemoryError("Simulated OOM")
        for example in batch:
          yield model.predict(example)

      def batch_elements_kwargs(self):
        return {'min_batch_size': 1, 'max_batch_size': 1}

    with self.assertRaises(Exception):
      with TestPipeline() as pipeline:
        examples = [1, 5, 3, 10]
        pcoll = pipeline | 'start' >> beam.Create(examples)
        actual = pcoll | base.RunInference(
            OOMFakeModelHandler(), use_model_manager=True)
        assert_that(actual, equal_to([2, 6, 4, 11]), label='assert:inferences')

  @unittest.skipIf(
      not try_import_model_manager(), 'Model Manager not available')
  def test_shared_model_wrapper_all_models_with_model_manager(self):
    from apache_beam.ml.inference.model_manager import ModelManager
    mm = ModelManager()
    try:
      tag = 'test_tag'
      instance = mm.acquire_model(tag, lambda: 'fake_model_instance')
      mm.release_model(tag, instance)
      wrapper = base._SharedModelWrapper(mm, tag, lambda: 'fake_model_instance')
      self.assertEqual(wrapper.all_models(), ['fake_model_instance'])
      wrapper.force_reset()
      self.assertEqual(wrapper.all_models(), [])
    finally:
      mm.shutdown()

  @unittest.skipIf(
      not try_import_model_manager(), 'Model Manager not available')
  def test_run_inference_with_model_manager_and_model_metadata_pcoll_reuses_model(
      self):
    with TestPipeline('FnApiRunner') as pipeline:
      model_metadata = pipeline | 'ModelMetadata' >> beam.Create(
          [base.ModelMetadata(model_id='model_v2', model_name='v2')])
      actual = (
          pipeline
          | 'start' >> beam.Create([0, 0, 0, 0])
          | base.RunInference(
              IncrementingFakeModelHandler(),
              use_model_manager=True,
              model_metadata_pcoll=model_metadata))
      # Since the model is reused across the 2 batches (4 elements total),
      # FakeIncrementingModel increments from 1 to 4 instead of resetting to 1
      # on the second batch.
      assert_that(actual, equal_to([1, 2, 3, 4]), label='assert:inferences')

  @unittest.skipIf(
      not try_import_model_manager(), 'Model Manager not available')
  def test_run_inference_dofn_model_update_acquires_and_releases_matching_tag(
      self):
    dofn = base._RunInferenceDoFn(
        model_handler=IncrementingFakeModelHandler(),
        clock=FakeClock(),
        metrics_namespace='test',
        load_model_at_runtime=False,
        model_tag='initial_tag',
        use_model_manager=True)
    dofn.setup()
    try:
      # 1. Before any update, batches use 'initial_tag' and reuse the same model
      self.assertEqual(dofn.process([0, 0], None, None), [1, 2])
      self.assertEqual(dofn.process([0, 0], None, None), [3, 4])
      self.assertEqual(
          len(dofn._model.all_models()), 1, 'Expected 1 model for initial_tag')

      # 2. Update to 'model_v1' via side input metadata
      meta_v1 = base.ModelMetadata(model_id='model_v1', model_name='v1')
      self.assertEqual(dofn.process([0, 0], None, meta_v1), [1, 2])
      # Second batch on 'model_v1' reuses the 'model_v1' instance (3, 4)
      self.assertEqual(dofn.process([0, 0], None, meta_v1), [3, 4])
      self.assertEqual(dofn._cur_tag, 'model_v1')
      self.assertEqual(dofn._model.metric_tag, 'initial_tag')
      self.assertEqual(
          len(dofn._model.all_models()), 1, 'Expected 1 model for model_v1')

      # 3. Update to 'model_v2' via side input metadata
      meta_v2 = base.ModelMetadata(model_id='model_v2', model_name='v2')
      self.assertEqual(dofn.process([0, 0], None, meta_v2), [1, 2])
      # Second batch on 'model_v2' reuses the 'model_v2' instance (3, 4)
      self.assertEqual(dofn.process([0, 0], None, meta_v2), [3, 4])
      self.assertEqual(dofn._cur_tag, 'model_v2')
      self.assertEqual(dofn._model.metric_tag, 'initial_tag')
      self.assertEqual(
          len(dofn._model.all_models()), 1, 'Expected 1 model for model_v2')
    finally:
      dofn._model.force_reset()

  def test_generator_run_inference_releases_after_consumption(self):
    events = []

    class _SpyModelManager:
      def acquire_model(self, tag, loader_func, metric_tag=None):
        events.append(('acquire', tag))
        return 'fake_unique_tag'

      def release_model(self, tag, instance):
        events.append(('release', tag, instance))

    class _GeneratorHandler(base.ModelHandler[int, int, Any]):
      def load_model(self):
        return object()

      def run_inference(self, batch, model, inference_args=None):
        for item in batch:
          events.append(('predict', item))
          yield item * 2

    dofn = base._RunInferenceDoFn(
        model_handler=_GeneratorHandler(),
        clock=FakeClock(),
        metrics_namespace='test',
        load_model_at_runtime=False,
        model_tag='tag1',
        use_model_manager=True)
    dofn._metrics_collector = None
    dofn._model_metadata = base._ModelStatus('tag1')
    dofn._model = base._SharedModelWrapper(_SpyModelManager(), 'tag1')

    with unittest.mock.patch.object(base.multi_process_shared,
                                    'MultiProcessShared') as mock_shared:
      mock_shared.return_value.acquire.return_value = object()
      result = dofn.process([10, 20], None, None)

    self.assertEqual(result, [20, 40])
    self.assertEqual(
        events,
        [
            ('acquire', 'tag1'),
            ('predict', 10),
            ('predict', 20),
            ('release', 'tag1', 'fake_unique_tag'),
        ])

  def test_generator_run_inference_oom_and_failed_counter(self):
    class _FailingGeneratorHandler(base.ModelHandler[int, int, Any]):
      def __init__(self, exc):
        self._exc = exc

      def load_model(self):
        return object()

      def run_inference(self, batch, model, inference_args=None):
        for _ in batch:
          raise self._exc
          yield 0

      def share_model_across_processes(self):
        return isinstance(self._exc, pickle.PicklingError)

    oom_dofn = base._RunInferenceDoFn(
        model_handler=_FailingGeneratorHandler(
            RuntimeError('CUDA out of memory')),
        clock=FakeClock(),
        metrics_namespace='test',
        load_model_at_runtime=False,
        model_tag='tag1',
        use_model_manager=False)
    oom_dofn._metrics_collector = unittest.mock.MagicMock()
    oom_dofn._model_metadata = base._ModelStatus('tag1')
    oom_dofn._model = base._SharedModelWrapper([object()], 'tag1')

    fake_torch = unittest.mock.MagicMock()
    with unittest.mock.patch.dict(sys.modules, {'torch': fake_torch}):
      with self.assertRaisesRegex(RuntimeError, 'CUDA out of memory'):
        oom_dofn.process([1], None, None)
    fake_torch.cuda.empty_cache.assert_called_once()
    oom_dofn._metrics_collector.failed_batches_counter.inc.assert_called_once_with(
    )

    # Pickling errors raised inside a generator should be wrapped when
    # share_model_across_processes() is True and increment failed_batches_counter.
    pickling_dofn = base._RunInferenceDoFn(
        model_handler=_FailingGeneratorHandler(
            pickle.PicklingError('cannot pickle')),
        clock=FakeClock(),
        metrics_namespace='test',
        load_model_at_runtime=False,
        model_tag='tag1',
        use_model_manager=False)
    pickling_dofn._metrics_collector = unittest.mock.MagicMock()
    pickling_dofn._model_metadata = base._ModelStatus('tag1')
    pickling_dofn._model = base._SharedModelWrapper([object()], 'tag1')
    with self.assertRaisesRegex(TypeError, 'Pickling error encountered'):
      pickling_dofn.process([1], None, None)
    pickling_dofn._metrics_collector.failed_batches_counter.inc.assert_called_once_with(
    )

  def test_acquire_proxy_failure_still_releases_model_manager(self):
    released = []

    class _SpyModelManager:
      def acquire_model(self, tag, loader_func, metric_tag=None):
        return 'fake_unique_tag'

      def release_model(self, tag, instance):
        released.append((tag, instance))

    dofn = base._RunInferenceDoFn(
        model_handler=SimpleFakeModelHandler(),
        clock=FakeClock(),
        metrics_namespace='test',
        load_model_at_runtime=False,
        model_tag='tag1',
        use_model_manager=True)
    dofn._metrics_collector = base._MetricsCollector('test')
    dofn._model_metadata = base._ModelStatus('tag1')
    dofn._model = base._SharedModelWrapper(_SpyModelManager(), 'tag1')

    with unittest.mock.patch.object(base.multi_process_shared,
                                    'MultiProcessShared') as mock_shared:
      mock_shared.return_value.acquire.side_effect = RuntimeError('acquire err')
      with self.assertRaisesRegex(RuntimeError, 'acquire err'):
        dofn.process([1], None, None)

    self.assertEqual(released, [('tag1', 'fake_unique_tag')])


class _PidModel:
  def __init__(self):
    self.load_pid = os.getpid()

  def predict(self, example: int) -> tuple[int, int]:
    return (self.load_pid, os.getpid())


class _PidModelHandler(base.ModelHandler[int, tuple[int, int], _PidModel]):
  def __init__(self, model_copies: int = 1, spawn_model_process: bool = True):
    self._model_copies = model_copies
    self._spawn_model_process = spawn_model_process

  def load_model(self) -> _PidModel:
    return _PidModel()

  def run_inference(self, batch, model, inference_args=None):
    return [model.predict(el) for el in batch]

  def share_model_across_processes(self) -> bool:
    return True

  def should_spawn_model_process(self) -> bool:
    return self._spawn_model_process

  def model_copies(self) -> int:
    return self._model_copies


def _run_shared_pid_in_sibling(tag: str, queue) -> None:
  dofn = base._RunInferenceDoFn(
      _PidModelHandler(spawn_model_process=False),
      FakeClock(),
      metrics_namespace=None,
      model_tag=tag)
  dofn.setup()
  load_pid, infer_pid = dofn.process([0], None, None)[0]
  queue.put((os.getpid(), load_pid, infer_pid))


if __name__ == '__main__':
  unittest.main()
