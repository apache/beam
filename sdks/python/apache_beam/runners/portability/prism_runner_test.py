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
# pytype: skip-file

import argparse
import ipaddress
import logging
import os.path
import platform
import queue
import shlex
import socket
import threading
import time
import typing
import unittest
import zipfile
from os import linesep
from os.path import exists
from shutil import rmtree
from tempfile import mkdtemp
from unittest import mock

import pytest
from parameterized import parameterized

import apache_beam as beam
from apache_beam.options.pipeline_options import DebugOptions
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import PortableOptions
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.options.pipeline_options import TypeOptions
from apache_beam.portability.api import beam_fn_api_pb2
from apache_beam.runners.portability import portable_runner_test
from apache_beam.runners.portability import prism_runner
from apache_beam.runners.worker import worker_pool_main
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.transforms import trigger
from apache_beam.transforms import window
from apache_beam.utils import shared

# Run as
#
# pytest prism_runner_test.py[::TestClass::test_case] \
#     --test-pipeline-options="--environment_type=LOOPBACK"

_LOGGER = logging.getLogger(__name__)

Row = typing.NamedTuple("Row", [("col1", int), ("col2", str)])
beam.coders.registry.register_coder(Row, beam.coders.RowCoder)


class PrismRunnerTest(portable_runner_test.PortableRunnerTest):
  _use_grpc = True
  _use_subprocesses = True

  conf_dir = None
  expansion_port = None

  def __init__(self, *args, **kwargs):
    super().__init__(*args, **kwargs)
    self.environment_type = None
    self.environment_config = None
    self.enable_commit = False
    self.streaming = False
    self.allow_unsafe_triggers = False

  def setUp(self):
    self.enable_commit = False

  @pytest.fixture(autouse=True)
  def parse_options(self, request):
    if not request.config.option.test_pipeline_options:
      raise unittest.SkipTest(
          'Skipping because --test-pipeline-options is not specified.')
    test_pipeline_options = request.config.option.test_pipeline_options
    parser = argparse.ArgumentParser(add_help=True)
    parser.add_argument(
        '--prism_bin', help='Prism binary to submit jobs.', action='store')
    parser.add_argument(
        '--environment_type',
        default='LOOPBACK',
        choices=['DOCKER', 'PROCESS', 'LOOPBACK'],
        help='Set the environment type for running user code. DOCKER runs '
        'user code in a container. PROCESS runs user code in '
        'automatically started processes. LOOPBACK runs user code on '
        'the same process that originally submitted the job.')
    parser.add_argument(
        '--environment_option',
        '--environment_options',
        dest='environment_options',
        action='append',
        default=None,
        help=(
            'Environment configuration for running the user code. '
            'Recognized options depend on --environment_type.\n '
            'For DOCKER: docker_container_image (optional)\n '
            'For PROCESS: process_command (required), process_variables '
            '(optional, comma-separated)\n '
            'For EXTERNAL: external_service_address (required)'))
    known_args, unknown_args = parser.parse_known_args(
        shlex.split(test_pipeline_options))
    if unknown_args:
      _LOGGER.warning('Discarding unrecognized arguments %s' % unknown_args)
    self.set_prism_bin(known_args.prism_bin)
    self.environment_type = known_args.environment_type
    self.environment_options = known_args.environment_options

  @classmethod
  def tearDownClass(cls):
    if cls.conf_dir and exists(cls.conf_dir):
      _LOGGER.info("removing conf dir: %s" % cls.conf_dir)
      rmtree(cls.conf_dir)
    super().tearDownClass()

  @classmethod
  def _create_conf_dir(cls):
    """Create (and save a static reference to) a "conf dir", used to provide
     metrics configs and verify metrics output

     It gets cleaned up when the suite is done executing"""

    if hasattr(cls, 'conf_dir'):
      cls.conf_dir = mkdtemp(prefix='prismtest-conf')

      # path for a FileReporter to write metrics to
      cls.test_metrics_path = os.path.join(cls.conf_dir, 'test-metrics.txt')

      # path to write Prism configuration to
      conf_path = os.path.join(cls.conf_dir, 'prism-conf.yaml')
      file_reporter = 'org.apache.beam.runners.prism.metrics.FileReporter'
      with open(conf_path, 'w') as f:
        f.write(
            linesep.join([
                'metrics.reporters: file',
                'metrics.reporter.file.class: %s' % file_reporter,
                'metrics.reporter.file.path: %s' % cls.test_metrics_path,
                'metrics.scope.operator: <operator_name>',
            ]))

  @classmethod
  def _subprocess_command(cls, job_port, expansion_port):
    # will be cleaned up at the end of this method, and recreated and used by
    # the job server
    tmp_dir = mkdtemp(prefix='prismtest')

    cls._create_conf_dir()
    cls.expansion_port = expansion_port

    try:
      return [
          cls.prism_bin,
          '--job_port',
          str(job_port),
      ]
    finally:
      rmtree(tmp_dir)

  @classmethod
  def get_expansion_service(cls):
    # TODO Move expansion address resides into PipelineOptions
    return 'localhost:%s' % cls.expansion_port

  @classmethod
  def set_prism_bin(cls, prism_bin):
    cls.prism_bin = prism_bin

  def create_options(self):
    options = super().create_options()
    options.view_as(DebugOptions).experiments = ['beam_fn_api']
    options.view_as(DebugOptions).experiments = [
        'pre_optimize=default'
    ] + options.view_as(DebugOptions).experiments
    options.view_as(PortableOptions).environment_type = self.environment_type
    options.view_as(
        PortableOptions).environment_options = self.environment_options

    options.view_as(StandardOptions).streaming = self.streaming
    options.view_as(
        TypeOptions).allow_unsafe_triggers = self.allow_unsafe_triggers
    return options

  # Can't read host files from within docker, read a "local" file there.
  def test_read(self):
    print('name:', __name__)
    with self.create_pipeline() as p:
      lines = p | beam.io.ReadFromText('/etc/profile')
      assert_that(lines, lambda lines: len(lines) > 0)

  def test_create_transform(self):
    with self.create_pipeline() as p:
      out = (p | beam.Create([1]))
      assert_that(out, equal_to([1]))

    with self.create_pipeline() as p:
      out = (p | beam.Create([1, 2], reshuffle=False))
      assert_that(out, equal_to([1, 2]))

    with self.create_pipeline() as p:
      out = (p | beam.Create([1, 2], reshuffle=True))
      assert_that(out, equal_to([1, 2]))

  def test_external_transform(self):
    raise unittest.SkipTest("Requires an expansion service to execute.")

  def test_expand_kafka_read(self):
    raise unittest.SkipTest("Requires an expansion service to execute.")

  def test_expand_kafka_write(self):
    raise unittest.SkipTest("Requires an expansion service to execute.")

  def test_sql(self):
    raise unittest.SkipTest("Requires an expansion service to execute.")

  # The following tests require additional implementation in Prism.

  def test_custom_merging_window(self):
    raise unittest.SkipTest(
        "Requires Prism to support Custom Window " +
        "Coders, and Merging Custom Windows. " +
        "https://github.com/apache/beam/issues/31921")

  def test_custom_window_type(self):
    raise unittest.SkipTest(
        "Requires Prism to support Custom Window Coders." +
        " https://github.com/apache/beam/issues/31921")

  def test_metrics(self):
    super().test_metrics(check_bounded_trie=False)

  def construct_timestamped(k, t):
    return window.TimestampedValue((k, t), t)

  def format_result(k, vs):
    return ('%s-%s' % (k, len(list(vs))), set(vs))

  def test_after_count_trigger_batch(self):
    self.allow_unsafe_triggers = True
    with self.create_pipeline() as p:
      result = (
          p
          | beam.Create([1, 2, 3, 4, 5, 10, 11])
          | beam.FlatMap(lambda t: [('A', t), ('B', t + 5)])
          #A1, A2, A3, A4, A5, A10, A11, B6, B7, B8, B9, B10, B15, B16
          | beam.MapTuple(PrismRunnerTest.construct_timestamped)
          | beam.WindowInto(
              window.FixedWindows(10),
              trigger=trigger.AfterCount(3),
              accumulation_mode=trigger.AccumulationMode.DISCARDING,
          )
          | beam.GroupByKey()
          | beam.MapTuple(PrismRunnerTest.format_result))
      assert_that(
          result,
          equal_to(
              list([
                  ('A-5', {1, 2, 3, 4, 5}),
                  ('A-2', {10, 11}),
                  ('B-4', {6, 7, 8, 9}),
                  ('B-3', {10, 15, 16}),
              ])))

  def test_after_count_trigger_streaming(self):
    self.allow_unsafe_triggers = True
    self.streaming = True
    with self.create_pipeline() as p:
      result = (
          p
          | beam.Create([1, 2, 3, 4, 5, 10, 11])
          | beam.FlatMap(lambda t: [('A', t), ('B', t + 5)])
          #A1, A2, A3, A4, A5, A10, A11, B6, B7, B8, B9, B10, B15, B16
          | beam.MapTuple(PrismRunnerTest.construct_timestamped)
          | beam.WindowInto(
              window.FixedWindows(10),
              trigger=trigger.AfterCount(3),
              accumulation_mode=trigger.AccumulationMode.DISCARDING,
          )
          | beam.GroupByKey()
          | beam.MapTuple(PrismRunnerTest.format_result))
      # AfterCount(3) is not repeated, so it finishes after its first firing
      # and closes the window. Later elements for that window and key
      # (A4, A5 and B9) are dropped. Windows whose trigger never fires
      # (A in [10, 20)) still emit a final pane when they expire.
      assert_that(
          result,
          equal_to(
              list([
                  ('A-3', {1, 2, 3}),
                  ('A-2', {10, 11}),
                  ('B-3', {6, 7, 8}),
                  ('B-3', {10, 15, 16}),
              ])))

  def test_early_processing_time_timer_after_window_closed(self):
    # The early AfterProcessingTime(1) firing arms a processing-time timer.
    # In batch, the watermark reaches the end of the global window first,
    # fires the final pane, and garbage collects the window's trigger state.
    # The slow downstream step keeps the job running until the stale timer
    # fires, which must be dropped instead of crashing the runner.
    def slow(x):
      time.sleep(3)
      return x

    with self.create_pipeline() as p:
      result = (
          p
          | beam.Create([1, 2, 3])
          | beam.WindowInto(
              window.GlobalWindows(),
              trigger=trigger.AfterWatermark(
                  early=trigger.AfterProcessingTime(1)),
              accumulation_mode=trigger.AccumulationMode.DISCARDING)
          | beam.CombineGlobally(sum).without_defaults()
          | beam.Map(slow))
      assert_that(result, equal_to([6]))

  def test_group_into_batches_partial_batches_in_fixed_windows(self):
    # Every window ends with a partial batch, which is only emitted by the
    # end of window timer.
    with self.create_pipeline() as p:
      result = (
          p
          | beam.Create([('a', 1), ('a', 2), ('b', 3), ('a', 12), ('b', 15)])
          | beam.MapTuple(PrismRunnerTest.construct_timestamped)
          | beam.WindowInto(window.FixedWindows(10))
          | beam.GroupIntoBatches(2)
          | beam.MapTuple(lambda k, vs: (k, sorted(vs))))
      assert_that(
          result,
          equal_to([('a', [1, 2]), ('a', [12]), ('b', [3]), ('b', [15])]))

  def test_failing_dofn(self):
    # Prism interprets all bundle failures as RuntimeError
    with self.assertRaisesRegex(
        RuntimeError, "Intentional DoFn failure for prism logging test"):
      with self.create_pipeline() as p:

        def failing_fn(x):
          raise ValueError("Intentional DoFn failure for prism logging test")

        _ = p | beam.Create([1, 2, 3]) | beam.Map(failing_fn)


class PrismJobServerTest(unittest.TestCase):
  def setUp(self) -> None:
    self.local_dir = mkdtemp()
    self.cache_dir = os.path.join(self.local_dir, "cache")
    os.mkdir(self.cache_dir)

    self.job_server = prism_runner.PrismJobServer(options=PortableOptions())
    self.local_bin_path = os.path.join(self.local_dir, "my_prism_bin")
    self.local_zip_path = os.path.join(self.local_dir, "my_prism_bin.zip")
    self.cache_bin_path = os.path.join(self.cache_dir, "my_prism_bin")
    self.cache_zip_path = os.path.join(self.cache_dir, "my_prism_bin.zip")
    self.remote_zip_path = "https://github.com/apache/beam/releases/download/fake_ver/my_prism_bin.zip"  # pylint: disable=line-too-long

  def tearDown(self) -> None:
    rmtree(self.local_dir)
    pass

  def _make_local_bin(self, fn=None):
    fn = fn or self.local_bin_path
    with open(fn, 'wb'):
      pass

  def _make_local_zip(self, fn=None):
    fn = fn or self.local_zip_path
    with zipfile.ZipFile(fn, 'w', zipfile.ZIP_DEFLATED):
      pass

  def _make_cache_bin(self, fn=None):
    fn = fn or self.cache_bin_path
    with open(fn, 'wb'):
      pass

  def _make_cache_zip(self, fn=None):
    fn = fn or self.cache_zip_path
    with zipfile.ZipFile(fn, 'w', zipfile.ZIP_DEFLATED):
      pass

  def _extract_side_effect(self, fn, path=None):
    if path is None:
      return fn

    full_path = os.path.join(str(path), fn)
    if path.startswith(self.cache_dir):
      self._make_cache_bin(full_path)
    else:
      self._make_local_bin(full_path)

    return full_path

  @parameterized.expand([[True, True], [True, False], [False, True],
                         [False, False]])
  def test_with_unknown_path(self, custom_bin_cache, ignore_cache):
    self.assertRaises(
        FileNotFoundError, lambda: self.job_server.local_bin(
            "/path/unknown", bin_cache=self.cache_dir
            if custom_bin_cache else '', ignore_cache=ignore_cache))

  @parameterized.expand([
      [True, True, True],
      [True, True, False],
      [True, False, True],
      [True, False, False],
      [False, True, True],
      [False, True, False],
      [False, False, True],
      [False, False, False],
  ])
  def test_with_local_binary_and_zip(
      self, has_cache_bin, has_cache_zip, ignore_cache):
    self._make_local_bin()
    self._make_local_zip()
    if has_cache_bin:
      self._make_cache_bin()
    if has_cache_zip:
      self._make_cache_zip()

    with mock.patch('zipfile.is_zipfile') as mock_is_zipfile:
      with mock.patch('zipfile.ZipFile') as mock_zipfile_init:
        mock_zipfile = mock.MagicMock()
        mock_zipfile.extract = mock.Mock(side_effect=self._extract_side_effect)
        mock_zipfile_init.return_value = mock_zipfile

        # path is set to local binary
        # always use local binary even if we have a cached copy, no unzipping
        mock_is_zipfile.return_value = False
        self.assertEqual(
            self.job_server.local_bin(
                self.local_bin_path, self.cache_dir, ignore_cache),
            self.local_bin_path)

        mock_zipfile_init.assert_not_called()

        # path is set to local zip
        # use local zip and unzip only if cache binary not available or
        # ignore_cache is true
        mock_is_zipfile.return_value = True
        self.assertEqual(
            self.job_server.local_bin(
                self.local_zip_path, self.cache_dir, ignore_cache),
            self.cache_bin_path)

        if has_cache_bin and not ignore_cache:
          # if cache is enabled and binary is in cache, we wont't unzip
          mock_zipfile_init.assert_not_called()
        else:
          mock_zipfile_init.assert_called_once()
          mock_zipfile_init.reset_mock()

  @parameterized.expand([
      [True, True, True],
      [True, True, False],
      [True, False, True],
      [True, False, False],
      [False, True, True],
      [False, True, False],
      [False, False, True],
      [False, False, False],
  ])
  def test_with_remote_path(self, has_cache_bin, has_cache_zip, ignore_cache):
    if has_cache_bin:
      self._make_cache_bin()
    if has_cache_zip:
      self._make_cache_zip()

    with mock.patch(
        'apache_beam.runners.portability.prism_runner.urlopen') as mock_urlopen:
      mock_response = mock.MagicMock()
      if has_cache_zip:
        with open(self.cache_zip_path, 'rb') as f:
          mock_response.read.side_effect = [f.read(), b'']
      else:
        mock_response.read.return_value = b''
      mock_urlopen.return_value = mock_response
      with mock.patch('zipfile.is_zipfile') as mock_is_zipfile:
        with mock.patch('zipfile.ZipFile') as mock_zipfile_init:
          mock_zipfile = mock.MagicMock()
          mock_zipfile.extract = mock.Mock(
              side_effect=self._extract_side_effect)
          mock_zipfile_init.return_value = mock_zipfile
          mock_is_zipfile.return_value = True
          self.assertEqual(
              self.job_server.local_bin(
                  self.remote_zip_path,
                  self.cache_dir,
                  ignore_cache=ignore_cache),
              self.cache_bin_path)

          if has_cache_zip and not ignore_cache:
            # if cache is enabled and zip is in cache, we wont't download
            mock_urlopen.assert_not_called()
          else:
            mock_urlopen.assert_called_once()

          if has_cache_bin and has_cache_zip and not ignore_cache:
            # if cache is enabled and both binary and zip are in cache, we
            # wont't unzip
            mock_zipfile_init.assert_not_called()
          else:
            mock_zipfile_init.assert_called_once()

  def test_install_from_source_binary_name(self):
    expected_names = {
        'Linux': 'prism',
        'Darwin': 'prism',
        'Windows': 'prism.exe',
    }
    system_name = platform.system()
    if system_name not in expected_names:
      self.skipTest(f'Unsupported platform: {system_name}')
    expected_name = expected_names[system_name]

    def fake_go_install(cmd, env=None, **_kwargs):
      self.assertEqual(cmd[:2], ['go', 'install'])
      gobin = env['GOBIN']
      self.assertEqual(
          os.path.normpath(gobin), os.path.normpath(self.cache_dir))
      with open(os.path.join(gobin, expected_name), 'wb') as f:
        f.write(b'prism-binary-bytes')
      return mock.Mock(returncode=0, stdout=b'')

    with mock.patch.object(prism_runner.PrismJobServer,
                           'BIN_CACHE',
                           self.cache_dir):
      with mock.patch('subprocess.run', side_effect=fake_go_install):
        job_server = prism_runner.PrismJobServer(
            options=PipelineOptions(['--prism_beam_version_override=v2.dev']))
        exe_path = job_server._get_executable_path()

    expected_path = os.path.normpath(
        os.path.join(self.cache_dir, expected_name))
    self.assertEqual(exe_path, expected_path)
    self.assertTrue(os.path.isfile(expected_path))


class PrismRunnerSingletonTest(unittest.TestCase):
  @parameterized.expand([True, False])
  def test_singleton(self, enable_singleton):
    if enable_singleton:
      options = DebugOptions()  # prism singleton is enabled by default
    else:
      options = DebugOptions(["--experiment=disable_prism_server_singleton"])

    runner = prism_runner.PrismRunner()
    with mock.patch(
        'apache_beam.runners.portability.prism_runner.PrismJobServer'
    ) as mock_prism_server:

      # Reset the class-level singleton for every fresh run
      prism_runner.PrismRunner.shared_handle = shared.Shared()

      runner = prism_runner.PrismRunner()
      runner.default_job_server(options)

      mock_prism_server.assert_called_once()
      mock_prism_server.reset_mock()

      runner = prism_runner.PrismRunner()
      runner.default_job_server(options)
      if enable_singleton:
        # If singleton is enabled, we won't try to create a new server for the
        # second run.
        mock_prism_server.assert_not_called()
      else:
        mock_prism_server.assert_called_once()

  def test_loopback_worker_daemon_thread_accumulation(self):
    """Verifies that in LOOPBACK mode, the external worker pool servicer properly
    tracks active thread-based SdkHarness workers and cleanly shuts them down in
    StopWorker via sentinel messages. This prevents background daemon threads from
    accumulating across sequential pipeline executions and leaking resources.
    """
    servicer = worker_pool_main.BeamFnExternalWorkerPoolServicer(
        use_process=False, state_cache_size=0, data_buffer_time_limit_ms=0)

    active_workers = []
    mock_responses = queue.Queue()

    def mock_run(self_worker):
      active_workers.append(self_worker)
      mock_responses.get()
      active_workers.remove(self_worker)

    def wait_for_workers(expected_count, timeout=5.0):
      start = time.time()
      while time.time() - start < timeout:
        if len(active_workers) == expected_count:
          return
        time.sleep(0.01)
      self.assertEqual(len(active_workers), expected_count)

    with mock.patch(
        'apache_beam.runners.worker.sdk_worker.SdkHarness') as mock_harness:
      mock_harness.return_value._responses = mock_responses
      mock_harness.return_value.run = lambda: mock_run(mock_harness)

      # Simulate starting Worker 1 for Pipeline 1
      req1 = beam_fn_api_pb2.StartWorkerRequest(worker_id="worker_1")
      req1.control_endpoint.url = "localhost:12345"
      servicer.StartWorker(req1, None)

      wait_for_workers(1)

      # Simulate stopping Worker 1 at the end of Pipeline 1
      stop_req1 = beam_fn_api_pb2.StopWorkerRequest(worker_id="worker_1")
      servicer.StopWorker(stop_req1, None)

      # Verify the fix: StopWorker successfully tells the thread harness to shut down,
      # completely resolving the thread leak!
      wait_for_workers(0)

      # Simulate starting Worker 2 for Pipeline 2
      req2 = beam_fn_api_pb2.StartWorkerRequest(worker_id="worker_2")
      req2.control_endpoint.url = "localhost:12345"
      servicer.StartWorker(req2, None)

      wait_for_workers(1)

      # Clean up the second worker
      servicer.StopWorker(
          beam_fn_api_pb2.StopWorkerRequest(worker_id="worker_2"), None)
      wait_for_workers(0)

  def test_loopback_worker_binds_loopback_host(self):
    runner = prism_runner.PrismRunner()
    options = PipelineOptions()
    p = beam.Pipeline(runner=runner, options=options)
    _ = p | beam.Create([1])
    proto_pipeline = p.to_runner_api(
        default_environment=runner.default_environment(options))

    bound_addresses = []
    real_grpc_server = worker_pool_main.grpc.server

    class _TrackingServer:
      def __init__(self, inner):
        self._inner = inner

      def add_insecure_port(self, address):
        bound_addresses.append(address)
        return self._inner.add_insecure_port(address)

      def __getattr__(self, name):
        return getattr(self._inner, name)

    cleanup_callbacks = []
    try:
      with mock.patch.object(worker_pool_main.grpc,
                             'server',
                             side_effect=lambda *a, **kw: _TrackingServer(
                                 real_grpc_server(*a, **kw))):
        cleanup_callbacks = runner.start_and_replace_loopback_environments(
            proto_pipeline, options)
    finally:
      for callback in cleanup_callbacks:
        callback()

    self.assertEqual(len(bound_addresses), 1)
    host, _ = bound_addresses[0].rsplit(':', 1)
    host = host.strip('[]')
    resolved_ips = {
        info[4][0].split('%')[0]
        for info in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    }
    self.assertTrue(resolved_ips)
    for ip in resolved_ips:
      self.assertTrue(
          ipaddress.ip_address(ip).is_loopback,
          f'worker pool host {host!r} resolved to non-loopback IP {ip!r}')


if __name__ == '__main__':
  # Run the tests.
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
