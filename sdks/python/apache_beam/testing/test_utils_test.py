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

"""Unittest for testing utilities,"""

# pytype: skip-file

import importlib
import logging
import os
import sys
import tempfile
import types
import unittest

import mock

from apache_beam.io.filesystem import BeamIOError
from apache_beam.io.filesystems import FileSystems
from apache_beam.testing import test_utils as utils


class TestUtilsTest(unittest.TestCase):
  def setUp(self):
    utils.patch_retry(self, utils)
    self.tmpdir = tempfile.mkdtemp()

  def test_delete_files_succeeds(self):
    path = os.path.join(self.tmpdir, 'f1')

    with open(path, 'a') as f:
      f.write('test')

    assert FileSystems.exists(path)
    utils.delete_files([path])
    assert not FileSystems.exists(path)

  def test_delete_files_fails_with_io_error(self):
    path = os.path.join(self.tmpdir, 'f2')

    with self.assertRaises(BeamIOError) as error:
      utils.delete_files([path])
    self.assertTrue(
        error.exception.args[0].startswith('Delete operation failed'))
    self.assertEqual(list(error.exception.exception_details.keys()), [path])

  def test_delete_files_fails_with_invalid_arg(self):
    with self.assertRaises(RuntimeError):
      utils.delete_files([])

  def test_temp_dir_removes_files(self):
    with utils.TempDir() as tempdir:
      dir_path = tempdir.get_path()
      file_path = tempdir.create_temp_file()
      self.assertTrue(os.path.exists(dir_path))
      self.assertTrue(os.path.exists(file_path))

    self.assertFalse(os.path.exists(dir_path))
    self.assertFalse(os.path.exists(file_path))

  def test_temp_file_field_correct(self):
    with utils.TempDir() as tempdir:
      filename = tempdir.create_temp_file(
          suffix='.txt', lines=[b'line1\n', b'line2\n', b'line3\n'])
      self.assertTrue(filename.endswith('.txt'))

      with open(filename, 'rb') as f:
        self.assertEqual(f.readline(), b'line1\n')
        self.assertEqual(f.readline(), b'line2\n')
        self.assertEqual(f.readline(), b'line3\n')

  def test_cleanup_subscriptions(self):
    sub_client = mock.Mock()
    sub = mock.Mock()
    sub.name = 'test_sub'
    utils.cleanup_subscriptions(sub_client, [sub])
    sub_client.delete_subscription.assert_called_with(subscription=sub.name)

  def test_cleanup_topics(self):
    pub_client = mock.Mock()
    topic = mock.Mock()
    topic.name = 'test_topic'
    utils.cleanup_topics(pub_client, [topic])
    pub_client.delete_topic.assert_called_with(topic=topic.name)


class BlockImportsTest(unittest.TestCase):
  def test_block_imports_blocks_and_records_imports(self):
    with utils.block_imports('colorsys') as attempted_imports:
      with self.assertRaises(ImportError):
        importlib.import_module('colorsys')
    self.assertEqual(attempted_imports, ['colorsys'])
    # The module can be imported again after exiting the context.
    importlib.import_module('colorsys')

  def test_block_imports_hides_and_restores_imported_modules(self):
    wsgiref_util = importlib.import_module('wsgiref.util')
    wsgiref = sys.modules['wsgiref']
    with utils.block_imports('wsgiref') as attempted_imports:
      self.assertNotIn('wsgiref', sys.modules)
      self.assertNotIn('wsgiref.util', sys.modules)
      with self.assertRaises(ImportError):
        importlib.import_module('wsgiref.util')
    # Importing a submodule first imports its parent package.
    self.assertEqual(attempted_imports, ['wsgiref'])
    self.assertIs(sys.modules['wsgiref'], wsgiref)
    self.assertIs(sys.modules['wsgiref.util'], wsgiref_util)

  def test_block_imports_only_blocks_given_packages(self):
    with utils.block_imports('wsgi', 'colorsys.foo') as attempted_imports:
      importlib.import_module('wsgiref')
      importlib.import_module('colorsys')
    self.assertEqual(attempted_imports, [])


class RequireLinuxDockerTest(unittest.TestCase):
  def _fake_docker(self, os_type=None, error=None):
    fake_docker = mock.MagicMock()
    client = fake_docker.from_env.return_value
    if error:
      client.info.side_effect = error
    else:
      client.info.return_value = {'OSType': os_type}
    return fake_docker, client

  def test_linux_docker_does_not_skip(self):
    fake_docker, client = self._fake_docker(os_type='linux')
    with mock.patch.dict(sys.modules, {'docker': fake_docker}):
      utils.require_linux_docker()
    client.close.assert_called_once()

  def test_windows_docker_skips(self):
    fake_docker, client = self._fake_docker(os_type='windows')
    with mock.patch.dict(sys.modules, {'docker': fake_docker}):
      with self.assertRaisesRegex(unittest.SkipTest, 'windows containers'):
        utils.require_linux_docker()
    client.close.assert_called_once()

  def test_unreachable_docker_skips(self):
    fake_docker, client = self._fake_docker(
        error=ConnectionError('no such file'))
    with mock.patch.dict(sys.modules, {'docker': fake_docker}):
      with self.assertRaisesRegex(unittest.SkipTest, 'Docker is not available'):
        utils.require_linux_docker()
    client.close.assert_called_once()

  def test_missing_docker_sdk_skips(self):
    with utils.block_imports('docker'):
      with self.assertRaisesRegex(unittest.SkipTest, 'Docker is not available'):
        utils.require_linux_docker()

  def test_cleanup_testcontainer_on_retry_rotates_ryuk_session_id(self):
    fake_tc = types.ModuleType('testcontainers')
    fake_tc_core = types.ModuleType('testcontainers.core')
    fake_tc_container = types.ModuleType('testcontainers.core.container')
    fake_tc_docker_client = types.ModuleType(
        'testcontainers.core.docker_client')
    fake_tc_labels = types.ModuleType('testcontainers.core.labels')

    class FakeReaper:
      _instance = None
      delete_instance = mock.MagicMock()

    old_sid = 'old-session-id'
    fake_tc_labels.SESSION_ID = old_sid
    fake_tc_container.SESSION_ID = old_sid
    fake_tc_container.Reaper = FakeReaper
    fake_tc_docker_client.SESSION_ID = old_sid
    fake_tc.core = fake_tc_core
    fake_tc_core.container = fake_tc_container
    fake_tc_core.docker_client = fake_tc_docker_client
    fake_tc_core.labels = fake_tc_labels

    container = mock.MagicMock()
    container._container = None
    docker_client = container.get_docker_client.return_value
    docker_client.client.api.headers = {'x-tc-sid': old_sid}
    # Simulate dockerd still creating the Ryuk container (NotFound on get)
    docker_client.client.containers.get.side_effect = RuntimeError('NotFound')

    with mock.patch.dict(
        sys.modules,
        {
            'testcontainers': fake_tc,
            'testcontainers.core': fake_tc_core,
            'testcontainers.core.container': fake_tc_container,
            'testcontainers.core.docker_client': fake_tc_docker_client,
            'testcontainers.core.labels': fake_tc_labels,
        }):
      utils.cleanup_testcontainer_on_retry(container)

    FakeReaper.delete_instance.assert_called_once()
    docker_client.client.containers.get.assert_called_once_with(
        f'testcontainers-ryuk-{old_sid}')
    self.assertNotEqual(fake_tc_labels.SESSION_ID, old_sid)
    self.assertEqual(fake_tc_container.SESSION_ID, fake_tc_labels.SESSION_ID)
    self.assertEqual(
        fake_tc_docker_client.SESSION_ID, fake_tc_labels.SESSION_ID)
    self.assertEqual(
        docker_client.client.api.headers['x-tc-sid'], fake_tc_labels.SESSION_ID)


class ConfigureDockerClientTimeoutTest(unittest.TestCase):
  def _fake_docker_modules(self):
    fake_docker = types.ModuleType('docker')
    fake_constants = types.ModuleType('docker.constants')
    fake_client = types.ModuleType('docker.client')
    fake_api = types.ModuleType('docker.api')
    fake_api_client = types.ModuleType('docker.api.client')

    class FakeAPIClient:
      def __init__(self, base_url=None, version=None, timeout=60):
        self.base_url = base_url
        self.version = version
        self.timeout = timeout

    fake_constants.DEFAULT_TIMEOUT_SECONDS = 60
    fake_client.DEFAULT_TIMEOUT_SECONDS = 60
    fake_api_client.DEFAULT_TIMEOUT_SECONDS = 60
    fake_api_client.APIClient = FakeAPIClient
    fake_api.client = fake_api_client
    fake_docker.constants = fake_constants
    fake_docker.client = fake_client
    fake_docker.api = fake_api
    return {
        'docker': fake_docker,
        'docker.constants': fake_constants,
        'docker.client': fake_client,
        'docker.api': fake_api,
        'docker.api.client': fake_api_client,
    }

  def test_uses_default_timeout_when_env_unset(self):
    modules = self._fake_docker_modules()
    with mock.patch.dict(os.environ, {}, clear=False):
      os.environ.pop('DOCKER_CLIENT_TIMEOUT', None)
      os.environ.pop('TC_TIMEOUT', None)
      with mock.patch.dict(sys.modules, modules):
        timeout = utils.configure_docker_client_timeout()
    self.assertEqual(timeout, 120)
    self.assertEqual(modules['docker.constants'].DEFAULT_TIMEOUT_SECONDS, 120)
    self.assertEqual(modules['docker.client'].DEFAULT_TIMEOUT_SECONDS, 120)
    self.assertEqual(modules['docker.api.client'].DEFAULT_TIMEOUT_SECONDS, 120)

  def test_reads_tc_timeout_and_strips_whitespace(self):
    modules = self._fake_docker_modules()
    with mock.patch.dict(os.environ, {'TC_TIMEOUT': '300'}, clear=False):
      os.environ.pop('DOCKER_CLIENT_TIMEOUT', None)
      with mock.patch.dict(sys.modules, modules):
        self.assertEqual(utils.configure_docker_client_timeout(), 300)
        self.assertEqual(modules['docker.client'].DEFAULT_TIMEOUT_SECONDS, 300)

    # Empty or whitespace-only DOCKER_CLIENT_TIMEOUT and TC_TIMEOUT fall back.
    for blank in ('', '   '):
      env = {
          'DOCKER_CLIENT_TIMEOUT': blank,
          'TC_TIMEOUT': blank,
      }
      with mock.patch.dict(os.environ, env, clear=False):
        with mock.patch.dict(sys.modules, modules):
          self.assertEqual(utils.configure_docker_client_timeout(), 120)
          self.assertEqual(utils.configure_docker_client_timeout(30.0), 60)

  def test_env_var_overrides_default_and_rounds_fractional_values(self):
    modules = self._fake_docker_modules()
    # Explicit DOCKER_CLIENT_TIMEOUT takes precedence over malformed TC_TIMEOUT.
    env = {
        'DOCKER_CLIENT_TIMEOUT': '180',
        'TC_TIMEOUT': 'not-a-number',
    }
    with mock.patch.dict(os.environ, env):
      with mock.patch.dict(sys.modules, modules):
        timeout = utils.configure_docker_client_timeout()
    self.assertEqual(timeout, 180)
    self.assertEqual(modules['docker.constants'].DEFAULT_TIMEOUT_SECONDS, 180)
    self.assertEqual(modules['docker.client'].DEFAULT_TIMEOUT_SECONDS, 180)
    self.assertEqual(modules['docker.api.client'].DEFAULT_TIMEOUT_SECONDS, 180)

    # Fractional values round up with math.ceil.
    for env_val, expected in (('45', 45), ('0.5', 1), ('120.1', 121)):
      with mock.patch.dict(os.environ, {'DOCKER_CLIENT_TIMEOUT': env_val}):
        with mock.patch.dict(sys.modules, modules):
          self.assertEqual(
              utils.configure_docker_client_timeout(120.0), expected)
          self.assertEqual(
              modules['docker.client'].DEFAULT_TIMEOUT_SECONDS, expected)

    with mock.patch.dict(os.environ, {}, clear=False):
      os.environ.pop('DOCKER_CLIENT_TIMEOUT', None)
      with mock.patch.dict(sys.modules, modules):
        self.assertEqual(utils.configure_docker_client_timeout(120.5), 121)

  def test_invalid_timeouts_raise_value_error(self):
    modules = self._fake_docker_modules()
    for bad_value in ('0', '-5', 'nan', 'inf', '-inf'):
      with mock.patch.dict(os.environ, {'DOCKER_CLIENT_TIMEOUT': bad_value}):
        with mock.patch.dict(sys.modules, modules):
          with self.assertRaises(ValueError):
            utils.configure_docker_client_timeout(120.0)

    with mock.patch.dict(os.environ, {}, clear=False):
      os.environ.pop('DOCKER_CLIENT_TIMEOUT', None)
      with mock.patch.dict(sys.modules, modules):
        for bad_default in (0, -5, float('nan'), float('inf'), float('-inf')):
          with self.assertRaisesRegex(ValueError, 'default_timeout'):
            utils.configure_docker_client_timeout(bad_default)
      for bad_tc in ('0', '-5', 'nan', 'inf'):
        with mock.patch.dict(os.environ, {'TC_TIMEOUT': bad_tc}):
          with mock.patch.dict(sys.modules, modules):
            with self.assertRaisesRegex(ValueError, 'TC_TIMEOUT'):
              utils.configure_docker_client_timeout()

  def test_api_client_wrapper_is_idempotent_and_preserves_explicit_timeout(
      self):
    modules = self._fake_docker_modules()
    api_cls = modules['docker.api.client'].APIClient
    with mock.patch.dict(os.environ, {}, clear=False):
      os.environ.pop('DOCKER_CLIENT_TIMEOUT', None)
      with mock.patch.dict(sys.modules, modules):
        utils.configure_docker_client_timeout(150.0)
        wrapped_init = api_cls.__init__
        self.assertEqual(api_cls('unix:///sock', '1.45').timeout, 150)
        self.assertEqual(
            api_cls(base_url='unix:///sock', timeout=15).timeout, 15)
        self.assertEqual(api_cls('unix:///sock', '1.45', 15).timeout, 15)
        self.assertIsNone(api_cls(timeout=None).timeout)

        # Reconfiguring updates dynamically without double-wrapping.
        utils.configure_docker_client_timeout(240.0)
        self.assertIs(api_cls.__init__, wrapped_init)
        self.assertEqual(api_cls().timeout, 240)

  def test_missing_docker_raises_import_error_before_parsing_env(self):
    env = {
        'DOCKER_CLIENT_TIMEOUT': 'invalid',
        'TC_TIMEOUT': 'invalid',
    }
    with mock.patch.dict(os.environ, env):
      with utils.block_imports('docker'):
        with self.assertRaises(ImportError):
          utils.configure_docker_client_timeout()

  def test_real_docker_py_client_uses_configured_timeout(self):
    try:
      import docker
      import docker.api.client
      import docker.client
      import docker.constants
    except ImportError:
      self.skipTest('docker SDK is not installed')

    orig_const = docker.constants.DEFAULT_TIMEOUT_SECONDS
    orig_client = docker.client.DEFAULT_TIMEOUT_SECONDS
    orig_api = docker.api.client.DEFAULT_TIMEOUT_SECONDS
    orig_api_init = docker.api.client.APIClient.__init__

    def _restore():
      docker.constants.DEFAULT_TIMEOUT_SECONDS = orig_const
      docker.client.DEFAULT_TIMEOUT_SECONDS = orig_client
      docker.api.client.DEFAULT_TIMEOUT_SECONDS = orig_api
      docker.api.client.APIClient.__init__ = orig_api_init

    self.addCleanup(_restore)

    with mock.patch.dict(os.environ, {'DOCKER_CLIENT_TIMEOUT': '180'}):
      self.assertEqual(utils.configure_docker_client_timeout(), 180)

    from_env_kwargs = {
        'version': '1.45',
        'environment': {
            'DOCKER_HOST': 'tcp://127.0.0.1:2375'
        },
    }
    if hasattr(docker.DockerClient, 'from_context'):
      from_env_kwargs['use_context'] = False
    env_client = docker.from_env(**from_env_kwargs)
    try:
      self.assertEqual(env_client.api.timeout, 180)
    finally:
      env_client.close()

    direct_client = docker.DockerClient(
        base_url='http://127.0.0.1:2375', version='1.45')
    try:
      self.assertEqual(direct_client.api.timeout, 180)
    finally:
      direct_client.close()

    api_client = docker.APIClient(
        base_url='http://127.0.0.1:2375', version='1.45')
    try:
      self.assertEqual(api_client.timeout, 180)
    finally:
      api_client.close()

    explicit_client = docker.APIClient(
        base_url='http://127.0.0.1:2375', version='1.45', timeout=15)
    try:
      self.assertEqual(explicit_client.timeout, 15)
    finally:
      explicit_client.close()


class LCGeneratorTest(unittest.TestCase):
  Generator = utils.LCGenerator

  def test_generator_seed_results(self):
    generator = self.Generator()
    generator.seed(0)
    self.assertEqual(generator.next_int(), 4232237)

    generator.seed(1)
    self.assertEqual(generator.next_int(), -1151252339)
    self.assertEqual(generator.next_uint(), 3745583449)
    self.assertAlmostEqual(generator.random_sample(), 0.375548, delta=1e-6)
    self.assertEqual(generator.randbytes(10), b'\xa6\x8fW\xcb\xb1\xa88]dP')

  def test_generator_seed_jdk_results(self):
    generator = self.Generator()
    generator.seed_jdk(0)
    self.assertEqual(generator.next_int(), -1155484576)

    generator.seed_jdk(1)
    # the first next_int after seed_jdk(1) is close to seed_jdk(0)
    self.assertEqual(generator.next_int(), -1155869325)
    self.assertEqual(generator.next_uint(), 431529176)
    self.assertAlmostEqual(generator.random_sample(), 0.410081, delta=1e-6)
    self.assertEqual(generator.randbytes(10), b'\x92\xf9Mh\xfc\xcc,5\xf0\xb8')


try:
  # pylint: disable=wrong-import-position
  from .fast_test_utils import LCGenerator as FastLCGenerator

  class FastLCGeneratorTest(LCGeneratorTest):
    Generator = FastLCGenerator

except ImportError:
  pass

if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  unittest.main()
